import { describe, it, expect } from 'vitest';
import { withLiveNumbers } from '../../../src/client/attempt-stages/live-numbers';
import type { AttemptTelemetry, LiveTelemetry } from '../../../src/client/types';
import {
  anAttempt, current, ended, EVERY_STAGE_KNOWN, IN_CONTINUO_END, IN_KUBERNETES_START, IN_RUNTIME, LIVE_NO_BREAKDOWN,
  LIVE_NUMBERS, telemetryOf, unknown,
} from '../fixtures/attempt-telemetry';

// An attempt that runs, as run-controller told it, with what its pod tells.
const told = (telemetry: AttemptTelemetry, live: Partial<LiveTelemetry> = {}) =>
  withLiveNumbers(anAttempt({ status: 'running', telemetry }), { ...LIVE_NUMBERS, ...live }).telemetry!;

const BEFORE_THE_RUNTIME = [ended('continuo_wait', 90), ended('kubernetes_wait', 1_910), ended('kubernetes_start', 7_000)];

describe('withLiveNumbers', () => {
  it('splits the runtime of a running attempt as its pod tells, and says what it used so far', () => {
    expect(told(IN_RUNTIME)).toEqual({
      stages: [
        ...BEFORE_THE_RUNTIME, ended('runtime_start', 3_100), current('warehouse_time', 10_051), ended('runtime_work', 849),
      ],
      whole_milliseconds: 23_000,
      pod_name: 'orders-t1-r1-b9q4z', machine_name: 'machine-2',
      cpu_time_milliseconds: 2_310, memory_peak_bytes: 703_594_496, query_count: 1,
      live: LIVE_NUMBERS,
    });
  });

  it('knows the stage before run-controller tells that the main container started', () => {
    const { stages, whole_milliseconds } = told(IN_KUBERNETES_START, {
      stage: 'runtime_start', runtime_start_milliseconds: 1_200, warehouse_time_milliseconds: 0, runtime_work_milliseconds: null,
      waiting: null, query_totals: [], queries: [],
    });
    // A stage the attempt has not got to is not there, as in the answer of run-controller.
    expect(stages).toEqual([...BEFORE_THE_RUNTIME, current('runtime_start', 1_200)]);
    expect(whole_milliseconds).toBe(10_200);
  });

  it('lists the warehouse time from the first query on, and the work from the start of the code, however short they are', () => {
    const quick = { ...LIVE_NUMBERS.queries[0], milliseconds: 0.6 };
    const over = {
      warehouse_time_milliseconds: 0, waiting: null, queries: [quick], query_totals: [{ kind: 'SELECT', count: 1, milliseconds: 0.6, rows: 14 }],
    };
    const { stages, query_count } = told(IN_RUNTIME, { ...over, stage: 'runtime_work', runtime_work_milliseconds: 9_400 });
    expect(stages.slice(3)).toEqual([ended('runtime_start', 3_100), ended('warehouse_time', 0), current('runtime_work', 9_400)]);
    expect(query_count).toBe(1);

    expect(told(IN_RUNTIME, { stage: 'warehouse_time', runtime_work_milliseconds: 0 }).stages.slice(3))
      .toEqual([ended('runtime_start', 3_100), current('warehouse_time', 10_051), ended('runtime_work', 0)]);
    expect(told(IN_RUNTIME, {
      stage: 'runtime_work', warehouse_time_milliseconds: 0, runtime_work_milliseconds: 9_400, waiting: null, queries: [], query_totals: [],
    }).stages.slice(3)).toEqual([ended('runtime_start', 3_100), current('runtime_work', 9_400)]);
  });

  it('leaves the runtime one part when the pod does not tell how it splits, and says what it used', () => {
    expect(told(IN_RUNTIME, LIVE_NO_BREAKDOWN)).toEqual({
      ...IN_RUNTIME, cpu_time_milliseconds: 2_310, memory_peak_bytes: 703_594_496, query_count: null, live: LIVE_NO_BREAKDOWN,
    });
  });

  it('knows from the pod that a runtime of one part began and that it is over, before run-controller tells', () => {
    expect(told(IN_KUBERNETES_START, LIVE_NO_BREAKDOWN)).toMatchObject({
      stages: [...BEFORE_THE_RUNTIME, current('runtime', 0)], whole_milliseconds: 9_000,
    });
    expect(told(IN_RUNTIME, { ...LIVE_NO_BREAKDOWN, stage: 'continuo_end' })).toMatchObject({
      stages: [...BEFORE_THE_RUNTIME, ended('runtime', 12_000), current('continuo_end', 0)], whole_milliseconds: 21_000,
    });
    // An answer of run-controller that knows more than the pod's last numbers stands.
    expect(told(IN_CONTINUO_END, LIVE_NO_BREAKDOWN).stages).toEqual(IN_CONTINUO_END.stages);
  });

  it('counts the time since the runtime exited as the continuo end', () => {
    const over = { stage: 'continuo_end', warehouse_time_milliseconds: 6_051, waiting: null } as const;
    const split = [ended('runtime_start', 3_100), ended('warehouse_time', 6_051), ended('runtime_work', 849)];
    // run-controller does not know of the exit yet: of its 12 seconds of runtime, 2 came after it.
    expect(told(IN_RUNTIME, over)).toMatchObject({
      stages: [...BEFORE_THE_RUNTIME, ...split, current('continuo_end', 2_000)], whole_milliseconds: 21_000,
    });
    // Its answer is older than the exit.
    expect(told(telemetryOf([...BEFORE_THE_RUNTIME, current('runtime', 8_000)], 17_000), over)).toMatchObject({
      stages: [...BEFORE_THE_RUNTIME, ...split, current('continuo_end', 0)], whole_milliseconds: 19_000,
    });
    // It knows of the exit, and of the time since.
    expect(told(IN_CONTINUO_END, { ...over, warehouse_time_milliseconds: 38_151 })).toMatchObject({
      stages: [
        ...BEFORE_THE_RUNTIME, ended('runtime_start', 3_100), ended('warehouse_time', 38_151), ended('runtime_work', 849),
        current('continuo_end', 4_000),
      ],
      whole_milliseconds: 55_100,
    });
  });

  it('keeps the time after the last numbers as runtime with no breakdown once they stay away', () => {
    const inRuntimeFor = (ms: number) => telemetryOf([...BEFORE_THE_RUNTIME, current('runtime', ms)], 9_000 + ms);
    expect(told(inRuntimeFor(24_000)).stages.at(-1)).toEqual(ended('runtime_work', 849));
    expect(told(inRuntimeFor(74_000))).toMatchObject({
      stages: [
        ...BEFORE_THE_RUNTIME, ended('runtime_start', 3_100), ended('warehouse_time', 10_051), ended('runtime_work', 849),
        current('runtime', 60_000),
      ],
      whole_milliseconds: 83_000,
    });
  });

  it('leaves the time that went to stages of unknown length in the whole time', () => {
    const telemetry = telemetryOf([unknown('continuo_wait'), unknown('kubernetes_wait'), ended('kubernetes_start', 3_000), current('runtime', 12_000)], 20_000);
    expect(told(telemetry)).toMatchObject({
      stages: [
        unknown('continuo_wait'), unknown('kubernetes_wait'), ended('kubernetes_start', 3_000),
        ended('runtime_start', 3_100), current('warehouse_time', 10_051), ended('runtime_work', 849),
      ],
      whole_milliseconds: 22_000,
    });
  });

  it('changes nothing of an attempt that has ended or that was never dispatched', () => {
    const over = anAttempt({ status: 'succeeded', telemetry: EVERY_STAGE_KNOWN });
    expect(withLiveNumbers(over, LIVE_NUMBERS)).toBe(over);
    const refused = anAttempt({ status: 'dispatched', telemetry: null });
    expect(withLiveNumbers(refused, LIVE_NUMBERS)).toBe(refused);
  });
});
