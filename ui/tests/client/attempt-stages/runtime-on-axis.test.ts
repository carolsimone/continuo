import { describe, expect, it } from 'vitest';
import { liveQueries, withLiveNumbers } from '../../../src/client/attempt-stages/live-numbers';
import { gapBefore, runtimeOnAxis } from '../../../src/client/attempt-stages/runtime-on-axis';
import type { Stretch } from '../../../src/client/attempt-stages/stages';
import type { AttemptQueries, AttemptTelemetry, LiveTelemetry, StageTime } from '../../../src/client/types';
import { anAttempt, ended, IN_RUNTIME, LIVE_NUMBERS, SEED_ENDED, telemetryOf, unknown } from '../fixtures/attempt-telemetry';
import { aQuery, listOf, SEED_QUERIES } from '../fixtures/query-list';

// Stretches as [start, end], to the millisecond.
const ends = (stretches: Stretch[] | undefined) =>
  stretches?.map(({ start, length }) => [Math.round(start), Math.round(start + length)]);
const sum = (stretches: Stretch[] = []) => Math.round(stretches.reduce((total, { length }) => total + length, 0));
const query = (position: number, sent: number, milliseconds: number, beforeCode = false) =>
  aQuery(position, 'SELECT', milliseconds, { sent_after_milliseconds: sent, before_code_start: beforeCode });

// An attempt whose main container started after one second, with what the pod told of its runtime:
// its stages and when its code started, in milliseconds after the container did.
const AT = Date.parse('2026-12-26T06:00:00.000Z');
const ran = (runtime: StageTime[], code: number | null, over: Partial<AttemptTelemetry> = {}) => {
  const stages = [ended('kubernetes_start', 1_000), ...runtime, ended('continuo_end', 500)];
  return telemetryOf(stages, stages.reduce((total, s) => total + (s.milliseconds ?? 0), 0), {
    main_container_started_at: new Date(AT).toISOString(),
    code_started_at: code === null ? null : new Date(AT + code).toISOString(), ...over,
  });
};
const split = (start: number, warehouse: number, work: number) =>
  [ended('runtime_start', start), ended('warehouse_time', warehouse), ended('runtime_work', work)];

describe('runtimeOnAxis', () => {
  it('puts the stages of the runtime where they were: the green parts and the queries add up to the times of their stages', () => {
    const { start, codeStart, stretches, outsideWaits } = runtimeOnAxis(SEED_ENDED, SEED_QUERIES)!;
    expect([start, Math.round(codeStart!)]).toEqual([19_056, 23_758]);
    expect(ends(stretches.runtime_start)).toEqual([
      [19_056, 23_465], [23_507, 23_612], [23_635, 23_675], [23_707, 23_727], [23_730, 23_758],
    ]);
    expect(ends(stretches.warehouse_time)).toEqual([
      [23_465, 23_507], [23_612, 23_635], [23_675, 23_707], [23_727, 23_730], [23_868, 23_887], [23_907, 23_912],
      [24_574, 24_615], [24_673, 24_687], [24_709, 24_734],
    ]);
    expect(ends(stretches.runtime_work)).toEqual([
      [23_758, 23_868], [23_887, 23_907], [23_912, 24_574], [24_615, 24_673], [24_687, 24_709], [24_734, 25_344],
    ]);
    const told = SEED_ENDED.stages.slice(4, 7).map(({ milliseconds }) => milliseconds!);
    const drawn = [stretches.runtime_start, stretches.warehouse_time, stretches.runtime_work].map(sum);
    drawn.forEach((milliseconds, i) => expect(Math.abs(milliseconds - told[i])).toBeLessThanOrEqual(1));
    expect(outsideWaits).toBe('runtime');
  });

  it('makes queries that waited at the same time one stretch, in whatever order they are listed', () => {
    // The second is sent and answered while the first waits, and the third is sent before its end.
    const queries = [query(1, 100, 500), query(2, 200, 100), query(3, 550, 250), query(4, 900, 50)];
    for (const listed of [queries, [...queries].reverse()]) {
      const { stretches } = runtimeOnAxis(ran(split(50, 750, 200), 50), listOf(listed))!;
      expect(ends(stretches.warehouse_time)).toEqual([[1_100, 1_800], [1_900, 1_950]]);
      expect(ends(stretches.runtime_work)).toEqual([[1_050, 1_100], [1_800, 1_900], [1_950, 2_000]]);
    }
  });

  it('cuts both green stages by a query that waited while the code started', () => {
    const { codeStart, stretches } = runtimeOnAxis(ran(split(300, 400, 300), 500), listOf([query(1, 300, 400, true)]))!;
    expect(codeStart).toBe(1_500);
    expect(ends(stretches.runtime_start)).toEqual([[1_000, 1_300]]);
    expect(ends(stretches.runtime_work)).toEqual([[1_700, 2_000]]);
  });

  // The pod tells the start of its container and the start of the code in different messages, each
  // with a clock offset of its own.
  it.each([-400, -20, 20, 900])('starts the code when the one clock of the pod says so, when the told moment is off by %i ms', (off) => {
    // The runtime started for 200ms, with a query of 100ms in it, and its code started at 300ms.
    const telemetry = ran(split(200, 300, 300), 300 + off);
    const whole = listOf([query(1, 50, 100, true), query(2, 400, 200)]);
    const { codeStart, stretches } = runtimeOnAxis(telemetry, whole)!;
    expect(codeStart).toBe(1_300);
    expect(ends(stretches.runtime_start)).toEqual([[1_000, 1_050], [1_150, 1_300]]);
    expect(ends(stretches.runtime_work)).toEqual([[1_300, 1_400], [1_600, 1_800]]);
    // Without the queries it is within what the clock leaves open: after 200ms, and before 500ms.
    expect(runtimeOnAxis(telemetry, undefined)!.codeStart).toBe(1_000 + Math.min(Math.max(300 + off, 200), 500));
  });

  it('starts the code before a query sent after it, also while an earlier one still waits', () => {
    // The code started at 200ms, and the pod told it 250ms too late.
    const list = listOf([query(1, 100, 400, true), query(2, 250, 350)]);
    expect(runtimeOnAxis(ran(split(100, 500, 400), 450), list)!.codeStart).toBe(1_250);
  });

  it('starts the code after a query that ended just before, when the told moment is off', () => {
    // The code started 3ms after the answer, and the pod told it 300ms too early.
    const telemetry = ran(split(303, 400, 297), 403);
    expect(runtimeOnAxis(telemetry, listOf([query(1, 300, 400, true)]))!.codeStart).toBe(1_703);
  });

  it('runs the start to the exit of a runtime whose code never started', () => {
    const { codeStart, stretches } = runtimeOnAxis(
      ran([ended('runtime_start', 900), ended('warehouse_time', 100)], null), listOf([query(1, 400, 100, true)]),
    )!;
    expect(codeStart).toBeNull();
    expect(ends(stretches.runtime_start)).toEqual([[1_000, 1_400], [1_500, 2_000]]);
    expect(stretches.runtime_work).toBeUndefined();
  });

  describe('when not every query is known', () => {
    const LIST = listOf([query(1, 100, 300, true), query(4, 600, 200)]);
    const WHOLE = ran(split(150, 520, 330), 450);

    it('says that a query can have waited between the listed ones, when the attempt sent more of them', () => {
      const { stretches, outsideWaits } = runtimeOnAxis(ran(split(200, 500, 300), 450), { ...LIST, total_count: 3 })!;
      expect(outsideWaits).toBe('no breakdown');
      expect(ends(stretches.runtime_start)).toEqual([[1_000, 1_100], [1_400, 1_450]]);
      expect(ends(stretches.warehouse_time)).toEqual([[1_100, 1_400], [1_600, 1_800]]);
      expect(ends(stretches.runtime_work)).toEqual([[1_450, 1_600], [1_800, 2_000]]);
    });

    it.each([
      ['too early', 200, 1_320],
      ['too late', 690, 1_600],
      ['between the two', 450, 1_450],
    ])('keeps the start of the code between the queries sent before it and after it, when the told moment is %s', (_, told, codeStart) => {
      const list = { ...listOf([query(1, 300, 50, true), query(2, 320, 50, true), query(4, 600, 100)]), total_count: 9 };
      expect(runtimeOnAxis(ran(split(200, 500, 300), told), list)!.codeStart).toBe(codeStart);
    });

    it('says so too when the listed ones waited less than the warehouse time, as after a kill while one waited', () => {
      expect(runtimeOnAxis(WHOLE, LIST)!.outsideWaits).toBe('no breakdown');
      // The times come in whole milliseconds, so they can differ by a few.
      expect(runtimeOnAxis(ran(split(200, 502, 298), 450), LIST)!.outsideWaits).toBe('runtime');
    });

    it.each([
      ['lost', { ...LIST, state: 'lost', queries: [] }],
      ['deleted', { ...LIST, state: 'deleted', queries: [] }],
      ['not read', undefined],
    ] as [string, AttemptQueries | undefined][])('has no place for the warehouse time, which lies somewhere in the start and the work, when the list is %s', (_, list) => {
      const { stretches, outsideWaits } = runtimeOnAxis(WHOLE, list)!;
      expect(stretches.warehouse_time).toEqual([]);
      expect(ends(stretches.runtime_start)).toEqual([[1_000, 1_450]]);
      expect(ends(stretches.runtime_work)).toEqual([[1_450, 2_000]]);
      expect(outsideWaits).toBe('no breakdown');
    });
  });

  it('has no places when nobody told how the runtime splits, or where it starts', () => {
    expect(runtimeOnAxis(IN_RUNTIME, undefined)).toBeNull();
    const nobodyKnowsWhere = telemetryOf(
      [unknown('kubernetes_wait'), ended('kubernetes_start', 1_000), ...split(100, 0, 200), unknown('continuo_end')], 5_000,
    );
    expect(runtimeOnAxis(nobodyKnowsWhere, undefined)).toBeNull();
  });

  it('has no place for a stage whose length nobody told', () => {
    const stages = [ended('kubernetes_start', 1_000), ended('runtime_start', 300), unknown('warehouse_time'), unknown('runtime_work'), unknown('continuo_end')];
    const telemetry = telemetryOf(stages, 9_000, {
      main_container_started_at: new Date(AT).toISOString(), code_started_at: new Date(AT + 400).toISOString(),
    });
    const { stretches } = runtimeOnAxis(telemetry, listOf([query(1, 200, 100, true)]))!;
    expect(ends(stretches.runtime_start)).toEqual([[1_000, 1_200], [1_300, 1_400]]);
    expect(stretches.warehouse_time).toBeUndefined();
    expect(stretches.runtime_work).toBeUndefined();
  });

  describe('of an attempt that runs', () => {
    // Its main container started 9 seconds after the attempt, and has run for 14.
    const live = (over: Partial<LiveTelemetry> = {}, telemetry: Partial<AttemptTelemetry> = {}) => {
      const attempt = withLiveNumbers(
        anAttempt({ attempt: 1, status: 'running', telemetry: { ...IN_RUNTIME, ...telemetry } }), { ...LIVE_NUMBERS, ...over },
      );
      return runtimeOnAxis(attempt.telemetry!, liveQueries(attempt.telemetry!.live!))!;
    };
    const CODE_TOLD = { main_container_started_at: new Date(AT).toISOString(), code_started_at: new Date(AT + 3_351).toISOString() };

    it('has the queries that ended and the one that waits now', () => {
      const { stretches, outsideWaits } = live({}, CODE_TOLD);
      expect(ends(stretches.warehouse_time)).toEqual([[11_100, 11_351], [13_200, 23_000]]);
      expect(ends(stretches.runtime_start)).toEqual([[9_000, 11_100], [11_351, 12_351]]);
      expect(ends(stretches.runtime_work)).toEqual([[12_351, 13_200]]);
      expect(outsideWaits).toBe('runtime');
    });

    it('works the start of the code out until run-controller tells it', () => {
      expect(live().codeStart).toBe(12_351);
      expect(live().stretches).toEqual(live({}, CODE_TOLD).stretches);
    });

    it('does not guess the start of the code when a query may be missing', () => {
      const { codeStart, stretches } = live({ query_totals: [{ kind: 'SELECT', count: 2, milliseconds: 251, rows: 14 }] });
      expect(codeStart).toBeNull();
      expect([stretches.runtime_start, stretches.runtime_work]).toEqual([[], []]);
      expect(ends(stretches.warehouse_time)).toEqual([[11_100, 11_351], [13_200, 23_000]]);
    });

    it('is the runtime\'s own time alone until the first query is sent', () => {
      const noQuery = { warehouse_time_milliseconds: 0, waiting: null, query_totals: [], queries: [] };
      const starts = live({ ...noQuery, stage: 'runtime_start', runtime_start_milliseconds: 2_600, runtime_work_milliseconds: null });
      expect([ends(starts.stretches.runtime_start), starts.outsideWaits]).toEqual([[[9_000, 11_600]], 'runtime']);
      // The code has started, and run-controller has not told when.
      const works = live({ ...noQuery, stage: 'runtime_work', runtime_start_milliseconds: 2_600, runtime_work_milliseconds: 400 });
      expect([ends(works.stretches.runtime_start), ends(works.stretches.runtime_work), works.outsideWaits])
        .toEqual([[[9_000, 11_600]], [[11_600, 12_000]], 'runtime']);
    });

    it('runs the start to now while the code has not started', () => {
      const { stretches } = live({
        stage: 'runtime_start', runtime_start_milliseconds: 2_600, warehouse_time_milliseconds: 251, runtime_work_milliseconds: null, waiting: null,
      });
      expect(ends(stretches.runtime_start)).toEqual([[9_000, 11_100], [11_351, 11_851]]);
      expect(stretches.runtime_work).toBeUndefined();
    });
  });
});

describe('gapBefore', () => {
  const waits = [{ start: 100, length: 300 }, { start: 600, length: 200 }];

  it('is the time in which no query waited before a query, and nothing for the first one', () => {
    expect(gapBefore({ start: 600, length: 200 }, waits)).toEqual({ start: 400, length: 200 });
    expect(gapBefore({ start: 100, length: 300 }, waits)).toBeNull();
  });

  it('is nothing for a query sent while another one waited', () => {
    expect(gapBefore({ start: 200, length: 50 }, waits)).toBeNull();
    expect(gapBefore({ start: 400, length: 10 }, [{ start: 100, length: 310 }])).toBeNull();
  });
});
