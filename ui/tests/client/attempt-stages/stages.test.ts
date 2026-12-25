import { describe, it, expect } from 'vitest';
import {
  formatMilliseconds, splitTime, stageLabel, stageParts, systemOf, systemTimeText,
} from '../../../src/client/attempt-stages/stages';
import { ATTEMPT_STAGES } from '../../../src/server/generated/vocabulary.gen';
import type { AttemptTelemetry } from '../../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, END_UNSEEN, EVERY_STAGE_KNOWN, IN_CONTINUO_END, IN_KUBERNETES_START, IN_RUNTIME,
  NO_BREAKDOWN, NOTHING_KEPT, UNKNOWN_TWICE,
} from '../fixtures/attempt-telemetry';

describe('formatMilliseconds', () => {
  it.each([
    [0, '0ms'],
    [850, '850ms'],
    [1_000, '1.000s'],
    [41_027, '41.027s'],
    [59_999, '59.999s'],
    [60_000, '1m 0.000s'],
    [82_310, '1m 22.310s'],
    [3_723_004, '1h 2m 3.004s'],
    [180_000_001, '50h 0m 0.001s'],
  ])('writes %i ms as %s, to the millisecond', (ms, text) => {
    expect(formatMilliseconds(ms)).toBe(text);
  });
});

describe('the stages of an attempt', () => {
  it('names each stage as the glossary does, with the system that spends it', () => {
    expect(ATTEMPT_STAGES.map((stage) => [stageLabel(stage), systemOf(stage)])).toEqual([
      ['continuo lease wait', 'continuo'],
      ['continuo wait', 'continuo'],
      ['Kubernetes wait', 'Kubernetes'],
      ['Kubernetes start', 'Kubernetes'],
      ['runtime start', 'runtime'],
      ['warehouse time', 'runtime'],
      ['runtime work', 'runtime'],
      ['runtime', 'runtime'],
      ['continuo end', 'continuo'],
    ]);
  });

  it('counts a stage it does not know, sent by a newer server, as the runtime', () => {
    expect([stageLabel('log_upload'), systemOf('log_upload')]).toEqual(['log upload', 'runtime']);
  });
});

describe('splitTime', () => {
  const split = (...telemetries: (AttemptTelemetry | null)[]) => {
    const time = splitTime(telemetries.map((telemetry, attempt) => anAttempt({ attempt, telemetry })));
    if (!time) return null;
    const { continuo, Kubernetes, runtime } = time.systems;
    return {
      whole: time.whole,
      systems: [continuo, Kubernetes, runtime].map(systemTimeText),
      unknown: time.unknown,
      continuoLeaseWaitUnknown: time.continuoLeaseWaitUnknown,
    };
  };

  it("adds up each system's stages, the same whether the runtime is split or not", () => {
    const time = { whole: 48_300, systems: ['2.920s', '3.380s', '42.000s'], unknown: 0, continuoLeaseWaitUnknown: false };
    expect(split(EVERY_STAGE_KNOWN)).toEqual(time);
    expect(split(NO_BREAKDOWN)).toEqual(time);
  });

  it('adds up every attempt of a task', () => {
    expect(split(EVERY_STAGE_KNOWN, IN_KUBERNETES_START)).toEqual({
      whole: 57_300, systems: ['3.010s', '12.290s', '42.000s'], unknown: 0, continuoLeaseWaitUnknown: false,
    });
  });

  it('writes a dash for a system the attempt has not reached, never 0', () => {
    expect(split(IN_KUBERNETES_START)?.systems).toEqual(['90ms', '8.910s', '—']);
  });

  it('says that a system has an unknown part, or is unknown', () => {
    expect(split(CONTINUO_LEASE_WAIT_UNKNOWN)).toEqual({
      whole: 46_800, systems: ['1.420s + unknown', '3.380s', '42.000s'], unknown: 0, continuoLeaseWaitUnknown: true,
    });
    expect(split(NOTHING_KEPT)).toEqual({
      whole: 48_300, systems: ['1.300s + unknown', 'unknown', '42.000s'], unknown: 5_000, continuoLeaseWaitUnknown: true,
    });
    expect(split(END_UNSEEN)).toEqual({
      whole: 300_000, systems: ['120ms + unknown', '3.380s', 'unknown'], unknown: 296_500, continuoLeaseWaitUnknown: false,
    });
  });

  it('has nothing to split when no attempt was dispatched', () => {
    expect(split()).toBeNull();
    expect(split(null)).toBeNull();
  });
});

describe('stageParts', () => {
  const parts = (telemetry: AttemptTelemetry, live = false) => (
    stageParts(telemetry, live).map(p => [p.system, p.milliseconds, p.text])
  );

  it('holds one part per stage, in the order they happened', () => {
    expect(parts(EVERY_STAGE_KNOWN)).toEqual([
      ['continuo', 1_500, 'continuo lease wait 1.500s'],
      ['continuo', 120, 'continuo wait 120ms'],
      ['Kubernetes', 400, 'Kubernetes wait 400ms'],
      ['Kubernetes', 2_980, 'Kubernetes start 2.980s'],
      ['runtime', 3_100, 'runtime start 3.100s'],
      ['runtime', 35_600, 'warehouse time 35.600s'],
      ['runtime', 3_300, 'runtime work 3.300s'],
      ['continuo', 1_300, 'continuo end 1.300s'],
    ]);
  });

  it('marks the runtime of an ended attempt "no breakdown" when nobody told how it splits', () => {
    expect(parts(NO_BREAKDOWN).slice(4)).toEqual([
      ['runtime', 42_000, 'runtime (no breakdown) 42.000s'],
      ['continuo', 1_300, 'continuo end 1.300s'],
    ]);
  });

  it('gives the runtime of an attempt that goes on no mark, as its split comes with the end of the attempt', () => {
    expect(parts(IN_RUNTIME, true)[3]).toEqual(['runtime', 12_000, 'runtime 12.000s so far']);
    expect(parts(IN_CONTINUO_END, true).slice(3)).toEqual([
      ['runtime', 42_000, 'runtime 42.000s'],
      ['continuo', 4_000, 'continuo end 4.000s so far'],
    ]);
  });

  it('says that the stage a running attempt is in goes on', () => {
    expect(parts(IN_KUBERNETES_START, true)).toEqual([
      ['continuo', 90, 'continuo wait 90ms'],
      ['Kubernetes', 1_910, 'Kubernetes wait 1.910s'],
      ['Kubernetes', 7_000, 'Kubernetes start 7.000s so far'],
    ]);
    expect(stageParts(IN_KUBERNETES_START, true).map(p => p.current)).toEqual([false, false, true]);
  });

  it('holds an unknown continuo lease wait as a part with no length, as it is not in the whole time', () => {
    expect(parts(CONTINUO_LEASE_WAIT_UNKNOWN)[0]).toEqual(['unknown', 0, 'continuo lease wait unknown']);
  });

  it('joins unknown stages that follow each other into one part, with the time they took together', () => {
    expect(parts(NOTHING_KEPT)).toEqual([
      ['unknown', 0, 'continuo lease wait unknown'],
      ['unknown', 5_000, 'continuo wait, Kubernetes wait and Kubernetes start unknown (5.000s together)'],
      ['runtime', 42_000, 'runtime (no breakdown) 42.000s'],
      ['continuo', 1_300, 'continuo end 1.300s'],
    ]);
    expect(parts(END_UNSEEN)[4]).toEqual(['unknown', 296_500, 'runtime (no breakdown) and continuo end unknown (4m 56.500s together)']);
  });

  it('gives each of two unknown parts half of the unknown time, and no number, as nobody told how much each took', () => {
    expect(parts(UNKNOWN_TWICE)).toEqual([
      ['unknown', 30_000, 'continuo wait and Kubernetes wait unknown'],
      ['Kubernetes', 3_000, 'Kubernetes start 3.000s'],
      ['unknown', 30_000, 'runtime (no breakdown) and continuo end unknown'],
    ]);
  });
});
