import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, it, expect } from 'vitest';
import {
  formatMemoryLimit, formatMilliseconds, runtimeName, sharedRuntimeName, splitTime, stageLabel, stageParts, systemOf, SYSTEMS, systemTimeText,
} from '../../../src/client/attempt-stages/stages';
import { ATTEMPT_STAGES, NODE_TYPES } from '../../../src/server/generated/vocabulary.gen';
import type { AttemptTelemetry, StageTime, TaskAttempt } from '../../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, END_UNSEEN, EVERY_STAGE_KNOWN, IN_CONTINUO_END, IN_KUBERNETES_START, IN_RUNTIME,
  NO_BREAKDOWN, NOTHING_KEPT, UNKNOWN_TWICE,
} from '../fixtures/attempt-telemetry';

// Attempts and how their time splits up, which a test of run-controller reads too.
const SPLIT_CASES: {
  name: string;
  attempts: { stages: Pick<StageTime, 'stage' | 'milliseconds'>[]; whole_milliseconds: number; end_recorded: boolean }[];
  split: Record<string, unknown>;
}[] = JSON.parse(readFileSync(
  fileURLToPath(new URL('../../../../run-controller/domain/stages/testdata/time_split.json', import.meta.url)), 'utf8',
)).cases;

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

describe('formatMemoryLimit', () => {
  it.each([
    [1_073_741_824, '1 GiB'],
    [68_719_476_736, '64 GiB'],
    [536_870_912, '512 MiB'],
    [1_610_612_736, '1536 MiB'],
    [1_000_000_000, '953.7 MiB'],
  ])('writes %d bytes as %s', (bytes, text) => {
    expect(formatMemoryLimit(bytes)).toBe(text);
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
      ['warehouse time', 'warehouse'],
      ['runtime work', 'runtime'],
      ['runtime', 'runtime'],
      ['continuo end', 'continuo'],
    ]);
  });

  it("names the runtime's stages after the node's runtime when that is known", () => {
    const names = (runtime: 'dbt' | 'Python') => (
      ['runtime_start', 'warehouse_time', 'runtime_work', 'runtime'].map(stage => stageLabel(stage, runtime))
    );
    expect(names('dbt')).toEqual(['dbt start', 'warehouse time', 'dbt work', 'dbt']);
    expect(names('Python')).toEqual(['Python start', 'warehouse time', 'Python work', 'Python']);
  });

  it('counts a stage it does not know, sent by a newer server, as the runtime', () => {
    expect([stageLabel('log_upload'), systemOf('log_upload')]).toEqual(['log upload', 'runtime']);
  });
});

describe('runtimeName', () => {
  it('names the runtime of each type of node', () => {
    expect(Object.fromEntries(NODE_TYPES.map(type => [type, runtimeName(type)]))).toEqual({
      'dbt-model': 'dbt', 'dbt-seed': 'dbt', 'dbt-snapshot': 'dbt', 'dbt-test': 'dbt',
      'python-node': 'Python', 'python-csv': 'Python', 'python-api': 'Python',
      'unknown-external': 'runtime',
    });
  });

  it('says "runtime" for a type nobody told, and for one it does not know', () => {
    expect([undefined, '', 'spark-job', 'toString'].map(runtimeName)).toEqual(['runtime', 'runtime', 'runtime', 'runtime']);
  });

  it('names the one runtime that rows share, whatever rows of unknown type stand between them', () => {
    expect(sharedRuntimeName(['runtime', 'dbt', 'dbt'])).toBe('dbt');
    expect(sharedRuntimeName(['Python', 'dbt'])).toBe('runtime');
    expect(sharedRuntimeName(['runtime'])).toBe('runtime');
    expect(sharedRuntimeName([])).toBe('runtime');
  });
});

describe('splitTime', () => {
  const ended = (telemetry: AttemptTelemetry | null) => anAttempt({ telemetry });
  const running = (telemetry: AttemptTelemetry) => anAttempt({ status: 'running', telemetry });
  // The whole time of the attempts, and what the column of each system says of them.
  const split = (...attempts: TaskAttempt[]) => {
    const time = splitTime(attempts);
    return time && [time.whole, ...SYSTEMS.map(system => systemTimeText(time, system))];
  };

  it('splits the time by continuo, Kubernetes, the runtime and the warehouse', () => {
    expect(SYSTEMS).toEqual(['continuo', 'Kubernetes', 'runtime', 'warehouse']);
    expect(split(ended(EVERY_STAGE_KNOWN))).toEqual([48_300, '2.920s', '3.380s', '6.400s', '35.600s']);
  });

  it('adds up every attempt of a task', () => {
    expect(split(ended(EVERY_STAGE_KNOWN), running(IN_KUBERNETES_START))).toEqual([57_300, '3.010s', '12.290s', '6.400s', '35.600s']);
  });

  it('says "no breakdown" where nobody told how the runtime splits, and never a time or a dash for the warehouse', () => {
    expect(split(ended(NO_BREAKDOWN))).toEqual([48_300, '2.920s', '3.380s', '42.000s (no breakdown)', 'no breakdown']);
  });

  it('keeps what is known beside what has no breakdown', () => {
    expect(split(ended(NO_BREAKDOWN), ended(EVERY_STAGE_KNOWN))).toEqual([
      96_600, '5.840s', '6.760s', '6.400s + 42.000s (no breakdown)', '35.600s + no breakdown',
    ]);
  });

  it('says "no breakdown yet" while the attempt goes on, as its split comes with its end', () => {
    expect(split(running(IN_RUNTIME))).toEqual([21_000, '90ms', '8.910s', '12.000s (no breakdown yet)', 'no breakdown yet']);
    expect(split(running(IN_CONTINUO_END))).toEqual([55_000, '4.090s', '8.910s', '42.000s (no breakdown yet)', 'no breakdown yet']);
    // The first attempt has ended, so part of the time gets no breakdown any more.
    expect(split(ended(NO_BREAKDOWN), running(IN_RUNTIME))).toEqual([
      69_300, '3.010s', '12.290s', '54.000s (no breakdown)', 'no breakdown',
    ]);
  });

  it('has no time to write for a system the attempt has not reached, not even 0', () => {
    expect(split(running(IN_KUBERNETES_START))).toEqual([9_000, '90ms', '8.910s', null, null]);
  });

  it('says that a system has an unknown part, or is unknown', () => {
    expect(split(ended(CONTINUO_LEASE_WAIT_UNKNOWN))).toEqual([46_800, '1.420s + unknown', '3.380s', '6.400s', '35.600s']);
    expect(split(ended(NOTHING_KEPT))).toEqual([48_300, '1.300s + unknown', 'unknown', '42.000s (no breakdown)', 'no breakdown']);
    expect(split(ended(END_UNSEEN))).toEqual([300_000, '120ms + unknown', '3.380s', 'unknown', 'unknown']);
    expect(split(ended(NO_BREAKDOWN), ended(END_UNSEEN))?.slice(3)).toEqual(['42.000s (no breakdown) + unknown', 'no breakdown + unknown']);
  });

  it('has nothing to split when no attempt was dispatched', () => {
    expect(split()).toBeNull();
    expect(split(ended(null))).toBeNull();
  });

  it.each(SPLIT_CASES)('adds up as run-controller does: $name', ({ attempts, split }) => {
    const time = splitTime(attempts.map(({ stages, whole_milliseconds, end_recorded }) => ended({
      ...EVERY_STAGE_KNOWN, whole_milliseconds,
      stages: stages.map(s => ({ ...s, state: s.milliseconds === null ? 'unknown' : 'ended' })),
      end_recorded_at: end_recorded ? EVERY_STAGE_KNOWN.end_recorded_at : null,
    })))!;
    expect({
      whole: time.whole,
      continuo: time.systems.continuo,
      kubernetes: time.systems.Kubernetes,
      runtime: time.systems.runtime,
      warehouse: time.systems.warehouse,
      no_breakdown: time.noBreakdown && time.noBreakdown.milliseconds,
      unknown: time.unknown,
      whole_incomplete: time.wholeIncomplete,
    }).toEqual(split);
  });
});

describe('stageParts', () => {
  const parts = (telemetry: AttemptTelemetry, live = false) => (
    stageParts(telemetry, live, 'dbt').map(p => [p.kind, p.milliseconds, p.text])
  );

  it('holds one part per stage, in the order they happened', () => {
    expect(parts(EVERY_STAGE_KNOWN)).toEqual([
      ['continuo', 1_500, 'continuo lease wait 1.500s'],
      ['continuo', 120, 'continuo wait 120ms'],
      ['Kubernetes', 400, 'Kubernetes wait 400ms'],
      ['Kubernetes', 2_980, 'Kubernetes start 2.980s'],
      ['runtime', 3_100, 'dbt start 3.100s'],
      ['warehouse', 35_600, 'warehouse time 35.600s'],
      ['runtime', 3_300, 'dbt work 3.300s'],
      ['continuo', 1_300, 'continuo end 1.300s'],
    ]);
  });

  it('makes the runtime one part of its own kind, marked "no breakdown", when nobody told how it splits', () => {
    expect(parts(NO_BREAKDOWN).slice(4)).toEqual([
      ['no breakdown', 42_000, 'dbt (no breakdown) 42.000s'],
      ['continuo', 1_300, 'continuo end 1.300s'],
    ]);
  });

  it('marks the runtime of an attempt that goes on "no breakdown yet", also when it has exited', () => {
    expect(parts(IN_RUNTIME, true)[3]).toEqual(['no breakdown', 12_000, 'dbt (no breakdown yet) 12.000s so far']);
    expect(parts(IN_CONTINUO_END, true).slice(3)).toEqual([
      ['no breakdown', 42_000, 'dbt (no breakdown yet) 42.000s'],
      ['continuo', 4_000, 'continuo end 4.000s so far'],
    ]);
  });

  it('says that the stage a running attempt is in goes on', () => {
    expect(parts(IN_KUBERNETES_START, true)).toEqual([
      ['continuo', 90, 'continuo wait 90ms'],
      ['Kubernetes', 1_910, 'Kubernetes wait 1.910s'],
      ['Kubernetes', 7_000, 'Kubernetes start 7.000s so far'],
    ]);
    expect(stageParts(IN_KUBERNETES_START, true, 'dbt').map(p => p.current)).toEqual([false, false, true]);
  });

  it('holds an unknown continuo lease wait as a part with no length, as it is not in the whole time', () => {
    expect(parts(CONTINUO_LEASE_WAIT_UNKNOWN)[0]).toEqual(['unknown', 0, 'continuo lease wait unknown']);
  });

  it('joins unknown stages that follow each other into one part, with the time they took together', () => {
    expect(parts(NOTHING_KEPT)).toEqual([
      ['unknown', 0, 'continuo lease wait unknown'],
      ['unknown', 5_000, 'continuo wait, Kubernetes wait and Kubernetes start unknown (5.000s together)'],
      ['no breakdown', 42_000, 'dbt (no breakdown) 42.000s'],
      ['continuo', 1_300, 'continuo end 1.300s'],
    ]);
    expect(parts(END_UNSEEN)[4]).toEqual(['unknown', 296_500, 'dbt (no breakdown) and continuo end unknown (4m 56.500s together)']);
  });

  it('gives each of two unknown parts half of the unknown time, and no number, as nobody told how much each took', () => {
    expect(parts(UNKNOWN_TWICE)).toEqual([
      ['unknown', 30_000, 'continuo wait and Kubernetes wait unknown'],
      ['Kubernetes', 3_000, 'Kubernetes start 3.000s'],
      ['unknown', 30_000, 'dbt (no breakdown) and continuo end unknown'],
    ]);
  });
});
