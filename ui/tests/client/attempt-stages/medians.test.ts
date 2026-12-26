import { describe, expect, it } from 'vitest';
import { p95WholeTime, wholeMedianText } from '../../../src/client/attempt-stages/medians';
import type { NodeMedians, TaskAttempt } from '../../../src/client/types';
import { anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, END_NOT_RECORDED, ended, IN_RUNTIME, MEDIANS, telemetryOf } from '../fixtures/attempt-telemetry';

describe('wholeMedianText', () => {
  const of = (runs: number, median: NodeMedians['whole_milliseconds']) => wholeMedianText({ ...MEDIANS, runs, whole_milliseconds: median });

  it('says which runs the median is of', () => {
    expect(of(10, { value: 41_500, runs: 10 })).toBe('median 41.500s (last 10 succeeded runs)');
    expect(of(4, { value: 82_310, runs: 4 })).toBe('median 1m 22.310s (last 4 succeeded runs)');
    expect(of(1, { value: 850, runs: 1 })).toBe('median 850ms (last succeeded run)');
    expect(of(10, { value: 41_500, runs: 7 })).toBe('median 41.500s (7 of the last 10 succeeded runs)');
  });

  it('is a dash when no succeeded run has a whole time, or none succeeded', () => {
    expect(of(10, null)).toBe('median —');
    expect(of(0, null)).toBe('median —');
    expect(wholeMedianText(undefined)).toBe('median —');
  });
});

describe('p95WholeTime', () => {
  const took = (milliseconds: number, over: Partial<TaskAttempt> = {}) =>
    anAttempt({ telemetry: telemetryOf([ended('runtime', milliseconds)], milliseconds), ...over });

  it('is the 95th percentile of the whole times of the runs that succeeded, whatever order they come in', () => {
    const times = [10_000, 100_000, 10_000, 10_000];
    expect(p95WholeTime(times.map(ms => [took(ms)]))).toBe(86_500); // 10 + 0.85 * 90
    expect(p95WholeTime([...times].reverse().map(ms => [took(ms)]))).toBe(86_500);
  });

  it('reads the attempt that succeeded, and leaves out what has no whole time', () => {
    expect(p95WholeTime([
      [took(900_000, { status: 'failed' }), took(20_000, { attempt: 1 })],
      [took(900_000, { status: 'failed' })],
      [anAttempt({ status: 'running', telemetry: IN_RUNTIME })],
      [anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })],
      [anAttempt({ attempt: 1, telemetry: END_NOT_RECORDED })],
      [anAttempt({ telemetry: null })],
      [],
    ])).toBe(20_000);
    expect(p95WholeTime([[]])).toBeNull();
    expect(p95WholeTime([[anAttempt({ attempt: 1, telemetry: END_NOT_RECORDED })]])).toBeNull();
  });
});
