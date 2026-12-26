import { describe, it, expect } from 'vitest';
import { kindLabel, computeNodeStats, formatDuration, formatRelative, groupRunsByImage } from '../../src/client/node-helpers';
import type { NodeRun } from '../../src/client/types';

const mkRun = (over: Partial<NodeRun>): NodeRun => ({
  run_id: 'r', schedule_name: 's', kind: 'cron', node_type: 'dbt-model',
  run_status: 'succeeded', task_id: 't',
  task_status: 'succeeded', attempt: 0, failure_class: null, failure_reason: null,
  image_tag: 'v1', operation: 'run',
  created_at: '2026-05-10T10:00:00Z',
  started_at: '2026-05-10T10:00:05Z',
  completed_at: '2026-05-10T10:01:00Z',
  error_message: null, log_s3_key: null, run_results_uri: null,
  ...over,
});

describe('kindLabel', () => {
  it.each([
    ['cron', 'Cron run'],
    ['manual', 'Manual run'],
    ['rerun', 'Rerun'],
    ['rebase', 'Rebase'],
    ['single_node_run', 'Single-node run'],
    ['promote_seed', 'Promote-seed run'],
  ])('%s → %s', (kind, expected) => {
    expect(kindLabel(kind)).toBe(expected);
  });

  it('unknown kind falls back to the raw string', () => {
    expect(kindLabel('weird')).toBe('weird');
  });
});

describe('computeNodeStats', () => {
  it('returns 0/null stats when given an empty array', () => {
    expect(computeNodeStats([])).toEqual({
      total: 0, successRatePct: null, medianDurationSec: null,
      p95DurationSec: null, lastStatus: null, lastRunAt: null,
    });
  });

  it('success rate ignores non-terminal task_status', () => {
    const runs = [
      mkRun({ task_status: 'succeeded' }),
      mkRun({ task_status: 'succeeded' }),
      mkRun({ task_status: 'failed' }),
      mkRun({ task_status: 'running', completed_at: null }),
    ];
    const stats = computeNodeStats(runs);
    expect(stats.total).toBe(4);
    expect(stats.successRatePct).toBe(67);
  });

  it('the median counts started_at → completed_at, and a run that has not ended adds nothing', () => {
    const runs = [
      mkRun({
        started_at: '2026-05-10T10:00:00Z',
        completed_at: '2026-05-10T10:01:00Z',
      }),
      mkRun({
        started_at: '2026-05-10T10:00:00Z',
        completed_at: '2026-05-10T10:03:00Z',
      }),
      mkRun({ task_status: 'running', started_at: null, completed_at: null }),
    ];
    expect(computeNodeStats(runs).medianDurationSec).toBe(120); // halfway between 60 and 180
  });

  // timed is a finished run created minute minutes after 10:00 that took sec
  // seconds.
  const timed = (minute: number, sec: number, over: Partial<NodeRun> = {}): NodeRun => {
    const start = Date.UTC(2026, 4, 10, 10, minute);
    return mkRun({
      task_id: `t${minute}`,
      created_at: new Date(start).toISOString(),
      started_at: new Date(start).toISOString(),
      completed_at: new Date(start + sec * 1000).toISOString(),
      ...over,
    });
  };

  it('one very slow run does not move the median', () => {
    const stats = computeNodeStats([timed(0, 10), timed(1, 10), timed(2, 10), timed(3, 100)]);
    expect(stats.medianDurationSec).toBe(10); // the average is 33
    expect(stats.p95DurationSec).toBe(86);
  });

  it('the median counts the 10 newest timed runs, whatever order they come in; p95 counts every run', () => {
    // Ten runs of 20 s, and before them eleven of 200 s.
    const newest = Array.from({ length: 10 }, (_, i) => timed(30 + i, 20));
    const older = Array.from({ length: 11 }, (_, i) => timed(i, 200));
    for (const runs of [[...newest, ...older], [...older, ...newest]]) {
      const stats = computeNodeStats(runs);
      expect(stats.medianDurationSec).toBe(20);
      expect(stats.p95DurationSec).toBe(200);
    }
  });

  it('a run with no duration takes no place among the 10', () => {
    // The two newest runs have no duration: one still runs, one was skipped.
    // The 10 before them are five of 20 s and five of 40 s, and the oldest
    // took 400 s: with 9 or 11 runs the median would be 20 or 40.
    const runs = [
      timed(50, 0, { task_status: 'running', completed_at: null }),
      timed(49, 0, { task_status: 'skipped', started_at: null, completed_at: null }),
      ...Array.from({ length: 5 }, (_, i) => timed(40 + i, 20)),
      ...Array.from({ length: 5 }, (_, i) => timed(30 + i, 40)),
      timed(0, 400),
    ];
    expect(computeNodeStats(runs).medianDurationSec).toBe(30);
  });
});

describe('formatDuration', () => {
  it.each([
    [0, '0s'],
    [45, '45s'],
    [90, '1m 30s'],
    [3661, '1h 1m'],
    [null, '—'],
  ])('%s → %s', (sec, expected) => {
    expect(formatDuration(sec as number | null)).toBe(expected);
  });
});

describe('formatRelative', () => {
  const now = new Date('2026-06-08T12:00:00Z');
  it('buckets seconds/minutes/hours/days', () => {
    expect(formatRelative('2026-06-08T11:59:30Z', now)).toBe('now');
    expect(formatRelative('2026-06-08T11:48:00Z', now)).toBe('12m ago');
    expect(formatRelative('2026-06-08T09:00:00Z', now)).toBe('3h ago');
    expect(formatRelative('2026-06-06T12:00:00Z', now)).toBe('2d ago');
  });
  it('returns dash for null/invalid', () => {
    expect(formatRelative(null, now)).toBe('—');
    expect(formatRelative('nonsense', now)).toBe('—');
  });
});

describe('computeNodeStats — extended fields', () => {
  const mkRunExt = (over: Partial<NodeRun>): NodeRun => ({
    run_id: 'r', schedule_name: 's', kind: 'cron', node_type: 'dbt-model', run_status: 'running',
    task_id: Math.random().toString(), task_status: 'succeeded', attempt: 0, failure_class: null, failure_reason: null,
    image_tag: '', operation: 'run', created_at: '2026-06-08T11:00:00Z',
    started_at: '2026-06-08T11:00:00Z', completed_at: '2026-06-08T11:00:10Z',
    error_message: null, log_s3_key: null, ...over,
  });
  it('computes p95, last status/run', () => {
    const runs = [
      mkRunExt({ task_status: 'failed', attempt: 2, created_at: '2026-06-08T11:30:00Z',
              started_at: '2026-06-08T11:30:00Z', completed_at: '2026-06-08T11:30:30Z' }),
      mkRunExt({ task_status: 'succeeded', attempt: 0 }),
    ];
    const s = computeNodeStats(runs);
    expect(s.total).toBe(2);
    expect(s.successRatePct).toBe(50);
    expect(s.p95DurationSec).toBe(29); // PERCENTILE_CONT interpolation: 10 + 0.95*20 = 29
    expect(s.lastStatus).toBe('failed');             // most recent by created_at
    expect(s.lastRunAt).toBe('2026-06-08T11:30:00Z');
  });
  it('empty runs -> null stats', () => {
    const s = computeNodeStats([]);
    expect(s.total).toBe(0);
    expect(s.successRatePct).toBeNull();
    expect(s.medianDurationSec).toBeNull();
    expect(s.p95DurationSec).toBeNull();
    expect(s.lastStatus).toBeNull();
  });
  it('counts skipped as a terminal non-success (matches server)', () => {
    const runs = [
      mkRunExt({ task_status: 'succeeded', attempt: 0 }),
      mkRunExt({ task_status: 'skipped', attempt: 0, started_at: null, completed_at: null,
              created_at: '2026-06-08T11:30:00Z' }),
    ];
    const s = computeNodeStats(runs);
    expect(s.successRatePct).toBe(50); // 1 succeeded of 2 terminal (skipped counts)
  });
});

describe('groupRunsByImage', () => {
  it('collapses runs sharing an image_tag into one group', () => {
    const runs = [
      mkRun({ run_id: 'a1', image_tag: 'img-a', created_at: '2026-05-10T10:00:00Z' }),
      mkRun({ run_id: 'a2', image_tag: 'img-a', created_at: '2026-05-09T10:00:00Z' }),
      mkRun({ run_id: 'b1', image_tag: 'img-b', created_at: '2026-05-08T10:00:00Z' }),
    ];
    const groups = groupRunsByImage(runs);
    expect(groups).toHaveLength(2);
    expect(groups[0]).toMatchObject({ imageTag: 'img-a', runCount: 2 });
    expect(groups[1]).toMatchObject({ imageTag: 'img-b', runCount: 1 });
  });

  it('represents each group by its most recent terminal run', () => {
    const runs = [
      mkRun({ run_id: 'older', image_tag: 'img',
              created_at: '2026-05-09T10:00:00Z', task_status: 'failed' }),
      mkRun({ run_id: 'newest', image_tag: 'img',
              created_at: '2026-05-10T10:00:00Z', task_status: 'succeeded' }),
    ];
    const [g] = groupRunsByImage(runs);
    expect(g.representativeRunId).toBe('newest');
    expect(g.status).toBe('succeeded');
    expect(g.lastRunAt).toBe('2026-05-10T10:00:00Z');
  });

  it('excludes runs whose source scheduler is not terminal', () => {
    const runs = [
      mkRun({ run_id: 'inflight', run_status: 'running', image_tag: 'img' }),
    ];
    expect(groupRunsByImage(runs)).toEqual([]);
  });

  it('includes a run whose source scheduler failed even if this node stayed pending', () => {
    const runs = [
      mkRun({ run_id: 'src-failed', run_status: 'failed', task_status: 'pending',
              image_tag: 'img' }),
    ];
    const groups = groupRunsByImage(runs);
    expect(groups).toHaveLength(1);
    expect(groups[0].representativeRunId).toBe('src-failed');
    expect(groups[0].status).toBe('pending');
  });


  it('orders groups by most recent run first', () => {
    const runs = [
      mkRun({ run_id: 'old', image_tag: 'old-img', created_at: '2026-01-01T00:00:00Z' }),
      mkRun({ run_id: 'new', image_tag: 'new-img', created_at: '2026-09-01T00:00:00Z' }),
    ];
    expect(groupRunsByImage(runs).map(g => g.imageTag)).toEqual(['new-img', 'old-img']);
  });
});
