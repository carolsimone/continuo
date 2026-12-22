import type { NodeRun } from './types';

export function kindLabel(kind: string): string {
  switch (kind) {
    case 'cron':            return 'Cron run';
    case 'manual':          return 'Manual run';
    case 'rerun':           return 'Rerun';
    case 'rebase':          return 'Rebase';
    case 'single_node_run': return 'Single-node run';
    case 'promote_seed':    return 'Promote-seed run';
    default:                return kind;
  }
}

export interface NodeStats {
  total: number;
  successRatePct: number | null;
  medianDurationSec: number | null;  // of the MEDIAN_RUNS newest ended runs that have a duration
  p95DurationSec: number | null;     // of every ended run that has a duration
  lastStatus: string | null;
  lastRunAt: string | null;
}

function isTerminal(r: NodeRun): boolean {
  const s = r.task_status;
  return s === 'succeeded' || s === 'failed' || s === 'cancelled' || s === 'skipped';
}

function durationSec(r: NodeRun): number | null {
  if (!r.started_at || !r.completed_at) return null;
  const ms = new Date(r.completed_at).getTime() - new Date(r.started_at).getTime();
  if (Number.isNaN(ms) || ms < 0) return null;
  return ms / 1000;
}

// Linear-interpolation percentile matching Postgres PERCENTILE_CONT, which
// computes the node list's median and p95, rounded to whole seconds; null when
// there is no duration.
function percentileCont(durations: number[], p: number): number | null {
  if (durations.length === 0) return null;
  const sortedAsc = [...durations].sort((a, b) => a - b);
  const pos = p * (sortedAsc.length - 1);
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  return Math.round(sortedAsc[lo] + (pos - lo) * (sortedAsc[hi] - sortedAsc[lo]));
}

// How many of a node's newest runs its median duration covers.
export const MEDIAN_RUNS = 10;

export function computeNodeStats(runs: NodeRun[]): NodeStats {
  if (runs.length === 0) {
    return { total: 0, successRatePct: null, medianDurationSec: null,
             p95DurationSec: null, lastStatus: null, lastRunAt: null };
  }

  const byRecent = [...runs].sort(
    (a, b) => new Date(b.created_at ?? 0).getTime() - new Date(a.created_at ?? 0).getTime());
  const last = byRecent[0];

  const terminal = byRecent.filter(isTerminal);
  const successRatePct = terminal.length === 0
    ? null
    : Math.round(terminal.filter(r => r.task_status === 'succeeded').length / terminal.length * 100);

  // Newest run first. A run with no duration, such as a skipped one, is not
  // there, so it takes no place among the MEDIAN_RUNS.
  const durations = terminal.map(durationSec).filter((d): d is number => d !== null);

  return {
    total: runs.length, successRatePct,
    medianDurationSec: percentileCont(durations.slice(0, MEDIAN_RUNS), 0.5),
    p95DurationSec: percentileCont(durations, 0.95),
    lastStatus: last.task_status || null, lastRunAt: last.created_at,
  };
}

// One distinct past image the node can be re-run with — an image_tag,
// plus the runs that used it.
export interface ImageGroup {
  imageTag: string;
  runCount: number;             // eligible runs sharing this image
  representativeRunId: string;  // the run a single-node run with this image executes against
  status: string;               // task_status of the representative run
  lastRunAt: string | null;     // created_at of the representative run
}

// Stale-mode (release_of_run) eligibility mirrors run-controller.StartSingleNodeRun's
// validation: the source RUN must be terminal (scheduler-level status), not the
// per-task status on this node. A FAILED run where this node stayed PENDING is a
// valid source; an in-flight run where this node already succeeded is NOT.
export function isReleaseSourceEligible(r: NodeRun): boolean {
  const s = r.run_status;
  return s === 'succeeded' || s === 'failed' || s === 'cancelled';
}

// Collapse a node's runs into the distinct images it can be re-run with.
// Runs that share an image_tag are one image group; the
// group's representative is its most-recent terminal run, which is the run the
// stale-mode single-node run executes against. Groups come back newest-image-first.
export function groupRunsByImage(runs: NodeRun[]): ImageGroup[] {
  const eligible = runs.filter(isReleaseSourceEligible);
  const byRecent = [...eligible].sort(
    (a, b) => new Date(b.created_at ?? 0).getTime() - new Date(a.created_at ?? 0).getTime());

  const groups = new Map<string, ImageGroup>();
  for (const r of byRecent) {
    const key = r.image_tag;
    const existing = groups.get(key);
    if (existing) {
      existing.runCount += 1;
      continue;
    }
    // byRecent is newest-first, so the first run seen for a key is its representative.
    groups.set(key, {
      imageTag: r.image_tag,
      runCount: 1,
      representativeRunId: r.run_id,
      status: r.task_status,
      lastRunAt: r.created_at,
    });
  }
  return [...groups.values()];
}

// A count with its thousands grouped: 2,000.
export function formatCount(n: number): string {
  return n.toLocaleString('en-US');
}

export function formatRelative(iso: string | null, now: Date = new Date()): string {
  if (!iso) return '—';
  const t = new Date(iso).getTime();
  if (Number.isNaN(t)) return '—';
  const sec = Math.floor((now.getTime() - t) / 1000);
  if (sec < 60) return 'now';
  if (sec < 3600) return `${Math.floor(sec / 60)}m ago`;
  if (sec < 86400) return `${Math.floor(sec / 3600)}h ago`;
  return `${Math.floor(sec / 86400)}d ago`;
}

// dormantTitle is the hover text of a dormant node (one continuo builds that
// belongs to no schedule): that it has no schedule tag and runs by hand, and
// how long ago its latest run was created, or that it never ran.
export function dormantTitle(lastRunAt: string | null, now: Date = new Date()): string {
  const what = 'No schedule tag: you run it by hand.';
  if (!lastRunAt) return `${what} Last run: never.`;
  const ago = formatRelative(lastRunAt, now);
  return `${what} Last run ${ago === 'now' ? 'just now' : ago}.`;
}

// A declared task timeout: whole hours when it is a multiple of an hour,
// otherwise minutes.
export function formatTimeout(sec: number): string {
  if (sec >= 3600 && sec % 3600 === 0) return `${sec / 3600} h`;
  return `${Math.max(1, Math.round(sec / 60))} min`;
}

export function formatDuration(sec: number | null): string {
  if (sec === null || sec === undefined) return '—';
  if (sec < 60) return `${sec}s`;
  if (sec < 3600) {
    const m = Math.floor(sec / 60);
    const s = sec % 60;
    return `${m}m ${s}s`;
  }
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  return `${h}h ${m}m`;
}
