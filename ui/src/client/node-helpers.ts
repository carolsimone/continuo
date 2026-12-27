import { RUN_OPERATIONS, type WireOperation } from '../server/shared/operation';
import type { NodeRun } from './types';

// nodePagePath is the address of a node's page. The page opens on the history of the given
// operation. The history of run is the page's default, so it adds nothing, and it holds the
// full refreshes too, so full_refresh adds nothing either: the page would open with Full
// refresh chosen as what to start.
export function nodePagePath(nodeId: string, operation?: WireOperation): string {
  const page = `/node/${encodeURIComponent(nodeId)}`;
  const named = operation !== 'run' && (RUN_OPERATIONS as readonly (string | undefined)[]).includes(operation);
  return named ? `${page}?operation=${operation}` : page;
}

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
  lastStatus: string | null;
  lastRunAt: string | null;
}

function isTerminal(r: NodeRun): boolean {
  const s = r.task_status;
  return s === 'succeeded' || s === 'failed' || s === 'cancelled' || s === 'skipped';
}

export function computeNodeStats(runs: NodeRun[]): NodeStats {
  if (runs.length === 0) {
    return { total: 0, successRatePct: null, lastStatus: null, lastRunAt: null };
  }

  const byRecent = [...runs].sort(
    (a, b) => new Date(b.created_at ?? 0).getTime() - new Date(a.created_at ?? 0).getTime());
  const last = byRecent[0];

  const terminal = byRecent.filter(isTerminal);
  const successRatePct = terminal.length === 0
    ? null
    : Math.round(terminal.filter(r => r.task_status === 'succeeded').length / terminal.length * 100);

  return { total: runs.length, successRatePct, lastStatus: last.task_status || null, lastRunAt: last.created_at };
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

// tagOfImage is the tag of an image reference, such as 1.14.2 of
// ghcr.io/acme/daily-kpis:1.14.2, or all of a reference that has none. The colon of a
// registry's port, before a slash, starts no tag, and neither does that of a digest.
export function tagOfImage(image: string): string {
  const [name] = image.split('@');
  const colon = name.indexOf(':', name.lastIndexOf('/') + 1);
  return colon === -1 ? image : name.slice(colon + 1);
}
