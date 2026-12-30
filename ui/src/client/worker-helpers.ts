import type { WorkerCheck } from '../server/generated/vocabulary.gen';

// The clock offset past which the worker warns, in its log, that its clock is
// off (the worker's clockOffsetWarning).
const CLOCK_OFFSET_LIMIT_SECONDS = 10;

// clockOffsetText says how far the worker's clock is from continuo's (the
// database's), with one decimal: offset is the worker's clock minus the
// database's, so a positive one is ahead.
export function clockOffsetText(offset: number | null): string {
  if (offset === null) return 'not reported yet';
  if (Math.abs(offset) < 0.05) return 'in step with continuo';
  return `${Math.abs(offset).toFixed(1)} s ${offset > 0 ? 'ahead of' : 'behind'} continuo`;
}

// clockOffsetOff reports whether the offset is past the limit at which the
// worker warns that its clock is off.
export function clockOffsetOff(offset: number | null): boolean {
  return offset !== null && Math.abs(offset) > CLOCK_OFFSET_LIMIT_SECONDS;
}

// versionText is the worker's release version, or says the worker runs a
// build that is no release.
export function versionText(version: string): string {
  return version || 'not a release build';
}

// CHECK_LABELS name each check of the worker_check vocabulary for a person.
const CHECK_LABELS: Record<WorkerCheck, string> = {
  pause: 'Pause switch',
  max_job_size: 'Maximum Job size',
  kubernetes_permissions: 'Kubernetes permissions',
  images: 'Images',
  warehouse: 'Warehouse logins',
  quota: 'Namespace quota',
  network_policy: 'Job network policy',
  log_bucket: 'Customer bucket',
  file_folder: 'File folder',
  policy_file: 'Policy file',
  clock: 'Clock',
  node_telemetry: 'Node telemetry',
};

// checkLabel is a check's name for a person, the vocabulary word itself for
// a check this ui does not know.
export function checkLabel(check: string): string {
  return CHECK_LABELS[check as WorkerCheck] ?? check;
}

// START_UP_CHECKS are the start-up checks: they keep the worker from taking
// work until every one of them has passed at once since the worker started.
const START_UP_CHECKS: ReadonlySet<string> = new Set<WorkerCheck>(['kubernetes_permissions', 'images', 'warehouse', 'quota', 'network_policy']);

// WATCHED_CHECKS are the checks the worker watches rather than runs: they
// have no time of a last run.
const WATCHED_CHECKS: ReadonlySet<string> = new Set<WorkerCheck>(['pause', 'max_job_size', 'policy_file', 'clock']);

// checkState is the word a check's result shows: off (the worker's settings
// switch it off), running, passed, failed or not run yet (a check that failed
// with no time has not ended a run).
export function checkState(c: { passed: boolean; running: boolean; checked_at: string | null; problem: string; off: boolean }, watched: boolean): string {
  if (c.off) return 'Off';
  if (c.running) return 'Running';
  if (c.passed) return 'Passed';
  if (c.checked_at === null && !watched) return 'Not run yet';
  return 'Failed';
}

// isWatched reports whether the worker watches a check rather than runs it:
// the pause switch, the maximum Job size, the policy file and the clock, which
// have no time of a last run.
export function isWatched(check: string): boolean {
  return WATCHED_CHECKS.has(check);
}

// isStartUpCheck reports whether a check is a start-up check, whose failure
// stops no work once every start-up check has passed at once.
export function isStartUpCheck(check: string): boolean {
  return START_UP_CHECKS.has(check);
}

// NODE_TELEMETRY is the check of whether the worker can take node telemetry
// from the pods of its Jobs, which never keeps it from work.
export const NODE_TELEMETRY: WorkerCheck = 'node_telemetry';

// nodeTelemetryProblem is why the node telemetry check failed, empty while it
// passes and before it ran.
export function nodeTelemetryProblem(checks: { check: string; passed: boolean; running: boolean; checked_at: string | null; problem: string; off: boolean }[]): string {
  const c = checks.find((result) => result.check === NODE_TELEMETRY);
  return c && checkState(c, isWatched(c.check)) === 'Failed' ? c.problem : '';
}

// PAUSE is the check of the customer's pause switch, the first word of the
// worker_check vocabulary.
const PAUSE: WorkerCheck = 'pause';

// isPaused reports whether the customer's pause switch keeps the worker from
// new work: the first check that keeps it from work is the pause.
export function isPaused(w: { ready: boolean; failed_check: string }): boolean {
  return !w.ready && w.failed_check === PAUSE;
}
