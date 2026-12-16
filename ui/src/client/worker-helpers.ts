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
const CHECK_LABELS: Record<string, string> = {
  kubernetes_permissions: 'Kubernetes permissions',
  images: 'Images',
  warehouse: 'Warehouse logins',
  quota: 'Namespace quota',
  log_bucket: 'Customer bucket',
  policy_file: 'Policy file',
  clock: 'Clock',
};

// checkLabel is a check's name for a person, the vocabulary word itself for
// a check this ui does not know.
export function checkLabel(check: string): string {
  return CHECK_LABELS[check] ?? check;
}

// START_UP_CHECKS are the start-up checks: each keeps the worker from taking
// work only until every one has passed once since the worker started.
const START_UP_CHECKS = new Set(['kubernetes_permissions', 'images', 'warehouse', 'quota']);

// checkState is the word a check's result shows: running, passed, failed or
// not run yet (a check that failed with no time has not ended a run).
export function checkState(c: { passed: boolean; running: boolean; checked_at: string | null; problem: string }, watched: boolean): string {
  if (c.running) return 'Running';
  if (c.passed) return 'Passed';
  if (c.checked_at === null && !watched) return 'Not run yet';
  return 'Failed';
}

// isWatched reports whether the worker watches a check rather than runs it:
// the policy file and the clock, which have no time of a last run.
export function isWatched(check: string): boolean {
  return check === 'policy_file' || check === 'clock';
}

// isStartUpCheck reports whether a check keeps the worker from work only
// until it first passed.
export function isStartUpCheck(check: string): boolean {
  return START_UP_CHECKS.has(check);
}
