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
