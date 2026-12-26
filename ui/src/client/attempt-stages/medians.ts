import { latestAttempt } from '../detail-page-helpers';
import type { Median, NodeMedians, TaskAttempt } from '../types';
import { formatMilliseconds, noBreakdownMark, splitTime } from './stages';

// p95WholeTime is the 95th percentile, in milliseconds, of how long the runs of a node took
// that succeeded, each given by its attempts: the whole time of the attempt that succeeded.
// An attempt whose whole time leaves a part out that nobody recorded does not count, as in
// run-controller's median of the whole time. null when no attempt is left.
export function p95WholeTime(runs: TaskAttempt[][]): number | null {
  const times: number[] = [];
  for (const attempts of runs) {
    const newest = latestAttempt(attempts);
    const split = newest?.status === 'succeeded' ? splitTime([newest]) : null;
    if (split && !split.wholeIncomplete) times.push(split.whole);
  }
  if (times.length === 0) return null;
  times.sort((a, b) => a - b);
  // Between two times it lies as far as the 95% do, as Postgres's PERCENTILE_CONT has it for
  // the node list.
  const place = 0.95 * (times.length - 1);
  const below = Math.floor(place);
  return Math.round(times[below] + (place - below) * (times[Math.ceil(place)] - times[below]));
}

// wholeMedianText says what a node's succeeded runs take, and which runs the median is of:
// "median 41.500s (last 10 succeeded runs)", or "median —" when none of them has a whole time.
export function wholeMedianText(medians: NodeMedians | undefined): string {
  const median = medians?.whole_milliseconds;
  if (!median) return 'median —';
  const { runs } = medians;
  const last = `last ${runs > 1 ? `${runs} succeeded runs` : 'succeeded run'}`;
  return `median ${formatMilliseconds(median.value)} (${median.runs < runs ? `${median.runs} of the ` : ''}${last})`;
}

// medianText writes the median of one number of a node: "6.100s", and "6.100s (3 runs)" when
// only some of the runs that medians are of have the number. It is "—" when none has.
export function medianText(median: Median | null | undefined, { runs }: Pick<NodeMedians, 'runs'>, format: (n: number) => string): string {
  if (!median) return '—';
  return `${format(median.value)}${median.runs < runs ? ` (${runsText(median.runs)})` : ''}`;
}

// noBreakdownMedianText writes the median of a runtime that has no breakdown:
// "41.027s (no breakdown)", and "41.027s (no breakdown, 3 runs)" when only some of the runs
// that medians are of have none. It is null when all of them have one.
export function noBreakdownMedianText(median: Median | null, { runs }: Pick<NodeMedians, 'runs'>): string | null {
  if (!median) return null;
  return `${formatMilliseconds(median.value)} (${noBreakdownMark(false)}${median.runs < runs ? `, ${runsText(median.runs)}` : ''})`;
}

// medianBeside writes a median behind the number it is the median of:
// " (median 6.100s, 3 runs)", or nothing when no run has the number.
export function medianBeside(median: Median | null, { runs }: NodeMedians, format: (n: number) => string): string {
  if (!median) return '';
  return ` (median ${format(median.value)}${median.runs < runs ? `, ${runsText(median.runs)}` : ''})`;
}

function runsText(runs: number): string {
  return `${runs} ${runs === 1 ? 'run' : 'runs'}`;
}
