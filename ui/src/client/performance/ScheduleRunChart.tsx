import RunBars, { type ChartRun } from '../attempt-stages/RunBars';
import { systemParts, wholeTimeText, type TimeSplit } from '../attempt-stages/stages';
import { kindLabel } from '../node-helpers';
import type { RunNodeTime, TimedRun } from '../types';

// ScheduleRunChart draws where the time of a schedule went: a bar for each time it got to its
// end, with the node time split by system, and a line at how long that took. A bar can hold more
// than one run: it has the date and the kind of the first, and how many reruns and rebases came
// after it. The bars stand in the order of these dates, which is not the order the server sends
// when a rerun finished an old run after a newer one. A server of an older version sends no length
// and each run by itself, the failed ones too, so each of its runs shows its status. runs is not
// empty. The keyboard reaches each bar, as its numbers stand nowhere else on the page.
export default function ScheduleRunChart({ runs }: { runs: TimedRun[] }) {
  const newestFirst = runs.map(chartedRun).sort((a, b) => timeOf(b.createdAt) - timeOf(a.createdAt));
  return <RunBars runs={newestFirst} label="Node time and length of each run, the oldest first" focusable tall />;
}

function chartedRun(run: TimedRun): ChartRun {
  const { run_id: id, status, created_at, completed_at, earlier_runs = [], length_milliseconds, node_time } = run;
  const [first, ...later] = [...earlier_runs, run];
  const split = node_time && splitOf(node_time);
  const fromOlderServer = length_milliseconds == null;
  return {
    id, split,
    createdAt: first.created_at,
    kinds: [kindLabel(first.kind), ...countsOf(later, 'rerun'), ...countsOf(later, 'rebase')],
    status: fromOlderServer ? status : undefined,
    // The runtimes of the nodes of a run are one system.
    runtime: 'runtime',
    took: [split ? `node time ${wholeTimeText(split, false)}` : 'no node started'],
    parts: split ? systemParts(split, null, 'runtime') : [],
    length: fromOlderServer ? timeBetween(created_at, completed_at) : length_milliseconds,
  };
}

function timeBetween(start: string | null, end: string | null): number | null {
  return start && end ? Date.parse(end) - Date.parse(start) : null;
}

function timeOf(moment: string | null): number {
  return moment ? Date.parse(moment) : 0;
}

// countsOf says how many of runs are of the given kind, such as "2 reruns", and nothing when
// none is.
function countsOf(runs: { kind: string }[], kind: 'rerun' | 'rebase'): string[] {
  const count = runs.filter(r => r.kind === kind).length;
  return count === 0 ? [] : [`${count} ${kind}${count === 1 ? '' : 's'}`];
}

// splitOf reads a node time as splitTime gives the time of attempts. The attempts of
// completed runs have all ended, so a breakdown nobody told does not come any more.
function splitOf(time: RunNodeTime): TimeSplit {
  return {
    whole: time.whole_milliseconds,
    systems: { continuo: time.continuo, Kubernetes: time.kubernetes, runtime: time.runtime, warehouse: time.warehouse },
    noBreakdown: time.no_breakdown_milliseconds === null ? null : { milliseconds: time.no_breakdown_milliseconds, yet: false },
    unknown: time.unknown_milliseconds,
    wholeIncomplete: time.whole_incomplete,
  };
}
