import RunBars, { type ChartRun } from '../attempt-stages/RunBars';
import { systemParts, wholeTimeText, type TimeSplit } from '../attempt-stages/stages';
import type { RunNodeTime, TimedRun } from '../types';

// ScheduleRunChart draws where the time of a schedule's runs went: a bar per run with its node
// time split by system, a line at the length of the run, and under it a dot with the run's
// status. runs is not empty and has the newest run first. The keyboard reaches each run, as
// its numbers stand nowhere else on the page.
export default function ScheduleRunChart({ runs }: { runs: TimedRun[] }) {
  return <RunBars runs={runs.map(chartedRun)} label="Node time and length of each run, the oldest first" focusable tall />;
}

function chartedRun({ run_id: id, created_at: createdAt, completed_at, kind, status, node_time }: TimedRun): ChartRun {
  const split = node_time && splitOf(node_time);
  return {
    id, createdAt, kind, status, split,
    // The runtimes of the nodes of a run are one system.
    runtime: 'runtime',
    took: [split ? `node time ${wholeTimeText(split, false)}` : 'no node started'],
    parts: split ? systemParts(split, null, 'runtime') : [],
    length: createdAt && completed_at ? Date.parse(completed_at) - Date.parse(createdAt) : null,
  };
}

// splitOf reads a node time as splitTime gives the time of attempts. The attempts of a
// completed run have all ended, so a breakdown nobody told does not come any more.
function splitOf(time: RunNodeTime): TimeSplit {
  return {
    whole: time.whole_milliseconds,
    systems: { continuo: time.continuo, Kubernetes: time.kubernetes, runtime: time.runtime, warehouse: time.warehouse },
    noBreakdown: time.no_breakdown_milliseconds === null ? null : { milliseconds: time.no_breakdown_milliseconds, yet: false },
    unknown: time.unknown_milliseconds,
    wholeIncomplete: time.whole_incomplete,
  };
}
