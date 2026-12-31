import { isLiveAttempt, isTerminalStatus, latestAttempt } from '../detail-page-helpers';
import { kindLabel } from '../node-helpers';
import type { RunStatus } from '../../server/generated/vocabulary.gen';
import type { NodeMedians, NodeRun } from '../types';
import RunBars, { type ChartRun } from './RunBars';
import { currentStageOf, runtimeName, splitTime, systemParts, wholeTimeText } from './stages';

// RunChart draws how long the last runs of a node took: a bar per run with the time of all its
// attempts split by system, under it a dot with the status of the node's task, and across the
// bars the median of the last succeeded runs. The bars take no focus, as the table of the
// history holds every number of theirs. runs is the history, the newest run first. There is no
// chart while no run has ever started.
export default function RunChart({ runs, medians }: { runs: NodeRun[]; medians: NodeMedians | undefined }) {
  const charted = runs.map(chartedRun);
  if (!charted.some(r => r.split)) return null;
  return <RunBars runs={charted} label="Time per run, the oldest first" median={medians?.whole_milliseconds?.value} />;
}

// chartedRun is what the chart says of one run: how long it took in words (took), and the
// split of that time, null when no attempt of it was ever dispatched. A node's task that
// succeeded with no attempt is one a rerun or a rebase inherited from an earlier run.
function chartedRun({ task_id: id, created_at: createdAt, kind, task_status: status, node_type, attempts = [] }: NodeRun): ChartRun {
  const runtime = runtimeName(node_type);
  const newest = latestAttempt(attempts);
  const split = splitTime(attempts);
  const run = { id, createdAt, kinds: [kindLabel(kind)], status, runtime, split };
  if (!split || !newest) {
    const why = status === 'succeeded' ? 'inherited from an earlier run'
      : isTerminalStatus(status as RunStatus) ? 'never started' : 'not started yet';
    return { ...run, took: [why], parts: [] };
  }
  return {
    ...run,
    took: [wholeTimeText(split, isLiveAttempt(newest)), ...(attempts.length > 1 ? [`${attempts.length} attempts`] : [])],
    parts: systemParts(split, currentStageOf(newest), runtime),
  };
}
