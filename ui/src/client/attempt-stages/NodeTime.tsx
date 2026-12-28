import { isTerminalStatus } from '../detail-page-helpers';
import type { RunSummary, TaskAttempt } from '../types';
import StageBar from './StageBar';
import SystemsLegend from './SystemsLegend';
import { formatSeconds, splitTime, systemParts, wholeTimeText } from './stages';

// NodeTime says what each system spent of a run's node time, which adds up every
// attempt of every node, and, once the run has ended, how long the run itself took. It is an
// overview: each system's share comes first, and every time is to the second. The
// runtimes of its nodes are one system, "runtime". It shows nothing until an attempt was
// dispatched. run is null while its own times are not known.
export default function NodeTime({ run, attempts }: {
  run: Pick<RunSummary, 'status' | 'created_at' | 'completed_at'> | null;
  attempts: TaskAttempt[];
}) {
  const split = splitTime(attempts);
  if (!split) return null;
  const goesOn = run !== null && !isTerminalStatus(run.status);
  const length = run?.created_at && run.completed_at
    ? new Date(run.completed_at).getTime() - new Date(run.created_at).getTime()
    : null;
  return (
    <div className="node-time">
      <div className="node-time__what">
        {length !== null && <>Run length <b>{formatSeconds(length)}</b> · </>}
        {length === null ? 'Node time' : 'node time'} <b>{wholeTimeText(split, goesOn, 'shares')}</b>
      </div>
      <StageBar parts={systemParts(split, null, 'runtime', 'shares')} width="100%" />
      <SystemsLegend split={split} runtime="runtime" amounts="shares" />
      <p className="node-time__note">
        Node time adds up the time of every node. Nodes run in parallel, so it can be longer than the run.
      </p>
    </div>
  );
}
