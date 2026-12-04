import { parseNodeId } from './detail-page-helpers';
import type { RequestIdHolder } from './request-id';
import { useSingleNodeRun } from './useSingleNodeRun';

// Reports why the run a ▶ asked for did not start, or null when a press starts
// another one.
export type RunErrorHandler = (nodeId: string, message: string | null) => void;

// The ▶ on a dormant node starts a run of that node alone, from the live
// release, as the node page's "Run this node" does. The graph names no run by
// its id: a run an unanswered press made shows on it only as a later last-run
// time, which the graph's poll may bring before the press's error, so the
// operator has not seen it. A press therefore observes no run, and a repeated
// press sends the first one's request id until the server has given its final
// answer. The schedule page holds that id (requestIds), so it survives the
// button being unmounted, with its box or with the graph, and drawn again.
// The button is a control of its own on the node: its press does not select
// the node.
export default function DormantRunButton({
  nodeId,
  requestIds,
  onRunError,
}: {
  nodeId: string;
  requestIds: RequestIdHolder;
  onRunError: RunErrorHandler;
}) {
  const { project_name, schema_name, table_name } = parseNodeId(nodeId);
  const { runState, postRun } = useSingleNodeRun(
    { project: project_name, schema: schema_name, table: table_name },
    { operation: 'run', requestIds },
  );
  const className = [
    'btn',
    'btn--secondary',
    'btn--icon',
    runState === 'loading' ? 'is-loading' : '',
    runState === 'success' ? 'is-success' : '',
  ].filter(Boolean).join(' ');
  return (
    <button
      type="button"
      className={className}
      disabled={runState === 'loading' || runState === 'success'}
      aria-label={`Run ${table_name}`}
      title={`Run ${table_name} by hand`}
      onClick={(e) => {
        e.stopPropagation();
        onRunError(nodeId, null);
        void postRun({}).then((message) => {
          if (message !== null) onRunError(nodeId, message);
        });
      }}
      onKeyDown={(e) => e.stopPropagation()}
    >
      ▶
    </button>
  );
}
