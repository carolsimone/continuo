import type { TaskAttempt } from '../types';
import AttemptsTable from './AttemptsTable';
import type { RuntimeName } from './stages';
import type { OpenAttempts } from './useOpenAttempts';

// AttemptsRow is the row beneath an open task's row: the table of the task's attempts,
// across all the columns of the table the two rows stand in. runtime names the runtime
// of the task's node. It renders nothing while the task is closed.
export default function AttemptsRow({ taskId, attempts, runtime, openAttempts, columns, liveOutput }: {
  taskId: string;
  attempts: TaskAttempt[];
  runtime: RuntimeName;
  openAttempts: OpenAttempts;
  columns: number;
  liveOutput: boolean;
}) {
  const open = openAttempts.taskOf(taskId);
  if (!open) return null;
  return (
    <tr className="remediation-group__body nodes-row--static">
      <td colSpan={columns}>
        <div className="run-attempts">
          <AttemptsTable
            attempts={attempts}
            runtime={runtime}
            open={open}
            liveOutput={liveOutput}
          />
        </div>
      </td>
    </tr>
  );
}
