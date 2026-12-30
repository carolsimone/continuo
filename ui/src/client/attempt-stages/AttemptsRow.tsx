import type { NodeMedians, TaskAttempt } from '../types';
import AttemptsTable from './AttemptsTable';
import MemoryNote from './MemoryNote';
import type { RuntimeName } from './stages';
import type { OpenAttempts } from './useOpenAttempts';

// AttemptsRow is the row beneath an open task's row: the table of the task's attempts,
// across all the columns of the table the two rows stand in. runtime names the runtime
// of the task's node, and medians are the node's on a page that shows them. note is the
// memoryNote of the attempts. While the task is closed the row holds the note alone, and
// there is no row when there is no note either.
export default function AttemptsRow({ taskId, attempts, runtime, openAttempts, columns, liveOutput, medians, note }: {
  taskId: string;
  attempts: TaskAttempt[];
  runtime: RuntimeName;
  openAttempts: OpenAttempts;
  columns: number;
  liveOutput: boolean;
  medians?: NodeMedians;
  note: string;
}) {
  const open = openAttempts.taskOf(taskId);
  if (!open) {
    return note === '' ? null : (
      <tr className="memory-note-row nodes-row--static">
        <td colSpan={columns}><MemoryNote note={note} /></td>
      </tr>
    );
  }
  return (
    <tr className="remediation-group__body nodes-row--static">
      <td colSpan={columns}>
        <div className="run-attempts">
          {note !== '' && <MemoryNote note={note} />}
          <AttemptsTable
            attempts={attempts}
            runtime={runtime}
            open={open}
            liveOutput={liveOutput}
            medians={medians}
          />
        </div>
      </td>
    </tr>
  );
}
