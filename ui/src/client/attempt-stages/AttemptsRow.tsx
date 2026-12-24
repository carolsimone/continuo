import type { TaskAttempt } from '../types';
import AttemptsTable from './AttemptsTable';
import type { OpenAttempts } from './useOpenAttempts';

// AttemptsRow is the row beneath an open task's row: the table of the task's attempts,
// across all the columns of the table the two rows stand in. It renders nothing while
// the task is closed.
export default function AttemptsRow({ taskId, attempts, openAttempts, columns, liveOutput }: {
  taskId: string;
  attempts: TaskAttempt[];
  openAttempts: OpenAttempts;
  columns: number;
  liveOutput: boolean;
}) {
  const openCards = openAttempts.cardsOf(taskId);
  if (!openCards) return null;
  return (
    <tr className="remediation-group__body nodes-row--static">
      <td colSpan={columns}>
        <div className="run-attempts">
          <AttemptsTable
            attempts={attempts}
            openCards={openCards}
            onCardToggle={attempt => openAttempts.toggleCard(taskId, attempt)}
            liveOutput={liveOutput}
          />
        </div>
      </td>
    </tr>
  );
}
