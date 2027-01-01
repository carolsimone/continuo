import { useEffect } from 'react';
import StagesCard from '../../../src/client/attempt-stages/StagesCard';
import type { RuntimeName } from '../../../src/client/attempt-stages/stages';
import { useOpenAttempts } from '../../../src/client/attempt-stages/useOpenAttempts';
import type { TaskAttempt } from '../../../src/client/types';

// KeptCard is the open Stages card of an attempt, of a dbt node unless a test says otherwise, with
// what a person opens on it and what it read kept above it, as a page keeps them.
export default function KeptCard({ attempt, runtime = 'dbt' }: { attempt: TaskAttempt; runtime?: RuntimeName }) {
  const { taskOf, toggleTask } = useOpenAttempts();
  useEffect(() => { toggleTask(attempt.task_id, attempt.attempt); }, []);
  const open = taskOf(attempt.task_id);
  return open && <StagesCard attempt={attempt} taskHasContinuoLeaseWait runtime={runtime} open={open} />;
}
