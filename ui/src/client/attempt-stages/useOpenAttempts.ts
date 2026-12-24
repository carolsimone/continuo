import { useState } from 'react';
import { toggled } from '../expandable-row';

// OpenAttempts is what a person opened in a table of tasks: the tasks whose attempts
// are listed, and in each the attempts whose Stages card is shown.
export interface OpenAttempts {
  // cardsOf are the open cards of a task, undefined while the task itself is closed.
  cardsOf: (taskId: string) => ReadonlySet<number> | undefined;
  // toggleTask closes a task, or opens it with the card of its newest attempt.
  toggleTask: (taskId: string, newest: number) => void;
  // toggleCard opens or closes the card of one attempt of an open task.
  toggleCard: (taskId: string, attempt: number) => void;
}

// useOpenAttempts keeps what a person opened. The component that holds a page's tabs
// and views calls it, so what is open outlives a row that a filter, a closed project
// group, another view or another tab hides, and a poll that brings another attempt
// leaves it as it is.
export function useOpenAttempts(): OpenAttempts {
  const [open, setOpen] = useState<ReadonlyMap<string, ReadonlySet<number>>>(new Map());
  return {
    cardsOf: taskId => open.get(taskId),
    toggleTask: (taskId, newest) => setOpen(prev => {
      const next = new Map(prev);
      if (!next.delete(taskId)) next.set(taskId, new Set([newest]));
      return next;
    }),
    toggleCard: (taskId, attempt) => setOpen(prev => {
      const cards = prev.get(taskId);
      return cards ? new Map(prev).set(taskId, toggled(cards, attempt)) : prev;
    }),
  };
}
