import { useState } from 'react';
import { toggled } from '../toggled';
import type { AttemptQueries } from '../types';

// OpenQueryList is an open query list: how its queries follow each other, the slowest first
// or as they were sent, and the answer it shows, once that was read.
export interface OpenQueryList {
  order: 'slowest' | 'sent';
  answer?: AttemptQueries;
}

// Opened is what a person opened of one task: the attempts whose Stages card is shown, and
// the query lists on those cards, by attempt.
interface Opened {
  cards: ReadonlySet<number>;
  queryLists: ReadonlyMap<number, OpenQueryList>;
}

// OpenTask is a task whose attempts are listed: what is open of it, and how to change that
// for one attempt.
export interface OpenTask extends Opened {
  toggleCard: (attempt: number) => void;
  // toggleQueryList closes the query list of an attempt, or opens it, the slowest first.
  toggleQueryList: (attempt: number) => void;
  // updateQueryList changes the query list of an attempt while it is open.
  updateQueryList: (attempt: number, changed: Partial<OpenQueryList>) => void;
}

// OpenAttempts is what a person opened in a table of tasks.
export interface OpenAttempts {
  // taskOf is a task whose attempts are listed, undefined while the task is closed.
  taskOf: (taskId: string) => OpenTask | undefined;
  // toggleTask closes a task, or opens it with the card of its newest attempt.
  toggleTask: (taskId: string, newest: number) => void;
}

// useOpenAttempts keeps what a person opened. The component that holds a page's tabs
// and views calls it, so what is open outlives a row that a filter, a closed project
// group, another view or another tab hides, and a poll that brings another attempt
// leaves it as it is.
export function useOpenAttempts(): OpenAttempts {
  const [open, setOpen] = useState<ReadonlyMap<string, Opened>>(new Map());
  const change = (taskId: string, changed: (task: Opened) => Partial<Opened>) => setOpen(prev => {
    const task = prev.get(taskId);
    return task ? new Map(prev).set(taskId, { ...task, ...changed(task) }) : prev;
  });
  return {
    taskOf: taskId => {
      const task = open.get(taskId);
      return task && {
        ...task,
        toggleCard: attempt => change(taskId, ({ cards }) => ({ cards: toggled(cards, attempt) })),
        toggleQueryList: attempt => change(taskId, ({ queryLists }) => ({
          queryLists: withOrWithout(queryLists, attempt, { order: 'slowest' }),
        })),
        updateQueryList: (attempt, changed) => change(taskId, ({ queryLists }) => {
          const list = queryLists.get(attempt);
          return list ? { queryLists: new Map(queryLists).set(attempt, { ...list, ...changed }) } : {};
        }),
      };
    },
    toggleTask: (taskId, newest) => setOpen(prev => (
      withOrWithout(prev, taskId, { cards: new Set([newest]), queryLists: new Map() })
    )),
  };
}

// withOrWithout is a map without a key, or with value for it when it had none.
function withOrWithout<K, V>(map: ReadonlyMap<K, V>, key: K, value: V): Map<K, V> {
  const next = new Map(map);
  if (!next.delete(key)) next.set(key, value);
  return next;
}
