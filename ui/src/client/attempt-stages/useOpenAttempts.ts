import { useState } from 'react';
import { toggled } from '../toggled';
import type { AttemptQueries } from '../types';

// QueryOrder is how the queries of a list follow each other: the slowest first or as they were
// sent.
export type QueryOrder = 'slowest' | 'sent';

// Opened is what a person opened of one task: the attempts whose Stages card is shown, and the
// order of each query list that is open on those cards, by attempt. answers are the query lists
// the cards read, by attempt, also of a list that is closed: the card draws its queries.
interface Opened {
  cards: ReadonlySet<number>;
  queryLists: ReadonlyMap<number, QueryOrder>;
  answers: ReadonlyMap<number, AttemptQueries>;
}

// OpenQueryLists are the query lists of the attempts of a task, by attempt: which are open and
// what was read of them, and how to change that.
export interface OpenQueryLists extends Pick<Opened, 'queryLists' | 'answers'> {
  // toggleQueryList closes the query list of an attempt, or opens it.
  toggleQueryList: (attempt: number) => void;
  // orderQueryList changes the order of the query list of an attempt while it is open.
  orderQueryList: (attempt: number, order: QueryOrder) => void;
  // keepAnswer keeps the query list that was read of an attempt.
  keepAnswer: (attempt: number, answer: AttemptQueries) => void;
}

// OpenTask is a task whose attempts are listed: what is open of it, and how to change that
// for one attempt.
export interface OpenTask extends Opened, OpenQueryLists {
  toggleCard: (attempt: number) => void;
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
          queryLists: withOrWithout(queryLists, attempt, 'slowest'),
        })),
        orderQueryList: (attempt, order) => change(taskId, ({ queryLists }) => (
          queryLists.has(attempt) ? { queryLists: new Map(queryLists).set(attempt, order) } : {}
        )),
        keepAnswer: (attempt, answer) => change(taskId, ({ answers }) => ({ answers: new Map(answers).set(attempt, answer) })),
      };
    },
    toggleTask: (taskId, newest) => setOpen(prev => (
      withOrWithout(prev, taskId, { cards: new Set([newest]), queryLists: new Map(), answers: new Map() })
    )),
  };
}

// WatchedQueryList is how a person left the query list of an attempt a page watches.
interface WatchedQueryList {
  isOpen: boolean;
  order: QueryOrder;
}

const UNTOUCHED: WatchedQueryList = { isOpen: true, order: 'slowest' };

// useLiveQueryList keeps the query list on the card of the attempt a page watches: open, the
// slowest first, until a person closes it or changes its order. What they did holds for that
// attempt alone. Like useOpenAttempts it is called by the component that holds the page's tabs.
// Its queries are the ones the attempt's pod tells, so there is no answer to keep.
export function useLiveQueryList(): (taskId: string, attempt: number) => OpenQueryLists {
  const [touched, setTouched] = useState<ReadonlyMap<string, WatchedQueryList>>(new Map());
  return (taskId, attempt) => {
    const key = `${taskId}/${attempt}`;
    const list = touched.get(key) ?? UNTOUCHED;
    const change = (changed: Partial<WatchedQueryList>) => (
      setTouched(prev => new Map(prev).set(key, { ...list, ...changed }))
    );
    return {
      queryLists: new Map(list.isOpen ? [[attempt, list.order]] : []),
      answers: new Map(),
      toggleQueryList: () => change({ isOpen: !list.isOpen }),
      orderQueryList: (_, order) => change({ order }),
      keepAnswer: () => {},
    };
  };
}

// withOrWithout is a map without a key, or with value for it when it had none.
function withOrWithout<K, V>(map: ReadonlyMap<K, V>, key: K, value: V): Map<K, V> {
  const next = new Map(map);
  if (!next.delete(key)) next.set(key, value);
  return next;
}
