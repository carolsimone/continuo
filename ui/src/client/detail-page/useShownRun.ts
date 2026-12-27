import { useCallback, useEffect, useRef, useState } from 'react';
import { isTerminalStatus, type DetailMode } from '../detail-page-helpers';
import type { RunGraph, RunSummary, Task, TaskAttempt } from '../types';
import { useRunGraphs } from './useRunGraphs';
import { useRunRows } from './useRunRows';

// A run of the page: its id, its status and times (null until they are read) and the graph
// it ran on (null until it is read). The id is undefined until it is known, and null when
// there is no run.
export interface PageRun {
  id: string | null | undefined;
  run: RunSummary | null;
  graph: RunGraph | null;
}

// The run a schedule's page shows, and the schedule's newest run beside it. namedRunId is
// the run the page's address names, null when it names none and the page follows the newest
// one. lastRunId is the newest run the schedule list names: undefined until the list is
// read, null when it names none for the schedule.
//
// A named run stays on screen whichever run is the newest. It counts as the newest one
// itself while the list names no run, which is always so for a single-node run, whose
// schedule is not in the list; isPast tells that the list names another one.
//
// The shown run is read every 5 s until it has ended (see useRunRows), and so is the status
// of the newest run when it is another one. The status, the times and the graph read of a
// run are kept by its id, so the page has them at once when it comes back to a run; its
// tasks and attempts are those of the shown run alone. keepRun adds what the page has read
// of a run elsewhere.
//
// isUnknown tells that run-controller has no such run, which ends its reads. Such a run is
// no past run.
//
// pastRunsVersion rises each time the newest run starts or ends after its first status was
// read, which is when the schedule's past runs may have changed.
export function useShownRun({ lastRunId, namedRunId, mode }: {
  lastRunId: string | null | undefined;
  namedRunId: string | null;
  mode: DetailMode;
}): {
  shown: PageRun;
  newest: PageRun;
  isPast: boolean;
  isUnknown: boolean;
  tasks: Task[];
  attempts: TaskAttempt[];
  tasksRead: boolean;
  readFailed: boolean;
  keepRun: (run: RunSummary) => void;
  pastRunsVersion: number;
} {
  const [runs, setRuns] = useState<ReadonlyMap<string, RunSummary>>(new Map());
  const [pastRunsVersion, setPastRunsVersion] = useState(0);
  const shownRunId = namedRunId ?? lastRunId;
  // Without a run in the list and in the address, lastRunId tells no run (null) from not
  // known yet (undefined).
  const newestRunId = lastRunId ?? namedRunId ?? lastRunId;
  const runOf = (runId: string | null | undefined) => (runId ? runs.get(runId) : undefined) ?? null;
  const shownRun = runOf(shownRunId);
  const newestRun = runOf(newestRunId);

  // A run that has ended does not change any more, so a read from before its end that lands
  // late changes nothing.
  const keep = useCallback((runId: string, run: RunSummary) => {
    setRuns((held) => {
      const known = held.get(runId);
      return known && isTerminalStatus(known.status) ? held : new Map(held).set(runId, run);
    });
  }, []);
  const keepRun = useCallback((run: RunSummary) => keep(run.run_id, run), [keep]);

  const { tasks, attempts, tasksRead, readFailed: rowsReadFailed, isUnknown } = useRunRows({
    runId: shownRunId, hasEnded: isTerminalStatus(shownRun?.status), statusOnly: mode === 'latest', onRun: keep,
  });
  const { readFailed: newestReadFailed } = useRunRows({
    runId: newestRunId === shownRunId ? null : newestRunId, hasEnded: isTerminalStatus(newestRun?.status), statusOnly: true, onRun: keep,
  });
  const unlessUnknown = (runId: string | null | undefined) => (isUnknown && runId === shownRunId ? null : runId);
  const { graphOf, readFailed: graphReadFailed } = useRunGraphs(unlessUnknown(shownRunId), unlessUnknown(newestRunId));

  const isNewestKnown = lastRunId !== undefined;
  const newestState = isNewestKnown && newestRun ? `${newestRunId}:${isTerminalStatus(newestRun.status)}` : null;
  const seenState = useRef<string | null>(null);
  useEffect(() => {
    if (newestState === null) return;
    if (seenState.current !== null && seenState.current !== newestState) setPastRunsVersion((version) => version + 1);
    seenState.current = newestState;
  }, [newestState]);

  return {
    shown: { id: shownRunId, run: shownRun, graph: graphOf(shownRunId) },
    newest: { id: newestRunId, run: newestRun, graph: graphOf(newestRunId) },
    isPast: !isUnknown && shownRunId !== newestRunId,
    isUnknown,
    tasks,
    attempts,
    tasksRead,
    readFailed: rowsReadFailed || newestReadFailed || graphReadFailed,
    keepRun,
    pastRunsVersion,
  };
}
