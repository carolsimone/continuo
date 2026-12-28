import { useCallback, useEffect, useRef, useState } from 'react';
import { isTerminalStatus, type DetailMode } from '../detail-page-helpers';
import type { RunGraph, RunSummary, Task, TaskAttempt } from '../types';
import { useNewestPastRun } from './useNewestPastRun';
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

// A run as it was last read, and whether the page has read it before its end.
interface HeldRun { run: RunSummary; wasActive: boolean }

const createdAt = (run: RunSummary) => Date.parse(run.created_at ?? '') || 0;

// newestOf is the run created last, null of none.
function newestOf(runs: RunSummary[]): RunSummary | null {
  return runs.reduce<RunSummary | null>((newest, run) => (newest && createdAt(newest) >= createdAt(run) ? newest : run), null);
}

// The run a schedule's page shows, and the schedule's newest run beside it. namedRunId is
// the run the page's address names, null when it names none and the page follows the newest
// one. lastRunId is the newest run the schedule list names: undefined until the list is
// read, null when it names none for the schedule.
//
// The list names no run of a schedule it does not have, such as the one of a single-node run
// (name is the schedule's). The newest run is then the run created last among its newest past
// run (see useNewestPastRun) and the runs the page has read, one of which can be active.
//
// A named run stays on screen whichever run is the newest; isPast tells that another one is.
// While the reads that tell the newest run are under way (isNewestKnown false), the named run
// counts as the newest, and so it does until it is read itself when the list names no run.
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
// pastRunsVersion rises each time the page sees a run end, the shown one or the newest, and
// each time the schedule has another newest run, which is when the schedule's past runs may have
// changed.
export function useShownRun({ name, lastRunId, namedRunId, mode }: {
  name: string | undefined;
  lastRunId: string | null | undefined;
  namedRunId: string | null;
  mode: DetailMode;
}): {
  shown: PageRun;
  newest: PageRun;
  isNewestKnown: boolean;
  isPast: boolean;
  isUnknown: boolean;
  tasks: Task[];
  attempts: TaskAttempt[];
  tasksRead: boolean;
  readFailed: boolean;
  liveReadFailed: boolean;
  keepRun: (run: RunSummary) => void;
  pastRunsVersion: number;
} {
  const [runs, setRuns] = useState<ReadonlyMap<string, HeldRun>>(new Map());
  const { newestPastRun, readFailed: newestPastRunReadFailed } = useNewestPastRun(lastRunId === null && name ? name : null);

  // The schedule's newest run, whatever the address names: undefined until it is known, null
  // when the schedule has none.
  const findScheduleNewestId = (): string | null | undefined => {
    if (lastRunId !== null) return lastRunId;
    if (newestPastRun === undefined) return undefined;
    const heldRuns = [...runs.values()].map(({ run }) => run).filter((run) => run.schedule_name === name);
    return newestOf(newestPastRun ? [newestPastRun, ...heldRuns] : heldRuns)?.run_id ?? null;
  };
  const scheduleNewestId = findScheduleNewestId();
  const shownRunId = namedRunId ?? scheduleNewestId;
  const runOf = (runId: string | null | undefined) => {
    if (!runId) return null;
    return runs.get(runId)?.run ?? (newestPastRun?.run_id === runId ? newestPastRun : null);
  };
  const shownRun = runOf(shownRunId);

  // A run that has ended does not change any more, so a read from before its end that lands
  // late changes nothing.
  const keep = useCallback((runId: string, run: RunSummary) => {
    setRuns((held) => {
      const known = held.get(runId);
      if (known && isTerminalStatus(known.run.status)) return held;
      return new Map(held).set(runId, { run, wasActive: known !== undefined || !isTerminalStatus(run.status) });
    });
  }, []);
  const keepRun = useCallback((run: RunSummary) => keep(run.run_id, run), [keep]);

  const { tasks, attempts, tasksRead, readFailed: rowsReadFailed, liveReadFailed, isUnknown } = useRunRows({
    runId: shownRunId, hasEnded: isTerminalStatus(shownRun?.status), statusOnly: mode === 'latest', onRun: keep,
  });

  const namedCountsAsNewest = !!namedRunId && !lastRunId && !isUnknown && (scheduleNewestId === undefined || shownRun === null);
  const newestRunId = namedCountsAsNewest ? namedRunId : scheduleNewestId;
  const newestRun = runOf(newestRunId);
  const { readFailed: newestReadFailed } = useRunRows({
    runId: newestRunId === shownRunId ? null : newestRunId, hasEnded: isTerminalStatus(newestRun?.status), statusOnly: true, onRun: keep,
  });
  const unlessUnknown = (runId: string | null | undefined) => (isUnknown && runId === shownRunId ? null : runId);
  const { graphOf, readFailed: graphReadFailed } = useRunGraphs(unlessUnknown(shownRunId), unlessUnknown(newestRunId));

  const endsSeen = [...runs.values()].filter(({ run, wasActive }) => wasActive && isTerminalStatus(run.status)).length;
  const [newestChanges, setNewestChanges] = useState(0);
  const seenNewest = useRef<string | null | undefined>(undefined);
  useEffect(() => {
    if (scheduleNewestId === undefined) return;
    if (seenNewest.current !== undefined && seenNewest.current !== scheduleNewestId) setNewestChanges((changes) => changes + 1);
    seenNewest.current = scheduleNewestId;
  }, [scheduleNewestId]);

  return {
    shown: { id: shownRunId, run: shownRun, graph: graphOf(shownRunId) },
    newest: { id: newestRunId, run: newestRun, graph: graphOf(newestRunId) },
    isNewestKnown: scheduleNewestId !== undefined,
    isPast: !isUnknown && shownRunId !== newestRunId,
    isUnknown,
    tasks,
    attempts,
    tasksRead,
    readFailed: rowsReadFailed || newestReadFailed || graphReadFailed || newestPastRunReadFailed,
    liveReadFailed,
    keepRun,
    pastRunsVersion: endsSeen + newestChanges,
  };
}
