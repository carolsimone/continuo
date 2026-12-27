import { useEffect, useRef, useState } from 'react';
import { fetchAllPages } from '../fetch-all-pages';
import { isTerminalStatus, runApiPath } from '../detail-page-helpers';
import { readJson, ResponseError } from '../read-json';
import type { RunSummary, Task, TaskAttempt } from '../types';

const POLL_INTERVAL_MS = 5000;

// The rows of one run: its tasks and every attempt of every task. tasksRead says the tasks
// were read at least once, which is what tells a run with no tasks from a run whose tasks
// are not known yet.
interface RunRows {
  runId: string | null;
  tasks: Task[];
  attempts: TaskAttempt[];
  tasksRead: boolean;
}

const NO_ROWS: RunRows = { runId: null, tasks: [], attempts: [], tasksRead: false };

// What run-controller answers for a run it does not have, and for an id that is not one of
// a run.
const NO_SUCH_RUN: ReadonlySet<number> = new Set([404, 400]);

// A run of a schedule's page has its rows read from run-controller, and again every 5 s
// until it is terminal. A poll reads the rows alongside the run's status, so the poll that
// first sees the run terminal may hold rows from before the run ended: once that poll's
// reads have landed, the rows are read one last time. Each status goes to onRun. A run the
// page knows to have ended when it arrives at it (hasEnded) has its rows read once and its
// status not at all. With statusOnly the rows are not read, only the status, until the run
// is terminal.
//
// A read that fails leaves the rows and the status as they were, sets
// readFailed, and is made again every 5 s until one lands, whichever read it
// was. A read can outlast the 5 s, so reads overlap: once a read has seen the
// run end, a status still in flight is dropped, and once the rows the run ended
// with have landed, so is everything else. isUnknown tells that run-controller has no such
// run, which ends the reads. The rows are those of the run runId names and of no other: when
// it changes they are empty at once.
export function useRunRows({ runId, hasEnded, statusOnly, onRun }: {
  runId: string | null | undefined;
  hasEnded: boolean;
  statusOnly: boolean;
  onRun: (runId: string, run: RunSummary) => void;
}): {
  tasks: Task[];
  attempts: TaskAttempt[];
  tasksRead: boolean;
  readFailed: boolean;
  isUnknown: boolean;
} {
  const [held, setHeld] = useState<RunRows>(NO_ROWS);
  const [readFailed, setReadFailed] = useState(false);
  const [unknownRunId, setUnknownRunId] = useState<string | null>(null);
  const onRunRef = useRef(onRun);
  onRunRef.current = onRun;
  const hasEndedRef = useRef(hasEnded);
  hasEndedRef.current = hasEnded;

  useEffect(() => {
    setReadFailed(false);
    if (!runId) return;
    // Set on cleanup and once every read the run needs has landed.
    let finished = false;
    let timer: number | undefined;
    // Once the run has ended, only its rows are left to read.
    let ended = hasEndedRef.current;
    const controller = new AbortController();

    const keepRows = (read: Partial<RunRows>) => {
      if (!finished) setHeld((rows) => ({ ...(rows.runId === runId ? rows : NO_ROWS), ...read, runId }));
    };

    const finish = () => {
      finished = true;
      controller.abort();
      window.clearInterval(timer);
    };

    // Resolves once both reads have settled, with whether both landed.
    const fetchRunRows = (): Promise<boolean> => {
      if (statusOnly) return Promise.resolve(true);
      const taskRead = fetchAllPages<Task>(`${runApiPath(runId)}/tasks`, 'tasks', { signal: controller.signal })
        .then((tasks) => { keepRows({ tasks, tasksRead: true }); return true; })
        .catch(() => false);

      const attemptRead = fetchAllPages<TaskAttempt>(`${runApiPath(runId)}/attempts`, 'attempts', { signal: controller.signal })
        .then((attempts) => { keepRows({ attempts }); return true; })
        .catch(() => false);

      return Promise.all([taskRead, attemptRead]).then(([tasksLanded, attemptsLanded]) => tasksLanded && attemptsLanded);
    };

    // Resolves with whether the run's status landed.
    const readStatus = (): Promise<boolean> =>
      readJson<RunSummary>(runApiPath(runId))
        .then((run) => {
          if (!finished && !ended) {
            onRunRef.current(runId, run);
            ended = isTerminalStatus(run.status);
          }
          return true;
        })
        .catch((error: unknown) => {
          if (!finished && error instanceof ResponseError && NO_SUCH_RUN.has(error.status)) {
            setUnknownRunId(runId);
            setReadFailed(false);
            finish();
          }
          return false;
        });

    const keepReading = () => {
      if (timer === undefined) timer = window.setInterval(read, POLL_INTERVAL_MS);
    };

    const read = async (): Promise<void> => {
      if (ended) {
        const rowsLanded = await fetchRunRows();
        if (finished) return;
        setReadFailed(!rowsLanded);
        if (rowsLanded) finish();
        else keepReading();
        return;
      }

      const wasPolling = timer !== undefined;
      const [statusLanded, rowsLanded] = await Promise.all([readStatus(), fetchRunRows()]);
      if (finished) return;
      setReadFailed(!statusLanded || !rowsLanded);
      if (ended && wasPolling) {
        // The run has ended: read the rows it ended with.
        void read();
        return;
      }
      if (ended && rowsLanded) {
        // The page arrived at a run that had already ended.
        finish();
        return;
      }
      keepReading();
    };
    void read();

    return finish;
  }, [runId, statusOnly]);

  const { tasks, attempts, tasksRead } = held.runId === runId ? held : NO_ROWS;
  return { tasks, attempts, tasksRead, readFailed, isUnknown: unknownRunId !== null && unknownRunId === runId };
}
