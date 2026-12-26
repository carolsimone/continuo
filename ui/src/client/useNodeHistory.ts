import { useCallback, useEffect, useRef, useState } from 'react';
import type { RunStatus } from '../server/generated/vocabulary.gen';
import type { NodeOperation } from '../server/shared/operation';
import { aheadOfHistory, withLiveNumbers } from './attempt-stages/live-numbers';
import { isTerminalStatus } from './detail-page-helpers';
import type { LiveNews } from './live-output/live-output';
import type { NodeMedians, NodeOutage, NodeRun, NodeRunsResponse } from './types';

const POLL_INTERVAL_MS = 5000;
// How often, and how many times, the history is read while the live output is ahead of it.
const CATCH_UP_INTERVAL_MS = 1000;
const CATCH_UP_POLLS = 10;
// How long a read may go without an answer before a poll gives it up.
const ANSWER_LIMIT_MS = 10_000;

// useNodeHistory reads the last runs of a node for an operation, and again every 5 s while one
// has not ended or the last read failed. onNews takes what the live output of an attempt
// tells. When that is ahead of the history, the history is read at once and then every second,
// until it has caught up or 10 s have passed. When the live output then tells that the attempt
// has got further, this starts again. runs has the last live numbers in the attempt they are of.
//
// runsKnown tells whether runs holds the answer of the latest read that readAgain, or a change
// of node or operation, asked for: it is false while that read is under way and after it
// failed, until a later read has an answer. outage is the one of the node's production object
// that the latest answer told, null when it told none, and medians are of the node's last
// succeeded runs.
export function useNodeHistory(
  { project, schema, table }: { project: string; schema: string; table: string }, operation: NodeOperation,
) {
  const [runs, setRuns] = useState<NodeRun[]>([]);
  const [runsKnown, setRunsKnown] = useState(false);
  const [outage, setOutage] = useState<NodeOutage | null>(null);
  const [medians, setMedians] = useState<NodeMedians>();
  const [readFailed, setReadFailed] = useState(false);
  const [news, setNews] = useState<LiveNews | null>(null);
  // The read under way, null while none is.
  const readRef = useRef<{ startedAt: number; controller: AbortController } | null>(null);
  // The URL of the history that runs holds, null while it holds none.
  const heldRef = useRef<string | null>(null);

  // The history route filters on run | test | build; a full refresh is a run
  // of the node, so its history is queried on the run dimension.
  const historyOperation = operation === 'full_refresh' ? 'run' : operation;
  const url = project && schema && table
    ? `/api/nodes/${encodeURIComponent(project)}/${encodeURIComponent(schema)}/${encodeURIComponent(table)}/runs?operation=${encodeURIComponent(historyOperation)}`
    : null;

  // A poll starts no read while another one is under way, unless that one has had no answer
  // for so long that none is likely to come. Any other read takes the place of the one under
  // way, which can be of another history, or from before the run a person just started. A read
  // that fails leaves the runs of its own history in place, and never those of another one.
  const read = useCallback((poll = false) => {
    if (!url) return;
    const underWay = readRef.current;
    if (poll && underWay && Date.now() - underWay.startedAt < ANSWER_LIMIT_MS) return;
    underWay?.controller.abort();
    const controller = new AbortController();
    const { signal } = controller;
    const thisRead = { startedAt: Date.now(), controller };
    readRef.current = thisRead;
    if (!poll) {
      setRunsKnown(false);
      setReadFailed(false);
    }
    fetch(url, { signal })
      .then(r => {
        if (!r.ok) throw new Error(`node history answered ${r.status}`);
        return r.json();
      })
      .then((data: NodeRunsResponse) => {
        if (signal.aborted) return;
        heldRef.current = url;
        setReadFailed(false);
        setRuns(data.tasks || []);
        setRunsKnown(Array.isArray(data.tasks));
        setOutage(data.outage ?? null);
        setMedians(data.medians);
      })
      .catch(() => {
        if (signal.aborted) return;
        setReadFailed(true);
        if (heldRef.current === url) return;
        heldRef.current = null;
        setRuns([]);
        setOutage(null);
        setMedians(undefined);
      })
      .finally(() => { if (readRef.current === thisRead) readRef.current = null; });
  }, [url]);

  useEffect(() => { read(); }, [read]);

  const shouldPoll = readFailed || runs.some(r => !isTerminalStatus(r.task_status as RunStatus));
  const ahead = aheadOfHistory(runs, news);
  useEffect(() => {
    if (!shouldPoll) return;
    let timer = 0;
    const pollEvery = (interval: number, times = Infinity) => {
      timer = window.setInterval(() => {
        read(true);
        times -= 1;
        if (times > 0) return;
        window.clearInterval(timer);
        pollEvery(POLL_INTERVAL_MS);
      }, interval);
    };
    if (ahead) {
      read(true);
      pollEvery(CATCH_UP_INTERVAL_MS, CATCH_UP_POLLS);
    } else {
      pollEvery(POLL_INTERVAL_MS);
    }
    return () => window.clearInterval(timer);
  }, [shouldPoll, ahead, read]);

  // A live output opened after the attempt's end tells no numbers, so the last ones stay.
  const onNews = useCallback((next: LiveNews) => setNews(held => (
    held?.taskId === next.taskId && held.attempt === next.attempt
      ? { ...next, numbers: next.numbers ?? held.numbers }
      : next
  )), []);
  const readAgain = useCallback(() => read(), [read]);

  return { runs: withNumbers(runs, news), runsKnown, outage, medians, readAgain, onNews };
}

// withNumbers is the node's runs with the numbers the pod of one attempt told last.
function withNumbers(runs: NodeRun[], news: LiveNews | null): NodeRun[] {
  if (!news?.numbers) return runs;
  const { taskId, attempt, numbers } = news;
  return runs.map(r => (r.task_id !== taskId ? r : {
    ...r, attempts: r.attempts?.map(a => (a.attempt === attempt ? withLiveNumbers(a, numbers) : a)),
  }));
}
