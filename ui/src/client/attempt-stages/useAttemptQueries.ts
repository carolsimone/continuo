import { useEffect, useState } from 'react';
import { readJson } from '../read-json';
import type { AttemptQueries, AttemptTelemetry, TaskAttempt } from '../types';
import { liveQueries } from './live-numbers';
import type { OpenQueryLists } from './useOpenAttempts';

const NONE_SENT: AttemptQueries = { state: 'listed', queries: [], total_count: 0, totals: [] };

// AttemptQueriesRead is what a Stages card knows of the queries of its attempt. Without list
// they are being read or, when failed, could not be read. retry reads them again after that.
export interface AttemptQueriesRead {
  list?: AttemptQueries;
  failed: boolean;
  retry: () => void;
}

// useAttemptQueries gives the queries of the attempt of an open Stages card. The pod of an
// attempt that runs tells those that ended so far, and an attempt that sent none has an empty
// list. Any other list is read once, and kept in kept: a card that was hidden for a while, or
// closed, has it at once when it is back. A read that failed, or that hiding the card stopped,
// is made again then.
export function useAttemptQueries(
  { task_id: taskId, attempt, telemetry }: TaskAttempt, kept: Pick<OpenQueryLists, 'answers' | 'keepAnswer'>,
): AttemptQueriesRead {
  const [failed, setFailed] = useState(false);
  const list = withoutRead(telemetry) ?? kept.answers.get(attempt);
  const isWanted = list === undefined && !failed;
  useEffect(() => {
    if (!isWanted) return undefined;
    const request = new AbortController();
    const settle = (show: () => void) => { if (!request.signal.aborted) show(); };
    readJson<AttemptQueries>(`/api/attempts/${encodeURIComponent(taskId)}/${attempt}/queries`, request.signal)
      .then(answer => settle(() => kept.keepAnswer(attempt, answer)), () => settle(() => setFailed(true)));
    return () => request.abort();
  }, [taskId, attempt, isWanted]);
  return { list, failed, retry: () => setFailed(false) };
}

// withoutRead is the query list a page knows without reading it, undefined when it has to.
function withoutRead(telemetry: AttemptTelemetry | null): AttemptQueries | undefined {
  if (telemetry?.live) return liveQueries(telemetry.live);
  return telemetry?.query_count ? undefined : NONE_SENT;
}
