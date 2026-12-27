import { useState } from 'react';
import { runApiPath } from '../detail-page-helpers';
import type { RunGraph } from '../types';
import { useRetriedRead } from './useRetriedRead';

type RunId = string | null | undefined;

// The graph each run ran on, of the run a schedule's page shows and of the schedule's
// newest run, which are often one run. A graph is read once and kept by run id, so it is
// there when the page comes back to its run; graphOf is null until it has been read. A
// read that fails is made again until it lands. A run id that is not known reads nothing.
export function useRunGraphs(shownRunId: RunId, newestRunId: RunId): {
  graphOf: (runId: RunId) => RunGraph | null;
  readFailed: boolean;
} {
  const [graphs, setGraphs] = useState<ReadonlyMap<string, RunGraph>>(new Map());
  const graphOf = (runId: RunId) => (runId ? graphs.get(runId) : undefined) ?? null;

  const pathToRead = (runId: RunId) => (runId && !graphs.has(runId) ? `${runApiPath(runId)}/graph` : null);
  const keepOf = (runId: RunId) => (graph: RunGraph) => {
    if (runId) setGraphs((held) => new Map(held).set(runId, graph));
  };
  const shownFailed = useRetriedRead<RunGraph>(pathToRead(shownRunId), keepOf(shownRunId));
  const newestFailed = useRetriedRead<RunGraph>(
    newestRunId === shownRunId ? null : pathToRead(newestRunId), keepOf(newestRunId),
  );

  return { graphOf, readFailed: shownFailed || newestFailed };
}
