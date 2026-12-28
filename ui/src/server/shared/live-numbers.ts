import type { AttemptStage } from '../generated/vocabulary.gen';
import type { ListedQuery, QueryTotals } from './queries';

// The live numbers of an attempt as the ui reports them, declared once for its server and
// client alike.

// LiveNumbers are the numbers of an attempt that runs, as its pod told them last. A
// number that nobody measured is null, never 0.
export interface LiveNumbers {
  // When execution-controller took them from the worker.
  at: string | null;
  // The stage the attempt is in: runtime_start, warehouse_time or runtime_work while the
  // node's runtime runs, runtime while the pod does not tell which of the three, and
  // continuo_end once the runtime exited.
  stage: AttemptStage;
  // What the main container uses now, and the most it used so far.
  memory_bytes: number | null;
  memory_peak_bytes: number | null;
  // The CPU time of all its cores together, so far.
  cpu_time_milliseconds: number | null;
  // How the runtime's time splits up so far. All three are null while the pod does not
  // tell, and runtime_work alone until the node's code starts.
  runtime_start_milliseconds: number | null;
  warehouse_time_milliseconds: number | null;
  runtime_work_milliseconds: number | null;
  // The query that has waited longest for its answer, null when none waits or the pod
  // does not tell.
  waiting: { position: number; kind: string; milliseconds: number } | null;
  // The queries that ended so far, added up per kind.
  query_totals: QueryTotals[];
}

// AttemptLiveNumbers are the live numbers of one attempt of a run, with the queries that
// ended so far, in the order they were sent (the slowest ones when there are many).
export interface AttemptLiveNumbers extends LiveNumbers {
  task_id: string;
  attempt: number;
  queries: ListedQuery[];
}
