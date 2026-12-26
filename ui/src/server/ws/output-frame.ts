import type { AttemptStage, AttemptStatus } from '../generated/vocabulary.gen';
import type { ListedQuery, QueryTotals } from '../shared/queries';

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

// A frame of the live output socket. Times are ISO 8601, null when unset;
// printed data is base64, since a chunk can end inside a character. A numbers
// and a queries frame take the place of the last one of their kind: the live
// numbers of the attempt, and the queries that ended so far, in the order they
// were sent (the slowest ones when there are many).
export type OutputFrame =
  | { type: 'accepted'; at: string | null }
  | { type: 'connection'; worker_id: string; up: boolean; down_since: string | null }
  | { type: 'container_started'; cursor: string; container: string; at: string | null }
  | { type: 'printed'; cursor: string; container: string; offset: number; data: string }
  | { type: 'container_ended'; cursor: string; container: string; exit_code: number; reason: string; at: string | null }
  | ({ type: 'numbers' } & LiveNumbers)
  | { type: 'queries'; queries: ListedQuery[] }
  | { type: 'ended'; status: AttemptStatus }
  | { type: 'error'; code: 'not_found' | 'invalid' | 'unavailable'; message: string };
