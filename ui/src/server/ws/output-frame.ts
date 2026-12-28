import type { AttemptStatus } from '../generated/vocabulary.gen';
import type { LiveNumbers } from '../shared/live-numbers';
import type { ListedQuery } from '../shared/queries';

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
