import type { AttemptStatus } from '../generated/vocabulary.gen';

// A frame of the live output socket. Times are ISO 8601, null when unset;
// printed data is base64, since a chunk can end inside a character.
export type OutputFrame =
  | { type: 'accepted'; at: string | null }
  | { type: 'connection'; worker_id: string; up: boolean; down_since: string | null }
  | { type: 'container_started'; cursor: string; container: string; at: string | null }
  | { type: 'printed'; cursor: string; container: string; offset: number; data: string }
  | { type: 'container_ended'; cursor: string; container: string; exit_code: number; reason: string; at: string | null }
  | { type: 'ended'; status: AttemptStatus }
  | { type: 'error'; code: 'not_found' | 'invalid' | 'unavailable'; message: string };
