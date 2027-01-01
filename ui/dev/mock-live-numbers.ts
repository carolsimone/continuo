// The live numbers of the mock's attempts that run, in the messages execution-controller
// sends them in. Each runs a dbt model, and none ever ends.
import type { AttemptStage } from '../src/server/generated/vocabulary.gen';
import { slowest, totalsOf, type MockQuery, type MockQueryTotals } from './mock-queries';

const MIB = 1024 * 1024;

// What an attempt that runs does after its start: it sends query after query, or it waits for
// one long query.
export type LiveCase = 'query after query' | 'one long query';

// One thing dbt does after the other: it works, then it sends a query and waits for the
// answer. The times are in milliseconds.
interface Step {
  work: number;
  kind: string;
  wait: number;
  rows: number | null;
}

// With the first two dbt asks which schemas and tables there are, before the model's code
// starts.
const BEFORE_CODE = 2;
const START: Step[] = [
  { work: 2_600, kind: 'SELECT', wait: 140, rows: 9 },
  { work: 900, kind: 'SELECT', wait: 420, rows: 46 },
  { work: 700, kind: 'BEGIN', wait: 2, rows: null },
];
// How long after its main container the code of an attempt starts.
export const CODE_STARTS_AFTER_MS = START.slice(0, BEFORE_CODE).reduce((sum, { work, wait }) => sum + work + wait, 0);
const THEN: Record<LiveCase, Step> = {
  'query after query': { work: 1_400, kind: 'INSERT', wait: 3_100, rows: 5_000 },
  'one long query': { work: 15, kind: 'CREATE', wait: Infinity, rows: null },
};

export interface MockLiveNumbers {
  // How many queries ended so far, and the ones their list holds.
  ended: number;
  queries: MockQuery[];
  numbers: {
    stage: AttemptStage;
    memory_bytes: number;
    memory_peak_bytes: number;
    cpu_time_milliseconds: number;
    runtime_start_milliseconds: number;
    warehouse_time_milliseconds: number;
    runtime_work_milliseconds: number;
    waiting: { position: number; kind: string; milliseconds: number } | null;
    query_totals: MockQueryTotals[];
  };
}

// liveNumbersAt gives what the pod of an attempt tells once its main container has run for
// ran milliseconds.
export function liveNumbersAt(how: LiveCase, ran: number): MockLiveNumbers {
  const ended: MockQuery[] = [];
  let [starting, working, waited, waiting]: [number, number, number, MockLiveNumbers['numbers']['waiting']] = [0, 0, 0, null];
  for (let left = ran; left > 0;) {
    const { work, kind, wait, rows } = START[ended.length] ?? THEN[how];
    const beforeCode = ended.length < BEFORE_CODE;
    const worked = Math.min(work, left);
    if (beforeCode) starting += worked;
    else working += worked;
    left -= worked;
    if (left === 0) break;
    const position = ended.length + 1;
    const milliseconds = Math.min(wait, left);
    if (left < wait) waiting = { position, kind, milliseconds };
    else {
      ended.push({
        position, kind, table: '', sent_after_milliseconds: ran - left, milliseconds, rows, before_code_start: beforeCode, failed: false,
      });
    }
    waited += milliseconds;
    left -= milliseconds;
  }
  return {
    ended: ended.length,
    queries: slowest(ended),
    numbers: {
      stage: waiting ? 'warehouse_time' : 'runtime_work',
      memory_bytes: Math.round((180 + 30 * Math.sin(ran / 5_000)) * MIB),
      memory_peak_bytes: 210 * MIB,
      cpu_time_milliseconds: Math.round(0.9 * starting + 0.5 * working + 0.02 * waited),
      runtime_start_milliseconds: Math.round(starting),
      warehouse_time_milliseconds: Math.round(waited),
      runtime_work_milliseconds: Math.round(working),
      waiting,
      query_totals: totalsOf(ended),
    },
  };
}
