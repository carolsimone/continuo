import { vi } from 'vitest';
import type { AttemptQueries, ListedQuery } from '../../../src/client/types';

// aQuery is one query of an attempt, of which nobody told more than its kind, when it was
// sent and how long it took, but what a test gives.
export function aQuery(position: number, kind: string, milliseconds: number, over: Partial<ListedQuery> = {}): ListedQuery {
  return {
    position, kind, table: null, sent_after_milliseconds: 0, milliseconds, rows: null,
    before_code_start: false, failed: false, ...over,
  };
}

// The four queries of a dbt node, in the order they were sent: dbt asks which tables there
// are, builds the table, cannot read its statistics, and commits. They fit the runtime of
// EVERY_STAGE_KNOWN (attempt-telemetry.ts).
export const DBT_QUERIES: AttemptQueries = {
  state: 'listed',
  queries: [
    aQuery(1, 'SELECT', 251, { sent_after_milliseconds: 2_100, rows: 14, before_code_start: true }),
    aQuery(2, 'CREATE', 34_000, { sent_after_milliseconds: 3_640, rows: 1_204_331 }),
    aQuery(3, 'SELECT', 1_348.6, { sent_after_milliseconds: 37_701.4, failed: true }),
    aQuery(4, 'COMMIT', 0.4, { sent_after_milliseconds: 39_100 }),
  ],
  total_count: 4,
  totals: [
    { kind: 'COMMIT', count: 1, milliseconds: 0.4, rows: null },
    { kind: 'CREATE', count: 1, milliseconds: 34_000, rows: 1_204_331 },
    { kind: 'SELECT', count: 2, milliseconds: 1_599.6, rows: 14 },
  ],
};

// serveQueryLists stands in for the ui's server: it answers each read with the next of
// answers, and any read after them with the last. It returns the URLs it was asked for.
export function serveQueryLists(...answers: (AttemptQueries | 'fails')[]): string[] {
  const asked: string[] = [];
  vi.stubGlobal('fetch', async (url: string) => {
    asked.push(url);
    const answer = answers[Math.min(asked.length, answers.length) - 1];
    return answer === 'fails' ? Response.json({ error: 'unavailable' }, { status: 503 }) : Response.json(answer);
  });
  return asked;
}

// The nine queries of the seed of SEED_ENDED (attempt-telemetry.ts), which dbt sent over 1.27
// seconds. It waited 207ms of them, and built the INSERT for 661ms before it sent it.
const SEED_SENT: [kind: string, at: number, milliseconds: number, rows: number | null][] = [
  ['SELECT', 4_409.302, 42.173, 138], ['SELECT', 4_556.081, 23.052, 58], ['SELECT', 4_619.096, 32.401, 2],
  ['COMMIT', 4_670.811, 2.971, null], ['DROP', 4_811.587, 19.234, null], ['CREATE', 4_851.006, 5.302, null],
  ['INSERT', 5_517.515, 41.811, 2_000], ['COMMIT', 5_616.653, 14.665, null], ['COMMIT', 5_652.686, 25.761, null],
];
export const SEED_QUERIES: AttemptQueries = listOf(SEED_SENT.map(([kind, at, milliseconds, rows], i) => (
  aQuery(i + 1, kind, milliseconds, { sent_after_milliseconds: at, rows, before_code_start: i < 4 })
)));

// listOf is the query list of an attempt that sent queries and no others, or total in all, of
// which these are the slowest.
export function listOf(queries: ListedQuery[], total = queries.length): AttemptQueries {
  const totals = [...new Set(queries.map(({ kind }) => kind))].map((kind) => {
    const own = queries.filter(q => q.kind === kind);
    return { kind, count: own.length, milliseconds: own.reduce((sum, q) => sum + q.milliseconds, 0), rows: null };
  });
  return { state: 'listed', queries, total_count: total, totals };
}
