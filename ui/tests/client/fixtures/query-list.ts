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
// are, builds the table, cannot read its statistics, and commits.
export const DBT_QUERIES: AttemptQueries = {
  state: 'listed',
  queries: [
    aQuery(1, 'SELECT', 251, { sent_after_milliseconds: 2_100, rows: 14, before_code_start: true }),
    aQuery(2, 'CREATE', 34_000, { sent_after_milliseconds: 3_140, rows: 1_204_331 }),
    aQuery(3, 'SELECT', 1_348.6, { sent_after_milliseconds: 37_201.4, failed: true }),
    aQuery(4, 'COMMIT', 0.4, { sent_after_milliseconds: 38_600 }),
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
