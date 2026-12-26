// The queries the attempts of the mock send, in the messages run-controller lists them in.
import { NODE_TYPE_RUNTIME, type NodeType } from '../src/server/generated/vocabulary.gen';

export interface MockQuery {
  position: number;
  kind: string;
  table: string;
  sent_after_milliseconds: number;
  milliseconds: number;
  rows: number | null;
  before_code_start: boolean;
  failed: boolean;
}

export interface MockQueryTotals {
  kind: string;
  count: number;
  milliseconds: number;
  rows: number | null;
}

// A query a node's runtime sends: its share of the node's warehouse time, and its rows
// when the warehouse tells them.
interface Sent {
  kind: string;
  share: number;
  rows?: number;
  beforeCode?: boolean;
  failed?: boolean;
  // Whether it writes the node's table, which only the Python runtime names.
  writes?: boolean;
}

// The most queries a query list holds.
const MAX_LISTED = 300;

// With these dbt asks which schemas and tables there are, before it runs the model.
const DBT_ASKS: Sent[] = [
  { kind: 'SELECT', share: 1, rows: 9, beforeCode: true },
  { kind: 'SELECT', share: 3, rows: 46, beforeCode: true },
];

function sentByDbt(nodeType: NodeType, rows: number, fails: boolean): Sent[] {
  if (fails) {
    return [
      ...DBT_ASKS,
      { kind: 'BEGIN', share: 0.01 }, { kind: 'CREATE', share: 40, failed: true }, { kind: 'ROLLBACK', share: 0.1 },
    ];
  }
  const builds: Sent[] = nodeType === 'dbt-seed'
    ? [
      { kind: 'CREATE', share: 1 },
      ...Array.from({ length: 4 }, (_, i) => ({ kind: 'INSERT', share: 10 + i, rows: 10_000 })),
      { kind: 'COMMIT', share: 2 },
    ]
    : [
      { kind: 'BEGIN', share: 0.01 },
      { kind: 'CREATE', share: 90, rows },
      { kind: 'ALTER', share: 0.2 }, { kind: 'ALTER', share: 0.2 },
      { kind: 'COMMIT', share: 3 },
      { kind: 'DROP', share: 1.5 },
    ];
  return [...DBT_ASKS, ...builds];
}

// The queries of a dbt model whose macro sends one query for each of 309 partitions.
const ONE_FOR_EACH_PARTITION: Sent[] = [
  ...DBT_ASKS,
  ...Array.from({ length: 309 }, (_, i) => ({ kind: 'SELECT', share: 1 + ((i * 7) % 13) / 10, rows: 1 + ((i * 11) % 40) })),
  { kind: 'CREATE', share: 250, rows: 182_400 },
];

function sentByPython(rows: number): Sent[] {
  return [
    { kind: 'SELECT', share: 30, rows },
    { kind: 'SELECT', share: 12, rows: 730 },
    { kind: 'CREATE', share: 1, writes: true },
    ...Array.from({ length: 3 }, (_, i) => ({ kind: 'INSERT', share: 8 + i, rows: 5_000, writes: true })),
    { kind: 'COMMIT', share: 2 },
  ];
}

// buildQueries gives the queries of one attempt of a node, one after the other, whose
// times add up to the node's warehouse time. Those before its code starts are spread over
// the time its runtime takes to start, and the others over the time it works.
export function buildQueries(
  node: { id: string; type: NodeType; rows: number; oneForEachPartition: boolean },
  lengths: { runtime_start: number; warehouse_time: number; runtime_work: number },
  fails: boolean,
): MockQuery[] {
  const python = NODE_TYPE_RUNTIME[node.type] === 'python';
  let sent = python ? sentByPython(node.rows) : sentByDbt(node.type, node.rows, fails);
  if (node.oneForEachPartition && !fails) sent = ONE_FOR_EACH_PARTITION;

  const shares = sent.reduce((sum, q) => sum + q.share, 0);
  const before = sent.filter(q => q.beforeCode).length;
  let waited = 0;
  return sent.map((q, i) => {
    const worked = i < before
      ? (lengths.runtime_start * (i + 1)) / (before + 1)
      : lengths.runtime_start + (lengths.runtime_work * (i - before + 1)) / (sent.length - before + 1);
    const milliseconds = (lengths.warehouse_time * q.share) / shares;
    const query = {
      position: i + 1,
      kind: q.kind,
      table: python && q.writes ? node.id.split('.').slice(1).join('.') : '',
      sent_after_milliseconds: worked + waited,
      milliseconds,
      rows: q.rows ?? null,
      before_code_start: q.beforeCode ?? false,
      failed: q.failed ?? false,
    };
    waited += milliseconds;
    return query;
  });
}

// slowest gives the queries a query list holds, in the order they were sent.
export function slowest(queries: MockQuery[]): MockQuery[] {
  const held = new Set([...queries].sort((a, b) => b.milliseconds - a.milliseconds).slice(0, MAX_LISTED));
  return queries.filter(q => held.has(q));
}

// totalsOf adds queries up per kind, in the order of the kinds' names.
export function totalsOf(queries: MockQuery[]): MockQueryTotals[] {
  const kinds = [...new Set(queries.map(q => q.kind))].sort();
  return kinds.map((kind) => {
    const own = queries.filter(q => q.kind === kind);
    const rows = own.flatMap(q => q.rows ?? []);
    return {
      kind,
      count: own.length,
      milliseconds: own.reduce((sum, q) => sum + q.milliseconds, 0),
      rows: rows.length > 0 ? rows.reduce((sum, n) => sum + n, 0) : null,
    };
  });
}
