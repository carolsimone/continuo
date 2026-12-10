import { describe, expect, it } from 'vitest';
import { buildBoxes, type BoxGraph } from '../../src/client/graph-boxes';
import type { GraphEdge, GraphNode } from '../../src/client/types';
import { DAILY_EDGES, DAILY_NODES } from './fixtures/daily-graph';
import { edge, graphNode, randomTopology, seededRandom, shuffled } from './fixtures/random-graph';
import {
  DORMANT_NODE_GRAPH, EXTERNAL_INTO_ONE_BOX_GRAPH, LARGE_GRAPH, ONE_BOX_GRAPH, TWO_SOURCES_INTO_ONE_BOX_GRAPH,
} from './fixtures/schedule-graphs';

// The latest view groups by project, the first part of a node id, and boxes
// no unknown-external node.
const byProject = (n: GraphNode): string | null =>
  n.node_type === 'unknown-external' ? null : n.node_id.split('.')[0];

// Every rule holds for any group key. Each key comes with the node ids that
// put a table into a group under it.
const KEYS = [
  { name: 'project', groupOf: byProject, id: (group: string, table: string) => `${group}.s.${table}` },
  {
    name: 'schema',
    groupOf: (n: GraphNode): string | null => (n.node_type === 'unknown-external' ? null : n.node_id.split('.')[1]),
    id: (group: string, table: string) => `p.${group}.${table}`,
  },
];

// Each box as `<id>: <tables in the box's order>`.
function summary(graph: BoxGraph): string[] {
  return graph.boxes.map((b) => `${b.id}: ${b.nodeIds.map((n) => n.split('.').slice(2).join('.')).join(' ')}`);
}

describe.each(KEYS)('buildBoxes, grouped by $name', ({ groupOf, id }) => {
  // Builds the nodes and edges of a graph given as [group, table] pairs and
  // edges between their tables.
  function graph(tables: [string, string][], pairs: [string, string][]) {
    const idOf = new Map(tables.map(([group, table]) => [table, id(group, table)]));
    const nodes = tables.map(([, table]) => graphNode(idOf.get(table)!));
    const edges = pairs.map(([from, to]) => edge(idOf.get(from)!, idOf.get(to)!));
    return { nodes, edges, idOf };
  }

  // core.users → core.orders → finance.revenue → core.margin, and
  // finance.costs, which only core.margin reads.
  const WORKED: [string, string][] = [
    ['core', 'users'], ['core', 'orders'], ['finance', 'costs'], ['finance', 'revenue'], ['core', 'margin'],
  ];
  const WORKED_EDGES: [string, string][] = [
    ['users', 'orders'], ['orders', 'revenue'], ['revenue', 'margin'], ['costs', 'margin'],
  ];

  it('gives the worked example its three boxes: core, then finance, then core', () => {
    const { nodes, edges, idOf } = graph(WORKED, WORKED_EDGES);
    const result = buildBoxes(nodes, edges, groupOf);

    expect(summary(result)).toEqual(['core@0: users orders', 'finance@1: costs revenue', 'core@2: margin']);
    expect(result.boxes.map((b) => [b.group, b.switchCount])).toEqual([['core', 0], ['finance', 1], ['core', 2]]);
    expect(result.boxOf.get(idOf.get('costs')!)).toBe('finance@1');
    expect(result.edges).toEqual([{ from: 'core@0', to: 'finance@1' }, { from: 'finance@1', to: 'core@2' }]);
  });

  it('moves a chain of nodes that nothing feeds together, into the box just before their reader', () => {
    const { nodes, edges } = graph([...WORKED, ['finance', 'cost_rates']], [...WORKED_EDGES, ['cost_rates', 'costs']]);
    expect(summary(buildBoxes(nodes, edges, groupOf))).toEqual([
      'core@0: users orders', 'finance@1: cost_rates costs revenue', 'core@2: margin',
    ]);
  });

  it('keeps a node that no other group feeds and nothing reads at switch count 0', () => {
    const { nodes, edges, idOf } = graph(
      [['core', 'users'], ['finance', 'revenue'], ['finance', 'lonely']],
      [['users', 'revenue']],
    );
    const result = buildBoxes(nodes, edges, groupOf);
    expect(result.boxOf.get(idOf.get('lonely')!)).toBe('finance@0');
    expect(summary(result)).toEqual(['core@0: users', 'finance@0: lonely', 'finance@1: revenue']);
  });

  it('places a node read by two groups just before the earliest reader', () => {
    // core.x → finance.y → core.z → finance.w; marketing.s is read by z (2) and w (3).
    const { nodes, edges, idOf } = graph(
      [['core', 'x'], ['finance', 'y'], ['core', 'z'], ['finance', 'w'], ['marketing', 's']],
      [['x', 'y'], ['y', 'z'], ['z', 'w'], ['s', 'z'], ['s', 'w']],
    );
    const result = buildBoxes(nodes, edges, groupOf);
    expect(result.boxOf.get(idOf.get('s')!)).toBe('marketing@1');
  });

  it('never moves a node that another group feeds', () => {
    // y is fed by core, so it stays at 1 although its reader d sits at 3.
    const { nodes, edges, idOf } = graph(
      [['core', 'a'], ['finance', 'y'], ['finance', 'b'], ['core', 'c'], ['finance', 'd']],
      [['a', 'y'], ['a', 'b'], ['b', 'c'], ['c', 'd'], ['y', 'd']],
    );
    const result = buildBoxes(nodes, edges, groupOf);
    expect(result.boxOf.get(idOf.get('y')!)).toBe('finance@1');
    expect(result.boxOf.get(idOf.get('d')!)).toBe('finance@3');
  });

  // A → B → C, then C → B → C and C → A → C, with each step in a group of
  // its own: six boxes, group C at the start, the middle and the end.
  it('gives a graph that leaves group C and comes back to it twice six boxes', () => {
    const { nodes, edges } = graph(
      [['A', 'a0'], ['B', 'b1'], ['C', 'c2'], ['B', 'b3'], ['A', 'a3'], ['C', 'c4']],
      [['a0', 'b1'], ['b1', 'c2'], ['c2', 'b3'], ['b3', 'c4'], ['c2', 'a3'], ['a3', 'c4']],
    );
    const result = buildBoxes(nodes, edges, groupOf);
    expect(result.boxes.map((b) => b.id)).toEqual(['A@0', 'B@1', 'C@2', 'A@3', 'B@3', 'C@4']);
    expect(result.edges).toEqual([
      { from: 'A@0', to: 'B@1' },
      { from: 'A@3', to: 'C@4' },
      { from: 'B@1', to: 'C@2' },
      { from: 'B@3', to: 'C@4' },
      { from: 'C@2', to: 'A@3' },
      { from: 'C@2', to: 'B@3' },
    ]);
  });

  it('gives a graph of one group one box', () => {
    const { nodes, edges } = graph(
      [['core', 'x'], ['core', 'y'], ['core', 'z']],
      [['x', 'y'], ['y', 'z']],
    );
    const result = buildBoxes(nodes, edges, groupOf);
    expect(summary(result)).toEqual(['core@0: x y z']);
    expect(result.edges).toEqual([]);
  });

  it('boxes no unknown-external node, and counts no switch for its readers', () => {
    const { nodes, edges } = graph([['core', 'x'], ['finance', 'y']], [['x', 'y']]);
    const ext = graphNode('.raw.ext', 'unknown-external');
    const result = buildBoxes([ext, ...nodes], [edge('.raw.ext', id('core', 'x')), ...edges], groupOf);

    expect(result.boxOf.has('.raw.ext')).toBe(false);
    expect(summary(result)).toEqual(['core@0: x', 'finance@1: y']);
    expect(result.edges).toEqual([{ from: '.raw.ext', to: 'core@0' }, { from: 'core@0', to: 'finance@1' }]);
  });

  // core.c0 → finance.f1 → core.c2 → core.c4, and c4 sits at 4 through
  // f1 → marketing.m2 → growth.g3 → c4.
  const MERGE: [string, string][] = [
    ['core', 'c0'], ['finance', 'f1'], ['core', 'c2'], ['marketing', 'm2'], ['growth', 'g3'], ['core', 'c4'],
  ];
  const MERGE_EDGES: [string, string][] = [
    ['c0', 'f1'], ['f1', 'c2'], ['c2', 'c4'], ['f1', 'm2'], ['m2', 'g3'], ['g3', 'c4'],
  ];

  it('merges a box into the one box of its group it feeds, keeping the later switch count', () => {
    const { nodes, edges } = graph(MERGE, MERGE_EDGES);
    expect(summary(buildBoxes(nodes, edges, groupOf))).toEqual([
      'core@0: c0', 'finance@1: f1', 'marketing@2: m2', 'growth@3: g3', 'core@4: c2 c4',
    ]);
  });

  it('merges a box that feeds only one box of its group once another merge has joined its two targets', () => {
    // core.x feeds core.a (at 3, through marketing.m) and core.b (at 5,
    // through growth.g3 and ops.o4). core.a feeds only core.b, so it merges
    // first; then core.x feeds only that box and merges too.
    const { nodes, edges } = graph(
      [['core', 'c0'], ['finance', 'f1'], ['core', 'x'], ['marketing', 'm'], ['core', 'a'],
        ['growth', 'g3'], ['ops', 'o4'], ['core', 'b']],
      [['c0', 'f1'], ['f1', 'x'], ['f1', 'm'], ['m', 'a'], ['x', 'a'], ['x', 'b'], ['a', 'b'],
        ['m', 'g3'], ['g3', 'o4'], ['o4', 'b']],
    );
    expect(summary(buildBoxes(nodes, edges, groupOf))).toEqual([
      'core@0: c0', 'finance@1: f1', 'marketing@2: m', 'growth@3: g3', 'ops@4: o4', 'core@5: x a b',
    ]);
  });

  it('leaves a box that feeds two boxes alone', () => {
    const { nodes, edges } = graph([...MERGE, ['finance', 'f3']], [...MERGE_EDGES, ['c2', 'f3']]);
    expect(summary(buildBoxes(nodes, edges, groupOf))).toEqual([
      'core@0: c0', 'finance@1: f1', 'core@2: c2', 'marketing@2: m2', 'finance@3: f3', 'growth@3: g3', 'core@4: c4',
    ]);
  });

  it('gives the same boxes whatever order the nodes and edges come in', () => {
    const { nodes, edges } = graph(MERGE, MERGE_EDGES);
    const expected = buildBoxes(nodes, edges, groupOf);
    for (let seed = 1; seed <= 20; seed++) {
      const random = seededRandom(seed);
      const result = buildBoxes(shuffled(nodes, random), shuffled(edges, random), groupOf);
      expect(result, `seed ${seed}`).toEqual(expected);
    }
  });
});

describe("buildBoxes on dev's daily graph", () => {
  const BOXES = [
    'core@0: seed_fx_transactions seed_users',
    'project-1@0: seed_table_1 seed_table_2 seed_table_3 table_a table_aa table_b table_c',
    'project-py@0: demo_orders_csv fx_eur_usd_rates',
    'core@1: read_order read_order_v2',
    'finance@1: fx_transactions_eur operation_cost_per_user_view operational_cost_per_user operational_costs_monthly seed_fx_rates_eur seed_operational_costs',
    'project-3@1: table_d table_e table_f',
    'core@2: daily_transactions fx_corridor_monthly revenue_per_user seed_card_transactions user_activity_monthly',
    'marketing@2: channel_spend_summary fx_activity_by_channel marketing_cost_per_user marketing_spend_monthly seed_marketing_spend seed_user_acquisition',
    'project-2@2: table_g table_gg table_h table_new table_new_squared',
    'finance@3: ltv_cac_by_channel_cohort ltv_per_user',
    'project-3@3: table_i table_j table_k table_kv2',
    'project-py@3: py_daily_kpis',
    'core@4: dbt_daily_kpis',
  ];

  it('gives 13 boxes', () => {
    const result = buildBoxes(DAILY_NODES, DAILY_EDGES, byProject);
    // Each box's tables, sorted by name.
    const sorted = result.boxes.map((b) => {
      const tables = b.nodeIds.map((n) => n.split('.')[2]).sort();
      return `${b.id}: ${tables.join(' ')}`;
    });
    expect(sorted).toEqual(BOXES);
  });

  it('gives 13 box arrows', () => {
    const result = buildBoxes(DAILY_NODES, DAILY_EDGES, byProject);
    expect(result.edges.map((e) => `${e.from} → ${e.to}`)).toEqual([
      'core@0 → core@2', 'core@0 → finance@1', 'core@2 → finance@3', 'core@2 → project-py@3',
      'finance@1 → core@2', 'finance@1 → finance@3', 'finance@1 → marketing@2', 'marketing@2 → finance@3',
      'project-1@0 → project-3@1', 'project-2@2 → project-3@3', 'project-3@1 → project-2@2',
      'project-py@0 → core@1', 'project-py@3 → core@4',
    ]);
  });

  it("lists each box's nodes in the order the work runs, ties broken by node id", () => {
    const result = buildBoxes(DAILY_NODES, DAILY_EDGES, byProject);
    const finance = result.boxes.find((b) => b.id === 'finance@1')!;
    // Kahn's algorithm takes the ready node with the smallest id each time.
    expect(finance.nodeIds.map((n) => n.split('.')[2])).toEqual([
      'seed_fx_rates_eur', 'fx_transactions_eur', 'seed_operational_costs', 'operational_costs_monthly',
      'operational_cost_per_user', 'operation_cost_per_user_view',
    ]);
  });

  it('drops an edge that names a node the graph does not hold, and repeats of an edge', () => {
    const extra: GraphEdge[] = [...DAILY_EDGES, DAILY_EDGES[0], edge('gone.s.t', DAILY_NODES[0].node_id)];
    expect(buildBoxes(DAILY_NODES, extra, byProject)).toEqual(buildBoxes(DAILY_NODES, DAILY_EDGES, byProject));
  });
});

describe('buildBoxes on random topologies with no cycle', () => {
  const SEEDS = Array.from({ length: 300 }, (_, i) => i + 1);

  it('sends every arrow between two boxes to a box with a higher switch count', () => {
    for (const seed of SEEDS) {
      const { nodes, edges } = randomTopology(seededRandom(seed));
      const result = buildBoxes(nodes, edges, byProject);
      const countOf = new Map(result.boxes.map((b) => [b.id, b.switchCount]));
      for (const e of edges) {
        const from = result.boxOf.get(e.from_node_id);
        const to = result.boxOf.get(e.to_node_id);
        if (!from || !to || from === to) continue;
        expect(countOf.get(to)!, `seed ${seed}: ${from} → ${to}`).toBeGreaterThan(countOf.get(from)!);
      }
      for (const e of result.edges) {
        if (!countOf.has(e.from) || !countOf.has(e.to)) continue;
        expect(countOf.get(e.to)!, `seed ${seed}: ${e.from} → ${e.to}`).toBeGreaterThan(countOf.get(e.from)!);
      }
    }
  });

  it('puts every node but an unknown-external one in exactly one box, of its own group', () => {
    for (const seed of SEEDS) {
      const { nodes, edges } = randomTopology(seededRandom(seed));
      const result = buildBoxes(nodes, edges, byProject);
      const boxed = result.boxes.flatMap((b) => b.nodeIds);
      expect(new Set(boxed).size, `seed ${seed}`).toBe(boxed.length);
      const expected = nodes.filter((n) => byProject(n) !== null).map((n) => n.node_id).sort();
      expect([...boxed].sort(), `seed ${seed}`).toEqual(expected);
      for (const box of result.boxes) {
        for (const nodeId of box.nodeIds) {
          expect(nodeId.split('.')[0], `seed ${seed}: ${box.id}`).toBe(box.group);
          expect(result.boxOf.get(nodeId), `seed ${seed}`).toBe(box.id);
        }
      }
    }
  });

  it('gives the same boxes whatever order the merges run in', () => {
    for (const seed of SEEDS) {
      const { nodes, edges } = randomTopology(seededRandom(seed));
      const expected = buildBoxes(nodes, edges, byProject);
      const random = seededRandom(seed * 7919);
      const pickMerge = (candidates: string[]) => candidates[Math.floor(random() * candidates.length)];
      expect(buildBoxes(nodes, edges, byProject, { pickMerge }), `seed ${seed}`).toEqual(expected);
    }
  });

  it('gives the same boxes whatever order the nodes and edges come in', () => {
    for (const seed of SEEDS) {
      const { nodes, edges } = randomTopology(seededRandom(seed));
      const expected = buildBoxes(nodes, edges, byProject);
      const random = seededRandom(seed * 104729);
      expect(buildBoxes(shuffled(nodes, random), shuffled(edges, random), byProject), `seed ${seed}`)
        .toEqual(expected);
    }
  });
});

// The schedule graphs the mock of the ui's API serves each show one case of
// the latest view; these tests hold each graph to its case.
describe('buildBoxes, on the mock schedule graphs', () => {
  it('puts both readers of the unknown-external table in one box, with one arrow into it', () => {
    const { nodes, edges } = EXTERNAL_INTO_ONE_BOX_GRAPH;
    const result = buildBoxes(nodes, edges, byProject);
    expect(result.boxOf.get('crm.analytics.accounts_clean')).toBe('crm@0');
    expect(result.boxOf.get('crm.analytics.contacts_clean')).toBe('crm@0');
    expect(result.edges.filter((e) => e.from === '.raw.crm_accounts')).toEqual([{ from: '.raw.crm_accounts', to: 'crm@0' }]);
  });

  it('puts the readers of two unknown-external tables in one box, with one arrow from each table', () => {
    const { nodes, edges } = TWO_SOURCES_INTO_ONE_BOX_GRAPH;
    const result = buildBoxes(nodes, edges, byProject);
    expect(result.boxes.map((b) => b.id)).toEqual(['shop@0']);
    expect(result.edges).toEqual([
      { from: '.raw.customers', to: 'shop@0' },
      { from: '.raw.orders', to: 'shop@0' },
    ]);
  });

  it('boxes each dormant node with the nodes of its project', () => {
    const { nodes, edges } = DORMANT_NODE_GRAPH;
    const dormant = nodes.filter((n) => n.dormant);
    expect(dormant.map((n) => n.last_run_at)).toEqual(['2026-11-30T09:12:00Z', null]);
    const result = buildBoxes(nodes, edges, byProject);
    expect(result.boxes.map((b) => b.id)).toEqual(['orders@0']);
  });

  it('makes one box of the one-box graph', () => {
    const { nodes, edges } = ONE_BOX_GRAPH;
    expect(buildBoxes(nodes, edges, byProject).boxes).toHaveLength(1);
  });

  it('boxes every built node of the large graph, of eight projects, with dormant and unknown-external nodes', () => {
    const { nodes, edges } = LARGE_GRAPH;
    const built = nodes.filter((n) => n.node_type !== 'unknown-external');
    expect(built).toHaveLength(500);
    expect(nodes.some((n) => n.dormant)).toBe(true);
    expect(new Set(built.map((n) => n.node_id.split('.')[0])).size).toBe(8);
    const result = buildBoxes(nodes, edges, byProject);
    expect(built.every((n) => result.boxOf.has(n.node_id))).toBe(true);
    expect(result.boxes.length).toBeGreaterThan(8);
  });
});
