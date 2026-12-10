import { describe, expect, it } from 'vitest';
import { buildBoxes } from '../../src/client/graph-boxes';
import { ROWS_SIZES, layoutProjectRows, type RowsLayout } from '../../src/client/project-rows-layout';
import type { GraphEdge, GraphNode } from '../../src/client/types';
import { DAILY_EDGES, DAILY_NODES } from './fixtures/daily-graph';
import { edge, graphNode, seededRandom, shuffled } from './fixtures/random-graph';
import { EXTERNAL_INTO_ONE_BOX_GRAPH, TWO_SOURCES_INTO_ONE_BOX_GRAPH } from './fixtures/schedule-graphs';

const byProject = (n: GraphNode): string | null =>
  n.node_type === 'unknown-external' ? null : n.node_id.split('.')[0];

function layout(nodes: GraphNode[], edges: GraphEdge[], open: string[] = []): RowsLayout {
  const boxes = buildBoxes(nodes, edges, byProject);
  return layoutProjectRows(nodes.map((n) => n.node_id), edges, boxes, new Set(open));
}

const DAILY_BOXES = buildBoxes(DAILY_NODES, DAILY_EDGES, byProject).boxes;
const boxIn = (l: RowsLayout, boxId: string) => l.boxes.find((b) => b.boxId === boxId)!;
const chipIn = (l: RowsLayout, nodeId: string) => l.chips.find((c) => c.nodeId === nodeId)!;
const rowOf = (l: RowsLayout, group: string | null) => l.rows.find((r) => r.group === group)!;

// The row a box sits in, read from its position.
function rowGroupOf(l: RowsLayout, boxId: string): string | null {
  const box = boxIn(l, boxId);
  return l.rows.find((r) => box.y >= r.top && box.y + box.height <= r.top + r.height)!.group;
}

// The left edge of each switch count's column, read from the boxes in it.
function columnLefts(l: RowsLayout): number[] {
  const lefts: number[] = [];
  for (const box of DAILY_BOXES) {
    const x = boxIn(l, box.id).x;
    expect(lefts[box.switchCount] ?? x, box.id).toBe(x);
    lefts[box.switchCount] = x;
  }
  return lefts;
}

type Point = [number, number];

// The x,y pairs written in a piece of a path, in order.
const pairsOf = (text: string): Point[] =>
  [...text.matchAll(/(-?[\d.]+),(-?[\d.]+)/g)].map((m) => [Number(m[1]), Number(m[2])] as Point);

// The first and last points of an arrow's path.
function pathEnds(path: string): { start: Point; end: Point } {
  const points = pairsOf(path);
  return { start: points[0], end: points[points.length - 1] };
}

// A point of a Bézier curve with the given control points, by de Casteljau's
// rule; two control points give a straight line.
function bezierPoint(points: Point[], t: number): Point {
  let level = points;
  while (level.length > 1) {
    level = level.slice(1).map((p, i) => [
      level[i][0] + (p[0] - level[i][0]) * t,
      level[i][1] + (p[1] - level[i][1]) * t,
    ] as Point);
  }
  return level[0];
}

// Points along an arrow's path (M, L, Q and C commands), 20 on each segment.
function pathPoints(path: string): Point[] {
  const points: Point[] = [];
  let current: Point = [0, 0];
  for (const [, command, args] of path.matchAll(/([MLQC])([^MLQC]*)/g)) {
    const pairs = pairsOf(args);
    if (command === 'M') {
      current = pairs[0];
      points.push(current);
      continue;
    }
    for (let step = 1; step <= 20; step++) points.push(bezierPoint([current, ...pairs], step / 20));
    current = pairs[pairs.length - 1];
  }
  return points;
}

// Whether a point lies inside a rectangle, more than 1 px from its edges.
const strictlyInside = (r: { x: number; y: number; width: number; height: number }, [x, y]: Point) =>
  x > r.x + 1 && x < r.x + r.width - 1 && y > r.y + 1 && y < r.y + r.height - 1;

const EXTERNAL = graphNode('.raw.ad_spend', 'unknown-external');
const WITH_EXTERNAL_NODES = [...DAILY_NODES, EXTERNAL];
const WITH_EXTERNAL_EDGES = [
  ...DAILY_EDGES,
  edge('.raw.ad_spend', 'core.analytics.seed_users'),
  edge('.raw.ad_spend', 'marketing.analytics.marketing_spend_monthly'),
];

describe("layoutProjectRows on dev's daily graph", () => {
  it('orders the rows by the lowest switch count of their project, then by name', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    expect(l.rows.map((r) => r.group)).toEqual([
      'core', 'project-1', 'project-py', 'finance', 'project-3', 'marketing', 'project-2',
    ]);
    expect(l.rows.every((r) => r.label === r.group)).toBe(true);
  });

  it('puts each box in its project row and its switch count column, left to right', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    expect(l.boxes).toHaveLength(13);
    for (const box of DAILY_BOXES) {
      expect(rowGroupOf(l, box.id), box.id).toBe(box.group);
      expect(boxIn(l, box.id)).toMatchObject({ open: false, width: ROWS_SIZES.boxWidth, height: ROWS_SIZES.boxHeight });
    }
    const lefts = columnLefts(l);
    expect(lefts).toHaveLength(5);
    for (let c = 1; c < lefts.length; c++) {
      expect(lefts[c]).toBe(lefts[c - 1] + ROWS_SIZES.boxWidth + ROWS_SIZES.columnGap);
    }
    expect(lefts[0]).toBe(l.labelWidth);
    expect(l.chips).toEqual([]);
  });

  it('opening a box widens only its column and grows only its row', () => {
    const closed = layout(DAILY_NODES, DAILY_EDGES);
    const opened = layout(DAILY_NODES, DAILY_EDGES, ['finance@1']);
    const before = columnLefts(closed);
    const after = columnLefts(opened);
    const widened = boxIn(opened, 'finance@1').width - ROWS_SIZES.boxWidth;

    expect(widened).toBeGreaterThan(0);
    expect(after[0]).toBe(before[0]);
    expect(after[1]).toBe(before[1]);
    for (let c = 2; c < after.length; c++) expect(after[c]).toBe(before[c] + widened);

    for (const row of opened.rows) {
      const height = rowOf(closed, row.group).height;
      if (row.group === 'finance') expect(row.height).toBeGreaterThan(height);
      else expect(row.height).toBe(height);
    }
    for (const box of DAILY_BOXES) expect(rowGroupOf(opened, box.id), box.id).toBe(box.group);
    expect(boxIn(opened, 'finance@1').open).toBe(true);
  });

  it('places the chips of an open box in columns by their depth inside the box', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES, ['finance@1']);
    const x = (table: string) => chipIn(l, `finance.analytics.${table}`).x;
    const step = ROWS_SIZES.chipWidth + ROWS_SIZES.chipGapX;
    const left = boxIn(l, 'finance@1').x + ROWS_SIZES.openPadX;

    expect(x('seed_fx_rates_eur')).toBe(left);
    expect(x('seed_operational_costs')).toBe(left);
    expect(x('fx_transactions_eur')).toBe(left + step);
    expect(x('operational_costs_monthly')).toBe(left + step);
    expect(x('operational_cost_per_user')).toBe(left + 2 * step);
    expect(x('operation_cost_per_user_view')).toBe(left + 3 * step);

    // Every chip lies inside its box, below the header.
    const box = boxIn(l, 'finance@1');
    expect(l.chips).toHaveLength(6);
    for (const chip of l.chips) {
      expect(chip.y).toBeGreaterThanOrEqual(box.y + ROWS_SIZES.openHeaderHeight);
      expect(chip.y + chip.height).toBeLessThanOrEqual(box.y + box.height);
      expect(chip.x + chip.width).toBeLessThanOrEqual(box.x + box.width);
    }
    expect(box.width).toBe(2 * ROWS_SIZES.openPadX + 4 * ROWS_SIZES.chipWidth + 3 * ROWS_SIZES.chipGapX);
  });

  it('draws one arrow for two edges with the same two ends', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    // core@0 → finance@1 stands for two edges: seed_fx_transactions →
    // fx_transactions_eur and seed_users → operational_cost_per_user.
    expect(l.arrows.map((a) => `${a.from} → ${a.to}`)).toEqual(
      buildBoxes(DAILY_NODES, DAILY_EDGES, byProject).edges.map((e) => `${e.from} → ${e.to}`),
    );
  });

  it('ends an arrow at a chip inside an open box and at a closed box as a whole', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES, ['finance@1']);
    const ends = l.arrows.map((a) => `${a.from} → ${a.to}`);
    expect(ends).toContain('core@0 → finance.analytics.fx_transactions_eur');
    expect(ends).toContain('core@0 → finance.analytics.operational_cost_per_user');
    expect(ends).toContain('finance.analytics.fx_transactions_eur → core@2');
    expect(ends).toContain('finance.analytics.seed_fx_rates_eur → finance.analytics.fx_transactions_eur');
    expect(ends).toContain('core@2 → finance@3');
    expect(ends).not.toContain('core@0 → finance@1');
    expect(new Set(ends).size).toBe(ends.length);
  });

  it('draws an arrow from the right side of its start to the left side of its end', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    const arrow = l.arrows.find((a) => a.from === 'core@0' && a.to === 'finance@1')!;
    const from = boxIn(l, 'core@0');
    const to = boxIn(l, 'finance@1');
    expect(pathEnds(arrow.path)).toEqual({
      start: [from.x + from.width, from.y + from.height / 2],
      end: [to.x, to.y + to.height / 2],
    });
  });

  it('gives the same positions whatever order the nodes and edges come in', () => {
    const expected = layout(DAILY_NODES, DAILY_EDGES, ['finance@1', 'core@2']);
    for (let seed = 1; seed <= 10; seed++) {
      const random = seededRandom(seed);
      const result = layout(shuffled(DAILY_NODES, random), shuffled(DAILY_EDGES, random), ['core@2', 'finance@1']);
      expect(result, `seed ${seed}`).toEqual(expected);
    }
  });
});

describe('layoutProjectRows, read from outside', () => {
  it('has no outside row when the graph holds no unknown-external node', () => {
    expect(layout(DAILY_NODES, DAILY_EDGES).rows.some((r) => r.group === null)).toBe(false);
  });

  it('starts the first column after a 36 px gutter right of the label column', () => {
    const l = layout(WITH_EXTERNAL_NODES, WITH_EXTERNAL_EDGES);
    expect(boxIn(l, 'core@0').x).toBe(l.labelWidth + 36);
    expect(chipIn(l, '.raw.ad_spend').x).toBe(l.labelWidth + 36);
    // Every later column moves right by the gutter too.
    const without = layout(DAILY_NODES, DAILY_EDGES);
    expect(boxIn(l, 'finance@1').x - boxIn(without, 'finance@1').x)
      .toBe(36 + l.labelWidth - without.labelWidth);
  });

  it('puts unknown-external nodes in a first row, as chips in the first column', () => {
    const l = layout(WITH_EXTERNAL_NODES, WITH_EXTERNAL_EDGES);
    expect(l.rows[0]).toMatchObject({ group: null, label: 'read from outside' });
    expect(l.rows).toHaveLength(8);
    const chip = chipIn(l, '.raw.ad_spend');
    expect(chip.x).toBe(boxIn(l, 'core@0').x);
    expect(chip.y).toBeGreaterThanOrEqual(l.rows[0].top);
    expect(chip.y + chip.height).toBeLessThanOrEqual(l.rows[0].top + l.rows[0].height);
  });

  it('runs an arrow from the outside row to a closed box of the first column into its left side', () => {
    const l = layout(WITH_EXTERNAL_NODES, WITH_EXTERNAL_EDGES);
    const chip = chipIn(l, '.raw.ad_spend');
    const box = boxIn(l, 'core@0');
    const down = l.arrows.find((a) => a.from === '.raw.ad_spend' && a.to === 'core@0')!;
    expect(pathEnds(down.path)).toEqual({
      start: [chip.x, chip.y + chip.height / 2],
      end: [box.x, box.y + box.height / 2],
    });
    // An arrow to a later column keeps the curve from the chip's right side
    // to the box's left side.
    const right = l.arrows.find((a) => a.from === '.raw.ad_spend' && a.to === 'marketing@2')!;
    const marketing = boxIn(l, 'marketing@2');
    expect(pathEnds(right.path)).toEqual({
      start: [chip.x + chip.width, chip.y + chip.height / 2],
      end: [marketing.x, marketing.y + marketing.height / 2],
    });
    expect(right.path).toMatch(/^M[\d.]+,[\d.]+ C/);
  });

  it('stacks several unknown-external nodes in id order', () => {
    const nodes = [...WITH_EXTERNAL_NODES, graphNode('.raw.aaa', 'unknown-external')];
    const edges = [...WITH_EXTERNAL_EDGES, edge('.raw.aaa', 'core.analytics.seed_users')];
    const l = layout(nodes, edges);
    expect(chipIn(l, '.raw.aaa').y).toBeLessThan(chipIn(l, '.raw.ad_spend').y);
    expect(chipIn(l, '.raw.aaa').x).toBe(chipIn(l, '.raw.ad_spend').x);
  });

  it('keeps a row of its own for a project named like the outside row', () => {
    const nodes = [graphNode('.raw.x', 'unknown-external'), graphNode('outside.s.t')];
    const l = layout(nodes, [edge('.raw.x', 'outside.s.t')]);
    expect(l.rows.map((r) => [r.group, r.label])).toEqual([[null, 'read from outside'], ['outside', 'outside']]);
  });
});

describe('layoutProjectRows, arrows from the read from outside row', () => {
  const { nodes, edges } = EXTERNAL_INTO_ONE_BOX_GRAPH;
  const EXT = '.raw.crm_accounts';

  it('runs each arrow to a chip of a first-column box down the gutter, into the chip from its left', () => {
    const l = layout(nodes, edges, ['crm@0']);
    const from = chipIn(l, EXT);
    for (const target of ['crm.analytics.accounts_clean', 'crm.analytics.contacts_clean']) {
      const to = chipIn(l, target);
      const path = l.arrows.find((a) => a.from === EXT && a.to === target)!.path;
      expect(pathEnds(path), target).toEqual({
        start: [from.x, from.y + from.height / 2],
        end: [to.x, to.y + to.height / 2],
      });
      const points = pathPoints(path);
      // The last stretch runs right at the chip's middle, so the arrowhead
      // points into the chip from its left.
      const [x, y] = points[points.length - 2];
      expect(x, target).toBeLessThan(to.x);
      expect(y, target).toBe(to.y + to.height / 2);
      // The gutter lies between the label column and the first column.
      expect(Math.min(...points.map((p) => p[0])), target).toBeGreaterThan(l.labelWidth);
      for (const chip of l.chips) {
        expect(points.some((p) => strictlyInside(chip, p)), `${target} passes behind ${chip.nodeId}`).toBe(false);
      }
    }
  });

  // .raw.aaa, stacked above .raw.crm_accounts, feeds contacts_clean too.
  const withSecond = () => layout(
    [...nodes, graphNode('.raw.aaa', 'unknown-external')],
    [...edges, edge('.raw.aaa', 'crm.analytics.contacts_clean')],
    ['crm@0'],
  );
  // The x of the stretch of a gutter arrow that runs down: the middle of its
  // points.
  const laneOf = (path: string) => {
    const points = pathPoints(path);
    return points[Math.floor(points.length / 2)][0];
  };

  it('gives each outside chip its own lane, so arrows of two chips share no lane', () => {
    const l = withSecond();
    const lane = (from: string, to: string) => laneOf(l.arrows.find((a) => a.from === from && a.to === to)!.path);
    // The arrows of one chip share its lane and branch off at their ends.
    expect(lane(EXT, 'crm.analytics.accounts_clean')).toBe(lane(EXT, 'crm.analytics.contacts_clean'));
    // The upper chip takes the lane further left, 8 px right of the label
    // column, and the next lane is 4 px right of it, so no chip's stub
    // crosses another chip's lane.
    expect(lane('.raw.aaa', 'crm.analytics.contacts_clean')).toBe(l.labelWidth + 8);
    expect(lane(EXT, 'crm.analytics.contacts_clean')).toBe(l.labelWidth + 12);
  });

  it('turns an arrow into its end before it reaches the next lane, so it crosses that lane straight', () => {
    const { nodes: two, edges: twoEdges } = TWO_SOURCES_INTO_ONE_BOX_GRAPH;
    const l = layout(two, twoEdges, ['shop@0']);
    const nextLane = l.labelWidth + 12;
    const end = chipIn(l, 'shop.staging.stg_customers');
    const path = l.arrows.find((a) => a.from === '.raw.customers' && a.to === 'shop.staging.stg_customers')!.path;
    // .raw.orders' lane runs from its chip's middle down.
    const orders = chipIn(l, '.raw.orders');
    const laneTop = orders.y + orders.height / 2;
    const nearNextLane = pathPoints(path).filter(([x, y]) => Math.abs(x - nextLane) <= 1 && y > laneTop);
    expect(nearNextLane.length).toBeGreaterThan(0);
    // Where it passes .raw.orders' lane it already runs level, at its end's
    // middle, so it reads as a crossing and not as a branch.
    for (const [, y] of nearNextLane) expect(y).toBe(end.y + end.height / 2);
  });

  it('keeps every arrow of two stacked outside chips clear of every chip', () => {
    const l = withSecond();
    const gutterArrows = l.arrows.filter((a) => a.from.startsWith('.raw.'));
    expect(gutterArrows).toHaveLength(3);
    for (const a of gutterArrows) {
      const points = pathPoints(a.path);
      for (const chip of l.chips) {
        expect(points.some((p) => strictlyInside(chip, p)), `${a.from} → ${a.to} passes behind ${chip.nodeId}`).toBe(false);
      }
    }
  });

  it('keeps the gutter at 36 px for up to three outside chips and widens it 4 px for each one more', () => {
    const externals = (n: number) => Array.from({ length: n }, (_, i) => `.raw.e${i}`);
    const gutterOf = (n: number) => {
      const l = layout(
        [...externals(n).map((id) => graphNode(id, 'unknown-external')), graphNode('core.a.t')],
        externals(n).map((id) => edge(id, 'core.a.t')),
      );
      return boxIn(l, 'core@0').x - l.labelWidth;
    };
    expect(gutterOf(1)).toBe(36);
    expect(gutterOf(3)).toBe(36);
    expect(gutterOf(4)).toBe(40);
    expect(gutterOf(6)).toBe(48);
  });

  it('gives the same layout, lanes included, when the nodes and edges arrive in reverse order', () => {
    expect(layout([...nodes].reverse(), [...edges].reverse(), ['crm@0'])).toEqual(layout(nodes, edges, ['crm@0']));
    const two = TWO_SOURCES_INTO_ONE_BOX_GRAPH;
    expect(layout([...two.nodes].reverse(), [...two.edges].reverse())).toEqual(layout(two.nodes, two.edges));
  });
});

describe('layoutProjectRows, bands and size', () => {
  it('bands every second column and spans the whole stage', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    expect(l.bands.map((b) => b.column)).toEqual([1, 3]);
    const lefts = columnLefts(l);
    expect(l.bands[0].x).toBeLessThan(lefts[1]);
    expect(l.bands[0].x + l.bands[0].width).toBeGreaterThan(lefts[1] + ROWS_SIZES.boxWidth);
    expect(l.width).toBeGreaterThan(lefts[4] + ROWS_SIZES.boxWidth);
    const lastRow = l.rows[l.rows.length - 1];
    expect(l.height).toBeGreaterThan(lastRow.top + lastRow.height);
    expect(l.bands[0].y + l.bands[0].height).toBe(lastRow.top + lastRow.height);
  });

  it('widens the label column for a longer project name, up to a cap', () => {
    const labelWidthOf = (project: string) =>
      layout([graphNode(`${project}.s.x`), graphNode('b.s.y')], [edge(`${project}.s.x`, 'b.s.y')]).labelWidth;
    expect(labelWidthOf('a-longer-project')).toBeGreaterThan(labelWidthOf('a'));
    // A name of 50 characters is cut in a column no wider than the cap, so the
    // sticky column never covers a narrow graph.
    expect(labelWidthOf('p'.repeat(50))).toBe(ROWS_SIZES.labelMaxWidth);
    expect(labelWidthOf('p'.repeat(20))).toBeLessThanOrEqual(ROWS_SIZES.labelMaxWidth);
  });
});
