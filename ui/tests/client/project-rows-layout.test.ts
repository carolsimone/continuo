import { describe, expect, it } from 'vitest';
import { buildBoxes } from '../../src/client/graph-boxes';
import { ROWS_SIZES, layoutProjectRows, type RowsLayout } from '../../src/client/project-rows-layout';
import type { GraphEdge, GraphNode } from '../../src/client/types';
import { DAILY_EDGES, DAILY_NODES } from './fixtures/daily-graph';
import { edge, graphNode, seededRandom, shuffled } from './fixtures/random-graph';

const byProject = (n: GraphNode): string | null =>
  n.node_type === 'unknown-external' ? null : n.node_id.split('.')[0];

function layout(nodes: GraphNode[], edges: GraphEdge[], open: string[] = []): RowsLayout {
  const boxes = buildBoxes(nodes, edges, byProject);
  return layoutProjectRows(nodes.map((n) => n.node_id), edges, boxes, new Set(open));
}

const boxIn = (l: RowsLayout, boxId: string) => l.boxes.find((b) => b.boxId === boxId)!;
const chipIn = (l: RowsLayout, nodeId: string) => l.chips.find((c) => c.nodeId === nodeId)!;
const rowOf = (l: RowsLayout, key: string) => l.rows.find((r) => r.key === key)!;

// Which row and column a box sits in, read from its position.
function cellOf(l: RowsLayout, boxId: string): { row: string; column: number } {
  const box = boxIn(l, boxId);
  const row = l.rows.find((r) => box.y >= r.top && box.y + box.height <= r.top + r.height)!;
  const column = l.columns.findIndex((c) => box.x >= c.left && box.x + box.width <= c.left + c.width);
  return { row: row.key, column };
}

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
    expect(l.rows.map((r) => r.key)).toEqual([
      'core', 'project-1', 'project-py', 'finance', 'project-3', 'marketing', 'project-2',
    ]);
    expect(l.rows.every((r) => r.label === r.key && r.group === r.key)).toBe(true);
    expect(l.columns).toHaveLength(5);
  });

  it('puts each box in its project row and its switch count column', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    const boxes = buildBoxes(DAILY_NODES, DAILY_EDGES, byProject).boxes;
    expect(l.boxes).toHaveLength(13);
    for (const box of boxes) {
      expect(cellOf(l, box.id), box.id).toEqual({ row: box.group, column: box.switchCount });
      expect(boxIn(l, box.id)).toMatchObject({ open: false, width: ROWS_SIZES.boxWidth, height: ROWS_SIZES.boxHeight });
    }
    expect(l.chips).toEqual([]);
  });

  it('opening a box widens only its column and grows only its row', () => {
    const closed = layout(DAILY_NODES, DAILY_EDGES);
    const opened = layout(DAILY_NODES, DAILY_EDGES, ['finance@1']);

    opened.columns.forEach((c, i) => {
      if (i === 1) expect(c.width).toBeGreaterThan(closed.columns[i].width);
      else expect(c.width).toBe(closed.columns[i].width);
    });
    for (const row of opened.rows) {
      const before = rowOf(closed, row.key).height;
      if (row.key === 'finance') expect(row.height).toBeGreaterThan(before);
      else expect(row.height).toBe(before);
    }
    for (const box of closed.boxes) {
      expect(cellOf(opened, box.boxId), box.boxId).toEqual(cellOf(closed, box.boxId));
    }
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
    for (const chip of l.chips) {
      expect(chip.boxId).toBe('finance@1');
      expect(chip.y).toBeGreaterThanOrEqual(box.y + ROWS_SIZES.openHeaderHeight);
      expect(chip.y + chip.height).toBeLessThanOrEqual(box.y + box.height);
      expect(chip.x + chip.width).toBeLessThanOrEqual(box.x + box.width);
    }
    expect(box.width).toBe(2 * ROWS_SIZES.openPadX + 4 * ROWS_SIZES.chipWidth + 3 * ROWS_SIZES.chipGapX);
  });

  it('draws one arrow for two edges with the same two ends', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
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
    expect(ends).not.toContain('core@0 → finance@1');
  });

  it('draws an arrow from the right side of its start to the left side of its end', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    const arrow = l.arrows.find((a) => a.from === 'core@0' && a.to === 'finance@1')!;
    const from = boxIn(l, 'core@0');
    const to = boxIn(l, 'finance@1');
    expect(arrow.start).toEqual({ x: from.x + from.width, y: from.y + from.height / 2 });
    expect(arrow.end).toEqual({ x: to.x, y: to.y + to.height / 2 });
    expect(arrow.path.startsWith(`M${arrow.start.x},${arrow.start.y} C`)).toBe(true);
    expect(arrow.path.endsWith(`${arrow.end.x},${arrow.end.y}`)).toBe(true);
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
    expect(layout(DAILY_NODES, DAILY_EDGES).rows.some((r) => r.outside)).toBe(false);
  });

  it('puts unknown-external nodes in a first row, as chips in the first column', () => {
    const l = layout(WITH_EXTERNAL_NODES, WITH_EXTERNAL_EDGES);
    expect(l.rows[0]).toMatchObject({ key: 'outside', label: 'read from outside', outside: true, group: null });
    expect(l.rows).toHaveLength(8);
    const chip = chipIn(l, '.raw.ad_spend');
    expect(chip.boxId).toBeNull();
    expect(chip.x).toBe(l.columns[0].left);
    expect(chip.y).toBeGreaterThanOrEqual(l.rows[0].top);
    expect(chip.y + chip.height).toBeLessThanOrEqual(l.rows[0].top + l.rows[0].height);
  });

  it('runs an arrow from the outside row to a box of the first column downward', () => {
    const l = layout(WITH_EXTERNAL_NODES, WITH_EXTERNAL_EDGES);
    const arrow = l.arrows.find((a) => a.from === '.raw.ad_spend' && a.to === 'core@0')!;
    const chip = chipIn(l, '.raw.ad_spend');
    const box = boxIn(l, 'core@0');
    expect(arrow.start).toEqual({ x: chip.x + chip.width / 2, y: chip.y + chip.height });
    expect(arrow.end).toEqual({ x: box.x + box.width / 2, y: box.y });
    // An arrow to a later column leaves the chip from its right side.
    const right = l.arrows.find((a) => a.from === '.raw.ad_spend' && a.to === 'marketing@2')!;
    expect(right.start).toEqual({ x: chip.x + chip.width, y: chip.y + chip.height / 2 });
  });

  it('stacks several unknown-external nodes in id order', () => {
    const nodes = [...WITH_EXTERNAL_NODES, graphNode('.raw.aaa', 'unknown-external')];
    const edges = [...WITH_EXTERNAL_EDGES, edge('.raw.aaa', 'core.analytics.seed_users')];
    const l = layout(nodes, edges);
    expect(chipIn(l, '.raw.aaa').y).toBeLessThan(chipIn(l, '.raw.ad_spend').y);
    expect(chipIn(l, '.raw.aaa').x).toBe(chipIn(l, '.raw.ad_spend').x);
  });
});

describe('layoutProjectRows, bands and size', () => {
  it('bands every second column and spans the whole stage', () => {
    const l = layout(DAILY_NODES, DAILY_EDGES);
    expect(l.bands.map((b) => b.column)).toEqual([1, 3]);
    const last = l.columns[l.columns.length - 1];
    expect(l.width).toBeGreaterThan(last.left + last.width);
    const lastRow = l.rows[l.rows.length - 1];
    expect(l.height).toBeGreaterThan(lastRow.top + lastRow.height);
    expect(l.columns[0].left).toBeGreaterThanOrEqual(l.labelWidth);
  });

  it('widens the label column for a long project name', () => {
    const nodes = [graphNode('a-very-long-project-name-indeed.s.x'), graphNode('b.s.y')];
    const short = layout([graphNode('a.s.x'), graphNode('b.s.y')], [edge('a.s.x', 'b.s.y')]);
    const long = layout(nodes, [edge('a-very-long-project-name-indeed.s.x', 'b.s.y')]);
    expect(long.labelWidth).toBeGreaterThan(short.labelWidth);
  });
});
