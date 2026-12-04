// Places the project rows view of a schedule's latest graph: one row per
// group, one column per switch count, a box in its group's row and its switch
// count's column, and the arrows between what is on screen. Every position
// comes from the boxes, the set of open boxes and the fixed sizes below;
// nothing is measured from the page, so the same graph always gives the same
// layout, whatever order its nodes and edges arrive in.
import { compareIds, type Box, type BoxGraph } from './graph-boxes';
import type { GraphEdge } from './types';

export const ROWS_SIZES = {
  // The label column: a colour dot and the row's name, estimated from the
  // label's font (12.5px semibold) since nothing is measured.
  labelLeft: 12,
  labelMinWidth: 132,
  labelCharWidth: 7.4,
  labelDotWidth: 18,
  labelRightMargin: 20,
  padTop: 16,
  padRight: 24,
  padBottom: 16,
  columnGap: 56,
  rowPad: 12,
  boxWidth: 176,
  boxHeight: 64,
  chipWidth: 168,
  chipHeight: 30,
  chipGapX: 32,
  chipGapY: 10,
  openPadX: 12,
  openHeaderHeight: 32,
  openPadBottom: 12,
  // Below this horizontal room between two ends, an arrow runs up or down.
  minArrowRun: 16,
} as const;

export interface RowsRow {
  // The group, or 'outside' for the row of nodes in no box.
  key: string;
  label: string;
  outside: boolean;
  group: string | null;
  top: number;
  height: number;
}

export interface RowsColumn {
  left: number;
  width: number;
}

export interface RowsBand {
  column: number;
  left: number;
  width: number;
  top: number;
  height: number;
}

export interface Rect {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface RowsBox extends Rect {
  boxId: string;
  open: boolean;
}

export interface RowsChip extends Rect {
  nodeId: string;
  // The open box the chip sits in, or null for a node in no box.
  boxId: string | null;
}

export interface Point {
  x: number;
  y: number;
}

export interface RowsArrow {
  // Each end is a chip's node id or a closed box's id.
  from: string;
  to: string;
  start: Point;
  end: Point;
  path: string;
}

export interface RowsLayout {
  width: number;
  height: number;
  labelWidth: number;
  rows: RowsRow[];
  columns: RowsColumn[];
  bands: RowsBand[];
  boxes: RowsBox[];
  chips: RowsChip[];
  arrows: RowsArrow[];
}

const OUTSIDE_KEY = 'outside';
const OUTSIDE_LABEL = 'read from outside';

export function layoutProjectRows(
  nodeIds: readonly string[],
  edges: readonly GraphEdge[],
  graph: BoxGraph,
  open: ReadonlySet<string>,
): RowsLayout {
  const S = ROWS_SIZES;
  const known = new Set(nodeIds);
  const plainIds = [...known].filter((id) => !graph.boxOf.has(id)).sort(compareIds);
  const pairs = uniquePairs(edges, known);

  // Rows: the outside row first, then each group by its lowest switch count.
  const firstCount = new Map<string, number>();
  for (const box of graph.boxes) {
    firstCount.set(box.group, Math.min(firstCount.get(box.group) ?? Infinity, box.switchCount));
  }
  const groups = [...firstCount.keys()].sort((a, b) => firstCount.get(a)! - firstCount.get(b)! || compareIds(a, b));

  // The inside of every open box: each chip's column (its depth inside the
  // box) and place in that column, and the box's size.
  const insides = new Map<string, OpenInside>();
  for (const box of graph.boxes) if (open.has(box.id)) insides.set(box.id, openInside(box, pairs));

  const boxSize = (box: Box) => insides.get(box.id) ?? { width: S.boxWidth, height: S.boxHeight };
  const columnCount = graph.boxes.reduce((n, b) => Math.max(n, b.switchCount + 1), plainIds.length > 0 ? 1 : 0);
  const columnWidths: number[] = Array.from({ length: columnCount }, (_, c) => (c === 0 && plainIds.length > 0 ? S.chipWidth : 0));
  for (const box of graph.boxes) {
    columnWidths[box.switchCount] = Math.max(columnWidths[box.switchCount], S.boxWidth, boxSize(box).width);
  }

  const labels = [...(plainIds.length > 0 ? [OUTSIDE_LABEL] : []), ...groups];
  const labelWidth = Math.max(
    S.labelMinWidth,
    Math.ceil(
      S.labelLeft + S.labelDotWidth + S.labelRightMargin
        + Math.max(0, ...labels.map((l) => l.length)) * S.labelCharWidth,
    ),
  );

  const columns: RowsColumn[] = [];
  let x = labelWidth;
  for (const width of columnWidths) {
    columns.push({ left: x, width });
    x += width + S.columnGap;
  }
  const width = (columns.length > 0 ? x - S.columnGap : labelWidth) + S.padRight;

  const rows: RowsRow[] = [];
  let y = S.padTop;
  if (plainIds.length > 0) {
    const height = 2 * S.rowPad + stackHeight(plainIds.length);
    rows.push({ key: OUTSIDE_KEY, label: OUTSIDE_LABEL, outside: true, group: null, top: y, height });
    y += height;
  }
  const rowOf = new Map<string, RowsRow>();
  for (const group of groups) {
    const tallest = graph.boxes
      .filter((b) => b.group === group)
      .reduce<number>((h, b) => Math.max(h, boxSize(b).height), S.boxHeight);
    const row: RowsRow = { key: group, label: group, outside: false, group, top: y, height: 2 * S.rowPad + tallest };
    rows.push(row);
    rowOf.set(group, row);
    y += row.height;
  }
  const height = y + S.padBottom;

  const bands: RowsBand[] = columns
    .map((c, column) => ({ column, c }))
    .filter(({ column }) => column % 2 === 1)
    .map(({ column, c }) => ({
      column,
      left: c.left - S.columnGap / 2 + 4,
      width: c.width + S.columnGap - 8,
      top: S.padTop,
      height: y - S.padTop,
    }));

  const boxes: RowsBox[] = [];
  const chips: RowsChip[] = [];
  const rectOf = new Map<string, Rect>();
  plainIds.forEach((nodeId, i) => {
    const chip: RowsChip = {
      nodeId, boxId: null, x: columns[0].left, y: rows[0].top + S.rowPad + i * (S.chipHeight + S.chipGapY),
      width: S.chipWidth, height: S.chipHeight,
    };
    chips.push(chip);
    rectOf.set(nodeId, chip);
  });
  for (const box of graph.boxes) {
    const row = rowOf.get(box.group)!;
    const size = boxSize(box);
    const rect: RowsBox = {
      boxId: box.id, open: insides.has(box.id),
      x: columns[box.switchCount].left, y: row.top + (row.height - size.height) / 2,
      width: size.width, height: size.height,
    };
    boxes.push(rect);
    const inside = insides.get(box.id);
    if (!inside) {
      rectOf.set(box.id, rect);
      continue;
    }
    for (const place of inside.places) {
      const chip: RowsChip = {
        nodeId: place.nodeId, boxId: box.id,
        x: rect.x + S.openPadX + place.column * (S.chipWidth + S.chipGapX),
        y: rect.y + S.openHeaderHeight + place.offset,
        width: S.chipWidth, height: S.chipHeight,
      };
      chips.push(chip);
      rectOf.set(place.nodeId, chip);
    }
  }

  // An arrow ends at a chip, or at a closed box when its node is inside one.
  const endOf = (nodeId: string): string => {
    const boxId = graph.boxOf.get(nodeId);
    return boxId !== undefined && !insides.has(boxId) ? boxId : nodeId;
  };
  const arrowKeys = new Set<string>();
  const arrows: RowsArrow[] = [];
  for (const [fromNode, toNode] of pairs) {
    const from = endOf(fromNode);
    const to = endOf(toNode);
    const key = `${from}\n${to}`;
    if (from === to || arrowKeys.has(key)) continue;
    arrowKeys.add(key);
    arrows.push({ from, to, ...arrowBetween(rectOf.get(from)!, rectOf.get(to)!) });
  }
  arrows.sort((a, b) => compareIds(a.from, b.from) || compareIds(a.to, b.to));

  return { width, height, labelWidth, rows, columns, bands, boxes, chips, arrows };
}

function uniquePairs(edges: readonly GraphEdge[], known: Set<string>): [string, string][] {
  const keys = new Set<string>();
  const pairs: [string, string][] = [];
  for (const e of edges) {
    if (!known.has(e.from_node_id) || !known.has(e.to_node_id)) continue;
    const key = `${e.from_node_id}\n${e.to_node_id}`;
    if (keys.has(key)) continue;
    keys.add(key);
    pairs.push([e.from_node_id, e.to_node_id]);
  }
  return pairs.sort((a, b) => compareIds(a[0], b[0]) || compareIds(a[1], b[1]));
}

function stackHeight(count: number): number {
  return count * ROWS_SIZES.chipHeight + Math.max(0, count - 1) * ROWS_SIZES.chipGapY;
}

interface OpenInside {
  width: number;
  height: number;
  // Each chip's column inside the box and its offset below the header.
  places: { nodeId: string; column: number; offset: number }[];
}

// A chip's column inside an open box is its depth there: the longest chain of
// edges inside the box that leads to it. Each column keeps the box's order
// and is centred in the box's height.
function openInside(box: Box, pairs: [string, string][]): OpenInside {
  const S = ROWS_SIZES;
  const inBox = new Set(box.nodeIds);
  const readsFrom = new Map<string, string[]>(box.nodeIds.map((id) => [id, []]));
  for (const [from, to] of pairs) if (inBox.has(from) && inBox.has(to)) readsFrom.get(to)!.push(from);
  const depth = new Map<string, number>();
  const columns: string[][] = [];
  for (const id of box.nodeIds) {
    const d = readsFrom.get(id)!.reduce((m, from) => Math.max(m, depth.get(from)! + 1), 0);
    depth.set(id, d);
    (columns[d] ??= []).push(id);
  }
  const tallest = columns.reduce((m, c) => Math.max(m, c.length), 0);
  const places = columns.flatMap((ids, column) => {
    const shift = (stackHeight(tallest) - stackHeight(ids.length)) / 2;
    return ids.map((nodeId, i) => ({ nodeId, column, offset: shift + i * (S.chipHeight + S.chipGapY) }));
  });
  return {
    width: 2 * S.openPadX + columns.length * S.chipWidth + (columns.length - 1) * S.chipGapX,
    height: S.openHeaderHeight + stackHeight(tallest) + S.openPadBottom,
    places,
  };
}

// A curve from the right side of its start to the left side of its end, or,
// when the two have no room between them side by side, from the bottom of the
// upper one to the top of the lower one.
function arrowBetween(from: Rect, to: Rect): { start: Point; end: Point; path: string } {
  if (to.x - (from.x + from.width) >= ROWS_SIZES.minArrowRun) {
    const start = { x: from.x + from.width, y: from.y + from.height / 2 };
    const end = { x: to.x, y: to.y + to.height / 2 };
    const dx = Math.max(28, (end.x - start.x) / 2);
    return { start, end, path: `M${start.x},${start.y} C${start.x + dx},${start.y} ${end.x - dx},${end.y} ${end.x},${end.y}` };
  }
  const down = to.y >= from.y + from.height;
  const start = { x: from.x + from.width / 2, y: down ? from.y + from.height : from.y };
  const end = { x: to.x + to.width / 2, y: down ? to.y : to.y + to.height };
  const dy = Math.max(20, Math.abs(end.y - start.y) / 2) * (down ? 1 : -1);
  return { start, end, path: `M${start.x},${start.y} C${start.x},${start.y + dy} ${end.x},${end.y - dy} ${end.x},${end.y}` };
}
