// Places the project rows view of a schedule's latest graph: one row per
// group, one column per switch count, a box in its group's row and its switch
// count's column, and the arrows between what is on screen. Every position
// comes from the boxes, the set of open boxes and the fixed sizes below;
// nothing is measured from the page, so the same graph always gives the same
// layout, whatever order its nodes and edges arrive in.
import { compareIds, edgePairs, type Box, type BoxGraph } from './graph-boxes';
import { computeDepth } from './run-graph-helpers';
import type { GraphEdge } from './types';

export const ROWS_SIZES = {
  // The label column: a colour dot and the row's name, estimated from the
  // label's font (12.5px semibold) since nothing is measured.
  labelMinWidth: 132,
  // The widest the sticky label column gets, so it never covers a narrow
  // graph; a longer name is cut with an ellipsis.
  labelMaxWidth: 200,
  labelCharWidth: 7.4,
  labelChromeWidth: 50,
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
  // With a `read from outside` row, a gutter between the label column and the
  // first column, which the arrows from that row to the first column run
  // down, each outside chip's in a lane of its own: the gutter's least width,
  // where the first lane runs, how far apart the lanes are, the room between
  // the last lane and the first column, and the radius of the arrows'
  // corners, half the lane gap, so an arrow runs level again before it
  // crosses the next lane.
  gutterMinWidth: 36,
  laneStart: 8,
  laneGap: 4,
  laneClearance: 20,
  gutterCorner: 2,
} as const;

export interface RowsRow {
  // The row's group, or null for the row of nodes in no box.
  group: string | null;
  label: string;
  top: number;
  height: number;
}

export interface Rect {
  x: number;
  y: number;
  width: number;
  height: number;
}

// The light band behind every second column.
export interface RowsBand extends Rect {
  column: number;
}

export interface RowsBox extends Rect {
  boxId: string;
  open: boolean;
}

export interface RowsChip extends Rect {
  nodeId: string;
}

export interface RowsArrow {
  // Each end is a chip's node id or a closed box's id.
  from: string;
  to: string;
  path: string;
}

export interface RowsLayout {
  width: number;
  height: number;
  labelWidth: number;
  rows: RowsRow[];
  bands: RowsBand[];
  boxes: RowsBox[];
  chips: RowsChip[];
  arrows: RowsArrow[];
}

const OUTSIDE_LABEL = 'read from outside';

export function layoutProjectRows(
  nodeIds: readonly string[],
  edges: readonly GraphEdge[],
  graph: BoxGraph,
  open: ReadonlySet<string>,
): RowsLayout {
  const size = ROWS_SIZES;
  const unboxedIds = nodeIds.filter((id) => !graph.boxOf.has(id)).sort(compareIds);

  // Rows: the row of nodes in no box first, then each group by its lowest
  // switch count, then by name.
  const firstCount = new Map<string, number>();
  for (const box of graph.boxes) {
    firstCount.set(box.group, Math.min(firstCount.get(box.group) ?? Infinity, box.switchCount));
  }
  const groups = [...firstCount.keys()].sort((a, b) => firstCount.get(a)! - firstCount.get(b)! || compareIds(a, b));

  const openLayouts = new Map<string, OpenBoxLayout>();
  for (const box of graph.boxes) if (open.has(box.id)) openLayouts.set(box.id, openBoxLayout(box, edges));
  const boxSize = (box: Box) => openLayouts.get(box.id) ?? { width: size.boxWidth, height: size.boxHeight };

  const columnCount = graph.boxes.reduce((n, b) => Math.max(n, b.switchCount + 1), unboxedIds.length > 0 ? 1 : 0);
  const columnWidths: number[] = Array.from(
    { length: columnCount },
    (_, c) => (c === 0 && unboxedIds.length > 0 ? size.chipWidth : 0),
  );
  for (const box of graph.boxes) {
    columnWidths[box.switchCount] = Math.max(columnWidths[box.switchCount], size.boxWidth, boxSize(box).width);
  }

  const labels = [...(unboxedIds.length > 0 ? [OUTSIDE_LABEL] : []), ...groups];
  const longestLabel = labels.reduce((n, l) => Math.max(n, l.length), 0);
  const labelWidth = Math.min(
    size.labelMaxWidth,
    Math.max(size.labelMinWidth, Math.ceil(size.labelChromeWidth + longestLabel * size.labelCharWidth)),
  );

  // One lane per outside chip, in the order they stack, the top chip's
  // furthest left, so no chip's arrow crosses another chip's lane on its way
  // into the gutter.
  const laneX = (index: number) => labelWidth + size.laneStart + index * size.laneGap;
  const gutterWidth = unboxedIds.length === 0
    ? 0
    : Math.max(size.gutterMinWidth, laneX(unboxedIds.length - 1) - labelWidth + size.laneClearance);
  const columnLefts: number[] = [];
  let x = labelWidth + gutterWidth;
  for (const width of columnWidths) {
    columnLefts.push(x);
    x += width + size.columnGap;
  }
  const width = (columnCount > 0 ? x - size.columnGap : labelWidth) + size.padRight;

  const rows: RowsRow[] = [];
  let y = size.padTop;
  if (unboxedIds.length > 0) {
    const height = 2 * size.rowPad + stackHeight(unboxedIds.length);
    rows.push({ group: null, label: OUTSIDE_LABEL, top: y, height });
    y += height;
  }
  const rowOf = new Map<string, RowsRow>();
  for (const group of groups) {
    const tallest = graph.boxes
      .filter((b) => b.group === group)
      .reduce<number>((h, b) => Math.max(h, boxSize(b).height), size.boxHeight);
    const row: RowsRow = { group, label: group, top: y, height: 2 * size.rowPad + tallest };
    rows.push(row);
    rowOf.set(group, row);
    y += row.height;
  }
  const height = y + size.padBottom;

  const bands: RowsBand[] = [];
  for (let column = 1; column < columnCount; column += 2) {
    bands.push({
      column,
      x: columnLefts[column] - size.columnGap / 2 + 4,
      y: size.padTop,
      width: columnWidths[column] + size.columnGap - 8,
      height: y - size.padTop,
    });
  }

  const boxes: RowsBox[] = [];
  const chips: RowsChip[] = [];
  const rectOf = new Map<string, Rect>();
  unboxedIds.forEach((nodeId, i) => {
    const chip: RowsChip = {
      nodeId, x: columnLefts[0], y: rows[0].top + size.rowPad + i * (size.chipHeight + size.chipGapY),
      width: size.chipWidth, height: size.chipHeight,
    };
    chips.push(chip);
    rectOf.set(nodeId, chip);
  });
  for (const box of graph.boxes) {
    const row = rowOf.get(box.group)!;
    const { width: boxWidth, height: boxHeight } = boxSize(box);
    const inside = openLayouts.get(box.id);
    const rect: RowsBox = {
      boxId: box.id, open: inside !== undefined,
      x: columnLefts[box.switchCount], y: row.top + (row.height - boxHeight) / 2,
      width: boxWidth, height: boxHeight,
    };
    boxes.push(rect);
    if (!inside) {
      rectOf.set(box.id, rect);
      continue;
    }
    for (const place of inside.places) {
      const chip: RowsChip = {
        nodeId: place.nodeId,
        x: rect.x + size.openPadX + place.column * (size.chipWidth + size.chipGapX),
        y: rect.y + size.openHeaderHeight + place.offset,
        width: size.chipWidth, height: size.chipHeight,
      };
      chips.push(chip);
      rectOf.set(place.nodeId, chip);
    }
  }

  // An arrow ends at a chip, or at a closed box when its node is inside one.
  // Between two closed ends it is an edge of the box graph; an edge with an
  // end inside an open box is drawn from its nodes.
  const ends = new Map<string, [string, string]>();
  const addArrow = (from: string, to: string) => {
    if (from !== to) ends.set(`${from}\n${to}`, [from, to]);
  };
  for (const e of graph.edges) if (!openLayouts.has(e.from) && !openLayouts.has(e.to)) addArrow(e.from, e.to);
  if (openLayouts.size > 0) {
    const endOf = (nodeId: string): string => {
      const boxId = graph.boxOf.get(nodeId);
      return boxId !== undefined && !openLayouts.has(boxId) ? boxId : nodeId;
    };
    const inOpenBox = (nodeId: string) => openLayouts.has(graph.boxOf.get(nodeId) ?? '');
    for (const [from, to] of edgePairs(edges, new Set(nodeIds))) {
      if (inOpenBox(from) || inOpenBox(to)) addArrow(endOf(from), endOf(to));
    }
  }
  // An arrow from the read from outside row to an end with no room beside it
  // runs down its chip's lane of the gutter; every other arrow is a curve.
  const laneIndex = new Map(unboxedIds.map((id, i) => [id, i]));
  const pathOf = (from: string, to: string): string => {
    const start = rectOf.get(from)!;
    const end = rectOf.get(to)!;
    const lane = laneIndex.get(from);
    return lane !== undefined && !sideBySide(start, end)
      ? gutterArrowPath(start, end, laneX(lane))
      : arrowPath(start, end);
  };
  const arrows: RowsArrow[] = [...ends.values()]
    .sort((a, b) => compareIds(a[0], b[0]) || compareIds(a[1], b[1]))
    .map(([from, to]) => ({ from, to, path: pathOf(from, to) }));

  return { width, height, labelWidth, rows, bands, boxes, chips, arrows };
}

function stackHeight(count: number): number {
  return count * ROWS_SIZES.chipHeight + Math.max(0, count - 1) * ROWS_SIZES.chipGapY;
}

// The inside of an open box: its size and where each of its chips goes.
interface OpenBoxLayout {
  width: number;
  height: number;
  // Each chip's column inside the box and its offset below the header.
  places: { nodeId: string; column: number; offset: number }[];
}

// A chip's column inside an open box is its depth there: the longest chain of
// edges inside the box that leads to it. Each column keeps the box's order
// and is centred in the box's height.
function openBoxLayout(box: Box, edges: readonly GraphEdge[]): OpenBoxLayout {
  const size = ROWS_SIZES;
  const depth = computeDepth(box.nodeIds, edges);
  const columns: string[][] = [];
  for (const id of box.nodeIds) (columns[depth[id]] ??= []).push(id);
  const tallest = columns.reduce((m, c) => Math.max(m, c.length), 0);
  const places = columns.flatMap((ids, column) => {
    const shift = (stackHeight(tallest) - stackHeight(ids.length)) / 2;
    return ids.map((nodeId, i) => ({ nodeId, column, offset: shift + i * (size.chipHeight + size.chipGapY) }));
  });
  return {
    width: 2 * size.openPadX + columns.length * size.chipWidth + (columns.length - 1) * size.chipGapX,
    height: size.openHeaderHeight + stackHeight(tallest) + size.openPadBottom,
    places,
  };
}

// Whether an arrow has room to run from the right side of its start to the
// left side of its end.
function sideBySide(from: Rect, to: Rect): boolean {
  return to.x - (from.x + from.width) >= ROWS_SIZES.minArrowRun;
}

// A curve from the right side of its start to the left side of its end, or,
// when the two have no room between them side by side, from the bottom of the
// upper one to the top of the lower one.
function arrowPath(from: Rect, to: Rect): string {
  if (sideBySide(from, to)) {
    const sx = from.x + from.width;
    const sy = from.y + from.height / 2;
    const ex = to.x;
    const ey = to.y + to.height / 2;
    const dx = Math.max(28, (ex - sx) / 2);
    return `M${sx},${sy} C${sx + dx},${sy} ${ex - dx},${ey} ${ex},${ey}`;
  }
  const down = to.y >= from.y + from.height;
  const sx = from.x + from.width / 2;
  const sy = down ? from.y + from.height : from.y;
  const ex = to.x + to.width / 2;
  const ey = down ? to.y : to.y + to.height;
  const dy = Math.max(20, Math.abs(ey - sy) / 2) * (down ? 1 : -1);
  return `M${sx},${sy} C${sx},${sy + dy} ${ex},${ey - dy} ${ex},${ey}`;
}

// An arrow from a read from outside chip to an end with no room beside it:
// out of the chip's left side at its middle, left into the chip's lane of the
// gutter, along the lane, then right into the end's left side at its middle,
// so each end gets its own arrowhead and no arrow passes behind a node. The
// arrows of one chip share its lane and branch off at their ends.
function gutterArrowPath(from: Rect, to: Rect, laneX: number): string {
  const sx = from.x;
  const sy = from.y + from.height / 2;
  const ex = to.x;
  const ey = to.y + to.height / 2;
  const dir = ey >= sy ? 1 : -1;
  const r = Math.min(ROWS_SIZES.gutterCorner, Math.abs(ey - sy) / 2);
  return `M${sx},${sy} L${laneX + r},${sy} Q${laneX},${sy} ${laneX},${sy + dir * r} `
    + `L${laneX},${ey - dir * r} Q${laneX},${ey} ${laneX + r},${ey} L${ex},${ey}`;
}
