// Groups the nodes of a graph with no cycle into boxes, in the order the work
// runs. The module speaks of a group, not a project: `groupOf` returns a
// node's group key, or null for a node that is never boxed.
//
// Each node gets a switch count: how many times the work switched from one
// group to another before it reaches the node. A box is every node of one
// group with one switch count, and its id is `<group>@<switch count>`.
//
// - Forward pass, over a topological order: a node nothing feeds has count 0.
//   An edge from a node of the same group keeps the count, one from another
//   group adds 1, and an edge from or to a node with no group adds nothing.
//   A node reached by several chains takes the highest count.
// - Late placement, backward over the same order: a grouped node at count 0
//   (one no other group feeds) moves to the last place before its readers. It
//   takes a same-group reader's count, or another group's reader's count
//   minus 1, the lowest over its readers; with no reader it stays at 0.
// - Merge rule: a box whose every outgoing edge goes to one box of its own
//   group joins that box, which keeps its count. Repeated until no box
//   qualifies.
//
// Every edge between two boxes then goes to a box with a higher count, so the
// boxes have no cycle. The topological order breaks ties by node id and every
// list is sorted, so the result never depends on the order of the input.
import type { GraphEdge } from './types';

export interface Box {
  id: string;
  group: string;
  switchCount: number;
  // In the order the work runs: the graph's topological order, ties broken
  // by node id.
  nodeIds: string[];
}

// An edge of the box graph. Each end is a box id or the id of a node that is
// in no box.
export interface BoxEdge {
  from: string;
  to: string;
}

export interface BoxGraph {
  // Sorted by switch count, then by group.
  boxes: Box[];
  // The box of each boxed node.
  boxOf: ReadonlyMap<string, string>;
  // Sorted, with no repeats and no edge inside one box.
  edges: BoxEdge[];
}

export interface BuildBoxesOptions {
  // Chooses which of the boxes that qualify for a merge merges first. The
  // result does not depend on the choice; the default takes the first.
  pickMerge?: (candidates: string[]) => string;
}

// Orders strings by their code units, the same everywhere, unlike a
// locale-aware comparison.
export function compareIds(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

interface BoxKey {
  group: string;
  switchCount: number;
}

const boxIdOf = (key: BoxKey) => `${key.group}@${key.switchCount}`;

export function buildBoxes<N extends { node_id: string }>(
  nodes: readonly N[],
  edges: readonly GraphEdge[],
  groupOf: (node: N) => string | null,
  options: BuildBoxesOptions = {},
): BoxGraph {
  const groups = new Map<string, string | null>();
  for (const node of nodes) groups.set(node.node_id, groupOf(node));
  const ids = [...groups.keys()].sort(compareIds);

  const pairKeys = new Set<string>();
  const pairs: [string, string][] = [];
  for (const e of edges) {
    if (!groups.has(e.from_node_id) || !groups.has(e.to_node_id)) continue;
    const key = `${e.from_node_id}\n${e.to_node_id}`;
    if (pairKeys.has(key)) continue;
    pairKeys.add(key);
    pairs.push([e.from_node_id, e.to_node_id]);
  }
  pairs.sort((a, b) => compareIds(a[0], b[0]) || compareIds(a[1], b[1]));

  const readsFrom = new Map<string, string[]>(ids.map((id) => [id, []]));
  const readBy = new Map<string, string[]>(ids.map((id) => [id, []]));
  for (const [from, to] of pairs) {
    readsFrom.get(to)!.push(from);
    readBy.get(from)!.push(to);
  }

  const order = topologicalOrder(ids, readsFrom, readBy);
  const switches = (from: string, to: string): number => {
    const a = groups.get(from) ?? null;
    const b = groups.get(to) ?? null;
    return a !== null && b !== null && a !== b ? 1 : 0;
  };

  const count = new Map<string, number>();
  for (const id of order) {
    let highest = 0;
    for (const from of readsFrom.get(id)!) highest = Math.max(highest, count.get(from)! + switches(from, id));
    count.set(id, highest);
  }
  for (let i = order.length - 1; i >= 0; i--) {
    const id = order[i];
    const readers = readBy.get(id)!;
    if (groups.get(id) === null || count.get(id) !== 0 || readers.length === 0) continue;
    count.set(id, Math.min(...readers.map((reader) => count.get(reader)! - switches(id, reader))));
  }

  const keyOf = new Map<string, BoxKey>();
  for (const id of ids) {
    const group = groups.get(id);
    if (group !== null && group !== undefined) keyOf.set(id, { group, switchCount: count.get(id)! });
  }
  mergeBoxes(keyOf, pairs, options.pickMerge ?? ((candidates) => candidates[0]));

  const boxes = new Map<string, Box>();
  const boxOf = new Map<string, string>();
  for (const id of order) {
    const key = keyOf.get(id);
    if (!key) continue;
    const boxId = boxIdOf(key);
    boxOf.set(id, boxId);
    const box = boxes.get(boxId);
    if (box) box.nodeIds.push(id);
    else boxes.set(boxId, { id: boxId, group: key.group, switchCount: key.switchCount, nodeIds: [id] });
  }

  const boxEdges = new Map<string, BoxEdge>();
  for (const [from, to] of pairs) {
    const a = boxOf.get(from) ?? from;
    const b = boxOf.get(to) ?? to;
    if (a !== b) boxEdges.set(`${a}\n${b}`, { from: a, to: b });
  }

  return {
    boxes: [...boxes.values()].sort(
      (a, b) => a.switchCount - b.switchCount || compareIds(a.group, b.group),
    ),
    boxOf,
    edges: [...boxEdges.values()].sort((a, b) => compareIds(a.from, b.from) || compareIds(a.to, b.to)),
  };
}

// Kahn's algorithm, taking the ready node with the smallest id each time.
function topologicalOrder(
  ids: string[],
  readsFrom: Map<string, string[]>,
  readBy: Map<string, string[]>,
): string[] {
  const waiting = new Map(ids.map((id) => [id, readsFrom.get(id)!.length]));
  const ready = ids.filter((id) => waiting.get(id) === 0);
  const order: string[] = [];
  while (ready.length > 0) {
    ready.sort(compareIds);
    const id = ready.shift()!;
    order.push(id);
    for (const reader of readBy.get(id)!) {
      const left = waiting.get(reader)! - 1;
      waiting.set(reader, left);
      if (left === 0) ready.push(reader);
    }
  }
  return order;
}

// Applies the merge rule to the box key of every boxed node, in place.
function mergeBoxes(
  keyOf: Map<string, BoxKey>,
  pairs: [string, string][],
  pickMerge: (candidates: string[]) => string,
): void {
  for (;;) {
    const keys = new Map<string, BoxKey>();
    const targets = new Map<string, Set<string>>();
    for (const [from, to] of pairs) {
      const a = keyOf.get(from);
      if (!a) continue;
      const fromBox = boxIdOf(a);
      const b = keyOf.get(to);
      const toBox = b ? boxIdOf(b) : to;
      if (fromBox === toBox) continue;
      keys.set(fromBox, a);
      if (b) keys.set(toBox, b);
      const set = targets.get(fromBox);
      if (set) set.add(toBox);
      else targets.set(fromBox, new Set([toBox]));
    }
    const candidates = [...targets.entries()]
      .filter(([fromBox, set]) => {
        if (set.size !== 1) return false;
        const target = keys.get([...set][0]);
        return target !== undefined && target.group === keys.get(fromBox)!.group;
      })
      .map(([fromBox]) => fromBox)
      .sort(compareIds);
    if (candidates.length === 0) return;
    const merging = pickMerge(candidates);
    const into = keys.get([...targets.get(merging)!][0])!;
    for (const [id, key] of keyOf) if (boxIdOf(key) === merging) keyOf.set(id, into);
  }
}
