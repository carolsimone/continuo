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
// list is sorted, so the result never depends on the order of the input. The
// cost grows with nodes plus edges, times the logarithm of the nodes for the
// ordered queue of ready nodes.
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
  // Chooses which of the boxes that qualify for a merge, sorted by id, merges
  // next. The result does not depend on the choice, which a property test
  // holds by choosing at random; the default takes the first.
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

  const pairs = edgePairs(edges, groups);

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
    count.set(id, readers.reduce((lowest, reader) => Math.min(lowest, count.get(reader)! - switches(id, reader)), Infinity));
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

// The nodes a node reads directly (upstream, "depends on") and the nodes that
// read it directly (downstream, "required by"), each once, in id order.
export function directNeighbours(edges: readonly GraphEdge[], nodeId: string): { upstream: string[]; downstream: string[] } {
  const upstream = new Set<string>();
  const downstream = new Set<string>();
  for (const e of edges) {
    if (e.to_node_id === nodeId) upstream.add(e.from_node_id);
    if (e.from_node_id === nodeId) downstream.add(e.to_node_id);
  }
  return { upstream: [...upstream].sort(compareIds), downstream: [...downstream].sort(compareIds) };
}

// The most node names a closed box's hover title and each list of the
// Selected node card show before they say how many more there are.
export const NAMES_LISTED = 10;

// The edges between nodes the graph holds, each [runs first, reads its
// output] once, sorted.
export function edgePairs(edges: readonly GraphEdge[], known: { has(nodeId: string): boolean }): [string, string][] {
  const seen = new Set<string>();
  const pairs: [string, string][] = [];
  for (const e of edges) {
    if (!known.has(e.from_node_id) || !known.has(e.to_node_id)) continue;
    const key = `${e.from_node_id}\n${e.to_node_id}`;
    if (seen.has(key)) continue;
    seen.add(key);
    pairs.push([e.from_node_id, e.to_node_id]);
  }
  return pairs.sort((a, b) => compareIds(a[0], b[0]) || compareIds(a[1], b[1]));
}

// Kahn's algorithm, taking the ready node with the smallest id each time.
function topologicalOrder(
  ids: string[],
  readsFrom: Map<string, string[]>,
  readBy: Map<string, string[]>,
): string[] {
  const waiting = new Map(ids.map((id) => [id, readsFrom.get(id)!.length]));
  const ready = new IdHeap();
  for (const id of ids) if (waiting.get(id) === 0) ready.push(id);
  const order: string[] = [];
  for (let id = ready.pop(); id !== undefined; id = ready.pop()) {
    order.push(id);
    for (const reader of readBy.get(id)!) {
      const left = waiting.get(reader)! - 1;
      waiting.set(reader, left);
      if (left === 0) ready.push(reader);
    }
  }
  return order;
}

// A binary heap of ids that pops the smallest id first.
class IdHeap {
  private readonly items: string[] = [];

  push(id: string): void {
    const items = this.items;
    items.push(id);
    for (let i = items.length - 1; i > 0;) {
      const parent = (i - 1) >> 1;
      if (compareIds(items[parent], items[i]) <= 0) break;
      [items[parent], items[i]] = [items[i], items[parent]];
      i = parent;
    }
  }

  pop(): string | undefined {
    const items = this.items;
    if (items.length === 0) return undefined;
    const top = items[0];
    const last = items.pop()!;
    if (items.length > 0) {
      items[0] = last;
      for (let i = 0; ;) {
        const left = 2 * i + 1;
        const right = left + 1;
        let smallest = i;
        if (left < items.length && compareIds(items[left], items[smallest]) < 0) smallest = left;
        if (right < items.length && compareIds(items[right], items[smallest]) < 0) smallest = right;
        if (smallest === i) break;
        [items[smallest], items[i]] = [items[i], items[smallest]];
        i = smallest;
      }
    }
    return top;
  }
}

// Applies the merge rule to the box key of every boxed node, in place. Each
// box knows the ends it feeds (boxes, or nodes in no box) and the boxes that
// feed it. A merge re-points the boxes that fed the merged box to the box it
// joined, and only those can start to qualify, so each merge touches only its
// own neighbours.
function mergeBoxes(
  keyOf: Map<string, BoxKey>,
  pairs: [string, string][],
  pickMerge: (candidates: string[]) => string,
): void {
  const keys = new Map<string, BoxKey>();
  for (const key of keyOf.values()) keys.set(boxIdOf(key), key);
  const feeds = new Map<string, Set<string>>();
  const fedBy = new Map<string, Set<string>>();
  const setOf = (map: Map<string, Set<string>>, id: string) => {
    let set = map.get(id);
    if (!set) map.set(id, (set = new Set()));
    return set;
  };
  for (const [from, to] of pairs) {
    const a = keyOf.get(from);
    if (!a) continue;
    const b = keyOf.get(to);
    const fromBox = boxIdOf(a);
    const toEnd = b ? boxIdOf(b) : to;
    if (fromBox === toEnd) continue;
    setOf(feeds, fromBox).add(toEnd);
    if (b) setOf(fedBy, toEnd).add(fromBox);
  }
  const qualifies = (boxId: string): boolean => {
    const ends = feeds.get(boxId);
    if (!ends || ends.size !== 1) return false;
    const target = keys.get([...ends][0]);
    return target !== undefined && target.group === keys.get(boxId)!.group;
  };

  const candidates = new Set([...feeds.keys()].filter(qualifies));
  const mergedInto = new Map<string, string>();
  while (candidates.size > 0) {
    const merging = pickMerge([...candidates].sort(compareIds));
    candidates.delete(merging);
    const into = [...feeds.get(merging)!][0];
    for (const source of fedBy.get(merging) ?? []) {
      const ends = feeds.get(source)!;
      ends.delete(merging);
      ends.add(into);
      setOf(fedBy, into).add(source);
      if (qualifies(source)) candidates.add(source);
    }
    fedBy.get(into)?.delete(merging);
    feeds.delete(merging);
    fedBy.delete(merging);
    mergedInto.set(merging, into);
  }

  for (const [id, key] of keyOf) {
    let boxId = boxIdOf(key);
    while (mergedInto.has(boxId)) boxId = mergedInto.get(boxId)!;
    keyOf.set(id, keys.get(boxId)!);
  }
}
