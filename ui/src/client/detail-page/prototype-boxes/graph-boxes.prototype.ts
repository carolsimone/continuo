// PROTOTYPE — throwaway. Groups a schedule graph's nodes into project boxes by
// the rules of issue #1042: switch count, late placement, merge rule. Shared by
// the three variants of the prototype; not production code.
import type { GraphEdge, GraphNode } from '../../types';
import { isExternalNodeType } from '../../NodeTypeIcon';

export interface Box {
  id: string; // `<project>@<switch count>`
  project: string;
  count: number;
  nodeIds: string[]; // in topological order inside the box
}

export interface BoxGraph {
  cycle: boolean;
  boxes: Box[]; // sorted by switch count, then project
  boxOf: Map<string, string>; // node id → box id; unknown-external nodes are absent
  boxEdges: { from: string; to: string }[]; // box/plain-node ends, deduplicated
  plainIds: string[]; // nodes in no box
  order: string[]; // every node, topological, ties by id
}

export const projectOf = (n: GraphNode): string | null =>
  isExternalNodeType(n.node_type) ? null : n.node_id.split('.')[0] || null;

export function buildBoxes(nodes: GraphNode[], edges: GraphEdge[]): BoxGraph {
  const byId = new Map(nodes.map((n) => [n.node_id, n]));
  const g = (id: string) => projectOf(byId.get(id)!);
  const ids = [...byId.keys()].sort();
  const ins = new Map<string, string[]>(ids.map((i) => [i, []]));
  const outs = new Map<string, string[]>(ids.map((i) => [i, []]));
  const pairs = edges
    .filter((e) => byId.has(e.from_node_id) && byId.has(e.to_node_id))
    .map((e) => [e.from_node_id, e.to_node_id] as const)
    .sort();
  for (const [u, v] of pairs) {
    ins.get(v)!.push(u);
    outs.get(u)!.push(v);
  }

  // Kahn's algorithm, smallest id first.
  const indeg = new Map(ids.map((i) => [i, ins.get(i)!.length]));
  const ready = ids.filter((i) => indeg.get(i) === 0);
  const order: string[] = [];
  while (ready.length) {
    ready.sort();
    const n = ready.shift()!;
    order.push(n);
    for (const v of outs.get(n)!) {
      indeg.set(v, indeg.get(v)! - 1);
      if (indeg.get(v) === 0) ready.push(v);
    }
  }
  if (order.length < ids.length) {
    return { cycle: true, boxes: [], boxOf: new Map(), boxEdges: [], plainIds: ids, order: ids };
  }

  const delta = (u: string, v: string) => {
    const gu = g(u);
    const gv = g(v);
    return gu && gv && gu !== gv ? 1 : 0;
  };
  const sw = new Map<string, number>();
  for (const n of order) {
    sw.set(n, Math.max(0, ...ins.get(n)!.map((u) => sw.get(u)! + delta(u, n))));
  }
  // Late placement: a node no other project feeds moves to just before its readers.
  for (const n of [...order].reverse()) {
    if (!g(n) || sw.get(n) !== 0 || outs.get(n)!.length === 0) continue;
    sw.set(n, Math.min(...outs.get(n)!.map((r) => sw.get(r)! - delta(n, r))));
  }

  const boxOf = new Map<string, string>();
  for (const n of ids) if (g(n)) boxOf.set(n, `${g(n)}@${sw.get(n)}`);

  // Merge rule: a box whose every outgoing arrow goes to one box of its project joins it.
  for (;;) {
    const targets = new Map<string, Set<string>>();
    for (const [u, v] of pairs) {
      const bu = boxOf.get(u);
      const bv = boxOf.get(v);
      if (bu && bv && bu !== bv) {
        if (!targets.has(bu)) targets.set(bu, new Set());
        targets.get(bu)!.add(bv);
      }
    }
    const cand = [...targets.entries()]
      .filter(([b, ts]) => ts.size === 1 && [...ts][0].split('@')[0] === b.split('@')[0])
      .map(([b]) => b)
      .sort();
    if (!cand.length) break;
    const into = [...targets.get(cand[0])!][0];
    for (const [n, b] of boxOf) if (b === cand[0]) boxOf.set(n, into);
  }

  const boxMap = new Map<string, Box>();
  for (const n of order) {
    const b = boxOf.get(n);
    if (!b) continue;
    if (!boxMap.has(b)) {
      const [project, count] = [b.slice(0, b.lastIndexOf('@')), Number(b.slice(b.lastIndexOf('@') + 1))];
      boxMap.set(b, { id: b, project, count, nodeIds: [] });
    }
    boxMap.get(b)!.nodeIds.push(n);
  }
  const boxes = [...boxMap.values()].sort((a, b) => a.count - b.count || a.project.localeCompare(b.project));
  const seen = new Set<string>();
  const boxEdges: { from: string; to: string }[] = [];
  for (const [u, v] of pairs) {
    const from = boxOf.get(u) ?? u;
    const to = boxOf.get(v) ?? v;
    if (from === to || seen.has(`${from}>${to}`)) continue;
    seen.add(`${from}>${to}`);
    boxEdges.push({ from, to });
  }
  return { cycle: false, boxes, boxOf, boxEdges, plainIds: ids.filter((i) => !boxOf.has(i)), order };
}

// Depth of each node inside its own box (longest chain of arrows within the box).
export function depthInBox(box: Box, edges: GraphEdge[]): Map<string, number> {
  const inBox = new Set(box.nodeIds);
  const depth = new Map<string, number>();
  for (const n of box.nodeIds) {
    const ups = edges.filter((e) => e.to_node_id === n && inBox.has(e.from_node_id)).map((e) => e.from_node_id);
    depth.set(n, Math.max(0, ...ups.map((u) => (depth.get(u) ?? 0) + 1)));
  }
  return depth;
}

export const tableOf = (id: string) => id.split('.').slice(2).join('.') || id;
export const externalNameOf = (id: string) => id.split('.').slice(1).join('.');
export const nodesWord = (n: number) => (n === 1 ? '1 node' : `${n} nodes`);

// The hover title of a closed box: up to 10 table names, then "and <n> more".
export function boxTitle(box: Box, byId: Map<string, GraphNode>): string {
  const names = [...box.nodeIds].sort().map((id) => tableOf(id) + (byId.get(id)?.dormant ? ' (dormant)' : ''));
  const shown = names.slice(0, 10).join('\n');
  return names.length > 10 ? `${shown}\nand ${names.length - 10} more` : shown;
}
