import type { GraphEdge, GraphNode } from '../../../src/client/types';

// A seeded random number generator (mulberry32), so a failing property test
// can be replayed from the seed it prints.
export function seededRandom(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function shuffled<T>(items: readonly T[], random: () => number): T[] {
  const out = [...items];
  for (let i = out.length - 1; i > 0; i--) {
    const j = Math.floor(random() * (i + 1));
    [out[i], out[j]] = [out[j], out[i]];
  }
  return out;
}

export function graphNode(nodeId: string, nodeType = 'dbt-model', dormant = false): GraphNode {
  return { node_id: nodeId, node_type: nodeType, schedule_name: dormant ? '' : 's', dormant, last_run_at: null };
}

export function edge(from: string, to: string): GraphEdge {
  return { from_node_id: from, to_node_id: to };
}

// A random topology with no cycle: nodes of up to five projects, with edges
// only from an earlier node to a later one of a random order, and a few
// unknown-external nodes that only feed other nodes, as on a schedule graph.
export function randomTopology(random: () => number): { nodes: GraphNode[]; edges: GraphEdge[] } {
  const projects = ['alpha', 'beta', 'gamma', 'delta', 'eps'].slice(0, 1 + Math.floor(random() * 5));
  const count = 2 + Math.floor(random() * 40);
  const built: string[] = [];
  for (let i = 0; i < count; i++) {
    const project = projects[Math.floor(random() * projects.length)];
    built.push(`${project}.s${Math.floor(random() * 3)}.t${i}`);
  }
  const order = shuffled(built, random);
  const externals = Array.from({ length: Math.floor(random() * 3) }, (_, i) => `.raw.ext${i}`);
  const edges: GraphEdge[] = [];
  const density = 0.05 + random() * 0.25;
  for (let i = 0; i < order.length; i++) {
    for (let j = i + 1; j < order.length; j++) {
      if (random() < density) edges.push(edge(order[i], order[j]));
    }
  }
  for (const ext of externals) {
    for (const reader of order) if (random() < 0.15) edges.push(edge(ext, reader));
  }
  const nodes = [
    ...built.map((id) => graphNode(id, random() < 0.2 ? 'dbt-seed' : 'dbt-model', random() < 0.1)),
    ...externals.map((id) => graphNode(id, 'unknown-external')),
  ];
  return { nodes: shuffled(nodes, random), edges: shuffled(edges, random) };
}
