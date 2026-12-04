import { GraphNode, Task } from './types';

export function projectOfNode(nodeId: string): string {
  return nodeId.split('.')[0] ?? '';
}

// Accent palette for project identity. Deliberately distinct from the status
// hues (indigo/green/red) used to paint execution state.
const PROJECT_PALETTE = [
  '#0ea5e9', // sky
  '#f59e0b', // amber
  '#8b5cf6', // violet
  '#f43f5e', // rose
  '#14b8a6', // teal
  '#84cc16', // lime
  '#d946ef', // fuchsia
  '#f97316', // orange
];

// The accent of a project a page's palette does not hold: a neutral slate,
// never a status hue.
export const UNKNOWN_PROJECT_ACCENT = '#94a3b8';

export function listProjects(graphNodes: GraphNode[], tasks: Task[]): string[] {
  const projects = new Set<string>();
  graphNodes.forEach((n) => projects.add(projectOfNode(n.node_id)));
  tasks.forEach((t) => projects.add(t.project_name));
  projects.delete('');
  return [...projects].sort();
}

// Colors are assigned by sorted project name, so the same project always gets
// the same color in the graph and the table regardless of data order.
export function buildProjectColors(projects: string[]): Map<string, string> {
  const sorted = [...new Set(projects)].sort();
  return new Map(sorted.map((svc, i) => [svc, PROJECT_PALETTE[i % PROJECT_PALETTE.length]]));
}

// Most-severe-first. A project with a running task reads running; one whose
// tasks wait for Job capacity (queued) or for execution-controller (dispatched)
// reads that before pending. A project with a stopping task (a cancel is
// deleting its Job) reads stopping, above running. `skipped` (cascade-skipped downstream of a
// failure) outranks `succeeded` so a partially- or fully-skipped project is
// flagged rather than reading green.
const ROLLUP_PRECEDENCE = ['failed', 'stopping', 'running', 'queued', 'dispatched', 'pending', 'skipped', 'succeeded', 'cancelled'];

export function rollupStatus(statuses: string[]): string {
  for (const status of ROLLUP_PRECEDENCE) {
    if (statuses.includes(status)) return status;
  }
  return statuses.length > 0 ? 'external' : 'pending';
}
