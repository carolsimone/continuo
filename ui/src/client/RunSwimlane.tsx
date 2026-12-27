import { Fragment, useMemo } from 'react';
import type { GraphNode, GraphEdge, Task } from './types';
import { buildSwimlaneLayout, laneLabelColumnWidth } from './run-graph-helpers';
import { projectOfNode, buildProjectColors, rollupStatus } from './project-helpers';
import { resolveNodeStatus, resolveNodeWait, leaseWaitTitle, parseNodeId, tasksByNodeId, type LeaseWait } from './detail-page-helpers';
import LeaseWaitPill from './LeaseWaitPill';
import ScheduleNodeLink from './ScheduleNodeLink';
import type { WireOperation } from '../server/shared/operation';

const CLS: Record<string, string> = {
  succeeded: 'ok', dispatched: 'disp', queued: 'queue', stopping: 'stop', running: 'run', failed: 'fail', skipped: 'skip', cancelled: 'cancel', pending: 'pend',
};
const clsOf = (s: string) => CLS[s] ?? 'pend';
// Legend order mirrors the run-progress header counts so the two read as one.
const LEGEND: [string, string][] = [
  ['ok', 'succeeded'], ['disp', 'dispatched'], ['queue', 'queued'], ['stop', 'stopping'], ['run', 'running'], ['fail', 'failed'],
  ['skip', 'skipped'], ['cancel', 'cancelled'], ['pend', 'pending'],
];

// Rendered node-box vs collapsed status-cell dimensions. Edge endpoints are
// anchored to whichever a node currently is, so a dependency into or out of a
// collapsed lane connects at the cell, not 120px away where the box would be.
const NODE_W = 134;
const NODE_H = 30;
const CELL_SIZE = 14;
// How far in from a node's right edge a "waiting for node" pill ends.
const WAIT_PILL_INSET = 8;

// Status graph as swimlanes: one horizontal lane per project, columns are
// dependency depth. Node placement and lane sizing come from
// buildSwimlaneLayout; this component only paints nodes/edges/lane labels at
// the coordinates it returns, and lets a collapsed lane render as a strip of
// small `.swim-cell` squares instead of full node boxes. A node is coloured by
// its status alone (fill, border and dot); the project colour appears only on
// the lane label, since the lane a node sits in already says which project it
// belongs to. A node box is a link to the node's page; a `.swim-cell` is not, as it
// is too small to press. The label column is sized to the widest label so nodes
// never start under a long project name.
export default function RunSwimlane({
  schedule, graph, tasks, projectOrder, collapsed, onLaneToggle,
}: {
  schedule: string; // the schedule whose run page shows the graph
  graph: { nodes: GraphNode[]; edges: GraphEdge[] };
  tasks: Task[];
  projectOrder: string[];
  collapsed: Set<string>;
  onLaneToggle: (project: string) => void;
}) {
  const colors = buildProjectColors(projectOrder);
  // Status, lane roll-ups and the whole layout depend only on the graph, the
  // tasks, the project order and the collapse state; they are memoised so a
  // large topology is laid out once per poll rather than on every render. Each
  // node's status and wait are read through one index of the tasks by node.
  const { statusById, waitById, reasonById, operationById, rollups, layout, pos } = useMemo(() => {
    const taskByNode = tasksByNodeId(tasks);
    const statusById = new Map(graph.nodes.map((n) => [n.node_id, resolveNodeStatus(n, taskByNode)]));
    const waitById = new Map<string, LeaseWait>();
    // Each node's plan reason and operation, from its task when the run's tasks
    // hold it, else from the graph.
    const reasonById = new Map<string, string>();
    const operationById = new Map<string, WireOperation | undefined>();
    for (const n of graph.nodes) {
      const wait = resolveNodeWait(n, taskByNode);
      if (wait) waitById.set(n.node_id, wait);
      const task = taskByNode.get(n.node_id);
      const reason = task?.plan_reason ?? n.plan_reason;
      if (reason) reasonById.set(n.node_id, reason);
      operationById.set(n.node_id, task?.operation ?? n.operation);
    }
    const laneRollup = (project: string) => {
      const statuses = graph.nodes
        .filter((n) => projectOfNode(n.node_id) === project)
        .map((n) => statusById.get(n.node_id)!);
      const done = statuses.filter(
        (s) => s === 'succeeded' || s === 'failed' || s === 'skipped' || s === 'cancelled',
      ).length;
      return { done, total: statuses.length, roll: rollupStatus(statuses) };
    };
    const rollups = new Map(projectOrder.map((s) => [s, laneRollup(s)]));
    const laneLeft = laneLabelColumnWidth(
      projectOrder.map((s) => ({ project: s, done: rollups.get(s)!.done, total: rollups.get(s)!.total })),
    );
    const nodeIds = graph.nodes.map((n) => n.node_id);
    const layout = buildSwimlaneLayout(nodeIds, graph.edges, projectOrder, collapsed, { laneLeft });
    const pos = new Map(layout.nodes.map((n) => [n.nodeId, n]));
    return { statusById, waitById, reasonById, operationById, rollups, layout, pos };
  }, [graph, tasks, projectOrder, collapsed]);

  return (
    <>
    <div className="swim-wrap">
      <div className="swim-stage" style={{ position: 'relative', width: layout.width, height: layout.height }}>
        {layout.bands.map((b) => (
          <div
            key={b.project}
            className="swim-lane"
            style={{ position: 'absolute', top: b.top, height: b.height, width: layout.width }}
          />
        ))}
        <svg className="swim-edges" width={layout.width} height={layout.height} style={{ position: 'absolute', inset: 0 }}>
          <defs>
            <marker id="swim-ah" markerWidth="7" markerHeight="7" refX="5.5" refY="3" orient="auto">
              <path d="M0,0 L6,3 L0,6 Z" />
            </marker>
          </defs>
          {graph.edges.map((e, i) => {
            const a = pos.get(e.from_node_id);
            const b = pos.get(e.to_node_id);
            if (!a || !b) return null;
            const aWidth = collapsed.has(a.project) ? CELL_SIZE : NODE_W;
            const aHalfH = (collapsed.has(a.project) ? CELL_SIZE : NODE_H) / 2;
            const bHalfH = (collapsed.has(b.project) ? CELL_SIZE : NODE_H) / 2;
            const sx = a.x + aWidth;
            const sy = a.y + aHalfH;
            const tx = b.x;
            const ty = b.y + bHalfH;
            const mx = (sx + tx) / 2;
            const targetStatus = statusById.get(e.to_node_id);
            const hot = targetStatus === 'failed' || targetStatus === 'skipped';
            return (
              <path
                key={i}
                className={hot ? 'swim-edge-hot' : 'swim-edge'}
                d={`M${sx},${sy} C ${mx},${sy} ${mx},${ty} ${tx},${ty}`}
                markerEnd="url(#swim-ah)"
              />
            );
          })}
        </svg>
        {layout.bands.map((b) => {
          const { done, total, roll } = rollups.get(b.project)!;
          return (
            <div
              key={b.project}
              className="swim-lab"
              data-lane={b.project}
              style={{ position: 'absolute', top: b.top + 9, left: 8 }}
              onClick={() => onLaneToggle(b.project)}
            >
              <span className="chev">{collapsed.has(b.project) ? '▸' : '▾'}</span>
              <span className="swim-dot" style={{ background: colors.get(b.project) }} />
              {b.project} <span className={`swim-roll ${clsOf(roll)}`}>{done}/{total}</span>
            </div>
          );
        })}
        {layout.nodes.map((n) => {
          const status = clsOf(statusById.get(n.nodeId)!);
          const wait = waitById.get(n.nodeId);
          const reason = reasonById.get(n.nodeId);
          const nodeTitle = reason ? `${n.nodeId} — ${reason}` : n.nodeId;
          if (collapsed.has(n.project)) {
            return (
              <div
                key={n.nodeId}
                className={`swim-cell ${status}`}
                title={wait ? `${nodeTitle} — ${leaseWaitTitle(wait)}` : nodeTitle}
                style={{ position: 'absolute', left: n.x, top: n.y }}
              />
            );
          }
          return (
            <Fragment key={n.nodeId}>
              <ScheduleNodeLink
                schedule={schedule}
                nodeId={n.nodeId}
                operation={operationById.get(n.nodeId)}
                className={`swim-node ${status}`}
                title={nodeTitle}
                style={{ position: 'absolute', left: n.x, top: n.y, width: NODE_W }}
              >
                <span className={`swim-sd ${status}`} />
                <span className="swim-node__name">{parseNodeId(n.nodeId).table_name}</span>
              </ScheduleNodeLink>
              {/* A node waiting for its lease carries the pill on its top
                  border, right-aligned: .swim-wait shifts it left by its own
                  width and up by half its height from this anchor. */}
              {wait && (
                <LeaseWaitPill
                  wait={wait}
                  className="swim-wait"
                  style={{ position: 'absolute', left: n.x + NODE_W - WAIT_PILL_INSET, top: n.y }}
                />
              )}
            </Fragment>
          );
        })}
      </div>
    </div>
    <div className="swim-legend">
      {LEGEND.map(([cls, label]) => (
        <span key={cls}><i className={`swim-legend-key ${cls}`} />{label}</span>
      ))}
    </div>
    </>
  );
}
