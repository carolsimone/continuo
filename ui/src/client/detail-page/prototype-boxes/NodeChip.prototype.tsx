// PROTOTYPE — throwaway. One node as a compact chip, for variants B and C.
import NodeTypeIcon from '../../NodeTypeIcon';
import type { GraphNode } from '../../types';
import { externalNameOf, projectOf, tableOf } from './graph-boxes.prototype';
import type { Tone } from './arrows.prototype';

export type Role = 'selected' | Tone | null;

export function NodeChip({ node, role, onClick }: { node: GraphNode; role: Role; onClick: () => void }) {
  const external = projectOf(node) === null;
  const cls = [
    'proto-chip',
    external ? 'proto-chip--external' : '',
    node.dormant ? 'proto-chip--dormant' : '',
    role ? `proto-chip--${role}` : '',
  ].filter(Boolean).join(' ');
  return (
    <button
      type="button"
      className={cls}
      data-anchor={node.node_id}
      onClick={(e) => { e.stopPropagation(); onClick(); }}
      title={external ? 'A table continuo reads and does not build.' : node.dormant ? 'No schedule tag: you run it by hand.' : node.node_id}
    >
      {!external && <NodeTypeIcon nodeType={node.node_type} size={12} />}
      <span className="proto-chip__name">{external ? externalNameOf(node.node_id) : tableOf(node.node_id)}</span>
      {external && <span className="proto-tag proto-tag--external">external</span>}
      {node.dormant && <span className="proto-tag">dormant</span>}
    </button>
  );
}

// Focus roles of the spec: what the selected node reads (parent) and what reads it (child).
export function focusSets(edges: { from_node_id: string; to_node_id: string }[], selected: string | null) {
  const parents = new Set(edges.filter((e) => e.to_node_id === selected).map((e) => e.from_node_id));
  const children = new Set(edges.filter((e) => e.from_node_id === selected).map((e) => e.to_node_id));
  const nodeRole = (id: string): Role =>
    !selected ? null : id === selected ? 'selected' : parents.has(id) ? 'parent' : children.has(id) ? 'child' : 'dim';
  const groupRole = (ids: string[]): Role =>
    !selected ? null : ids.includes(selected) ? null : ids.some((i) => parents.has(i)) ? 'parent' : ids.some((i) => children.has(i)) ? 'child' : 'dim';
  return { nodeRole, groupRole };
}
