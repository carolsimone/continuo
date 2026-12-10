import { useNavigate } from 'react-router';
import NodeTypeIcon, { isExternalNodeType } from '../NodeTypeIcon';
import { NAMES_LISTED, directNeighbours, tableNameOf } from '../detail-page-helpers';
import { nodeLookOf } from '../node-look';
import type { ScheduleGraph } from '../types';

// One side of the selected node: upstream is what it depends on, downstream
// what requires it.
type Side = 'upstream' | 'downstream';
const SIDE_LABELS: Record<Side, string> = { upstream: 'Depends on', downstream: 'Required by' };

// The selected node of a schedule's latest graph, in the column beside the
// graph: its name, the nodes it depends on and the nodes that require it, each
// a button that selects that node, and the link to its node page.
export default function SelectedNodeCard({ nodeId, graph, scheduleName, onNodeSelect }: {
  nodeId: string;
  graph: ScheduleGraph;
  scheduleName: string | undefined;
  onNodeSelect: (nodeId: string | null) => void;
}) {
  const navigate = useNavigate();
  const nodeById = new Map(graph.nodes.map((n) => [n.node_id, n]));
  const nodeType = nodeById.get(nodeId)?.node_type ?? '';
  // A node is named as its chip names it.
  const nameOf = (id: string) => {
    const node = nodeById.get(id);
    return node ? nodeLookOf(node).label : tableNameOf(id);
  };
  const { upstream, downstream } = directNeighbours(graph.edges, nodeId);
  const nodePage = `/node/${encodeURIComponent(nodeId)}`;

  return (
    <section className="detail-card selected-node-card">
      <div className="section-header section-header--with-actions">
        <div className="section-header__main">
          <span className="section-header__title">Selected node</span>
        </div>
        <div className="section-header__actions">
          <button
            type="button"
            className="btn btn--secondary btn--icon"
            aria-label="Clear selection"
            title="Clear selection"
            onClick={() => onNodeSelect(null)}
          >
            ×
          </button>
        </div>
      </div>
      <div className="selected-node-card__body">
        <div className="selected-node-card__name">
          <NodeTypeIcon nodeType={nodeType} size={14} />
          {nameOf(nodeId)}
        </div>
        <NodeList side="upstream" ids={upstream} nameOf={nameOf} onNodeSelect={onNodeSelect} />
        <NodeList side="downstream" ids={downstream} nameOf={nameOf} onNodeSelect={onNodeSelect} />
        {/* An unknown-external node has no node page. */}
        {scheduleName && !isExternalNodeType(nodeType) && (
          <a
            className="selected-node-card__link"
            href={nodePage}
            onClick={(e) => {
              e.preventDefault();
              navigate(nodePage, { state: { from: { type: 'schedule', name: scheduleName, mode: 'latest' } } });
            }}
          >
            Open node detail →
          </a>
        )}
      </div>
    </section>
  );
}

function NodeList({ side, ids, nameOf, onNodeSelect }: {
  side: Side;
  ids: string[];
  nameOf: (id: string) => string;
  onNodeSelect: (nodeId: string) => void;
}) {
  return (
    <div>
      <div className="selected-node-card__label">
        <span className={`graph-focus-dot graph-focus-dot--${side}`} />
        {`${SIDE_LABELS[side]} (${ids.length})`}
      </div>
      {ids.length > 0 && (
        <ul className="selected-node-card__nodes" data-side={side}>
          {ids.slice(0, NAMES_LISTED).map((id) => (
            <li key={id}>
              <button type="button" className="btn btn--secondary btn--compact" title={id} onClick={() => onNodeSelect(id)}>
                {nameOf(id)}
              </button>
            </li>
          ))}
          {ids.length > NAMES_LISTED && (
            <li className="selected-node-card__more">{`+${ids.length - NAMES_LISTED} more`}</li>
          )}
        </ul>
      )}
    </div>
  );
}
