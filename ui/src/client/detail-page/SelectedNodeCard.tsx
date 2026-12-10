import { useNavigate } from 'react-router';
import NodeTypeIcon, { isExternalNodeType } from '../NodeTypeIcon';
import { tableNameOf } from '../detail-page-helpers';
import { NAMES_LISTED, directNeighbours } from '../graph-boxes';
import { nodeLookOf } from '../node-look';
import type { ScheduleGraph } from '../types';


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
        <NodeList side="upstream" label="Depends on" ids={upstream} nameOf={nameOf} onNodeSelect={onNodeSelect} />
        <NodeList side="downstream" label="Required by" ids={downstream} nameOf={nameOf} onNodeSelect={onNodeSelect} />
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

// One side of the selected node: upstream is what it depends on, downstream
// what requires it.
function NodeList({ side, label, ids, nameOf, onNodeSelect }: {
  side: 'upstream' | 'downstream';
  label: string;
  ids: string[];
  nameOf: (id: string) => string;
  onNodeSelect: (nodeId: string) => void;
}) {
  return (
    <div>
      <div className="selected-node-card__label">
        <span className={`graph-focus-dot graph-focus-dot--${side}`} />
        {`${label} (${ids.length})`}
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
