import { useState, type ComponentProps } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { ReactFlowProvider } from '@xyflow/react';
import GraphPanel from '../GraphPanel';
import NodeTypeIcon, { isExternalNodeType } from '../NodeTypeIcon';
import PastRunsPanel from '../PastRunsPanel';
import { externalNodeName, parseNodeId, type GraphState } from '../detail-page-helpers';
import type { ScheduleGraph } from '../types';
// PROTOTYPE — throwaway: project box variants, switched by ?variant= in the dev server only.
import PrototypeSwitcher, { PROTOTYPE_ENABLED } from '../PrototypeSwitcher.prototype';
import VariantA from './prototype-boxes/VariantA.prototype';
import VariantB from './prototype-boxes/VariantB.prototype';
import VariantC from './prototype-boxes/VariantC.prototype';
import './prototype-boxes/variants.prototype.css';

const PROTOTYPE_VARIANTS = [
  { key: 'A', name: 'Canvas boxes (the spec as written)' },
  { key: 'B', name: 'Project rows' },
  { key: 'C', name: 'Columns, arrows on focus' },
  { key: 'today', name: 'Today: every node' },
];

// The latest layout, a topology-catalog view: the schedule's current
// dependency graph on the left and its run history on the right, with no
// live run status to summarise.
export default function LatestView({
  name, activeGraph, graphCardState, graphBadge, graphBadgeClass, selectedNodeId, selectedRunId, lastRunId,
  expandedProjects, projectColors, onNodeSelect, onProjectToggle, pastRuns,
}: {
  name: string | undefined;
  activeGraph: ScheduleGraph | null;
  graphCardState: GraphState;
  graphBadge: string;
  graphBadgeClass: string;
  selectedNodeId: string | null;
  selectedRunId: string | null;
  lastRunId: string | null | undefined;
  expandedProjects: Set<string>;
  projectColors: ComponentProps<typeof GraphPanel>['projectColors'];
  onNodeSelect: (nodeId: string | null) => void;
  onProjectToggle: (project: string) => void;
  pastRuns: ComponentProps<typeof PastRunsPanel>;
}) {
  const navigate = useNavigate();
  const [params] = useSearchParams();
  const variant = PROTOTYPE_ENABLED ? (params.get('variant') ?? 'A') : 'today';
  const [protoState, setProtoState] = useState('');

  const graphEmptyMessage = selectedRunId
    ? 'No graph is available for this run.'
    : lastRunId
      ? 'The run is active, but its graph is not available yet.'
      : 'This schedule does not have a dependency graph yet.';
  const graphErrorMessage = selectedRunId
    ? 'Failed to load the graph of the past run.'
    : 'Failed to load the dependency graph.';

  const legendParentIds = selectedNodeId && activeGraph
    ? new Set(activeGraph.edges.filter((e) => e.to_node_id === selectedNodeId).map((e) => e.from_node_id))
    : new Set<string>();

  const selectedNodeType = selectedNodeId && activeGraph
    ? activeGraph.nodes.find((n) => n.node_id === selectedNodeId)?.node_type ?? ''
    : '';

  const legendChildIds = selectedNodeId && activeGraph
    ? new Set(activeGraph.edges.filter((e) => e.from_node_id === selectedNodeId).map((e) => e.to_node_id))
    : new Set<string>();

  return (
    <div className="detail-layout">
      <section className="detail-card detail-graph-card">
        <div className="detail-card-header">
          Dependency Graph
          <span className={graphBadgeClass}>{graphBadge}</span>
        </div>
        <div className="graph-card-body">
          {graphCardState === 'ready' && activeGraph ? (
            <>
              {variant === 'A' ? (
                <ReactFlowProvider><VariantA nodes={activeGraph.nodes} edges={activeGraph.edges} colors={projectColors ?? new Map()} selectedNodeId={selectedNodeId} onNodeSelect={onNodeSelect} onState={setProtoState} /></ReactFlowProvider>
              ) : variant === 'B' ? (
                <VariantB nodes={activeGraph.nodes} edges={activeGraph.edges} colors={projectColors ?? new Map()} selectedNodeId={selectedNodeId} onNodeSelect={onNodeSelect} onState={setProtoState} />
              ) : variant === 'C' ? (
                <VariantC nodes={activeGraph.nodes} edges={activeGraph.edges} colors={projectColors ?? new Map()} selectedNodeId={selectedNodeId} onNodeSelect={onNodeSelect} onState={setProtoState} />
              ) : (
              <ReactFlowProvider>
                  <GraphPanel
                    graphNodes={activeGraph.nodes}
                    graphEdges={activeGraph.edges}
                    tasks={[]}
                    selectedNodeId={selectedNodeId}
                    onNodeClick={onNodeSelect}
                    colorByStatus={false}
                    projectView={false}
                    expandedProjects={expandedProjects}
                    onProjectClick={onProjectToggle}
                    projectColors={projectColors}
                  />
                </ReactFlowProvider>
              )}
              {selectedNodeId && !selectedRunId && lastRunId && (
                <div className="graph-focus-legend">
                  <div className="graph-focus-legend-title">
                    <NodeTypeIcon nodeType={selectedNodeType} size={12} />
                    {isExternalNodeType(selectedNodeType)
                      ? externalNodeName(selectedNodeId)
                      : parseNodeId(selectedNodeId).table_name}
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--selected" /> Selected
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--parent" />
                    Depends on ({legendParentIds.size})
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--child" />
                    Required by ({legendChildIds.size})
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--dim" /> Unrelated
                  </div>
                  {/* An unknown-external node has no node page: a click on it only
                      highlights the nodes it feeds. */}
                  {selectedNodeId && name && !isExternalNodeType(selectedNodeType) && (
                    <a
                      className="graph-focus-open-link"
                      href={`/node/${encodeURIComponent(selectedNodeId)}`}
                      onClick={e => {
                        e.preventDefault();
                        navigate(
                          `/node/${encodeURIComponent(selectedNodeId)}`,
                          { state: { from: { type: 'schedule', name, mode: 'latest' } } },
                        );
                      }}
                    >
                      Open node detail →
                    </a>
                  )}
                </div>
              )}
            </>
          ) : graphCardState === 'error' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">Graph unavailable</p>
              <p className="graph-empty-copy">{graphErrorMessage}</p>
            </div>
          ) : graphCardState === 'empty' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">No topology to display</p>
              <p className="graph-empty-copy">{graphEmptyMessage}</p>
            </div>
          ) : (
            <div className="graph-empty-state">
              <p className="graph-empty-title">Loading graph</p>
              <p className="graph-empty-copy">
                {selectedRunId ? 'Fetching the past run…' : 'Fetching the dependency graph…'}
              </p>
            </div>
          )}
        </div>
      </section>

      <div className="detail-right-col">
        <section className="detail-card">
          <div className="section-header">
            <div className="section-header__main">
              <span className="section-header__title">Past Runs</span>
              <span className="section-header__count">{pastRuns.total}</span>
            </div>
          </div>
          <PastRunsPanel {...pastRuns} />
        </section>
      </div>
      {PROTOTYPE_ENABLED && (
        <PrototypeSwitcher
          variants={PROTOTYPE_VARIANTS}
          current={variant}
          state={variant === 'today' ? `${activeGraph?.nodes.length ?? 0} nodes, every node drawn` : protoState}
        />
      )}
    </div>
  );
}
