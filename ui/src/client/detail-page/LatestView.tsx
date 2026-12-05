import { useRef, useState, type ComponentProps, type PointerEvent as ReactPointerEvent } from 'react';
import { useNavigate } from 'react-router';
import NodeTypeIcon, { isExternalNodeType } from '../NodeTypeIcon';
import PastRunsPanel from '../PastRunsPanel';
import ProjectRowsGraph from '../ProjectRowsGraph';
import { externalNodeName, tableNameOf, type GraphState } from '../detail-page-helpers';
import type { RequestIdHolder } from '../request-id';
import type { ScheduleGraph } from '../types';
// PROTOTYPE — throwaway (#1042 follow-up): legend place, Past Runs width and
// outside arrows, switched by ?legend=, ?width= and ?arrows= in the dev server only.
import PrototypeAxes, { PROTOTYPE_ENABLED, useAxis } from '../PrototypeAxes.prototype';
import { ARROWS_AXIS, LEGEND_AXIS, WIDTH_AXIS } from './prototype-followup/axes.prototype';
import './prototype-followup/followup.prototype.css';

const PROTO_AXES = [LEGEND_AXIS, WIDTH_AXIS, ARROWS_AXIS];
const PAST_RUNS_WIDTH = 320;

// The latest layout, a topology-catalog view: the schedule's current
// topology on the left, drawn as project rows, and its run history on the
// right, with no live run status to summarise.
export default function LatestView({
  name, activeGraph, graphCardState, graphBadge, graphBadgeClass, selectedNodeId, selectedRunId, lastRunId,
  projectColors, onNodeSelect, runRequestIds, pastRuns,
}: {
  name: string | undefined;
  activeGraph: ScheduleGraph | null;
  graphCardState: GraphState;
  graphBadge: string;
  graphBadgeClass: string;
  selectedNodeId: string | null;
  selectedRunId: string | null;
  lastRunId: string | null | undefined;
  projectColors: Map<string, string>;
  onNodeSelect: (nodeId: string | null) => void;
  runRequestIds: Map<string, RequestIdHolder>;
  pastRuns: ComponentProps<typeof PastRunsPanel>;
}) {
  const navigate = useNavigate();
  const legendVariant = useAxis(LEGEND_AXIS);
  const widthVariant = useAxis(WIDTH_AXIS);
  const [dragWidth, setDragWidth] = useState(PAST_RUNS_WIDTH);
  const [runsHidden, setRunsHidden] = useState(false);
  const layoutRef = useRef<HTMLDivElement | null>(null);
  const startDrag = (e: ReactPointerEvent<HTMLDivElement>) => {
    e.preventDefault();
    const handle = e.currentTarget;
    handle.setPointerCapture(e.pointerId);
    const move = (ev: PointerEvent) => {
      const right = layoutRef.current?.getBoundingClientRect().right ?? window.innerWidth;
      setDragWidth(Math.round(Math.min(900, Math.max(280, right - ev.clientX - 8))));
    };
    const up = () => {
      handle.removeEventListener('pointermove', move);
      handle.removeEventListener('pointerup', up);
    };
    handle.addEventListener('pointermove', move);
    handle.addEventListener('pointerup', up);
  };

  const graphEmptyMessage = selectedRunId
    ? 'No graph is available for this run.'
    : lastRunId
      ? 'The run is active, but its graph is not available yet.'
      : 'This schedule does not have a dependency graph yet.';
  const graphErrorMessage = selectedRunId
    ? 'Failed to load the graph of the past run.'
    : 'Failed to load the dependency graph.';

  const legendUpstreamIds = selectedNodeId && activeGraph
    ? new Set(activeGraph.edges.filter((e) => e.to_node_id === selectedNodeId).map((e) => e.from_node_id))
    : new Set<string>();

  const selectedNodeType = selectedNodeId && activeGraph
    ? activeGraph.nodes.find((n) => n.node_id === selectedNodeId)?.node_type ?? ''
    : '';

  const legendDownstreamIds = selectedNodeId && activeGraph
    ? new Set(activeGraph.edges.filter((e) => e.from_node_id === selectedNodeId).map((e) => e.to_node_id))
    : new Set<string>();

  const showLegend = Boolean(selectedNodeId && !selectedRunId && lastRunId);
  const legendTitle = selectedNodeId
    ? (isExternalNodeType(selectedNodeType) ? externalNodeName(selectedNodeId) : tableNameOf(selectedNodeId))
    : '';
  const openNodeLink = selectedNodeId && name && !isExternalNodeType(selectedNodeType) ? (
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
  ) : null;
  const legend = (
              showLegend && selectedNodeId && (
                <div className="graph-focus-legend">
                  <div className="graph-focus-legend-title">
                    <NodeTypeIcon nodeType={selectedNodeType} size={12} />
                    {isExternalNodeType(selectedNodeType)
                      ? externalNodeName(selectedNodeId)
                      : tableNameOf(selectedNodeId)}
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--selected" /> Selected
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--upstream" />
                    Depends on ({legendUpstreamIds.size})
                  </div>
                  <div className="graph-focus-legend-row">
                    <div className="graph-focus-dot graph-focus-dot--downstream" />
                    Required by ({legendDownstreamIds.size})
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
              )
  );

  // Variant A: one line under the search box.
  const legendLine = showLegend && selectedNodeId ? (
    <div className="proto-legend-line">
      <span className="proto-legend-line__name">
        <NodeTypeIcon nodeType={selectedNodeType} size={12} />
        {legendTitle}
      </span>
      <span className="proto-legend-line__sep">·</span>
      <span className="proto-legend-line__item"><span className="graph-focus-dot graph-focus-dot--upstream" />depends on ({legendUpstreamIds.size})</span>
      <span className="proto-legend-line__sep">·</span>
      <span className="proto-legend-line__item"><span className="graph-focus-dot graph-focus-dot--downstream" />required by ({legendDownstreamIds.size})</span>
      {openNodeLink && <><span className="proto-legend-line__sep">·</span>{openNodeLink}</>}
    </div>
  ) : null;

  // Variant B: in the graph card header, right of the badge.
  const legendHeader = showLegend && selectedNodeId ? (
    <span className="proto-legend-header">
      <span className="proto-legend-header__name" title={legendTitle}>
        <NodeTypeIcon nodeType={selectedNodeType} size={12} />
        {legendTitle}
      </span>
      <span className="proto-legend-line__item"><span className="graph-focus-dot graph-focus-dot--upstream" />depends on {legendUpstreamIds.size}</span>
      <span className="proto-legend-line__item"><span className="graph-focus-dot graph-focus-dot--downstream" />required by {legendDownstreamIds.size}</span>
      {openNodeLink}
    </span>
  ) : null;

  // Variant C: a card above Past Runs naming every neighbour.
  const neighbour = (id: string) => (
    <li key={id}>
      <button type="button" className="proto-node-card__node" onClick={() => onNodeSelect(id)} title={id}>
        {id.startsWith('.') ? externalNodeName(id) : tableNameOf(id)}
      </button>
    </li>
  );
  const legendCard = showLegend && selectedNodeId ? (
    <section className="detail-card proto-node-card">
      <div className="section-header">
        <div className="section-header__main">
          <span className="section-header__title">Selected node</span>
        </div>
        <button type="button" className="proto-node-card__close" onClick={() => onNodeSelect(null)} aria-label="Clear selection">×</button>
      </div>
      <div className="proto-node-card__body">
        <div className="proto-node-card__name">
          <NodeTypeIcon nodeType={selectedNodeType} size={14} />
          {legendTitle}
        </div>
        <div className="proto-node-card__group">
          <div className="proto-node-card__label"><span className="graph-focus-dot graph-focus-dot--upstream" /> Depends on ({legendUpstreamIds.size})</div>
          <ul>{[...legendUpstreamIds].sort().map(neighbour)}</ul>
        </div>
        <div className="proto-node-card__group">
          <div className="proto-node-card__label"><span className="graph-focus-dot graph-focus-dot--downstream" /> Required by ({legendDownstreamIds.size})</div>
          <ul>{[...legendDownstreamIds].sort().map(neighbour)}</ul>
        </div>
        {openNodeLink}
      </div>
    </section>
  ) : null;

  const rightStyle = widthVariant === 'today'
    ? undefined
    : { flex: `0 0 ${widthVariant === 'B' ? dragWidth : runsHidden && widthVariant === 'C' ? 40 : PAST_RUNS_WIDTH}px` };

  return (
    <div className={`detail-layout proto-width-${widthVariant}`} ref={layoutRef}>
      <section className="detail-card detail-graph-card">
        <div className="detail-card-header">
          Dependency Graph
          <span className={graphBadgeClass}>{graphBadge}</span>
          {legendVariant === 'B' && legendHeader}
        </div>
        <div className="graph-card-body">
          {graphCardState === 'ready' && activeGraph ? (
            <>
              <ProjectRowsGraph
                graphNodes={activeGraph.nodes}
                graphEdges={activeGraph.edges}
                selectedNodeId={selectedNodeId}
                onNodeSelect={onNodeSelect}
                projectColors={projectColors}
                runRequestIds={runRequestIds}
                legendSlot={legendVariant === 'A' ? legendLine : null}
              />
              {legendVariant === 'today' && legend}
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

      {widthVariant === 'B' && (
        <div
          className="proto-drag-handle"
          role="separator"
          aria-orientation="vertical"
          title="Drag to resize. Double-click resets."
          onPointerDown={startDrag}
          onDoubleClick={() => setDragWidth(PAST_RUNS_WIDTH)}
        />
      )}

      <div className="detail-right-col" style={rightStyle}>
        {widthVariant === 'C' && runsHidden ? (
          <button type="button" className="proto-runs-rail" onClick={() => setRunsHidden(false)} title="Show Past Runs">
            <span>Past Runs ({pastRuns.total})</span>
          </button>
        ) : (
          <>
            {legendVariant === 'C' && legendCard}
            <section className="detail-card">
              <div className="section-header">
                <div className="section-header__main">
                  <span className="section-header__title">Past Runs</span>
                  <span className="section-header__count">{pastRuns.total}</span>
                </div>
                {widthVariant === 'C' && (
                  <button type="button" className="btn btn--secondary proto-hide-btn" onClick={() => setRunsHidden(true)}>
                    Hide ›
                  </button>
                )}
              </div>
              <PastRunsPanel {...pastRuns} />
            </section>
          </>
        )}
      </div>
      {PROTOTYPE_ENABLED && (
        <PrototypeAxes
          axes={PROTO_AXES}
          state={`Past Runs ${widthVariant === 'today' ? 'flex 2/5' : widthVariant === 'B' ? `${dragWidth} px` : runsHidden && widthVariant === 'C' ? 'hidden' : `${PAST_RUNS_WIDTH} px`} · window ${typeof window === 'undefined' ? '' : window.innerWidth} px`}
        />
      )}
    </div>
  );
}
