import { useEffect, useRef, useState, type ComponentProps } from 'react';
import PastRunsPanel from '../PastRunsPanel';
import ProjectRowsGraph from '../ProjectRowsGraph';
import type { GraphState } from '../detail-page-helpers';
import type { RequestIdHolder } from '../request-id';
import type { ScheduleGraph } from '../types';
import SelectedNodeCard from './SelectedNodeCard';

// The latest layout, a topology-catalog view: the schedule's current
// topology on the left, drawn as project rows, and a 320 px column on the
// right with the selected node's card above the run history, with no live
// run status to summarise. Hide folds the column into a bar until the page is
// left or reloaded.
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
  // The Past Runs list, with the schedule's total run count, which the
  // header and the folded bar show.
  pastRuns: ComponentProps<typeof PastRunsPanel> & { total: number };
}) {
  const [columnHidden, setColumnHidden] = useState(false);
  // Hide and the bar replace each other: the one that had focus hands it to
  // the other once drawn, so a keyboard user keeps their place.
  const [moveFocus, setMoveFocus] = useState(false);
  const hideRef = useRef<HTMLButtonElement | null>(null);
  const barRef = useRef<HTMLButtonElement | null>(null);
  useEffect(() => {
    if (!moveFocus) return;
    setMoveFocus(false);
    (columnHidden ? barRef : hideRef).current?.focus();
  }, [moveFocus, columnHidden]);
  const toggleColumn = (hidden: boolean, toggle: HTMLElement) => {
    if (toggle === document.activeElement) setMoveFocus(true);
    setColumnHidden(hidden);
  };

  const graphEmptyMessage = selectedRunId
    ? 'No graph is available for this run.'
    : pastRuns.liveRunId
      ? 'The run is active, but its graph is not available yet.'
      : 'This schedule does not have a dependency graph yet.';
  const graphErrorMessage = selectedRunId
    ? 'Failed to load the graph of the past run.'
    : 'Failed to load the dependency graph.';

  const graphReady = graphCardState === 'ready' && activeGraph !== null;

  return (
    <div className="detail-layout">
      <section className="detail-card detail-graph-card">
        <div className="detail-card-header">
          Dependency Graph
          <span className={graphBadgeClass}>{graphBadge}</span>
        </div>
        <div className="graph-card-body">
          {graphReady ? (
            <ProjectRowsGraph
              graphNodes={activeGraph.nodes}
              graphEdges={activeGraph.edges}
              selectedNodeId={selectedNodeId}
              onNodeSelect={onNodeSelect}
              projectColors={projectColors}
              runRequestIds={runRequestIds}
            />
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

      {columnHidden ? (
        <div className="detail-right-col detail-right-col--folded">
          <button
            ref={barRef}
            type="button"
            className="past-runs-bar"
            title="Show Past Runs"
            onClick={(e) => toggleColumn(false, e.currentTarget)}
          >
            <span>{`Past Runs (${pastRuns.total})`}</span>
          </button>
        </div>
      ) : (
        <div className="detail-right-col">
          {graphReady && selectedNodeId && !selectedRunId && lastRunId && (
            <SelectedNodeCard
              nodeId={selectedNodeId}
              graph={activeGraph}
              scheduleName={name}
              onNodeSelect={onNodeSelect}
            />
          )}
          <section className="detail-card">
            <div className="section-header section-header--with-actions">
              <div className="section-header__main">
                <span className="section-header__title">Past Runs</span>
                <span className="section-header__count">{pastRuns.total}</span>
              </div>
              <div className="section-header__actions">
                <button
                  ref={hideRef}
                  type="button"
                  className="btn btn--secondary"
                  title="Hide Past Runs"
                  onClick={(e) => toggleColumn(true, e.currentTarget)}
                >
                  Hide ›
                </button>
              </div>
            </div>
            <PastRunsPanel {...pastRuns} />
          </section>
        </div>
      )}
    </div>
  );
}
