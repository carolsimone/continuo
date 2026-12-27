import { useState, type ComponentProps } from 'react';
import { useActiveTab } from '../Tabs';
import Tabs from '../Tabs';
import PastRunsPanel from '../PastRunsPanel';
import PerformanceView from '../performance/PerformanceView';
import RunNodeTable from '../RunNodeTable';
import RunProgressHeader from '../RunProgressHeader';
import RunSwimlane from '../RunSwimlane';
import type { runTabState } from '../detail-page-helpers';
import { useOpenAttempts } from '../attempt-stages/useOpenAttempts';
import { toggled } from '../toggled';
import { useAddressParam } from '../useAddressParam';
import type { RunGraph, ScheduleGraph, Task, TaskAttempt } from '../types';

// The run layout: full-width tabs, status first (Run), then history (Past
// runs) and where its time went (Performance). The Run tab summarises the shown
// run's task set as a list or a swimlane, whichever the page's address names, or
// says why there is none to summarise: no run yet, the run still loading, its
// reads failing, a run continuo does not have, or a run with no tasks. The Past
// runs tab lists the schedule's runs.
export default function RunView({
  schedule, state, selectedRunId, releaseId, run, tasks, attemptsByTask, activeGraph, runGraph, projects, expandedProjects, onProjectToggle,
  pastRuns, performance,
}: {
  schedule: string;
  // 'unknown' while the page shows a run that run-controller does not have.
  state: ReturnType<typeof runTabState> | 'unknown';
  selectedRunId: string | null;
  // The release the shown run executes on, null when unknown.
  releaseId?: string | null;
  // The shown run's status and times, null when unknown.
  run: ComponentProps<typeof RunProgressHeader>['run'];
  tasks: Task[];
  attemptsByTask: Map<string, TaskAttempt[]>;
  // The graph to draw: the shown run's, or the schedule's while the latest run's is not known.
  activeGraph: ScheduleGraph | null;
  // The shown run's own graph, null while it is not known. It tells the types its nodes had
  // when it ran, which the live release can have changed since.
  runGraph: RunGraph | null;
  projects: string[];
  expandedProjects: Set<string>;
  onProjectToggle?: (project: string) => void;
  pastRuns: ComponentProps<typeof PastRunsPanel>;
  performance: ComponentProps<typeof PerformanceView>;
}) {
  const [namedView, setNamedView] = useAddressParam('view', 'replace');
  const runView = namedView === 'graph' ? 'graph' : 'list';
  const [laneCollapsed, setLaneCollapsed] = useState<Set<string>>(new Set());
  const openAttempts = useOpenAttempts();
  const pageTabSpecs = [
    { slug: 'run', label: 'Run' },
    { slug: 'runs', label: 'Past runs', count: pastRuns.total },
    { slug: 'performance', label: 'Performance' },
  ];
  const activePage = useActiveTab('panel', 'run', pageTabSpecs.map(t => t.slug));

  return (
    <div className="detail-run">
      <Tabs variant="page" param="panel" defaultSlug="run" tabs={pageTabSpecs} />
      {activePage === 'run' && (
        <div className="run-view">
          {state === 'no-runs' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">No runs yet.</p>
              <p className="graph-empty-copy">This schedule has not run.</p>
            </div>
          ) : state === 'loading' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">Loading run…</p>
              <p className="graph-empty-copy">
                {selectedRunId ? 'Fetching the past run…' : 'Fetching the latest run…'}
              </p>
            </div>
          ) : state === 'unavailable' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">Run unavailable</p>
              <p className="graph-empty-copy">This page updates once the server answers.</p>
            </div>
          ) : state === 'unknown' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">No run to show.</p>
              <p className="graph-empty-copy">Choose a run in Past runs, or go back to the latest run.</p>
            </div>
          ) : state === 'no-tasks' ? (
            <div className="graph-empty-state">
              <p className="graph-empty-title">This run has no tasks.</p>
              <p className="graph-empty-copy">Nothing was executed.</p>
            </div>
          ) : (
            <>
              <div className="seg-toggle">
                <button className={runView === 'list' ? 'on' : ''} onClick={() => setNamedView(null)}>List</button>
                <button className={runView === 'graph' ? 'on' : ''} onClick={() => setNamedView('graph')}>Graph</button>
              </div>
              <RunProgressHeader
                tasks={tasks}
                releaseId={releaseId}
                run={run}
                attempts={[...attemptsByTask.values()].flat()}
              />
              {runView === 'list' ? (
                <RunNodeTable
                  schedule={schedule}
                  tasks={tasks}
                  attemptsByTask={attemptsByTask}
                  edges={activeGraph?.edges ?? []}
                  nodeTypes={new Map(runGraph?.nodes.map(n => [n.node_id, n.node_type]))}
                  expandedProjects={expandedProjects}
                  onProjectToggle={onProjectToggle}
                  openAttempts={openAttempts}
                />
              ) : (
                <RunSwimlane
                  schedule={schedule}
                  graph={activeGraph ?? { nodes: [], edges: [] }}
                  tasks={tasks}
                  projectOrder={projects}
                  collapsed={laneCollapsed}
                  onLaneToggle={(s) => setLaneCollapsed((prev) => toggled(prev, s))}
                />
              )}
            </>
          )}
        </div>
      )}
      {activePage === 'runs' && <PastRunsPanel {...pastRuns} />}
      {activePage === 'performance' && <PerformanceView {...performance} />}
    </div>
  );
}
