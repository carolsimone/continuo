import type { Task, TaskAttempt, GraphEdge } from './types';
import { groupTasksByProject, type ProjectGroup } from './NodesPanel';
import { latestAttempt, taskNodeId } from './detail-page-helpers';
import NodeTableBody from './NodeTableBody';
import SystemsLegend from './attempt-stages/SystemsLegend';
import { splitTime } from './attempt-stages/stages';
import type { OpenAttempts } from './attempt-stages/useOpenAttempts';
import { useAddressParam } from './useAddressParam';
import { useAddressText } from './useAddressText';

interface Props {
  schedule: string; // the schedule whose run page shows the table
  tasks: Task[];
  attemptsByTask: Map<string, TaskAttempt[]>; // each task's attempts in attempt order
  edges: GraphEdge[]; // run graph edges, for intra-project order
  nodeTypes: ReadonlyMap<string, string>; // each node's type in the run's release, by node id
  expandedProjects: Set<string>;
  onProjectToggle?: (project: string) => void; // absent when no project can close
  openAttempts: OpenAttempts; // kept above the table, which the Graph view and the Past runs tab take away
}

type Filter = 'all' | 'running' | 'failed';

// `failed` also surfaces `skipped` rows: a node cascade-skipped downstream of
// a failure is part of the same "something needs attention" story as the
// failure itself. `running` also surfaces `stopping` rows: a stopping task's
// container is still alive until its Job is deleted.
function matchesFilter(status: string, filter: Filter): boolean {
  return filter === 'all'
    || (filter === 'running' && (status === 'running' || status === 'stopping'))
    || (filter === 'failed' && (status === 'failed' || status === 'skipped'));
}

// The nodes of a run by project, with a filter by status and one by name, which the page's
// address keeps (?status=failed&search=orders).
export default function RunNodeTable({
  schedule,
  tasks,
  attemptsByTask,
  edges,
  nodeTypes,
  expandedProjects,
  onProjectToggle,
  openAttempts,
}: Props) {
  const [status, setStatus] = useAddressParam('status', 'replace');
  const filter: Filter = status === 'running' || status === 'failed' ? status : 'all';
  const [query, setQuery] = useAddressText('search');

  const startedAt: Record<string, string | null | undefined> = {};
  for (const t of tasks) {
    startedAt[taskNodeId(t)] = latestAttempt(attemptsByTask.get(t.task_id))?.started_at ?? null;
  }

  const normalizedQuery = query.trim().toLowerCase();
  const filteredTasks = tasks.filter(
    (t) => matchesFilter(t.status, filter)
      && (!normalizedQuery || t.table_name.toLowerCase().includes(normalizedQuery)),
  );
  const groups: ProjectGroup[] = groupTasksByProject(filteredTasks, attemptsByTask);
  const isFiltering = filter !== 'all' || normalizedQuery !== '';

  const runningCount = tasks.filter((t) => t.status === 'running' || t.status === 'stopping').length;
  // The Failed filter reveals failed AND skipped rows (see matchesFilter), so
  // its badge counts both — the number matches what clicking it shows.
  const failedCount = tasks.filter((t) => t.status === 'failed' || t.status === 'skipped').length;

  const time = splitTime([...attemptsByTask.values()].flat());

  return (
    <div className="run-node-table">
      <div className="run-filters">
        <button
          className={`rf-btn${filter === 'all' ? ' on' : ''}`}
          onClick={() => setStatus(null)}
        >
          All {tasks.length}
        </button>
        <button
          className={`rf-btn${filter === 'running' ? ' on' : ''}`}
          onClick={() => setStatus('running')}
        >
          Running {runningCount}
        </button>
        <button
          className={`rf-btn fail${filter === 'failed' ? ' on' : ''}`}
          onClick={() => setStatus('failed')}
        >
          Failed {failedCount}
        </button>
        {time && <div className="run-filters__legend">Time: <SystemsLegend split={time} runtime="runtime" /></div>}
        <input
          className="run-search"
          placeholder="Filter nodes…"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
      </div>
      <div className="run-table-wrap">
        <NodeTableBody
          schedule={schedule}
          groups={groups}
          attemptsByTask={attemptsByTask}
          edges={edges}
          startedAt={startedAt}
          nodeTypes={nodeTypes}
          forceExpanded={isFiltering}
          expandedProjects={expandedProjects}
          onProjectToggle={onProjectToggle}
          openAttempts={openAttempts}
        />
      </div>
    </div>
  );
}
