import { Fragment, useRef, type MutableRefObject } from 'react';
import type { Task, TaskAttempt, GraphEdge } from './types';
import type { ProjectGroup } from './NodesPanel';
import { intraProjectOrder } from './run-graph-helpers';
import { UNKNOWN_PROJECT_ACCENT } from './project-helpers';
import {
  isLiveAttempt,
  latestAttempt,
  leaseWaitOf,
  taskNodeId,
  taskPillClass,
  taskStatusTitle,
} from './detail-page-helpers';
import { attemptLogHref } from './attempt-log';
import AttemptsRow from './attempt-stages/AttemptsRow';
import { memoryNote } from './attempt-stages/memory-note';
import { TaskTime } from './attempt-stages/TimeCell';
import { longestOf, runtimeName } from './attempt-stages/stages';
import type { OpenAttempts } from './attempt-stages/useOpenAttempts';
import ErrorCell from './ErrorCell';
import LeaseWaitPill from './LeaseWaitPill';
import LogLink from './LogLink';
import RowToggle from './RowToggle';
import ScheduleNodeLink from './ScheduleNodeLink';

const COLUMNS = 8;

interface Props {
  // The schedule whose run page shows the table: each node's name links to the node's
  // page. A caller whose rows select a node (NodesPanel) gives none, and the names are text.
  schedule?: string;
  groups: ProjectGroup[];
  // Each task's attempts in attempt order. A row's Time cell adds them all up,
  // on the scale of the longest task here; its Error, Started, Completed and Logs
  // cells read the task's highest-numbered attempt.
  attemptsByTask: Map<string, TaskAttempt[]>;
  // Run graph edges and each node's started_at, used to order a group's rows
  // by intraProjectOrder. An empty edges array carries no dependency
  // information, so rows are left in the group's incoming (already
  // severity/recency sorted) order rather than falling through to
  // intraProjectOrder's alphabetical tiebreak.
  edges: GraphEdge[];
  startedAt: Record<string, string | null | undefined>;
  // Each node's type, by node id: it names the node's runtime where its time stands.
  // A caller that knows no types gives none, and every runtime reads "runtime".
  nodeTypes?: ReadonlyMap<string, string>;
  // A group is expanded when forceExpanded || expandedProjects.has(project) —
  // callers that are actively filtering (RunNodeTable) force every remaining
  // group open regardless of the persisted expand/collapse state.
  forceExpanded: boolean;
  expandedProjects: Set<string>;
  // Absent when no project can close, as in a run of one project. A project that
  // cannot close, for this reason or because of forceExpanded, has a header with
  // no button that takes no click.
  onProjectToggle?: (project: string) => void;
  // Row selection is optional: NodesPanel wires it to the graph/detail view,
  // making each node row a selection button.
  selectedNodeId?: string | null;
  onNodeSelect?: (nodeId: string | null) => void;
  projectColors?: Map<string, string>;
  // A caller with no notion of a "selected" node (RunNodeTable) gives what a
  // person opened instead, and a row there expands into its task's attempts —
  // or, for a task without attempts, renders as plain, non-interactive cells
  // (no button, no click handler).
  openAttempts?: OpenAttempts;
  // Row/group DOM refs, populated as rows render. Optional so a caller with
  // no need to scroll a row/group into view (RunNodeTable) doesn't have to
  // supply one; NodeTableBody keeps its own map in that case.
  rowRefs?: MutableRefObject<Map<string, HTMLTableRowElement>>;
  groupRefs?: MutableRefObject<Map<string, HTMLTableRowElement>>;
}

export default function NodeTableBody({
  schedule,
  groups,
  attemptsByTask,
  edges,
  startedAt,
  nodeTypes,
  forceExpanded,
  expandedProjects,
  onProjectToggle,
  selectedNodeId,
  onNodeSelect,
  projectColors,
  openAttempts,
  rowRefs,
  groupRefs,
}: Props) {
  const fallbackRowRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const fallbackGroupRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const rowRefMap = rowRefs ?? fallbackRowRefs;
  const groupRefMap = groupRefs ?? fallbackGroupRefs;
  const longest = longestOf(attemptsByTask.values());

  // Node rows select a node only when a caller wires row selection
  // (NodesPanel). A caller that gives openAttempts (RunNodeTable) gets rows
  // that expand into their task's attempts from a button in the first cell
  // or a click anywhere on the row; a task without attempts gets a plain row
  // with neither, so it takes no focus and carries no dead affordance that
  // clicks to nothing.
  const interactive = onNodeSelect !== undefined;

  return (
    <table className="nodes-table">
      <thead>
        <tr>
          <th>Node</th>
          <th>Status</th>
          <th>Attempt</th>
          <th>Time</th>
          <th>Error</th>
          <th>Started</th>
          <th>Completed</th>
          <th>Logs</th>
        </tr>
      </thead>
      <tbody>
        {groups.map(group => {
          const isExpanded = forceExpanded || expandedProjects.has(group.project);
          const orderedIds = edges.length > 0
            ? intraProjectOrder(group.tasks.map(taskNodeId), edges, startedAt)
            : group.tasks.map(taskNodeId);
          const tasksById = new Map(group.tasks.map(t => [taskNodeId(t), t]));
          const orderedTasks = orderedIds.map(id => tasksById.get(id)!).filter(Boolean);

          const toggleGroup = onProjectToggle && !forceExpanded ? () => onProjectToggle(group.project) : undefined;

          return (
            <Fragment key={group.project}>
              <tr
                className={`nodes-group-row${isExpanded ? ' nodes-group-row--open' : ''}${toggleGroup ? '' : ' nodes-row--static'}`}
                ref={el => { if (el) groupRefMap.current.set(group.project, el); }}
                onClick={toggleGroup}
              >
                <td colSpan={COLUMNS}>
                  <RowToggle label={`Nodes of ${group.project}`} isOpen={isExpanded} onToggle={toggleGroup}>
                    <div className="nodes-group-header">
                      <span
                        className="nodes-group-dot"
                        style={{ background: projectColors?.get(group.project) ?? UNKNOWN_PROJECT_ACCENT }}
                      />
                      <span className="nodes-group-name">{group.project}</span>
                      <span className="nodes-group-count">{group.tasks.length}</span>
                      <span className={`pill-sm ${taskPillClass(group.status)}`}>{group.status}</span>
                    </div>
                  </RowToggle>
                </td>
              </tr>
              {isExpanded && orderedTasks.map(task => {
                const attempts = attemptsByTask.get(task.task_id) ?? [];
                const latest = latestAttempt(attempts);
                const leaseWait = leaseWaitOf(task);
                const nid = taskNodeId(task);
                const runtime = runtimeName(nodeTypes?.get(nid));
                const isSelected = nid === selectedNodeId;
                const isRunning = task.status === 'running';
                const expandable = openAttempts !== undefined && latest !== undefined;
                const toggle = expandable ? () => openAttempts.toggleTask(task.task_id, latest.attempt) : undefined;
                const isOpen = expandable && openAttempts.taskOf(task.task_id) !== undefined;
                const note = expandable ? memoryNote(attempts, task.project_name) : '';
                const rowClass = [
                  isSelected ? 'nodes-row--selected' : '',
                  !isSelected && isRunning ? 'nodes-row--active' : '',
                  expandable ? 'remediation-group' : '',
                  isOpen ? 'remediation-group--open' : '',
                  isOpen || note !== '' ? 'nodes-row--no-border' : '',
                  !interactive && !expandable ? 'nodes-row--static' : '',
                ].filter(Boolean).join(' ');

                const rowHandlers = interactive
                  ? {
                    onClick: () => onNodeSelect?.(isSelected ? null : nid),
                    tabIndex: 0,
                    role: 'button',
                    'aria-pressed': isSelected,
                    onKeyDown: (e: React.KeyboardEvent) => {
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        onNodeSelect?.(isSelected ? null : nid);
                      }
                    },
                  }
                  : { onClick: toggle };

                const nameBlock = (
                  <>
                    <div className="nodes-node-name">
                      {schedule === undefined ? task.table_name : (
                        <ScheduleNodeLink schedule={schedule} nodeId={nid} operation={task.operation}>{task.table_name}</ScheduleNodeLink>
                      )}
                      {task.operation === 'full_refresh' && <span className="pill-sm pill-sm--muted">Full refresh</span>}
                    </div>
                    <div className="nodes-node-schema">{task.project_name} · {task.schema_name}</div>
                    {task.plan_reason && <div className="task-reason">{task.plan_reason}</div>}
                  </>
                );

                return (
                  <Fragment key={task.task_id}>
                    <tr
                      className={rowClass}
                      ref={el => { if (el) rowRefMap.current.set(task.task_id, el); }}
                      {...rowHandlers}
                    >
                      <td>
                        {interactive ? nameBlock : (
                          <RowToggle label={`Attempts of ${task.table_name}`} isOpen={isOpen} onToggle={toggle}>
                            {nameBlock}
                          </RowToggle>
                        )}
                      </td>
                      <td>
                        <span className="nodes-pills">
                          <span className={`pill-sm ${taskPillClass(task.status)}`} title={taskStatusTitle(task.status)}>{task.status}</span>
                          {leaseWait && <LeaseWaitPill wait={leaseWait} />}
                        </span>
                      </td>
                      <td>
                        <span className="nodes-attempt">
                          {task.max_retries > 0
                            ? `${task.attempt + 1} / ${task.max_retries + 1}`
                            : `${task.attempt + 1}`}
                        </span>
                      </td>
                      <td><TaskTime attempts={attempts} longest={longest} runtime={runtime} /></td>
                      <td>
                        {latest?.error_message
                          ? <ErrorCell message={latest.error_message} />
                          : <span className="nodes-dash">—</span>}
                      </td>
                      <td>
                        {latest?.started_at
                          ? <span className="nodes-ts">{new Date(latest.started_at).toLocaleTimeString()}</span>
                          : <span className="nodes-ts nodes-ts--dim">—</span>}
                      </td>
                      <td>
                        {latest?.finished_at
                          ? <span className="nodes-ts">{new Date(latest.finished_at).toLocaleTimeString()}</span>
                          : <span className="nodes-ts nodes-ts--dim">—</span>}
                      </td>
                      <td><LogLink href={latest && attemptLogHref(latest, !isLiveAttempt(latest))} label="logs" /></td>
                    </tr>
                    {openAttempts && (
                      <AttemptsRow
                        taskId={task.task_id}
                        attempts={attempts}
                        runtime={runtime}
                        openAttempts={openAttempts}
                        columns={COLUMNS}
                        liveOutput
                        note={note}
                      />
                    )}
                  </Fragment>
                );
              })}
            </Fragment>
          );
        })}
      </tbody>
    </table>
  );
}
