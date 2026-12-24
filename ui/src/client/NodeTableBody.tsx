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
import AttemptsTable from './attempt-stages/AttemptsTable';
import { TaskTime } from './attempt-stages/TimeCell';
import { longestOf } from './attempt-stages/stages';
import { useOpenAttempts } from './attempt-stages/useOpenAttempts';
import ErrorCell from './ErrorCell';
import { expandableRow } from './expandable-row';
import LeaseWaitPill from './LeaseWaitPill';
import LogLink from './LogLink';

const COLUMNS = 8;

interface Props {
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
  // A group is expanded when forceExpanded || expandedProjects.has(project) —
  // callers that are actively filtering (RunNodeTable) force every remaining
  // group open regardless of the persisted expand/collapse state.
  forceExpanded: boolean;
  expandedProjects: Set<string>;
  onProjectToggle: (project: string) => void;
  // Row selection is optional: NodesPanel wires it to the graph/detail view,
  // making each node row a selection button; callers with no notion of a
  // "selected" node (RunNodeTable) omit it, and a row there expands into its
  // task's attempts instead — or, for a task without attempts, renders as
  // plain, non-interactive cells (no role/tabIndex/handlers).
  selectedNodeId?: string | null;
  onNodeSelect?: (nodeId: string | null) => void;
  projectColors?: Map<string, string>;
  // Row/group DOM refs, populated as rows render. Optional so a caller with
  // no need to scroll a row/group into view (RunNodeTable) doesn't have to
  // supply one; NodeTableBody keeps its own map in that case.
  rowRefs?: MutableRefObject<Map<string, HTMLTableRowElement>>;
  groupRefs?: MutableRefObject<Map<string, HTMLTableRowElement>>;
}

export default function NodeTableBody({
  groups,
  attemptsByTask,
  edges,
  startedAt,
  forceExpanded,
  expandedProjects,
  onProjectToggle,
  selectedNodeId,
  onNodeSelect,
  projectColors,
  rowRefs,
  groupRefs,
}: Props) {
  const fallbackRowRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const fallbackGroupRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const rowRefMap = rowRefs ?? fallbackRowRefs;
  const groupRefMap = groupRefs ?? fallbackGroupRefs;
  const opened = useOpenAttempts();
  const longest = longestOf(attemptsByTask.values());

  // Node rows select a node only when a caller wires row selection
  // (NodesPanel). A caller that omits onNodeSelect (RunNodeTable) gets rows
  // that expand into their task's attempts; a task without attempts gets a
  // plain row — no role/tabIndex and no click/keyboard handlers — so it is
  // not tabbable, does not announce as a button, and carries no dead
  // affordance that clicks to nothing.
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

          return (
            <Fragment key={group.project}>
              <tr
                className={`nodes-group-row${isExpanded ? ' nodes-group-row--open' : ''}`}
                ref={el => { if (el) groupRefMap.current.set(group.project, el); }}
                onClick={() => onProjectToggle(group.project)}
                tabIndex={0}
                role="button"
                aria-expanded={isExpanded}
                onKeyDown={e => {
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    onProjectToggle(group.project);
                  }
                }}
              >
                <td colSpan={COLUMNS}>
                  <div className="nodes-group-header">
                    <span className="nodes-group-chevron">{isExpanded ? '▾' : '▸'}</span>
                    <span
                      className="nodes-group-dot"
                      style={{ background: projectColors?.get(group.project) ?? UNKNOWN_PROJECT_ACCENT }}
                    />
                    <span className="nodes-group-name">{group.project}</span>
                    <span className="nodes-group-count">{group.tasks.length}</span>
                    <span className={`pill-sm ${taskPillClass(group.status)}`}>{group.status}</span>
                  </div>
                </td>
              </tr>
              {isExpanded && orderedTasks.map(task => {
                const attempts = attemptsByTask.get(task.task_id) ?? [];
                const latest = latestAttempt(attempts);
                const leaseWait = leaseWaitOf(task);
                const nid = taskNodeId(task);
                const isSelected = nid === selectedNodeId;
                const isRunning = task.status === 'running';
                const expandable = !interactive && latest !== undefined;
                const openCards = expandable ? opened.cardsOf(task.task_id) : undefined;
                const isOpen = openCards !== undefined;
                const rowClass = [
                  isSelected ? 'nodes-row--selected' : '',
                  !isSelected && isRunning ? 'nodes-row--active' : '',
                  expandable ? 'remediation-group' : '',
                  isOpen ? 'remediation-group--open nodes-row--no-border' : '',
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
                  : expandable
                    ? expandableRow(isOpen, () => opened.toggleTask(task.task_id, latest.attempt))
                    : {};

                const nameBlock = (
                  <>
                    <div className="nodes-node-name">
                      {task.table_name}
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
                          <div className="nodes-node-toggle">
                            {expandable
                              ? <span className={`remediation-chevron${isOpen ? ' remediation-chevron--open' : ''}`} aria-hidden="true">▸</span>
                              : <span className="nodes-node-toggle__spacer" aria-hidden="true" />}
                            <div>{nameBlock}</div>
                          </div>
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
                      <td><TaskTime attempts={attempts} longest={longest} /></td>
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
                    {openCards && (
                      <tr className="remediation-group__body nodes-row--static">
                        <td colSpan={COLUMNS}>
                          <div className="run-attempts">
                            <AttemptsTable
                              attempts={attempts}
                              openCards={openCards}
                              onCardToggle={attempt => opened.toggleCard(task.task_id, attempt)}
                              liveOutput
                            />
                          </div>
                        </td>
                      </tr>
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
