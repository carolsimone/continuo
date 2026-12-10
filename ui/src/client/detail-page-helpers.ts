import { GraphEdge, GraphNode, RunGraph, RunSummary, ScheduleGraph, Task, TaskAttempt } from './types';
import { compareIds } from './graph-boxes';
import { formatDuration } from './node-helpers';
import { getDriftBadge, getDriftState, type DriftState } from './drift-helpers';
import type { RunStatus } from '../server/generated/vocabulary.gen';

// Which of the detail page's two layouts is shown: one run's rows, or the
// schedule's catalog graph beside its past runs.
export type DetailMode = 'run' | 'latest';

export type GraphState = 'loading' | 'ready' | 'empty' | 'error';

export function taskNodeId(task: Task): string {
  return `${task.project_name}.${task.schema_name}.${task.table_name}`;
}

export function toScheduleGraph(runGraph: RunGraph | null): ScheduleGraph | null {
  if (!runGraph) return null;

  return {
    nodes: runGraph.nodes.map((node) => ({
      node_id: node.node_id,
      node_type: node.node_type,
      schedule_name: node.schedule_name,
      dormant: false,
      last_run_at: null,
      status: node.status,
      wait_reason: node.wait_reason,
      waiting_on_run_id: node.waiting_on_run_id,
      waiting_since: node.waiting_since,
    })),
    edges: runGraph.edges,
  };
}

// tasksByNodeId indexes a run's tasks by the graph node each one runs; when two
// tasks run one node the first is kept, as a search of the list finds it.
export function tasksByNodeId(tasks: Task[]): Map<string, Task> {
  const byNode = new Map<string, Task>();
  for (const task of tasks) {
    const id = taskNodeId(task);
    if (!byNode.has(id)) byNode.set(id, task);
  }
  return byNode;
}

// taskOfNode is the task that runs a graph node, from the run's tasks as a
// list or as indexed by tasksByNodeId.
function taskOfNode(node: GraphNode, tasks: Task[] | Map<string, Task>): Task | undefined {
  if (tasks instanceof Map) return tasks.get(node.node_id);
  return tasks.find((candidate) => taskNodeId(candidate) === node.node_id);
}

// resolveNodeStatus reads a graph node's status from its task when the run's
// tasks hold it, else from the graph. A caller resolving every node of a graph
// passes tasksByNodeId(tasks), so each node is one lookup.
export function resolveNodeStatus(node: GraphNode, tasks: Task[] | Map<string, Task>): string {
  return taskOfNode(node, tasks)?.status ?? node.status ?? 'external';
}

// LeaseWait is a pending task's wait for the write lease on its node:
// holderRunId is the run whose task writes the node now, null when no task
// holds it (the waiting task is about to be granted it), and since is when the
// wait began, null when unknown.
export interface LeaseWait {
  holderRunId: string | null;
  since: string | null;
}

interface WaitFields {
  wait_reason?: string | null;
  waiting_on_run_id?: string | null;
  waiting_since?: string | null;
}

// leaseWaitOf reads a task's (or a run graph node's) wait for its node's
// lease, or null when it waits for none.
export function leaseWaitOf(item: WaitFields | undefined): LeaseWait | null {
  if (item?.wait_reason !== 'node_lease') return null;
  return { holderRunId: item.waiting_on_run_id || null, since: item.waiting_since || null };
}

// resolveNodeWait reads a graph node's lease wait the way resolveNodeStatus
// reads its status: from the node's task when the run's tasks hold it, else
// from the run graph.
export function resolveNodeWait(node: GraphNode, tasks: Task[] | Map<string, Task>): LeaseWait | null {
  return leaseWaitOf(taskOfNode(node, tasks) ?? node);
}

// leaseWaitTitle is the hover title of a "waiting for node" pill: the run
// writing the node (its id's first 8 characters) and when the wait began.
export function leaseWaitTitle(wait: LeaseWait): string {
  const what = wait.holderRunId
    ? `waiting for run ${wait.holderRunId.slice(0, 8)} to finish writing this node`
    : 'waiting for its turn to write this node';
  if (!wait.since) return what;
  const at = new Date(wait.since);
  return `${what} since ${Number.isNaN(at.getTime()) ? wait.since : at.toLocaleString()}`;
}

// runPagePath is the address of a run's page by the run's id alone; the page
// at /run/:id opens it on its schedule's run page.
export function runPagePath(runId: string): string {
  return `/run/${encodeURIComponent(runId)}`;
}

interface ResolveActiveGraphArgs {
  mode?: DetailMode;
  scheduleGraph: ScheduleGraph | null;
  liveRunGraph: RunGraph | null;
  selectedRunGraph: RunGraph | null;
  selectedRunId: string | null;
}

export function resolveActiveGraph({
  mode,
  scheduleGraph,
  liveRunGraph,
  selectedRunGraph,
  selectedRunId,
}: ResolveActiveGraphArgs): ScheduleGraph | null {
  if (mode === 'latest') return scheduleGraph;
  if (selectedRunId) {
    return toScheduleGraph(selectedRunGraph);
  }

  return toScheduleGraph(liveRunGraph) ?? scheduleGraph;
}

interface HeaderDriftLabelArgs {
  mode?: DetailMode;
  driftLabel: string | null;
}

export function headerDriftLabel({ mode, driftLabel }: HeaderDriftLabelArgs): string | null {
  if (mode === 'latest') return null;
  return driftLabel;
}

export function parseNodeId(nodeId: string): {
  project_name: string;
  schema_name: string;
  table_name: string;
} {
  const [project_name = '', schema_name = '', ...rest] = nodeId.split('.');
  return { project_name, schema_name, table_name: rest.join('.') };
}

// A node's table name: everything after its project and schema, so a
// versioned dbt model reads `<name>.v<version>`.
export function tableNameOf(nodeId: string): string {
  return parseNodeId(nodeId).table_name || nodeId;
}

// The nodes a node reads directly (upstream, "depends on") and the nodes that
// read it directly (downstream, "required by"), each once, in id order.
export function directNeighbours(edges: readonly GraphEdge[], nodeId: string): { upstream: string[]; downstream: string[] } {
  const upstream = new Set<string>();
  const downstream = new Set<string>();
  for (const e of edges) {
    if (e.to_node_id === nodeId) upstream.add(e.from_node_id);
    if (e.from_node_id === nodeId) downstream.add(e.to_node_id);
  }
  return { upstream: [...upstream].sort(compareIds), downstream: [...downstream].sort(compareIds) };
}

// The most node names a closed box's hover title and each list of the
// Selected node card show before they say how many more there are.
export const NAMES_LISTED = 10;

// externalNodeName is how the latest graph and its Selected node card name an
// unknown-external node: its schema and table, the only way to tell two such
// tables of the same name apart.
export function externalNodeName(nodeId: string): string {
  const { schema_name, table_name } = parseNodeId(nodeId);
  return `${schema_name}.${table_name}`;
}

// groupAttemptsByTask groups a run's attempts per task, each task's list in
// attempt order. A row repeated across two page reads (offset paging over a
// set that grew in between shifts later rows down by one) appears once: the
// later copy is the fresher read and replaces the earlier.
export function groupAttemptsByTask(attempts: TaskAttempt[]): Map<string, TaskAttempt[]> {
  const byTask = new Map<string, Map<number, TaskAttempt>>();
  for (const a of attempts) {
    let byNumber = byTask.get(a.task_id);
    if (!byNumber) {
      byNumber = new Map();
      byTask.set(a.task_id, byNumber);
    }
    byNumber.set(a.attempt, a);
  }
  const grouped = new Map<string, TaskAttempt[]>();
  for (const [taskId, byNumber] of byTask) {
    grouped.set(taskId, [...byNumber.values()].sort((x, y) => x.attempt - y.attempt));
  }
  return grouped;
}

// latestAttempt is a task's highest-numbered attempt, from a list in attempt
// order, or undefined for a task without attempts.
export function latestAttempt(attempts: TaskAttempt[] | undefined): TaskAttempt | undefined {
  return attempts && attempts.length > 0 ? attempts[attempts.length - 1] : undefined;
}

// attemptPillClass maps a task attempt's status to a .pill-sm variant. An
// attempt that is dispatched or queued has not started yet, so both read as
// pending; running, succeeded, failed, cancelled and stopped (its Job is gone
// after a cancel) have pills of their own.
export function attemptPillClass(status: string): string {
  switch (status) {
    case 'running':   return 'pill-sm--running';
    case 'succeeded': return 'pill-sm--succeeded';
    case 'failed':    return 'pill-sm--failed';
    case 'cancelled': return 'pill-sm--cancelled';
    case 'stopped':   return 'pill-sm--stopped';
  }
  return 'pill-sm--pending';
}

// TASK_PILL_STATUSES are the task and run statuses that have a .pill-sm
// variant of their own; any other value reads as pending.
const TASK_PILL_STATUSES = new Set([
  'running', 'succeeded', 'failed', 'pending', 'cancelled', 'skipped',
  'dispatched', 'queued', 'stopping', 'cancelling',
]);

// taskPillClass maps a task's (or a run's) status to its .pill-sm variant.
export function taskPillClass(status: string): string {
  return TASK_PILL_STATUSES.has(status) ? `pill-sm--${status}` : 'pill-sm--pending';
}

// taskStatusTitle is the hover title of a status pill: a queued task has been
// accepted and waits for Job capacity to start in; a cancelling run waits for its
// Jobs to stop and a stopping task for its Job to be deleted. Other statuses
// need none.
export function taskStatusTitle(status: string | null | undefined): string | undefined {
  switch (status) {
    case 'queued':     return 'waiting for Job capacity';
    case 'cancelling': return 'cancelling — waiting for its Jobs to stop';
    case 'stopping':   return 'stopping — its Job is being deleted';
  }
  return undefined;
}

// runFailureLabel names why a run failed when no task of it failed (stalled,
// empty_selection, invalid_node_type), or null when the run names no reason.
export function runFailureLabel(reason: string | null | undefined): string | null {
  return reason ? `failed: ${reason.replace(/_/g, ' ')}` : null;
}

// attemptClassReason joins an attempt's failure class and reason, shows
// whichever one is known alone, and a dash when neither is.
export function attemptClassReason(a: TaskAttempt): string {
  const parts = [a.failure_class, a.failure_reason].filter((p): p is string => !!p);
  return parts.length > 0 ? parts.join(' · ') : '—';
}

// attemptWaitSeconds is how long an attempt waited between being queued and
// starting, or null when either time is unknown. The two times come from
// separate status reports; a start stamped before its queue time is clock
// skew and reads as no wait.
export function attemptWaitSeconds(a: TaskAttempt): number | null {
  if (!a.queued_at || !a.started_at) return null;
  const ms = new Date(a.started_at).getTime() - new Date(a.queued_at).getTime();
  if (Number.isNaN(ms)) return null;
  return Math.max(0, ms / 1000);
}

// formatAttemptSeconds renders a duration in whole seconds.
export function formatAttemptSeconds(sec: number | null): string {
  return sec === null ? '—' : formatDuration(Math.round(sec));
}

interface GraphBadgeLabelArgs {
  mode: DetailMode;
  selectedRun: RunSummary | null;
  liveRunExists: boolean;
  activeGraph: ScheduleGraph | null;
}

// The badge on the graph card: what the drawn graph is a picture of.
export function graphBadgeLabel({
  mode,
  selectedRun,
  liveRunExists,
  activeGraph,
}: GraphBadgeLabelArgs): 'catalog' | 'past run' | 'live' | 'idle' {
  if (mode === 'latest') return 'catalog';
  if (selectedRun) return 'past run';
  if (liveRunExists) return 'live';
  return activeGraph && activeGraph.nodes.length > 0 ? 'catalog' : 'idle';
}

interface GraphCardStateArgs {
  selectedRunId: string | null;
  runGraph: RunGraph | null;
  shouldRenderGraph: boolean;
  graphState: GraphState;
  selectedRunGraphFailed?: boolean;
}

// What the graph card shows: a selected run waits for its own graph, or
// reports that it cannot be read; any other view draws the graph when it has
// nodes and otherwise reports how the schedule graph's read went.
export function graphCardState({
  selectedRunId,
  runGraph,
  shouldRenderGraph,
  graphState,
  selectedRunGraphFailed = false,
}: GraphCardStateArgs): GraphState {
  if (selectedRunId) {
    if (runGraph === null) return selectedRunGraphFailed ? 'error' : 'loading';
    return shouldRenderGraph ? 'ready' : 'empty';
  }
  return shouldRenderGraph ? 'ready' : graphState;
}

interface RunTabStateArgs {
  lastRunId: string | null | undefined;
  runsCount: number;
  taskCount: number;
  tasksRead: boolean;
  selectedRunId: string | null;
  runGraph: RunGraph | null;
  readFailed: boolean;
}

// What the Run tab shows before it has a task set to summarise: a schedule
// that never ran says so, a run whose graph or tasks are still arriving
// reads as loading, and only a non-empty task set renders the progress header
// and the views.
export function runTabState({
  lastRunId,
  runsCount,
  taskCount,
  tasksRead,
  selectedRunId,
  runGraph,
  readFailed,
}: RunTabStateArgs): 'no-runs' | 'loading' | 'unavailable' | 'no-tasks' | 'ready' {
  if (lastRunId === null && runsCount === 0 && taskCount === 0) return 'no-runs';
  const unresolved = selectedRunId ? runGraph === null : lastRunId === undefined;
  // Rows already held do not wait for a graph that cannot be read.
  if (taskCount > 0 && (!unresolved || readFailed)) return 'ready';
  if (!unresolved && tasksRead) return 'no-tasks';
  return readFailed ? 'unavailable' : 'loading';
}

// The header's drift label for the live run. Only a stale run gets one:
// 'unknown' (a run without a promotion seq) and 'fresh' are silent.
export function driftLabelOf(liveRunGraph: RunGraph | null): string | null {
  if (!liveRunGraph) return null;
  const state = getDriftState(liveRunGraph.run_promotion_seq, liveRunGraph.latest_promotion_seq);
  if (state !== 'stale') return null;
  return getDriftBadge(
    state,
    Number(liveRunGraph.run_promotion_seq ?? 0),
    Number(liveRunGraph.latest_promotion_seq ?? 0),
  );
}

export function pillClass(status: string | null | undefined): string {
  const normalized = status ?? '';
  if (normalized.includes('succeed')) return 'pill--succeeded';
  if (normalized.includes('fail')) return 'pill--failed';
  if (normalized.includes('cancelling')) return 'pill--cancelling';
  if (normalized.includes('cancel')) return 'pill--cancelled';
  if (normalized.includes('skip')) return 'pill--skipped';
  if (normalized.includes('run') || normalized.includes('current')) return 'pill--running';
  return 'pill--pending';
}

// A cancelling run has not ended: its Jobs are still being stopped, so the
// page keeps polling it until it reads cancelled.
export function isTerminalStatus(status: RunStatus | null | undefined): boolean {
  return status === 'succeeded' || status === 'failed' || status === 'cancelled' || status === 'skipped';
}

// A failed or cancelled run can be rerun; a cancelling one has not ended.
export function isRerunnableStatus(status: RunStatus | null | undefined): boolean {
  return status === 'failed' || status === 'cancelled';
}

// Whether a run action can be pressed, and when it cannot, the sentence its
// greyed-out button gives as its hover title. reason is null on an enabled
// action and on one greyed out while the run is still being read.
export interface RunAction {
  enabled: boolean;
  reason: string | null;
}

// runActions decides the Rerun and Rebase buttons for the run on screen (the
// latest run, or the past run the operator chose). Both act only on the
// latest run, once it failed or was cancelled and no run is active: a rerun
// of an older run would load its older release over what a newer run built.
// Rebase is also greyed out for a run already on the live release, where it
// would run the same nodes as Rerun. lastRunId is undefined while the latest
// run is being found and null for a schedule that never ran; status is null
// while the run is being read; driftState compares the run's release with the
// live release.
export function runActions({ run, lastRunId, liveRunExists, driftState }: {
  run: { run_id: string; status: RunStatus | null } | null;
  lastRunId: string | null | undefined;
  liveRunExists: boolean;
  driftState: DriftState;
}): { rerun: RunAction; rebase: RunAction } {
  const both = (reason: string | null) => ({
    rerun: { enabled: false, reason },
    rebase: { enabled: false, reason },
  });
  const each = (reason: (verb: string) => string) => ({
    rerun: { enabled: false, reason: reason('rerun') },
    rebase: { enabled: false, reason: reason('rebase') },
  });
  const capitalised = (verb: string) => verb[0].toUpperCase() + verb.slice(1);

  if (run === null) return both(lastRunId === null ? 'This schedule has not run yet' : null);
  if (liveRunExists) return both('A run is already active');
  if (run.status === null) return both(null);
  if (run.status === 'succeeded') return each((verb) => `Nothing to ${verb}: every node of this run succeeded`);
  if (run.status === 'skipped') return each((verb) => `Nothing to ${verb}: this run was skipped`);
  if (!isRerunnableStatus(run.status)) return both(null);
  if (run.run_id !== lastRunId) {
    return each((verb) => `A newer run has ended. ${capitalised(verb)} only the latest run`);
  }
  return {
    rerun: { enabled: true, reason: null },
    rebase: driftState === 'fresh'
      ? { enabled: false, reason: 'This run is already on the live release' }
      : { enabled: true, reason: null },
  };
}

// The classes of the graph card's badge: a past run takes its run's status
// colour, a live graph reads as current, anything else as pending.
export function graphBadgeClass(
  label: 'catalog' | 'past run' | 'live' | 'idle',
  pastRunStatus: string | null | undefined,
): string {
  if (label === 'past run') return `pill-sm ${pillClass(pastRunStatus).replace('pill', 'pill-sm')}`;
  return label === 'live' ? 'pill-sm pill-sm--current' : 'pill-sm pill-sm--pending';
}

export function formatStatusLabel(status: string | null | undefined): string {
  if (!status) return 'pending';
  return status.replace(/_/g, ' ');
}

export function formatDate(value: string | null | undefined): string {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}
