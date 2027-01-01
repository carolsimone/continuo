// The schedules, runs, tasks and attempts the mock of the ui's API serves.
// Every graph comes from the test fixtures, so the mock and the tests show the
// same cases. Times are relative to the moment the state is built, so a live
// run always reads as started a few minutes ago.
import type { GraphEdge, GraphNode, ScheduleGraph } from '../src/client/types';
import type {
  AttemptStage, AttemptStageState, AttemptStatus, NodeType, QueryListState, RunStatus, TaskStatus,
} from '../src/server/generated/vocabulary.gen';
import { ATTEMPT_STAGES, NODE_TYPE_RUNTIME, WORKER_CHECKS } from '../src/server/generated/vocabulary.gen';
import { isWatched } from '../src/client/worker-helpers';
import type { LiveCase } from './mock-live-numbers';
import { CODE_STARTS_AFTER_MS } from './mock-live-numbers';
import { buildQueries, type MockQuery } from './mock-queries';
import {
  DAILY_GRAPH,
  DORMANT_NODE_GRAPH,
  EXTERNAL_INTO_ONE_BOX_GRAPH,
  LARGE_GRAPH,
  ONE_BOX_GRAPH,
  TWO_SOURCES_INTO_ONE_BOX_GRAPH,
} from '../tests/client/fixtures/schedule-graphs';
import { edge, graphNode } from '../tests/client/fixtures/random-graph';

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const MIB = 1024 * 1024;

// The release every mock run executes on, which is the live release.
export const MOCK_RELEASE_ID = 'rel-mock-0014';

// The release after it, which its release check rejected.
export const MOCK_REJECTED_RELEASE_ID = 'rel-mock-0015';

// Where an attempt's time went, as run-controller works it out, what its main container used
// and how much memory it could use: the length of an unknown stage is 0, and what was not
// measured or told is null.
export interface MockTelemetry {
  stages: { stage: AttemptStage; state: AttemptStageState; milliseconds: number }[];
  whole_milliseconds: number;
  end_recorded_at: Date | null;
  main_container_started_at: Date | null;
  code_started_at: Date | null;
  runtime_exited_at: Date | null;
  pod_name: string;
  machine_name: string;
  cpu_time_milliseconds: number | null;
  memory_peak_bytes: number | null;
  memory_limit_bytes: number | null;
}

export interface MockAttempt {
  attempt: number;
  status: AttemptStatus;
  failure_class: string;
  failure_reason: string;
  dispatched_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  error_message: string;
  telemetry: MockTelemetry;
  // What became of the attempt's query list, and every query its pod told, in the order
  // they were sent, whether or not the list still holds them.
  query_list: QueryListState;
  queries: MockQuery[];
  // What the attempt does now, null when it does not run.
  live: LiveCase | null;
}

export interface MockTask {
  task_id: string;
  node_id: string;
  node_type: NodeType;
  // The schedule of the node, which is not the run's for a view the run builds again.
  schedule_name: string;
  status: TaskStatus;
  // Why the run builds the node, '' when it says nothing about it.
  plan_reason: string;
  // None for a node that never started, and for one a rerun or a rebase took over.
  attempts: MockAttempt[];
}

export interface MockRun {
  run_id: string;
  schedule_name: string;
  kind: 'cron' | 'rerun' | 'rebase';
  // The run a rerun or a rebase continues.
  source: MockRun | null;
  status: RunStatus;
  created_at: Date;
  completed_at: Date | null;
  // One task per node the run builds, in the order the work runs.
  tasks: MockTask[];
  // The edges between the run's nodes, in execution order.
  edges: GraphEdge[];
}

export interface MockSchedule {
  schedule_name: string;
  cron: string;
  cron_words: string;
  timezone: string;
  description: string;
  next_fire_at: Date | null;
  graph: ScheduleGraph;
  // Newest first; an active run, when there is one, comes first.
  runs: MockRun[];
}

// One worker's connection as execution-controller's WorkerQuery answers it.
// clockOffsetSeconds is null for a worker that has not reported one.
// MockCheck is the last result of one of a mock worker's checks; off marks a
// check the worker's settings switch off.
export interface MockCheck {
  check: string;
  passed: boolean;
  problem: string;
  checkedAt: Date | null;
  off?: boolean;
}

export interface MockWorker {
  tenantId: string;
  workerId: string;
  connected: boolean;
  connectedSince: Date;
  disconnectedSince: Date | null;
  fromAddress: string;
  version: string;
  clockOffsetSeconds: number | null;
  heldByInstance: string;
  takeovers: number;
  renewedAt: Date;
  ready: boolean;
  failedCheck: string;
  checks: MockCheck[];
}

// checksOf is the results of every check of the worker_check vocabulary,
// each passed at at, except those failing names with its problem.
function checksOf(at: Date, failing: Record<string, string> = {}): MockCheck[] {
  return WORKER_CHECKS.map((check) => {
    const watched = isWatched(check);
    const problem = failing[check] ?? '';
    return { check, passed: problem === '', problem, checkedAt: watched ? null : at };
  });
}

// withNetworkPolicyOff is checks with the network policy check off, as a
// worker whose install puts no Job network policy in its namespace reports it.
function withNetworkPolicyOff(checks: MockCheck[]): MockCheck[] {
  return checks.map((c) => c.check !== 'network_policy' ? c : {
    check: c.check, passed: false, checkedAt: null, off: true,
    problem: "switched off: the install puts no Job network policy in the worker's namespace (WORKER_JOB_NETWORK_POLICY is off), " +
      'so nothing limits what a Job pod reaches',
  });
}

export interface MockState {
  // The moment the state was built, which every mock time counts back from.
  builtAt: Date;
  schedules: MockSchedule[];
  runs: Map<string, MockRun>;
  workers: MockWorker[];
}

// The plan of one run: its status, how long ago it started and how long it
// took (null while it runs). One with a kind continues the run before it: the nodes that
// succeeded there succeeded here too, with no attempt. buildRun gives each other task its
// status from the plan:
// - succeeded: every task succeeded.
// - failed: the node halfway through the order failed, every node downstream
//   of it was skipped, and the rest succeeded.
// - cancelled: the first half of the order succeeded, the rest was cancelled.
// - running: the first 40% of the order succeeded, the next three are in work
//   and the rest wait. Of the three, the first runs on its second attempt after
//   one that ran out of memory and sends query after query, the second after one
//   whose machine was lost and waits for one long query, and the third waits for a
//   machine.
// Of the oldest run of a schedule that has several, continuo kept no more of each
// attempt than its start and its end. The query list of an attempt that ended more than
// a week ago was deleted, and the one of the attempt that ran out of memory never came.
interface RunPlan {
  status: 'succeeded' | 'failed' | 'cancelled' | 'running';
  ageMs: number;
  durationMs: number | null;
  kind?: 'rerun' | 'rebase';
}

// Runs that succeeded took 8 to 10 minutes, each its own.
const succeeded = (ageMs: number): RunPlan => ({
  status: 'succeeded', ageMs, durationMs: 8 * MINUTE + ((ageMs / HOUR) * 7_919) % (2 * MINUTE),
});
const failed = (ageMs: number): RunPlan => ({ status: 'failed', ageMs, durationMs: 5 * MINUTE });
const cancelled = (ageMs: number): RunPlan => ({ status: 'cancelled', ageMs, durationMs: 3 * MINUTE });
const live = (): RunPlan => ({ status: 'running', ageMs: 4 * MINUTE, durationMs: null });

// The nodes a run builds: every node of the graph but the unknown-external
// tables and the dormant nodes, in topological order with ties broken by id.
function builtOrder(graph: ScheduleGraph): { order: string[]; types: Map<string, NodeType>; edges: GraphEdge[] } {
  const built = graph.nodes.filter((n) => n.node_type !== 'unknown-external' && !n.dormant);
  const types = new Map(built.map((n) => [n.node_id, n.node_type as NodeType]));
  const edges = graph.edges.filter((e) => types.has(e.from_node_id) && types.has(e.to_node_id));
  const inDegree = new Map([...types.keys()].map((id) => [id, 0]));
  for (const e of edges) inDegree.set(e.to_node_id, inDegree.get(e.to_node_id)! + 1);
  const ready = [...inDegree].filter(([, d]) => d === 0).map(([id]) => id).sort();
  const order: string[] = [];
  while (ready.length > 0) {
    const id = ready.shift()!;
    order.push(id);
    for (const e of edges) {
      if (e.from_node_id !== id) continue;
      const left = inDegree.get(e.to_node_id)! - 1;
      inDegree.set(e.to_node_id, left);
      if (left === 0) {
        ready.push(e.to_node_id);
        ready.sort();
      }
    }
  }
  return { order, types, edges };
}

function downstreamOf(start: string, edges: GraphEdge[]): Set<string> {
  const found = new Set<string>();
  const queue = [start];
  while (queue.length > 0) {
    const id = queue.shift()!;
    for (const e of edges) {
      if (e.from_node_id === id && !found.has(e.to_node_id)) {
        found.add(e.to_node_id);
        queue.push(e.to_node_id);
      }
    }
  }
  return found;
}

// hashOf is a number that stays the same for a node, from which come the numbers of its
// attempts.
function hashOf(nodeId: string): number {
  let h = 0;
  for (const c of nodeId) h = (h * 31 + c.charCodeAt(0)) >>> 0;
  return h;
}

// How long an attempt of a node spends in each stage in one run, in milliseconds. A node's
// runtime takes between 20 and 140 seconds, split into its start, its queries and its work,
// and one node in nine waits for its lease. From run to run it takes up to a quarter less or
// more than that.
function stageLengths(nodeId: string, runId: string): Record<AttemptStage, number> {
  const h = hashOf(nodeId);
  const runtime = Math.round((20_000 + (h % 120_000)) * (0.75 + (hashOf(`${runId} ${nodeId}`) % 501) / 1_000));
  const runtimeStart = 2_500 + (h % 4_000);
  const warehouseTime = Math.floor((runtime - runtimeStart) * 0.8);
  return {
    continuo_lease_wait: h % 9 === 0 ? 12_000 + (h % 1_000) : 0,
    continuo_wait: 80 + (h % 90),
    kubernetes_wait: 300 + (h % 900),
    kubernetes_start: 2_000 + (h % 3_000),
    runtime_start: runtimeStart,
    warehouse_time: warehouseTime,
    runtime_work: runtime - runtimeStart - warehouseTime,
    runtime,
    continuo_end: 600 + (h % 900),
  };
}

// A node that sends 312 queries, more than a query list holds, and one on dbt v2, whose
// pod tells what it used but not how the time of its runtime splits up.
const MANY_QUERIES = 'finance.analytics.ltv_cac_by_channel_cohort';
const ON_DBT_V2 = 'marketing.analytics.channel_spend_summary';

// The image of a mock run's tasks. A Python node can name its image itself, and one does, with
// its whole reference.
const NAMES_ITS_IMAGE = 'project-py.analytics.py_daily_kpis';
export const imageTagOf = (nodeId: string): string =>
  nodeId === NAMES_ITS_IMAGE ? 'ghcr.io/acme/analytics-platform/py-daily-kpis:1.14.2' : 'mock-1';

// The memory the main container of a first attempt may use, and how long the mock's install
// keeps query lists.
const MEMORY_LIMIT_BYTES = 2048 * MIB;
const QUERY_LISTS_KEPT_MS = 7 * DAY;

// How one attempt goes: how it ended or, when it has not, the stage it is in now and what
// it does there when it runs, and the stages whose length nobody told, with the time those
// after the continuo lease wait took together.
interface AttemptCase {
  status: AttemptStatus;
  failure?: { class: string; reason: string; message: string };
  current?: AttemptStage;
  live?: LiveCase;
  unknown?: { stages: AttemptStage[]; milliseconds: number };
}

const OUT_OF_MEMORY: AttemptCase = {
  status: 'failed',
  failure: { class: 'resource', reason: 'oom_killed', message: 'container ran out of memory' },
};

const LOST_MACHINE: AttemptCase = {
  status: 'failed',
  failure: { class: 'infra', reason: 'node_lost', message: 'the machine of the pod is gone' },
  unknown: { stages: ['runtime', 'continuo_end'], milliseconds: 48_250 },
};
const NOTHING_KEPT = {
  stages: ['continuo_lease_wait', 'continuo_wait', 'kubernetes_wait', 'kubernetes_start'] as AttemptStage[],
  milliseconds: 4_900,
};

// The stages of a runtime that is split. The split comes with the end of an attempt:
// the runtime of one that goes on, or of which not every stage is known, is one stage.
const SPLIT_RUNTIME: AttemptStage[] = ['runtime_start', 'warehouse_time', 'runtime_work'];

// usesOf is what the main container of a node uses: a Python node works in it, and dbt
// lets the warehouse work.
function usesOf(nodeId: string, nodeType: NodeType, lengths: Record<AttemptStage, number>, how: AttemptCase) {
  const python = NODE_TYPE_RUNTIME[nodeType] === 'python';
  return {
    cpu_time_milliseconds: Math.round(0.9 * lengths.runtime_start + (python ? 1.4 : 0.5) * lengths.runtime_work),
    memory_peak_bytes: how === OUT_OF_MEMORY ? MEMORY_LIMIT_BYTES : ((python ? 700 : 160) + (hashOf(nodeId) % 400)) * MIB,
  };
}

// buildAttempt gives one attempt of a node in a run its times: readyAt is when its task was
// ready to be dispatched, or, for a later attempt, when the one before it ended. memoryKills
// is how many attempts before it were killed for their memory: each doubles its memory limit.
function buildAttempt(
  runId: string, nodeId: string, nodeType: NodeType, attempt: number, memoryKills: number, readyAt: number, now: number, how: AttemptCase,
): MockAttempt {
  const lengths = stageLengths(nodeId, runId);
  const split = !how.current && !how.unknown && nodeId !== ON_DBT_V2;
  const runtime = split ? SPLIT_RUNTIME : (['runtime'] as AttemptStage[]);
  const own = ATTEMPT_STAGES.filter((stage) => {
    if (stage === 'continuo_lease_wait') return attempt === 0;
    return runtime.includes(stage) || !(stage === 'runtime' || SPLIT_RUNTIME.includes(stage));
  });
  const reached = how.current ? own.slice(0, own.indexOf(how.current) + 1) : own;
  const unknown = (stage: AttemptStage) => how.unknown?.stages.includes(stage) ?? false;
  const lengthOf = (stage: AttemptStage) => (unknown(stage) ? 0 : lengths[stage]);
  const until = (stage: AttemptStage) =>
    own.slice(0, own.indexOf(stage)).reduce((sum, s) => sum + lengthOf(s), readyAt + (unknown('continuo_wait') ? how.unknown!.milliseconds : 0));

  const stages = reached.map((stage) => {
    if (unknown(stage)) return { stage, state: 'unknown' as const, milliseconds: 0 };
    if (stage === how.current) return { stage, state: 'current' as const, milliseconds: now - until(stage) };
    return { stage, state: 'ended' as const, milliseconds: lengths[stage] };
  });
  const ran = reached.includes(runtime[0]);
  const ended = ran && !how.current && !unknown(runtime[0]);
  // run-controller names a pod once it has a machine.
  const hasMachine = reached.includes('kubernetes_start') && !unknown('kubernetes_wait');
  const finishedAt = ended ? until('continuo_end') : null;
  const measured = ended && !how.unknown;
  const whole = stages.reduce((sum, s) => sum + s.milliseconds, how.unknown?.milliseconds ?? 0);
  const startedAt = ran ? until(runtime[0]) : null;
  const queries = split ? buildQueries(
    { id: nodeId, type: nodeType, rows: 1_000 + (hashOf(nodeId) % 1_500_000), oneForEachPartition: nodeId === MANY_QUERIES },
    lengths,
    how.failure?.reason === 'exit_code',
  ) : [];
  return {
    attempt,
    status: how.status,
    failure_class: how.failure?.class ?? '',
    failure_reason: how.failure?.reason ?? '',
    dispatched_at: new Date(readyAt + (attempt === 0 ? lengthOf('continuo_lease_wait') : 0)),
    started_at: startedAt === null ? null : new Date(startedAt),
    finished_at: finishedAt === null ? null : new Date(finishedAt),
    error_message: how.failure?.message ?? '',
    telemetry: {
      stages,
      whole_milliseconds: whole,
      end_recorded_at: how.current ? null : new Date(readyAt + whole),
      main_container_started_at: startedAt === null || unknown('kubernetes_wait') ? null : new Date(startedAt),
      code_started_at: startedAt === null ? null : codeStartOf(startedAt, split ? { lengths, queries } : null, how.live ? now : null),
      runtime_exited_at: measured ? new Date(finishedAt!) : null,
      pod_name: hasMachine ? `${jobName(nodeId)}-${attempt + 1}-x7k2m` : '',
      machine_name: hasMachine ? `worker-${1 + (lengths.runtime % 3)}` : '',
      ...(measured ? usesOf(nodeId, nodeType, lengths, how) : { cpu_time_milliseconds: null, memory_peak_bytes: null }),
      // The worker tells the limit once it has created the attempt's Job.
      memory_limit_bytes: reached.includes('kubernetes_wait') && !unknown('continuo_wait') ? MEMORY_LIMIT_BYTES * 2 ** memoryKills : null,
    },
    query_list: queryListOf(how, split, finishedAt, now),
    queries,
    live: how.live ?? null,
  };
}

// codeStartOf is when the code of an attempt started whose main container started at startedAt,
// null when run-controller does not know it: nobody told how its runtime splits, or it runs and
// its code had not started at now.
function codeStartOf(
  startedAt: number, ended: { lengths: Record<AttemptStage, number>; queries: MockQuery[] } | null, now: number | null,
): Date | null {
  if (ended) {
    const waited = ended.queries.filter((q) => q.before_code_start).reduce((sum, q) => sum + q.milliseconds, 0);
    return new Date(startedAt + ended.lengths.runtime_start + waited);
  }
  return now !== null && startedAt + CODE_STARTS_AFTER_MS <= now ? new Date(startedAt + CODE_STARTS_AFTER_MS) : null;
}

// queryListOf is what became of the query list of an attempt.
function queryListOf(how: AttemptCase, split: boolean, finishedAt: number | null, now: number): QueryListState {
  if (how.current) return 'not_ended';
  if (!split || finishedAt === null) return 'no_breakdown';
  if (how === OUT_OF_MEMORY) return 'lost';
  return finishedAt < now - QUERY_LISTS_KEPT_MS ? 'deleted' : 'listed';
}

// jobName is the name of a node's Jobs, which their pods' names start with.
export const jobName = (nodeId: string) => nodeId.replace(/[._]/g, '-').toLowerCase();

const endOf = (a: MockAttempt) =>
  a.dispatched_at.getTime() + a.telemetry.whole_milliseconds
  - (a.telemetry.stages.find((s) => s.stage === 'continuo_lease_wait')?.milliseconds ?? 0);

// A UUID that names one schedule's run, or one task of it: run-controller's ids
// are UUIDs, and the mock's look the same.
function mockUuid(kind: 'run' | 'task', scheduleIndex: number, runNumber: number, taskIndex = 0): string {
  const pad = (n: number, width: number) => String(n).padStart(width, '0');
  return `${kind === 'run' ? 'a0' : 'b0'}${pad(scheduleIndex, 6)}-${pad(runNumber, 4)}-4000-8000-${pad(taskIndex, 12)}`;
}

function buildRun(
  spec: ScheduleSpec, scheduleIndex: number, runNumber: number, graph: ScheduleGraph, plan: RunPlan, before: MockRun | null, now: number,
): MockRun {
  const { order, types, edges } = builtOrder(graph);
  const oldest = before === null && spec.plans.length > 1;
  const source = plan.kind ? before : null;
  const inherited = new Set(source?.tasks.filter((t) => t.status === 'succeeded').map((t) => t.node_id));
  const runId = mockUuid('run', scheduleIndex, runNumber);
  const created = new Date(now - plan.ageMs);
  const half = Math.floor(order.length / 2);
  const failing = plan.status === 'failed' ? order[half] : undefined;
  const skipped = failing ? downstreamOf(failing, edges) : new Set<string>();
  const liveDone = Math.floor(order.length * 0.4);

  const buildTask = (nodeId: string, i: number): MockTask => {
    const nodeType = types.get(nodeId) ?? 'dbt-model';
    let status: TaskStatus;
    if (inherited.has(nodeId)) status = 'succeeded';
    else if (plan.status === 'running') status = i < liveDone ? 'succeeded' : i < liveDone + 2 ? 'running' : i === liveDone + 2 ? 'queued' : 'pending';
    else if (plan.status === 'cancelled') status = i < half ? 'succeeded' : 'cancelled';
    else if (nodeId === failing) status = 'failed';
    else status = skipped.has(nodeId) ? 'skipped' : 'succeeded';

    const attempts: MockAttempt[] = [];
    const next = (how: AttemptCase) => {
      const last = attempts[attempts.length - 1];
      const readyAt = last ? endOf(last) : created.getTime() + i * 5_000;
      const memoryKills = attempts.filter((a) => a.failure_reason === 'oom_killed').length;
      attempts.push(buildAttempt(runId, nodeId, nodeType, attempts.length, memoryKills, readyAt, now, how));
    };
    if (status === 'succeeded' && !inherited.has(nodeId)) {
      next({ status: 'succeeded', unknown: oldest ? NOTHING_KEPT : undefined });
    } else if (status === 'failed') {
      next({
        status: 'failed',
        failure: {
          class: 'task', reason: 'exit_code',
          message: `Database Error in model ${nodeId.split('.')[2]}: relation "analytics.missing_input" does not exist`,
        },
        unknown: oldest ? NOTHING_KEPT : undefined,
      });
    } else if (status === 'running') {
      next(i === liveDone ? OUT_OF_MEMORY : LOST_MACHINE);
      next({ status: 'running', current: 'runtime', live: i === liveDone ? 'query after query' : 'one long query' });
    } else if (status === 'queued') {
      next({ status: 'queued', current: 'kubernetes_wait' });
    }
    return {
      task_id: mockUuid('task', scheduleIndex, runNumber, i),
      node_id: nodeId,
      node_type: nodeType,
      schedule_name: spec.name,
      status,
      plan_reason: '',
      attempts,
    };
  };
  const tasks = order.map(buildTask);
  const { rebuilt } = spec;
  if (rebuilt) tasks.push({ ...buildTask(rebuilt.view, order.length), schedule_name: rebuilt.schedule, plan_reason: rebuilt.reason });

  return {
    run_id: runId,
    schedule_name: spec.name,
    kind: plan.kind ?? 'cron',
    source,
    status: plan.status,
    created_at: created,
    completed_at: plan.durationMs === null ? null : new Date(created.getTime() + plan.durationMs),
    tasks,
    edges,
  };
}

// The graph with each node that belongs to a schedule put in this one.
function ownedBy(scheduleName: string, graph: ScheduleGraph): ScheduleGraph {
  const own = (n: GraphNode): GraphNode =>
    n.dormant || n.node_type === 'unknown-external' ? { ...n, schedule_name: '' } : { ...n, schedule_name: scheduleName };
  return { nodes: graph.nodes.map(own), edges: graph.edges, promotion_seq: 14 };
}

interface ScheduleSpec {
  name: string;
  cron: string;
  cron_words: string;
  timezone: string;
  description: string;
  graph: ScheduleGraph;
  // The view of another schedule that every run builds again, as it creates the table of the
  // view again.
  rebuilt?: { view: string; schedule: string; reason: string };
  // Newest first.
  plans: RunPlan[];
}

// A schedule with no cron that never ran: its runs list, its cron and its last
// run are the empty answers. The runs of billing build one of its views again.
const AD_HOC_GRAPH: ScheduleGraph = {
  nodes: [graphNode('exports.analytics.partner_export'), graphNode('exports.analytics.partner_export_checks')],
  edges: [edge('exports.analytics.partner_export', 'exports.analytics.partner_export_checks')],
};

const SPECS: ScheduleSpec[] = [
  {
    name: 'daily', cron: '0 6 * * *', cron_words: 'At 06:00', timezone: 'Europe/Berlin',
    description: "Dev's daily schedule: past runs, one failed and one cancelled",
    graph: DAILY_GRAPH,
    plans: Array.from({ length: 12 }, (_, k) =>
      k === 3 ? failed((k + 1) * DAY) : k === 7 ? cancelled((k + 1) * DAY) : succeeded((k + 1) * DAY)),
  },
  {
    name: 'hourly', cron: '0 * * * *', cron_words: 'At minute 0', timezone: 'UTC',
    description: 'A live run, two tasks on their second attempt',
    graph: DAILY_GRAPH,
    plans: [live(), succeeded(HOUR), succeeded(2 * HOUR), failed(3 * HOUR)],
  },
  {
    name: 'crm', cron: '30 5 * * *', cron_words: 'At 05:30', timezone: 'Europe/Berlin',
    description: 'An unknown-external table feeding two nodes of one box',
    graph: EXTERNAL_INTO_ONE_BOX_GRAPH,
    plans: [succeeded(DAY), succeeded(2 * DAY)],
  },
  {
    name: 'sources', cron: '45 5 * * *', cron_words: 'At 05:45', timezone: 'Europe/Berlin',
    description: 'Two unknown-external tables, each feeding its own node of one box',
    graph: TWO_SOURCES_INTO_ONE_BOX_GRAPH,
    plans: [succeeded(DAY)],
  },
  {
    name: 'orders', cron: '0 3 * * 1', cron_words: 'At 03:00, only on Monday', timezone: 'Europe/Berlin',
    description: 'Two dormant upstreams, one that never ran',
    graph: DORMANT_NODE_GRAPH,
    plans: [succeeded(2 * DAY)],
  },
  {
    name: 'billing', cron: '15 * * * *', cron_words: 'At minute 15', timezone: 'UTC',
    description: 'A graph of one box, with more than 30 past runs. Two of its failed runs were finished later',
    graph: ONE_BOX_GRAPH,
    rebuilt: { view: 'exports.analytics.partner_export', schedule: 'ad-hoc', reason: 'rebuild: dropped by the load of analytics.seed_plans' },
    plans: Array.from({ length: 34 }, (_, k): RunPlan[] => {
      const hours = k + 1;
      if (k % 9 !== 4) return [succeeded(hours * HOUR)];
      const first = failed(hours * HOUR);
      if (k === 4) return [{ ...succeeded((hours - 0.5) * HOUR), kind: 'rerun' }, first];
      if (k === 13) return [{ ...succeeded((hours - 0.6) * HOUR), kind: 'rebase' }, { ...failed((hours - 0.3) * HOUR), kind: 'rerun' }, first];
      return [first];
    }).flat(),
  },
  {
    name: 'large', cron: '0 2 * * *', cron_words: 'At 02:00', timezone: 'Europe/Berlin',
    description: '500 nodes across eight projects',
    graph: LARGE_GRAPH,
    plans: [succeeded(DAY)],
  },
  {
    name: 'ad-hoc', cron: '', cron_words: '', timezone: '', description: '',
    graph: AD_HOC_GRAPH,
    plans: [],
  },
];

export function buildMockState(now: number = Date.now()): MockState {
  const runs = new Map<string, MockRun>();
  const schedules = SPECS.map((spec, scheduleIndex): MockSchedule => {
    const graph = ownedBy(spec.name, spec.graph);
    const scheduleRuns: MockRun[] = [];
    for (const plan of [...spec.plans].reverse()) {
      const run = buildRun(spec, scheduleIndex, scheduleRuns.length + 1, graph, plan, scheduleRuns[0] ?? null, now);
      runs.set(run.run_id, run);
      scheduleRuns.unshift(run);
    }
    return {
      schedule_name: spec.name,
      cron: spec.cron,
      cron_words: spec.cron_words,
      timezone: spec.timezone,
      description: spec.description,
      next_fire_at: spec.cron ? new Date(Math.ceil(now / HOUR) * HOUR) : null,
      graph,
      runs: scheduleRuns,
    };
  });
  return { builtAt: new Date(now), schedules, runs, workers: buildWorkers(now) };
}

// The three cases of the workers page: a connected worker whose clock is a
// little ahead; one whose connection closed 40 minutes ago, before it reported
// a clock offset; and one whose lease ran out without its instance seeing the
// connection close, with a clock 12.3 s behind and one takeover.
function buildWorkers(now: number): MockWorker[] {
  return [
    {
      tenantId: 'acme', workerId: 'analytics', connected: true,
      connectedSince: new Date(now - 3 * HOUR), disconnectedSince: null,
      fromAddress: '10.20.0.7:41234', version: '0.27.0', clockOffsetSeconds: 0.4,
      heldByInstance: 'execution-controller-0', takeovers: 0, renewedAt: new Date(now - 5_000),
      ready: true, failedCheck: '', checks: checksOf(new Date(now - 2 * HOUR)),
    },
    {
      tenantId: 'acme', workerId: 'reporting', connected: true,
      connectedSince: new Date(now - 4 * MINUTE), disconnectedSince: null,
      fromAddress: '10.20.0.8:41301', version: '0.27.0', clockOffsetSeconds: -0.2,
      heldByInstance: 'execution-controller-1', takeovers: 0, renewedAt: new Date(now - 7_000),
      ready: false, failedCheck: 'warehouse', checks: checksOf(new Date(now - 30_000), {
        warehouse: 'the login of crm (warehouse_verify) cannot build a table in candidate schema _candidate_worker_reporting that reads ' +
          'the table the login of crm (warehouse) built there, so the logins do not share the candidate schemas ' +
          '(the grant of deploy/WAREHOUSE-LOGINS.md): permission denied for schema _candidate_worker_reporting',
      }),
    },
    {
      tenantId: 'acme', workerId: 'finance', connected: false,
      connectedSince: new Date(now - DAY), disconnectedSince: new Date(now - 40 * MINUTE),
      fromAddress: '10.20.0.9:50112', version: '0.26.1', clockOffsetSeconds: null,
      heldByInstance: '', takeovers: 0, renewedAt: new Date(now - 40 * MINUTE),
      ready: true, failedCheck: '', checks: withNetworkPolicyOff(checksOf(new Date(now - DAY))),
    },
    {
      tenantId: 'globex', workerId: 'warehouse', connected: false,
      connectedSince: new Date(now - 2 * HOUR), disconnectedSince: null,
      fromAddress: '172.16.4.2:39001', version: '', clockOffsetSeconds: -12.3,
      heldByInstance: '', takeovers: 1, renewedAt: new Date(now - 3 * MINUTE),
      ready: false, failedCheck: 'clock', checks: [],
    },
  ];
}

// Every node continuo builds across the schedules (every node but the
// unknown-external tables), by node id.
export function allNodes(state: MockState): Map<string, { node_type: string; dormant: boolean }> {
  const nodes = new Map<string, { node_type: string; dormant: boolean }>();
  for (const s of state.schedules) {
    for (const n of s.graph.nodes) {
      if (n.node_type !== 'unknown-external') nodes.set(n.node_id, { node_type: n.node_type, dormant: n.dormant });
    }
  }
  return nodes;
}
