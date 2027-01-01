// A fake of the services the ui server calls: run-controller's RunService,
// agent-remediation's RemediationFixes, catalog's CatalogQuery and
// execution-controller's WorkerQuery over gRPC,
// and release-controller over HTTP (mock-release-controller.ts).
// It answers from the mock state (mock-scenarios.ts) in the messages the real
// services send, so the ui server runs unchanged against it and the page gets
// the answers the real server builds. They answer the reads of every
// dashboard tab, the schedule page, the node page, the release page and the
// workers page; every
// other method answers UNIMPLEMENTED and is logged.
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'node:path';
import type { GraphEdge } from '../src/client/types';
import { ATTEMPT_STAGES, type AttemptStage } from '../src/server/generated/vocabulary.gen';
import {
  allNodes, imageTagOf, jobName, MOCK_RELEASE_ID, type MockAttempt, type MockRun, type MockSchedule, type MockState, type MockTask,
} from './mock-scenarios';
import { liveNumbersAt } from './mock-live-numbers';
import { slowest, totalsOf } from './mock-queries';
import { startMockReleaseController } from './mock-release-controller';

type Handler = grpc.handleUnaryCall<any, any>;

// The promotion of the release every mock run executes on.
const PROMOTION_SEQ = 14;

function loadService(protoFile: string, ...name: string[]): grpc.ServiceDefinition {
  const definition = protoLoader.loadSync(path.join(process.cwd(), 'proto', protoFile), {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [path.join(process.cwd(), 'proto')],
  });
  let node: any = grpc.loadPackageDefinition(definition);
  for (const part of name) node = node[part];
  return node.service;
}

// A protobuf Timestamp; null leaves the field unset.
function timestamp(date: Date | null | undefined): { seconds: string; nanos: number } | null {
  if (!date) return null;
  return { seconds: String(Math.floor(date.getTime() / 1000)), nanos: date.getUTCMilliseconds() * 1_000_000 };
}

// A time of a node as run-controller writes it: RFC3339 in UTC, to the second, or "" for
// none.
function rfc3339(date: Date | null | undefined): string {
  return date ? date.toISOString().replace(/\.\d{3}Z$/, 'Z') : '';
}

function splitNodeId(nodeId: string): { project_name: string; schema_name: string; table_name: string } {
  const [project_name, schema_name, ...table] = nodeId.split('.');
  return { project_name, schema_name, table_name: table.join('.') };
}

// run-controller sends an edge in dependency direction, the dependent node
// first; the mock state keeps edges in execution order.
function dependencyEdges(edges: GraphEdge[]): { from_node_id: string; to_node_id: string }[] {
  return edges.map((e) => ({ from_node_id: e.to_node_id, to_node_id: e.from_node_id }));
}

function page<T>(items: T[], pageSize: number, pageOffset: number, defaultSize: number): T[] {
  const size = pageSize > 0 ? pageSize : defaultSize;
  return items.slice(pageOffset, pageOffset + size);
}

// The tasks of one node across every mock run, newest run first.
function tasksOfNode(state: MockState, nodeId: string): { run: MockRun; task: MockTask }[] {
  return [...state.runs.values()]
    .sort((a, b) => b.created_at.getTime() - a.created_at.getTime())
    .flatMap((run) => run.tasks.filter((t) => t.node_id === nodeId).map((task) => ({ run, task })));
}

// The median of what is told of some attempts, null when nothing is. A number nobody told of
// an attempt takes no place in it.
function medianOf(told: (number | null | undefined)[]): { value: number; runs: number } | null {
  const values = told.filter((v) => typeof v === 'number').sort((a, b) => a - b);
  if (values.length === 0) return null;
  const middle = values.length / 2;
  return { value: Math.round((values[Math.ceil(middle) - 1] + values[Math.floor(middle)]) / 2), runs: values.length };
}

// Whether an attempt of the task succeeded: a task a rerun or a rebase took over has none.
const hasSucceededAttempt = (t: MockTask) => t.status === 'succeeded' && t.attempts.length > 0;

// The attempt of a task that succeeded, which is its last one.
const succeededAttemptOf = (t: MockTask) => t.attempts[t.attempts.length - 1].telemetry;

// The medians of a node's last 10 tasks that succeeded, given all its tasks, the newest
// first.
function mediansOf(tasks: MockTask[]) {
  const attempts = tasks.filter(hasSucceededAttempt).slice(0, 10).map(succeededAttemptOf);
  const endedIn = (t: MockAttempt['telemetry'], stage: AttemptStage) =>
    t.stages.find((s) => s.stage === stage && s.state === 'ended')?.milliseconds;
  return {
    runs: attempts.length,
    stages: ATTEMPT_STAGES.flatMap((stage) => {
      const milliseconds = medianOf(attempts.map((t) => endedIn(t, stage)));
      return milliseconds ? [{ stage, milliseconds }] : [];
    }),
    whole_milliseconds: medianOf(attempts.map((t) => (endedIn(t, 'continuo_lease_wait') === undefined ? null : t.whole_milliseconds))),
    cpu_time_milliseconds: medianOf(attempts.map((t) => t.cpu_time_milliseconds)),
    memory_peak_bytes: medianOf(attempts.map((t) => t.memory_peak_bytes)),
  };
}

// What each system spent of the given attempts, added up: a run-controller NodeTime. It is
// null when there is no attempt.
function nodeTimeOf(attempts: MockAttempt['telemetry'][]) {
  if (attempts.length === 0) return null;
  const stages = attempts.flatMap((t) => t.stages);
  const sumOf = (of: MockAttempt['telemetry']['stages']) => {
    const known = of.filter((s) => s.state !== 'unknown');
    return known.length === 0 ? null : known.reduce((sum, s) => sum + s.milliseconds, 0);
  };
  const isUnknown = (named: (stage: AttemptStage) => boolean) => stages.some((s) => s.state === 'unknown' && named(s.stage));
  const system = (prefix: string) => ({
    milliseconds: sumOf(stages.filter((s) => s.stage.startsWith(prefix))),
    // An unknown runtime can hold warehouse time too.
    unknown: isUnknown((stage) => stage.startsWith(prefix) || (prefix === 'warehouse_' && stage === 'runtime')),
  });
  const whole = attempts.reduce((sum, t) => sum + t.whole_milliseconds, 0);
  return {
    whole_milliseconds: whole,
    continuo: system('continuo_'),
    kubernetes: system('kubernetes_'),
    runtime: { ...system('runtime_'), unknown: isUnknown((stage) => stage.startsWith('runtime')) },
    warehouse: system('warehouse_'),
    no_breakdown_milliseconds: sumOf(stages.filter((s) => s.stage === 'runtime')),
    unknown_milliseconds: whole - (sumOf(stages) ?? 0),
    whole_incomplete: isUnknown((stage) => stage === 'continuo_lease_wait') || attempts.some((t) => t.end_recorded_at === null),
  };
}

// The tasks of the schedule in a run of it: those of its own nodes and of the seeds they read.
const ownTasks = (run: MockRun) => run.tasks.filter((t) => t.schedule_name === run.schedule_name || t.node_type === 'dbt-seed');

const gotToItsEnd = (run: MockRun) => ownTasks(run).every((t) => t.status === 'succeeded');

// The runs a run continues, the oldest first, and the run itself.
const withEarlier = (run: MockRun): MockRun[] => [...(run.source ? withEarlier(run.source) : []), run];

// The times a schedule got to its end, the newest first, each as the runs it took.
function timesToTheEnd(runs: MockRun[]): MockRun[][] {
  return runs.filter((r) => !isActive(r)).map(withEarlier).filter((time) => time.findIndex(gotToItsEnd) === time.length - 1);
}

// The medians of one node, given its tasks with an attempt that succeeded, the newest first: a
// run-controller NodeSystemMedians.
function nodeSystemMediansOf(tasks: MockTask[]) {
  const times = tasks.map((t) => nodeTimeOf([succeededAttemptOf(t)])!);
  const medianOfSystem = (system: 'continuo' | 'kubernetes' | 'runtime' | 'warehouse') =>
    medianOf(times.map((t) => (t[system].unknown ? null : t[system].milliseconds)));
  return {
    ...splitNodeId(tasks[0].node_id),
    node_type: tasks[0].node_type,
    runs: times.length,
    whole_milliseconds: medianOf(times.map((t) => (t.whole_incomplete ? null : t.whole_milliseconds))),
    continuo_milliseconds: medianOfSystem('continuo'),
    kubernetes_milliseconds: medianOfSystem('kubernetes'),
    runtime_milliseconds: medianOfSystem('runtime'),
    warehouse_milliseconds: medianOfSystem('warehouse'),
    no_breakdown_milliseconds: medianOf(times.map((t) => t.no_breakdown_milliseconds)),
  };
}

// One attempt of a task, as both a run's attempts and a node's history send it.
function taskAttempt(task: MockTask, a: MockAttempt) {
  return {
    task_id: task.task_id,
    attempt: a.attempt,
    job_name: jobName(task.node_id),
    status: a.status,
    failure_class: a.failure_class,
    failure_reason: a.failure_reason,
    exit_code: a.failure_reason === 'exit_code' ? 1 : 0,
    dispatched_at: timestamp(a.dispatched_at),
    queued_at: timestamp(a.dispatched_at),
    started_at: timestamp(a.started_at),
    finished_at: timestamp(a.finished_at),
    execution_seconds: a.started_at && a.finished_at ? (a.finished_at.getTime() - a.started_at.getTime()) / 1000 : 0,
    error_message: a.error_message,
    log_s3_key: '',
    run_results_uri: '',
    dependents_check: null,
    telemetry: {
      ...a.telemetry,
      end_recorded_at: timestamp(a.telemetry.end_recorded_at),
      main_container_started_at: timestamp(a.telemetry.main_container_started_at),
      code_started_at: timestamp(a.telemetry.code_started_at),
      runtime_exited_at: timestamp(a.telemetry.runtime_exited_at),
      query_totals: totalsOf(a.queries),
    },
  };
}

const builtNodes = (s: MockSchedule) => s.graph.nodes.filter((n) => n.node_type !== 'unknown-external' && !n.dormant);
const isActive = (run: MockRun) => run.completed_at === null;

function attemptOf(state: MockState, taskId: string, attempt: number): MockAttempt | undefined {
  const tasks = [...state.runs.values()].flatMap((run) => run.tasks);
  return tasks.find((t) => t.task_id === taskId)?.attempts[attempt];
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// Answers an id run-controller would refuse, which is no UUID, with the error it sends;
// returns true when it answered.
function refuseNoUuid(field: string, id: string, callback: grpc.sendUnaryData<any>): boolean {
  if (UUID.test(id)) return false;
  callback({ code: grpc.status.INVALID_ARGUMENT, details: `${field} must be a UUID` });
  return true;
}

// Answers a run id run-controller would refuse, or one of no run, with the
// error run-controller sends; returns true when it answered.
function refuseRunId(runId: string, callback: grpc.sendUnaryData<any>, notFound: boolean, state: MockState): boolean {
  if (refuseNoUuid('run_id', runId, callback)) return true;
  if (notFound && !state.runs.has(runId)) {
    callback({ code: grpc.status.NOT_FOUND, details: 'run not found' });
    return true;
  }
  return false;
}

function runServiceHandlers(state: MockState): Record<string, Handler> {
  const toRun = (run: MockRun) => ({
    run_id: run.run_id,
    schedule_name: run.schedule_name,
    kind: run.kind,
    operation: 'run',
    status: run.status,
    failure_reason: '',
    release_id: MOCK_RELEASE_ID,
    promotion_seq: String(PROMOTION_SEQ),
    initiated_by: '',
    created_at: timestamp(run.created_at),
    started_at: timestamp(run.created_at),
    completed_at: timestamp(run.completed_at),
    last_progress_at: timestamp(run.completed_at ?? new Date()),
    cancelled_at: run.status === 'cancelled' ? timestamp(run.completed_at) : null,
    cancelled_by: run.status === 'cancelled' ? 'dev@localhost' : '',
    cancellation_reason: run.status === 'cancelled' ? 'Stopped from the mock' : '',
  });

  const toRunSummary = (run: MockRun) => ({
    run_id: run.run_id,
    schedule_name: run.schedule_name,
    status: run.status,
    created_at: run.created_at.toISOString(),
    completed_at: run.completed_at?.toISOString() ?? '',
    failure_reason: '',
    kind: run.kind,
    release_id: MOCK_RELEASE_ID,
  });

  return {
    ListSchedules: (_call, callback) => {
      callback(null, {
        schedules: state.schedules.map((s) => {
          const last = s.runs[0];
          return {
            schedule_name: s.schedule_name,
            cron: s.cron,
            description: s.description,
            timezone: s.timezone,
            has_active_run: last ? isActive(last) : false,
            last_run_at: timestamp(last?.created_at),
            last_run_status: last?.status ?? '',
            last_run_id: last?.run_id ?? '',
            paused: false,
            next_fire_at: timestamp(s.next_fire_at),
            version: s.cron ? '3' : '0',
            updated_by: s.cron ? 'dev@localhost' : '',
            updated_at: s.cron ? timestamp(new Date(Date.now() - 30 * 24 * 3600 * 1000)) : null,
            model_count: builtNodes(s).length,
            cron_words: s.cron_words,
          };
        }),
      });
    },

    GetScheduleGraph: (call, callback) => {
      if (!call.request.schedule_name) {
        return callback({ code: grpc.status.INVALID_ARGUMENT, details: 'schedule_name is required' });
      }
      const schedule = state.schedules.find((s) => s.schedule_name === call.request.schedule_name);
      if (!schedule) return callback(null, { nodes: [], edges: [], promotion_seq: '0' });
      callback(null, {
        nodes: schedule.graph.nodes.map((n) => ({
          ...splitNodeId(n.node_id),
          node_type: n.node_type,
          schedule_name: n.schedule_name,
          dormant: n.dormant,
          last_run_at: n.last_run_at ?? '',
        })),
        edges: dependencyEdges(schedule.graph.edges),
        promotion_seq: String(PROMOTION_SEQ),
      });
    },

    // A schedule's completed runs, newest first; a release's runs, which the
    // mock has none of.
    ListRuns: (call, callback) => {
      const { schedule_name, page_size, page_offset } = call.request;
      const schedule = state.schedules.find((s) => s.schedule_name === schedule_name);
      const completed = schedule ? schedule.runs.filter((r) => !isActive(r)) : [];
      callback(null, {
        runs: page(completed, page_size, page_offset, 50).map(toRunSummary),
        total_count: completed.length,
      });
    },

    GetSchedulePerformance: (call, callback) => {
      const { schedule_name, runs } = call.request;
      const schedule = state.schedules.find((s) => s.schedule_name === schedule_name);
      const last = timesToTheEnd(schedule?.runs ?? []).slice(0, runs || 14);
      // Each time gives a node one task: the latest with an attempt that succeeded.
      const tasksByNode = new Map<string, MockTask[]>();
      for (const time of last) {
        const latest = new Map(time.flatMap(ownTasks).filter(hasSucceededAttempt).map((t) => [t.node_id, t]));
        for (const [nodeId, task] of latest) tasksByNode.set(nodeId, [...(tasksByNode.get(nodeId) ?? []), task]);
      }
      // A mock run does not say when its last task ended, so the length of the run stands for
      // the length of the schedule.
      const lengthOf = (r: MockRun) => r.completed_at!.getTime() - r.created_at.getTime();
      callback(null, {
        runs: last.map((time) => ({
          run: toRunSummary(time.at(-1)!),
          earlier_runs: time.slice(0, -1).map(toRunSummary),
          length_milliseconds: time.reduce((sum, r) => sum + lengthOf(r), 0),
          node_time: nodeTimeOf(time.flatMap(ownTasks).flatMap((t) => t.attempts.map((a) => a.telemetry))),
        })),
        nodes: [...tasksByNode.values()].map(nodeSystemMediansOf)
          .sort((a, b) => (b.whole_milliseconds?.value ?? -1) - (a.whole_milliseconds?.value ?? -1)),
      });
    },

    GetRun: (call, callback) => {
      if (refuseRunId(call.request.run_id, callback, true, state)) return;
      callback(null, { run: toRun(state.runs.get(call.request.run_id)!) });
    },

    GetRunGraph: (call, callback) => {
      if (refuseRunId(call.request.run_id, callback, false, state)) return;
      const run = state.runs.get(call.request.run_id);
      callback(null, {
        nodes: (run?.tasks ?? []).map((t) => ({
          ...splitNodeId(t.node_id),
          schedule_name: t.schedule_name,
          node_type: t.node_type,
          status: t.status,
          task_id: t.task_id,
          wait_reason: '',
          waiting_on_run_id: '',
          waiting_since: '',
          operation: 'run',
          plan_reason: t.plan_reason,
        })),
        edges: dependencyEdges(run?.edges ?? []),
        run_promotion_seq: String(run ? PROMOTION_SEQ : 0),
        latest_promotion_seq: String(PROMOTION_SEQ),
      });
    },

    // A run's tasks; a run that does not exist has none.
    ListTasks: (call, callback) => {
      if (refuseRunId(call.request.run_id, callback, false, state)) return;
      const run = state.runs.get(call.request.run_id);
      const { status } = call.request;
      const tasks = (run?.tasks ?? []).filter((t) => !status || t.status === status);
      callback(null, {
        tasks: page(tasks, call.request.page_size, call.request.page_offset, 200).map((t) => ({
          task_id: t.task_id,
          run_id: run!.run_id,
          created_at: timestamp(run!.created_at),
          ...splitNodeId(t.node_id),
          job_name: jobName(t.node_id),
          status: t.status,
          attempt: Math.max(0, t.attempts.length - 1),
          max_retries: 2,
          cancelled_at: t.status === 'cancelled' ? timestamp(run!.completed_at) : null,
          cancelled_by: t.status === 'cancelled' ? 'dev@localhost' : '',
          wait_reason: '',
          waiting_on_run_id: '',
          waiting_since: null,
          operation: 'run',
          plan_reason: t.plan_reason,
        })),
        total_count: tasks.length,
      });
    },

    // A run's attempts in (task_id, attempt) order, or one task's.
    ListRunAttempts: (call, callback) => {
      if (refuseRunId(call.request.run_id, callback, false, state)) return;
      const run = state.runs.get(call.request.run_id);
      const attempts = (run?.tasks ?? [])
        .filter((t) => !call.request.task_id || t.task_id === call.request.task_id)
        .flatMap((t) => t.attempts.map((a) => ({ task: t, attempt: a })));
      callback(null, {
        attempts: page(attempts, call.request.page_size, call.request.page_offset, 200)
          .map(({ task, attempt }) => taskAttempt(task, attempt)),
        total_count: attempts.length,
      });
    },

    // The queries of one attempt: the slowest of them while its list is there, and what
    // the queries of each kind took together.
    ListAttemptQueries: (call, callback) => {
      const { task_id, attempt } = call.request;
      if (refuseNoUuid('task_id', task_id, callback)) return;
      const found = attemptOf(state, task_id, attempt);
      if (!found) return callback({ code: grpc.status.NOT_FOUND, details: `attempt ${attempt} of task ${task_id} not found` });
      callback(null, {
        state: found.query_list,
        queries: found.query_list === 'listed' ? slowest(found.queries) : [],
        total_count: found.queries.length,
        totals: totalsOf(found.queries),
      });
    },

    ListScheduleTopologies: (_call, callback) => {
      const dormant = new Set(state.schedules.flatMap((s) => s.graph.nodes.filter((n) => n.dormant).map((n) => n.node_id)));
      callback(null, {
        schedules: state.schedules.map((s) => ({
          schedule_name: s.schedule_name,
          node_count: builtNodes(s).length,
          last_updated_at: timestamp(new Date(Date.now() - 2 * 3600 * 1000)),
        })),
        dormant_node_count: String(dormant.size),
      });
    },

    // Every node continuo builds across the schedules, with the stats of the
    // mock runs; search matches a table name, as run-controller's does.
    ListNodes: (call, callback) => {
      const { search, project_name, dormant_only, limit, offset } = call.request;
      const nodes = allNodes(state);
      const listed = [...nodes]
        .filter(([id, n]) => {
          const { project_name: project, table_name } = splitNodeId(id);
          return (!dormant_only || n.dormant) && (!project_name || project === project_name) && (!search || table_name.includes(search));
        })
        .sort(([a], [b]) => (a < b ? -1 : 1));
      callback(null, {
        nodes: page(listed, limit, offset, 50).map(([id, n]) => {
          const tasks = tasksOfNode(state, id);
          const done = tasks.filter(({ task }) => task.status === 'succeeded' || task.status === 'failed');
          const ok = done.filter(({ task }) => task.status === 'succeeded').length;
          return {
            ...splitNodeId(id),
            task_count: tasks.length,
            success_rate_pct: done.length > 0 ? Math.round((100 * ok) / done.length) : -1,
            median_duration_sec: -1,
            p95_duration_sec: -1,
            flaky_rate_pct: -1,
            last_status: tasks[0]?.task.status ?? '',
            last_run_at: rfc3339(tasks[0]?.run.created_at),
            operation: 'run',
            timeout_seconds: 3600,
            timeout_declared: false,
            node_type: n.node_type,
            dormant: n.dormant,
          };
        }),
        total_count: listed.length,
      });
    },

    ListNodeProjects: (_call, callback) => {
      const projects = new Set([...allNodes(state).keys()].map((id) => splitNodeId(id).project_name));
      callback(null, { project_names: [...projects].sort() });
    },

    ListNodeNames: (call, callback) => {
      const names = new Set(
        [...allNodes(state).keys()]
          .map(splitNodeId)
          .filter((n) => !call.request.project_name || n.project_name === call.request.project_name)
          .map((n) => n.table_name),
      );
      callback(null, { table_names: [...names].sort() });
    },

    // A node's tasks across the mock runs, newest first. Every mock task runs
    // its node, so a test or build history is empty.
    ListNodeTasks: (call, callback) => {
      const { project_name, schema_name, table_name, limit, operation } = call.request;
      const nodeId = `${project_name}.${schema_name}.${table_name}`;
      const tasks = operation && operation !== 'run' ? [] : tasksOfNode(state, nodeId);
      callback(null, {
        tasks: page(tasks, limit, 0, 50).map(({ run, task }) => {
          const last = task.attempts[task.attempts.length - 1];
          return {
            run_id: run.run_id,
            schedule_name: run.schedule_name,
            kind: run.kind,
            plan_reason: task.plan_reason,
            run_status: run.status,
            task_id: task.task_id,
            node_type: task.node_type,
            task_status: task.status,
            attempt: Math.max(0, task.attempts.length - 1),
            image_tag: imageTagOf(nodeId),
            created_at: rfc3339(run.created_at),
            started_at: rfc3339(task.attempts[0]?.started_at),
            completed_at: rfc3339(last?.finished_at),
            error_message: last?.error_message ?? '',
            log_s3_key: '',
            operation: 'run',
            run_results_uri: '',
            content_hash: '',
            failure_class: last?.failure_class ?? '',
            failure_reason: last?.failure_reason ?? '',
            wait_reason: '',
            waiting_on_run_id: '',
            waiting_since: '',
            blocking_objects: [],
            attempts: task.attempts.map((a) => taskAttempt(task, a)),
          };
        }),
        outage: null,
        medians: mediansOf(tasks.map(({ task }) => task)),
      });
    },
  };
}

// catalog's reads of a node page: the node's type, and no data contract (no
// mock node has one).
function catalogHandlers(state: MockState): Record<string, Handler> {
  return {
    GetNode: (call, callback) => {
      const { project_name, schema_name, table_name } = call.request;
      const node = allNodes(state).get(`${project_name}.${schema_name}.${table_name}`);
      if (!node) return callback({ code: grpc.status.NOT_FOUND, details: 'node not found' });
      callback(null, { node_type: node.node_type, test_count: 0, test_count_known: false, inactive: false });
    },
    GetNodeDataContract: (_call, callback) => callback({ code: grpc.status.NOT_FOUND, details: 'no data contract' }),
    ListNodeDataContractVersions: (_call, callback) => callback(null, { versions: [] }),
  };
}

// Every method of the service: the handler given for it, or one that logs the
// call and answers UNIMPLEMENTED.
// MOCK_OUTPUT_LINES is what every mocked attempt prints, a line every
// MOCK_OUTPUT_EVERY_MS, again and again: dbt's run of one model.
const MOCK_OUTPUT_LINES = [
  'Running with dbt=1.9.4',
  'Found 46 models, 12 seeds, 88 data tests',
  'Concurrency: 1 threads (target=\'prod\')',
  '1 of 1 START sql table model analytics.fct_orders ............ [RUN]',
  '1 of 1 OK created sql table model analytics.fct_orders ....... [SELECT 1204 in 0.84s]',
  'Finished running 1 table model in 0 hours 0 minutes and 1.92 seconds (1.92s).',
];
const MOCK_OUTPUT_EVERY_MS = 700;
const MOCK_NUMBERS_EVERY_MS = 1000;

// numbersNow are the live numbers and the query list of an attempt as its pod tells them now,
// with how many queries ended; null for an attempt that does not run. They go on from how long
// the runtime ran when the state was built, startedAt being the moment the mock started.
function numbersNow({ live, telemetry }: MockAttempt, startedAt: number) {
  if (!live) return null;
  const ranBefore = telemetry.stages.find((s) => s.stage === 'runtime')!.milliseconds;
  const { ended, queries, numbers } = liveNumbersAt(live, ranBefore + (Date.now() - startedAt));
  return { ended, queries: { queries }, numbers: { at: timestamp(new Date()), ...numbers } };
}

// tellNumbers sends the live numbers of an attempt that runs at once and then every
// MOCK_NUMBERS_EVERY_MS, and ahead of them its query list when another query ended. It gives
// back what stops it.
function tellNumbers(call: grpc.ServerWritableStream<any, any>, attempt: MockAttempt, startedAt: number): () => void {
  if (!attempt.live) return () => {};
  let listed = -1;
  const tell = () => {
    const { ended, queries, numbers } = numbersNow(attempt, startedAt)!;
    if (ended !== listed) call.write({ queries });
    listed = ended;
    call.write({ numbers });
  };
  tell();
  const timer = setInterval(tell, MOCK_NUMBERS_EVERY_MS);
  return () => clearInterval(timer);
}

// watchOutput serves a WatchOutput call: the attempt's acceptance, its
// worker's connection, its container's start, then one printed line every
// MOCK_OUTPUT_EVERY_MS until the caller leaves, each entry with the cursor
// 0-<n>, and from after the cursor the call names. An attempt that runs tells its
// live numbers beside it.
const watchOutput = (state: MockState, startedAt: number) => (call: grpc.ServerWritableStream<any, any>) => {
  const accepted = timestamp(new Date());
  call.write({ accepted: { at: accepted } });
  call.write({ connection: { worker_id: 'analytics', up: true } });
  const after = /^0-(\d+)$/.exec(call.request.after ?? '');
  let n = after ? Number(after[1]) : 0;
  let offset = 0;
  const lineAt = (i: number) => `${MOCK_OUTPUT_LINES[(i - 2) % MOCK_OUTPUT_LINES.length]}\n`;
  for (let i = 2; i <= n; i++) offset += Buffer.byteLength(lineAt(i));
  if (n === 0) {
    n = 1;
    call.write({ container_started: { cursor: '0-1', container: 'dbt-job', at: accepted } });
  }
  const timer = setInterval(() => {
    n += 1;
    const line = Buffer.from(lineAt(n));
    call.write({ printed: { cursor: `0-${n}`, container: 'dbt-job', offset: String(offset), data: line } });
    offset += line.length;
  }, MOCK_OUTPUT_EVERY_MS);
  const attempt = attemptOf(state, call.request.task_id, call.request.attempt);
  const stopNumbers = attempt ? tellNumbers(call, attempt, startedAt) : () => {};
  call.on('cancelled', () => {
    clearInterval(timer);
    stopNumbers();
  });
};

// listLiveNumbers serves a ListLiveNumbers call: one message for each attempt it names that
// runs.
const listLiveNumbers = (state: MockState, startedAt: number) => (call: grpc.ServerWritableStream<any, any>) => {
  for (const named of call.request.attempts) {
    const attempt = attemptOf(state, named.task_id, named.attempt);
    const now = attempt && numbersNow(attempt, startedAt);
    if (now) call.write({ attempt: named, numbers: now.numbers, queries: now.queries });
  }
  call.end();
};

// WorkerQuery answers the workers of the mock state, read at the moment the
// state was built, runs a worker's checks again (each check it ran ends now,
// with its last result), and serves every attempt's live output, with the live
// numbers of the attempts that run, which it also tells many at once.
function workerQueryHandlers(state: MockState): Record<string, Handler> {
  const startedAt = Date.now();
  return {
    WatchOutput: watchOutput(state, startedAt) as unknown as Handler,
    ListLiveNumbers: listLiveNumbers(state, startedAt) as unknown as Handler,
    RunWorkerChecks: (call, callback) => {
      const w = state.workers.find((x) => x.tenantId === call.request.tenant_id && x.workerId === call.request.worker_id);
      if (!w) {
        callback({ code: grpc.status.NOT_FOUND, details: `no worker ${call.request.worker_id} of tenant ${call.request.tenant_id}` });
        return;
      }
      const now = new Date();
      for (const c of w.checks) if (c.checkedAt) c.checkedAt = now;
      callback(null, {});
    },
    ListWorkers: (_call, callback) => callback(null, {
      read_at: timestamp(state.builtAt),
      workers: state.workers.map((w) => ({
        tenant_id: w.tenantId,
        worker_id: w.workerId,
        connected: w.connected,
        connected_since: timestamp(w.connectedSince),
        disconnected_since: timestamp(w.disconnectedSince),
        from_address: w.fromAddress,
        version: w.version,
        clock_offset_seconds: w.clockOffsetSeconds ?? 0,
        clock_offset_known: w.clockOffsetSeconds !== null,
        held_by_instance: w.heldByInstance,
        ready: w.ready,
        failed_check: w.failedCheck,
        takeovers: String(w.takeovers),
        renewed_at: timestamp(w.renewedAt),
        checks: w.checks.map((c) => ({ check: c.check, passed: c.passed, problem: c.problem, checked_at: c.checkedAt ? timestamp(c.checkedAt) : null, running: false, off: Boolean(c.off) })),
      })),
    }),
  };
}

function withUnimplemented(grpcService: string, service: grpc.ServiceDefinition, handlers: Record<string, Handler>) {
  const all: Record<string, Handler> = {};
  for (const method of Object.keys(service)) {
    all[method] = handlers[method] ?? ((_call, callback) => {
      console.error(`[mock-backend] ${grpcService}.${method} is not mocked; answering UNIMPLEMENTED`);
      callback({ code: grpc.status.UNIMPLEMENTED, details: `the mock does not serve ${grpcService}.${method}` });
    });
  }
  return all;
}

export interface MockBackendAddresses {
  runController: string;
  remediation: string;
  catalog: string;
  releaseController: string;
  execution: string;
}

export interface MockBackend {
  // The port each service listens on, as bound.
  ports: { runController: number; remediation: number; catalog: number; releaseController: number; execution: number };
  stop: () => void;
}

async function serve(address: string, add: (server: grpc.Server) => void): Promise<{ server: grpc.Server; port: number }> {
  const server = new grpc.Server();
  add(server);
  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync(address, grpc.ServerCredentials.createInsecure(), (err, bound) => (err ? reject(err) : resolve(bound))),
  );
  return { server, port };
}

// Starts the five fake services, each on its own host:port address; port 0
// picks a free port.
export async function startMockBackend(state: MockState, addresses: MockBackendAddresses): Promise<MockBackend> {
  const runService = loadService('run.proto', 'run', 'v1', 'RunService');
  const remediationService = loadService('remediation/v1/remediation.proto', 'remediation', 'v1', 'RemediationFixes');
  const catalogService = loadService('catalog/v1/catalog.proto', 'catalog', 'v1', 'CatalogQuery');
  const workerQueryService = loadService('execution/v1/execution.proto', 'execution', 'v1', 'WorkerQuery');

  const run = await serve(addresses.runController, (s) =>
    s.addService(runService, withUnimplemented('RunService', runService, runServiceHandlers(state))));
  const remediation = await serve(addresses.remediation, (s) =>
    s.addService(remediationService, withUnimplemented('RemediationFixes', remediationService, {
      ListFixes: (_call, callback) => callback(null, { fixes: [] }),
    })));
  const catalog = await serve(addresses.catalog, (s) =>
    s.addService(catalogService, withUnimplemented('CatalogQuery', catalogService, catalogHandlers(state))));
  const execution = await serve(addresses.execution, (s) =>
    s.addService(workerQueryService, withUnimplemented('WorkerQuery', workerQueryService, workerQueryHandlers(state))));

  const releaseController = await startMockReleaseController(state, addresses.releaseController);

  return {
    ports: { runController: run.port, remediation: remediation.port, catalog: catalog.port, releaseController: releaseController.port, execution: execution.port },
    stop: () => {
      for (const { server } of [run, remediation, catalog, execution]) server.forceShutdown();
      releaseController.server.close();
    },
  };
}
