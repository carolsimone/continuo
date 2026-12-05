// A fake of the gRPC services the ui server calls: run-controller's
// RunService, agent-remediation's RemediationFixes and catalog's CatalogQuery.
// It answers from the mock state (mock-scenarios.ts) in the messages the real
// services send, so the ui server runs unchanged against it and the page gets
// the answers the real server builds. RunService answers the reads of the
// dashboard and the schedule page, RemediationFixes lists no fix, and every
// other method answers UNIMPLEMENTED and is logged.
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'node:path';
import type { GraphEdge } from '../src/client/types';
import type { MockRun, MockSchedule, MockState } from './mock-scenarios';

type Handler = grpc.handleUnaryCall<any, any>;

// The release every mock run executes on, and its promotion.
const RELEASE_ID = 'rel-mock-0014';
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
  return { seconds: String(Math.floor(date.getTime() / 1000)), nanos: 0 };
}

// An RFC3339 string, or "" for none, for the fields the proto keeps as text.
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

const builtNodes = (s: MockSchedule) => s.graph.nodes.filter((n) => n.node_type !== 'unknown-external' && !n.dormant);
const isActive = (run: MockRun) => run.completed_at === null;
const jobName = (nodeId: string) => nodeId.replace(/[._]/g, '-').toLowerCase();

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// Answers a run id run-controller would refuse, or one of no run, with the
// error run-controller sends; returns true when it answered.
function refuseRunId(runId: string, callback: grpc.sendUnaryData<any>, notFound: boolean, state: MockState): boolean {
  if (!UUID.test(runId)) {
    callback({ code: grpc.status.INVALID_ARGUMENT, details: 'run_id must be a UUID' });
    return true;
  }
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
    kind: 'cron',
    operation: 'run',
    status: run.status,
    failure_reason: '',
    release_id: RELEASE_ID,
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
        runs: page(completed, page_size, page_offset, 50).map((r) => ({
          run_id: r.run_id,
          schedule_name: r.schedule_name,
          status: r.status,
          created_at: rfc3339(r.created_at),
          completed_at: rfc3339(r.completed_at),
          failure_reason: '',
          kind: 'cron',
          release_id: RELEASE_ID,
        })),
        total_count: completed.length,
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
          schedule_name: run!.schedule_name,
          node_type: t.node_type,
          status: t.status,
          task_id: t.task_id,
          wait_reason: '',
          waiting_on_run_id: '',
          waiting_since: '',
          operation: 'run',
          plan_reason: '',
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
      const tasks = run?.tasks ?? [];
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
          plan_reason: '',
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
        attempts: page(attempts, call.request.page_size, call.request.page_offset, 200).map(({ task, attempt }) => ({
          task_id: task.task_id,
          attempt: attempt.attempt,
          job_name: jobName(task.node_id),
          status: attempt.status,
          failure_class: attempt.failure_class,
          failure_reason: attempt.failure_reason,
          exit_code: attempt.failure_reason === 'exit_code' ? 1 : 0,
          dispatched_at: timestamp(attempt.started_at),
          queued_at: timestamp(attempt.started_at),
          started_at: timestamp(attempt.started_at),
          finished_at: timestamp(attempt.finished_at),
          execution_seconds: attempt.finished_at ? (attempt.finished_at.getTime() - attempt.started_at.getTime()) / 1000 : 0,
          error_message: attempt.error_message,
          log_s3_key: '',
          run_results_uri: '',
          dependents_check: null,
        })),
        total_count: attempts.length,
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
      const nodes = new Map<string, { node_type: string; dormant: boolean }>();
      for (const s of state.schedules) {
        for (const n of s.graph.nodes) {
          if (n.node_type !== 'unknown-external') nodes.set(n.node_id, { node_type: n.node_type, dormant: n.dormant });
        }
      }
      const runs = [...state.runs.values()].sort((a, b) => b.created_at.getTime() - a.created_at.getTime());
      const listed = [...nodes]
        .filter(([id, n]) => {
          const { project_name: project, table_name } = splitNodeId(id);
          return (!dormant_only || n.dormant) && (!project_name || project === project_name) && (!search || table_name.includes(search));
        })
        .sort(([a], [b]) => (a < b ? -1 : 1));
      callback(null, {
        nodes: page(listed, limit, offset, 50).map(([id, n]) => {
          const tasks = runs.flatMap((r) => r.tasks.filter((t) => t.node_id === id).map((t) => ({ run: r, task: t })));
          const done = tasks.filter(({ task }) => task.status === 'succeeded' || task.status === 'failed');
          const ok = done.filter(({ task }) => task.status === 'succeeded').length;
          return {
            ...splitNodeId(id),
            task_count: tasks.length,
            success_rate_pct: done.length > 0 ? Math.round((100 * ok) / done.length) : -1,
            avg_duration_sec: -1,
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
  };
}

// Every method of the service: the handler given for it, or one that logs the
// call and answers UNIMPLEMENTED.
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
}

export interface MockBackend {
  // The port each service listens on, as bound.
  ports: { runController: number; remediation: number; catalog: number };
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

// Starts the three fake services, each on its own address; port 0 picks a
// free port.
export async function startMockBackend(state: MockState, addresses: MockBackendAddresses): Promise<MockBackend> {
  const runService = loadService('run.proto', 'run', 'v1', 'RunService');
  const remediationService = loadService('remediation/v1/remediation.proto', 'remediation', 'v1', 'RemediationFixes');
  const catalogService = loadService('catalog/v1/catalog.proto', 'catalog', 'v1', 'CatalogQuery');

  const run = await serve(addresses.runController, (s) =>
    s.addService(runService, withUnimplemented('RunService', runService, runServiceHandlers(state))));
  const remediation = await serve(addresses.remediation, (s) =>
    s.addService(remediationService, withUnimplemented('RemediationFixes', remediationService, {
      ListFixes: (_call, callback) => callback(null, { fixes: [] }),
    })));
  const catalog = await serve(addresses.catalog, (s) =>
    s.addService(catalogService, withUnimplemented('CatalogQuery', catalogService, {})));

  return {
    ports: { runController: run.port, remediation: remediation.port, catalog: catalog.port },
    stop: () => {
      for (const { server } of [run, remediation, catalog]) server.forceShutdown();
    },
  };
}
