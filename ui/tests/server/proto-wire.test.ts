import { describe, it, expect } from 'vitest';
import * as protoLoader from '@grpc/proto-loader';
import * as grpc from '@grpc/grpc-js';
import path from 'path';
import express from 'express';
import request from 'supertest';
import { createAttemptsRouter } from '../../src/server/routes/attempts';
import { createNodesRouter } from '../../src/server/routes/nodes';
import { createRunsRouter } from '../../src/server/routes/runs';
import { createSchedulesRouter } from '../../src/server/routes/schedules';

const PROTO_DIR = path.join(process.cwd(), 'proto');
const PROTO_PATH = path.join(PROTO_DIR, 'run.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
  includeDirs: [PROTO_DIR],
});

const grpcObject = grpc.loadPackageDefinition(packageDefinition) as any;
const Messages = grpcObject.run.v1;

// requestRoundTrip drives the production RPC's request serializer/deserializer
// pair — the same code path @grpc/grpc-js uses to encode arguments to a unary
// call. Encoding then decoding the request reveals which fields cross the wire
// vs. get silently dropped by a stale proto.
function requestRoundTrip(rpcName: string, request: Record<string, unknown>): Record<string, unknown> {
  const svc = (packageDefinition as Record<string, any>)['run.v1.RunService'];
  const method = svc[rpcName];
  expect(method, `missing rpc method: ${rpcName}`).toBeTruthy();
  const buf: Buffer = method.requestSerialize(request);
  return method.requestDeserialize(buf) as Record<string, unknown>;
}

// runMethod returns the production serializer/deserializer pairs of one
// RunService RPC.
function runMethod(rpcName: string): Record<string, any> {
  const method = (packageDefinition as Record<string, any>)['run.v1.RunService'][rpcName];
  expect(method, `missing rpc method: ${rpcName}`).toBeTruthy();
  return method;
}

// decodeResponse runs the production response deserializer of one
// RunService RPC over raw wire bytes.
function decodeResponse(rpcName: string, bytes: number[]): Record<string, any> {
  const svc = (packageDefinition as Record<string, any>)['run.v1.RunService'];
  const method = svc[rpcName];
  expect(method, `missing rpc method: ${rpcName}`).toBeTruthy();
  return method.responseDeserialize(Buffer.from(bytes)) as Record<string, any>;
}

const REQUEST_ID = '5d21c0de-0000-4000-8000-000000000001';

describe('proto wire: run.proto', () => {
  it('run.proto loads RunService with every RPC the ui server calls', () => {
    const svc = (packageDefinition as Record<string, any>)['run.v1.RunService'];
    expect(svc).toBeTruthy();
    for (const rpc of [
      'StartRun', 'StartRerun', 'StartSingleNodeRun', 'PreviewSingleNodeRun', 'StartRebase', 'PreviewRebase',
      'CancelRun', 'GetRun', 'ListRuns', 'ListTasks', 'ListRunAttempts', 'ListAttemptQueries', 'GetRunGraph',
      'ListNodeTasks', 'ListNodes', 'ListNodeNames', 'ListNodeProjects',
      'ListSchedules', 'GetScheduleGraph', 'GetSchedulePerformance', 'ListScheduleTopologies',
      'UpsertSchedule', 'DeleteSchedule', 'PreviewSchedule',
    ]) {
      expect(svc[rpc], `missing rpc method: ${rpc}`).toBeTruthy();
    }
  });

  it('StartRerun request round-trips request_id and source_run_id', () => {
    const result = requestRoundTrip('StartRerun', {
      request_id: '5d21c0de-0000-4000-8000-000000000001',
      source_run_id: 'run-abc-123',
    });
    expect(result).toEqual({ request_id: '5d21c0de-0000-4000-8000-000000000001', source_run_id: 'run-abc-123' });
    expect(Object.keys(result)).not.toContain('schedule_id');
  });

  it('StartRun request round-trips request_id, schedule_name and operation', () => {
    expect(requestRoundTrip('StartRun', {
      request_id: '5d21c0de-0000-4000-8000-000000000001', schedule_name: 'seed', operation: 'test',
    })).toEqual({ request_id: '5d21c0de-0000-4000-8000-000000000001', schedule_name: 'seed', operation: 'test' });
  });

  it('StartRun response decodes run_id at field 1', () => {
    expect(decodeResponse('StartRun', [0x0a, 2, 0x72, 0x31]).run_id).toBe('r1');
  });

  it('CancelRun request round-trips run_id, cancelled_by and cancellation_reason', () => {
    const result = requestRoundTrip('CancelRun', {
      run_id: 'run-abc-123', cancelled_by: 'tester', cancellation_reason: 'aborted by hand',
    });
    expect(result).toEqual({ run_id: 'run-abc-123', cancelled_by: 'tester', cancellation_reason: 'aborted by hand' });
    expect(Object.keys(result)).not.toContain('request_id');
  });

  it('StartSingleNodeRun request round-trips request_id and the node identity', () => {
    const sent = {
      request_id: '5d21c0de-0000-4000-8000-000000000001', project_name: 'svc', schema_name: 'sch',
      table_name: 'tbl', metadata_source: 'release_of_run', source_run_id: 'run-1', operation: 'full_refresh',
      acknowledged_dependents: ['bi.fx_rates_report', 'bi.daily_totals'],
    };
    expect(requestRoundTrip('StartSingleNodeRun', sent)).toEqual(sent);
  });

  it('StartSingleNodeRun request decodes no acknowledged_dependents as an empty list', () => {
    const sent = {
      request_id: '5d21c0de-0000-4000-8000-000000000001', project_name: 'svc', schema_name: 'sch',
      table_name: 'tbl', metadata_source: 'latest', source_run_id: '', operation: '',
    };
    expect(requestRoundTrip('StartSingleNodeRun', sent)).toEqual({ ...sent, acknowledged_dependents: [] });
  });

  it('PreviewSingleNodeRun response decodes field 8 as drops_seed_table_first, false when absent', () => {
    expect(decodeResponse('PreviewSingleNodeRun', [0x40, 1]).drops_seed_table_first).toBe(true);
    expect(decodeResponse('PreviewSingleNodeRun', []).drops_seed_table_first).toBe(false);
  });

  it('GetRunGraph decodes fields 3 and 4 as run_promotion_seq and latest_promotion_seq', () => {
    const resp = decodeResponse('GetRunGraph', [0x18, 5, 0x20, 7]);
    expect(resp.run_promotion_seq).toBe('5');
    expect(resp.latest_promotion_seq).toBe('7');
  });

  it('GetScheduleGraph decodes field 3 as promotion_seq', () => {
    const resp = decodeResponse('GetScheduleGraph', [0x18, 42]);
    expect(resp.promotion_seq).toBe('42');
  });

  it('GetScheduleGraph decodes a node\'s dormant as field 6 and last_run_at as field 7', () => {
    const lastRunAt = '2026-11-12T08:30:00Z';
    const dormantNode = [
      0x22, 9, ...Buffer.from('dbt-model'), // node_type (field 4), so the node holds a field beside the new ones
      0x30, 1, // dormant = true
      0x3a, lastRunAt.length, ...Buffer.from(lastRunAt), // last_run_at
    ];
    const plainNode = [0x1a, 1, 0x74]; // table_name = "t", no dormant, no last_run_at
    const resp = decodeResponse('GetScheduleGraph', [
      0x0a, dormantNode.length, ...dormantNode,
      0x0a, plainNode.length, ...plainNode,
    ]);
    expect(resp.nodes).toHaveLength(2);
    expect(resp.nodes[0]).toMatchObject({ node_type: 'dbt-model', dormant: true, last_run_at: lastRunAt });
    expect(resp.nodes[1]).toMatchObject({ table_name: 't', dormant: false, last_run_at: '' });
  });

  it('ListScheduleTopologies decodes field 2 as the int64 dormant_node_count', () => {
    expect(decodeResponse('ListScheduleTopologies', [0x10, 7]).dormant_node_count).toBe('7');
    // Left out of the wire, the count reads as zero: int64 is loaded as a string.
    expect(decodeResponse('ListScheduleTopologies', []).dormant_node_count).toBe('0');
  });

  it('ListNodes request carries dormant_only as field 6', () => {
    const method = runMethod('ListNodes');
    expect([...method.requestSerialize({ dormant_only: true })]).toEqual([0x30, 1]);
    expect(requestRoundTrip('ListNodes', { project_name: 'core', dormant_only: true }))
      .toMatchObject({ project_name: 'core', dormant_only: true });
    expect(requestRoundTrip('ListNodes', { project_name: 'core' })).toMatchObject({ dormant_only: false });
  });

  it('ListNodes response decodes a node\'s node_type as field 14 and dormant as field 15', () => {
    const node = [
      0x72, 9, ...Buffer.from('dbt-model'), // node_type (field 14, wire type 2)
      0x78, 1, // dormant = true (field 15, varint)
    ];
    const other = [0x1a, 1, 0x74]; // table_name = "t", no node_type, no dormant
    const resp = decodeResponse('ListNodes', [0x0a, node.length, ...node, 0x0a, other.length, ...other]);
    expect(resp.nodes).toHaveLength(2);
    expect(resp.nodes[0]).toMatchObject({ node_type: 'dbt-model', dormant: true });
    expect(resp.nodes[1]).toMatchObject({ table_name: 't', node_type: '', dormant: false });
  });

  it('ListActiveRunDrifts decodes field 1 and ActiveRunDrift field 3 as promotion seqs', () => {
    const resp = decodeResponse('ListActiveRunDrifts', [0x08, 9, 0x12, 2, 0x18, 4]);
    expect(resp.latest_promotion_seq).toBe('9');
    expect(resp.active_runs).toHaveLength(1);
    expect(resp.active_runs[0].run_promotion_seq).toBe('4');
  });

  it('StartRebase request carries request_id as field 1, source_run_id as 2, include_changed_upstream as 3 and expected_release_id as 4', () => {
    const method = runMethod('StartRebase');
    const bytes = [...method.requestSerialize({
      request_id: 'q', source_run_id: 'r', include_changed_upstream: true, expected_release_id: 'x',
    })];
    expect(bytes).toEqual([0x0a, 1, 0x71, 0x12, 1, 0x72, 0x18, 1, 0x22, 1, 0x78]);
    const sent = {
      request_id: '5d21c0de-0000-4000-8000-000000000001', source_run_id: 'run-abc-123',
      include_changed_upstream: true, expected_release_id: 'rel-7',
    };
    expect(requestRoundTrip('StartRebase', sent)).toEqual(sent);
  });

  it('PreviewRebase request carries source_run_id as field 1 and include_changed_upstream as field 2', () => {
    const method = runMethod('PreviewRebase');
    expect([...method.requestSerialize({ source_run_id: 'r', include_changed_upstream: true })])
      .toEqual([0x0a, 1, 0x72, 0x10, 1]);
    expect(requestRoundTrip('PreviewRebase', { source_run_id: 'run-abc-123', include_changed_upstream: true }))
      .toEqual({ source_run_id: 'run-abc-123', include_changed_upstream: true });
  });

  it('PreviewRebase response decodes every field at its contract number', () => {
    const lastSuccess = Buffer.alloc(8);
    lastSuccess.writeDoubleLE(252.5);
    const changedNode = [
      0x0a, 1, 0x63, // project_name = "c"
      0x12, 1, 0x73, // schema_name = "s"
      0x1a, 1, 0x74, // table_name = "t"
      0x20, 18, // downstream = 18
      0x29, ...lastSuccess, // last_success_seconds = 252.5 (double)
    ];
    const resp = decodeResponse('PreviewRebase', [
      0x0a, 2, 0x72, 0x37, // release_id = "r7"
      0x10, 7, // promotion_seq = 7
      0x18, 9, // total_nodes
      0x20, 4, // will_run
      0x28, 1, // failed_or_skipped
      0x30, 1, // new_nodes
      0x38, 1, // changed_upstream
      0x40, 1, // downstream
      0x48, 5, // inherited
      0x52, changedNode.length, ...changedNode, // changed_nodes
    ]);
    expect(resp).toEqual({
      release_id: 'r7', promotion_seq: '7', total_nodes: 9, will_run: 4,
      failed_or_skipped: 1, new_nodes: 1, changed_upstream: 1, downstream: 1, inherited: 5,
      changed_nodes: [{ project_name: 'c', schema_name: 's', table_name: 't', downstream: 18, last_success_seconds: 252.5 }],
    });
  });

  it('the rebase routes send and read the field names the proto declares', async () => {
    // Each fake RPC passes its request and its response through the real
    // serializers, so a field name the route misspells is dropped on the wire
    // and the assertions below see its default instead of the value.
    const sentRebase: Record<string, unknown>[] = [];
    const sentPreview: Record<string, unknown>[] = [];
    const preview = runMethod('PreviewRebase');
    const rebase = runMethod('StartRebase');
    const client = {
      startRebase: (req: any, _md: unknown, cb: (err: unknown, res: unknown) => void) => {
        sentRebase.push(rebase.requestDeserialize(rebase.requestSerialize(req)));
        cb(null, rebase.responseDeserialize(rebase.responseSerialize({ run_id: 'run-2', schedule_name: 'daily' })));
      },
      previewRebase: (req: any, cb: (err: unknown, res: unknown) => void) => {
        sentPreview.push(preview.requestDeserialize(preview.requestSerialize(req)));
        cb(null, preview.responseDeserialize(preview.responseSerialize({
          release_id: 'rel-7', promotion_seq: 7, total_nodes: 2000, will_run: 41,
          failed_or_skipped: 3, new_nodes: 1, changed_upstream: 2, downstream: 35, inherited: 1959,
          changed_nodes: [{ project_name: 'core', schema_name: 'stg', table_name: 'orders', downstream: 18, last_success_seconds: 252.5 }],
        })));
      },
    };
    const app = express();
    app.use(express.json());
    app.use('/api/runs', createRunsRouter(client as any));

    const got = await request(app).get('/api/runs/run-1/rebase-preview?include_changed_upstream=true');
    const posted = await request(app).post('/api/runs/run-1/rebase')
      .send({ request_id: REQUEST_ID, include_changed_upstream: true, expected_release_id: 'rel-7' });

    expect(sentPreview).toEqual([{ source_run_id: 'run-1', include_changed_upstream: true }]);
    expect(got.body).toEqual({
      release_id: 'rel-7', promotion_seq: 7, total_nodes: 2000, will_run: 41,
      failed_or_skipped: 3, new_nodes: 1, changed_upstream: 2, downstream: 35, inherited: 1959,
      changed_nodes: [{ project_name: 'core', schema_name: 'stg', table_name: 'orders', downstream: 18, last_success_seconds: 252.5 }],
    });
    expect(posted.status).toBe(200);
    expect(posted.body).toEqual({ run_id: 'run-2', schedule_name: 'daily' });
    expect(sentRebase).toEqual([{
      request_id: REQUEST_ID, source_run_id: 'run-1', include_changed_upstream: true, expected_release_id: 'rel-7',
    }]);
  });

  it('the run and schedule routes send and read the field names the proto declares', async () => {
    // Every fake RPC runs its request and response through the real
    // serializers, so a misspelled field is dropped and an assertion sees the
    // default.
    const sent: Record<string, Record<string, unknown>> = {};
    const through = (rpc: string, req: any, res: Record<string, unknown>) => {
      const m = runMethod(rpc);
      sent[rpc] = m.requestDeserialize(m.requestSerialize(req));
      return m.responseDeserialize(m.responseSerialize(res));
    };
    const client = {
      getRun: (req: any, cb: any) => cb(null, through('GetRun', req, {
        run: { run_id: 'run-1', schedule_name: 'daily', status: 'running', promotion_seq: 7, created_at: { seconds: 1792836300, nanos: 0 } },
      })),
      startRerun: (req: any, _md: unknown, cb: any) => cb(null, through('StartRerun', req, { run_id: 'run-2', schedule_name: 'daily' })),
      cancelRun: (req: any, _md: unknown, cb: any) => cb(null, through('CancelRun', req, { run: { run_id: 'run-1', status: 'cancelling' } })),
      listTasks: (req: any, cb: any) => cb(null, through('ListTasks', req, {
        tasks: [{ task_id: 't1', run_id: 'run-1', status: 'pending', wait_reason: 'node_lease', waiting_on_run_id: 'run-9' }], total_count: 1,
      })),
      listRunAttempts: (req: any, cb: any) => cb(null, through('ListRunAttempts', req, { attempts: [{ task_id: 't1', attempt: 1, status: 'failed' }], total_count: 1 })),
      startRun: (req: any, _md: unknown, cb: any) => cb(null, through('StartRun', req, { run_id: 'run-3' })),
      listSchedules: (req: any, cb: any) => cb(null, through('ListSchedules', req, {
        schedules: [{ schedule_name: 'daily', has_active_run: true, last_run_status: 'running', last_run_id: 'run-1' }],
      })),
      getScheduleGraph: (req: any, cb: any) => cb(null, through('GetScheduleGraph', req, {
        nodes: [{ project_name: 's', schema_name: 'a', table_name: 'b', node_type: 'dbt-model', schedule_name: 'daily' }],
        edges: [{ from_node_id: 's.a.b', to_node_id: 's.a.c' }], promotion_seq: 4,
      })),
    };
    const app = express();
    app.use(express.json());
    app.use('/api/runs', createRunsRouter(client as any));
    app.use('/api/schedules', createSchedulesRouter(client as any));

    const run = await request(app).get('/api/runs/run-1');
    const rerun = await request(app).post('/api/runs/run-1/rerun').send({ request_id: REQUEST_ID });
    const cancel = await request(app).post('/api/runs/run-1/cancel').send({ cancellation_reason: 'manual' });
    const tasks = await request(app).get('/api/runs/run-1/tasks');
    const attempts = await request(app).get('/api/runs/run-1/attempts?task_id=t1');
    const start = await request(app).post('/api/schedules/daily/manual-run').send({ request_id: REQUEST_ID, operation: 'test' });
    const schedules = await request(app).get('/api/schedules');
    const graph = await request(app).get('/api/schedules/daily/graph');

    expect(sent.GetRun).toEqual({ run_id: 'run-1' });
    expect(run.body).toMatchObject({ run_id: 'run-1', schedule_name: 'daily', status: 'running', promotion_seq: 7 });
    expect(sent.StartRerun).toEqual({ request_id: REQUEST_ID, source_run_id: 'run-1' });
    expect(rerun.body).toEqual({ run_id: 'run-2', schedule_name: 'daily' });
    expect(sent.CancelRun).toEqual({ run_id: 'run-1', cancelled_by: '', cancellation_reason: 'manual' });
    expect(cancel.body).toMatchObject({ run_id: 'run-1', status: 'cancelling' });
    expect(sent.ListTasks).toMatchObject({ run_id: 'run-1' });
    expect(tasks.body.tasks[0]).toMatchObject({ run_id: 'run-1', wait_reason: 'node_lease', waiting_on_run_id: 'run-9' });
    expect(sent.ListRunAttempts).toMatchObject({ run_id: 'run-1', task_id: 't1' });
    expect(attempts.body.attempts[0]).toMatchObject({ task_id: 't1', attempt: 1, status: 'failed' });
    expect(sent.StartRun).toEqual({ request_id: REQUEST_ID, schedule_name: 'daily', operation: 'test' });
    expect(start.body).toEqual({ run_id: 'run-3' });
    expect(schedules.body.schedules[0]).toMatchObject({ schedule_name: 'daily', has_active_run: true, last_run_id: 'run-1' });
    expect(sent.GetScheduleGraph).toEqual({ schedule_name: 'daily' });
    expect(graph.body.nodes[0]).toMatchObject({ node_id: 's.a.b', node_type: 'dbt-model', schedule_name: 'daily' });
    expect(graph.body.edges).toEqual([{ from_node_id: 's.a.c', to_node_id: 's.a.b' }]);
    expect(graph.body.promotion_seq).toBe(4);
  });

  it("a run's attempts and a node's history read each attempt, and where its time went, as the proto declares it", async () => {
    // Both fake RPCs answer through the real serializers, so a misspelled field
    // is dropped, an int64 reaches the route as the string the wire gives,
    // an unknown stage has the 0 run-controller sends for it, and a number that
    // was not measured is not on the wire at all.
    const attempts = [
      {
        task_id: 't1', attempt: 0, job_name: 'orders-t1', status: 'failed', failure_class: 'resource', failure_reason: 'oom_killed',
        dispatched_at: { seconds: 1798178400, nanos: 0 }, started_at: { seconds: 1798178403, nanos: 0 },
        finished_at: { seconds: 1798178413, nanos: 0 }, execution_seconds: 10,
        telemetry: {
          stages: [
            { stage: 'continuo_lease_wait', state: 'unknown', milliseconds: 0 },
            { stage: 'continuo_wait', state: 'ended', milliseconds: 120 },
            { stage: 'kubernetes_wait', state: 'ended', milliseconds: 0 },
            { stage: 'kubernetes_start', state: 'ended', milliseconds: 2880 },
            { stage: 'runtime', state: 'ended', milliseconds: 3_000_000_000 },
            { stage: 'continuo_end', state: 'ended', milliseconds: 500 },
          ],
          whole_milliseconds: 3_000_003_500, end_recorded_at: { seconds: 1798178414, nanos: 500_000_000 },
          pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
          main_container_started_at: { seconds: 1798178403, nanos: 0 },
          cpu_time_milliseconds: 3_000_000_001, memory_peak_bytes: 412_876_800, memory_limit_bytes: 8_589_934_592,
        },
      },
      {
        task_id: 't1', attempt: 1, job_name: 'orders-t1-r1', status: 'dispatched', dispatched_at: { seconds: 1798178414, nanos: 0 },
        telemetry: { stages: [{ stage: 'continuo_wait', state: 'current', milliseconds: 90 }], whole_milliseconds: 90 },
      },
      { task_id: 't1', attempt: 2, job_name: 'orders-t1-r2', status: 'failed', dispatched_at: { seconds: 1798178415, nanos: 0 } },
      {
        task_id: 't1', attempt: 3, job_name: 'orders-t1-r3', status: 'succeeded', dispatched_at: { seconds: 1798178416, nanos: 0 },
        telemetry: {
          stages: [
            { stage: 'runtime_start', state: 'ended', milliseconds: 3100 },
            { stage: 'warehouse_time', state: 'ended', milliseconds: 35600 },
            { stage: 'runtime_work', state: 'ended', milliseconds: 3300 },
          ],
          whole_milliseconds: 42000, cpu_time_milliseconds: 0,
          main_container_started_at: { seconds: 1798178416, nanos: 0 },
          code_started_at: { seconds: 1798178419, nanos: 351_999_000 },
          runtime_exited_at: { seconds: 1798178458, nanos: 0 },
          query_totals: [{ kind: 'SELECT', count: 311, milliseconds: 19600.5 }, { kind: 'CREATE', count: 1, milliseconds: 16000, rows: 0 }],
        },
      },
    ];
    const wanted = [
      {
        task_id: 't1', attempt: 0, job_name: 'orders-t1', status: 'failed', failure_class: 'resource', failure_reason: 'oom_killed',
        dispatched_at: '2026-12-25T06:00:00.000Z', queued_at: null, started_at: '2026-12-25T06:00:03.000Z',
        finished_at: '2026-12-25T06:00:13.000Z', execution_seconds: 10,
        error_message: null, log_s3_key: null, run_results_uri: null, dependents_check: null,
        telemetry: {
          stages: [
            { stage: 'continuo_lease_wait', state: 'unknown', milliseconds: null },
            { stage: 'continuo_wait', state: 'ended', milliseconds: 120 },
            { stage: 'kubernetes_wait', state: 'ended', milliseconds: 0 },
            { stage: 'kubernetes_start', state: 'ended', milliseconds: 2880 },
            { stage: 'runtime', state: 'ended', milliseconds: 3_000_000_000 },
            { stage: 'continuo_end', state: 'ended', milliseconds: 500 },
          ],
          whole_milliseconds: 3_000_003_500, end_recorded_at: '2026-12-25T06:00:14.500Z',
          pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
          // Nobody told when the node's code started, or when the runtime exited.
          main_container_started_at: '2026-12-25T06:00:03.000Z', code_started_at: null, runtime_exited_at: null,
          // Nobody told how the runtime splits, so nothing is known of its queries.
          cpu_time_milliseconds: 3_000_000_001, memory_peak_bytes: 412_876_800, memory_limit_bytes: 8_589_934_592, query_count: null,
        },
      },
      {
        task_id: 't1', attempt: 1, job_name: 'orders-t1-r1', status: 'dispatched', failure_class: null, failure_reason: null,
        dispatched_at: '2026-12-25T06:00:14.000Z', queued_at: null, started_at: null, finished_at: null, execution_seconds: null,
        error_message: null, log_s3_key: null, run_results_uri: null, dependents_check: null,
        telemetry: {
          stages: [{ stage: 'continuo_wait', state: 'current', milliseconds: 90 }],
          whole_milliseconds: 90, end_recorded_at: null, pod_name: null, machine_name: null,
          main_container_started_at: null, code_started_at: null, runtime_exited_at: null,
          cpu_time_milliseconds: null, memory_peak_bytes: null, memory_limit_bytes: null, query_count: null,
        },
      },
      {
        task_id: 't1', attempt: 2, job_name: 'orders-t1-r2', status: 'failed', failure_class: null, failure_reason: null,
        dispatched_at: '2026-12-25T06:00:15.000Z', queued_at: null, started_at: null, finished_at: null, execution_seconds: null,
        error_message: null, log_s3_key: null, run_results_uri: null, dependents_check: null,
        telemetry: null,
      },
      {
        task_id: 't1', attempt: 3, job_name: 'orders-t1-r3', status: 'succeeded', failure_class: null, failure_reason: null,
        dispatched_at: '2026-12-25T06:00:16.000Z', queued_at: null, started_at: null, finished_at: null, execution_seconds: null,
        error_message: null, log_s3_key: null, run_results_uri: null, dependents_check: null,
        telemetry: {
          stages: [
            { stage: 'runtime_start', state: 'ended', milliseconds: 3100 },
            { stage: 'warehouse_time', state: 'ended', milliseconds: 35600 },
            { stage: 'runtime_work', state: 'ended', milliseconds: 3300 },
          ],
          whole_milliseconds: 42000, end_recorded_at: null, pod_name: null, machine_name: null,
          main_container_started_at: '2026-12-25T06:00:16.000Z', code_started_at: '2026-12-25T06:00:19.351Z',
          runtime_exited_at: '2026-12-25T06:00:58.000Z',
          cpu_time_milliseconds: 0, memory_peak_bytes: null, memory_limit_bytes: null, query_count: 312,
        },
      },
    ];
    const through = (rpc: string, res: Record<string, unknown>) => {
      const m = runMethod(rpc);
      return m.responseDeserialize(m.responseSerialize(res));
    };
    const client = {
      listRunAttempts: (_req: any, cb: any) => cb(null, through('ListRunAttempts', { attempts, total_count: 4 })),
      listNodeTasks: (_req: any, cb: any) => cb(null, through('ListNodeTasks', {
        tasks: [{ run_id: 'run-1', task_id: 't1', node_type: 'dbt-model', attempts }, { run_id: 'run-0', task_id: 't0' }],
      })),
    };
    const app = express();
    app.use('/api/runs', createRunsRouter(client as any));
    app.use('/api/nodes', createNodesRouter(client as any, {} as any));

    const ofRun = await request(app).get('/api/runs/run-1/attempts');
    const ofNode = await request(app).get('/api/nodes/svc/sch/orders/runs');

    expect(ofRun.body.attempts).toEqual(wanted);
    expect(ofNode.body.tasks[0].attempts).toEqual(wanted);
    expect(ofNode.body.tasks[1].attempts).toEqual([]);
    // The node's type in the release of each run; none for a run that names no release.
    expect(ofNode.body.tasks.map((t: any) => t.node_type)).toEqual(['dbt-model', '']);
  });

  it("a node's history reads the medians of its last succeeded runs as the proto declares them", async () => {
    // Through the real serializers a 0 is not on the wire, and neither is a median no
    // run has a number for: the first must read 0 and the second null.
    const m = runMethod('ListNodeTasks');
    const answer = (medians?: Record<string, unknown>) => {
      const client = {
        listNodeTasks: (_req: any, cb: any) => cb(null, m.responseDeserialize(m.responseSerialize({ tasks: [], medians }))),
      };
      const app = express();
      app.use('/api/nodes', createNodesRouter(client as any, {} as any));
      return request(app).get('/api/nodes/svc/sch/orders/runs');
    };

    const told = await answer({
      runs: 10,
      stages: [
        { stage: 'continuo_lease_wait', milliseconds: { value: 0, runs: 9 } },
        { stage: 'warehouse_time', milliseconds: { value: 35600, runs: 10 } },
      ],
      whole_milliseconds: { value: 48300, runs: 9 },
      memory_peak_bytes: { value: '5368709120', runs: 1 },
    });
    expect(told.body.medians).toEqual({
      runs: 10,
      stages: [
        { stage: 'continuo_lease_wait', milliseconds: { value: 0, runs: 9 } },
        { stage: 'warehouse_time', milliseconds: { value: 35600, runs: 10 } },
      ],
      whole_milliseconds: { value: 48300, runs: 9 },
      cpu_time_milliseconds: null,
      memory_peak_bytes: { value: 5368709120, runs: 1 },
    });

    const none = {
      runs: 0, stages: [], whole_milliseconds: null, cpu_time_milliseconds: null, memory_peak_bytes: null,
    };
    expect((await answer({})).body.medians).toEqual(none);
    // A run-controller of the version before, which sends no medians.
    expect((await answer()).body.medians).toEqual(none);
  });

  it("a node's history reads why each run built the node as the proto declares it", async () => {
    const m = runMethod('ListNodeTasks');
    const reason = 'rebuild: dropped by the load of analytics.seed_users';
    const client = {
      listNodeTasks: (_req: any, cb: any) =>
        cb(null, m.responseDeserialize(m.responseSerialize({ tasks: [{ run_id: 'r1', plan_reason: reason }, { run_id: 'r2' }] }))),
    };
    const app = express();
    app.use('/api/nodes', createNodesRouter(client as any, {} as any));
    const { tasks } = (await request(app).get('/api/nodes/svc/sch/orders/runs')).body;
    expect(tasks.map((t: any) => t.plan_reason)).toEqual([reason, null]);
  });

  it("the queries route sends and reads an attempt's query list as the proto declares it", async () => {
    // The fake RPC passes its request and its response through the real
    // serializers: rows the warehouse did not report are not on the wire, and a 0 is.
    const sent: unknown[] = [];
    const m = runMethod('ListAttemptQueries');
    const client = {
      listAttemptQueries: (req: any, cb: any) => {
        sent.push(m.requestDeserialize(m.requestSerialize(req)));
        cb(null, m.responseDeserialize(m.responseSerialize({
          state: 'listed',
          queries: [
            { position: 1, kind: 'SELECT', sent_after_milliseconds: 2100.5, milliseconds: 0.42, rows: 14, before_code_start: true },
            { position: 9, kind: 'INSERT', table: 'analytics.orders', sent_after_milliseconds: 5200, milliseconds: 15400.25, rows: 0, failed: true },
            { position: 10, kind: 'COMMIT', sent_after_milliseconds: 20700, milliseconds: 3 },
          ],
          total_count: 312,
          totals: [{ kind: 'SELECT', count: 311, milliseconds: 19600.5, rows: 1204 }, { kind: 'COMMIT', count: 1, milliseconds: 3 }],
        })));
      },
    };
    const app = express();
    app.use('/api/attempts', createAttemptsRouter(client as any));

    const res = await request(app).get(`/api/attempts/${REQUEST_ID}/1/queries`);

    expect(res.status).toBe(200);
    expect(sent).toEqual([{ task_id: REQUEST_ID, attempt: 1 }]);
    expect(res.body).toEqual({
      state: 'listed',
      queries: [
        {
          position: 1, kind: 'SELECT', table: null, sent_after_milliseconds: 2100.5, milliseconds: 0.42, rows: 14,
          before_code_start: true, failed: false,
        },
        {
          position: 9, kind: 'INSERT', table: 'analytics.orders', sent_after_milliseconds: 5200, milliseconds: 15400.25, rows: 0,
          before_code_start: false, failed: true,
        },
        {
          position: 10, kind: 'COMMIT', table: null, sent_after_milliseconds: 20700, milliseconds: 3, rows: null,
          before_code_start: false, failed: false,
        },
      ],
      total_count: 312,
      totals: [
        { kind: 'SELECT', count: 311, milliseconds: 19600.5, rows: 1204 },
        { kind: 'COMMIT', count: 1, milliseconds: 3, rows: null },
      ],
    });
  });

  describe("the performance route of a schedule", () => {
    // The fake RPC passes its request and its response through the real serializers: a time
    // nobody knows is not on the wire, and a 0 is.
    function performanceApp(answer: Record<string, unknown> | grpc.ServiceError) {
      const sent: unknown[] = [];
      const m = runMethod('GetSchedulePerformance');
      const client = {
        getSchedulePerformance: (req: any, cb: any) => {
          sent.push(m.requestDeserialize(m.requestSerialize(req)));
          if (answer instanceof Error) return cb(answer);
          cb(null, m.responseDeserialize(m.responseSerialize(answer)));
        },
      };
      const app = express();
      app.use('/api/schedules', createSchedulesRouter(client as any));
      return { app, sent };
    }

    it('reads the node time of each run and the medians of each node as the proto declares them', async () => {
      const { app } = performanceApp({
        runs: [
          {
            run: {
              run_id: 'run-2', schedule_name: 'daily', status: 'succeeded', kind: 'rerun', release_id: 'rel-1',
              created_at: '2026-12-26T01:00:00.000Z', completed_at: '2026-12-26T01:01:30.000Z',
            },
            earlier_runs: [{
              run_id: 'run-0', schedule_name: 'daily', status: 'failed', kind: 'cron', release_id: 'rel-1',
              created_at: '2026-12-26T00:00:00.000Z', completed_at: '2026-12-26T00:00:20.000Z',
            }],
            length_milliseconds: 3_000_000_000,
            node_time: {
              whole_milliseconds: 130_000,
              continuo: { milliseconds: 2_000 },
              kubernetes: { milliseconds: 0 },
              runtime: { unknown: true },
              warehouse: { milliseconds: 80_000, unknown: true },
              no_breakdown_milliseconds: 9_000,
              unknown_milliseconds: 39_000,
              whole_incomplete: true,
            },
          },
          {
            run: {
              run_id: 'run-1', schedule_name: 'daily', status: 'failed', kind: 'manual', failure_reason: 'empty_selection',
              created_at: '2026-12-25T01:00:00.000Z', completed_at: '2026-12-25T01:00:01.000Z',
            },
          },
        ],
        nodes: [
          {
            project_name: 'shop', schema_name: 'analytics', table_name: 'orders', node_type: 'dbt-model', runs: 5,
            whole_milliseconds: { value: 3_000_000_000, runs: 5 },
            continuo_milliseconds: { value: 0, runs: 5 },
            warehouse_milliseconds: { value: 21_000, runs: 3 },
          },
          { project_name: 'shop', schema_name: 'analytics', table_name: 'broken', node_type: 'python-node' },
        ],
      });

      const res = await request(app).get('/api/schedules/daily/performance');

      expect(res.status).toBe(200);
      expect(res.body).toEqual({
        runs: [
          {
            run_id: 'run-2', schedule_name: 'daily', kind: 'rerun', status: 'succeeded', failure_reason: null, release_id: 'rel-1',
            created_at: '2026-12-26T01:00:00.000Z', completed_at: '2026-12-26T01:01:30.000Z',
            earlier_runs: [{
              run_id: 'run-0', schedule_name: 'daily', kind: 'cron', status: 'failed', failure_reason: null, release_id: 'rel-1',
              created_at: '2026-12-26T00:00:00.000Z', completed_at: '2026-12-26T00:00:20.000Z',
            }],
            length_milliseconds: 3_000_000_000,
            node_time: {
              whole_milliseconds: 130_000,
              continuo: { milliseconds: 2_000, unknown: false },
              kubernetes: { milliseconds: 0, unknown: false },
              runtime: { milliseconds: null, unknown: true },
              warehouse: { milliseconds: 80_000, unknown: true },
              no_breakdown_milliseconds: 9_000,
              unknown_milliseconds: 39_000,
              whole_incomplete: true,
            },
          },
          {
            run_id: 'run-1', schedule_name: 'daily', kind: 'manual', status: 'failed', failure_reason: 'empty_selection', release_id: null,
            created_at: '2026-12-25T01:00:00.000Z', completed_at: '2026-12-25T01:00:01.000Z',
            // A run-controller that does not know these two fields sends neither.
            earlier_runs: [], length_milliseconds: null,
            node_time: null,
          },
        ],
        nodes: [
          {
            project_name: 'shop', schema_name: 'analytics', table_name: 'orders', node_type: 'dbt-model', runs: 5,
            whole_milliseconds: { value: 3_000_000_000, runs: 5 },
            continuo_milliseconds: { value: 0, runs: 5 },
            kubernetes_milliseconds: null,
            runtime_milliseconds: null,
            warehouse_milliseconds: { value: 21_000, runs: 3 },
            no_breakdown_milliseconds: null,
          },
          {
            project_name: 'shop', schema_name: 'analytics', table_name: 'broken', node_type: 'python-node', runs: 0,
            whole_milliseconds: null, continuo_milliseconds: null, kubernetes_milliseconds: null,
            runtime_milliseconds: null, warehouse_milliseconds: null, no_breakdown_milliseconds: null,
          },
        ],
      });
    });

    it.each([
      ['', 14],
      ['?runs=7', 7],
      ['?runs=30', 30],
      ['?runs=500', 30],
      ['?runs=0', 14],
      ['?runs=many', 14],
    ])('asks for the last runs the query "%s" names: %i', async (query, runs) => {
      const { app, sent } = performanceApp({});

      const res = await request(app).get(`/api/schedules/daily%20load/performance${query}`);

      expect(res.body).toEqual({ runs: [], nodes: [] });
      expect(sent).toEqual([{ schedule_name: 'daily load', runs }]);
    });

    it("answers a refused read with the status and the words of run-controller", async () => {
      const refused = Object.assign(new Error('3 INVALID_ARGUMENT: schedule_name is required'), {
        code: grpc.status.INVALID_ARGUMENT, details: 'schedule_name is required', metadata: new grpc.Metadata(),
      });
      const { app } = performanceApp(refused);

      const res = await request(app).get('/api/schedules/daily/performance');

      expect(res.status).toBe(400);
      expect(res.body).toEqual({ error: 'schedule_name is required' });
    });
  });

  it('UpsertSchedule request carries expected_version as an int64 at field 6, above 2^31 and at 0', () => {
    const method = runMethod('UpsertSchedule');
    const sent = {
      schedule_name: 'daily', cron: '0 1 * * *', timezone: 'Europe/Paris', description: 'Runs daily', paused: true,
    };
    // The wire form of the field: tag 0x30 (field 6, varint), then 2^31 as the
    // five-byte varint a 32-bit integer could not hold.
    expect([...method.requestSerialize({ schedule_name: 's', expected_version: 2 ** 31 })])
      .toEqual([0x0a, 1, 0x73, 0x30, 0x80, 0x80, 0x80, 0x80, 0x08]);
    // Zero, the default of a proto3 field, reads back as '0' whether it is on
    // the wire or left out of it.
    expect(method.requestDeserialize(Buffer.from([0x0a, 1, 0x73])).expected_version).toBe('0');
    expect(method.requestDeserialize(method.requestSerialize({ schedule_name: 's', expected_version: 0 })).expected_version)
      .toBe('0');

    // int64 is loaded as a string: the value comes back whole, not truncated.
    for (const version of [0, 3, 2 ** 31 - 1, 2 ** 31, 3_000_000_000, Number.MAX_SAFE_INTEGER]) {
      expect(requestRoundTrip('UpsertSchedule', { ...sent, expected_version: version }))
        .toEqual({ ...sent, expected_version: String(version) });
    }
    expect(requestRoundTrip('UpsertSchedule', sent)).toEqual({ ...sent, expected_version: '0' });
  });

  it('DeleteSchedule request round-trips schedule_name', () => {
    expect(requestRoundTrip('DeleteSchedule', { schedule_name: 'daily' })).toEqual({ schedule_name: 'daily' });
  });

  it('PreviewSchedule request carries cron as field 1 and timezone as field 2', () => {
    const method = runMethod('PreviewSchedule');
    expect([...method.requestSerialize({ cron: 'c', timezone: 'z' })]).toEqual([0x0a, 1, 0x63, 0x12, 1, 0x7a]);
    expect(requestRoundTrip('PreviewSchedule', { cron: '0 1 * * *', timezone: 'Europe/Paris' }))
      .toEqual({ cron: '0 1 * * *', timezone: 'Europe/Paris' });
  });

  it('the cron routes send and read the field names the proto declares', async () => {
    // Each fake RPC passes its request and its response through the real
    // serializers, so a misspelled field is dropped and an assertion sees the
    // default, and an int64 reaches the route as the string the wire gives.
    const sent: Record<string, Record<string, unknown>[]> = {};
    const through = (rpc: string, req: any, res: Record<string, unknown>) => {
      const m = runMethod(rpc);
      (sent[rpc] ??= []).push(m.requestDeserialize(m.requestSerialize(req)));
      return m.responseDeserialize(m.responseSerialize(res));
    };
    const at = (iso: string) => ({ seconds: Date.parse(iso) / 1000, nanos: 0 });
    const client = {
      previewSchedule: (req: any, cb: any) => cb(null, through('PreviewSchedule', req, {
        cron_words: 'every day at 01:00', next_fire_times: [at('2026-10-28T00:00:00Z')],
      })),
      upsertSchedule: (req: any, _md: unknown, cb: any) => cb(null, through('UpsertSchedule', req, {
        schedule: {
          schedule_name: 'daily', cron: '0 1 * * *', timezone: 'Europe/Paris', description: 'Runs daily', paused: false,
          next_fire_at: at('2026-10-28T00:00:00Z'), version: 3_000_000_001, updated_by: 'alice@example.com',
          updated_at: at('2026-10-27T12:02:00Z'),
        },
        next_fire_times: [at('2026-10-28T00:00:00Z')],
      })),
      deleteSchedule: (req: any, _md: unknown, cb: any) => cb(null, through('DeleteSchedule', req, {})),
    };
    const app = express();
    app.use(express.json());
    app.use('/api/schedules', createSchedulesRouter(client as any));

    const preview = await request(app).get('/api/schedules/cron-preview').query({ cron: '0 1 * * *', timezone: 'Europe/Paris' });
    const put = await request(app).put('/api/schedules/daily/cron').send({
      cron: '0 1 * * *', timezone: 'Europe/Paris', description: 'Runs daily', paused: true, expected_version: 3_000_000_000,
    });
    const zero = await request(app).put('/api/schedules/daily/cron').send({ cron: '@daily', timezone: 'UTC' });
    const del = await request(app).delete('/api/schedules/daily/cron');

    expect(sent.PreviewSchedule).toEqual([{ cron: '0 1 * * *', timezone: 'Europe/Paris' }]);
    expect(preview.body).toEqual({ cron_words: 'every day at 01:00', next_fire_times: ['2026-10-28T00:00:00.000Z'] });
    expect(sent.UpsertSchedule).toEqual([
      {
        schedule_name: 'daily', cron: '0 1 * * *', timezone: 'Europe/Paris', description: 'Runs daily', paused: true,
        expected_version: '3000000000',
      },
      { schedule_name: 'daily', cron: '@daily', timezone: 'UTC', description: '', paused: false, expected_version: '0' },
    ]);
    expect(put.status).toBe(200);
    expect(put.body.schedule).toEqual({
      schedule_name: 'daily', cron: '0 1 * * *', timezone: 'Europe/Paris', description: 'Runs daily', paused: false,
      next_fire_at: '2026-10-28T00:00:00.000Z', version: 3_000_000_001, updated_by: 'alice@example.com',
      updated_at: '2026-10-27T12:02:00.000Z',
    });
    expect(zero.status).toBe(200);
    expect(sent.DeleteSchedule).toEqual([{ schedule_name: 'daily' }]);
    expect(del.status).toBe(204);
  });

  it('ListRunAttempts request round-trips run_id, task_id and paging', () => {
    expect(requestRoundTrip('ListRunAttempts', {
      run_id: 'run-abc-123', task_id: 'task-7', page_size: 200, page_offset: 400,
    })).toEqual({ run_id: 'run-abc-123', task_id: 'task-7', page_size: 200, page_offset: 400 });
  });

  it("ListTasks response decodes a task's attempt from field 9", () => {
    const resp = decodeResponse('ListTasks', [0x0a, 0x02, 0x48, 0x02]);
    expect(resp.tasks).toHaveLength(1);
    expect(resp.tasks[0].attempt).toBe(2);
    expect(Object.keys(resp.tasks[0]).filter(k => k.startsWith('retry'))).toEqual([]);
  });

  it('ListNodeTasks response decodes attempt (field 7), failure_class (field 17) and failure_reason (field 18)', () => {
    const nodeTask = [
      0x38, 3, // attempt = 3
      0x8a, 0x01, 4, ...Buffer.from('user'), // failure_class = "user" (field 17, wire type 2)
      0x92, 0x01, 3, ...Buffer.from('oom'), // failure_reason = "oom" (field 18, wire type 2)
    ];
    const resp = decodeResponse('ListNodeTasks', [0x0a, nodeTask.length, ...nodeTask]);
    expect(resp.tasks).toHaveLength(1);
    expect(resp.tasks[0].attempt).toBe(3);
    expect(resp.tasks[0].failure_class).toBe('user');
    expect(resp.tasks[0].failure_reason).toBe('oom');
    expect(resp).not.toHaveProperty('runs');
  });

  it('ListRunAttempts response decodes every attempt', () => {
    const method = runMethod('ListRunAttempts');
    const attempt = {
      task_id: 'task-1', project_name: 'core', attempt: 2, job_name: 'core-sales-orders-2', status: 'failed',
      failure_class: 'user_code', failure_reason: 'compile_error', exit_code: 1,
      dispatched_at: { seconds: '100', nanos: 0 },
      queued_at: { seconds: '101', nanos: 0 },
      started_at: { seconds: '105', nanos: 0 },
      finished_at: { seconds: '125', nanos: 0 },
      execution_seconds: 19.5,
      error_message: 'boom',
      log_s3_key: 'logs/task-1-2.log',
      run_results_uri: 'run-results/task-1-2.json',
      dependents_check: {
        drop_semantics: 'cascade', completeness: 'complete', checked: true,
        dependents: [{ schema: 'bi', name: 'fx_rates_report', kind: 'view', owner: 'bi_owner', depth: 2, allowed: false }],
        drops: [{ schema: 'bi', name: 'fx_rates_report', kind: 'view', outcome: 'failed', error: 'Access Denied' }],
      },
      telemetry: {
        stages: [
          { stage: 'continuo_wait', state: 'ended', milliseconds: '400' },
          { stage: 'kubernetes_wait', state: 'ended', milliseconds: '600' },
          { stage: 'kubernetes_start', state: 'ended', milliseconds: '4000' },
          { stage: 'runtime_start', state: 'ended', milliseconds: '3200' },
          { stage: 'warehouse_time', state: 'ended', milliseconds: '15800' },
          { stage: 'runtime_work', state: 'ended', milliseconds: '1000' },
          { stage: 'continuo_end', state: 'ended', milliseconds: '300' },
        ],
        whole_milliseconds: '25300',
        task_ready_at: null,
        job_created_at: { seconds: '100', nanos: 400_000_000 },
        pod_has_machine_at: { seconds: '101', nanos: 0 },
        end_recorded_at: { seconds: '125', nanos: 300_000_000 },
        pod_name: 'core-sales-orders-2-x7k2p',
        machine_name: 'machine-a',
        main_container_started_at: { seconds: '105', nanos: 0 },
        code_started_at: { seconds: '108', nanos: 700_000_000 },
        runtime_exited_at: { seconds: '125', nanos: 0 },
        // A number that was measured, a 0 included, stands on the wire: the loader
        // names it in a field of its own too. One that was not measured has neither.
        cpu_time_milliseconds: '0',
        _cpu_time_milliseconds: 'cpu_time_milliseconds',
        memory_peak_bytes: '412876800',
        _memory_peak_bytes: 'memory_peak_bytes',
        query_totals: [
          { kind: 'SELECT', count: '311', milliseconds: 15_500.5, rows: '1204', _rows: 'rows' },
          { kind: 'CREATE', count: '1', milliseconds: 299.5 },
        ],
      },
    };
    const second = {
      ...attempt, task_id: 'task-2', attempt: 0, status: 'running', dependents_check: null,
      telemetry: {
        stages: [
          { stage: 'continuo_lease_wait', state: 'ended', milliseconds: '3000' },
          { stage: 'continuo_wait', state: 'current', milliseconds: '2000' },
        ],
        whole_milliseconds: '5000',
        task_ready_at: { seconds: '97', nanos: 0 },
        job_created_at: null,
        pod_has_machine_at: null,
        end_recorded_at: null,
        pod_name: '',
        machine_name: '',
        main_container_started_at: null,
        code_started_at: null,
        runtime_exited_at: null,
        query_totals: [],
      },
    };
    const resp = method.responseDeserialize(method.responseSerialize({
      attempts: [attempt, second], total_count: 2,
    }));
    expect(resp.total_count).toBe(2);
    expect(resp.attempts).toEqual([attempt, second]);
  });

  it('RunService client constructor exists', () => {
    expect(Messages.RunService).toBeTypeOf('function');
  });
});
