import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import request from 'supertest';
import type { Express } from 'express';
import { createApp } from '../../src/server/app';
import { buildAuth } from '../../src/server/auth';
import { createGrpcClient } from '../../src/server/clients/grpc-client';
import { createGrpcGraphClient } from '../../src/server/clients/grpc-graph-client';
import { createRemediationClient } from '../../src/server/clients/remediation-client';
import { createExecutionClient } from '../../src/server/clients/execution-client';
import { startMockBackend, type MockBackend } from '../../dev/mock-backend';
import { buildMockState, MOCK_REJECTED_RELEASE_ID, MOCK_RELEASE_ID, type MockState } from '../../dev/mock-scenarios';
import { EXTERNAL_INTO_ONE_BOX_GRAPH } from '../client/fixtures/schedule-graphs';

// The mock of the ui's API, read the way `npm run dev:mock` reads it: the
// real ui server, over real gRPC clients, against the fake services.
let backend: MockBackend;
let app: Express;
let state: MockState;

beforeAll(async () => {
  state = buildMockState(Date.parse('2026-12-05T12:00:00.250Z'));
  backend = await startMockBackend(state, {
    runController: 'localhost:0', remediation: 'localhost:0', catalog: 'localhost:0', releaseController: 'localhost:0',
    execution: 'localhost:0',
  });
  const auth = await buildAuth({ mode: 'dev' });
  app = createApp(
    createGrpcClient(`localhost:${backend.ports.runController}`),
    createGrpcGraphClient(`localhost:${backend.ports.catalog}`),
    auth.app,
    'config/cancel-config.json',
    `http://localhost:${backend.ports.releaseController}`,
    false,
    createRemediationClient(`localhost:${backend.ports.remediation}`),
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    createExecutionClient(`localhost:${backend.ports.execution}`),
  );
});

afterAll(() => backend.stop());

const runIdOf = async (name: string): Promise<string> => {
  const res = await request(app).get('/api/schedules');
  return res.body.schedules.find((s: any) => s.schedule_name === name).last_run_id;
};

describe('the mock of the ui API', () => {
  it('lists every schedule case, with its last run', async () => {
    const res = await request(app).get('/api/schedules');
    expect(res.status).toBe(200);
    const rows = res.body.schedules.map((s: any) => [s.schedule_name, s.last_run_status, s.has_active_run, s.model_count]);
    expect(rows).toEqual([
      ['daily', 'succeeded', false, 46],
      ['hourly', 'running', true, 46],
      ['crm', 'succeeded', false, 4],
      ['sources', 'succeeded', false, 3],
      ['orders', 'succeeded', false, 3],
      ['billing', 'succeeded', false, 4],
      ['large', 'succeeded', false, 491],
      ['ad-hoc', '', false, 2],
    ]);
  });

  it('serves the workers page: a connected worker, one not ready, a disconnected one and one whose lease ran out', async () => {
    const res = await request(app).get('/api/workers');
    expect(res.status).toBe(200);
    expect(res.body.read_at).toBe('2026-12-05T12:00:00.250Z');
    const rows = res.body.workers.map((w: any) => [
      w.tenant_id, w.worker_id, w.connected, w.disconnected_since, w.clock_offset_seconds, w.takeovers,
    ]);
    expect(rows).toEqual([
      ['acme', 'analytics', true, null, 0.4, 0],
      ['acme', 'reporting', true, null, -0.2, 0],
      ['acme', 'finance', false, '2026-12-05T11:20:00.250Z', null, 0],
      ['globex', 'warehouse', false, null, -12.3, 1],
    ]);
    expect(res.body.workers[0].version).toBe('0.27.0');
    expect(res.body.workers[0].held_by_instance).toBe('execution-controller-0');
    expect(res.body.workers[0].checks.every((c: any) => c.passed)).toBe(true);
    expect([res.body.workers[1].ready, res.body.workers[1].failed_check]).toEqual([false, 'warehouse']);
    expect(res.body.workers[1].checks.find((c: any) => c.check === 'warehouse').problem).toContain('do not share the candidate schemas');
    expect(res.body.workers[2].checks.find((c: any) => c.check === 'network_policy')).toMatchObject({ off: true, passed: false });
  });

  // runAt is when the worker's Kubernetes permissions check last ran: a check
  // the worker runs, unlike the pause it watches.
  const runAt = (checks: { check: string; checked_at: string | null }[]) =>
    checks.find((c) => c.check === 'kubernetes_permissions')!.checked_at!;

  it('runs a worker\'s checks again, and answers 404 for a worker it does not hold', async () => {
    const before = runAt((await request(app).get('/api/workers')).body.workers[0].checks);
    expect((await request(app).post('/api/workers/acme/analytics/checks')).status).toBe(202);
    const after = runAt((await request(app).get('/api/workers')).body.workers[0].checks);
    expect(new Date(after).getTime()).toBeGreaterThan(new Date(before).getTime());
    expect((await request(app).post('/api/workers/acme/nobody/checks')).status).toBe(404);
  });

  it('serves a running attempt\'s live output: its start, then a line at a time, from a cursor too', async () => {
    const client = createExecutionClient(`localhost:${backend.ports.execution}`);
    const read = (after: string, count: number) =>
      new Promise<any[]>((resolve) => {
        const events: any[] = [];
        const watch = client.watchOutput({ task_id: 't-1', attempt: 0, after });
        watch.on('error', () => {});
        watch.on('data', (ev) => {
          events.push(ev);
          if (events.length === count) {
            watch.cancel();
            resolve(events);
          }
        });
      });
    const first = await read('', 5);
    expect(first.map((e) => e.event)).toEqual(['accepted', 'connection', 'container_started', 'printed', 'printed']);
    expect(Buffer.from(first[3].printed.data).toString()).toBe('Running with dbt=1.9.4\n');
    expect(first[4].printed.offset).toBe(String(Buffer.byteLength('Running with dbt=1.9.4\n')));
    const again = await read(first[3].printed.cursor, 3);
    expect(again[2].printed).toMatchObject({ cursor: first[4].printed.cursor, offset: first[4].printed.offset });
  });

  it('serves the live numbers of the attempts that run: one sends query after query, and one waits for a long query', async () => {
    const { attempts } = (await request(app).get(`/api/runs/${await runIdOf('hourly')}/attempts?limit=200&offset=0`)).body;
    const client = createExecutionClient(`localhost:${backend.ports.execution}`);
    // What a viewer holds once the second numbers of the attempt have come.
    const read = ({ task_id, attempt }: any) =>
      new Promise<any>((resolve) => {
        const told: any = { queries: null, numbers: [] };
        const watch = client.watchOutput({ task_id, attempt, after: '' });
        watch.on('error', () => {});
        watch.on('data', (ev) => {
          if (ev.event === 'queries') told.queries = ev.queries.queries;
          if (ev.event !== 'numbers') return;
          expect(told.queries).not.toBeNull();
          told.numbers.push(ev.numbers);
          if (told.numbers.length < 2) return;
          watch.cancel();
          resolve(told);
        });
      });
    const running = attempts.filter((a: any) => a.status === 'running');
    const told = await Promise.all(running.map(read));

    const timeOf = (n: any) =>
      Number(n.runtime_start_milliseconds) + Number(n.warehouse_time_milliseconds) + Number(n.runtime_work_milliseconds);
    told.forEach(({ queries, numbers: [first, second] }, i) => {
      // The numbers go on from the time run-controller tells, and a second later they tell more.
      const { milliseconds: runtime } = running[i].telemetry.stages.find((s: any) => s.stage === 'runtime');
      expect(timeOf(first)).toBeGreaterThanOrEqual(runtime);
      expect(timeOf(second) - timeOf(first)).toBeGreaterThan(900);
      expect(Number(second.cpu_time_milliseconds)).toBeGreaterThan(0);
      expect(Number(second.memory_peak_bytes)).toBeGreaterThanOrEqual(Number(second.memory_bytes));
      expect(second.stage).toBe(second.waiting ? 'warehouse_time' : 'runtime_work');
      // Only the queries that ended are listed and counted.
      expect(second.query_totals.reduce((sum: number, t: any) => sum + Number(t.count), 0)).toBe(queries.length);
      if (second.waiting) expect(Number(second.waiting.position)).toBe(queries.length + 1);
    });
    const [oneAfterTheOther, inALongQuery] = told;
    expect(oneAfterTheOther.queries.length).toBeGreaterThan(5);
    expect(inALongQuery.queries.map((q: any) => q.kind)).toEqual(['SELECT', 'SELECT', 'BEGIN']);
    expect(inALongQuery.numbers[1].waiting).toMatchObject({ position: '4', kind: 'CREATE' });
    expect(inALongQuery.numbers[1].waiting.milliseconds).toBeGreaterThan(30_000);
  });

  it('serves the live numbers of the attempts of a run that run in one read, as their live output tells them', async () => {
    const runId = await runIdOf('hourly');
    const { tasks } = (await request(app).get(`/api/runs/${runId}/tasks?limit=200&offset=0`)).body;
    const running = tasks.filter((t: any) => t.status === 'running');
    const { attempts } = (await request(app).get(`/api/runs/${runId}/live-numbers`)).body;
    expect(attempts.map((a: any) => [a.task_id, a.attempt])).toEqual(running.map((t: any) => [t.task_id, t.attempt]));
    const [oneAfterTheOther, inALongQuery] = attempts;
    expect(oneAfterTheOther.queries.length).toBeGreaterThan(5);
    expect(inALongQuery).toMatchObject({ stage: 'warehouse_time', waiting: { position: 4, kind: 'CREATE' }, at: expect.any(String) });
    expect(inALongQuery.queries.map((q: any) => q.kind)).toEqual(['SELECT', 'SELECT', 'BEGIN']);
    expect((await request(app).get(`/api/runs/${await runIdOf('daily')}/live-numbers`)).body).toEqual({ attempts: [] });
  });

  it('serves a schedule graph in the execution order of its fixture', async () => {
    const res = await request(app).get('/api/schedules/crm/graph');
    expect(res.status).toBe(200);
    expect(res.body.edges).toEqual(EXTERNAL_INTO_ONE_BOX_GRAPH.edges);
    expect(res.body.nodes.map((n: any) => [n.node_id, n.schedule_name])).toEqual([
      ['.raw.crm_accounts', ''],
      ['crm.analytics.accounts_clean', 'crm'],
      ['crm.analytics.contacts_clean', 'crm'],
      ['crm.analytics.pipeline_daily', 'crm'],
      ['finance.analytics.bookings_monthly', 'crm'],
    ]);
  });

  it('marks the dormant nodes, with the last run of the one that ran', async () => {
    const res = await request(app).get('/api/schedules/orders/graph');
    const dormant = res.body.nodes.filter((n: any) => n.dormant).map((n: any) => [n.node_id, n.last_run_at]);
    expect(dormant).toEqual([
      ['orders.analytics.orders_backfill', '2026-11-30T09:12:00Z'],
      ['orders.analytics.legacy_customers', null],
    ]);
  });

  it('pages the past runs of daily, newest first, one failed and one cancelled', async () => {
    const first = await request(app).get('/api/schedules/daily/runs?limit=10&offset=0');
    expect(first.body.total_count).toBe(12);
    expect(first.body.runs).toHaveLength(10);
    const created = first.body.runs.map((r: any) => r.created_at);
    expect([...created].sort().reverse()).toEqual(created);
    const statuses = first.body.runs.map((r: any) => r.status);
    expect(statuses.filter((s: string) => s === 'failed')).toHaveLength(1);
    expect(statuses.filter((s: string) => s === 'cancelled')).toHaveLength(1);
    const second = await request(app).get('/api/schedules/daily/runs?limit=10&offset=10');
    expect(second.body.runs).toHaveLength(2);
    // run-controller gives the two times of a run to the millisecond, in the list as on the run itself.
    const { run_id, created_at, completed_at } = first.body.runs[0];
    expect(created_at).toMatch(/\.250Z$/);
    expect((await request(app).get(`/api/runs/${run_id}`)).body).toMatchObject({ created_at, completed_at });
  });

  it('skips every node downstream of the failed node of a failed run', async () => {
    const runs = await request(app).get('/api/schedules/daily/runs?limit=10&offset=0');
    const failedRun = runs.body.runs.find((r: any) => r.status === 'failed');
    const graph = await request(app).get(`/api/runs/${failedRun.run_id}/graph`);
    const statusOf = new Map(graph.body.nodes.map((n: any) => [n.node_id, n.status]));
    const failedNode = graph.body.nodes.find((n: any) => n.status === 'failed').node_id;
    const readers = graph.body.edges.filter((e: any) => e.from_node_id === failedNode).map((e: any) => e.to_node_id);
    expect(readers.length).toBeGreaterThan(0);
    expect(readers.every((id: string) => statusOf.get(id) === 'skipped')).toBe(true);
  });

  it('serves the live run of hourly with its tasks and a retried attempt', async () => {
    const runId = await runIdOf('hourly');
    const run = await request(app).get(`/api/runs/${runId}`);
    expect(run.body).toMatchObject({ run_id: runId, status: 'running', completed_at: null });
    const tasks = await request(app).get(`/api/runs/${runId}/tasks?limit=200&offset=0`);
    expect(tasks.body.total_count).toBe(46);
    const counts = tasks.body.tasks.reduce((acc: Record<string, number>, t: any) => ({ ...acc, [t.status]: (acc[t.status] ?? 0) + 1 }), {});
    expect(counts).toEqual({ succeeded: 18, running: 2, queued: 1, pending: 25 });
    const attempts = await request(app).get(`/api/runs/${runId}/attempts?limit=200&offset=0`);
    expect(attempts.body.attempts.filter((a: any) => a.failure_reason === 'oom_killed')).toHaveLength(1);
  });

  // The stages of an attempt, each with its state unless it ended.
  const stagesOf = (a: any): string[] =>
    a.telemetry.stages.map((s: any) => (s.state === 'ended' ? s.stage : `${s.stage} ${s.state}`));
  const BEFORE_RUNTIME = ['continuo_wait', 'kubernetes_wait', 'kubernetes_start'];
  const SPLIT_RUNTIME = ['runtime_start', 'warehouse_time', 'runtime_work'];

  it('serves where the time of each attempt of the live run went, in every case the page draws', async () => {
    const runId = await runIdOf('hourly');
    const { attempts } = (await request(app).get(`/api/runs/${runId}/attempts?limit=200&offset=0`)).body;
    const taskOf = (reason: string) => {
      const { task_id } = attempts.find((a: any) => a.failure_reason === reason);
      return attempts.filter((a: any) => a.task_id === task_id);
    };
    expect(taskOf('oom_killed').map(stagesOf)).toEqual([
      ['continuo_lease_wait', ...BEFORE_RUNTIME, ...SPLIT_RUNTIME, 'continuo_end'],
      [...BEFORE_RUNTIME, 'runtime current'],
    ]);
    expect(taskOf('node_lost').map(stagesOf)).toEqual([
      ['continuo_lease_wait', ...BEFORE_RUNTIME, 'runtime unknown', 'continuo_end unknown'],
      [...BEFORE_RUNTIME, 'runtime current'],
    ]);
    expect(attempts.filter((a: any) => a.status === 'queued').map(stagesOf)).toEqual([
      ['continuo_lease_wait', 'continuo_wait', 'kubernetes_wait current'],
    ]);
    // The stages add up to the whole time, unless one of them is unknown.
    for (const { status, telemetry } of attempts) {
      expect(telemetry.end_recorded_at === null).toBe(['dispatched', 'queued', 'running'].includes(status));
      const known = telemetry.stages.reduce((sum: number, s: any) => sum + (s.milliseconds ?? 0), 0);
      if (telemetry.stages.every((s: any) => s.state !== 'unknown')) expect(telemetry.whole_milliseconds).toBe(known);
      else expect(telemetry.whole_milliseconds).toBeGreaterThanOrEqual(known);
      // run-controller names a pod once it has a machine, and both together.
      if (telemetry.stages.some((s: any) => s.stage === 'kubernetes_start')) {
        expect(telemetry.pod_name).toMatch(/^[a-z0-9-]+$/);
        expect(telemetry.machine_name).toMatch(/^worker-\d$/);
      } else expect(telemetry).toMatchObject({ pod_name: null, machine_name: null });
    }
  });

  it("serves a node's history with the attempts of each task, of the oldest ones no more than their runtime", async () => {
    const { tasks } = (await request(app).get('/api/nodes/crm/analytics/accounts_clean/runs')).body;
    expect(tasks.map((t: any) => t.attempts.map(stagesOf))).toEqual([
      [['continuo_lease_wait', ...BEFORE_RUNTIME, ...SPLIT_RUNTIME, 'continuo_end']],
      [['continuo_lease_wait unknown', ...BEFORE_RUNTIME.map((stage) => `${stage} unknown`), 'runtime', 'continuo_end']],
    ]);
    expect(tasks[1].attempts[0].telemetry).toMatchObject({ pod_name: null, machine_name: null });
  });

  it('serves the chart of a node: runs that took different times, and the medians of its last 10 that succeeded', async () => {
    const { tasks, medians } = (await request(app).get('/api/nodes/core/analytics/daily_transactions/runs')).body;
    const wholeOf = (t: any) => t.attempts[0]?.telemetry.whole_milliseconds;
    const succeeded = tasks.filter((t: any) => t.task_status === 'succeeded');
    expect(succeeded.length).toBeGreaterThan(10);
    expect(new Set(succeeded.map(wholeOf)).size).toBe(succeeded.length);
    // Of one of the 10, the oldest run of hourly, nobody told the first stages, so its whole
    // time is not known.
    const known = succeeded.slice(0, 10).filter((t: any) => !stagesOf(t.attempts[0]).includes('continuo_lease_wait unknown'));
    expect(known).toHaveLength(9);
    expect(medians.runs).toBe(10);
    expect(medians.whole_milliseconds).toEqual({ value: known.map(wholeOf).sort((a: number, b: number) => a - b)[4], runs: 9 });
    expect(medians.stages.map((s: any) => s.stage)).toEqual(['continuo_lease_wait', ...BEFORE_RUNTIME, ...SPLIT_RUNTIME, 'runtime', 'continuo_end']);
    expect(medians.cpu_time_milliseconds.value).toBeGreaterThan(0);
    expect(medians.memory_peak_bytes.value).toBeGreaterThan(0);
  });

  it('serves the performance of a schedule: the last times it got to its end with their node time, and its nodes, the slowest first', async () => {
    const { runs, nodes } = (await request(app).get('/api/schedules/daily/performance')).body;
    // Of its 12 past runs nobody finished the failed one and the cancelled one.
    expect(runs).toHaveLength(10);
    expect(new Set(runs.map((r: any) => [r.kind, r.status, r.earlier_runs.length].join()))).toEqual(new Set(['cron,succeeded,0']));
    expect(new Set(runs.map((r: any) => r.length_milliseconds)).size).toBeGreaterThan(5);
    for (const { node_time: time } of runs) {
      const known = [time.continuo, time.kubernetes, time.runtime, time.warehouse].map((s: any) => s.milliseconds ?? 0);
      expect(known.reduce((a: number, b: number) => a + b, 0) + (time.no_breakdown_milliseconds ?? 0) + time.unknown_milliseconds)
        .toBe(time.whole_milliseconds);
    }
    expect(nodes).toHaveLength(46);
    const medians = nodes.map((n: any) => n.whole_milliseconds.value);
    expect(medians).toEqual([...medians].sort((a, b) => b - a));
    expect(nodes.some((n: any) => n.no_breakdown_milliseconds)).toBe(true);
    // Of the oldest run nobody told the first stages, so it has no whole time.
    expect(runs.map((r: any) => r.node_time.whole_incomplete)).toEqual([...Array(9).fill(false), true]);
    expect([nodes[0].whole_milliseconds.runs, nodes[0].runs]).toEqual([9, 10]);

    // The live run of hourly has not ended, and nobody finished its failed one.
    const hourly = (await request(app).get('/api/schedules/hourly/performance')).body;
    expect(hourly.runs.map((r: any) => r.status)).toEqual(['succeeded', 'succeeded']);

    expect((await request(app).get('/api/schedules/ad-hoc/performance')).body).toEqual({ runs: [], nodes: [] });
  });

  it('serves a failed run and the reruns and rebases that finished it as one, without the view outside the schedule they build again', async () => {
    const { runs, nodes } = (await request(app).get('/api/schedules/billing/performance?runs=30')).body;
    expect(runs).toHaveLength(30);
    const finishedLater = runs.filter((r: any) => r.earlier_runs.length > 0);
    expect(finishedLater.map((r: any) => [...r.earlier_runs, r].map((one: any) => `${one.kind} ${one.status}`))).toEqual([
      ['cron failed', 'rerun succeeded'],
      ['cron failed', 'rerun failed', 'rebase succeeded'],
    ]);
    const lengthOf = (r: any) => Date.parse(r.completed_at) - Date.parse(r.created_at);
    for (const r of finishedLater) {
      expect(r.length_milliseconds).toBe([...r.earlier_runs, r].reduce((sum: number, one: any) => sum + lengthOf(one), 0));
    }
    expect(nodes.map((n: any) => n.table_name).sort()).toEqual(['invoices', 'mrr_daily', 'seed_plans', 'subscriptions']);
    // A node has one time in each, though it ran in one of the runs only or in all of them.
    expect(new Set(nodes.map((n: any) => n.runs))).toEqual(new Set([30]));

    const graph = (await request(app).get(`/api/runs/${runs[0].run_id}/graph`)).body;
    const reason = 'rebuild: dropped by the load of analytics.seed_plans';
    expect(graph.nodes.filter((n: any) => n.plan_reason).map((n: any) => [n.node_id, n.schedule_name, n.plan_reason]))
      .toEqual([['exports.analytics.partner_export', 'ad-hoc', reason]]);
    const history = (await request(app).get('/api/nodes/exports/analytics/partner_export/runs')).body.tasks;
    expect(new Set(history.map((t: any) => `${t.schedule_name}: ${t.plan_reason}`))).toEqual(new Set([`billing: ${reason}`]));
    expect(new Set(history.map((t: any) => t.kind))).toEqual(new Set(['cron', 'rerun', 'rebase']));
  });

  it('serves the tag of an image, and of one Python node the whole reference its author gave', async () => {
    const tagOf = async (node: string) => (await request(app).get(`/api/nodes/${node}/runs`)).body.tasks[0].image_tag;
    expect(await tagOf('core/analytics/daily_transactions')).toBe('mock-1');
    expect(await tagOf('project-py/analytics/py_daily_kpis')).toBe('ghcr.io/acme/analytics-platform/py-daily-kpis:1.14.2');
  });

  // Every attempt of a run, each with its node and the answer for its queries.
  const queriesOfRun = async (runId: string) => {
    const { tasks } = (await request(app).get(`/api/runs/${runId}/tasks?limit=200&offset=0`)).body;
    const nodeOf = new Map(tasks.map((t: any) => [t.task_id, `${t.project_name}.${t.schema_name}.${t.table_name}`]));
    const { attempts } = (await request(app).get(`/api/runs/${runId}/attempts?limit=200&offset=0`)).body;
    return Promise.all(attempts.map(async (attempt: any) => {
      const answer = await request(app).get(`/api/attempts/${attempt.task_id}/${attempt.attempt}/queries`);
      return { node: nodeOf.get(attempt.task_id), attempt, answer: answer.body };
    }));
  };
  const runOfDaily = async (daysAgo: number): Promise<string> =>
    (await request(app).get('/api/schedules/daily/runs?limit=12&offset=0')).body.runs[daysAgo - 1].run_id;
  const usedBy = ({ attempt: { telemetry } }: any) =>
    [telemetry.cpu_time_milliseconds, telemetry.memory_peak_bytes, telemetry.query_count];

  it('serves what each ended attempt used, and its queries, which add up to its warehouse time', async () => {
    const attempts = await queriesOfRun(await runOfDaily(1));
    const listed = attempts.filter((a) => a.answer.state === 'listed');
    expect(listed).toHaveLength(45);
    for (const { attempt, answer } of listed) {
      const { telemetry } = attempt;
      const stage = (name: string) => telemetry.stages.find((s: any) => s.stage === name).milliseconds;
      const sum = (key: string) => answer.totals.reduce((total: number, t: any) => total + t[key], 0);
      expect(sum('milliseconds')).toBeCloseTo(stage('warehouse_time'), 3);
      expect([sum('count'), telemetry.query_count]).toEqual([answer.total_count, answer.total_count]);
      expect(telemetry.cpu_time_milliseconds).toBeGreaterThan(0);
      expect(telemetry.memory_peak_bytes).toBeGreaterThan(100 * 1024 * 1024);
      expect(telemetry.memory_limit_bytes).toBeGreaterThanOrEqual(telemetry.memory_peak_bytes);
      // Every query lies within the time the main container ran.
      const runtime = stage('runtime_start') + stage('warehouse_time') + stage('runtime_work');
      for (const q of answer.queries) expect(q.sent_after_milliseconds + q.milliseconds).toBeLessThanOrEqual(runtime);
      // The pod told when the container started, when the runtime exited, and when the code started:
      // after every query the runtime sent before it, and before every other one.
      const [started, code, exited] = [telemetry.main_container_started_at, telemetry.code_started_at, telemetry.runtime_exited_at].map(Date.parse);
      expect([started, exited - started]).toEqual([Date.parse(attempt.started_at), runtime]);
      for (const q of answer.queries) expect(q.before_code_start).toBe(started + q.sent_after_milliseconds < code);
    }
  });

  it('serves the slowest 300 of a node that sends 312 queries, in the order they were sent', async () => {
    const attempts = await queriesOfRun(await runOfDaily(1));
    const cut = attempts.filter((a) => a.answer.total_count > a.answer.queries.length);
    expect(cut.map((a) => [a.node, a.answer.state, a.answer.queries.length, a.answer.total_count])).toEqual([
      ['finance.analytics.ltv_cac_by_channel_cohort', 'listed', 300, 312],
    ]);
    const [{ answer: { queries, totals } }] = cut;
    const positions = queries.map((q: any) => q.position);
    expect(positions).toEqual([...positions].sort((a, b) => a - b));
    const shown = queries.reduce((sum: number, q: any) => sum + q.milliseconds, 0);
    const all = totals.reduce((sum: number, t: any) => sum + t.milliseconds, 0);
    const fastestShown = Math.min(...queries.map((q: any) => q.milliseconds));
    expect((all - shown) / 12).toBeLessThanOrEqual(fastestShown);
  });

  it('names the tables a Python node writes, and none of a dbt node', async () => {
    const attempts = await queriesOfRun(await runOfDaily(1));
    const tablesOf = (node: string) =>
      new Set(attempts.find((a) => a.node === node)!.answer.queries.map((q: any) => q.table));
    expect(tablesOf('project-py.analytics.py_daily_kpis')).toEqual(new Set([null, 'analytics.py_daily_kpis']));
    expect(tablesOf('core.analytics.daily_transactions')).toEqual(new Set([null]));
  });

  it('serves a node whose pod told the CPU time and the memory but no breakdown, as one on dbt v2 does', async () => {
    const attempts = await queriesOfRun(await runOfDaily(1));
    const untold = attempts.filter((a) => a.answer.state === 'no_breakdown');
    expect(untold.map((a) => [a.node, stagesOf(a.attempt)])).toEqual([
      ['marketing.analytics.channel_spend_summary', ['continuo_lease_wait', ...BEFORE_RUNTIME, 'runtime', 'continuo_end']],
    ]);
    expect(usedBy(untold[0])).toEqual([expect.any(Number), expect.any(Number), null]);
    expect(untold[0].answer).toEqual({ state: 'no_breakdown', queries: [], total_count: 0, totals: [] });
  });

  it('serves the failed query of a failed node', async () => {
    const failed = (await queriesOfRun(await runOfDaily(4))).filter((a) => a.attempt.status === 'failed');
    expect(failed).toHaveLength(1);
    expect(failed[0].answer.queries.filter((q: any) => q.failed)).toMatchObject([{ kind: 'CREATE', rows: null }]);
  });

  it('serves no list of a run older than a week, whose lists were deleted, but its totals', async () => {
    const statesOf = async (daysAgo: number) => {
      const attempts = await queriesOfRun(await runOfDaily(daysAgo));
      return [...new Set(attempts.map((a) => a.answer.state))].sort();
    };
    expect(await statesOf(7)).toEqual(['listed', 'no_breakdown']);
    expect(await statesOf(11)).toEqual(['deleted', 'no_breakdown']);
    const deleted = (await queriesOfRun(await runOfDaily(11))).filter((a) => a.answer.state === 'deleted');
    for (const { answer, attempt } of deleted) {
      expect(answer.queries).toEqual([]);
      expect(answer.total_count).toBe(attempt.telemetry.query_count);
      expect(answer.totals.length).toBeGreaterThan(0);
    }
  });

  it('serves no numbers of an attempt of which nobody told any', async () => {
    const oldest = await queriesOfRun(await runOfDaily(12));
    expect(new Set(oldest.map((a) => a.answer.state))).toEqual(new Set(['no_breakdown']));
    for (const attempt of oldest) expect([...usedBy(attempt), attempt.attempt.telemetry.memory_limit_bytes]).toEqual([null, null, null, null]);
  });

  it('serves the queries of the live run: a lost list, one of which nothing is known and the attempts that go on', async () => {
    const attempts = await queriesOfRun(await runIdOf('hourly'));
    const by = (reason: string) => attempts.filter((a) => a.attempt.failure_reason === reason);
    const [lost] = by('oom_killed');
    expect([lost.answer.state, lost.answer.queries, lost.answer.total_count]).toEqual(['lost', [], lost.attempt.telemetry.query_count]);
    expect(lost.answer.total_count).toBeGreaterThan(0);
    // The main container took all the memory it may use.
    expect(lost.attempt.telemetry).toMatchObject({ memory_peak_bytes: 2 * 1024 ** 3, memory_limit_bytes: 2 * 1024 ** 3 });
    const [unseen] = by('node_lost');
    expect([unseen.answer.state, usedBy(unseen)]).toEqual(['no_breakdown', [null, null, null]]);
    const live = attempts.filter((a) => ['running', 'queued'].includes(a.attempt.status));
    // The worker tells the limit once it has created the Job.
    // The attempt after a memory kill gets twice the memory, and the one after a lost machine as much.
    expect(live.map(({ attempt }) => attempt.telemetry.memory_limit_bytes)).toEqual([4, 2, 2].map((gib) => gib * 1024 ** 3));
    expect(live.map((a) => [a.answer.state, a.answer.totals, usedBy(a)])).toEqual(
      Array.from({ length: 3 }, () => ['not_ended', [], [null, null, null]]),
    );
  });

  it('refuses the queries of an attempt that is not there, as run-controller does', async () => {
    const taskId = (await queriesOfRun(await runOfDaily(1)))[0].attempt.task_id;
    expect((await request(app).get(`/api/attempts/${taskId}/7/queries`)).status).toBe(404);
    expect((await request(app).get('/api/attempts/not-a-uuid/0/queries')).status).toBe(400);
  });

  it('answers the empty reads of a schedule that never ran', async () => {
    const schedules = await request(app).get('/api/schedules');
    expect(schedules.body.schedules.find((s: any) => s.schedule_name === 'ad-hoc')).toMatchObject({
      cron: '', version: 0, next_fire_at: null, last_run_at: null, last_run_id: null,
    });
    const runs = await request(app).get('/api/schedules/ad-hoc/runs?limit=10&offset=0');
    expect(runs.body).toEqual({ runs: [], total_count: 0 });
  });

  it('serves the dashboard reads: topology tiles, the node count and no open fix', async () => {
    const topology = await request(app).get('/api/topology/schedules');
    expect(topology.body.schedules).toHaveLength(8);
    expect(topology.body.dormant_node_count).toBeGreaterThan(2);
    const nodes = await request(app).get('/api/nodes?limit=1');
    expect(nodes.body.nodes).toHaveLength(1);
    expect(nodes.body.total_count).toBe(564);
    const fixes = await request(app).get('/api/remediation/fixes?pr_state=open');
    expect(fixes.body).toEqual({ fixes: [] });
  });

  it('refuses a run id that is no UUID and answers 404 for one of no run, as run-controller does', async () => {
    expect((await request(app).get('/api/runs/not-a-uuid')).status).toBe(400);
    expect((await request(app).get('/api/runs/00000000-0000-4000-8000-000000000000')).status).toBe(404);
  });

  it('answers a method it does not mock with an error, not with made-up data', async () => {
    const res = await request(app)
      .post('/api/schedules/daily/manual-run')
      .send({ request_id: '5d21c0de-0000-4000-8000-000000000001' });
    expect(res.status).toBeGreaterThanOrEqual(500);
    expect(res.body.error).toMatch(/does not serve RunService.StartRun/);
  });

  it('serves the Nodes and Remediation filters: every project and table name', async () => {
    const projects = await request(app).get('/api/nodes/projects');
    expect(projects.body.projects).toContain('crm');
    expect(projects.body.projects).not.toContain('');
    const names = await request(app).get('/api/nodes/names?project=billing');
    expect(names.body.names).toEqual(['invoices', 'mrr_daily', 'seed_plans', 'subscriptions']);
  });

  it('serves a node page: its runs, its type and no data contract', async () => {
    const runs = await request(app).get('/api/nodes/crm/analytics/pipeline_daily/runs');
    expect(runs.body.tasks.map((t: any) => t.task_status)).toEqual(['succeeded', 'succeeded']);
    expect(runs.body.tasks.map((t: any) => t.node_type)).toEqual(['dbt-model', 'dbt-model']);
    expect(runs.body.outage).toBeNull();
    const meta = await request(app).get('/api/nodes/crm/analytics/pipeline_daily/meta');
    expect(meta.body).toMatchObject({ node_type: 'dbt-model', inactive: false });
    const contract = await request(app).get('/api/nodes/crm/analytics/pipeline_daily/data-contract');
    expect(contract.body).toEqual({ contract: null, versions: [] });
  });

  it('serves the Releases tab and the release page of the live release', async () => {
    const list = await request(app).get('/api/releases');
    expect(list.status).toBe(200);
    expect(list.body.releases.map((r: any) => [r.release_id, r.status, r.reject_reason])).toEqual([
      [MOCK_REJECTED_RELEASE_ID, 'rejected', 'validation_failed'], [MOCK_RELEASE_ID, 'promoted', ''],
    ]);
    const live = await request(app).get('/api/live-release');
    expect(live.body.live_release_id).toBe(MOCK_RELEASE_ID);
    const queue = await request(app).get('/api/release-queue');
    expect(queue.body).toEqual({ active: null });
    const detail = await request(app).get(`/api/releases/${MOCK_RELEASE_ID}`);
    expect(detail.status).toBe(200);
    expect(detail.body).toMatchObject({ release_id: MOCK_RELEASE_ID, status: 'promoted', round: 1 });
    const checks = await request(app).get(`/api/releases/${MOCK_RELEASE_ID}/release-checks`);
    expect(checks.status).toBe(200);
    const seedRuns = await request(app).get(`/api/runs?release_id=${MOCK_RELEASE_ID}&kind=promote_seed`);
    expect(seedRuns.body).toEqual({ total_count: 0, runs: [] });
    expect((await request(app).get('/api/releases/rel-unknown')).status).toBe(404);
  });

  it('serves a rejected release with what its nodes said, and the warnings of both releases', async () => {
    const live = (await request(app).get(`/api/releases/${MOCK_RELEASE_ID}`)).body;
    const rejected = (await request(app).get(`/api/releases/${MOCK_REJECTED_RELEASE_ID}`)).body;
    expect(rejected.per_node_results.map((n: any) => [n.node_id, n.status])).toEqual([
      ['finance.analytics.ltv_cac_by_channel_cohort', 'skipped'],
      ['marketing.analytics.channel_spend_summary', 'failed'],
      ['marketing.analytics.marketing_spend_monthly', 'ok'],
    ]);
    expect(rejected.failing_nodes).toEqual([
      'finance.analytics.ltv_cac_by_channel_cohort', 'marketing.analytics.channel_spend_summary',
    ]);
    // One line for each column of the node, as its check says it.
    expect(rejected.per_node_results[1].detail.split('\n')).toHaveLength(2);
    expect([live.warnings.length, rejected.warnings.length]).toEqual([2, 1]);
    for (const rel of [live, rejected]) {
      expect(rel.warnings).toEqual(
        rel.per_node_results.flatMap((n: any) => (n.warnings ?? []).map((message: string) => ({ node_id: n.node_id, message }))),
      );
    }
  });
});
