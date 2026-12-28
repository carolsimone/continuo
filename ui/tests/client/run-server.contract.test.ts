import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import request from 'supertest';
import { createApp } from '../../src/server/app';
import { buildAuth } from '../../src/server/auth';
import { createExecutionClient } from '../../src/server/clients/execution-client';
import { createGrpcClient } from '../../src/server/clients/grpc-client';
import { createGrpcGraphClient } from '../../src/server/clients/grpc-graph-client';
import { startMockBackend, type MockBackend } from '../../dev/mock-backend';
import { buildMockState } from '../../dev/mock-scenarios';
import { RunServer } from './fixtures/run-server';

// The answers a schedule's page reads of its runs, asserted of RunServer and of the real ui
// server alike, so the page's tests meet what the page meets. Behind the ui server stand
// the fake services of `npm run dev:mock`, over real gRPC: run-controller is a Go process
// a test of the ui cannot start.
interface Subject { get: (path: string) => Promise<{ status: number; body: any }> }

const UNKNOWN_RUN = 'a0000000-9999-4000-8000-000000000000';
let backend: MockBackend;

async function realServer(): Promise<Subject> {
  const anyPort = 'localhost:0';
  backend = await startMockBackend(buildMockState(Date.parse('2026-12-05T12:00:00.250Z')), {
    runController: anyPort, remediation: anyPort, catalog: anyPort, releaseController: anyPort, execution: anyPort,
  });
  const auth = await buildAuth({ mode: 'dev' });
  const app = createApp(
    createGrpcClient(`localhost:${backend.ports.runController}`),
    createGrpcGraphClient(`localhost:${backend.ports.catalog}`),
    auth.app,
    'config/cancel-config.json',
    undefined, undefined, undefined, undefined, undefined, undefined, undefined, undefined,
    createExecutionClient(`localhost:${backend.ports.execution}`),
  );
  return { get: async (path) => { const { status, body } = await request(app).get(path); return { status, body }; } };
}

function inMemoryServer(): Subject {
  const server = new RunServer();
  server.listed.add('hourly');
  server.listed.add('ad-hoc');
  server.add('daily-1', 'failed');
  server.add('daily-2', 'succeeded');
  server.add('daily-3', 'succeeded', { release: 'rel-1' });
  server.add('hourly-1', 'succeeded', { schedule: 'hourly' });
  server.add('hourly-2', 'running', { schedule: 'hourly' });
  return { get: async (path) => { const response = await server.fetch(path); return { status: response.status, body: await response.json() }; } };
}

afterAll(() => backend.stop());

describe.each([
  ['RunServer', inMemoryServer],
  ['the ui server', realServer],
])('%s', (_name, start) => {
  let subject: Subject;
  beforeAll(async () => { subject = await start(); });

  const read = async (path: string) => {
    const { status, body } = await subject.get(path);
    expect(status, path).toBe(200);
    return body;
  };
  const newestRunOf = async (schedule: string): Promise<string> =>
    (await read('/api/schedules')).schedules.find((row: any) => row.schedule_name === schedule).last_run_id;

  it('has the newest run of each schedule in the schedule list', async () => {
    const run = await read(`/api/runs/${await newestRunOf('daily')}`);
    expect(run).toMatchObject({ schedule_name: 'daily', status: 'succeeded' });
  });

  it('has no run and no past runs of a schedule that never ran', async () => {
    expect(await newestRunOf('ad-hoc')).toBeNull();
    expect(await read('/api/schedules/ad-hoc/runs?limit=10&offset=0')).toMatchObject({ runs: [], total_count: 0 });
  });

  it('tells the status, the times and the release of a run that has ended', async () => {
    const id = await newestRunOf('daily');
    expect(await read(`/api/runs/${id}`)).toMatchObject({
      run_id: id, failure_reason: null, release_id: expect.any(String),
      created_at: expect.any(String), started_at: expect.any(String), completed_at: expect.any(String),
    });
  });

  it('tells no end of a run that is active', async () => {
    expect(await read(`/api/runs/${await newestRunOf('hourly')}`)).toMatchObject({ status: 'running', completed_at: null });
  });

  it('has the tasks of a run, and a graph of the same nodes', async () => {
    const id = await newestRunOf('daily');
    const { tasks, total_count: taskCount } = await read(`/api/runs/${id}/tasks`);
    expect(taskCount).toBe(tasks.length);
    expect(tasks[0]).toMatchObject({
      task_id: expect.any(String), project_name: expect.any(String), schema_name: expect.any(String), table_name: expect.any(String),
      job_name: expect.any(String), status: 'succeeded', attempt: 0, max_retries: expect.any(Number), operation: 'run',
    });
    const graph = await read(`/api/runs/${id}/graph`);
    expect(graph.nodes.map((node: any) => node.node_id).sort())
      .toEqual(tasks.map((task: any) => `${task.project_name}.${task.schema_name}.${task.table_name}`).sort());
    expect(graph.nodes[0]).toMatchObject({ node_type: expect.any(String), schedule_name: 'daily', status: 'succeeded' });
    expect(graph).toMatchObject({ edges: expect.any(Array), run_promotion_seq: expect.any(Number), latest_promotion_seq: expect.any(Number) });
  });

  it('has the attempts of the tasks of a run that has ended', async () => {
    const id = await newestRunOf('daily');
    const { tasks } = await read(`/api/runs/${id}/tasks`);
    const { attempts, total_count: attemptCount } = await read(`/api/runs/${id}/attempts`);
    expect(attemptCount).toBe(attempts.length);
    expect(attempts.map((attempt: any) => attempt.task_id).sort()).toEqual(tasks.map((task: any) => task.task_id).sort());
    expect(attempts[0]).toMatchObject({
      attempt: 0, job_name: expect.any(String), status: 'succeeded', failure_class: null, failure_reason: null,
      dispatched_at: expect.any(String), queued_at: expect.any(String), started_at: expect.any(String), finished_at: expect.any(String),
    });
  });

  it('tells the live numbers of the attempts of a run that run now, and none of a run that has ended', async () => {
    const active = await newestRunOf('hourly');
    const { attempts } = await read(`/api/runs/${active}/attempts`);
    const running = attempts.filter((attempt: any) => attempt.status === 'running');
    const told = (await read(`/api/runs/${active}/live-numbers`)).attempts;
    expect(told.length).toBeGreaterThan(0);
    for (const live of told) {
      expect(running).toContainEqual(expect.objectContaining({ task_id: live.task_id, attempt: live.attempt }));
      expect(live).toMatchObject({
        at: expect.any(String), stage: expect.any(String), runtime_start_milliseconds: expect.any(Number),
        warehouse_time_milliseconds: expect.any(Number), runtime_work_milliseconds: expect.any(Number),
        query_totals: expect.any(Array), queries: expect.any(Array),
      });
      const { telemetry } = running.find((attempt: any) => attempt.task_id === live.task_id);
      expect(telemetry.stages.at(-1)).toMatchObject({ stage: 'runtime', state: 'current' });
    }
    expect(await read(`/api/runs/${await newestRunOf('daily')}/live-numbers`)).toEqual({ attempts: [] });
  });

  it('tells why an attempt failed', async () => {
    const { runs } = await read('/api/schedules/daily/runs?limit=100&offset=0');
    const failedRun = runs.find((run: any) => run.status === 'failed');
    const { attempts } = await read(`/api/runs/${failedRun.run_id}/attempts`);
    expect(attempts.find((attempt: any) => attempt.status === 'failed')).toMatchObject({ failure_class: 'task', failure_reason: 'exit_code' });
  });

  it('has the graph of a schedule', async () => {
    const graph = await read('/api/schedules/daily/graph');
    expect(graph).toMatchObject({ edges: expect.any(Array), promotion_seq: expect.any(Number) });
    expect(graph.nodes[0]).toMatchObject({ node_id: expect.any(String), node_type: expect.any(String), schedule_name: 'daily', dormant: false });
  });

  it('has an empty graph of a schedule that is not in the list', async () => {
    expect(await read('/api/schedules/single-node-run-ab12/graph')).toMatchObject({ nodes: [], edges: [] });
  });

  it('answers 404 for a run it does not have, whose tasks, attempts, live numbers and graph are empty', async () => {
    expect((await subject.get(`/api/runs/${UNKNOWN_RUN}`)).status).toBe(404);
    expect(await read(`/api/runs/${UNKNOWN_RUN}/tasks`)).toMatchObject({ tasks: [], total_count: 0 });
    expect(await read(`/api/runs/${UNKNOWN_RUN}/attempts`)).toMatchObject({ attempts: [], total_count: 0 });
    expect(await read(`/api/runs/${UNKNOWN_RUN}/live-numbers`)).toEqual({ attempts: [] });
    expect(await read(`/api/runs/${UNKNOWN_RUN}/graph`)).toMatchObject({ nodes: [], edges: [] });
  });

  it('answers 400 to every read of an id that is no run id', async () => {
    for (const part of ['', '/tasks', '/attempts', '/live-numbers', '/graph']) {
      expect((await subject.get(`/api/runs/${encodeURIComponent('not/a run')}${part}`)).status, part).toBe(400);
    }
  });

  it('has an empty history of a node with no runs, whose type it does not know', async () => {
    expect(await read('/api/nodes/none/none/none/runs')).toEqual({
      tasks: [], outage: null,
      medians: { runs: 0, stages: [], whole_milliseconds: null, cpu_time_milliseconds: null, memory_peak_bytes: null },
    });
    expect((await subject.get('/api/nodes/none/none/none/meta')).status).toBe(404);
  });

  it('pages the past runs of a schedule, the newest first', async () => {
    const all = await read('/api/schedules/daily/runs?limit=100&offset=0');
    expect(all.runs).toHaveLength(all.total_count);
    expect(all.runs[0].run_id).toBe(await newestRunOf('daily'));
    const created = all.runs.map((run: any) => Date.parse(run.created_at));
    for (let i = 1; i < created.length; i += 1) expect(created[i]).toBeLessThan(created[i - 1]);
    const second = await read('/api/schedules/daily/runs?limit=1&offset=1');
    expect(second).toMatchObject({ total_count: all.total_count, runs: [{ run_id: all.runs[1].run_id }] });
    expect(second.runs).toHaveLength(1);
  });

  it('leaves an active run out of the past runs', async () => {
    const newest = await newestRunOf('hourly');
    const { runs } = await read('/api/schedules/hourly/runs?limit=100&offset=0');
    expect(runs.length).toBeGreaterThan(0);
    expect(runs.map((run: any) => run.run_id)).not.toContain(newest);
  });
});
