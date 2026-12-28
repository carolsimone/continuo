import { describe, it, expect } from 'vitest';
import request from 'supertest';
import express from 'express';
import * as grpc from '@grpc/grpc-js';
import { createRunsRouter } from '../../src/server/routes/runs';
import { USER_ID_METADATA_KEY, type GrpcClient } from '../../src/server/clients/grpc-client';
import type { AttemptRef, ExecutionClient } from '../../src/server/clients/execution-client';

const USER = 'okta|alice';
const at = { seconds: '1792836300', nanos: 250_000_000 };
const NUMBERS = {
  stage: 'warehouse_time', memory_bytes: '671088640', cpu_time_milliseconds: '70000',
  runtime_start_milliseconds: '1250', warehouse_time_milliseconds: '12000', runtime_work_milliseconds: '0',
  waiting: { position: '3', kind: 'INSERT', milliseconds: 10000.25 },
  query_totals: [{ kind: 'SHOW', count: '1', milliseconds: 750 }],
};
const SHOW = { position: '1', kind: 'SHOW', table: '', sent_after_milliseconds: 1000, milliseconds: 750, before_code_start: true, failed: false };

const failure = (code: number, details: string) => Object.assign(new Error(`${code}: ${details}`), { code, details });

// Backend is run-controller and execution-controller in memory, as the route meets them: tasks
// are the ones of run r1, listed by status and in pages as ListTasks does, and numbers the live
// numbers execution-controller holds, each under <task>/<attempt>. They are those of USER's
// tenant, so a user of another tenant gets none. The pods tell new numbers all the time, so each ListLiveNumbers answers the
// ones of a second later. The Go components cannot run in a test of the ui; the e2e test of the
// live output reads this route of the real ones.
class Backend {
  tasks: { task_id: string; attempt: number; status: string }[] = [];
  numbers: Record<string, object> = {};
  nextSecond = Number(at.seconds);
  runControllerFails: Error | null = null;
  executionControllerFails: Error | null = null;

  app({ hasExecutionController = true, user = USER } = {}) {
    const app = express();
    app.use((req, _res, next) => {
      req.user = { userId: user, email: 'a@x', name: 'A', role: 'viewer' };
      next();
    });
    const client = { listTasks: this.listTasks } as unknown as GrpcClient;
    app.use('/api/runs', createRunsRouter(client, hasExecutionController ? this.listLiveNumbers : undefined));
    return app;
  }

  private listTasks: GrpcClient['listTasks'] = ({ run_id, status, page_size, page_offset = 0 }: any, answer: any) => {
    if (this.runControllerFails) return answer(this.runControllerFails, null);
    const matching = run_id === 'r1' ? this.tasks.filter(task => !status || task.status === status) : [];
    answer(null, { tasks: matching.slice(page_offset, page_offset + (page_size > 0 ? page_size : 50)), total_count: matching.length });
  };

  private listLiveNumbers: ExecutionClient['listLiveNumbers'] = async ({ attempts }, metadata) => {
    if (this.executionControllerFails) throw this.executionControllerFails;
    if (metadata.get(USER_ID_METADATA_KEY)[0] !== USER) return [];
    const now = { ...at, seconds: String(this.nextSecond++) };
    return attempts.flatMap((attempt) => {
      const numbers = this.numbers[`${attempt.task_id}/${attempt.attempt}`];
      return numbers ? [{ attempt, numbers: { ...numbers, at: now }, queries: { queries: [SHOW] } }] : [];
    });
  };
}

describe('routes/runs: GET /api/runs/:id/live-numbers', () => {
  it('answers the live numbers of the attempts of the run that run, with what is missing as null', async () => {
    const backend = new Backend();
    backend.tasks = [
      { task_id: 't-orders', attempt: 1, status: 'running' },
      { task_id: 't-silent', attempt: 0, status: 'running' },
    ];
    backend.numbers = { 't-orders/1': NUMBERS };

    const res = await request(backend.app()).get('/api/runs/r1/live-numbers');

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ attempts: [{
      task_id: 't-orders', attempt: 1,
      at: '2026-10-24T10:05:00.250Z', stage: 'warehouse_time',
      memory_bytes: 671088640, memory_peak_bytes: null, cpu_time_milliseconds: 70000,
      runtime_start_milliseconds: 1250, warehouse_time_milliseconds: 12000, runtime_work_milliseconds: 0,
      waiting: { position: 3, kind: 'INSERT', milliseconds: 10000.25 },
      query_totals: [{ kind: 'SHOW', count: 1, milliseconds: 750, rows: null }],
      queries: [{
        position: 1, kind: 'SHOW', table: null, sent_after_milliseconds: 1000, milliseconds: 750, rows: null,
        before_code_start: true, failed: false,
      }],
    }] });
  });

  it('answers the attempts that run and no other, also while execution-controller holds numbers of others', async () => {
    const backend = new Backend();
    backend.tasks = ['pending', 'dispatched', 'queued', 'running', 'stopping', 'succeeded', 'failed', 'cancelled', 'skipped']
      .map((status, i) => ({ task_id: `t-${status}`, attempt: 1 + i % 3, status }));
    backend.numbers = Object.fromEntries(backend.tasks.flatMap(({ task_id }) => (
      [0, 1, 2, 3].map(attempt => [`${task_id}/${attempt}`, NUMBERS])
    )));

    const { attempts } = (await request(backend.app()).get('/api/runs/r1/live-numbers')).body;

    expect(attempts.map(({ task_id, attempt }: AttemptRef) => ({ task_id, attempt })))
      .toEqual([{ task_id: 't-running', attempt: 1 }, { task_id: 't-stopping', attempt: 2 }]);
  });

  it('answers every attempt that runs, more than one page of tasks too, with their numbers of one moment', async () => {
    const backend = new Backend();
    backend.tasks = Array.from({ length: 10_100 }, (_, i) => ({ task_id: `t-${i}`, attempt: 0, status: i % 2 ? 'running' : 'stopping' }));
    backend.numbers = Object.fromEntries(backend.tasks.map(({ task_id }) => [`${task_id}/0`, NUMBERS]));
    const { attempts } = (await request(backend.app()).get('/api/runs/r1/live-numbers')).body;
    expect(attempts).toHaveLength(10_100);
    expect(new Set(attempts.map((a: { at: string }) => a.at))).toEqual(new Set(['2026-10-24T10:05:00.250Z']));
  });

  it('reads the numbers as the signed-in user, so nobody gets those of another tenant', async () => {
    const backend = new Backend();
    backend.tasks = [{ task_id: 't-orders', attempt: 0, status: 'running' }];
    backend.numbers = { 't-orders/0': NUMBERS };
    await request(backend.app({ user: 'okta|bob-of-another-tenant' })).get('/api/runs/r1/live-numbers').expect(200, { attempts: [] });
    expect((await request(backend.app()).get('/api/runs/r1/live-numbers')).body.attempts).toHaveLength(1);
  });

  it('needs no execution-controller when no attempt runs, or the run is unknown', async () => {
    const backend = new Backend();
    backend.executionControllerFails = failure(grpc.status.UNAVAILABLE, 'not there');
    backend.tasks = [{ task_id: 't-orders', attempt: 0, status: 'succeeded' }];
    await request(backend.app()).get('/api/runs/r1/live-numbers').expect(200, { attempts: [] });
    await request(backend.app()).get('/api/runs/gone/live-numbers').expect(200, { attempts: [] });
  });

  it('answers the failure of either component', async () => {
    const backend = new Backend();
    backend.tasks = [{ task_id: 't-orders', attempt: 0, status: 'running' }];
    backend.executionControllerFails = failure(grpc.status.UNAVAILABLE, 'the live numbers cannot be read now');
    await request(backend.app()).get('/api/runs/r1/live-numbers').expect(500, { error: 'the live numbers cannot be read now' });
    backend.runControllerFails = failure(grpc.status.INVALID_ARGUMENT, 'run_id must be a UUID');
    await request(backend.app()).get('/api/runs/r1/live-numbers').expect(400, { error: 'run_id must be a UUID' });
  });

  it('answers 503 when the ui has no execution-controller to read from', async () => {
    const app = new Backend().app({ hasExecutionController: false });
    await request(app).get('/api/runs/r1/live-numbers').expect(503, { error: 'execution-controller is not configured' });
  });
});
