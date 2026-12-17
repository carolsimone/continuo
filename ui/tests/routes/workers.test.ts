import { describe, it, expect, vi } from 'vitest';
import express from 'express';
import request from 'supertest';
import * as grpc from '@grpc/grpc-js';
import { createWorkersRouter } from '../../src/server/routes/workers';
import type { ExecutionClient } from '../../src/server/clients/execution-client';

function app(listWorkers: ExecutionClient['listWorkers'], runWorkerChecks: ExecutionClient['runWorkerChecks'] = async () => ({})) {
  const a = express();
  a.use('/api/workers', createWorkersRouter({ listWorkers, runWorkerChecks } as ExecutionClient));
  return a;
}

describe('GET /api/workers', () => {
  it('answers each worker with ISO timestamps and its clock offset', async () => {
    const listWorkers = vi.fn().mockResolvedValue({
      read_at: { seconds: '1780000060', nanos: 0 },
      workers: [
        {
          tenant_id: 'default', worker_id: 'worker', connected: true,
          connected_since: { seconds: '1780000000', nanos: 0 }, disconnected_since: null,
          from_address: '10.0.0.7:41234', version: '0.27.0',
          clock_offset_seconds: 2.1, clock_offset_known: true,
          held_by_instance: 'execution-controller-0', ready: true, failed_check: '',
          takeovers: '0', renewed_at: { seconds: '1780000050', nanos: 0 },
        },
      ],
    });
    const res = await request(app(listWorkers)).get('/api/workers');
    expect(res.status).toBe(200);
    expect(listWorkers).toHaveBeenCalledWith({});
    expect(res.body).toEqual({
      read_at: '2026-05-28T20:27:40.000Z',
      workers: [
        {
          tenant_id: 'default', worker_id: 'worker', connected: true,
          connected_since: '2026-05-28T20:26:40.000Z', disconnected_since: null,
          from_address: '10.0.0.7:41234', version: '0.27.0', clock_offset_seconds: 2.1,
          held_by_instance: 'execution-controller-0', ready: true, failed_check: '',
          takeovers: 0, renewed_at: '2026-05-28T20:27:30.000Z', checks: [],
        },
      ],
    });
  });

  it("answers each check's last result, its time null while it has not run, and whether it is off", async () => {
    const listWorkers = vi.fn().mockResolvedValue({
      workers: [{
        tenant_id: 't', worker_id: 'w', ready: false, failed_check: 'warehouse',
        checks: [
          { check: 'kubernetes_permissions', passed: true, problem: '', checked_at: { seconds: '1780000000', nanos: 0 }, running: false },
          { check: 'warehouse', passed: false, problem: 'the login of sales (warehouse) cannot reach the warehouse', checked_at: null, running: true },
          { check: 'network_policy', passed: false, problem: 'switched off: no Job network policy', checked_at: null, running: false, off: true },
        ],
      }],
    });
    const res = await request(app(listWorkers)).get('/api/workers');
    expect(res.status).toBe(200);
    expect(res.body.workers[0].checks).toEqual([
      { check: 'kubernetes_permissions', passed: true, problem: '', checked_at: '2026-05-28T20:26:40.000Z', running: false, off: false },
      { check: 'warehouse', passed: false, problem: 'the login of sales (warehouse) cannot reach the warehouse', checked_at: null, running: true, off: false },
      { check: 'network_policy', passed: false, problem: 'switched off: no Job network policy', checked_at: null, running: false, off: true },
    ]);
  });

  it('answers null for a clock offset the worker has not reported', async () => {
    const listWorkers = vi.fn().mockResolvedValue({
      workers: [{ tenant_id: 't', worker_id: 'w', clock_offset_seconds: 0, clock_offset_known: false, takeovers: '3' }],
    });
    const res = await request(app(listWorkers)).get('/api/workers');
    expect(res.status).toBe(200);
    expect(res.body.read_at).toBeNull();
    expect(res.body.workers[0].clock_offset_seconds).toBeNull();
    expect(res.body.workers[0].takeovers).toBe(3);
    expect(res.body.workers[0].connected).toBe(false);
  });

  it('answers an empty list when no worker has connected', async () => {
    const res = await request(app(vi.fn().mockResolvedValue({}))).get('/api/workers');
    expect(res.status).toBe(200);
    expect(res.body.workers).toEqual([]);
  });

  it('answers an error, and keeps serving, when execution-controller cannot be reached', async () => {
    const err: any = new Error('14 UNAVAILABLE: No connection established');
    err.code = grpc.status.UNAVAILABLE;
    err.details = 'No connection established';
    const res = await request(app(vi.fn().mockRejectedValue(err))).get('/api/workers');
    expect(res.status).toBe(500);
    expect(res.body.error).toBe('No connection established');
  });
});

describe('POST /api/workers/:tenant/:worker/checks', () => {
  // asked records each request the route sends execution-controller, as a
  // RunWorkerChecks that answers with answer.
  function recording(answer: () => Promise<any>) {
    const asked: any[] = [];
    return { asked, runWorkerChecks: (r: any) => { asked.push(r); return answer(); } };
  }

  it('asks execution-controller to have the worker run its checks again, and answers 202', async () => {
    const client = recording(async () => ({}));
    const res = await request(app(async () => ({}), client.runWorkerChecks)).post('/api/workers/acme/edge-1/checks');
    expect(res.status).toBe(202);
    expect(res.body).toEqual({ requested: true });
    expect(client.asked).toEqual([{ tenant_id: 'acme', worker_id: 'edge-1' }]);
  });

  it('answers 404 for a worker execution-controller does not know', async () => {
    const err: any = new Error('5 NOT_FOUND: no worker gone of tenant acme');
    err.code = grpc.status.NOT_FOUND;
    err.details = 'no worker gone of tenant acme';
    const res = await request(app(async () => ({}), recording(async () => { throw err; }).runWorkerChecks)).post('/api/workers/acme/gone/checks');
    expect(res.status).toBe(404);
    expect(res.body.error).toBe('no worker gone of tenant acme');
  });
});
