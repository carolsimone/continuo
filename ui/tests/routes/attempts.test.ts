import request from 'supertest';
import { describe, it, expect, vi } from 'vitest';
import express from 'express';
import * as grpc from '@grpc/grpc-js';
import { createAttemptsRouter } from '../../src/server/routes/attempts';
import type { GrpcClient } from '../../src/server/clients/grpc-client';

// appReading serves the attempts routes with readStoredFile as
// execution-controller's ReadStoredFile.
function appReading(readStoredFile?: (key: string) => Promise<string>) {
  const app = express();
  app.use('/api/attempts', createAttemptsRouter({} as GrpcClient, undefined, readStoredFile));
  return app;
}

// runControllerWith is a run-controller whose ListAttemptQueries answers every call the
// same way; asked are the requests it got.
function runControllerWith(answer: { err?: unknown; res?: unknown }) {
  const asked: unknown[] = [];
  const app = express();
  const client = {
    listAttemptQueries: (req: unknown, callback: (err: unknown, res: unknown) => void) => {
      asked.push(req);
      callback(answer.err ?? null, answer.res);
    },
  };
  app.use('/api/attempts', createAttemptsRouter(client as unknown as GrpcClient));
  return { app, asked };
}

describe('GET /api/attempts/:id/logs', () => {
  it('returns 400 when key param is missing', async () => {
    const res = await request(appReading(vi.fn())).get('/api/attempts/some-id/logs');
    expect(res.status).toBe(400);
  });

  it('sends the log copy execution-controller reads as text/plain, by its key', async () => {
    const readStoredFile = vi.fn().mockResolvedValue('FATAL: dbt model failed\nline 2');
    const key = encodeURIComponent('s3://continuo/tenants/default/logs/task-executions/svc/sc/tbl/uuid.log');
    const res = await request(appReading(readStoredFile)).get(`/api/attempts/some-id/logs?key=${key}`);
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toMatch(/text\/plain/);
    expect(res.text).toContain('FATAL: dbt model failed');
    expect(readStoredFile).toHaveBeenCalledWith('tenants/default/logs/task-executions/svc/sc/tbl/uuid.log');
  });

  it('returns 404 for a log execution-controller holds no file for', async () => {
    const readStoredFile = vi.fn().mockRejectedValue(Object.assign(new Error('no file'), { code: grpc.status.NOT_FOUND }));
    const res = await request(appReading(readStoredFile)).get('/api/attempts/id/logs?key=some/key.log');
    expect(res.status).toBe(404);
  });

  it('returns 502 when the read fails otherwise', async () => {
    const readStoredFile = vi.fn().mockRejectedValue(Object.assign(new Error('does not open'), { code: grpc.status.DATA_LOSS }));
    const res = await request(appReading(readStoredFile)).get('/api/attempts/id/logs?key=some/key.log');
    expect(res.status).toBe(502);
  });

  it('returns 503 without execution-controller to read through', async () => {
    const res = await request(appReading()).get('/api/attempts/id/logs?key=some/key.log');
    expect(res.status).toBe(503);
  });
});

describe('GET /api/attempts/:taskId/:attempt/queries', () => {
  const TASK = '7c9e6679-7425-40de-944b-e07fc1f90ae7';

  it('reads the query list with one call to run-controller', async () => {
    const { app, asked } = runControllerWith({ res: { state: 'lost', queries: [], total_count: '4', totals: [] } });
    const res = await request(app).get(`/api/attempts/${TASK}/0/queries`);
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ state: 'lost', queries: [], total_count: 4, totals: [] });
    expect(asked).toEqual([{ task_id: TASK, attempt: 0 }]);
  });

  it.each(['-1', '1.5', 'x', '2147483648', '99999999999'])('answers 400 for the attempt number %s, and asks nobody', async (attempt) => {
    const { app, asked } = runControllerWith({ res: {} });
    const res = await request(app).get(`/api/attempts/${TASK}/${attempt}/queries`);
    expect(res.status).toBe(400);
    expect(res.body).toEqual({ error: 'the attempt number is a whole number from 0' });
    expect(asked).toEqual([]);
  });

  it.each([
    ['an attempt the tenant does not have', grpc.status.NOT_FOUND, 'no such attempt', 404],
    ['a task id that is no UUID', grpc.status.INVALID_ARGUMENT, 'task_id is not a UUID', 400],
    ['a failure of run-controller', grpc.status.INTERNAL, 'no database', 500],
  ])('passes on what run-controller says of %s', async (_what, code, details, status) => {
    const { app } = runControllerWith({ err: Object.assign(new Error(`${code}: ${details}`), { code, details }) });
    const res = await request(app).get(`/api/attempts/${TASK}/0/queries`);
    expect(res.status).toBe(status);
    expect(res.body).toEqual({ error: details });
  });
});
