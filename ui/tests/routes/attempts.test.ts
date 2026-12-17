import request from 'supertest';
import { describe, it, expect, vi } from 'vitest';
import express from 'express';
import * as grpc from '@grpc/grpc-js';
import { createAttemptsRouter } from '../../src/server/routes/attempts';

// appReading serves the attempts routes with readStoredFile as
// execution-controller's ReadStoredFile.
function appReading(readStoredFile?: (key: string) => Promise<string>) {
  const app = express();
  app.use('/api/attempts', createAttemptsRouter(undefined, readStoredFile));
  return app;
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
