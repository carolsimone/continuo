import { describe, it, expect } from 'vitest';
import { EventEmitter } from 'events';
import express from 'express';
import request from 'supertest';
import * as grpc from '@grpc/grpc-js';
import { createAttemptsRouter } from '../../src/server/routes/attempts';
import type { LogRead, ReadLogRequest } from '../../src/server/clients/execution-client';

// fakeRead plays execution-controller's ReadLog call: it emits the
// messages and the end, or the error, a test gives it, after the route
// listens. It is the callback the route receives, so what it was asked is
// the route's output.
function fakeRead(messages: any[], err?: { code: number; details: string }) {
  const asked: ReadLogRequest[] = [];
  let cancelled = false;
  const readLog = (req: ReadLogRequest): LogRead => {
    asked.push(req);
    const call = new EventEmitter() as EventEmitter & LogRead;
    call.cancel = () => { cancelled = true; };
    setImmediate(() => {
      for (const m of messages) call.emit('data', m);
      if (err) call.emit('error', Object.assign(new Error(err.details), err));
      else call.emit('end');
    });
    return call;
  };
  return { readLog, asked, cancelled: () => cancelled };
}

function app(readLog: (req: ReadLogRequest) => LogRead) {
  const a = express();
  a.use('/api/attempts', createAttemptsRouter(readLog));
  return a;
}

const header = (workerUp: boolean, complete = true) => ({
  header: { worker_id: 'worker', worker_up: workerUp, location: 's3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log', complete },
});

describe('GET /api/attempts/:taskId/:attempt/log', () => {
  it('answers an empty log with 200', async () => {
    const f = fakeRead([header(true)]);
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(200);
    expect(res.text).toBe('');
  });

  it('sends the log the worker reads from the customer bucket', async () => {
    const f = fakeRead([header(true), { data: Buffer.from('line one\n') }, { data: Buffer.from('line two\n') }]);
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/2/log');
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toMatch(/text\/plain/);
    expect(res.text).toBe('line one\nline two\n');
    expect(f.asked).toEqual([{ task_id: 'task-1', attempt: 2 }]);
  });

  it('says the copy in the bucket is not complete after the log', async () => {
    const f = fakeRead([header(true, false), { data: Buffer.from('line one\n') }]);
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(200);
    expect(res.text).toMatch(/^line one\n/);
    expect(res.text).toContain('not complete');
  });

  it('names the log in the bucket when the worker is offline', async () => {
    const f = fakeRead([header(false)]);
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(409);
    expect(res.text).toContain('worker is offline');
    expect(res.text).toContain('s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log');
  });

  it.each([
    [grpc.status.NOT_FOUND, 404],
    [grpc.status.FAILED_PRECONDITION, 404],
  ])('answers gRPC code %i, which comes before any header, as HTTP %i with the reason', async (code, http) => {
    const f = fakeRead([], { code, details: 'the reason' });
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(http);
    expect(res.text).toContain('the reason');
  });

  it.each([
    [grpc.status.DEADLINE_EXCEEDED, 504],
    [grpc.status.ABORTED, 502],
    [grpc.status.UNAVAILABLE, 503],
  ])('answers gRPC code %i, which comes after the header, as HTTP %i with the reason', async (code, http) => {
    const f = fakeRead([header(true)], { code, details: 'the reason' });
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(http);
    expect(res.text).toContain('the reason');
  });

  it('says where the log stopped when the worker breaks off midway', async () => {
    const f = fakeRead([header(true), { data: Buffer.from('half\n') }], { code: grpc.status.ABORTED, details: 'the answer broke' });
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(200);
    expect(res.text).toMatch(/^half\n/);
    expect(res.text).toContain('the answer broke');
  });

  it('refuses an attempt number that is not a whole number', async () => {
    const f = fakeRead([]);
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/x/log');
    expect(res.status).toBe(400);
    expect(f.asked).toEqual([]);
  });

  it('answers 503 when the ui reads no logs through execution-controller', async () => {
    const a = express();
    a.use('/api/attempts', createAttemptsRouter());
    const res = await request(a).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(503);
  });
});
