import { describe, it, expect } from 'vitest';
import { EventEmitter } from 'events';
import express from 'express';
import request from 'supertest';
import * as grpc from '@grpc/grpc-js';
import { createAttemptsRouter } from '../../src/server/routes/attempts';
import type { LogRead, ReadLogRequest } from '../../src/server/clients/execution-client';
import type { GrpcClient } from '../../src/server/clients/grpc-client';

// fakeRead plays execution-controller's ReadLog call: after the route
// listens it emits the messages a test gives it, one at a time and only while
// the route has not paused it, as a gRPC stream does, then the end, or the
// error. It is the callback the route receives, so what it was asked, and
// whether the route paused it, are the route's output.
function fakeRead(messages: any[], err?: { code: number; details: string }) {
  const asked: ReadLogRequest[] = [];
  let cancelled = false;
  let paused = false;
  let pausedEver = false;
  const readLog = (req: ReadLogRequest): LogRead => {
    asked.push(req);
    const queue = [...messages];
    const call = new EventEmitter() as EventEmitter & LogRead;
    const pump = () => {
      while (!paused && queue.length > 0) call.emit('data', queue.shift());
      if (!paused && queue.length === 0) {
        if (err) call.emit('error', Object.assign(new Error(err.details), err));
        else call.emit('end');
      }
    };
    call.cancel = () => { cancelled = true; };
    call.pause = () => { paused = true; pausedEver = true; };
    call.resume = () => { paused = false; setImmediate(pump); };
    setImmediate(pump);
    return call;
  };
  return { readLog, asked, cancelled: () => cancelled, pausedEver: () => pausedEver };
}

function app(readLog: (req: ReadLogRequest) => LogRead) {
  const a = express();
  a.use('/api/attempts', createAttemptsRouter({} as GrpcClient, readLog));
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

  it('holds the call back while the browser takes the log more slowly than it comes', async () => {
    const big = Buffer.alloc(4 << 20, 'x');
    const f = fakeRead([header(true), { data: big }, { data: Buffer.from('end\n') }]);
    const res = await request(app(f.readLog)).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(200);
    expect(res.text.length).toBe(big.length + 4);
    expect(f.pausedEver()).toBe(true);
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
    a.use('/api/attempts', createAttemptsRouter({} as GrpcClient));
    const res = await request(a).get('/api/attempts/task-1/0/log');
    expect(res.status).toBe(503);
  });
});

describe('GET /api/attempts/:attemptId/log', () => {
  it('reads the log of the attempt its id names, such as a release check leg node\'s', async () => {
    const f = fakeRead([header(true), { data: Buffer.from('1 of 1 OK created sql table model orders\n') }]);
    const res = await request(app(f.readLog)).get('/api/attempts/8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21/log');
    expect(res.status).toBe(200);
    expect(res.text).toBe('1 of 1 OK created sql table model orders\n');
    expect(f.asked).toEqual([{ attempt_id: '8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21' }]);
  });

  it('names the log in the bucket when the worker is offline', async () => {
    const f = fakeRead([header(false)]);
    const res = await request(app(f.readLog)).get('/api/attempts/8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21/log');
    expect(res.status).toBe(409);
    expect(res.text).toContain('worker is offline');
    expect(res.text).toContain('s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log');
  });

  it('answers an id execution-controller holds no attempt for as 404 with the reason', async () => {
    const f = fakeRead([], { code: grpc.status.NOT_FOUND, details: 'no such attempt' });
    const res = await request(app(f.readLog)).get('/api/attempts/8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21/log');
    expect(res.status).toBe(404);
    expect(res.text).toContain('no such attempt');
  });
});
