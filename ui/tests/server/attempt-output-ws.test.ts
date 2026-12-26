import { describe, it, expect, afterEach } from 'vitest';
import { createServer, Server } from 'http';
import type { AddressInfo } from 'net';
import { EventEmitter } from 'events';
import path from 'path';
import WebSocket from 'ws';
import { status as grpcStatus } from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { attemptOutputRoute } from '../../src/server/ws/attempt-output';
import { chatRoute } from '../../src/server/ws/chat';
import { attachWebSockets } from '../../src/server/ws/upgrade';
import type { AuthUser } from '../../src/server/auth/types';

// FakeWatch plays one WatchOutput call of execution-controller's internal
// port: the test emits its events, and it records whether it was cancelled.
class FakeWatch extends EventEmitter {
  cancelled = false;
  // pauses and resumes count the times the route paused and resumed reading.
  pauses = 0;
  resumes = 0;
  cancel() {
    this.cancelled = true;
  }
  pause() {
    this.pauses += 1;
  }
  resume() {
    this.resumes += 1;
  }
}

// asRead is a WatchOutput event as the ui server's gRPC client reads it: written to the
// wire and read back by the serializers of its proto, with the options the client loads it
// with.
const PROTO_DIR = path.join(process.cwd(), 'proto');
const { WatchOutput } = protoLoader.loadSync(path.join(PROTO_DIR, 'execution/v1/execution.proto'), {
  keepCase: true, longs: String, enums: String, defaults: true, oneofs: true, includeDirs: [PROTO_DIR],
})['execution.v1.WorkerQuery'] as any;
const asRead = (event: object) => WatchOutput.responseDeserialize(WatchOutput.responseSerialize(event));

const viewer: AuthUser = { userId: 'i|v', email: 'v@c.com', name: 'V', role: 'viewer' };
const operator: AuthUser = { userId: 'i|o', email: 'o@c.com', name: 'O', role: 'operator' };
const TASK = '6f1c2b4e-1a2b-4c3d-8e9f-0a1b2c3d4e5f';

let server: Server | undefined;
afterEach(() => server?.close());

// serve starts a server with the live output path (and the chat beside it),
// whose watches are the FakeWatch watch returns; it returns the port and
// every request the path sent to execution-controller.
async function serve(user: AuthUser | null, watch: () => FakeWatch = () => new FakeWatch()) {
  const requests: any[] = [];
  server = createServer();
  attachWebSockets(server, {
    authenticate: async () => user,
    routes: [
      attemptOutputRoute({
        watchOutput: (req) => {
          requests.push(req);
          return watch() as any;
        },
      }),
      chatRoute({ agentClient: () => ({ write() {}, end() {}, cancel() {}, on() {} }) as any }),
    ],
  });
  const port = await new Promise<number>((r) => server!.listen(0, '127.0.0.1', () => r((server!.address() as AddressInfo).port)));
  return { port, requests };
}

function open(port: number, query: string): WebSocket {
  return new WebSocket(`ws://127.0.0.1:${port}/ws/attempt-output?${query}`);
}

function frames(ws: WebSocket): any[] {
  const got: any[] = [];
  ws.on('message', (d) => got.push(JSON.parse(d.toString())));
  return got;
}

async function until(check: () => boolean) {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  expect(check()).toBe(true);
}

describe('live output WebSocket', () => {
  it('relays each event of the watch as a JSON frame, with the request it was opened with', async () => {
    const watch = new FakeWatch();
    const { port, requests } = await serve(viewer, () => watch);
    const ws = open(port, `task=${TASK}&attempt=2&after=1-0`);
    const got = frames(ws);
    await new Promise((r) => ws.on('open', r));
    await until(() => requests.length === 1);
    expect(requests[0]).toEqual({ task_id: TASK, attempt: 2, after: '1-0' });

    watch.emit('data', { event: 'accepted', accepted: { at: { seconds: '1765792800', nanos: 0 } } });
    watch.emit('data', { event: 'connection', connection: { worker_id: 'w1', up: false, down_since: { seconds: '1765793100', nanos: 0 } } });
    watch.emit('data', {
      event: 'container_started',
      container_started: { cursor: '1-1', container: 'dbt-job', at: { seconds: '1765792801', nanos: 0 } },
    });
    watch.emit('data', {
      event: 'printed',
      printed: { cursor: '1-2', container: 'dbt-job', offset: '0', data: Buffer.from('Running with dbt\n') },
    });
    watch.emit('data', {
      event: 'container_ended',
      container_ended: { cursor: '1-3', container: 'dbt-job', exit_code: 1, reason: 'Error', at: null },
    });
    watch.emit('data', { event: 'ended', ended: { status: 'failed' } });
    await until(() => got.length === 6);
    expect(got).toEqual([
      { type: 'accepted', at: '2025-12-15T10:00:00.000Z' },
      { type: 'connection', worker_id: 'w1', up: false, down_since: '2025-12-15T10:05:00.000Z' },
      { type: 'container_started', cursor: '1-1', container: 'dbt-job', at: '2025-12-15T10:00:01.000Z' },
      { type: 'printed', cursor: '1-2', container: 'dbt-job', offset: 0, data: Buffer.from('Running with dbt\n').toString('base64') },
      { type: 'container_ended', cursor: '1-3', container: 'dbt-job', exit_code: 1, reason: 'Error', at: null },
      { type: 'ended', status: 'failed' },
    ]);
    ws.close();
  });

  it('relays the queries that ended so far and the live numbers of an attempt that runs', async () => {
    const watch = new FakeWatch();
    const { port } = await serve(viewer, () => watch);
    const ws = open(port, `task=${TASK}&attempt=0`);
    const got = frames(ws);
    await new Promise((r) => ws.on('open', r));

    watch.emit('data', asRead({
      queries: {
        queries: [
          { position: 1, kind: 'SELECT', sent_after_milliseconds: 3464.25, milliseconds: 0.4, rows: 46, before_code_start: true },
          { position: 2, kind: 'INSERT', table: 'mart.orders', sent_after_milliseconds: 5000, milliseconds: 1200, failed: true },
        ],
      },
    }));
    watch.emit('data', asRead({
      numbers: {
        at: { seconds: '1765792860', nanos: 0 },
        stage: 'warehouse_time',
        memory_bytes: 671088640,
        memory_peak_bytes: 703594496,
        cpu_time_milliseconds: 70000,
        runtime_start_milliseconds: 41000,
        warehouse_time_milliseconds: 82000,
        runtime_work_milliseconds: 0,
        waiting: { position: 3, kind: 'CREATE', milliseconds: 10000.5 },
        query_totals: [
          { kind: 'INSERT', count: 1, milliseconds: 1200 },
          { kind: 'SELECT', count: 1, milliseconds: 0.4, rows: 46 },
        ],
      },
    }));
    await until(() => got.length === 2);
    expect(got).toEqual([
      {
        type: 'queries',
        queries: [
          {
            position: 1, kind: 'SELECT', table: null, sent_after_milliseconds: 3464.25, milliseconds: 0.4, rows: 46,
            before_code_start: true, failed: false,
          },
          {
            position: 2, kind: 'INSERT', table: 'mart.orders', sent_after_milliseconds: 5000, milliseconds: 1200, rows: null,
            before_code_start: false, failed: true,
          },
        ],
      },
      {
        type: 'numbers',
        at: '2025-12-15T10:01:00.000Z',
        stage: 'warehouse_time',
        memory_bytes: 671088640,
        memory_peak_bytes: 703594496,
        cpu_time_milliseconds: 70000,
        runtime_start_milliseconds: 41000,
        warehouse_time_milliseconds: 82000,
        runtime_work_milliseconds: 0,
        waiting: { position: 3, kind: 'CREATE', milliseconds: 10000.5 },
        query_totals: [
          { kind: 'INSERT', count: 1, milliseconds: 1200, rows: null },
          { kind: 'SELECT', count: 1, milliseconds: 0.4, rows: 46 },
        ],
      },
    ]);
    ws.close();
  });

  it('relays a live number that nobody measured as null, never as 0', async () => {
    const watch = new FakeWatch();
    const { port } = await serve(viewer, () => watch);
    const ws = open(port, `task=${TASK}&attempt=0`);
    const got = frames(ws);
    await new Promise((r) => ws.on('open', r));
    watch.emit('data', asRead({ numbers: { at: { seconds: '1765792860', nanos: 0 }, stage: 'runtime' } }));
    await until(() => got.length === 1);
    expect(got).toEqual([{
      type: 'numbers',
      at: '2025-12-15T10:01:00.000Z',
      stage: 'runtime',
      memory_bytes: null,
      memory_peak_bytes: null,
      cpu_time_milliseconds: null,
      runtime_start_milliseconds: null,
      warehouse_time_milliseconds: null,
      runtime_work_milliseconds: null,
      waiting: null,
      query_totals: [],
    }]);
    ws.close();
  });

  it('lets a viewer in and refuses an upgrade with no signed-in user', async () => {
    const { port } = await serve(null);
    const ws = open(port, `task=${TASK}&attempt=0`);
    const err = await new Promise<Error>((resolve) => ws.on('error', resolve));
    expect(err.message).toContain('401');
  });

  it('cancels the watch when the browser leaves', async () => {
    const watch = new FakeWatch();
    const { port } = await serve(viewer, () => watch);
    const ws = open(port, `task=${TASK}&attempt=0`);
    await new Promise((r) => ws.on('open', r));
    ws.close();
    await until(() => watch.cancelled);
  });

  it('closes the socket once the watch ends', async () => {
    const watch = new FakeWatch();
    const { port } = await serve(viewer, () => watch);
    const ws = open(port, `task=${TASK}&attempt=0`);
    await new Promise((r) => ws.on('open', r));
    const closed = new Promise((r) => ws.on('close', r));
    watch.emit('end');
    await closed;
  });

  it.each([
    [grpcStatus.NOT_FOUND, 'not_found'],
    [grpcStatus.INVALID_ARGUMENT, 'invalid'],
    [grpcStatus.UNAVAILABLE, 'unavailable'],
  ])('says why a watch failed with status %s, then closes', async (code, word) => {
    const watch = new FakeWatch();
    const { port } = await serve(viewer, () => watch);
    const ws = open(port, `task=${TASK}&attempt=0`);
    const got = frames(ws);
    await new Promise((r) => ws.on('open', r));
    const closed = new Promise((r) => ws.on('close', r));
    watch.emit('error', Object.assign(new Error('watch failed'), { code }));
    await closed;
    expect(got).toEqual([{ type: 'error', code: word, message: 'watch failed' }]);
  });

  it('refuses a request with no task or a bad attempt number without asking execution-controller', async () => {
    const { port, requests } = await serve(viewer);
    for (const query of [
      'attempt=0',
      `task=${TASK}&attempt=-1`,
      `task=${TASK}&attempt=x`,
      `task=${TASK}`,
      `task=${TASK}&attempt=`,
      `task=${TASK}&attempt=%20`,
      `task=${TASK}&attempt=1.5`,
      `task=${TASK}&attempt=2147483648`,
    ]) {
      const ws = open(port, query);
      const got = frames(ws);
      await new Promise((r) => ws.on('close', r));
      expect(got[0]).toMatchObject({ type: 'error', code: 'invalid' });
    }
    expect(requests).toEqual([]);
  });

  it('stops reading the watch while frames wait to be written to the socket, and reads on once they are', async () => {
    const watch = new FakeWatch();
    server = createServer();
    attachWebSockets(server, {
      authenticate: async () => viewer,
      routes: [attemptOutputRoute({ watchOutput: () => watch as any, maxPendingBytes: 10 })],
    });
    const port = await new Promise<number>((r) => server!.listen(0, '127.0.0.1', () => r((server!.address() as AddressInfo).port)));
    const ws = open(port, `task=${TASK}&attempt=0`);
    const got = frames(ws);
    await new Promise((r) => ws.on('open', r));
    watch.emit('data', { event: 'ended', ended: { status: 'succeeded' } });
    expect(watch.pauses).toBe(1);
    await until(() => watch.resumes === 1);
    await until(() => got.length === 1);
    ws.close();
  });

  it('keeps the chat beside it, and closes an upgrade to any other path', async () => {
    server = createServer();
    attachWebSockets(server, {
      authenticate: async () => operator,
      routes: [
        attemptOutputRoute({ watchOutput: () => new FakeWatch() as any }),
        chatRoute({ agentClient: () => ({ write() {}, end() {}, cancel() {}, on() {} }) as any }),
      ],
    });
    const port = await new Promise<number>((r) => server!.listen(0, '127.0.0.1', () => r((server!.address() as AddressInfo).port)));
    const chat = new WebSocket(`ws://127.0.0.1:${port}/ws/chat`);
    await new Promise((r) => chat.on('open', r));
    chat.close();
    const other = new WebSocket(`ws://127.0.0.1:${port}/ws/other`);
    await new Promise((r) => other.on('error', r));
  });
});
