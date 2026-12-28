import { describe, it, expect } from 'vitest';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'path';
import { createExecutionClient } from '../../src/server/clients/execution-client';
import { USER_ID_METADATA_KEY } from '../../src/server/clients/grpc-client';

describe('createExecutionClient', () => {
  it('constructs a client with a promise-returning listWorkers', () => {
    const client = createExecutionClient('localhost:50058');
    expect(typeof client.listWorkers).toBe('function');
  });

  // A read execution-controller takes but never answers fails at the
  // deadline, so the page shows an error before its next poll instead of
  // piling up requests.
  it('gives up a ListWorkers that gets no answer at its deadline', async () => {
    const PROTO_DIR = path.join(process.cwd(), 'proto');
    const def = protoLoader.loadSync(path.join(PROTO_DIR, 'execution/v1/execution.proto'), {
      keepCase: true, longs: String, enums: String, defaults: true, oneofs: true, includeDirs: [PROTO_DIR],
    });
    const pkg = grpc.loadPackageDefinition(def) as any;
    const server = new grpc.Server();
    server.addService(pkg.execution.v1.WorkerQuery.service, { listWorkers: () => {} });
    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p))),
    );
    try {
      const client = createExecutionClient(`127.0.0.1:${port}`, 200);
      const started = Date.now();
      await expect(client.listWorkers({})).rejects.toMatchObject({ code: grpc.status.DEADLINE_EXCEEDED });
      expect(Date.now() - started).toBeLessThan(5000);
    } finally {
      server.forceShutdown();
    }
  });

  // A watch reaches the live output route as the route reads it: each event
  // with the name of its set field in `event`, offsets as strings, data as
  // bytes; the call has no deadline.
  it('streams a WatchOutput call with its request, and cancels it', async () => {
    const PROTO_DIR = path.join(process.cwd(), 'proto');
    const def = protoLoader.loadSync(path.join(PROTO_DIR, 'execution/v1/execution.proto'), {
      keepCase: true, longs: String, enums: String, defaults: true, oneofs: true, includeDirs: [PROTO_DIR],
    });
    const pkg = grpc.loadPackageDefinition(def) as any;
    const server = new grpc.Server();
    let received: any;
    let cancelled = false;
    server.addService(pkg.execution.v1.WorkerQuery.service, {
      listWorkers: () => {},
      watchOutput: (call: any) => {
        received = call.request;
        call.on('cancelled', () => (cancelled = true));
        call.write({ printed: { cursor: '1-2', container: 'dbt-job', offset: 17, data: Buffer.from('1 of 1 OK\n') } });
        call.write({ ended: { status: 'succeeded' } });
      },
    });
    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p))),
    );
    try {
      const watch = createExecutionClient(`127.0.0.1:${port}`).watchOutput({ task_id: 't-1', attempt: 2, after: '1-1' });
      const events: any[] = [];
      await new Promise<void>((resolve) =>
        watch.on('data', (ev) => {
          events.push(ev);
          if (events.length === 2) resolve();
        }),
      );
      watch.on('error', () => {});
      expect(received).toEqual({ task_id: 't-1', attempt: 2, after: '1-1' });
      expect(events[0].event).toBe('printed');
      expect(events[0].printed).toMatchObject({ cursor: '1-2', container: 'dbt-job', offset: '17' });
      expect(Buffer.from(events[0].printed.data).toString()).toBe('1 of 1 OK\n');
      expect(events[1]).toMatchObject({ event: 'ended', ended: { status: 'succeeded' } });
      watch.cancel();
      for (let i = 0; i < 100 && !cancelled; i++) await new Promise((r) => setTimeout(r, 10));
      expect(cancelled).toBe(true);
    } finally {
      server.forceShutdown();
    }
  });
});

// The ui loads execution.proto at runtime with the options the client uses, so
// the field set of its copy decides which fields of a worker reach the browser.
describe('proto wire: execution.proto', () => {
  const PROTO_DIR = path.join(process.cwd(), 'proto');
  const packageDefinition = protoLoader.loadSync(path.join(PROTO_DIR, 'execution/v1/execution.proto'), {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [PROTO_DIR],
  });

  it('loads WorkerQuery with ListWorkers, and carries every field the page shows', () => {
    const method = (packageDefinition as Record<string, any>)['execution.v1.WorkerQuery']?.ListWorkers;
    expect(method, 'missing rpc method: ListWorkers').toBeTruthy();
    const worker = {
      tenant_id: 'default', worker_id: 'worker', connected: true,
      connected_since: { seconds: '1780000000', nanos: 0 },
      from_address: '10.0.0.7:41234', version: '0.27.0',
      clock_offset_seconds: -0.4, clock_offset_known: true,
      held_by_instance: 'execution-controller-0', ready: true, failed_check: 'images',
      takeovers: '2', renewed_at: { seconds: '1780000050', nanos: 0 },
    };
    const decoded = method.responseDeserialize(
      method.responseSerialize({ workers: [worker], read_at: { seconds: '1780000060', nanos: 0 } }),
    );
    expect(decoded.workers[0]).toMatchObject(worker);
    expect(decoded.workers[0].disconnected_since).toBeNull();
    expect(decoded.read_at.seconds).toBe('1780000060');
  });

  it("carries each check's last result, and RunWorkerChecks with the worker it names", () => {
    const list = (packageDefinition as Record<string, any>)['execution.v1.WorkerQuery'].ListWorkers;
    const check = { check: 'warehouse', passed: false, problem: 'the login of sales (warehouse) cannot reach the warehouse',
      checked_at: { seconds: '1780000000', nanos: 0 }, running: true };
    const off = { check: 'network_policy', passed: false, problem: 'switched off: no Job network policy', off: true };
    const decoded = list.responseDeserialize(list.responseSerialize({ workers: [{ tenant_id: 't', worker_id: 'w', checks: [check, off] }] }));
    expect(decoded.workers[0].checks[0]).toMatchObject(check);
    expect(decoded.workers[0].checks[1]).toMatchObject(off);
    const run = (packageDefinition as Record<string, any>)['execution.v1.WorkerQuery'].RunWorkerChecks;
    expect(run, 'missing rpc method: RunWorkerChecks').toBeTruthy();
    expect(run.requestDeserialize(run.requestSerialize({ tenant_id: 'acme', worker_id: 'edge-1' }))).toMatchObject({ tenant_id: 'acme', worker_id: 'edge-1' });
  });

  // A stored file reaches the routes as its text, put together from the
  // chunks execution-controller sends, and a file it does not hold rejects
  // with the call's status.
  it('reads a stored file sent in chunks, and rejects a missing one with its status', async () => {
    const PROTO_DIR = path.join(process.cwd(), 'proto');
    const def = protoLoader.loadSync(path.join(PROTO_DIR, 'execution/v1/execution.proto'), {
      keepCase: true, longs: String, enums: String, defaults: true, oneofs: true, includeDirs: [PROTO_DIR],
    });
    const pkg = grpc.loadPackageDefinition(def) as any;
    const server = new grpc.Server();
    const keys: string[] = [];
    server.addService(pkg.execution.v1.StoredFileQuery.service, {
      readStoredFile: (call: any) => {
        keys.push(call.request.key);
        if (call.request.key === 'tenants/default/logs/missing.log') {
          call.emit('error', { code: grpc.status.NOT_FOUND, details: 'no file is stored there' });
          return;
        }
        call.write({ data: Buffer.from('Database Error in model ') });
        call.write({ data: Buffer.from('fct_orders\n') });
        call.end();
      },
    });
    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p))),
    );
    try {
      const client = createExecutionClient(`127.0.0.1:${port}`);
      await expect(client.readStoredFile('tenants/default/logs/d1.log')).resolves.toBe('Database Error in model fct_orders\n');
      await expect(client.readStoredFile('tenants/default/logs/missing.log')).rejects.toMatchObject({ code: grpc.status.NOT_FOUND });
      expect(keys).toEqual(['tenants/default/logs/d1.log', 'tenants/default/logs/missing.log']);
    } finally {
      server.forceShutdown();
    }
  });

  // The live numbers of many attempts come one message for each attempt, as they can be more
  // than one message may hold, and reach the route as one list. The user the read is made for
  // goes with the call, and a failed read rejects with the call's status.
  it('reads the live numbers of several attempts as one list, for the user that asks', async () => {
    const pkg = grpc.loadPackageDefinition(packageDefinition) as any;
    const server = new grpc.Server();
    const users: unknown[] = [];
    server.addService(pkg.execution.v1.WorkerQuery.service, {
      listLiveNumbers: (call: any) => {
        users.push(call.metadata.get(USER_ID_METADATA_KEY)[0]);
        if (call.request.attempts.length === 0) {
          call.emit('error', { code: grpc.status.UNAVAILABLE, details: 'the live numbers cannot be read now' });
          return;
        }
        for (const attempt of call.request.attempts) {
          call.write({ attempt, numbers: { stage: 'warehouse_time', memory_bytes: 0 }, queries: { queries: [{ position: 1, kind: 'x'.repeat(3 << 20) }] } });
        }
        call.end();
      },
    });
    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p))),
    );
    try {
      const client = createExecutionClient(`127.0.0.1:${port}`);
      const user = new grpc.Metadata();
      user.set(USER_ID_METADATA_KEY, 'okta|alice');
      const attempts = [{ task_id: 't1', attempt: 0 }, { task_id: 't2', attempt: 3 }];
      const held = await client.listLiveNumbers({ attempts }, user);
      expect(held.map(({ attempt }) => attempt)).toEqual(attempts);
      expect(held[0].numbers).toMatchObject({ stage: 'warehouse_time', memory_bytes: '0' });
      expect(held[0].numbers.memory_peak_bytes ?? null).toBeNull();
      await expect(client.listLiveNumbers({ attempts: [] }, user)).rejects.toMatchObject({ code: grpc.status.UNAVAILABLE });
      expect(users).toEqual(['okta|alice', 'okta|alice']);
    } finally {
      server.forceShutdown();
    }
  });
});
