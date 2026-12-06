import { describe, it, expect } from 'vitest';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'path';
import { createExecutionClient } from '../../src/server/clients/execution-client';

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
});
