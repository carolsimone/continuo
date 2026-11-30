import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import express from 'express';
import net from 'net';
import path from 'path';
import request from 'supertest';
import { createGrpcClient } from '../../src/server/clients/grpc-client';
import { createNodesRouter } from '../../src/server/routes/nodes';

// These tests send a refusal through real grpc-js: an in-process RunService
// answers with a gRPC status, the ui's own RunService client receives it, and
// the route answers the browser. They pin what the hand-built errors of the
// other route tests assume about grpc-js's error shape.

const REQUEST_ID = '5d21c0de-0000-4000-8000-000000000001';
const REFUSAL =
  'seed_full_refresh_disabled: the seed sets +full_refresh: false, so a full refresh cannot rebuild it: analytics.seed_table_1';

function loadRunService(): any {
  const definition = protoLoader.loadSync(path.join(process.cwd(), 'proto/run.proto'), {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [path.join(process.cwd(), 'proto')],
  });
  return (grpc.loadPackageDefinition(definition) as any).run.v1.RunService;
}

function bindServer(server: grpc.Server): Promise<number> {
  return new Promise((resolve, reject) =>
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, port) =>
      err ? reject(err) : resolve(port),
    ),
  );
}

// closedPort is a loopback port that nothing listens on: one the kernel
// handed out and that was released at once.
function closedPort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once('error', reject);
    probe.listen(0, '127.0.0.1', () => {
      const { port } = probe.address() as net.AddressInfo;
      probe.close(() => resolve(port));
    });
  });
}

function appFor(address: string) {
  const app = express();
  app.use(express.json());
  app.use('/api/nodes', createNodesRouter(createGrpcClient(address), {} as any));
  return app;
}

describe('a RunService refusal over real grpc-js', () => {
  const server = new grpc.Server();
  let address = '';

  beforeAll(async () => {
    server.addService(loadRunService().service, {
      startSingleNodeRun: (_call: unknown, cb: grpc.sendUnaryData<unknown>) =>
        cb({ code: grpc.status.INVALID_ARGUMENT, details: REFUSAL }),
    });
    address = `127.0.0.1:${await bindServer(server)}`;
  });

  afterAll(() => {
    server.forceShutdown();
  });

  it("answers run-controller's own text, without the status code and name grpc-js puts before it", async () => {
    const res = await request(appFor(address))
      .post('/api/nodes/project-1/analytics/seed_table_1/run')
      .send({ request_id: REQUEST_ID, operation: 'full_refresh' });

    expect(res.status).toBe(400);
    expect(res.body.error).toBe(REFUSAL);
  });
});

describe('a RunService call that reaches no server', () => {
  it("answers grpc-js's own text of the failure, without the status code and name", async () => {
    const port = await closedPort();

    const res = await request(appFor(`127.0.0.1:${port}`))
      .post('/api/nodes/project-1/analytics/seed_table_1/run')
      .send({ request_id: REQUEST_ID });

    expect(res.status).toBe(500);
    expect(res.body.error).not.toMatch(/^\d+ [A-Z_]+:/);
    expect(res.body.error).toMatch(/ECONNREFUSED/);
  });
});
