import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'path';

const PROTO_PATH = path.join(process.cwd(), 'proto/execution/v1/execution.proto');
const PROTO_DIR = path.join(process.cwd(), 'proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
  includeDirs: [PROTO_DIR],
});

const proto = grpc.loadPackageDefinition(packageDefinition) as any;

// ExecutionClient reads execution-controller's internal port: its
// WorkerQuery service, which lists each worker's connection.
export interface ExecutionClient {
  listWorkers: (request: Record<string, never>) => Promise<any>;
}

// LIST_WORKERS_DEADLINE_MS bounds one ListWorkers call: shorter than the
// workers page's 10-second poll, so a read execution-controller never answers
// shows as an error before the next poll starts.
const LIST_WORKERS_DEADLINE_MS = 5000;

export function createExecutionClient(address: string, deadlineMs = LIST_WORKERS_DEADLINE_MS): ExecutionClient {
  const stub = new proto.execution.v1.WorkerQuery(address, grpc.credentials.createInsecure());
  return {
    listWorkers: (request) =>
      new Promise((resolve, reject) =>
        stub.listWorkers(request, { deadline: Date.now() + deadlineMs }, (err: any, res: any) =>
          err ? reject(err) : resolve(res)
        )
      ),
  };
}
