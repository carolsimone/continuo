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

// WatchOutputRequest names a production attempt by its task and number, and
// the cursor of the last live output entry the caller holds ('' for all).
export interface WatchOutputRequest {
  task_id: string;
  attempt: number;
  after: string;
}

// OutputWatch is one WatchOutput call: its events arrive as 'data', and it
// ends with 'end' or 'error'.
export interface OutputWatch {
  cancel(): void;
  // pause stops reading the call's events and resume reads on; while it is
  // paused, HTTP/2's flow control holds the events back in the sender.
  pause(): void;
  resume(): void;
  on(event: 'data', cb: (ev: any) => void): void;
  on(event: 'error', cb: (err: Error) => void): void;
  on(event: 'end', cb: () => void): void;
}

// ReadLogRequest names the attempt whose log is read: a production attempt
// by its task and number, or any attempt, a release check leg's node
// included, by its id.
export type ReadLogRequest = { task_id: string; attempt: number } | { attempt_id: string };

// LogRead is one ReadLog call: a header first, then the log's bytes, each as
// 'data'; it ends with 'end' or 'error'. While it is paused, HTTP/2's flow
// control holds the bytes back in the sender.
export interface LogRead {
  cancel(): void;
  pause(): void;
  resume(): void;
  on(event: 'data', cb: (m: any) => void): void;
  on(event: 'error', cb: (err: Error) => void): void;
  on(event: 'end', cb: () => void): void;
}

// ExecutionClient reads execution-controller's internal port: its
// WorkerQuery service, which lists each worker's connection and the last
// result of each of its checks, asks a worker to run its checks again,
// serves the live output of the attempts that run, and reads an attempt's
// full log from the customer's bucket through its worker.
export interface ExecutionClient {
  listWorkers: (request: Record<string, never>) => Promise<any>;
  runWorkerChecks: (request: { tenant_id: string; worker_id: string }) => Promise<any>;
  watchOutput: (request: WatchOutputRequest) => OutputWatch;
  readLog: (request: ReadLogRequest) => LogRead;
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
    // A request only records the ask, so it gets the same short deadline.
    runWorkerChecks: (request) =>
      new Promise((resolve, reject) =>
        stub.runWorkerChecks(request, { deadline: Date.now() + deadlineMs }, (err: any, res: any) =>
          err ? reject(err) : resolve(res)
        )
      ),
    // A watch has no deadline: it lasts while the attempt runs and the
    // viewer stays.
    watchOutput: (request) => stub.watchOutput(request) as OutputWatch,
    // A read has no deadline of its own: execution-controller ends it when
    // the worker does not answer, and the route cancels it when the reader
    // leaves.
    readLog: (request) => stub.readLog(request) as LogRead,
  };
}
