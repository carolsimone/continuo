import { WebSocketServer, WebSocket } from 'ws';
import type { IncomingMessage } from 'http';
import { status as grpcStatus } from '@grpc/grpc-js';
import type { OutputWatch, WatchOutputRequest } from '../clients/execution-client';
import type { WsRoute } from './upgrade';
import { numberOrNull, toListedQuery, toQueryTotals } from '../routes/task-attempt';
import { toISO } from '../routes/timestamp';
import type { LiveNumbers, OutputFrame } from './output-frame';

export interface AttemptOutputOptions {
  // Opens a WatchOutput call of execution-controller's internal port; the
  // call is cancelled when the socket closes.
  watchOutput: (request: WatchOutputRequest) => OutputWatch;
  // How many bytes of frames may wait to be written to one socket before
  // the route stops reading its watch; MAX_PENDING_BYTES by default.
  maxPendingBytes?: number;
}

// MAX_PENDING_BYTES bounds what one slow browser holds in the ui server:
// past it the route stops reading the watch, so HTTP/2's flow control holds
// the output back in execution-controller, which waits to send it.
const MAX_PENDING_BYTES = 1 << 20;

// MAX_ATTEMPT is the largest attempt number the request's int32 carries.
const MAX_ATTEMPT = 2147483647;

// toLiveNumbers maps the live numbers of a WatchOutput event onto their frame.
function toLiveNumbers(n: any): LiveNumbers {
  return {
    at: toISO(n.at),
    stage: n.stage,
    memory_bytes: numberOrNull(n.memory_bytes),
    memory_peak_bytes: numberOrNull(n.memory_peak_bytes),
    cpu_time_milliseconds: numberOrNull(n.cpu_time_milliseconds),
    runtime_start_milliseconds: numberOrNull(n.runtime_start_milliseconds),
    warehouse_time_milliseconds: numberOrNull(n.warehouse_time_milliseconds),
    runtime_work_milliseconds: numberOrNull(n.runtime_work_milliseconds),
    waiting: n.waiting && {
      position: Number(n.waiting.position),
      kind: n.waiting.kind,
      milliseconds: Number(n.waiting.milliseconds),
    },
    query_totals: (n.query_totals ?? []).map(toQueryTotals),
  };
}

// toFrame is the frame of one WatchOutput event, as @grpc/proto-loader reads
// it (oneofs: the set field's name in `event`; longs as strings).
function toFrame(ev: any): OutputFrame | null {
  switch (ev?.event) {
    case 'accepted':
      return { type: 'accepted', at: toISO(ev.accepted?.at) };
    case 'connection':
      return {
        type: 'connection',
        worker_id: ev.connection.worker_id,
        up: Boolean(ev.connection.up),
        down_since: toISO(ev.connection.down_since),
      };
    case 'container_started':
      return { type: 'container_started', cursor: ev.container_started.cursor, container: ev.container_started.container, at: toISO(ev.container_started.at) };
    case 'printed':
      return {
        type: 'printed',
        cursor: ev.printed.cursor,
        container: ev.printed.container,
        offset: Number(ev.printed.offset),
        data: Buffer.from(ev.printed.data ?? []).toString('base64'),
      };
    case 'container_ended':
      return {
        type: 'container_ended',
        cursor: ev.container_ended.cursor,
        container: ev.container_ended.container,
        exit_code: ev.container_ended.exit_code,
        reason: ev.container_ended.reason,
        at: toISO(ev.container_ended.at),
      };
    case 'numbers':
      return { type: 'numbers', ...toLiveNumbers(ev.numbers) };
    case 'queries':
      return { type: 'queries', queries: (ev.queries.queries ?? []).map(toListedQuery) };
    case 'ended':
      return { type: 'ended', status: ev.ended.status };
  }
  return null;
}

function send(ws: WebSocket, frame: OutputFrame): void {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(frame));
}

// attemptOutputRoute is the live output path, /ws/attempt-output?task=<task
// id>&attempt=<number>[&after=<cursor>], for any signed-in user. It opens a
// WatchOutput call for the attempt and sends each of its events as a JSON
// frame; once the call ends the socket closes, and once the socket closes the
// call is cancelled. A failed call sends one error frame first: not_found (no
// such attempt yet), invalid, or unavailable.
export function attemptOutputRoute(opts: AttemptOutputOptions): WsRoute {
  const wss = new WebSocketServer({ noServer: true });
  wss.on('connection', (ws: WebSocket, req: IncomingMessage) => {
    const url = new URL(req.url ?? '/', 'http://localhost');
    const task = url.searchParams.get('task') ?? '';
    const raw = url.searchParams.get('attempt') ?? '';
    const attempt = /^\d{1,10}$/.test(raw) ? Number(raw) : -1;
    if (task === '' || attempt < 0 || attempt > MAX_ATTEMPT) {
      send(ws, { type: 'error', code: 'invalid', message: 'task and attempt (a whole number from 0) are required' });
      ws.close();
      return;
    }
    let watch: OutputWatch;
    try {
      watch = opts.watchOutput({ task_id: task, attempt, after: url.searchParams.get('after') ?? '' });
    } catch (err: any) {
      send(ws, { type: 'error', code: 'unavailable', message: err?.message ?? 'execution-controller unavailable' });
      ws.close();
      return;
    }
    // pending counts the bytes of frames handed to the socket and not yet
    // written; past the limit the route stops reading the watch until they
    // are written.
    const limit = opts.maxPendingBytes ?? MAX_PENDING_BYTES;
    let pending = 0;
    let paused = false;
    watch.on('data', (ev) => {
      const frame = toFrame(ev);
      if (!frame) return;
      if (ws.readyState !== WebSocket.OPEN) return;
      const text = JSON.stringify(frame);
      pending += text.length;
      ws.send(text, () => {
        pending -= text.length;
        if (paused && pending <= limit) {
          paused = false;
          watch.resume();
        }
      });
      if (!paused && pending > limit) {
        paused = true;
        watch.pause();
      }
    });
    watch.on('error', (err: any) => {
      // CANCELLED is the call this socket cancelled when it closed.
      if (err?.code !== grpcStatus.CANCELLED) {
        const code = err?.code === grpcStatus.NOT_FOUND ? 'not_found' : err?.code === grpcStatus.INVALID_ARGUMENT ? 'invalid' : 'unavailable';
        send(ws, { type: 'error', code, message: err?.message ?? 'execution-controller unavailable' });
      }
      ws.close();
    });
    watch.on('end', () => ws.close());
    ws.on('error', () => watch.cancel());
    ws.on('close', () => watch.cancel());
  });
  return { path: '/ws/attempt-output', wss, allow: () => true };
}
