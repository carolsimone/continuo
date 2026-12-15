import { WebSocketServer, WebSocket } from 'ws';
import type { IncomingMessage } from 'http';
import { status as grpcStatus } from '@grpc/grpc-js';
import type { OutputWatch, WatchOutputRequest } from '../clients/execution-client';
import type { WsRoute } from './upgrade';

export interface AttemptOutputOptions {
  // Opens a WatchOutput call of execution-controller's internal port; the
  // call is cancelled when the socket closes.
  watchOutput: (request: WatchOutputRequest) => OutputWatch;
}

// A frame of the live output socket. Times are ISO 8601, null when unset;
// printed data is base64, since a chunk can end inside a character.
export type OutputFrame =
  | { type: 'accepted'; at: string | null }
  | { type: 'connection'; worker_id: string; up: boolean; down_since: string | null }
  | { type: 'container_started'; cursor: string; container: string; at: string | null }
  | { type: 'printed'; cursor: string; container: string; offset: number; data: string }
  | { type: 'container_ended'; cursor: string; container: string; exit_code: number; reason: string; at: string | null }
  | { type: 'ended'; status: string }
  | { type: 'error'; code: 'not_found' | 'invalid' | 'unavailable'; message: string };

function iso(ts: { seconds?: string | number; nanos?: number } | null | undefined): string | null {
  if (!ts) return null;
  return new Date(Number(ts.seconds ?? 0) * 1000 + Math.floor((ts.nanos ?? 0) / 1e6)).toISOString();
}

// toFrame is the frame of one WatchOutput event, as @grpc/proto-loader reads
// it (oneofs: the set field's name in `event`; longs as strings).
function toFrame(ev: any): OutputFrame | null {
  switch (ev?.event) {
    case 'accepted':
      return { type: 'accepted', at: iso(ev.accepted?.at) };
    case 'connection':
      return {
        type: 'connection',
        worker_id: ev.connection.worker_id,
        up: Boolean(ev.connection.up),
        down_since: iso(ev.connection.down_since),
      };
    case 'container_started':
      return { type: 'container_started', cursor: ev.container_started.cursor, container: ev.container_started.container, at: iso(ev.container_started.at) };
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
        at: iso(ev.container_ended.at),
      };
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
    const attempt = Number(url.searchParams.get('attempt') ?? '');
    if (task === '' || !Number.isInteger(attempt) || attempt < 0) {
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
    watch.on('data', (ev) => {
      const frame = toFrame(ev);
      if (frame) send(ws, frame);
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
