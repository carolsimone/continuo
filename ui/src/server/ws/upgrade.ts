import type { WebSocketServer } from 'ws';
import type { IncomingMessage, Server } from 'http';
import { audit } from '../auth/audit';
import type { AuthUser } from '../auth/types';

// WsRoute is one WebSocket path the server takes: the socket server whose
// 'connection' handler serves it, and who may open it.
export interface WsRoute {
  path: string;
  wss: WebSocketServer;
  allow: (user: AuthUser) => boolean;
}

export interface UpgradeOptions {
  routes: WsRoute[];
  // Resolves the upgrade request to a user; returning null refuses it.
  // Defaults to deny-all, so no socket opens on a server wired without it.
  authenticate?: (req: IncomingMessage) => Promise<AuthUser | null>;
  // When set, a browser upgrade whose Origin header is not exactly this value
  // is refused with 403 before authentication, as csrfOriginCheck does for
  // /api routes, against cross-site WebSocket hijacking. A request with no
  // Origin header (a non-browser client) is let through. Undefined in dev
  // mode, which skips the check.
  allowedOrigin?: string;
}

function refuse(socket: NodeJS.WritableStream & { destroy(): void }, status: string): void {
  socket.write(`HTTP/1.1 ${status}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}

// attachWebSockets serves the routes' WebSocket paths on server: an upgrade
// to any other path is closed, one from another origin is 403, one from no
// signed-in user or a user the route does not allow is 401, and a failed
// authentication is 503. The authenticated user is the 'connection' event's
// third argument.
export function attachWebSockets(server: Server, opts: UpgradeOptions): void {
  const authenticate = opts.authenticate ?? (async () => null);
  server.on('upgrade', (req, socket, head) => {
    const { pathname } = new URL(req.url ?? '/', 'http://localhost');
    const route = opts.routes.find((r) => r.path === pathname);
    if (!route) {
      socket.destroy();
      return;
    }
    const origin = req.headers.origin;
    if (opts.allowedOrigin && origin && origin !== opts.allowedOrigin) {
      audit('ws_denied', { path: route.path, origin, outcome: 'cross_origin' });
      refuse(socket, '403 Forbidden');
      return;
    }
    authenticate(req)
      .then((user) => {
        if (!user || !route.allow(user)) {
          audit('ws_denied', { path: route.path, user_id: user?.userId, outcome: user ? 'forbidden' : 'unauthenticated' });
          refuse(socket, '401 Unauthorized');
          return;
        }
        route.wss.handleUpgrade(req, socket, head, (ws) => route.wss.emit('connection', ws, req, user));
      })
      .catch((err) => {
        console.error('ws auth error:', err);
        refuse(socket, '503 Service Unavailable');
      });
  });
}
