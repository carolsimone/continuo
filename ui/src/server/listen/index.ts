import http from 'http';
import type { RequestListener, Server } from 'http';

// A server whose port is bound and which answers 503 until serve hands it the
// app.
export interface StartingServer {
  server: Server;
  serve(app: RequestListener): void;
}

// The answer to a request that arrives after the bind and before the app is
// attached: 503 with Retry-After, so a client or probe tries again.
const answerStarting: RequestListener = (_req, res) => {
  res.statusCode = 503;
  res.setHeader('Retry-After', '1');
  res.end('starting');
};

// bindPort binds port and resolves once the server holds it, or rejects with
// the bind error (EADDRINUSE for a taken port). main() calls it before
// anything connects out: Linux hands an outgoing connection a local port from
// 32768-60999, so a connection opened first could hold the port. Until serve
// is called, every request is answered 503.
export function bindPort(port: number): Promise<StartingServer> {
  let handler: RequestListener = answerStarting;
  const server = http.createServer((req, res) => handler(req, res));
  return new Promise((resolve, reject) => {
    const failed = (err: Error) => reject(err);
    server.once('error', failed);
    server.listen(port, () => {
      server.off('error', failed);
      resolve({
        server,
        serve: (app) => {
          handler = app;
        },
      });
    });
  });
}
