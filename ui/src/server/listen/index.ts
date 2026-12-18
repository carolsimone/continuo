import type { Server } from 'http';

// bindPort binds server to port and resolves once it holds the port, or
// rejects with the bind error (EADDRINUSE for a taken port). main() calls it
// before anything connects out: Linux hands an outgoing connection a local
// port from 32768-60999, so a connection opened first could hold the port.
// A request that arrives before main() attaches the app waits for it.
export function bindPort(server: Server, port: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const failed = (err: Error) => reject(err);
    server.once('error', failed);
    server.listen(port, () => {
      server.off('error', failed);
      resolve();
    });
  });
}
