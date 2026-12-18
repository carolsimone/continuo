import http from 'http';
import net from 'net';
import { afterEach, describe, expect, it } from 'vitest';
import { bindPort } from '../../src/server/listen';

const servers: http.Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(undefined)))));
});

function portOf(server: http.Server): number {
  return (server.address() as net.AddressInfo).port;
}

describe('bindPort', () => {
  it('holds the port once it resolves, before any request handler is attached', async () => {
    const server = http.createServer();
    servers.push(server);
    await bindPort(server, 0);

    server.on('request', (_req, res) => res.end('ok'));
    const body = await fetch(`http://127.0.0.1:${portOf(server)}/`).then((r) => r.text());
    expect(body).toBe('ok');
  });

  it('rejects with EADDRINUSE when another server holds the port', async () => {
    const taken = http.createServer();
    servers.push(taken);
    await bindPort(taken, 0);

    const second = http.createServer();
    await expect(bindPort(second, portOf(taken))).rejects.toMatchObject({ code: 'EADDRINUSE' });
  });
});
