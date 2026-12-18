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
  it('answers 503 once the port is bound, and the app once serve hands it over', async () => {
    const { server, serve } = await bindPort(0);
    servers.push(server);
    const url = `http://127.0.0.1:${portOf(server)}/`;

    const early = await fetch(url);
    expect(early.status).toBe(503);
    expect(early.headers.get('retry-after')).toBe('1');
    expect(await early.text()).toBe('starting');

    serve((_req, res) => res.end('ok'));
    const ready = await fetch(url);
    expect(ready.status).toBe(200);
    expect(await ready.text()).toBe('ok');
  });

  it('rejects with EADDRINUSE when another server holds the port', async () => {
    const taken = await bindPort(0);
    servers.push(taken.server);

    await expect(bindPort(portOf(taken.server))).rejects.toMatchObject({ code: 'EADDRINUSE' });
  });
});
