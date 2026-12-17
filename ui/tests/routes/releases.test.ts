import { describe, it, expect, vi } from 'vitest';
import express from 'express';
import request from 'supertest';
import * as grpc from '@grpc/grpc-js';
import { createReleasesRouter } from '../../src/server/routes/releases';
import { createLiveReleaseRouter } from '../../src/server/routes/live-release';
import { createLogsRouter } from '../../src/server/routes/logs';

// appWith mounts the release routes as app.ts does: the release list and
// detail under /api/releases, the live release and stored logs beside it.
function appWith(deps: any) {
  const app = express();
  app.use(express.json());
  app.use('/api/releases', createReleasesRouter(deps.client, deps.authorResolver));
  app.use('/api/live-release', createLiveReleaseRouter(deps.client));
  app.use('/api/logs', createLogsRouter(deps.getLog ?? vi.fn()));
  return app;
}

describe('releases router', () => {
  it('proxies the list', async () => {
    const client = { listReleases: vi.fn().mockResolvedValue({ releases: [{ release_id: 'r1' }], next_cursor: '' }) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases?status=promoted');
    expect(res.status).toBe(200);
    expect(res.body.releases[0].release_id).toBe('r1');
    expect(client.listReleases).toHaveBeenCalledWith(expect.objectContaining({ status: 'promoted' }));
  });

  // Release ids may be any of [A-Za-z0-9._-], so "live-release" and "log" are
  // release ids like any other: their detail must reach getRelease.
  it.each(['live-release', 'log'])('serves the release whose id is %s', async (id) => {
    const client = {
      getRelease: vi.fn().mockResolvedValue({ release_id: id, status: 'promoted' }),
      getLiveRelease: vi.fn(),
    };
    const getLog = vi.fn();
    const app = appWith({ client, getLog });
    const res = await request(app).get(`/api/releases/${id}`);
    expect(res.status).toBe(200);
    expect(res.body.release_id).toBe(id);
    expect(client.getRelease).toHaveBeenCalledWith(id);
    expect(client.getLiveRelease).not.toHaveBeenCalled();
    expect(getLog).not.toHaveBeenCalled();
  });

  it('rate-limits the GitHub-backed list route but not the other release routes', async () => {
    const client = {
      listReleases: vi.fn().mockResolvedValue({ releases: [], next_cursor: '' }),
      getLiveRelease: vi.fn().mockResolvedValue({ live_release_id: 'r', node_count: 1 }),
    };
    const app = appWith({ client, getLog: vi.fn() });

    const list = await request(app).get('/api/releases');
    expect(list.headers['ratelimit-limit']).toBeDefined();

    // The live release is polled every 5s and must not share the list's budget.
    const live = await request(app).get('/api/live-release');
    expect(live.status).toBe(200);
    expect(live.headers['ratelimit-limit']).toBeUndefined();
  });

  it('enriches each release with its commit author', async () => {
    const client = {
      listReleases: vi.fn().mockResolvedValue({
        releases: [
          { release_id: 'r1', repo: 'acme/dbt', commit_sha: 'sha1' },
          { release_id: 'r2', repo: 'acme/dbt', commit_sha: 'sha2' },
        ],
        next_cursor: '',
      }),
    };
    const authorResolver = {
      resolve: vi.fn(async (_repo: string, sha: string) => ({ login: sha === 'sha1' ? 'alice' : 'bob' })),
    };
    const app = appWith({ client, getLog: vi.fn(), authorResolver });
    const res = await request(app).get('/api/releases');
    expect(res.status).toBe(200);
    expect(res.body.releases[0].author).toEqual({ login: 'alice' });
    expect(res.body.releases[1].author).toEqual({ login: 'bob' });
  });

  it('resolves each distinct commit only once', async () => {
    const client = {
      listReleases: vi.fn().mockResolvedValue({
        releases: [
          { release_id: 'r1', repo: 'acme/dbt', commit_sha: 'same' },
          { release_id: 'r2', repo: 'acme/dbt', commit_sha: 'same' },
        ],
        next_cursor: '',
      }),
    };
    const authorResolver = { resolve: vi.fn().mockResolvedValue({ login: 'alice' }) };
    const app = appWith({ client, getLog: vi.fn(), authorResolver });
    await request(app).get('/api/releases');
    expect(authorResolver.resolve).toHaveBeenCalledTimes(1);
  });

  it('returns the list even when one author lookup fails', async () => {
    const client = {
      listReleases: vi.fn().mockResolvedValue({
        releases: [
          { release_id: 'r1', repo: 'acme/dbt', commit_sha: 'bad' },
          { release_id: 'r2', repo: 'acme/dbt', commit_sha: 'good' },
        ],
        next_cursor: '',
      }),
    };
    const authorResolver = {
      resolve: vi.fn(async (_repo: string, sha: string) => {
        if (sha === 'bad') throw new Error('github down');
        return { login: 'bob' };
      }),
    };
    const app = appWith({ client, getLog: vi.fn(), authorResolver });
    const res = await request(app).get('/api/releases');
    expect(res.status).toBe(200);
    expect(res.body.releases[0].author).toBeUndefined();
    expect(res.body.releases[1].author).toEqual({ login: 'bob' });
  });

  it('passes the list through unchanged when no author resolver is configured', async () => {
    const client = {
      listReleases: vi.fn().mockResolvedValue({
        releases: [{ release_id: 'r1', repo: 'acme/dbt', commit_sha: 'sha1' }],
        next_cursor: '',
      }),
    };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases');
    expect(res.status).toBe(200);
    expect(res.body.releases[0].author).toBeUndefined();
  });

  it('streams a per-node log by key', async () => {
    const getLog = vi.fn().mockResolvedValue('LOG CONTENT');
    const app = appWith({ client: {}, getLog });
    const res = await request(app).get('/api/logs?key=k/a.log');
    expect(res.status).toBe(200);
    expect(res.text).toBe('LOG CONTENT');
    expect(getLog).toHaveBeenCalledWith('k/a.log');
  });

  it('400s when the log key is missing', async () => {
    const app = appWith({ client: {}, getLog: vi.fn() });
    const res = await request(app).get('/api/logs');
    expect(res.status).toBe(400);
  });

  // execution-controller's answer decides the status: no file at the key is
  // 404, a key that names no object 400, any other failure (a sealed file
  // that does not open, a read that fails) 502.
  it.each([
    [grpc.status.NOT_FOUND, 404],
    [grpc.status.INVALID_ARGUMENT, 400],
    [grpc.status.DATA_LOSS, 502],
    [grpc.status.UNAVAILABLE, 502],
  ])('answers a read that fails with gRPC code %i with %i', async (code, status) => {
    const getLog = vi.fn().mockRejectedValue(Object.assign(new Error('read failed'), { code }));
    const res = await request(appWith({ client: {}, getLog })).get('/api/logs?key=tenants/default/logs/a.log');
    expect(res.status).toBe(status);
    expect(res.body.error).toBe('Failed to fetch log from storage');
  });

  it('503s without execution-controller to read through', async () => {
    const app = express();
    app.use('/api/logs', createLogsRouter());
    const res = await request(app).get('/api/logs?key=tenants/default/logs/a.log');
    expect(res.status).toBe(503);
  });

  it('proxies release detail by id', async () => {
    const client = { getRelease: vi.fn().mockResolvedValue({ release_id: 'rX', status: 'rejected' }) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/rX');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('rejected');
    expect(client.getRelease).toHaveBeenCalledWith('rX');
  });

  // The release page reads the parse timings from this route, so the route hands
  // release-controller's object on as it is: no field list to keep in step.
  it('passes the parse timings of a release through, as release-controller sent them', async () => {
    const release = {
      release_id: 'rX', status: 'promoted',
      parse_ms: 2140, contracts_ms: 610, contracts_by_family: { dbt: 45, python: 3 },
    };
    const client = { getRelease: vi.fn().mockResolvedValue(release) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/rX');
    expect(res.status).toBe(200);
    expect(res.body.parse_ms).toBe(2140);
    expect(res.body.contracts_ms).toBe(610);
    expect(res.body.contracts_by_family).toEqual({ dbt: 45, python: 3 });
  });

  it('keeps the parse timings when it adds the commit url', async () => {
    const release = {
      release_id: 'rX', status: 'promoted', repo: 'acme/dbt', commit_sha: 'abc1234',
      parse_ms: 2140, contracts_ms: 610, contracts_by_family: { dbt: 45 },
    };
    const client = { getRelease: vi.fn().mockResolvedValue(release) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/rX');
    expect(res.status).toBe(200);
    expect(res.body.commit_url).toBe('https://github.com/acme/dbt/commit/abc1234');
    expect(res.body.parse_ms).toBe(2140);
    expect(res.body.contracts_ms).toBe(610);
    expect(res.body.contracts_by_family).toEqual({ dbt: 45 });
  });

  it('names none of the parse timings when release-controller sent none', async () => {
    const client = { getRelease: vi.fn().mockResolvedValue({ release_id: 'rX', status: 'rejected' }) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/rX');
    expect(res.status).toBe(200);
    for (const field of ['parse_ms', 'contracts_ms', 'contracts_by_family']) {
      expect(res.body).not.toHaveProperty(field);
    }
  });

  it('maps upstream error status (404) to the response', async () => {
    const err: any = new Error('release-controller /releases/missing -> 404');
    err.status = 404;
    const client = { getRelease: vi.fn().mockRejectedValue(err) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/missing');
    expect(res.status).toBe(404);
    expect(res.body.error).not.toContain('release-controller /releases'); // no internal detail leaked
  });

  it('POST /api/releases/:id/retry-remediation passes release-controller status and body through', async () => {
    const client = { retryRemediation: vi.fn().mockResolvedValue({ status: 409, body: { error: 'fix_open', pr_url: 'https://x/pr/7' } }) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).post('/api/releases/rel-1/retry-remediation');
    expect(res.status).toBe(409);
    expect(res.body).toEqual({ error: 'fix_open', pr_url: 'https://x/pr/7' });
    expect(client.retryRemediation).toHaveBeenCalledWith('rel-1');
  });

  it('POST /api/releases/:id/retry-remediation answers 502 when release-controller is unreachable', async () => {
    const client = { retryRemediation: vi.fn().mockRejectedValue(new Error('ECONNREFUSED')) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).post('/api/releases/rel-1/retry-remediation');
    expect(res.status).toBe(502);
  });

  it('lists a release\'s release checks', async () => {
    const client = { listReleaseChecks: vi.fn().mockResolvedValue({ checks: [{ check_id: 'verify-rel-1-core-a1', status: 'passed' }] }) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/rel-1/release-checks');
    expect(res.status).toBe(200);
    expect(res.body.checks[0].check_id).toBe('verify-rel-1-core-a1');
    expect(client.listReleaseChecks).toHaveBeenCalledWith('rel-1');
  });
});

describe('releases router — commit link', () => {
  it('attaches the commit page URL under the configured GitHub web host to a release detail', async () => {
    const client = { getRelease: vi.fn().mockResolvedValue({ release_id: 'r1', repo: 'acme/demo', commit_sha: 'abcdef1234567' }) };
    const app = express();
    app.use('/api/releases', createReleasesRouter(client as any, undefined, 'https://ghe.example.com'));
    const res = await request(app).get('/api/releases/r1');
    expect(res.status).toBe(200);
    expect(res.body.commit_url).toBe('https://ghe.example.com/acme/demo/commit/abcdef1234567');
  });

  it('attaches no commit URL when the release records no repo or commit', async () => {
    const client = { getRelease: vi.fn().mockResolvedValue({ release_id: 'r1', repo: 'acme/demo' }) };
    const app = appWith({ client, getLog: vi.fn() });
    const res = await request(app).get('/api/releases/r1');
    expect(res.status).toBe(200);
    expect(res.body).not.toHaveProperty('commit_url');
  });
});
