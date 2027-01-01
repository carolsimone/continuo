// A fake of release-controller's HTTP API, the part the ui server reads: one
// promoted release, which is the live release every mock run executes on, an
// empty release queue and no release check. A path it does not serve answers
// 404, and a write 501, and both are logged.
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { allNodes, MOCK_RELEASE_ID, type MockState } from './mock-scenarios';

const DAY = 24 * 3600 * 1000;

// A time as release-controller writes it: RFC3339 in UTC, to the second.
const rfc3339 = (date: Date) => date.toISOString().replace(/\.\d{3}Z$/, 'Z');

function release(state: MockState) {
  const received = new Date(state.builtAt.getTime() - 2 * DAY);
  const stages = ['received', 'compiling', 'parsing', 'checking_tables', 'seed_building', 'validating', 'promoted'];
  const transitions = stages.map((to, i) => ({ to, at: rfc3339(new Date(received.getTime() + i * 40_000)) }));
  return {
    release_id: MOCK_RELEASE_ID,
    status: 'promoted',
    created_at: rfc3339(received),
    resolved_at: transitions[transitions.length - 1].at,
    node_count: allNodes(state).size,
    transitions,
  };
}

function listItem(state: MockState) {
  const r = release(state);
  return {
    release_id: r.release_id, status: r.status, created_at: r.created_at, resolved_at: r.resolved_at,
    node_count: r.node_count, bootstrap: false, reject_reason: '', repo: '', commit_sha: '',
  };
}

function detail(state: MockState) {
  const r = release(state);
  return {
    release_id: r.release_id,
    status: r.status,
    changed_project: 'core',
    manifest_kind: 'dbt',
    transitions: r.transitions,
    validation_node_ids: [],
    reject_reason: '',
    reject_detail: '',
    failing_nodes: [],
    per_node_results: [],
    image_tags: { core: 'mock-1' },
    image_digests: {},
    bootstrap: false,
    rebaseline: false,
    repo: '',
    commit_sha: '',
    round: 1,
    notices: [],
    continuo_contracts: '',
    contract_bundle_uri: '',
    contract_bundle_sha256: '',
  };
}

function answer(res: http.ServerResponse, status: number, body: unknown) {
  if (typeof body === 'string') {
    res.writeHead(status, { 'content-type': 'text/plain' });
    res.end(`${body}\n`);
    return;
  }
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

export async function startMockReleaseController(state: MockState, address: string): Promise<{ port: number; server: http.Server }> {
  const server = http.createServer((req, res) => {
    const path = new URL(req.url ?? '/', 'http://mock').pathname;
    if (req.method !== 'GET') {
      console.error(`[mock-backend] release-controller ${req.method} ${path} is not mocked; answering 501`);
      return answer(res, 501, `the mock does not serve ${req.method} ${path}`);
    }
    if (path === '/releases') return answer(res, 200, { releases: [listItem(state)], next_cursor: '' });
    if (path === `/releases/${MOCK_RELEASE_ID}`) return answer(res, 200, detail(state));
    if (path.startsWith('/releases/')) return answer(res, 404, 'release not found');
    if (path === '/live-release') {
      const r = release(state);
      return answer(res, 200, { live_release_id: r.release_id, node_count: r.node_count, updated_at: r.resolved_at });
    }
    if (path === '/release-queue') return answer(res, 200, { active: null });
    if (path === '/release-checks') return answer(res, 200, { checks: [] });
    if (path.startsWith('/release-checks/')) return answer(res, 404, 'release check not found');
    console.error(`[mock-backend] release-controller GET ${path} is not mocked; answering 404`);
    answer(res, 404, 'not found');
  });
  const [host, port] = splitAddress(address);
  await new Promise<void>((resolve) => server.listen(port, host, resolve));
  return { port: (server.address() as AddressInfo).port, server };
}

function splitAddress(address: string): [string, number] {
  const i = address.lastIndexOf(':');
  return [address.slice(0, i), Number(address.slice(i + 1))];
}
