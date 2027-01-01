// A fake of release-controller's HTTP API, the part the ui server reads: one
// promoted release, which is the live release every mock run executes on, a
// newer one its release check rejected, an empty release queue and no release
// check of a fix. A path it does not serve answers 404, and a write 501, and
// both are logged.
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import type { NodeValidationResult, ReleaseWarning } from '../src/client/types';
import { allNodes, MOCK_REJECTED_RELEASE_ID, MOCK_RELEASE_ID, type MockState } from './mock-scenarios';

const DAY = 24 * 3600 * 1000;

// A time as release-controller writes it: RFC3339 in UTC, to the second.
const rfc3339 = (date: Date) => date.toISOString().replace(/\.\d{3}Z$/, 'Z');

// One node's result as release-controller stores and returns it.
type NodeResult = NodeValidationResult & { warnings?: string[] };

interface MockRelease {
  id: string;
  status: 'promoted' | 'rejected';
  project: string;
  daysAgo: number;
  rejectReason: string;
  rejectDetail: string;
  failingNodes: string[];
  results: NodeResult[];
}

const validated = (node_id: string, status: string, more: Partial<NodeResult> = {}): NodeResult =>
  ({ stage: 'validation', node_id, status, node_type: 'dbt-model', ...more });

// Newest first, as GET /releases lists them.
const RELEASES: MockRelease[] = [
  {
    id: MOCK_REJECTED_RELEASE_ID,
    status: 'rejected',
    project: 'marketing',
    daysAgo: 1,
    rejectReason: 'validation_failed',
    rejectDetail: '1 of 3 nodes failed validation: marketing.analytics.channel_spend_summary (marketing); 1 was skipped because an upstream failed',
    failingNodes: ['finance.analytics.ltv_cac_by_channel_cohort', 'marketing.analytics.channel_spend_summary'],
    results: [
      validated('finance.analytics.ltv_cac_by_channel_cohort', 'skipped'),
      validated('marketing.analytics.channel_spend_summary', 'failed', {
        duration_ms: 14_210,
        dbt_log_uri: 's3://continuo/tenants/default/logs/task-executions/channel_spend_summary.log',
        detail: [
          'channel_spend_summary.channel: the SQL gives varchar(50), the contract allows varchar(10). Make the size in the contract 50, or remove the size. Do not cast: a cast cuts long values without an error.',
          'channel_spend_summary.spend_eur: the SQL gives decimal(12,2), the contract allows decimal(5,2). Make the contract decimal(12,2).',
        ].join('\n'),
      }),
      validated('marketing.analytics.marketing_spend_monthly', 'ok', {
        duration_ms: 12_870,
        warnings: [
          'marketing_spend_monthly.spend_eur: the SQL gives a number with no size, the contract allows decimal(12,2). Write decimal(38,2) in the contract.',
        ],
      }),
    ],
  },
  {
    id: MOCK_RELEASE_ID,
    status: 'promoted',
    project: 'core',
    daysAgo: 2,
    rejectReason: '',
    rejectDetail: '',
    failingNodes: [],
    results: [
      validated('core.analytics.daily_transactions', 'ok', { duration_ms: 13_040 }),
      validated('core.analytics.dbt_daily_kpis', 'ok', {
        duration_ms: 12_515,
        warnings: [
          'dbt_daily_kpis.country: the SQL gives text with no size, the contract allows varchar(2). Make the size in the contract bigger, or remove the size. Do not cast: a cast cuts long values without an error.',
        ],
      }),
      validated('core.analytics.revenue_per_user', 'ok', {
        duration_ms: 12_961,
        warnings: [
          'revenue_per_user.total_eur: the SQL gives a number with no size, the contract allows decimal(12,2). Write decimal(38,2) in the contract.',
        ],
      }),
    ],
  },
];

function transitionsOf(rel: MockRelease, received: Date) {
  const stages = ['received', 'compiling', 'parsing', 'checking_tables', 'seed_building', 'validating', rel.status];
  return stages.map((to, i) => ({ to, at: rfc3339(new Date(received.getTime() + i * 40_000)) }));
}

const receivedAt = (state: MockState, rel: MockRelease) => new Date(state.builtAt.getTime() - rel.daysAgo * DAY);

// When the release was promoted or rejected.
const resolvedAt = (state: MockState, rel: MockRelease) => transitionsOf(rel, receivedAt(state, rel)).at(-1)!.at;

function listItem(state: MockState, rel: MockRelease) {
  return {
    release_id: rel.id, status: rel.status, created_at: rfc3339(receivedAt(state, rel)), resolved_at: resolvedAt(state, rel),
    node_count: allNodes(state).size, bootstrap: false, reject_reason: rel.rejectReason, repo: '', commit_sha: '',
  };
}

function detail(state: MockState, rel: MockRelease) {
  return {
    release_id: rel.id,
    status: rel.status,
    changed_project: rel.project,
    manifest_kind: 'dbt',
    transitions: transitionsOf(rel, receivedAt(state, rel)),
    validation_node_ids: rel.results.map((n) => n.node_id),
    reject_reason: rel.rejectReason,
    reject_detail: rel.rejectDetail,
    failing_nodes: rel.failingNodes,
    per_node_results: rel.results,
    image_tags: { [rel.project]: 'mock-1' },
    image_digests: {},
    bootstrap: false,
    rebaseline: false,
    repo: '',
    commit_sha: '',
    round: 1,
    notices: [],
    warnings: rel.results.flatMap((n): ReleaseWarning[] => (n.warnings ?? []).map((message) => ({ node_id: n.node_id, message }))),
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
    if (path === '/releases') return answer(res, 200, { releases: RELEASES.map((rel) => listItem(state, rel)), next_cursor: '' });
    if (path.startsWith('/releases/')) {
      const rel = RELEASES.find((r) => path === `/releases/${r.id}`);
      return rel ? answer(res, 200, detail(state, rel)) : answer(res, 404, 'release not found');
    }
    if (path === '/live-release') {
      const live = listItem(state, RELEASES.find((r) => r.id === MOCK_RELEASE_ID)!);
      return answer(res, 200, { live_release_id: live.release_id, node_count: live.node_count, updated_at: live.resolved_at });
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
