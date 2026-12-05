// PROTOTYPE — throwaway mock of the ui's API for the #1042 follow-up prototype
// (focus legend place, Past Runs width, arrows from the `read from outside` row).
// Serves only what /schedule/<name>/latest reads.
// - `daily` is dev's real graph at promotion 14, with ten past runs, so the
//   focus legend shows (LatestView draws it only with a last run).
// - `probe_external_source` is dev's point-2 case: one outside node feeding two
//   nodes stacked in one box.
// - `daily-plus` adds an outside node and a dormant node to `daily`.
import http from 'node:http';
import { readFileSync } from 'node:fs';

const daily = JSON.parse(readFileSync(new URL('./daily-graph.prototype.json', import.meta.url)));
const plus = {
  ...daily,
  nodes: [
    ...daily.nodes,
    { node_id: '.raw.ad_platform_spend', node_type: 'unknown-external', schedule_name: '', dormant: false, last_run_at: null },
    { node_id: 'core.analytics.orders_backfill', node_type: 'dbt-model', schedule_name: '', dormant: true, last_run_at: '2026-11-30T09:12:00Z' },
  ],
  edges: [
    ...daily.edges,
    { from_node_id: '.raw.ad_platform_spend', to_node_id: 'marketing.analytics.marketing_spend_monthly' },
    { from_node_id: 'core.analytics.daily_transactions', to_node_id: 'core.analytics.orders_backfill' },
  ],
};
const probe = {
  promotion_seq: 3,
  nodes: [
    { node_id: '.raw.ingest_probe', node_type: 'unknown-external', schedule_name: '', dormant: false, last_run_at: null },
    { node_id: 'probe.analytics.probe_reads_raw_name', node_type: 'dbt-model', schedule_name: 'probe_external_source', dormant: false, last_run_at: null },
    { node_id: 'probe.analytics.probe_reads_source', node_type: 'dbt-model', schedule_name: 'probe_external_source', dormant: false, last_run_at: null },
  ],
  edges: [
    { from_node_id: '.raw.ingest_probe', to_node_id: 'probe.analytics.probe_reads_raw_name' },
    { from_node_id: '.raw.ingest_probe', to_node_id: 'probe.analytics.probe_reads_source' },
  ],
};
const graphs = { daily, 'daily-plus': plus, probe_external_source: probe };

const runsOf = (name) => Array.from({ length: 10 }, (_, i) => {
  const day = String(5 - Math.floor(i / 2)).padStart(2, '0');
  const created = `2026-12-${day}T0${6 + (i % 2)}:00:00Z`;
  return {
    run_id: `${name}-run-${String(10 - i).padStart(3, '0')}`,
    schedule_name: name,
    status: i === 3 ? 'failed' : 'succeeded',
    created_at: created,
    started_at: created,
    completed_at: created.replace(':00:00Z', ':07:42Z'),
    cancelled_at: null,
    cancelled_by: '',
    failure_reason: null,
    release_id: 'rel-prototype',
  };
});

const schedule = (name) => ({
  schedule_name: name, cron: '0 6 * * *', timezone: 'Europe/Berlin', description: '', paused: false,
  next_fire_at: null, version: 1, updated_by: 'prototype', updated_at: null, model_count: graphs[name].nodes.length,
  cron_words: 'At 06:00', has_active_run: false, last_run_at: runsOf(name)[0].completed_at,
  last_run_status: 'succeeded', last_run_id: runsOf(name)[0].run_id,
});
const runById = (id) => Object.keys(graphs).flatMap(runsOf).find((r) => r.run_id === id);

const routes = [
  [/^\/auth\/me$/, () => ({ userId: 'prototype', email: 'prototype@example.invalid', name: 'Prototype', role: 'operator' })],
  [/^\/api\/features$/, () => ({ chatBridgeEnabled: false, maintenance: false })],
  [/^\/api\/schedules$/, () => ({ schedules: Object.keys(graphs).map(schedule) })],
  [/^\/api\/schedules\/([^/]+)\/graph$/, (m) => graphs[decodeURIComponent(m[1])] ?? { nodes: [], edges: [], promotion_seq: 0 }],
  [/^\/api\/schedules\/([^/]+)\/runs$/, (m) => ({ runs: runsOf(decodeURIComponent(m[1])), total_count: 10 })],
  [/^\/api\/runs\/([^/]+)\/(tasks|attempts)$/, (m) => ({ [m[2]]: [], total_count: 0 })],
  [/^\/api\/runs\/([^/]+)\/graph$/, () => ({ nodes: [], edges: [] })],
  [/^\/api\/runs\/([^/]+)$/, (m) => runById(decodeURIComponent(m[1])) ?? {}],
];

const port = Number(process.env.PORT || 18099);
http.createServer((req, res) => {
  const path = new URL(req.url, 'http://x').pathname;
  for (const [re, handler] of routes) {
    const m = path.match(re);
    if (m) {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify(handler(m)));
    }
  }
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end('{}');
}).listen(port, () => console.error(`prototype mock API on :${port}`));
