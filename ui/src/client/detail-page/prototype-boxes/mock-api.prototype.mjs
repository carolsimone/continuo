// PROTOTYPE — throwaway mock of the ui's API for the project boxes prototype.
// Serves only what /schedule/<name>/latest reads. `daily` is dev's real graph;
// `daily-plus` adds an unknown-external node and a dormant node to show their looks.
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
const graphs = { daily, 'daily-plus': plus };
const schedule = (name) => ({
  schedule_name: name, cron: '0 6 * * *', timezone: 'Europe/Berlin', description: '', paused: false,
  next_fire_at: null, version: 1, updated_by: 'prototype', updated_at: null, model_count: 46,
  cron_words: 'At 06:00', has_active_run: false, last_run_at: null, last_run_status: '', last_run_id: null,
});

const routes = [
  [/^\/auth\/me$/, () => ({ userId: 'prototype', email: 'prototype@example.invalid', name: 'Prototype', role: 'operator' })],
  [/^\/api\/features$/, () => ({ chatBridgeEnabled: false, maintenance: false })],
  [/^\/api\/schedules$/, () => ({ schedules: Object.keys(graphs).map(schedule) })],
  [/^\/api\/schedules\/([^/]+)\/graph$/, (m) => graphs[decodeURIComponent(m[1])] ?? { nodes: [], edges: [], promotion_seq: 0 }],
  [/^\/api\/schedules\/([^/]+)\/runs$/, () => ({ runs: [], total_count: 0 })],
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
