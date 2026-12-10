import type { ScheduleGraph } from '../../../src/client/types';
import { DAILY_EDGES, DAILY_NODES } from './daily-graph';
import { edge, graphNode, largeTopology, seededRandom } from './random-graph';

// Schedule graphs that each show one case of a schedule's latest view. The
// tests in graph-boxes.test.ts hold each graph to its case, and the mock of
// the ui's API (ui/dev) serves each as a schedule, so a visual check sees
// every case on the real page. Node schedule names are placeholders: the
// mock sets each graph's own.

// Dev's `daily` schedule: 46 nodes across seven projects.
export const DAILY_GRAPH: ScheduleGraph = { nodes: DAILY_NODES, edges: DAILY_EDGES };

// An unknown-external table, raw.crm_accounts, feeding two nodes of the
// project crm that run in one stretch and so sit in one box.
export const EXTERNAL_INTO_ONE_BOX_GRAPH: ScheduleGraph = {
  nodes: [
    graphNode('.raw.crm_accounts', 'unknown-external'),
    graphNode('crm.analytics.accounts_clean'),
    graphNode('crm.analytics.contacts_clean'),
    graphNode('crm.analytics.pipeline_daily'),
    graphNode('finance.analytics.bookings_monthly'),
  ],
  edges: [
    edge('.raw.crm_accounts', 'crm.analytics.accounts_clean'),
    edge('.raw.crm_accounts', 'crm.analytics.contacts_clean'),
    edge('crm.analytics.accounts_clean', 'crm.analytics.pipeline_daily'),
    edge('crm.analytics.contacts_clean', 'crm.analytics.pipeline_daily'),
    edge('crm.analytics.pipeline_daily', 'finance.analytics.bookings_monthly'),
  ],
};

// Two unknown-external tables, raw.customers and raw.orders, each feeding its
// own node of the project shop, whose nodes all sit in one box.
export const TWO_SOURCES_INTO_ONE_BOX_GRAPH: ScheduleGraph = {
  nodes: [
    graphNode('.raw.customers', 'unknown-external'),
    graphNode('.raw.orders', 'unknown-external'),
    graphNode('shop.staging.stg_customers'),
    graphNode('shop.staging.stg_orders'),
    graphNode('shop.marts.orders_by_customer'),
  ],
  edges: [
    edge('.raw.customers', 'shop.staging.stg_customers'),
    edge('.raw.orders', 'shop.staging.stg_orders'),
    edge('shop.staging.stg_customers', 'shop.marts.orders_by_customer'),
    edge('shop.staging.stg_orders', 'shop.marts.orders_by_customer'),
  ],
};

// Two dormant upstreams of the schedule's nodes: one that last ran on
// 2026-11-30 and one that never ran.
export const DORMANT_NODE_GRAPH: ScheduleGraph = {
  nodes: [
    graphNode('orders.analytics.seed_orders', 'dbt-seed'),
    graphNode('orders.analytics.orders_daily'),
    graphNode('orders.analytics.customers_daily'),
    { ...graphNode('orders.analytics.orders_backfill', 'dbt-model', true), last_run_at: '2026-11-30T09:12:00Z' },
    graphNode('orders.analytics.legacy_customers', 'dbt-model', true),
  ],
  edges: [
    edge('orders.analytics.seed_orders', 'orders.analytics.orders_daily'),
    edge('orders.analytics.orders_backfill', 'orders.analytics.orders_daily'),
    edge('orders.analytics.legacy_customers', 'orders.analytics.customers_daily'),
    edge('orders.analytics.orders_daily', 'orders.analytics.customers_daily'),
  ],
};

// Four nodes of one project, which make one box.
export const ONE_BOX_GRAPH: ScheduleGraph = {
  nodes: [
    graphNode('billing.analytics.seed_plans', 'dbt-seed'),
    graphNode('billing.analytics.subscriptions'),
    graphNode('billing.analytics.invoices'),
    graphNode('billing.analytics.mrr_daily'),
  ],
  edges: [
    edge('billing.analytics.seed_plans', 'billing.analytics.subscriptions'),
    edge('billing.analytics.subscriptions', 'billing.analytics.mrr_daily'),
    edge('billing.analytics.invoices', 'billing.analytics.mrr_daily'),
  ],
};

// 500 built nodes across eight projects (largeTopology), the same graph on
// every call.
export const LARGE_GRAPH: ScheduleGraph = largeTopology(seededRandom(500), 500);
