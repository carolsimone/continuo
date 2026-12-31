import type { Median, NodeSystemMedians, RunNodeTime, SchedulePerformance, TimedRun } from '../../../src/client/types';

const known = (milliseconds: number) => ({ milliseconds, unknown: false });
const none = { milliseconds: null, unknown: false };

// A node time of which every part is known: 130 seconds.
export const NODE_TIME: RunNodeTime = {
  whole_milliseconds: 130_000,
  continuo: known(5_000), kubernetes: known(25_000), runtime: known(40_000), warehouse: known(60_000),
  no_breakdown_milliseconds: null, unknown_milliseconds: 0, whole_incomplete: false,
};

// The node time of a run of which nobody told how the runtime splits up, nor when one of its
// attempts ended.
export const NODE_TIME_NO_BREAKDOWN: RunNodeTime = {
  whole_milliseconds: 65_000,
  continuo: { milliseconds: 2_000, unknown: true }, kubernetes: known(13_000), runtime: none, warehouse: none,
  no_breakdown_milliseconds: 50_000, unknown_milliseconds: 0, whole_incomplete: true,
};

export const createdOn = (day: number) => `2026-12-${String(day).padStart(2, '0')}T01:00:00.000Z`;

// timedRun is one time the schedule daily got to its end, in the run that started on the given
// day of December and took length milliseconds. It has neither the earlier runs nor the length
// that a server can leave out.
export function timedRun(day: number, length: number, over: Partial<TimedRun> = {}): TimedRun {
  return {
    run_id: `run-${day}`, schedule_name: 'daily', kind: 'cron', status: 'succeeded',
    created_at: createdOn(day), completed_at: new Date(Date.parse(createdOn(day)) + length).toISOString(),
    failure_reason: null, release_id: 'rel-1', node_time: NODE_TIME, ...over,
  };
}

const of = (value: number, runs: number): Median => ({ value, runs });

// nodeMedians is the row of a node that never succeeded, with the medians a test gives.
export function nodeMedians(table_name: string, over: Partial<NodeSystemMedians> = {}): NodeSystemMedians {
  return {
    project_name: 'shop', schema_name: 'analytics', table_name, node_type: 'dbt-model', runs: 0,
    whole_milliseconds: null, continuo_milliseconds: null, kubernetes_milliseconds: null,
    runtime_milliseconds: null, warehouse_milliseconds: null, no_breakdown_milliseconds: null, ...over,
  };
}

// The nodes of a schedule, the slowest first: orders ran in five runs, three of which tell how
// its runtime splits up; load_rates is a Python node nobody told that of; broken never succeeded.
export const NODES: NodeSystemMedians[] = [
  nodeMedians('orders', {
    runs: 5, whole_milliseconds: of(48_300, 5), continuo_milliseconds: of(2_920, 4), kubernetes_milliseconds: of(3_380, 5),
    runtime_milliseconds: of(6_400, 3), warehouse_milliseconds: of(35_600, 3), no_breakdown_milliseconds: of(41_000, 2),
  }),
  nodeMedians('load_rates', {
    node_type: 'python-node', runs: 1, whole_milliseconds: of(12_000, 1), continuo_milliseconds: of(0, 1),
    kubernetes_milliseconds: of(2_000, 1), no_breakdown_milliseconds: of(10_000, 1),
  }),
  nodeMedians('broken', { node_type: 'dbt-model' }),
];

export const PERFORMANCE: SchedulePerformance = {
  runs: [timedRun(26, 90_000), timedRun(25, 260_000, { kind: 'manual', node_time: NODE_TIME_NO_BREAKDOWN })],
  nodes: NODES,
};
