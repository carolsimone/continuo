import type { AttemptTelemetry, LiveTelemetry, NodeMedians, StageTime, TaskAttempt } from '../../../src/client/types';

export const ended = (stage: StageTime['stage'], milliseconds: number): StageTime => ({ stage, state: 'ended', milliseconds });
export const unknown = (stage: StageTime['stage']): StageTime => ({ stage, state: 'unknown', milliseconds: null });
export const current = (stage: StageTime['stage'], milliseconds: number): StageTime => ({ stage, state: 'current', milliseconds });

// anAttempt is one attempt of task t1, with nothing recorded but what a test gives.
export function anAttempt(over: Partial<TaskAttempt> = {}): TaskAttempt {
  return {
    task_id: 't1', attempt: 0, job_name: 'orders-t1', status: 'succeeded',
    failure_class: null, failure_reason: null,
    dispatched_at: null, queued_at: null, started_at: null, finished_at: null,
    execution_seconds: null, error_message: null, log_s3_key: null, run_results_uri: null,
    telemetry: null,
    ...over,
  };
}

// telemetryOf is where an attempt's time went, given by its stages and its whole time. Its end
// was recorded unless it is in a stage now, and nothing else is told but what a test gives.
export function telemetryOf(
  stages: StageTime[], whole_milliseconds: number, over: Partial<AttemptTelemetry> = {},
): AttemptTelemetry {
  return {
    stages, whole_milliseconds,
    end_recorded_at: stages.some(s => s.state === 'current') ? null : '2026-12-26T06:01:00.000Z',
    pod_name: null, machine_name: null,
    cpu_time_milliseconds: null, memory_peak_bytes: null, memory_limit_bytes: null, query_count: null, ...over,
  };
}

// A first attempt whose every moment is known: 48.300s in all, of which continuo
// 2.920s, Kubernetes 3.380s, the runtime 6.400s and the warehouse 35.600s. It sent 312
// queries, and its container used 393.75 MiB at most of the 1 GiB it could use.
export const EVERY_STAGE_KNOWN = telemetryOf([
  ended('continuo_lease_wait', 1_500), ended('continuo_wait', 120), ended('kubernetes_wait', 400),
  ended('kubernetes_start', 2_980), ended('runtime_start', 3_100), ended('warehouse_time', 35_600),
  ended('runtime_work', 3_300), ended('continuo_end', 1_300),
], 48_300, {
  pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
  cpu_time_milliseconds: 6_412, memory_peak_bytes: 412_876_800, memory_limit_bytes: 1_073_741_824, query_count: 312,
});

// The same attempt when nobody told how its runtime splits, so nothing is known of its
// queries.
export const NO_BREAKDOWN: AttemptTelemetry = {
  ...EVERY_STAGE_KNOWN,
  stages: [...EVERY_STAGE_KNOWN.stages.slice(0, 4), ended('runtime', 42_000), ended('continuo_end', 1_300)],
  query_count: null,
};

// The same attempt when nobody recorded that its task was ready: its whole time starts
// at its dispatch.
export const CONTINUO_LEASE_WAIT_UNKNOWN: AttemptTelemetry = {
  ...EVERY_STAGE_KNOWN,
  stages: [unknown('continuo_lease_wait'), ...EVERY_STAGE_KNOWN.stages.slice(1)],
  whole_milliseconds: 46_800,
};

// A second attempt that ended and nobody recorded when: its whole time stops at the end of its
// runtime.
export const END_NOT_RECORDED = telemetryOf([
  ended('continuo_wait', 120), ended('kubernetes_wait', 400), ended('kubernetes_start', 2_980),
  ended('runtime', 42_000), unknown('continuo_end'),
], 45_500, { end_recorded_at: null });

// An attempt that keeps no node telemetry: of the 5 seconds between its dispatch and the
// start of its main container nobody knows more.
export const NOTHING_KEPT = telemetryOf([
  unknown('continuo_lease_wait'), unknown('continuo_wait'), unknown('kubernetes_wait'), unknown('kubernetes_start'),
  ended('runtime', 42_000), ended('continuo_end', 1_300),
], 48_300);

// An attempt whose image Kubernetes could not download, so its main container never started.
export const NEVER_STARTED = telemetryOf([
  ended('continuo_lease_wait', 0), ended('continuo_wait', 120), ended('kubernetes_wait', 400), ended('kubernetes_start', 600_000),
], 600_520, { pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1' });

// A second attempt that is in Kubernetes start now.
const ON_MACHINE_2 = { pod_name: 'orders-t1-r1-b9q4z', machine_name: 'machine-2' };
export const IN_KUBERNETES_START = telemetryOf([
  ended('continuo_wait', 90), ended('kubernetes_wait', 1_910), current('kubernetes_start', 7_000),
], 9_000, ON_MACHINE_2);

// A second attempt whose runtime goes on. Its Job got a larger memory limit than the first one's.
export const IN_RUNTIME = telemetryOf([
  ended('continuo_wait', 90), ended('kubernetes_wait', 1_910), ended('kubernetes_start', 7_000), current('runtime', 12_000),
], 21_000, { ...ON_MACHINE_2, memory_limit_bytes: 2_147_483_648 });

// A second attempt whose runtime has exited and whose end continuo has not recorded yet, as
// while the worker saves its log. How the time of the runtime splits comes with that end.
export const IN_CONTINUO_END = telemetryOf([
  ended('continuo_wait', 90), ended('kubernetes_wait', 1_910), ended('kubernetes_start', 7_000), ended('runtime', 42_000),
  current('continuo_end', 4_000),
], 55_000, ON_MACHINE_2);

// An attempt whose machine was lost, so nobody saw when its main container ended.
export const END_UNSEEN = telemetryOf([
  ended('continuo_lease_wait', 0), ended('continuo_wait', 120), ended('kubernetes_wait', 400),
  ended('kubernetes_start', 2_980), unknown('runtime'), unknown('continuo_end'),
], 300_000, { pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1' });

// An attempt whose machine was lost, and of which nobody told when its Job was created
// either: a minute lies in the unknown stages before and after Kubernetes start.
export const UNKNOWN_TWICE = telemetryOf([
  unknown('continuo_wait'), unknown('kubernetes_wait'), ended('kubernetes_start', 3_000),
  unknown('runtime'), unknown('continuo_end'),
], 63_000, ON_MACHINE_2);

// The medians of the last 10 succeeded runs of a dbt node. One of them succeeded at its
// second attempt, so it has no continuo lease wait, and nobody measured the memory of 7.
export const MEDIANS: NodeMedians = {
  runs: 10,
  stages: [
    { stage: 'continuo_lease_wait', milliseconds: { value: 0, runs: 9 } },
    { stage: 'continuo_wait', milliseconds: { value: 110, runs: 10 } },
    { stage: 'kubernetes_wait', milliseconds: { value: 390, runs: 10 } },
    { stage: 'kubernetes_start', milliseconds: { value: 3_050, runs: 10 } },
    { stage: 'runtime_start', milliseconds: { value: 3_000, runs: 10 } },
    { stage: 'warehouse_time', milliseconds: { value: 30_200, runs: 10 } },
    { stage: 'runtime_work', milliseconds: { value: 3_150, runs: 10 } },
    { stage: 'continuo_end', milliseconds: { value: 1_250, runs: 10 } },
  ],
  whole_milliseconds: { value: 41_500, runs: 10 },
  cpu_time_milliseconds: { value: 6_100, runs: 10 },
  memory_peak_bytes: { value: 402_653_184, runs: 3 },
};

// What the pod of an attempt of a dbt node tells while it runs, 14 seconds after its main
// container started: the second of its queries has waited 9.8 seconds, and the first has
// ended.
export const LIVE_NUMBERS: LiveTelemetry = {
  at: '2026-12-26T06:09:10.000Z', stage: 'warehouse_time',
  memory_bytes: 671_088_640, memory_peak_bytes: 703_594_496, cpu_time_milliseconds: 2_310,
  runtime_start_milliseconds: 3_100, warehouse_time_milliseconds: 10_051, runtime_work_milliseconds: 849,
  waiting: { position: 2, kind: 'CREATE', milliseconds: 9_800 },
  query_totals: [{ kind: 'SELECT', count: 1, milliseconds: 251, rows: 14 }],
  queries: [{
    position: 1, kind: 'SELECT', table: null, sent_after_milliseconds: 2_100, milliseconds: 251, rows: 14,
    before_code_start: true, failed: false,
  }],
};

// What a pod tells that does not say how the time of its runtime splits.
export const LIVE_NO_BREAKDOWN: LiveTelemetry = {
  ...LIVE_NUMBERS, stage: 'runtime',
  runtime_start_milliseconds: null, warehouse_time_milliseconds: null, runtime_work_milliseconds: null,
  waiting: null, query_totals: [], queries: [],
};

// An attempt of a small seed, as it ran on a dev install: its main container started 19.056
// seconds after the attempt did, its code 4.702 seconds after that, and its runtime exited 1.585
// seconds later. SEED_QUERIES (query-list.ts) are its queries.
export const SEED_ENDED = telemetryOf([
  ended('continuo_lease_wait', 0), ended('continuo_wait', 14_794), ended('kubernetes_wait', 45), ended('kubernetes_start', 4_217),
  ended('runtime_start', 4_601), ended('warehouse_time', 207), ended('runtime_work', 1_480), ended('continuo_end', 2_800),
], 28_144, {
  end_recorded_at: '2027-01-01T08:00:28.203Z',
  main_container_started_at: '2027-01-01T08:00:19.115Z', code_started_at: '2027-01-01T08:00:23.817Z',
  runtime_exited_at: '2027-01-01T08:00:25.402Z', query_count: 9,
});
