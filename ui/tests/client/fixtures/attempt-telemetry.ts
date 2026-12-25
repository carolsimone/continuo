import type { AttemptTelemetry, StageTime, TaskAttempt } from '../../../src/client/types';

const ended = (stage: StageTime['stage'], milliseconds: number): StageTime => ({ stage, state: 'ended', milliseconds });
const unknown = (stage: StageTime['stage']): StageTime => ({ stage, state: 'unknown', milliseconds: null });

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

// A first attempt whose every moment is known: 48.300s in all, of which continuo
// 2.920s, Kubernetes 3.380s and the runtime 42.000s.
export const EVERY_STAGE_KNOWN: AttemptTelemetry = {
  stages: [
    ended('continuo_lease_wait', 1_500), ended('continuo_wait', 120), ended('kubernetes_wait', 400),
    ended('kubernetes_start', 2_980), ended('runtime_start', 3_100), ended('warehouse_time', 35_600),
    ended('runtime_work', 3_300), ended('continuo_end', 1_300),
  ],
  whole_milliseconds: 48_300, pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
};

// The same attempt when nobody told how its runtime splits.
export const NO_BREAKDOWN: AttemptTelemetry = {
  stages: [...EVERY_STAGE_KNOWN.stages.slice(0, 4), ended('runtime', 42_000), ended('continuo_end', 1_300)],
  whole_milliseconds: 48_300, pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
};

// The same attempt when nobody recorded that its task was ready: its whole time starts
// at its dispatch.
export const CONTINUO_LEASE_WAIT_UNKNOWN: AttemptTelemetry = {
  stages: [unknown('continuo_lease_wait'), ...EVERY_STAGE_KNOWN.stages.slice(1)],
  whole_milliseconds: 46_800, pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
};

// An attempt that keeps no node telemetry: of the 5 seconds between its dispatch and the
// start of its main container nobody knows more.
export const NOTHING_KEPT: AttemptTelemetry = {
  stages: [
    unknown('continuo_lease_wait'), unknown('continuo_wait'), unknown('kubernetes_wait'), unknown('kubernetes_start'),
    ended('runtime', 42_000), ended('continuo_end', 1_300),
  ],
  whole_milliseconds: 48_300, pod_name: null, machine_name: null,
};

// A second attempt that is in Kubernetes start now.
export const IN_KUBERNETES_START: AttemptTelemetry = {
  stages: [
    ended('continuo_wait', 90), ended('kubernetes_wait', 1_910),
    { stage: 'kubernetes_start', state: 'current', milliseconds: 7_000 },
  ],
  whole_milliseconds: 9_000, pod_name: 'orders-t1-r1-b9q4z', machine_name: 'machine-2',
};

// A second attempt whose runtime goes on.
export const IN_RUNTIME: AttemptTelemetry = {
  stages: [
    ended('continuo_wait', 90), ended('kubernetes_wait', 1_910), ended('kubernetes_start', 7_000),
    { stage: 'runtime', state: 'current', milliseconds: 12_000 },
  ],
  whole_milliseconds: 21_000, pod_name: 'orders-t1-r1-b9q4z', machine_name: 'machine-2',
};

// A second attempt whose runtime has exited and whose end continuo has not recorded yet, as
// while the worker saves its log. How the time of the runtime splits comes with that end.
export const IN_CONTINUO_END: AttemptTelemetry = {
  stages: [
    ended('continuo_wait', 90), ended('kubernetes_wait', 1_910), ended('kubernetes_start', 7_000), ended('runtime', 42_000),
    { stage: 'continuo_end', state: 'current', milliseconds: 4_000 },
  ],
  whole_milliseconds: 55_000, pod_name: 'orders-t1-r1-b9q4z', machine_name: 'machine-2',
};

// An attempt whose machine was lost, so nobody saw when its main container ended.
export const END_UNSEEN: AttemptTelemetry = {
  stages: [
    ended('continuo_lease_wait', 0), ended('continuo_wait', 120), ended('kubernetes_wait', 400),
    ended('kubernetes_start', 2_980), unknown('runtime'), unknown('continuo_end'),
  ],
  whole_milliseconds: 300_000, pod_name: 'orders-t1-x7k2m', machine_name: 'machine-1',
};

// An attempt whose machine was lost, and of which nobody told when its Job was created
// either: a minute lies in the unknown stages before and after Kubernetes start.
export const UNKNOWN_TWICE: AttemptTelemetry = {
  stages: [
    unknown('continuo_wait'), unknown('kubernetes_wait'), ended('kubernetes_start', 3_000),
    unknown('runtime'), unknown('continuo_end'),
  ],
  whole_milliseconds: 63_000, pod_name: 'orders-t1-r1-b9q4z', machine_name: 'machine-2',
};
