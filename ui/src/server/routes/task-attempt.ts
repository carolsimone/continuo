import { type AttemptStage, type AttemptStageState } from '../generated/vocabulary.gen';
import { toISO } from './timestamp';

// toTaskAttempt maps a TaskAttempt onto the HTTP response, the same for a
// run's attempts and for the attempts of a node's tasks. run-controller sends
// "" and 0 for a value it does not have; those cross as null.
export function toTaskAttempt(a: any) {
  return {
    task_id: a.task_id,
    attempt: Number(a.attempt ?? 0),
    job_name: a.job_name,
    status: a.status,
    failure_class: a.failure_class || null,
    failure_reason: a.failure_reason || null,
    dispatched_at: toISO(a.dispatched_at),
    queued_at: toISO(a.queued_at),
    started_at: toISO(a.started_at),
    finished_at: toISO(a.finished_at),
    execution_seconds: a.execution_seconds || null,
    error_message: a.error_message || null,
    log_s3_key: a.log_s3_key || null,
    run_results_uri: a.run_results_uri || null,
    dependents_check: toDependentsCheck(a.dependents_check),
    telemetry: toTelemetry(a.telemetry),
  };
}

// toTelemetry maps where an attempt's time went, and where its pod ran, onto
// the HTTP response; an attempt that was refused has none (null). The length of
// an unknown stage crosses as null, not as the 0 run-controller sends for it,
// so that a reader never takes it for a stage that took no time.
function toTelemetry(t: any) {
  if (!t) return null;
  return {
    stages: (t.stages ?? []).map((s: { stage: AttemptStage; state: AttemptStageState; milliseconds?: string }) => ({
      stage: s.stage,
      state: s.state,
      milliseconds: s.state === 'unknown' ? null : Number(s.milliseconds ?? 0),
    })),
    whole_milliseconds: Number(t.whole_milliseconds ?? 0),
    pod_name: t.pod_name || null,
    machine_name: t.machine_name || null,
  };
}

// toDependentsCheck maps an attempt's DependentsCheckFindings onto the HTTP
// response, field by field; an attempt that ran no dependents check has none (null).
function toDependentsCheck(p: any) {
  if (!p) return null;
  return {
    drop_semantics: p.drop_semantics,
    completeness: p.completeness,
    checked: Boolean(p.checked),
    dependents: (p.dependents ?? []).map((d: any) => ({
      schema: d.schema,
      name: d.name,
      kind: d.kind,
      owner: d.owner,
      depth: Number(d.depth ?? 0),
      allowed: Boolean(d.allowed),
    })),
    drops: (p.drops ?? []).map((d: any) => ({
      schema: d.schema,
      name: d.name,
      kind: d.kind,
      outcome: d.outcome,
      error: d.error,
    })),
  };
}
