import { type AttemptStage, type AttemptStageState } from '../generated/vocabulary.gen';
import type { ListedQuery, QueryTotals } from '../shared/queries';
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

// toTelemetry maps where an attempt's time went, the moments of its runtime, where its
// pod ran, what it used and how many queries it sent onto the HTTP response; an attempt that was
// refused has none (null). What nobody told crosses as null and never as 0, so
// that a reader does not take it for a time or a number that is 0: the length of
// an unknown stage, for which run-controller sends 0, a moment, a number that was not
// measured, and the number of queries while no warehouse time is told.
function toTelemetry(t: any) {
  if (!t) return null;
  const knowsQueries = (t.stages ?? []).some((s: { stage: AttemptStage }) => s.stage === 'warehouse_time');
  return {
    stages: (t.stages ?? []).map((s: { stage: AttemptStage; state: AttemptStageState; milliseconds?: string }) => ({
      stage: s.stage,
      state: s.state,
      milliseconds: s.state === 'unknown' ? null : Number(s.milliseconds ?? 0),
    })),
    whole_milliseconds: Number(t.whole_milliseconds ?? 0),
    end_recorded_at: toISO(t.end_recorded_at),
    main_container_started_at: toISO(t.main_container_started_at),
    code_started_at: toISO(t.code_started_at),
    runtime_exited_at: toISO(t.runtime_exited_at),
    pod_name: t.pod_name || null,
    machine_name: t.machine_name || null,
    cpu_time_milliseconds: numberOrNull(t.cpu_time_milliseconds),
    memory_peak_bytes: numberOrNull(t.memory_peak_bytes),
    memory_limit_bytes: numberOrNull(t.memory_limit_bytes),
    query_count: knowsQueries
      ? (t.query_totals ?? []).reduce((sum: number, kind: any) => sum + Number(kind.count ?? 0), 0)
      : null,
  };
}

// toQueryTotals maps the queries of one kind, added up, onto what the browser gets;
// rows the warehouse did not report cross as null.
export function toQueryTotals(q: any): QueryTotals {
  return {
    kind: q.kind,
    count: Number(q.count ?? 0),
    milliseconds: Number(q.milliseconds ?? 0),
    rows: numberOrNull(q.rows),
  };
}

// toListedQuery maps one query of a query list onto what the browser gets. A table
// the node's runtime did not name and rows the warehouse did not report cross as
// null.
export function toListedQuery(q: any): ListedQuery {
  return {
    position: Number(q.position),
    kind: q.kind,
    table: q.table || null,
    sent_after_milliseconds: Number(q.sent_after_milliseconds ?? 0),
    milliseconds: Number(q.milliseconds ?? 0),
    rows: numberOrNull(q.rows),
    before_code_start: Boolean(q.before_code_start),
    failed: Boolean(q.failed),
  };
}

// numberOrNull reads an optional number of a gRPC answer: null when the answer
// leaves it out, which is not the same as 0.
export function numberOrNull(n: unknown): number | null {
  return n === undefined || n === null ? null : Number(n);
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
