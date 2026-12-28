import type { AttemptLiveNumbers, LiveNumbers } from '../shared/live-numbers';
import { numberOrNull, toListedQuery, toQueryTotals } from './task-attempt';
import { toISO } from './timestamp';

// toLiveNumbers maps the live numbers execution-controller sends of an attempt onto what the
// browser gets, the same for the live output socket and for a run's page.
export function toLiveNumbers(n: any): LiveNumbers {
  return {
    at: toISO(n.at),
    stage: n.stage,
    memory_bytes: numberOrNull(n.memory_bytes),
    memory_peak_bytes: numberOrNull(n.memory_peak_bytes),
    cpu_time_milliseconds: numberOrNull(n.cpu_time_milliseconds),
    runtime_start_milliseconds: numberOrNull(n.runtime_start_milliseconds),
    warehouse_time_milliseconds: numberOrNull(n.warehouse_time_milliseconds),
    runtime_work_milliseconds: numberOrNull(n.runtime_work_milliseconds),
    waiting: n.waiting && {
      position: Number(n.waiting.position),
      kind: n.waiting.kind,
      milliseconds: Number(n.waiting.milliseconds),
    },
    query_totals: (n.query_totals ?? []).map(toQueryTotals),
  };
}

// toAttemptLiveNumbers maps one answer of ListLiveNumbers: the numbers and the query list of
// the attempt it names.
export function toAttemptLiveNumbers({ attempt, numbers, queries }: any): AttemptLiveNumbers {
  return {
    task_id: attempt.task_id,
    attempt: Number(attempt.attempt ?? 0),
    ...toLiveNumbers(numbers),
    queries: (queries?.queries ?? []).map(toListedQuery),
  };
}
