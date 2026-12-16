// The attempt an attempt log link names: its task, its number and the key
// of continuo's copy of its log, when continuo keeps one.
export interface LoggedAttempt {
  task_id: string;
  attempt: number;
  log_s3_key: string | null;
}

// attemptLogHref is where an attempt's log opens: continuo's copy of a
// failed attempt's log, by its key; for an attempt that ended with no copy,
// such as a succeeded one, the full log the worker reads from the customer's
// bucket; null for an attempt that has not ended, whose output its live panel
// shows.
export function attemptLogHref(a: LoggedAttempt, ended: boolean): string | null {
  if (a.log_s3_key) return `/api/attempts/${encodeURIComponent(a.task_id)}/logs?key=${encodeURIComponent(a.log_s3_key)}`;
  if (!ended) return null;
  return `/api/attempts/${encodeURIComponent(a.task_id)}/${a.attempt}/log`;
}
