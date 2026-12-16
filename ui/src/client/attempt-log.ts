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

// attemptLogByIDHref is where the full log of the attempt whose id is
// attemptId opens: the worker reads it from the customer's bucket. A release
// check leg's node, which has no task of its own, names its attempt so.
export function attemptLogByIDHref(attemptId: string): string {
  return `/api/attempts/${encodeURIComponent(attemptId)}/log`;
}
