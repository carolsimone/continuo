import { FixDTO } from './types';

// One pull request the server opened (or already had open) for one owning
// project, as returned by POST .../pull-request.
export interface CreatePullRequestResultEntry {
  project: string;
  pr_url: string;
  pr_number: number;
}

// One owning-project group the server failed to open a pull request for.
export interface CreatePullRequestErrorEntry {
  project: string;
  error: string;
}

// One owning-project group whose pull request opened but whose owners GitHub
// would not take as reviewers; warning says why.
export interface CreatePullRequestWarningEntry {
  project: string;
  warning: string;
}

// CreatePullRequestResponse is the body of a 200 (every project succeeded)
// or 207 (some, but not all, succeeded) response. warnings lists the opened
// pull requests whose reviewer request was refused.
export interface CreatePullRequestResponse {
  pull_requests: CreatePullRequestResultEntry[];
  errors: CreatePullRequestErrorEntry[];
  warnings?: CreatePullRequestWarningEntry[];
}

export interface CreatePullRequestError {
  status: number;
  pr_url?: string;
  message: string;
  // errors carries the per-project failures when the server's response body
  // was itself the {pull_requests, errors} shape (the 502-nothing-succeeded
  // case) rather than a single {error} message.
  errors?: CreatePullRequestErrorEntry[];
}

export function fetchFixes(filter: { status?: string; pr_state?: string; project?: string } = {}): Promise<FixDTO[]> {
  const qs = new URLSearchParams();
  if (filter.status) qs.set('status', filter.status);
  if (filter.pr_state) qs.set('pr_state', filter.pr_state);
  if (filter.project) qs.set('project', filter.project);
  const query = qs.toString();
  const url = query
    ? `/api/remediation/fixes?${query}`
    : '/api/remediation/fixes';
  return fetch(url)
    .then(r => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))))
    .then((data: { fixes: FixDTO[] }) => data.fixes);
}

// answerCheckApproval sends a person's answer to a fix that waits for its
// check approval: 'run' lets its release check run, 'reject' ends the
// remediation. It resolves with the fix as agent-remediation then reads it and
// rejects with the server's own text when the answer is refused.
export function answerCheckApproval(id: string, answer: 'run' | 'reject'): Promise<FixDTO> {
  return fetch(`/api/remediation/fixes/${encodeURIComponent(id)}/check-approval`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ answer }),
  }).then(async r => {
    const body = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
    return body as FixDTO;
  });
}

// createPullRequest opens one pull request per owning project the fix
// still needs one for. r.ok covers both 200 (every project succeeded) and
// 207 (a partial success) — both resolve with the full {pull_requests,
// errors} body so the caller can show whichever projects still failed. Only
// a response with no successes at all (503 unconfigured, 404 not found, or
// the 502 issued when every project failed) rejects.
export function createPullRequest(id: string): Promise<CreatePullRequestResponse> {
  return fetch(`/api/remediation/fixes/${encodeURIComponent(id)}/pull-request`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
  }).then(async r => {
    if (!r.ok) {
      const body = await r.json().catch(() => ({}));
      const combinedFromErrors = Array.isArray(body.errors) && body.errors.length > 0
        ? body.errors.map((e: CreatePullRequestErrorEntry) => `${e.project ? `${e.project}: ` : ''}${e.error}`).join('; ')
        : undefined;
      const err: CreatePullRequestError = {
        status: r.status,
        message: body.error || combinedFromErrors || body.message || `HTTP ${r.status}`,
        ...(body.pr_url ? { pr_url: body.pr_url } : {}),
        ...(Array.isArray(body.errors) ? { errors: body.errors } : {}),
      };
      throw err;
    }
    return r.json() as Promise<CreatePullRequestResponse>;
  });
}
