import { Router, type Response } from 'express';
import { rateLimit } from 'express-rate-limit';
import { HttpError, type ReleaseClient, type ReleaseSubmission } from '../clients/release-client';
import { authorize } from '../auth/authorize';
import { principalAuditFields, principalKey, type Principal } from '../auth/principal';
import { principalOf } from '../auth/request-principal';
import { audit } from '../auth/audit';
import { MAINTENANCE_CODE, sendMaintenance } from '../maintenance';

// The public, versioned release API that CD pipelines call. Its request and
// response shapes are owned here, not passed through from release-controller,
// so internal fields can change without breaking a pipeline.

export const SUBMIT_RATE_LIMIT_PER_MINUTE = 30;
// Sized for a pipeline polling its release to a terminal status: one read
// every few seconds per job, with headroom for parallel jobs of one repository.
export const READ_RATE_LIMIT_PER_MINUTE = 300;
const CI_CONFLICT_MESSAGE = 'release id already exists with different content';
// The two ontology conflicts release-controller answers with 409, matched whole:
// one quoted project name (Go's %q, so a quote or backslash in it is escaped)
// and nothing else on the line. A kind change names the project the caller
// submitted. A second ontology project names another project.
const GO_QUOTED = String.raw`"(?:[^"\\]|\\.)*"`;
const ONTOLOGY_KIND_CHANGE_CONFLICT = new RegExp(
  `^project ${GO_QUOTED} is released as kind "[a-z][a-z0-9-]*": a project cannot change between kind "ontology" and a node kind$`,
);
const SECOND_ONTOLOGY_CONFLICT = new RegExp(
  `^project ${GO_QUOTED} is the install's ontology: an install has one ontology project$`,
);
const SECOND_ONTOLOGY_CI_MESSAGE = 'an install has one ontology project';
const SUBMIT_FIELDS = new Set(['release_id', 'project', 'image_tag', 'image_digest', 'bootstrap', 'rebaseline', 'kind', 'repo', 'commit_sha']);
const TERMINAL = new Set(['promoted', 'rejected', 'superseded']);
// A release id is a single URL path segment and an object-key component
// downstream, so the public API admits only this shape.
export const RELEASE_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

// A release as GET /api/v1/releases/:id answers it. continuo_contracts is the
// version of the continuo-contracts library that read the release's contracts,
// empty until the parse ends. The contract bundle's location stays internal.
export interface PublicRelease {
  release_id: string;
  project: string;
  status: string;
  terminal: boolean;
  bootstrap: boolean;
  rebaseline: boolean;
  repo: string;
  commit_sha: string;
  reject_reason: string;
  reject_detail: string;
  ui_url: string | null;
  notices: PublicNotice[];
  warnings: PublicWarning[];
  continuo_contracts: string;
}

// A seed reload notice of a release as GET /api/v1/releases/:id answers it:
// what the release's seed change does to the seed's table and the views read
// from it. load is the operation of the seed's own load, and stops_on the
// warehouse objects outside continuo that stop the load, empty unless the
// notice predicts a stop.
interface PublicNotice {
  kind: string;
  node_id: string;
  project: string;
  change: string;
  load: string;
  columns: { added: string[]; removed: string[]; retyped: string[] };
  rebuilds: { node_id: string; operation: string }[];
  stops_on: string[];
}

// A release check warning of a release as GET /api/v1/releases/:id answers it:
// a node and one sentence about what may fail a later run of it. A warning
// never stops a release, so a promoted release can have some.
interface PublicWarning {
  node_id: string;
  message: string;
}

// The live release as GET /api/v1/live-release answers it.
export interface PublicLiveRelease {
  live_release_id: string;
  node_count: number;
  updated_at: string;
}

// The accepted-submission body of POST /api/v1/releases.
interface PublicSubmitAccepted {
  release_id: string;
  status: string;
}

// release-controller's JSON crosses into the public contract field by field:
// a value of the wrong type becomes the field's empty value rather than
// changing the shape a pipeline reads.
const str = (v: unknown): string => (typeof v === 'string' ? v : '');
const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

const PREDICTION_STOPS = 'stops';
const asArray = (v: unknown): unknown[] => (Array.isArray(v) ? v : []);
const strings = (v: unknown): string[] => asArray(v).filter((x): x is string => typeof x === 'string');
const objectOrEmpty = (v: unknown): Record<string, unknown> => (isObject(v) ? v : {});

// projectNotice copies one of release-controller's seed reload notices into
// the public shape, field by field.
function projectNotice(n: Record<string, unknown>): PublicNotice {
  const columns = objectOrEmpty(n.columns);
  const outside = n.prediction === PREDICTION_STOPS ? asArray(objectOrEmpty(n.warehouse).outside_continuo) : [];
  return {
    kind: str(n.kind),
    node_id: str(n.node_id),
    project: str(n.project),
    change: str(n.change),
    load: str(objectOrEmpty(n.load).operation),
    columns: { added: strings(columns.added), removed: strings(columns.removed), retyped: strings(columns.retyped) },
    rebuilds: asArray(n.rebuilds).filter(isObject).map((r) => ({ node_id: str(r.node_id), operation: str(r.operation) })),
    stops_on: outside.filter(isObject).map((o) => str(o.object)),
  };
}

// upstreamCode is the `code` field of a JSON error body, or '' when the body
// is not JSON or carries none.
function upstreamCode(text: string): string {
  try {
    const body = JSON.parse(text);
    return isObject(body) ? str(body.code) : '';
  } catch {
    return '';
  }
}

function fail(res: Response, status: number, code: string, error: string): void {
  res.status(status).json({ error, code });
}

function parseSubmit(raw: unknown): { body: ReleaseSubmission } | { error: string } {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return { error: 'body must be a JSON object' };
  const o = raw as Record<string, unknown>;
  // The required fields are checked first, so a body that names one of them
  // under another key is told which field it lacks.
  for (const k of ['release_id', 'project', 'image_tag']) {
    if (typeof o[k] !== 'string' || o[k] === '') return { error: `${k} is required and must be a non-empty string` };
  }
  const unknown = Object.keys(o).filter((k) => !SUBMIT_FIELDS.has(k));
  if (unknown.length > 0) return { error: `unknown field(s): ${unknown.join(', ')}` };
  if (!RELEASE_ID_PATTERN.test(o.release_id as string)) {
    return { error: `release_id must match ${RELEASE_ID_PATTERN.source}` };
  }
  if (o.bootstrap !== undefined && typeof o.bootstrap !== 'boolean') return { error: 'bootstrap must be a boolean' };
  if (o.rebaseline !== undefined && typeof o.rebaseline !== 'boolean') return { error: 'rebaseline must be a boolean' };
  for (const k of ['image_digest', 'kind', 'repo', 'commit_sha']) {
    if (o[k] !== undefined && typeof o[k] !== 'string') return { error: `${k} must be a string` };
  }
  const body: ReleaseSubmission = { release_id: o.release_id as string, project: o.project as string, image_tag: o.image_tag as string };
  if (o.bootstrap !== undefined) body.bootstrap = o.bootstrap as boolean;
  if (o.rebaseline !== undefined) body.rebaseline = o.rebaseline as boolean;
  // release-controller checks an image_digest's form and answers 400 for one
  // that is not sha256: followed by 64 lowercase hex digits.
  for (const k of ['image_digest', 'kind', 'repo', 'commit_sha'] as const) {
    if (o[k] !== undefined) body[k] = o[k] as string;
  }
  return { body };
}

export function projectRelease(rel: Record<string, unknown>, publicUrl?: string): PublicRelease {
  const id = str(rel.release_id);
  const status = str(rel.status);
  return {
    release_id: id,
    project: str(rel.changed_project),
    status,
    terminal: TERMINAL.has(status),
    bootstrap: rel.bootstrap === true,
    rebaseline: rel.rebaseline === true,
    repo: str(rel.repo),
    commit_sha: str(rel.commit_sha),
    reject_reason: str(rel.reject_reason),
    reject_detail: str(rel.reject_detail),
    ui_url: publicUrl ? `${publicUrl}/releases/${encodeURIComponent(id)}` : null,
    notices: asArray(rel.notices).filter(isObject).map(projectNotice),
    warnings: asArray(rel.warnings).filter(isObject).map((w) => ({ node_id: str(w.node_id), message: str(w.message) })),
    continuo_contracts: str(rel.continuo_contracts),
  };
}

export function projectLiveRelease(live: Record<string, unknown>): PublicLiveRelease {
  return {
    live_release_id: str(live.live_release_id),
    node_count: typeof live.node_count === 'number' ? live.node_count : 0,
    updated_at: str(live.updated_at),
  };
}

// The 202 body for an accepted submission. release-controller answers 202
// with {release_id, status}; a body that is not that JSON falls back to the
// submitted id and "received".
function acceptedBody(text: string, releaseId: string): PublicSubmitAccepted {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    parsed = undefined;
  }
  const o = isObject(parsed) ? parsed : {};
  return { release_id: str(o.release_id) || releaseId, status: str(o.status) || 'received' };
}

// The audit line for a submit. The body may not have passed validation yet, so
// only values that are strings (and a literal true for bootstrap or rebaseline) are recorded.
function auditSubmit(p: Principal, raw: unknown, outcome: number): void {
  const o = typeof raw === 'object' && raw !== null ? (raw as Record<string, unknown>) : {};
  audit('release_submit', {
    ...principalAuditFields(p),
    project: typeof o.project === 'string' ? o.project : undefined,
    release_id: typeof o.release_id === 'string' ? o.release_id : undefined,
    bootstrap: o.bootstrap === true,
    rebaseline: o.rebaseline === true,
    outcome,
  });
}

// conflictMessage is what a caller reads of release-controller's 409 text: a
// person reads it as it is, and a CI identity reads the generic message, except
// for a kind change, which it reads as it is, and a second ontology project,
// which it reads as the rule alone.
function conflictMessage(p: Principal, text: string): string {
  if (p.kind !== 'ci') return text;
  if (ONTOLOGY_KIND_CHANGE_CONFLICT.test(text)) return text;
  if (SECOND_ONTOLOGY_CONFLICT.test(text)) return SECOND_ONTOLOGY_CI_MESSAGE;
  return CI_CONFLICT_MESSAGE;
}

export function createV1Router(releases: ReleaseClient, publicUrl?: string): Router {
  const router = Router();

  // Each submission queues a release and its Kubernetes Jobs, so a looping
  // pipeline or a leaked token is capped per principal (per repository for
  // CI, per user for humans) rather than per client IP, which behind the
  // ingress is shared by every caller. The counter is in-memory per ui pod.
  const submitLimiter = rateLimit({
    windowMs: 60_000,
    limit: SUBMIT_RATE_LIMIT_PER_MINUTE,
    standardHeaders: true,
    legacyHeaders: false,
    keyGenerator: (req) => principalKey(principalOf(req)!),
    handler: (req, res) => {
      auditSubmit(principalOf(req)!, req.body, 429);
      fail(res, 429, 'rate_limited', 'too many release submissions; retry in a minute');
    },
  });

  // Each read costs a release-controller call, so a polling loop that never
  // stops or a leaked token is capped per principal too, on a counter separate
  // from the submit limit so polling never uses up a pipeline's submissions.
  const readLimiter = rateLimit({
    windowMs: 60_000,
    limit: READ_RATE_LIMIT_PER_MINUTE,
    standardHeaders: true,
    legacyHeaders: false,
    keyGenerator: (req) => principalKey(principalOf(req)!),
    handler: (req, res) => {
      audit('release_read_limited', {
        ...principalAuditFields(principalOf(req)!), method: req.method, path: req.originalUrl, outcome: 429,
      });
      fail(res, 429, 'rate_limited', 'too many reads; retry in a minute');
    },
  });

  router.post('/releases', submitLimiter, async (req, res) => {
    const p = principalOf(req)!;
    const parsed = parseSubmit(req.body);
    if ('error' in parsed) {
      auditSubmit(p, req.body, 400);
      return fail(res, 400, 'bad_request', parsed.error);
    }
    const body = parsed.body;

    const decision = authorize(p, { kind: 'release.submit', project: body.project, bootstrap: body.bootstrap === true });
    if (!decision.allow) {
      auditSubmit(p, body, 403);
      return fail(res, 403, decision.code, decision.reason);
    }
    // A CI submission's provenance is the token's, not the caller's word.
    if (p.kind === 'ci') {
      const provenance: Array<['repo' | 'commit_sha', string]> = [['repo', p.claims.repository], ['commit_sha', p.claims.sha]];
      for (const [field, claim] of provenance) {
        if (body[field] !== undefined && body[field] !== claim) {
          auditSubmit(p, body, 403);
          return fail(res, 403, 'claim_mismatch', `${field} "${body[field]}" does not match the token's "${claim}"`);
        }
        body[field] = claim;
      }
    }

    let upstream: { status: number; text: string };
    try {
      upstream = await releases.submitRelease(body);
    } catch {
      auditSubmit(p, body, 503);
      return fail(res, 503, 'upstream_unavailable', 'release-controller unavailable');
    }
    if (upstream.status === 202) {
      auditSubmit(p, body, 202);
      return res.status(202).json(acceptedBody(upstream.text, body.release_id));
    }
    auditSubmit(p, body, upstream.status);
    // release-controller answers 409 when the release id already names a
    // release check of another kind (a fix's) or a candidate with a different
    // project, image tag, kind, bootstrap or rebaseline flag, or source
    // change. A person gets its message; a CI identity gets a generic one,
    // because the id may belong to a release of a project its repository is
    // not bound to, and the message names the release check's kind. The two
    // ontology conflicts reach a CI identity too, because one names only the
    // project it is bound to and the other has the other project's name
    // removed (see conflictMessage).
    if (upstream.status === 409) {
      return fail(res, 409, 'release_kind_conflict', conflictMessage(p, upstream.text.trim()));
    }
    if (upstream.status === 400) return fail(res, 400, 'bad_request', upstream.text.trim());
    if (upstream.status === 503 && upstreamCode(upstream.text) === MAINTENANCE_CODE) {
      return sendMaintenance(res);
    }
    return fail(res, 503, 'upstream_unavailable', 'release-controller unavailable');
  });

  // A CI identity reading a release of a project it is not bound to gets the
  // same 404 as a missing release, so the route never confirms that a release
  // id exists or names the project it belongs to.
  router.get('/releases/:id', readLimiter, async (req, res) => {
    const p = principalOf(req)!;
    if (!RELEASE_ID_PATTERN.test(req.params.id)) return fail(res, 404, 'not_found', 'release not found');
    let rel: unknown;
    try {
      rel = await releases.getRelease(req.params.id);
    } catch (err) {
      if (err instanceof HttpError && err.status === 404) return fail(res, 404, 'not_found', 'release not found');
      return fail(res, 503, 'upstream_unavailable', 'release-controller unavailable');
    }
    if (!isObject(rel)) return fail(res, 503, 'upstream_unavailable', 'release-controller unavailable');
    const d = authorize(p, { kind: 'release.read', project: str(rel.changed_project) });
    if (!d.allow) {
      if (p.kind === 'ci') return fail(res, 404, 'not_found', 'release not found');
      return fail(res, 403, d.code, d.reason);
    }
    res.json(projectRelease(rel, publicUrl));
  });

  router.get('/live-release', readLimiter, async (req, res) => {
    const d = authorize(principalOf(req)!, { kind: 'live-release.read' });
    if (!d.allow) return fail(res, 403, d.code, d.reason);
    let live: unknown;
    try {
      live = await releases.getLiveRelease();
    } catch {
      return fail(res, 503, 'upstream_unavailable', 'release-controller unavailable');
    }
    if (!isObject(live)) return fail(res, 503, 'upstream_unavailable', 'release-controller unavailable');
    res.json(projectLiveRelease(live));
  });

  router.use((_req, res) => fail(res, 404, 'not_found', 'no such /api/v1 route'));
  return router;
}
