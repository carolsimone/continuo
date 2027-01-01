# ui
One sentence per line, so git merges edits to different sentences.

## Purpose

`ui` is an HTTP facade and React frontend for operators.

It provides:
- OpenID Connect (OIDC) login with role-based authorization: every `/api` route requires an authenticated principal (a browser session or a bearer token), and mutations outside the public release API, plus the chat WebSocket (WS), require the `operator` role; `POST /api/v1/releases` is authorized per project, so a CI identity bound to a project may submit it (see "Authorization")
- the public, versioned release API under `/api/v1` that CD pipelines call: submit a release, poll its status, read the live release.
  A pipeline authenticates with its GitHub Actions OIDC token, which `ui` verifies and maps to the projects that pipeline's repository may release (see "Public release API (`/api/v1`)")
- a real-time dashboard of all schedules, their crons and their last-run status, where an operator sets, pauses or removes a schedule's cron (Edit cron, Add cron)
- a detail view per schedule run: full-width **Run** / **Past runs** / **Performance** tabs — Run is status-first: a List/Graph toggle (List default), then a run-progress summary, then the selected view of node statuses; Past runs lists run history
- a schedule's current-state view, with no run selected: the node-level dependency graph (badged `catalog`) alongside past runs, with node-detail navigation from the selected node's `Selected node` card
- a per-node detail page: recent run history for a single dbt node, with controls that start a single-node run
- a Releases tab on the homepage: the live release (`Live release · <id> · <n> nodes`), an in-flight strip naming whichever release check, a candidate release's or a fix's, currently holds the shared release queue, and a paginated candidate-only release history
- a release detail page: which project the release changes and the commit it came from, the set of project images it runs with, its path through the release check, per-node validation results with an inline dbt log viewer, and a **Release checks** section linking to the release check of every fix submitted against that release
- a release check detail page for a fix: the status of one fix's release check, the project images it ran with, its path through the release check, and per-node results
- stored log reading: reads continuo's copy of a failed attempt's or a release check leg's log through `execution-controller`'s `ReadStoredFile`, which opens it with its tenant's key, and passes it to the browser (used by both task attempts and release validation logs); the ui holds no S3 client, no S3 credential and no key
- rerun: proxies `POST /api/runs/:id/rerun` to the `StartRerun` gRPC method on `run-controller`
- rebase previewing: proxies `GET /api/runs/:id/rebase-preview` to the `PreviewRebase` gRPC method on `run-controller`
- rebase: proxies `POST /api/runs/:id/rebase` to the `StartRebase` gRPC method on `run-controller`, with the option and the release the caller previewed
- run cancelling: proxies `POST /api/runs/:id/cancel` to the `CancelRun` gRPC method on `run-controller`
- single-node run: proxies `POST /api/nodes/:project/:schema/:table/run` to the `StartSingleNodeRun` gRPC method on `run-controller`, carrying the caller's chosen run/test/build/full_refresh `operation`
- manual run: proxies `POST /api/schedules/:name/manual-run` to the `StartRun` gRPC method on `run-controller`, carrying the caller's chosen run/test/build `operation` (`full_refresh` is single-node only and returns 400 here)
- per-node topology metadata: proxies `GET /api/nodes/:project/:schema/:table/meta` to the `GetNode` gRPC method on `catalog` with `include_inactive` set, used to decide whether a node's single-node `test` operation is meaningful, whether its type supports a full refresh, and whether it is still active (an inactive node's full refresh runs only from an older release); for a `python-csv` node the handler additionally calls `GetNodeVersions` (`current_only`, `include_code`) and returns the `reads.csv` field of the current version's `raw_code` — the contract entry serialized as JSON — as `source_uri`, the CSV file the node loads
- a **Remediation** tab (5th dashboard tab): fixes from `agent-remediation`, grouped by `(release, round)` with the newest group first.
  A fix is one try at a whole rejected release, so it names every node it resolves and every file it changes; a group collects the tries for one release round.
  Each group row summarises the round: its release and round number, the union of the projects its tries touch, the union of the nodes they resolve, the newest try's status as a pill, the count of tries (the round's hand-over row, try 0, left out), and the newest try's per-project pull-request badges.
  A group's projects are the union of the `projects` each try carries — every project the try touched, as agent-remediation recorded it on the fix (the failing nodes' projects plus the edited ones), which is the same set the server-side `project` filter matches a fix on, so the Projects column and the filter agree; nothing is parsed out of a node id, since a remediation node id is `<schema>.<table>` and names no project.
  `fixProjects` (`release-helpers.ts`) reads that field, falling back to the non-empty `pr_projects` of a fix served by an agent-remediation that predates it.
  Expanding a group reveals its tries inside a contained block beneath the group row — indented under the release id, tinted, with a left accent rail, its column labels a muted sub-label of the block rather than a second table header — one compact row per try (the try named by `tryLabel` as `round 2, try 1`, or `round 2, hand-over` for the round's hand-over row; confidence; whether the real source was resolved; status pill); beneath each try its release checks are listed as a labelled sub-row — one line per edited project, each showing the project, kind, phase, activation time, and a link to that check's `/release-checks/:id` page — and opening a try reveals its diffs (the first edit's, or the single whole-fix diff, open by default; the rest one click away), any release check failure reason, then its rationale as pre-formatted text, and — for `operator` users on an actionable try — a **Create PR** button that opens a single GitHub pull request per owning project — or, for a fix that records no repository, a warning strip in its place reading `No repository recorded for this fix; a pull request cannot be opened.`; `viewer` users see the surface read-only.
  The group holding an actionable try is expanded with that try's card open on load, and neither has a control that closes it.
  Any other group and try opens from a button in its row's first cell (`RowToggle`: `Tries of rel-x, round 2`, `Details of round 2, try 1`) or a click anywhere on the row.
  Every try status renders as the same small pill the Releases list uses, mapped by `fixPillClass` (`release-helpers.ts`): `proposed` green, `verifying` the in-progress hue, `generating` grey, `failed` and `handed_over` red, `skipped` muted.
  A **Project** filter above the list, populated from the node catalog, narrows the fixes to those touching one project (applied server-side).
  ui holds the GitHub App write credential, reads each changed file's corrected content through `execution-controller`'s `ReadStoredFile`, and records the PR result back to agent-remediation over gRPC.
  Each pull request's `pr_state` is rendered as a chip — `merged` green and `rejected` red (terminal outcomes mirrored from GitHub by agent-remediation's PR-outcome reconciler), `open` indigo, `opening` and `failed` grey — prefixed by its owning project in small muted type when the fix is split across projects; a group's chips share one wrapping row so a fix split across many projects stays one compact cell.
  The release detail page carries a lightweight back-link to any associated fix.
- a workers page (`/workers`, a **Workers** button in the dashboard header): one card per worker that is not removed, with its connection, whether it takes work and the last result of each of its checks, read from `execution-controller`'s internal port through `GET /api/workers`, and a button that asks the worker to run its checks again (`POST /api/workers/:tenant/:worker/checks`)
- a live output panel on the node's page and in the run's view: while an attempt runs, what its containers print, line by line, with its progress (accepted, each container started and ended) and whether its worker's connection is down, relayed over `/ws/attempt-output` from `execution-controller`'s internal port (`WatchOutput`)
- the live numbers of a running attempt on its node's page, about every second and over the same socket: the stage it is in, how long each stage took so far, its memory and CPU time, the query it waits for and each query as it ends
- the same live numbers of every running attempt of a run on the run's page, every 5 s and in one read (`GET /api/runs/:id/live-numbers`), so a running node's row and the run's node time say how much of the time was the warehouse's
- a chat panel backed by `/ws/chat` (enabled only when `CHAT_BRIDGE_ENABLED=true`): an operator-only WebSocket (WS) endpoint that relays browser messages over a bidirectional gRPC stream to `agent-chat`, which runs the LLM (Large Language Model) tool-use loop; the WebSocket upgrade is operator-only and the endpoint is gated off by default

Every mutation proxied to `run-controller` (manual run, cancel, rerun, rebase, single-node run) forwards the authenticated user's id as the `x-continuo-user-id` gRPC metadata header so `run-controller` records the initiating user for full provenance.
The header key and the `userMetadata(req)` helper live in `src/server/clients/grpc-client.ts`; the key value matches `pkg/identity.MetadataKey` on the Go side.
An unauthenticated request records the `system` sentinel.

Every route that starts a run (`POST /api/schedules/:name/manual-run`, `POST /api/runs/:id/rerun`, `POST /api/runs/:id/rebase`, `POST /api/nodes/:project/:schema/:table/run`) requires a UUID `request_id` in its JSON body and answers `400 { "error": "request_id must be a UUID" }` without one (`requireRequestId`, `src/server/routes/request-id.ts`), before any backend call.
The route forwards it unchanged as the command's `request_id`, so `run-controller` runs the command once per id (see `components/run-controller.md`, "Idempotent commands").
The browser mints the id (`newRequestId` in `src/client/request-id.ts`: `crypto.randomUUID`, or a version 4 UUID built from `crypto.getRandomValues` where the page is not a secure context) and keeps it in the `useActionRequestId` hook, one per user action: `take(fingerprint)` returns the id of the current press, which is the id already sent when the press repeats it (the same fingerprint, within `REQUEST_ID_IN_DOUBT_MS`, two minutes) and a new id otherwise, and `renew()` mints the id of the next action.
A component calls `renew` once the server has given its final answer (`settlesRequest`: success or a refusal below 500), so a retry after a timeout, a gateway error or a lost response sends the id of the first try and returns the run it created, while the next deliberate press starts a new run.
The cancel route takes no request id: a second cancel of a run succeeds and changes nothing.

`run-controller` plans a run in the transaction that creates it, so a run it cannot plan fails the RPC and no run exists.
`sendGrpcError` (`src/server/routes/grpc-status.ts`) answers the refusal with `grpcToHttpStatus`'s mapping — `NOT_FOUND` → 404, `INVALID_ARGUMENT` → 400, `FAILED_PRECONDITION` and `ALREADY_EXISTS` (a request id reused with other parameters) → 409, `ABORTED` (concurrent repeats of one request id kept rolling back; the same id may be sent again) → 503 with `Retry-After: 1`, anything else 500 — and the server's own message as `{ "error": "<message>" }` (`grpcDetails`: the error's gRPC `details`, without the `<code> <NAME>:` prefix grpc-js puts on `message`; an error raised before the call reached the server keeps its `message`), which the page that sent it shows inline; a maintenance refusal is 503 `maintenance` instead.
One refusal is answered before that mapping: `StartRebase`'s `FAILED_PRECONDITION` whose message is exactly `RELEASE_MOVED_MESSAGE` (`the live release changed; preview again`, exported by `src/server/routes/runs.ts` and pinned to run-controller's `runstart.ErrLiveReleaseMoved` by `pkg/deploycheck`) answers `409` with `{ "error": "the live release changed; preview again", "code": "release_moved" }`.

Its only datastore is Redis, used in `AUTH_MODE=oidc` for server-side login sessions under plain `continuo:uisession:` keys (not Redis Streams).
It owns no Postgres or Neo4j storage.

**Runtime**: Node.js / Express / TypeScript (port 8090).

**Build**: Vite builds the React client into `dist/`, and TypeScript compiles the HTTP server into `dist-server/`.
The Docker builder installs development dependencies to compile both; the production image installs only runtime dependencies and serves the compiled assets.
Vite is a development/build tool, and its development proxy forwards `/api`, `/ws`, and `/auth` to the local HTTP server.

## Authentication & Authorization

`ui` is the only HTTP edge of the system: every caller from outside the cluster (browser, CD pipeline, operator tooling) reaches continuo through it, and no other component is exposed publicly.
It authenticates browser users as an OIDC (OpenID Connect) relying party, authenticates bearer-token callers by verifying their JWT against a trusted issuer, and authorizes every request through one function, `authorize`.

### Modes

`AUTH_MODE` is required; there is no unauthenticated mode — a missing or invalid value fails boot.

| Mode | Behavior |
|---|---|
| `oidc` | Production. Full OIDC login flow against an external Identity Provider (IdP); sessions stored in Redis. |
| `dev` | Local development and the standard end-to-end (e2e) suites (the docker-compose `ui` service). Every request carries the fixed placeholder identity `dev\|local` with the `operator` role; a loud warning is logged at boot. |

### Login flow (`src/server/auth/`)

Authorization Code + PKCE (Proof Key for Code Exchange) via the `openid-client` library.
The issuer is discovered from `AUTH_OIDC_ISSUER_URL` at boot, retried with backoff; if discovery never succeeds the process exits and the platform restarts it.

| Route | Method | Behavior |
|---|---|---|
| `/auth/login` | GET | Redirects to the IdP authorization endpoint. State, nonce, and the PKCE verifier travel in a 10-minute HttpOnly pending cookie. |
| `/auth/callback` | GET | Validates state + nonce, resolves the role, creates the Redis session, sets the session cookie, and redirects to the sanitized `returnTo` (same-origin relative paths only). |
| `/auth/logout` | POST | Destroys the Redis session, clears the cookie, and returns the IdP end-session redirect when the IdP advertises one. |
| `/auth/me` | GET | Current identity (`userId`, `email`, `name`, `role`) for the React shell; 401 when unauthenticated. |

### Sessions

- Server-side in Redis under `continuo:uisession:<256-bit-random-id>` keys — plain keys with TTLs, not Redis Streams, so no stream is declared for them.
  The `continuo:` prefix is `key_prefix` in `pkg/streams/contract.yaml`, generated into `src/server/generated/redis-keys.gen.ts`, and the ui's Redis grant (`get`, `set`, `del`, `expire` on `continuo:uisession:*`) is a `redis_access` entry there.
- The browser holds only an opaque HttpOnly SameSite=Lax cookie `continuo_session` (Secure when `AUTH_PUBLIC_URL` is https).
- Sliding idle TTL (`AUTH_SESSION_IDLE_TTL`, default `8h`) capped by an absolute lifetime (`AUTH_SESSION_MAX_TTL`, default `24h`).
- Deleting the Redis key revokes the session instantly.
- IdP tokens are used once at the callback and discarded; per-request checks touch only Redis.

### Principals

A request resolves to exactly one principal, attached by the authentication middleware before any `/api` route runs.

| Principal | Established by | Carries |
|---|---|---|
| `human` | The `continuo_session` cookie (oidc mode), a bearer ID token from the login issuer (oidc mode), or the fixed `dev\|local` identity (dev mode, unless the request is an `/api` request carrying an `Authorization` header). | `userId`, `email`, `name`, and a `role` (`viewer` or `operator`). |
| `ci` | A bearer token from the CI issuer (GitHub Actions). | The token's `sub`, the GitHub claims `repository_id`, `repository`, `sha`, `ref`, `ref_protected`, `environment`, `workflow_ref`, `run_id`, and a `grants` map of the projects this identity may release (resolved from the bindings below). |

The `Authorization` header is a credential only for requests under `/api` (matched case-insensitively).
When an `/api` request carries it, that header is the only credential considered: a missing `Bearer` scheme or a token that fails verification is a 401, never a fall-through to the session cookie or the dev identity.
Outside `/api` (the SPA shell, `/auth/*`) the header is ignored and the session cookie or dev identity applies as if it were absent, so a header an ingress basic-auth or an auth proxy forwards never locks a signed-in user out of the dashboard.
A token from the login issuer becomes a `human` principal whose `userId` is `<issuer host>|<sub>` and whose role comes from the same resolution as a login (see "Roles"); an identity that resolves to no role is answered 403 (audited as `role_denied`).
A token from the CI issuer becomes a `ci` principal; it must carry a numeric `repository_id` plus `repository` and `sha`, otherwise it is rejected as an invalid token.

### Bearer token verification (`src/server/auth/bearer.ts`)

`ui` trusts at most two issuers, each paired with the audience a token must carry:

| Issuer | Audience | Present |
|---|---|---|
| The CI issuer (`issuer` in the CI-auth file; GitHub Actions' token issuer by default) | The CI-auth file's `audience` | When a CI-auth file is configured and holds at least one binding. |
| The login issuer (`AUTH_OIDC_ISSUER_URL`) | `AUTH_OIDC_CLIENT_ID` | In `AUTH_MODE=oidc`. |

In `AUTH_MODE=oidc` the CI issuer must differ from the login issuer, or boot fails.
In `dev` mode only the CI issuer is trusted.
A CI-auth file with no bindings grants nothing, so its issuer is not trusted at all: a token from it is a 401 `untrusted issuer`, no discovery request is ever made to it, and boot logs one line saying CI auth is configured but has no bindings.

An `/api` request whose `Authorization` header is not `Bearer <token>` (the scheme is case-insensitive) is a 401 `invalid_token`, audited as `bearer_rejected` with reason `malformed authorization header`.
A token is then verified as follows; every failure is a 401 `invalid_token` with a `WWW-Authenticate: Bearer error="invalid_token"` header and a `bearer_rejected` audit line:

1. The token's unverified `iss` must equal a trusted issuer exactly (no prefix or trailing-slash tolerance); any other issuer is rejected as untrusted.
2. Signing keys come from the issuer's OIDC discovery document (`<issuer>/.well-known/openid-configuration`, fetched with any trailing `/` of the issuer dropped so an identifier ending in `/` is not requested at a `//` path; the document's own `issuer` field must equal the configured identifier exactly) and its `jwks_uri`.
   Discovery runs lazily on the first bearer for that issuer, so an unreachable issuer never blocks `ui` from booting; a failed discovery is not cached and is retried by the next request.
   The key set is cached, and an unknown `kid` triggers one refetch, rate-limited by a 30-second cooldown, to follow key rotation.
   Discovery and key fetches time out after 5 seconds.
3. The signature must verify under `RS256` (no other algorithm is accepted), `aud` must equal the issuer's audience, and `exp` and `iat` are both required.
   A 60-second clock tolerance applies.
4. `iat` more than 60 seconds in the future is rejected, and `exp - iat` greater than one hour (3600 s) is rejected, so no accepted token is longer-lived than an hour.

An issuer outage is never a pass and never a 401: when discovery or the key fetch fails (network error, timeout, non-200 response, or a body that is not a discovery document), the request is answered 503 `auth_unavailable`.
Key-set errors are classified by where they arise, not by message text: the remote key set is wrapped in a resolver that turns every error raised while fetching, reading or parsing it (a timeout, including one while the body is still arriving, a 200 carrying HTML, a malformed key set) into an issuer outage.
A key-selection failure is attributed by looking at the fetched set (`remote.jwks()`): no key matching the token's `kid` (after the one rotation refetch) is a 401 only when the set holds a usable RS256 key (an RSA key not restricted to another use, operation or algorithm), and a 503 when it holds none; several matching keys are a 401 only when the token names no `kid`, and a 503 when the issuer publishes that `kid` twice; an algorithm with no JWK form is a 401.
The resolved key's RSA modulus is checked in the same wrapper, so an issuer key shorter than 2048 bits is a 503 rather than jose's verification error.
Signature and claim failures from the verification itself are always 401.
The token's `iss` is compared to the configured identifier exactly: a verifier trusting `https://x/` refuses `iss: https://x`, and the reverse.

### Authorization (`src/server/auth/authorize.ts`)

`authorize(principal, action)` is the single permission table for `/api`.
A refusal carries a `forbidden` code, except a bootstrap refusal, which carries `bootstrap_not_allowed`.
A `ci` principal whose grants are empty (its repository matches no binding) is denied every action, before the table below is consulted.

| Action | `viewer` | `operator` | `ci` |
|---|---|---|---|
| `api.read` (any `GET` under `/api` outside the three release routes) | allow | allow | deny: CI tokens may only call `/api/v1` |
| `api.mutate` (any `POST`/`PUT`/`PATCH`/`DELETE` under `/api` outside the three release routes) | deny: operator role required | allow | deny: CI tokens may only call `/api/v1` |
| `live-release.read` (`GET /api/v1/live-release`) | allow | allow | allow when the principal has at least one grant |
| `release.read` for a project (`GET /api/v1/releases/{id}`) | allow | allow | allow only when the principal's grants include that project; the route answers a refusal as 404 `not_found` |
| `release.submit` for a project (`POST /api/v1/releases`) | deny | allow | allow only when the grants include that project; a `bootstrap: true` submission additionally needs a grant with `allowBootstrap` (otherwise `bootstrap_not_allowed`) |

`requireApiAuth` applies the table.
It requires a principal on every `/api` request (401 `unauthenticated` otherwise) and skips the role gate only for the three exact method-and-path pairs `POST /api/v1/releases`, `GET /api/v1/releases/{id}` and `GET /api/v1/live-release`, whose handlers call `authorize` themselves against the resource they touch.
Every other route, including any other `/api/v1/*` route, goes through `api.read` or `api.mutate` by HTTP method, so it is closed to CI tokens by default.

The permission table and the identity model it reads (`auth/principal.ts`: `Principal`, `GithubClaims`, binding matching, grant resolution) import types only, so neither loads Express or the token verifier; a test pins this.
Reading the principal off a request (`principalOf`) lives in `auth/request-principal.ts`, and turning a verified token payload into `GithubClaims` (`githubClaimsFrom`, which rejects a token lacking `repository_id`, `repository` or `sha` as `InvalidTokenError`) lives in `auth/bearer.ts`.

### CI bindings (`ciAuth`)

The CI-auth file declares which GitHub identities may release which projects.
It is a JSON document read once at boot from `CI_AUTH_CONFIG_PATH`:

```json
{
  "issuer": "https://token.actions.githubusercontent.com",
  "audience": "https://continuo.example.com",
  "bindings": {
    "core": [{ "repositoryId": "812345678", "ref": ["refs/heads/main"], "allowBootstrap": false }]
  }
}
```

- `bindings` maps a project name to a list of identities.
  `repositoryId` is mandatory and is a quoted string of digits (GitHub's immutable `repository_id`); a repository name is never trusted.
  The optional `ref`, `environment` and `workflowRef` are non-empty lists the token's claim must appear in, `refProtected` is a boolean compared to the token's `ref_protected`, and `allowBootstrap` (default `false`) permits `bootstrap: true`.
  Every field that is set must match.
- A principal's grants are the projects with at least one matching binding; bootstrap is allowed for a project when any matching binding allows it.
- Unknown keys and malformed bindings stop the boot.
  The issuer must use https unless `AUTH_MODE=dev` or `CI_AUTH_ALLOW_INSECURE_ISSUER=true`.
  When `CI_AUTH_CONFIG_PATH` is unset there is no CI access; when it is set but the file cannot be read or parsed, `ui` refuses to boot.
  A file with no bindings is also no CI access: the issuer is not trusted (see "Bearer token verification").
- Humans are not configured here: a human's access follows the role settings, and an operator may release any project.

The Helm chart renders this file from the `ciAuth` values (`issuer`, `audience`, `bindings`) into the ConfigMap `<fullname>-ci-auth` (key `ci-auth.json`).
The Deployment template itself, not the overridable `components` list, mounts it into the `ui` pod at `/app/ci-auth` and sets `CI_AUTH_CONFIG_PATH=/app/ci-auth/ci-auth.json`, so an operator's own `components` list keeps CI auth.
`ciAuth` and each of its keys are optional: an absent `issuer` is GitHub Actions' token issuer, an absent `bindings` is none, and a release upgraded with `helm upgrade --reuse-values` from a chart without `ciAuth` renders those defaults.
An empty or absent `audience` resolves to the origin of `auth.publicUrl`, so a token minted for one install is useless at another.
A `checksum/ci-auth` pod-template annotation rolls the `ui` pods whenever the rendered file changes.
Docker compose mounts `tests/e2e/ci-auth.json` into `ui` and `ui-auth`; its issuer is the `stub-github` service, which serves a fake GitHub Actions OIDC issuer (discovery, JWKS and a token-minting endpoint) for the e2e suites.

### Roles

Two roles: `viewer` (read) and `operator` (viewer + mutations + chat).
Resolution happens once, at login, and again for each request authenticated by a login-issuer bearer token:

1. The IdP groups claim (`AUTH_GROUPS_CLAIM`, default `groups`) is mapped through `AUTH_ROLE_MAPPING` (comma-separated `group=role` pairs); the strongest matching role wins.
   Group membership comes from the IdP directory and is not gated on email verification.
2. Email overrides: `AUTH_OPERATOR_EMAILS` / `AUTH_VIEWER_EMAILS`.
   These lists are applied only when the ID token asserts a verified email (`email_verified` claim is `true` or `"true"`); an unverified or absent `email_verified` falls through to step 3.
   This prevents privilege hand-over through unverified email aliases.
3. `AUTH_DEFAULT_ROLE` (default `none` — login is denied).

### Request gating

Enforced by middleware wired in `createApp`; method-based apart from the three public release routes, so new endpoints are safe by default:

| Surface | Requirement |
|---|---|
| `/healthz` | Public — Kubernetes probe target. |
| `/auth/*` | Public — login machinery. Authenticated by session cookie only; an `Authorization` header is ignored. |
| Static SPA shell | Public — holds no data and renders a sign-in page when `/auth/me` returns 401. An `Authorization` header is ignored. |
| `GET /api/*` (outside the three release routes) | Any authenticated human. |
| `POST`/`PUT`/`PATCH`/`DELETE` `/api/*` (outside the three release routes) | `operator` role (403 otherwise). |
| `/api/v1/*` | An authenticated principal, then a per-action `authorize` decision (see "Public release API (`/api/v1`)"). Any `/api/v1` route other than the three release routes is gated by method like the rest of `/api`, so a CI token receives 403 there. |
| `/ws/attempt-output` upgrade | Any authenticated human (viewer or operator); rejected with HTTP 401 before any WebSocket is established. The `Origin` check is the chat's. |
| `/ws/chat` upgrade | `operator` only; rejected with HTTP 401 before any WebSocket is established. Browser requests whose `Origin` header does not match the deployment origin (derived from `AUTH_PUBLIC_URL`) are additionally rejected with HTTP 403. Requests with no `Origin` header (non-browser clients) pass. The origin check is skipped in `dev` mode. |

### Maintenance mode

`MAINTENANCE_ENABLED` is read once at startup from the shared ConfigMap; `ui` refuses to start unless the value is exactly `true` or `false` (see `docs/arch/04-component-ownership.md`, "Maintenance Mode Convention").
While it is `true`, `ui` accepts no new work:

- **Edge gate.**
  The run-starting routes answer `503` with `Retry-After: 300` and the body `{ "error": "continuo is in maintenance mode: new work is not accepted until it is turned off", "code": "maintenance" }`, before any backend call: `POST /api/schedules/:name/manual-run`, `POST /api/runs/:id/rerun`, `POST /api/runs/:id/rebase`, `POST /api/nodes/:project/:schema/:table/run`, `POST /api/v1/releases` and `POST /api/releases/:id/retry-remediation`.
- **Backend refusals.**
  A gRPC `UNAVAILABLE` from a backend that carries the `continuo-maintenance` trailer, and a `503` from release-controller whose body has `code: "maintenance"`, are answered with the same `503` and body, so a caller sees one refusal shape whichever layer refused.
- **Still allowed.**
  Cancelling a run (`POST /api/runs/:id/cancel`, `CancelRun`) and opening a remediation pull request (the GitHub App route) are not gated; reads, `GET /api/runs/:id/rebase-preview` included, are not gated.
- **Signal to the SPA.**
  `GET /api/features` reports `maintenance` (see "Feature flags"), and the dashboard shows a maintenance banner while it is `true`.

### CSRF (Cross-Site Request Forgery)

SameSite=Lax cookies plus an Origin-header check on mutating `/api` requests: a browser `Origin` that does not match `AUTH_PUBLIC_URL`'s origin is rejected with 403.
Requests without an `Origin` header pass through to the auth gate — they carry no ambient cookie and are not CSRF-able, which is the case for a CD pipeline's bearer-token calls.

### Error body contract

All auth error responses use the shape `{ "error": "<human-readable string>", "code": "<machine token>" }`.
The `error` string is suitable for the client to render directly; the `code` value is a stable token for programmatic handling (e.g. `unauthenticated`, `invalid_token`, `forbidden`, `bootstrap_not_allowed`, `claim_mismatch`, `csrf_rejected`, `auth_unavailable`, `maintenance`).
The terminal error handler is status-aware: an upstream client error carrying an HTTP status below 500 (for example, malformed JSON rejected by the body parser at status 400) is preserved at that status with `code: "bad_request"`.
A malformed JSON body is rejected this way by the JSON parser before any router runs, so a `POST /api/v1/releases` with unparseable JSON is a 400 `bad_request` with no `release_submit` audit line.
Only errors with no HTTP status, or with a 5xx status, indicate a backend outage (Redis or the IdP unreachable) and are returned as `503` with `code: "auth_unavailable"`.

### Audit

One structured JSON line to stdout per auth event (login success/failure/denied, logout, `role_denied`, `csrf_rejected`, `ws_denied`, `bearer_rejected`) and per mutating `/api` call (principal, method, path, outcome status).
Audit lines are principal-aware: a human line carries `user_id`, `email` and `role`; a CI line carries `repository`, `repository_id`, `ref`, `run_id` and `workflow_ref`.

- `bearer_rejected` records every 401 for an `/api` request's `Authorization` header — a header that is not `Bearer <token>` (reason `malformed authorization header`) or a token that failed verification: method, path, the reason, and `outcome: "unauthorized"`.
  A 503 for an unreachable issuer is logged as an error, not audited.
- `release_submit` records every `POST /api/v1/releases` outcome (see "Public release API (`/api/v1`)"): the principal, `project`, `release_id`, `bootstrap`, `rebaseline`, and the `outcome` status.
- `release_read_limited` records each `GET /api/v1/releases/{id}` or `GET /api/v1/live-release` refused by the read rate limit: the principal, `method`, `path`, and `outcome: 429`.

### Failure modes

- Redis unreachable → 503 fail-closed; a request is never passed through unauthenticated.
- IdP unreachable after boot → new logins fail; active sessions keep working, because per-request checks touch only Redis.
- A bearer token's issuer unreachable (discovery or key fetch) → 503 `auth_unavailable` for that token; session-cookie requests are unaffected.

### Configuration

| Variable | Default | Meaning |
|---|---|---|
| `MAINTENANCE_ENABLED` | required | `true` or `false`, nothing else; any other value, an unset one included, stops startup. While `true`, the run-starting routes are refused (see "Maintenance mode"). Published on the shared ConfigMap from the chart's `maintenance.enabled` (default `false`) |
| `AUTH_MODE` | required | `oidc` or `dev` |
| `AUTH_OIDC_ISSUER_URL` | required (oidc) | OIDC issuer URL for discovery |
| `AUTH_OIDC_CLIENT_ID` | required (oidc) | OIDC client ID |
| `AUTH_OIDC_CLIENT_SECRET` | required (oidc) | OIDC client secret |
| `AUTH_PUBLIC_URL` | required (oidc) | Externally visible base URL; drives the redirect URI, the cookie `Secure` flag, the CSRF origin, the public API's `ui_url` links, and the `[View in continuo UI]` link in a remediation pull request body. Parsed once, by `loadPublicUrl` in `auth/config.ts` (trailing slashes dropped; unset or blank is absent), which both the auth config and the `/api/v1` router read |
| `AUTH_OIDC_SCOPES` | `openid email profile` | Requested scopes |
| `AUTH_GROUPS_CLAIM` | `groups` | ID-token claim holding group names |
| `AUTH_ROLE_MAPPING` | empty | `group=role` pairs |
| `AUTH_OPERATOR_EMAILS` / `AUTH_VIEWER_EMAILS` | empty | Per-email role overrides |
| `AUTH_DEFAULT_ROLE` | `none` | Role when nothing matches (`none` = login denied) |
| `AUTH_SESSION_IDLE_TTL` | `8h` | Sliding session idle TTL |
| `AUTH_SESSION_MAX_TTL` | `24h` | Absolute session lifetime cap |
| `REDIS_URL` | required (oidc) | Session store connection, `redis://host:port` with no password; ui refuses a URL that carries one |
| `REDIS_USERNAME` | empty | Redis ACL user for the session store (`continuo_ui` in the shipped manifests in `perComponent` mode) |
| `REDIS_PASSWORD` | empty | Session store password (or `REDIS_PASSWORD_FILE`); unset signs in with none. Read again on every reconnect, the previous one kept when the file cannot be read |
| `REDIS_ACL_MODE` | `shared` | `oidc` only. `perComponent` makes boot fail unless the session store's login is fenced to its own keys (`checkPermissionFence`, `src/server/auth/redis-fence.ts`, run before the session store is built; see `docs/arch/04-component-ownership.md`, "Credential Convention"). The fence waits out a Redis that is unreachable or still loading (`LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`, max clients) for up to 300 s before it fails. In `perComponent` the ioredis client skips its ready check (`redisClientOptions`, `src/server/auth/redis-client.ts`), since the ui login may not run `INFO`; any other value than `shared` or `perComponent` fails boot. The chart publishes it on the shared ConfigMap from `credentials.redis.mode` |
| `CI_AUTH_CONFIG_PATH` | unset | Path of the CI-auth JSON file (trusted CI issuer, audience, bindings). Unset, or a file with no bindings = no CI access; set but unreadable or invalid = boot fails. |
| `CI_AUTH_ALLOW_INSECURE_ISSUER` | `false` | Permits an `http://` CI issuer outside `AUTH_MODE=dev`. |

Deployment surfaces:

- The docker-compose `ui` service runs `AUTH_MODE=dev` and trusts `stub-github` as its CI issuer.
- The `auth-e2e` compose profile (dex + `ui-auth`) runs the real OIDC flow for the dedicated e2e suite (`tests/e2e/auth_oidc_test.go`); `ui-auth` also trusts `stub-github` (with `CI_AUTH_ALLOW_INSECURE_ISSUER=true`) and exercises operator and viewer bearer ID tokens from dex against `/api/v1`.
- Helm (`deploy/continuo`) runs `AUTH_MODE=oidc`.
  Per-deployment identity settings (issuer URL, client ID, public URL, operator/viewer email allowlists, role mapping) come from `auth.*`, which the deployment template expands into the `AUTH_*` env via sentinels; the committed defaults are empty so a deploy fails closed until they are set in the on-box secret values file.
  The client secret lands in the chart credentials Secret via `auth.oidcClientSecret`, and `REDIS_URL` expands from `__REDIS_URL__` into a `redis://host:port` URL with no password (the password reaches ui as `REDIS_PASSWORD`).
  Kubernetes probes target `/healthz`.
  The CI-auth file comes from `ciAuth` (see "CI bindings (`ciAuth`)").
  The bundled Dex enables the password grant and issues one-hour ID tokens, so a login-issuer ID token can be used as an API bearer token.

Operator setup, including configuring an identity provider and a no-domain Google loopback flow for testing, is documented in `deploy/AUTH.md`.

## Chat Relay

### Overview

`ui` exposes a `/ws/chat` WebSocket (WS) endpoint that is attached to its HTTP server only when the environment variable `CHAT_BRIDGE_ENABLED=true` is set.
The endpoint is OFF by default, including in the production image.
The same flag is surfaced to the browser via `GET /api/features` (`{ "chatBridgeEnabled": boolean }`); the client reads it on load and only mounts the chat panel — and only opens the `/ws/chat` socket — when the feature is enabled.

The endpoint upgrade is authenticated: only a session with the `operator` role may open `/ws/chat`; anything else is rejected with HTTP 401 before the WebSocket is established (audited as `ws_denied`).
Browser upgrade requests whose `Origin` header does not match the deployment origin (derived from `AUTH_PUBLIC_URL`) are rejected with HTTP 403 before authentication is attempted, preventing cross-site WebSocket hijacking.
Requests with no `Origin` header (non-browser clients) are not subject to this check.
The origin check is skipped in `dev` mode.

Each incoming WebSocket connection is relayed 1:1 onto a bidirectional gRPC `AgentChat.Chat` stream to `agent-chat` (`AGENT_CHAT_GRPC_ADDR`, default `localhost:20053`).
`ui` forwards the authenticated `user_id` in the first `Open` event written to the gRPC stream (carrying `user_id` and the optional `thread_id` query parameter).
The browser-to-ui leg is WebSocket (JSON frames); the ui-to-agent-chat leg is gRPC bidi streaming.
`ui` performs no LLM calls and holds no agent state; it is a transport relay.

### Message contract

**Client → server messages** (JSON over WebSocket, relayed as `ClientEvent` proto to agent-chat):

| `type` | Payload | Meaning |
|---|---|---|
| `user_message` | `{ "text": string }` | User turn forwarded to the agent loop in agent-chat |
| `new_chat` | `{}` | Start a fresh conversation thread |
| `confirm_response` | `{ "actionId": string, "approved": boolean }` | Approve (`true`) or deny (`false`) a pending mutating tool call |
| `interrupt` | `{}` | Cancel the in-flight turn |

Incoming frames are validated before use: anything that is not valid JSON, or that decodes to a non-object (e.g. `null`, a number, an array), is dropped silently.

**Server → client messages** (JSON over WebSocket, translated from `ServerEvent` proto from agent-chat):

| `type` | Payload | Meaning |
|---|---|---|
| `thread` | `{ "threadId": string }` | Thread UUID, emitted after session creation or resume |
| `history` | `{ "messages": array }` | Prior conversation history on thread resume: each message has a `role` (`user`, `assistant`, `tool` or `notice`) and its `text`, `command` (a tool) or `code` (a notice) |
| `tool` | `{ "command": string }` | Human-readable CLI command string for an upcoming tool execution |
| `text` | `{ "text": string }` | Streaming agent text delta for the current turn |
| `final` | `{ "text": string }` | Complete agent response, marking the turn as done |
| `confirm_request` | `{ "actionId": string, "summary": string }` | Mutating tool pending human confirmation |
| `error` | `{ "code": string, "message": string }` | Agent or relay error |
| `notice` | `{ "code": string, "text": string }` | A notice agent-chat wrote into the thread (`model_refusal` or `cut_off`), at the end of its turn; an empty `final` follows a `model_refusal` notice |

The chat panel shows a notice as an `.info-strip--warning` across the message column, apart from the model's answers, its text rendered as Markdown, live and in a reloaded thread's history alike.
A `model_refusal` notice takes the place of the half-written answer text the panel was showing for the refused answer; any other notice follows the answer it is about.
The panel's input is disabled while an answer streams, so a notice always follows its own turn's question.

### Scope and constraints

`ui` is a pure transport relay for chat.
All agent logic, tool execution, LLM calls, confirmation gating, and conversation persistence are owned by `agent-chat`.
`ui` introduces no new storage, no Redis Streams, and no direct connections to `run-controller`, `catalog`, or LLM providers as a result of the chat relay.

## Owned Storage

Redis, in `AUTH_MODE=oidc` only: server-side login sessions under plain `continuo:uisession:<256-bit-random-id>` keys with TTLs.
These are ordinary keys, not Redis Streams, and no `streams:` entry is declared for them; their prefix is the contract's `key_prefix`.
In `AUTH_MODE=dev` no Redis client is constructed.
No Postgres, no Neo4j.

## Inbound Interfaces

### HTTP server (port 8090)

All `/api` routes below require an authenticated principal; mutating methods (every `POST` below) additionally require the `operator` role, except the public release routes under `/api/v1`, which authorize per action.
See "Authentication & Authorization".

#### Health

| Route | Method | Backend |
|---|---|---|
| `/healthz` | GET | None — returns `{ "ok": true }`. Public; Kubernetes liveness/readiness probes target it. |

#### Auth

| Route | Method | Backend |
|---|---|---|
| `/auth/login` | GET | Redirect to the IdP authorization endpoint (OIDC Authorization Code + PKCE). |
| `/auth/callback` | GET | OIDC callback — validates state + nonce, resolves the role, creates the Redis session. |
| `/auth/logout` | POST | Destroys the Redis session; returns the IdP end-session redirect when advertised. |
| `/auth/me` | GET | Current identity for the SPA; 401 when unauthenticated. |

#### Schedule API

| Route | Method | Backend |
|---|---|---|
| `/api/schedules` | GET | `ListSchedules` → run-controller gRPC. Returns every schedule name the live release carries or that has a cron as `{ schedules }`, each `{ schedule_name, cron, timezone, description, paused, next_fire_at, version, updated_by, updated_at, model_count, cron_words, has_active_run, last_run_at, last_run_status, last_run_id }`: `cron` is empty (with `version` 0 and `next_fire_at` and `updated_at` `null`) for a schedule that has none, `version` the int64 as a number, every time an ISO string or `null`, `model_count` the models of the live release with the schedule's tag and `cron_words` the cron in English (empty when run-controller cannot describe it). |
| `/api/schedules/cron-preview` | GET | `PreviewSchedule` → run-controller gRPC, query `cron` and `timezone` (an absent or repeated one is sent as `''`, for run-controller to refuse). Responds `{ cron_words, next_fire_times }` (three ISO times). A cron or zone run-controller refuses is 400 with run-controller's own message (the parser's). Declared before the `/:name/...` routes. A read: any signed-in user may call it. |
| `/api/schedules/:name/cron` | PUT | `UpsertSchedule` → run-controller gRPC, with the caller's identity as gRPC metadata and no request id. Body `{ cron, timezone, description?, paused?, expected_version? }`: `cron` and `timezone` required strings, `description` a string, `paused` a boolean, `expected_version` a safe integer of at least 0 (0, or absent, saves with no version check); a malformed body is 400 before any call. Responds `{ schedule, next_fire_times }`. `InvalidArgument` is 400 with the parser's message, `NotFound` (a first cron for a name no model of the live release has) 404, a maintenance refusal 503 `maintenance`, and `Aborted` is 409 `{ error, code: "stale_version", updated_by }`: run-controller's refusal names no editor, so the route reads `ListSchedules` again and takes the schedule's `updated_by`, `null` when the schedule has no cron by then or the read fails. Operators only. |
| `/api/schedules/:name/cron` | DELETE | `DeleteSchedule` → run-controller gRPC, with the caller's identity and no request id. Answers 204, a removal of a cron that does not exist included; a maintenance refusal is 503 `maintenance`. Operators only. |
| `/api/schedules/:name/graph` | GET | `GetScheduleGraph` → run-controller gRPC. Responds `{ nodes, edges, promotion_seq }`: the nodes `{ node_id, node_type, schedule_name, dormant, last_run_at }` of the live release's schedule and their one-hop upstream nodes (`dormant` true for a dormant node, a node continuo builds that belongs to no schedule, with `last_run_at` the creation time of its latest run or full refresh (a test run does not count, as on the Nodes tab), `null` when it has none; `false` and `null` on every other node and when run-controller sends neither), the edges in execution order and `promotion_seq` (the live promotion seq from `run-controller`'s `live_release`; `0` = unknown). A node id is `<project>.<schema>.<table>`, so an `unknown-external` node (a table that nodes read and no node builds) among the upstreams carries `node_type` `unknown-external` and an id that starts with a dot (`.raw.external_probe`: the empty project, then the schema and table). |
| `/api/schedules/:name/runs` | GET | `ListRuns` → run-controller gRPC, one page per request: `limit` (default 10, clamped to `[1, 200]`) and `offset` (default 0) map to `page_size` and `page_offset`. Responds `{ runs, total_count }` — `total_count` is every completed run of the schedule, `0` when run-controller sends none — each run `{ run_id, schedule_name, status, created_at, completed_at, failure_reason, release_id }`, its two times to the millisecond; `failure_reason` (`stalled`, `empty_selection` or `invalid_node_type`) names why a run failed without a failed task, `null` otherwise; `release_id` is the release the run executes on, `null` when run-controller names none |
| `/api/schedules/:name/performance` | GET | `GetSchedulePerformance` → run-controller gRPC, query `runs` (14 without it, and for one below 1; at most 30). Responds `{ runs, nodes }`. `runs`: one entry for each of the last times the schedule got to its end, the newest first ("Schedule reads" in `run-controller.md`): the fields of the run in which it did, as `/api/schedules/:name/runs` gives them, with its `kind`; `earlier_runs`, the runs that one continues, the oldest first, each with the same fields (`[]` when it continues none, or when run-controller returns none); `length_milliseconds`, how long the schedule took in all of them (`null` when run-controller returns none); and their `node_time`: `{ whole_milliseconds, continuo, kubernetes, runtime, warehouse, no_breakdown_milliseconds, unknown_milliseconds, whole_incomplete }`, each system `{ milliseconds, unknown }` with `null` for one that has no stage of known length, and `null` for the `node_time` of an entry in which no node started. `nodes`: `{ project_name, schema_name, table_name, node_type, runs }` and the medians `whole_milliseconds`, `continuo_milliseconds`, `kubernetes_milliseconds`, `runtime_milliseconds`, `warehouse_milliseconds` and `no_breakdown_milliseconds`, each `{ value, runs }`, or `null` when no entry has the time |
| `/api/schedules/:name/manual-run` | POST | `StartRun` → run-controller gRPC. Body `{ "request_id": "<uuid>", "operation"?: "" \| "run" \| "test" \| "build" }` (default `""`, meaning `run`); `"run"` is normalized to `""` on the wire. `"full_refresh"` is single-node only and returns 400 here, before any gRPC call (`parseOperation`). An unrecognized value returns 400, and so does a missing or malformed `request_id`. Responds `{ run_id }`. Errors answer through `sendGrpcError`: an unknown schedule is 404; a schedule with an active run, or with no node in the live release, is 409, and no run is created. A `test` of a schedule without data tests creates a run that finishes `skipped`. |

#### Topology API

| Route | Method | Backend |
|---|---|---|
| `/api/topology/schedules` | GET | `ListScheduleTopologies` → run-controller gRPC. Returns `{ schedules, dormant_node_count }`: one entry per schedule of the live release, `{schedule_name, node_count, last_updated_at}`, where `last_updated_at` is the time `run-controller` loaded the live release, and the number of dormant nodes of the live release (the gRPC int64, as a number; 0 when absent). Backs the homepage `Topology` tab tile grid. |

#### Run API

| Route | Method | Backend |
|---|---|---|
| `/api/runs?release_id=&kind=&limit=&offset=` | GET | `ListRuns` → run-controller gRPC with `release_id` and `kind`: every run of the release, of any status, newest first, optionally of one `kind` (empty keeps every kind). `release_id` is required (400 without it; a schedule's runs are served at `/api/schedules/:name/runs`); `limit` defaults to 50, at most 200. Responds `{ total_count, runs }`, each run `{ run_id, schedule_name, status, kind, release_id, created_at, completed_at }` (`null` where run-controller sends `""`). The release page reads the `promote_seed` runs a promotion started this way |
| `/api/runs/:run_id/graph` | GET | `GetRunGraph` → run-controller gRPC. Returns the run's nodes/edges, read from the release the run names, plus `run_promotion_seq` (the promotion seq of that release, `0` = unknown) + `latest_promotion_seq` (the live promotion seq). Each node also carries `wait_reason`, `waiting_on_run_id` and `waiting_since`, each `null` unless the node's task is pending and waits for its node's write lease (`wait_reason` `node_lease`, `waiting_on_run_id` the run whose task holds the lease, `null` while no task holds it and the grant is on its way), and its task's `operation` and `plan_reason` (`null` when empty). Powers drift display on both the schedules dashboard cards and the schedule detail header. |
| `/api/runs/:id` | GET | `GetRun` → run-controller gRPC; an unknown run is 404. The run carries `failure_reason` (`stalled`, `empty_selection` or `invalid_node_type` for a run that failed without a failed task, `null` otherwise) |
| `/api/runs/:id/tasks` | GET | `ListTasks` → run-controller gRPC. Paged via `?limit` (default 200, max 500) and `?offset`. Responds `{ total_count, tasks }`; each task carries its `status` (`pending`, `dispatched`, `queued`, `running`, `stopping`, `succeeded`, `failed`, `cancelled` or `skipped`), `attempt` (its current attempt, 0-based) and `max_retries`, `wait_reason`, `waiting_on_run_id` and `waiting_since` (an ISO time), each `null` unless the task is pending and waits for its node's write lease, its own `operation` (`run`, `test`, `build` or `full_refresh`) and `plan_reason` (why the planner chose it, such as a seed's load reason or `rebuild: …`; `null` when empty). |
| `/api/runs/:id/attempts` | GET | `ListRunAttempts` → run-controller gRPC. Optional `?task_id` narrows it to one task; paged via `?limit` (default 200, max 200, matching run-controller's `maxTaskAttemptsPageSize`, so the page size requested is the page size returned) and `?offset`. Attempts come in `(task_id, attempt)` order. Responds `{ total_count, attempts }`, each attempt `{ task_id, attempt, job_name, status, failure_class, failure_reason, dispatched_at, queued_at, started_at, finished_at, execution_seconds, error_message, log_s3_key, run_results_uri, dependents_check, telemetry }`, where `dependents_check` is the attempt's dependents check findings, field by field (`drop_semantics`, `completeness`, `checked`, `dependents` with `schema`, `name`, `kind`, `owner`, `depth`, `allowed`, and `drops` with `schema`, `name`, `kind`, `outcome`, `error`), or `null` for an attempt that ran none; a value run-controller has not recorded (it sends `""` and `0`) crosses as `null`. `telemetry` is where the attempt's time went, where its pod ran, what its main container used, how much memory it could use and how many queries the attempt sent, as run-controller tells it ("The stages of an attempt" in `components/run-controller.md`): `{ stages: [{ stage, state, milliseconds }], whole_milliseconds, end_recorded_at, main_container_started_at, code_started_at, runtime_exited_at, pod_name, machine_name, cpu_time_milliseconds, memory_peak_bytes, memory_limit_bytes, query_count }`, or `null` for an attempt that was refused. What nobody told is `null` in it, so no reader takes it for 0: the `milliseconds` of an `unknown` stage, a CPU time or a memory peak that was not measured, a `memory_limit_bytes` nobody told, the `end_recorded_at` of an attempt whose end nobody recorded (and of one that goes on), each of the three moments of its runtime the attempt's pod did not tell or not yet, and `query_count`, the counts of run-controller's `query_totals` added up, on an attempt with no `warehouse_time` stage. |
| `/api/runs/:id/live-numbers` | GET | The live numbers of the run's attempts that run now, in one read (`src/server/routes/live-numbers.ts`). It asks run-controller for the run's tasks whose attempt runs (`ListTasks` with the `status` `running` and once more with `stopping`, each page by page, 5,000 tasks a page; a task that changes its status between two pages can leave another one out until the next read), and then execution-controller for the numbers of the current attempt of each, as the caller's tenant (`ListLiveNumbers`); a run with no such task asks execution-controller nothing. Responds `{ attempts }`, each `{ task_id, attempt, queries, ... }` with the fields of the `numbers` frame of `/ws/attempt-output` beside them, and `queries` as in its `queries` frame. It carries nothing a container printed. An attempt with no live numbers is left out, and so is one that has ended, whose numbers `/api/runs/:id/attempts` has; an unknown run gets an empty list. A failure of either component crosses with its HTTP status, 500 when one cannot be reached; an app built without a client of execution-controller answers 503. |
| `/api/attempts/:taskId/:attempt/queries` | GET | `ListAttemptQueries` → run-controller gRPC: the query list of one attempt, by its task and its number from 0 (`createAttemptsRouter`, `src/server/routes/attempts.ts`). Responds `{ state, queries, total_count, totals }`: `state` says what became of the list and `total_count` how many queries `totals` counts ("The query list of an attempt" in `components/run-controller.md`); `queries` are in the order they were sent, each `{ position, kind, table, sent_after_milliseconds, milliseconds, rows, before_code_start, failed }`, and `totals` has `{ kind, count, milliseconds, rows }` per kind. A `table` the runtime did not name and `rows` the warehouse did not report are `null`, and no field holds the text of a query. A list that is not there is an answer (200). An attempt number that is not a whole number from 0, or a task id that is no id, is 400, and an attempt the tenant does not have 404. |
| `/api/runs/:id/rerun` | POST | `StartRerun` → run-controller gRPC. Body `{ "request_id": "<uuid>" }`; responds `{ run_id, schedule_name }`. A refusal creates no run and answers through `sendGrpcError`: an unknown source run is 404, and a source run that is not finished, is a `test` run, names no release or has nothing to re-execute, or whose schedule already has an active run, is 409. |
| `/api/nodes/:project/:schema/:table/run-preview` | GET | `PreviewSingleNodeRun` → run-controller gRPC: the node from the URL, `operation` from the query (as `POST .../run`), `metadata_source` `release_of_run` with `source_run_id` when the query names one, else `latest`, and `acknowledged_dependents` from each `acknowledged` query value. Answers `{release_id, operation, drop_semantics, replaces_seed_table, tasks, refresh_on_schedule, refusal}`, `replaces_seed_table` being true when `drop_semantics` is `late_binding` and the response's `drops_seed_table_first` is false (Trino's seed load macro, or a run-controller older than the field) (`refusal` `{code, message}` or `null`; a refusal is a 200); a gRPC error is its HTTP status |
| `/api/runs/:id/rebase-preview` | GET | `PreviewRebase` → run-controller gRPC, with the run ID from the URL as `source_run_id` and `include_changed_upstream` from the query (`true` or `false`; absent is `false`; any other value is 400). Answers the `PreviewRebaseResponse` fields in snake_case: `release_id`, `promotion_seq` (a number), `total_nodes`, `will_run`, `failed_or_skipped`, `new_nodes`, `changed_upstream`, `downstream`, `inherited`, and `changed_nodes` (`project_name`, `schema_name`, `table_name`, `downstream`, `last_success_seconds` — `null` when the node has never succeeded). A read: a viewer may call it and maintenance mode does not refuse it. Refusals map through `sendGrpcError`. |
| `/api/runs/:id/rebase` | POST | `StartRebase` → run-controller gRPC, with the run ID from the URL as `source_run_id`. Body `{ "request_id": "<uuid>", "include_changed_upstream"?: boolean, "expected_release_id"?: string }`; an absent field is `false` / `""`, a field of another type is 400; responds `{ run_id, schedule_name }`. A refusal because the live release is no longer `expected_release_id` is `409` with `code: "release_moved"`; other refusals map as for rerun. |
| `/api/runs/:id/cancel` | POST | `CancelRun` → run-controller gRPC. Body `{ "cancellation_reason": string }` (required, 400 without it); the cancelling user is the authenticated caller. Responds the run as the cancel left it (`cancelling` while attempts are stopping, `cancelled` when nothing was in flight). It takes no `request_id`: a run that is already `cancelling` or `cancelled` is returned as it is. An unknown run is 404 and a run that already ended `succeeded`, `failed` or `skipped` is 409. |

#### Node API

| Route | Method | Backend |
|---|---|---|
| `/api/nodes` | GET | `ListNodes` → run-controller gRPC. Query `search`, `project`, `operation` (`run` \| `test` \| `build`), `dormant` (`1` sends `dormant_only`; any other value does not), `limit`, `offset`. Returns `{ total_count, nodes: [...] }`, one entry per node the live release builds, one that never ran included, with `project_name`, `schema_name`, `table_name`, `node_type`, `dormant`, the run statistics (`null` where a statistic cannot be measured), `last_status` and `last_run_at` (both `null` for a node that never ran), `operation`, `timeout_seconds` (the task timeout in seconds the node's tasks get: its declared timeout in the live release, else the install default) and `timeout_declared` (`true` when the live release declares it). |
| `/api/nodes/names` | GET | `ListNodeNames` → run-controller gRPC. Query `project` (exact; empty for every project). Returns `{ names: string[] }`, the distinct table names of the nodes `/api/nodes` lists (the live release's nodes continuo builds, one that never ran included), in byte order. Backs the Nodes-tab search autocomplete. |
| `/api/nodes/projects` | GET | `ListNodeProjects` → run-controller gRPC. Returns `{ projects: string[] }`, the distinct `project_name` values of the nodes `/api/nodes` lists, a project whose nodes never ran included, in byte order. Backs the Nodes-tab and Remediation-tab Project filters (`fetchNodeProjects`, `ui/src/client/node-api.ts`). |
| `/api/nodes/:project/:schema/:table/runs` | GET | `ListNodeTasks` → run-controller gRPC. Responds `{ tasks, outage, medians }`. `tasks`: the last 50 tasks that executed on the node, most recent first; each row carries the task's `attempt` (its current attempt, 0-based) and, from its latest attempt, `failure_class` and `failure_reason` (`null` while empty). The `operation` filter accepts `run`/`test`/`build`; the `run` dimension includes full-refresh runs, each row carrying its own `operation` (`full_refresh`). Each row also carries `plan_reason` (why the planner added the task or chose its operation, such as a rebuild after the table it reads was created again; `null` for an ordinary task), `node_type`, the type the node has in the release of the task's run (`""` when the run names no release), `blocking_objects` (`[]` unless the task's latest attempt failed `unowned_dependents`: the objects its dependents check did not allow) and `attempts`, every attempt of the task in attempt order, each as `/api/runs/:id/attempts` returns it (`toTaskAttempt`, `src/server/routes/task-attempt.ts`), and the response carries `outage`: `{ state, since, seed_node_id, run_id }` while a seed load has left the node, a view, `missing` or `stale` and no task of it has succeeded since, else `null`, and `medians`: `{ runs, stages, whole_milliseconds, cpu_time_milliseconds, memory_peak_bytes }`, the medians of the node's last succeeded runs ("`ListNodeTasks`" in `run-controller.md`), where `runs` is how many they are of (0 when none succeeded, or when run-controller returns none), `stages` is `[{ stage, milliseconds }]` and each median is `{ value, runs }`, or `null` when no run has the number. |
| `/api/nodes/:project/:schema/:table/run` | POST | `StartSingleNodeRun` → run-controller gRPC. Body `{"request_id": "<uuid>"}` → `metadata_source=latest`; body `{"request_id": "<uuid>", "source_run_id": "<uuid>"}` → `metadata_source=release_of_run`; a missing or malformed `request_id` is 400. Responds `{ run_id, schedule_name }`. Body also accepts `operation` (`"" \| "run" \| "test" \| "build" \| "full_refresh"`, default `""`/`run`; `"run"` normalizes to `""`), parsed by `parseNodeRunOperation`; `full_refresh` rebuilds the one dbt model or seed from scratch, and `run-controller` refuses it for any other node type. An unrecognized value returns 400. `run-controller` plans the run in the transaction that creates it, so a refused selection creates no run and answers through `sendGrpcError`: a node the release does not hold, an unknown source run or a source run without the node is 404, a full refresh of a node type that cannot be rebuilt, a `run` or `build` that must load changed columns of a seed set to `+full_refresh: false` (`seed_full_refresh_disabled`; a full refresh of such a seed is not refused: it overrides the setting for its run, and the run page shows the seed task's `plan_reason` as for any task), `acknowledged_dependents` on a run that is not a seed's full refresh, or a malformed request is 400, and a `test` of a node without data tests, a source run that has not finished, or a source run that names no release is 409. The body also accepts `acknowledged_dependents`, an array of `"<schema>.<name>"` strings (anything else is 400), passed through only when present: the objects outside continuo an operator lets a seed's full refresh drop. |
| `/api/nodes/:project/:schema/:table/data-contract` | GET | `GetNodeDataContract` (`include_document: true`) then `ListNodeDataContractVersions` (`limit: 0`) → catalog gRPC, the node addressed by its unique id, `<schema>.<table>` lower-cased. Returns `{ contract, versions }`: `contract` is the current version with its published YAML (`document_yaml`, without a `servers` list), or `null` when catalog answers `NOT_FOUND` (a node that never had a contract, such as a dbt test or an unknown-external table, which then has an empty history, or a retired node, which keeps its versions, none current); `versions` is the history, newest first. Each version is `{ unique_id, version, contract_hash, release_id, promoted_at, content_hash, is_current, same_as_version, continuo_contracts, ontology_version }`, the int64 fields as numbers, `promoted_at` `null` when empty and `same_as_version` `null` unless the version reverts to an earlier one. Any other gRPC error answers its mapped HTTP status. |
| `/api/nodes/:project/:schema/:table/data-contract/diff` | GET | `GetNodeDataContractDiff` → catalog gRPC. Query `from` and `to`, each a whole number from 1 that fits a JS integer (`400` otherwise, without calling catalog). Returns `{ changes: [{ path, before_json, after_json }] }`, one row per changed path, empty for two equal versions; a version the node has no promotion for answers `404`. |
| `/api/nodes/:project/:schema/:table/meta` | GET | `GetNode` (`include_inactive: true`) → catalog gRPC. Returns `{ node_type, test_count, test_count_known, inactive }` for the node; `inactive` is `true` for a node a later release retired, which still resolves so its older releases stay usable. `NodeDetailPage` reads this to disable the single-node `test` operation when `test_count_known` is `true` and `test_count` is `0`, and to render the node-type header (family icon + `node_type` chip). When `node_type` is `python-csv` the handler also calls `GetNodeVersions` (`unique_id: "<schema>.<table>"` lowercased — `unique_id` is canonically lowercase while the route params carry the declared spelling — plus `current_only`, `include_code`) and adds `source_uri`: the `reads.csv` field parsed out of the current version's `raw_code`, which is the node's contract entry serialized as JSON (a csv node has no script). The lookup is best-effort: on error, a missing current version, or unparseable contract JSON the response carries `source_uri: ""` rather than failing, since the meta endpoint's primary job is the test gate. |

#### Public release API (`/api/v1`)

The `/api/v1` routes are the public contract for CD pipelines.
`ui` owns their request and response shapes (they are not release-controller's JSON passed through), so release-controller's internal fields can change without breaking a pipeline.
Every error body is `{ "error": "<message>", "code": "<token>" }`.
The router answers an unknown `/api/v1` path with 404 `not_found`.

| Route | Method | Behavior |
|---|---|---|
| `/api/v1/releases` | POST | Submits a release for one project. Answers `202 { release_id, status }` (`status` is `received` on a fresh submission). See below. |
| `/api/v1/releases/{id}` | GET | The release's status, projected to `{ release_id, project, status, terminal, bootstrap, rebaseline, repo, commit_sha, reject_reason, reject_detail, ui_url, notices, warnings, continuo_contracts }` (`PublicRelease`). `continuo_contracts` is the version of the `continuo-contracts` library that read the release's contracts, `""` until the parse ends and kept on a rejected release, so a pipeline can tell which library refused it; the contract bundle's location, the parse's durations and the contract counts stay internal. `notices` holds one `PublicNotice` per seed reload notice of the release (`[]` when it has none): `kind`, `node_id`, `project`, `change`, `load` (the operation of the seed's own load), `columns` (`added`, `removed`, `retyped`), `rebuilds` (`node_id`, `operation`) and `stops_on` (the objects outside continuo that stop the load, `[]` unless the notice predicts `stops`), each copied field by field with the same type checks. `warnings` holds one `PublicWarning` per release check warning (`[]` when there is none), `node_id` and `message`, copied the same way; a warning never stops a release, so a `promoted` one can have some. `terminal` is `true` once `status` is `promoted`, `rejected` or `superseded`. `ui_url` is the release's page in the UI (`<AUTH_PUBLIC_URL>/releases/<id>`), or `null` when `AUTH_PUBLIC_URL` is unset. A pipeline polls this route until `terminal`. `404 not_found` when release-controller has no such release, and, without calling release-controller, when `{id}` does not match the `release_id` pattern below; `503 upstream_unavailable` when it cannot be read. Authorized as `release.read` for the release's project: a refused human is 403, while a refused CI principal gets the same `404 not_found` (`release not found`) as a missing release, so the route never confirms that an id exists or names its project to a repository not bound to it. |
| `/api/v1/live-release` | GET | `{ live_release_id, node_count, updated_at }` (`PublicLiveRelease`), read from release-controller. Authorized as `live-release.read` (a CI principal with no grants is 403). `503 upstream_unavailable` when release-controller cannot be reached. |

Both reads share a per-principal rate limit of 300 requests per minute (`READ_RATE_LIMIT_PER_MINUTE`), keyed like the submit limit and counted separately from it, so a pipeline polling its release every few seconds never spends its submissions; excess is `429 rate_limited`, and each refused read writes a `release_read_limited` audit line (principal fields, `method`, `path`, `outcome: 429`).
Each read costs a release-controller call, so the limit caps what a runaway polling loop or a leaked token can send upstream.

Every response field is built from release-controller's JSON through a type check rather than passed through: a string field that is absent or of another type becomes `""`, `bootstrap` and `rebaseline` are each `true` only for a JSON `true`, and `node_count` is `0` unless it is a number.
A release-controller body that is not a JSON object is `503 upstream_unavailable`.
A field's type in the public contract therefore never changes with release-controller's.

**Submit (`POST /api/v1/releases`).**
The body is a JSON object restricted to the allowlist `release_id`, `project`, `image_tag`, `bootstrap`, `rebaseline`, `kind`, `repo`, `commit_sha`; any other field is a 400.
`release_id`, `project` and `image_tag` are required non-empty strings, `bootstrap` and `rebaseline` must be booleans (`rebaseline must be a boolean` otherwise), and `kind`, `repo` and `commit_sha` must be strings.
`rebaseline` is passed to release-controller only when the body sets it; release-controller accepts it only together with `bootstrap: true` and answers `400` otherwise.
Authorization reads only `bootstrap`, so a rebaseline submission needs the same `allowBootstrap` grant as any bootstrap.
`release_id` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$` (a single URL path segment, no dot segments, at most 128 characters).
Processing order:

1. Rate limit: 30 submissions per minute per principal (`ci:<repository_id>` for a CI identity, `human:<userId>` for a human), counted in memory per `ui` pod and reported through the standard `RateLimit-*` headers; excess is `429 rate_limited`.
   The limit is per principal rather than per client IP because behind an ingress the IP is shared by every caller.
2. Body validation: `400 bad_request`.
3. `authorize` for `release.submit` on `project`, with `bootstrap`: `403 forbidden` or `403 bootstrap_not_allowed`.
4. Provenance, for a CI principal: `repo` and `commit_sha` are the token's `repository` and `sha`, not the caller's word.
   A body that omits them gets them filled in; a body that supplies a different value is `403 claim_mismatch`.
   A human's body is passed through as given, so it carries its own `repo` and `commit_sha` (release-controller requires both).
5. `POST /releases` on release-controller, with a `ReleaseSubmission` built from the validated fields only.
   Its `202` is answered `202 { release_id, status }`, read through the same type checks as the reads (a body that is not that JSON falls back to the submitted id and `received`).
   Its `400` is answered `400 bad_request` with release-controller's message.
   Its `409` is answered `409 release_kind_conflict` through `conflictMessage` (`routes/v1.ts`): a human gets release-controller's message, while a CI principal gets the generic `release id already exists with different content`, because that message names the run's kind and may concern a release of a project the repository is not bound to.
   Two ontology conflicts are the exception, each matched by an anchored whole-text pattern (`^...$`, no multiline flag, a project name matched as one Go `%q` quoted string): the kind-change text, `project "<name>" is released as kind "<stored>": a project cannot change between kind "ontology" and a node kind`, names only the project the caller submitted (`authorize` has already refused any project the identity is not bound to, before release-controller is called), so a CI principal reads it as it is; the second-ontology text, `project "<other>" is the install's ontology: an install has one ontology project`, names another project, so a CI principal reads `an install has one ontology project` with the name left out and a human reads release-controller's text.
   Any text that only resembles them, with a line or text before or after, an unquoted name or another wording, is the generic message.
   The error code stays `release_kind_conflict`.
   Release-controller's `400` for the kind `ontology` while the install's ontology switch is off passes through as `400 bad_request` with its message for every principal.
   release-controller answers 409 when the id already names a fix's release check, or a candidate whose project, image tag for that project, manifest kind (an absent `kind` meaning `dbt`), bootstrap flag, `repo` or `commit_sha` differs from the submission; an identical resubmit is a 202 whatever status the stored release has reached.
   A network failure or any other status is `503 upstream_unavailable`.

Every outcome of a submit writes a `release_submit` audit line, including rejections before release-controller is reached; the recorded `outcome` is the status of the response (202, 400, 403, 409, 429, 503), except that an upstream status other than 202, 400 or 409 is recorded as release-controller's own status while the caller receives 503.

#### Release API

| Route | Method | Backend |
|---|---|---|
| `/api/releases` | GET | Proxies `GET /releases` on release-controller (passes through `status`, `limit`, `cursor` query params). Returns paginated history. When the GitHub App is configured, each release is enriched server-side with an `author` object (the commit author resolved from its `repo`/`commit_sha`; see GitHub App below) — best-effort, so a GitHub failure returns the list without that release's author rather than failing the request. This route (the only one that fans out to GitHub) is rate-limited to 120 requests/minute **per authenticated user** — keyed on the session identity, not the client IP, since behind an ingress the IP is the shared ingress socket — and answers `429` when a user exceeds it. The other `/api/releases/*` routes are not limited. |
| `/api/live-release` | GET | Proxies `GET /live-release` on release-controller. |
| `/api/releases/:id` | GET | Proxies `GET /releases/{id}` on release-controller. Returns full detail including `per_node_results`, `notices` (the release's seed reload notices) and `warnings` (its release check warnings), and, once the parse has reported them, `parse_ms`, `contracts_ms` and `contracts_by_family`, which the route passes through from release-controller's body as they are and which stay absent while release-controller omits them. The response also carries `commit_url`, the commit's page under the install's GitHub web host — derived from `GITHUB_API_BASE_URL` (`api.github.com` → `github.com`; an Enterprise Server `/api/v3` base → its web host) — when the release records a `repo` and `commit_sha`. |
| `/api/releases/:id/retry-remediation` | POST | Proxies `POST /releases/{id}/retry-remediation` on release-controller. Passes through its status and body verbatim: `202 {release_id, round}` on success, `404 {error: "not_found"}`, `409 {error, ...}` (`not_rejected`, `not_healable`, `not_retryable`, `rounds_exhausted`, `retry_in_progress`, or `fix_open` with `fix_id`/`pr_url`), `502 {error: "fix_reader_unavailable"}`, or `500 {error: "internal"}`. On a request that never reaches release-controller (e.g. a network error) the route itself answers `502 {error: "release-controller request failed"}`. |
| `/api/releases/:id/release-checks` | GET | Proxies `GET /release-checks?verifies=<id>` on release-controller. Returns the release checks of the release's fixes, newest first: `{"checks":[{check_id, status, project, round, try, created_at, activated_at, finished_at, fail_reason}]}`. Backs `ReleaseDetailPage`'s **Release checks** section. |
| `/api/logs?key=<s3_key_or_uri>` | GET | `ReadStoredFile` → execution-controller's internal port — answers a stored log (a leg's dbt log, a fix's diff) as `text/plain`. Accepts `s3://<bucket>/<key>` URIs or bare keys; the route sends the key alone (`storedFileKey`, `src/server/routes/stored-files.ts`). No `key` is 400; a key that holds no file is 404, one that names no object 400, any other failure (a sealed file that does not open, a read that fails) 502 `Failed to fetch log from storage` (`storedFileStatus`), and an app built with no execution-controller client 503. |

#### Release check API

| Route | Method | Backend |
|---|---|---|
| `/api/release-checks/:id` | GET | Proxies `GET /release-checks/{id}` on release-controller. Returns the full detail of a fix's release check, `per_node_results` included, in the same shape `/api/releases/:id` returns for a candidate, so `NodeResultsTable` renders both without a kind-specific branch. Backs `ReleaseCheckDetailPage`. |

#### Release queue API

| Route | Method | Backend |
|---|---|---|
| `/api/release-queue` | GET | Proxies `GET /release-queue` on release-controller. Returns `{"active": null}` when the shared queue is idle, otherwise `{"active": {check_id, check_kind, status, project, since}}` (plus `verifies_release_id`/`round`/`try` when `check_kind` is `"fix"`) naming whichever release check, a candidate release's or a fix's, currently holds the queue. Backs the `ReleasesPanel` in-flight strip. |

#### Log proxy

| Route | Method | Backend |
|---|---|---|
| `/api/attempts/:id/logs?key=<s3_key>` | GET | `ReadStoredFile` → execution-controller's internal port — answers continuo's copy of a failed attempt's log as `text/plain`, with the statuses of `/api/logs` |
| `/api/attempts/:taskId/:attempt/log` | GET | `ReadLog` → execution-controller's internal port: the full log of an attempt continuo keeps no copy of (a succeeded one's), which the worker reads from the customer's bucket, passed on as `text/plain` as it arrives and stored nowhere (`createAttemptsRouter`, `src/server/routes/attempts.ts`); while the browser takes it more slowly than it comes, the route pauses the call until the response drains. The status goes with the log's first byte or its end. A copy the bucket does not hold whole ends with a line that says so. With the worker offline it answers 409 with a sentence that names the worker and where the log lies in the bucket. An attempt number that is not a whole number from 0 is 400; an attempt the port does not hold, or one with no log in the bucket, 404; a worker that sends nothing for 30 seconds 504; one that cannot send the log 502 with its reason; any other failure 503; a failure after the log started ends it with a line that names the reason. Without an execution-controller client it answers 503. |
| `/api/attempts/:attemptId/log` | GET | `ReadLog` by `attempt_id` → execution-controller's internal port: the full log of the attempt whose id is `attemptId`, read and answered exactly as `/api/attempts/:taskId/:attempt/log` does (`passOn`, `src/server/routes/attempts.ts`). The release page's and the release check page's Log cell open it for a release check leg's node that names its attempt (`attempt_id`) and has no `dbt_log_uri`, a node with no task of its own. An id execution-controller holds no attempt for is 404 and an id that is no id 400. |

#### Feature flags

| Route | Method | Backend |
|---|---|---|
| `/api/features` | GET | Returns `{ "chatBridgeEnabled": boolean, "maintenance": boolean }`, reflecting `CHAT_BRIDGE_ENABLED` and `MAINTENANCE_ENABLED`. The SPA reads this on load to decide whether to mount the chat panel and open `/ws/chat`, and whether to show the maintenance banner. |

#### Cancel configuration

| Route | Method | Backend |
|---|---|---|
| `/api/config` | GET | Reads the file at `CONFIG_FILE` (default `/app/config/cancel-config.json`, which Helm and docker-compose use) from disk on every request (rate-limited to 120 a minute per client IP) and returns only `{ "cancellation_reasons": [...] }`; a missing or malformed file answers 503. The SPA fetches it when a cancel dialog opens. |

Because the file is re-read per request, an edit reaches the ui without a restart.
Under Helm the `cancel-config` volume mounts the chart's `<fullname>-cancel-config` ConfigMap (rendered from `deploy/continuo/files/cancel-config.json`), or an operator-owned one named in `volumes[].configMap.name`, as a directory at `/app/config`; the kubelet refreshes a directory-mounted ConfigMap in place within its sync period, so the ui pod template carries no digest of it.

#### Remediation API

| Route | Method | Auth | Backend |
|---|---|---|---|
| `/api/remediation/fixes` | GET | authenticated | `ListFixes` → agent-remediation gRPC. Returns fixes ordered `created_at DESC`. Supports `status`, `pr_state`, and `project` filter query params for the inbox view; `project` matches a fix when it is among the fix's `projects`, which each returned fix also carries. |
| `/api/remediation/fixes/:id` | GET | authenticated | `GetFix` → agent-remediation gRPC. |
| `/api/remediation/fixes/:id/check-approval` | POST | `operator` | A person's answer to a fix that waits for its check approval (status `awaiting_approval`, while agent-remediation's `agentRemediation.approveBeforeCheck` is on). Body `{"answer": "run" \| "reject"}`; any other answer is 400 `answer must be "run" or "reject"` with no call made. Calls `AnswerCheckApproval({id, answer, answered_by})` with `CHECK_APPROVAL_ANSWER_RUN_CHECK` or `CHECK_APPROVAL_ANSWER_REJECT` and the signed-in user's id (`''` when the ui knows none), and answers 200 with the fix. A refusal keeps agent-remediation's own text (`grpcDetails`): `NOT_FOUND` 404, `FAILED_PRECONDITION` 409 (the fix does not wait, or another answer stands), `INVALID_ARGUMENT` 400; any other error is 502 `agent-remediation request failed`. |
| `/api/remediation/fixes/:id/pull-request` | POST | `operator` | `GetFix` first, to read `pr_projects` — the sorted owning-project groups the fix's pull requests split into (`[""]` for an unsplit fix). The route then loops the projects in sorted order and, for each, repeats the single-project flow: `BeginPullRequest({id, project})` → claim; `ReadStoredFile` of every edit's `content_uri` from that claim's `edits` list (one entry per changed file, each carrying the `target_node_id` it repairs); title `[remediation] fix <node> (release <id>)` when the claim's `resolved_node_ids` names one node or `[remediation] fix <n> nodes (release <id>)` when it names several, suffixed ` (<project>)` for a named project group (the unsplit group, `project=""`, carries no suffix); body lists every resolved node under **Nodes:** and annotates each changed file with the node it fixes under `### Files changed` (a moved file reads `` `<new>` (renamed from `<old>`; fixes `<node>`) ``), then `### Owners` with one line per approver the claim records (`` - `<node>`: <owner> (review requested) ``, `(review request refused)` or `(listed only)`, or `no owner`; left out when the claim records none), then `### Changes` with the first edit's diff (best-effort — read through `ReadStoredFile`, omitted on a fetch failure), then `### Rationale` with the fix's composed rationale, and ends with a `[View in continuo UI](<AUTH_PUBLIC_URL>/?tab=remediation)` link, absolute because GitHub renders the body against github.com, which is left out when `AUTH_PUBLIC_URL` is unset (`buildPullRequestBody`, `routes/pr-body.ts`; the URL reaches it through `createRemediationRouter`); branch is the claim's own `branch` (agent-remediation names it `remediation/<release_id>/round<r>/try<t>/<project>`, or `remediation/<release_id>/round<r>/try<t>` for the unsplit group). A claim whose `edits` list is empty but whose single-file fields (`file_path`, `proposed_sql_uri`) are populated — what an agent-remediation instance that predates the list sends during a rolling upgrade — is read as one edit synthesized from those fields and proceeds normally; a claim with neither is refused for that project and its `FailPullRequest` releases the claim. GitHub App: create branch + one tree commit carrying every fetched file + open PR; `RecordPullRequest({..., project})` on success or `FailPullRequest({..., project})` on GitHub error, scoped to that one project's claim so a failure never loses a PR another project already opened. `BeginPullRequest` maps three distinct causes to `FAILED_PRECONDITION`, and the route tells them apart by whether the error message embeds a PR URL: a project already `opening`/`open` carries one and is skipped rather than retried, its existing PR URL reported as a normal success entry; a project refused because `source_resolved=false` or its `status` is not `proposed` carries no URL and is recorded as a per-project failure in `errors`, never a fabricated empty-URL success. Response is `{ pull_requests: [{project, pr_url, pr_number}], errors: [{project, error}], warnings: [{project, warning}] }`: HTTP 200 when every project succeeded (including a project that was skipped because it already had one), HTTP 207 when some but not all did, and HTTP 502 only when none did. A `warnings` entry says that a project's pull request opened and was recorded but GitHub would not take some of its owners as reviewers or would not update the body (a group can have several entries; each is also logged with the fix id and the project). A `getFix`/`beginPullRequest` `NOT_FOUND` returns plain 404, and no `prCreator` configured returns plain 503. |

The Create PR route requires the GitHub App to be provisioned (`GITHUB_APP_ID`, `GITHUB_APP_PRIVATE_KEY`, `GITHUB_APP_INSTALLATION_ID`); without them it returns a clear configuration-error response while the read/list paths remain functional.

#### Workers API

| Route | Method | Auth | Backend |
|---|---|---|---|
| `/api/workers` | GET | authenticated (viewer or operator) | `ListWorkers` → execution-controller's internal port (`execution.v1.WorkerQuery`). Responds `{ workers, read_at }`, each worker `{ tenant_id, worker_id, connected, connected_since, disconnected_since, from_address, version, clock_offset_seconds, held_by_instance, ready, failed_check, takeovers, renewed_at, checks }`: timestamps as ISO strings or `null`, `takeovers` a number, `clock_offset_seconds` `null` until the worker reported one, and `checks` each check's `{ check, passed, problem, checked_at, running, off }`, `checked_at` `null` while it has not run, and `off` true for a check the worker's settings switch off. A gRPC failure is answered through `sendGrpcError`. |
| `/api/workers/:tenant/:worker/checks` | POST | operator | `RunWorkerChecks` → execution-controller's internal port: records a request that the worker run every check again, which the instance holding its lease sends it now or at its next connection. Responds 202 `{ requested: true }`; `NOT_FOUND` (a worker execution-controller does not know) is 404, any other gRPC failure answered through `sendGrpcError`. |

#### WebSockets

One upgrade handler serves both WebSocket paths (`attachWebSockets`, `src/server/ws/upgrade.ts`): an upgrade to any other path is closed, one whose browser `Origin` does not match `AUTH_PUBLIC_URL`'s origin is 403 before authentication, one with no signed-in user or a user the path does not let in is 401 (audited as `ws_denied` with the path), and a failed authentication is 503; each path is a `WsRoute` (its path, its socket server and who it lets in).

| Route | Protocol | Description |
|---|---|---|
| `/ws/attempt-output?task=<task id>&attempt=<n>[&after=<cursor>]` | WebSocket | Live output and live numbers of a production attempt (`attemptOutputRoute`, `src/server/ws/attempt-output.ts`), for any signed-in user. A request with no task, or an attempt that is not written as a whole number from 0 to 2147483647 in decimal digits (an empty or missing one included), gets an `invalid` error frame and closes, asking nothing. Otherwise it opens one `WatchOutput` call of execution-controller's internal port and sends each event as a JSON frame: `accepted` (`at`), `connection` (`worker_id`, `up`, `down_since`), `container_started` (`cursor`, `container`, `at`), `printed` (`cursor`, `container`, `offset`, a number, and `data`, base64, since a chunk can end inside a character), `container_ended` (`cursor`, `container`, `exit_code`, `reason`, `at`), `queries` (`queries`: the queries that ended so far, each with the fields the query list of an ended attempt has), `numbers` (the live numbers: `at`, `stage`, `memory_bytes`, `memory_peak_bytes`, `cpu_time_milliseconds`, `runtime_start_milliseconds`, `warehouse_time_milliseconds`, `runtime_work_milliseconds`, `waiting`, which is `null` or a `position`, a `kind` and `milliseconds`, and `query_totals`; a number nobody measured is `null`) and `ended` (`status`); times are ISO strings or `null`. A `queries` and a `numbers` frame each take the place of the last one of their kind. The socket closes once the call ends, and the call is cancelled once the socket closes; while more than 1 MiB of frames waits to be written to the socket (a slow browser), the route stops reading the call (`pause`, `resume`), so HTTP/2's flow control holds the output back in execution-controller. A call that fails sends one `error` frame first, its `code` `not_found` (execution-controller holds no such attempt yet), `invalid` or `unavailable`, with the message. |
| `/ws/chat` | WebSocket | Chat relay. Attached only when `CHAT_BRIDGE_ENABLED=true`; absent by default. Browser upgrades whose `Origin` does not match `AUTH_PUBLIC_URL`'s origin are rejected with HTTP 403 before authentication. The upgrade is additionally operator-only — unauthenticated or non-operator upgrades are rejected with HTTP 401. Each connection is relayed 1:1 onto a bidirectional gRPC `AgentChat.Chat` stream to `agent-chat`. See "Chat Relay" section for the full message contract. |

#### Frontend

In production mode, `dist/` (built React SPA) is served as static files; all unmatched routes serve `index.html` (SPA fallback).
`dist/` also carries the brand assets Vite copies verbatim from `ui/public/`: `favicon.svg` (linked from `index.html` as the tab icon, with `apple-touch-icon.png` for iOS bookmarks) and `mark-light.svg`, the background-less product mark drawn for light backgrounds, which the `Brand` component renders next to the lowercase wordmark as a link to `/`.
Every authenticated page's header is the shared `PageHeader` component: the brand first, then — after a hairline divider — the page's own identity (back link, title, status pill, chips), and a right-aligned actions slot ending with the user menu, so the brand and sign-out sit in the same place on every page; the sign-in page renders the brand alone.
Both SVGs are copies of the canonical files in `docs/logo/`; `ui/tests/client/brand-assets.test.ts` fails if either copy drifts.

## Outbound Interfaces

### gRPC to `run-controller` (`RUN_CONTROLLER_GRPC_ADDR`, default `localhost:20051`)

| Method | Route that calls it |
|---|---|
| `ListSchedules` | `GET /api/schedules` |
| `GetScheduleGraph` | `GET /api/schedules/:name/graph` |
| `GetSchedulePerformance` | `GET /api/schedules/:name/performance` |
| `ListScheduleTopologies` | `GET /api/topology/schedules` |
| `StartRun` | `POST /api/schedules/:name/manual-run` |
| `PreviewSchedule` | `GET /api/schedules/cron-preview` |
| `UpsertSchedule` | `PUT /api/schedules/:name/cron` |
| `DeleteSchedule` | `DELETE /api/schedules/:name/cron` |
| `GetRun` | `GET /api/runs/:id` |
| `ListTasks` | `GET /api/runs/:id/tasks`, `GET /api/runs/:id/live-numbers` |
| `ListRunAttempts` | `GET /api/runs/:id/attempts` |
| `ListAttemptQueries` | `GET /api/attempts/:taskId/:attempt/queries` |
| `ListNodeTasks` | `GET /api/nodes/:project/:schema/:table/runs` |
| `ListRuns` | `GET /api/schedules/:name/runs` (with `schedule_name`), `GET /api/runs?release_id=` (with `release_id` and `kind`) |
| `GetRunGraph` | `GET /api/runs/:run_id/graph` (used both directly and by per-card drift polling on the dashboard) |
| `ListNodes` | `GET /api/nodes` |
| `ListNodeNames` | `GET /api/nodes/names` |
| `ListNodeProjects` | `GET /api/nodes/projects` |
| `StartRerun` | `POST /api/runs/:id/rerun` |
| `StartRebase` | `POST /api/runs/:id/rebase` |
| `PreviewRebase` | `GET /api/runs/:id/rebase-preview` |
| `PreviewSingleNodeRun` | `GET /api/nodes/:project/:schema/:table/run-preview` |
| `CancelRun` | `POST /api/runs/:id/cancel` |
| `StartSingleNodeRun` | `POST /api/nodes/:project/:schema/:table/run` |

### gRPC to `catalog` (`CATALOG_GRPC_ADDR`, default `localhost:20052`)

| Method | Route that calls it |
|---|---|
| `GetNode` | `GET /api/nodes/:project/:schema/:table/meta` |
| `GetNodeVersions` | `GET /api/nodes/:project/:schema/:table/meta` (python-csv nodes only, `current_only` + `include_code`, to surface the CSV `source_uri`) |
| `GetNodeDataContract`, `ListNodeDataContractVersions` | `GET /api/nodes/:project/:schema/:table/data-contract` |
| `GetNodeDataContractDiff` | `GET /api/nodes/:project/:schema/:table/data-contract/diff` |

### gRPC to `agent-chat` (`AGENT_CHAT_GRPC_ADDR`, default `localhost:20053`)

| Method | Trigger |
|---|---|
| `AgentChat.Chat` (bidirectional streaming) | `/ws/chat` WebSocket connection (operator-only, `CHAT_BRIDGE_ENABLED=true`) |

Each WebSocket connection opens one bidirectional `AgentChat.Chat` gRPC stream.
The authenticated `user_id` is forwarded in the first `Open` event written to the stream (alongside the optional `thread_id` taken from the WebSocket URL query parameter).
WebSocket frames are translated to `ClientEvent` proto messages on the request side; `ServerEvent` proto messages are translated back to JSON WebSocket frames on the response side.

### gRPC to `agent-remediation` (`REMEDIATION_GRPC_ADDR`, default `localhost:20054`)

| Method | Route that calls it |
|---|---|
| `ListFixes` | `GET /api/remediation/fixes` |
| `GetFix` | `GET /api/remediation/fixes/:id` and `POST /api/remediation/fixes/:id/pull-request` (read `pr_projects` before looping) |
| `BeginPullRequest` | `POST /api/remediation/fixes/:id/pull-request` (claim step, once per owning-project group) |
| `RecordPullRequest` | `POST /api/remediation/fixes/:id/pull-request` (after each project's GitHub PR is created) |
| `FailPullRequest` | `POST /api/remediation/fixes/:id/pull-request` (on a GitHub error for one project, to reset that project's `pr_state` to `failed`) |
| `AnswerCheckApproval` | `POST /api/remediation/fixes/:id/check-approval` (Run the check or Reject on the release page) |

### gRPC to `execution-controller`'s internal port (`EXECUTION_CONTROLLER_GRPC_ADDR`, default `localhost:20058`)

| Method | Route that calls it |
|---|---|
| `ListWorkers` (a 5-second deadline, shorter than the page's 10-second poll) | `GET /api/workers` |
| `RunWorkerChecks` (a 5-second deadline) | `POST /api/workers/:tenant/:worker/checks` |
| `WatchOutput` (server streaming, no deadline: it lasts while the attempt runs and the viewer stays; cancelled when the socket closes) | `/ws/attempt-output` |
| `ListLiveNumbers` (server streaming, a 5-second deadline, as long as the run page waits between two reads) | `GET /api/runs/:id/live-numbers` |
| `ReadLog` (server streaming, no deadline of its own: execution-controller ends it when the worker does not answer; cancelled when the reader leaves) | `GET /api/attempts/:taskId/:attempt/log`, `GET /api/attempts/:attemptId/log` |
| `ReadStoredFile` on `execution.v1.StoredFileQuery` (server streaming, a 60-second deadline; the chunks are joined and read as UTF-8 text) | `GET /api/logs`, `GET /api/attempts/:id/logs`, `POST /api/remediation/fixes/:id/pull-request` (each edit's content and the first edit's diff) |

The ui reads its copy of the contract, `ui/proto/execution/v1/execution.proto`, which `make guards` holds to execution-controller's.
The chart injects the address on the ui's pod (`execution-controller:<execution.internalGrpcPort>`), and docker-compose sets `execution-controller:50058`.

### GitHub App (installation credential, minted per-request)

ui holds the GitHub App ID, private key, and installation ID (`GITHUB_APP_ID`, `GITHUB_APP_PRIVATE_KEY`, `GITHUB_APP_INSTALLATION_ID`).
The same credential backs two paths: the operator-gated **Create PR** write below, and a read-only **commit-author** lookup for the Releases tab.

**Commit-author read (Releases tab).**
`GET /api/releases` enriches each release with its commit author, resolved from the `repo`/`commit_sha` that release-controller now carries on every list row.
The resolver (`ui/src/server/github/commit-author.ts`) calls the Repos API `getCommit(owner, repo, commit_sha)` and returns `{login, avatar_url, html_url}` from the linked GitHub account, or `{name}` from the git commit metadata when the commit email is not linked to an account.
A commit's author never changes, so each `(repo, commit_sha)` is resolved at most once and cached in-process for the process lifetime — a page of releases repeats commits, so this collapses to roughly one call per distinct commit rather than one per row; a failed lookup is not cached, so a transient error retries on the next request.
Each lookup is time-bounded (~2.5s) with an `AbortSignal`: a stalled GitHub call is abandoned (and the request cancelled) so it can never hold the release-list response open, and all lookups for a page run in parallel, so the enrichment adds at most that bound to the response.
The whole path is best-effort and off entirely when the App is unconfigured or the key cannot sign (`resolveGithubAppCommitAuthorResolver` returns undefined, mirroring the PR-creator gate without re-logging the same startup line), in which case the Author column simply stays empty.

For each project group in a Create PR request it mints a short-lived (~1h) installation token and performs:

1. Resolve `main`'s current head (`git.getRef`).
   When the claim's `commit_sha` (the commit of the release the fix was made for) is another commit, read it (`git.getCommit`, so an unknown commit fails as a GitHub error) and compare every file the claim edits at that commit and at `main`'s head (`repos.getContent`, the blob sha; a 404 means the commit holds no such path).
   A file with the same blob at both, or absent from both, is unchanged.
   When any file changed, the creator throws `FileChangedOnBaseBranchError` before writing anything, and the route releases the claim (`FailPullRequest`) and answers that project with the changed paths: `<path> changed on main since the release this fix was made for, so the pull request would overwrite that change. Check main: the failure may already be fixed; if it still fails, the next release of the project is remediated again.` The branch is always cut from `main`'s head, so a pull request is never behind `main` and never carries an older copy of a file `main` changed, which GitHub refuses (403) to an App without the `workflows` permission when that file is a workflow.
2. Create the branch named by that project's claim (`git.createRef`, deterministic; a 422 "Reference already exists" is treated as idempotent) — agent-remediation names it `remediation/<release_id>/round<r>/try<t>/<project>` for a project group, or `remediation/<release_id>/round<r>/try<t>` (no suffix) for the unsplit group.
   The branch is named for the try (and, when split, the project), not for a node: one try repairs a whole rejected release (or one owning project's slice of it), so no single node identifies it.
3. Commit every changed file in one commit: read `main`'s head tree (`git.getCommit`), create one blob per file (`git.createBlob`), assemble one tree layered on `main`'s head tree (`git.createTree`, `base_tree` = `main`'s head tree, each entry written at file mode `100644` — a tree entry states its mode outright, so an executable source file loses its executable bit when remediated; a file the claim moves, an edit whose `renamed_from` is set, also gets an entry at `renamed_from` with `sha: null`, which deletes the old path in the same commit, and both paths are among the files compared in step 1), create one commit on that tree parented on `main`'s head (`git.createCommit`), then force-move the head branch onto it (`git.updateRef`).
   One commit carries every one of the fix's edits regardless of how many files it touches — never one commit per file.
4. Open a PR (`base=main`, `head=<branch>`).
   A 422 "PR already exists for head" is handled by looking up and returning the existing PR, whose reviewers are not asked again (that would request a review again from an owner who already gave one).
5. Ask the owners to review the new PR (`pulls.requestReviewers`), when the claim's approvers (`BeginPullRequest.approvers`, one per fixed node) name any.
   `splitOwners` (`ui/src/server/github/reviewers.ts`) sorts the owners into what GitHub can be asked for: `org/team` or `@org/team` is a team, asked by its slug (the part after the slash), when `org` is the repository's owner (the part of the claim's `repo` before the slash, compared without regard to case), and the team of any other org is only listed, a word with the shape of a GitHub login (with or without a leading `@`) is a user, and any other owner (an email address, a name with spaces) is only listed in the body.
   Each list holds a name once whatever its case, and a blank owner is dropped.
   One call asks the users and the teams together, made only when either list has a name.
   When GitHub refuses it (a login that does not exist or may not review, a team with no access to the repository) and more than one owner was asked, each user and then each team is asked in a call of its own, so every owner GitHub takes is asked; with one owner the combined refusal is that owner's.
6. When an owner was refused, rewrite the body (`pulls.update`) so that owner reads `(review request refused)`: the body is first written with every requestable owner as `(review requested)` and is built again by the same function with the refused owners marked, so only the owner lines differ.
   A refusal and a body update GitHub would not take are warnings, each the status and message of GitHub's answer on one line of at most 300 characters (never the error object, which can carry the Authorization header), and never fail the creation: the PR is open and is recorded whatever the reviewer request did.

The App is installed on the single dbt-demo repo only (`contents:write` + `pull-requests:write`; requesting reviewers and updating the body need nothing beyond `pull-requests:write`, and a team can be asked only when it has access to the repository).
It never calls merge or delete APIs and never targets `main` directly.
`main` branch protection (require PR + review) is the final gate.

Implemented via the `PullRequestCreator` interface in `ui/src/server/github/pull-request-creator.ts`.

Before use, `GITHUB_APP_PRIVATE_KEY` is passed through `normalizePemPrivateKey` (`ui/src/server/github/private-key.ts`), which reconstructs a well-formed PEM regardless of how its line breaks arrived — real newlines, `\n` escapes, spaces, CRLF, or a mix.
Some encodings fold every line break into a space with no parse error at all (a quoted rather than block-scalar YAML value is the common cause), producing a key whose material is intact but that no PEM parser will accept.
`resolveGithubAppPullRequestCreator` then runs a startup signing check (`crypto.createSign('RSA-SHA256')` over a dummy payload, no network) on the normalized key before constructing the Octokit client.
A key that fails this check is treated as unconfigured for the route's purposes (`prCreator` stays undefined, the route reports 503) but is logged as a startup error naming the env var and the likely YAML cause — distinct from a deployment where the App is intentionally not set up, which logs nothing.
On a GitHub API failure during PR creation, the route logs the fix id, the failing project, and the error's `status`/`message` (never the raw error object, which for Octokit errors can carry the Authorization header used to mint the installation token) before calling `FailPullRequest` for that project and moving on to the next one.

The private key reaches the container differently per environment.
In Kubernetes it comes from the `githubAppPrivateKey` secret reference in `deploy/continuo/values.yaml`.
Under docker compose it is read from `${GITHUB_APP_PRIVATE_KEY}`, which `scripts/ensure-dev-env.sh` populates in a git-ignored `.env` with a freshly generated throwaway RSA key.
A generated key is required rather than a blank or fake value because the startup signing check above rejects anything that is not a valid, well-formed PEM before the Octokit client is ever constructed, which would leave `prCreator` undefined and the Create PR route reporting itself as unconfigured.
The generated key authenticates nothing: local runs point `GITHUB_API_BASE_URL` at the `stub-github` service.

### HTTP to `release-controller` (`RELEASE_CONTROLLER_URL`, default `http://release-controller:8088`)

| Route proxied | BFF route |
|---|---|
| `GET /releases` | `GET /api/releases` |
| `GET /releases/{id}` | `GET /api/releases/:id` |
| `GET /live-release` | `GET /api/live-release` |
| `GET /release-checks/{id}` | `GET /api/release-checks/:id` |
| `GET /release-checks?verifies=<id>` | `GET /api/releases/:id/release-checks` |
| `GET /release-queue` | `GET /api/release-queue` |
| `GET /releases/{id}` | `GET /api/v1/releases/{id}` (projected) |
| `GET /live-release` | `GET /api/v1/live-release` (projected) |
| `POST /releases` | `POST /api/v1/releases` (the allowlisted body, with CI provenance filled in) |
| `POST /releases/{id}/retry-remediation` | `POST /api/releases/:id/retry-remediation` |

release-controller's HTTP API has no authentication of its own; `ui` is the only caller that carries an external identity, and it forwards a request only after the authorization described above.
On the `/api` proxy routes HTTP errors from release-controller are forwarded with their status code and network errors return HTTP 502.
On the `/api/v1` routes release-controller's failures are translated to the stable codes in "Public release API (`/api/v1`)" (a failure is `503 upstream_unavailable`, never a passthrough status).

### Stored files

The ui reaches no object storage: it has no S3 client, and the chart gives it no S3 credential.
Every file continuo stores that a page shows (a failed-log copy, a fix's edits and diff) is read through `execution-controller`'s `ReadStoredFile` (see "gRPC to `execution-controller`'s internal port"), which opens a file of a tenant's sealed folder with the tenant's key, so the ui holds no key either.
The ui acts for the tenant `default`, so it reads that tenant's files and files in no tenant's folder; a file of another tenant's folder answers 404, as a missing one does.
The server always builds that client, at `EXECUTION_CONTROLLER_GRPC_ADDR` (default `localhost:20058`); an app built without one (`createApp` with no `ExecutionClient`) answers the log routes 503 and fails each project's file read of Create PR.

### Redis (`REDIS_URL`, `AUTH_MODE=oidc` only)

| Operation | Purpose |
|---|---|
| `GET` / `SET ... EX` / `EXPIRE` / `DEL` on `continuo:uisession:<id>` | Server-side session records: created at `/auth/callback`, read and TTL-refreshed on every authenticated request and on each WebSocket upgrade (`/ws/chat`, `/ws/attempt-output`), deleted on logout or expiry. Plain keys, not streams. |

### OIDC Identity Provider (`AUTH_OIDC_ISSUER_URL`, `AUTH_MODE=oidc` only)

HTTP(S) to the IdP: issuer discovery at boot (retried with backoff; the process exits if discovery never succeeds) and the token-endpoint exchange during `/auth/callback`.
IdP downtime after boot blocks only new logins; active sessions keep working.

Beyond the session keyspace above, `ui` reaches backends through gRPC (`run-controller`, `catalog`, `agent-chat`, `agent-remediation`, `execution-controller`'s internal port) and HTTP (`release-controller`, the IdP); it reaches no object storage and neither produces nor consumes Redis Streams.

## What It Reads

| Data | Source |
|---|---|
| The schedules of the live release and the ones that have a cron, with their crons, model counts and last-run summary | `run-controller.ListSchedules` |
| A cron in words and its next three fires, before it is saved | `run-controller.PreviewSchedule` |
| Run details | `run-controller.GetRun` |
| Task list for a run | `run-controller.ListTasks` |
| The live numbers of a run's running attempts | `run-controller.ListTasks`, then `execution-controller.ListLiveNumbers` |
| Every attempt of a run's tasks, each with where its time went, what its main container used and how many queries the attempt sent | `run-controller.ListRunAttempts` |
| Recent task history for a single node, each task with the node's type in its run and every attempt, as `ListRunAttempts` gives it, and the medians of its last 10 succeeded runs | `run-controller.ListNodeTasks` |
| The query list of one attempt, and its queries added up per kind | `run-controller.ListAttemptQueries` |
| Schedule topology (the live release's nodes, one-hop upstreams and edges) | `run-controller.GetScheduleGraph` |
| How long a schedule took the last times it got to its end, with its node time split by system, and the median times of its nodes over them | `run-controller.GetSchedulePerformance` |
| Topology tiles (nodes per schedule of the live release) | `run-controller.ListScheduleTopologies` |
| Run list (historical) | `run-controller.ListRuns` |
| Per-run graph with node statuses + the run's and the live promotion seq | `run-controller.GetRunGraph` |
| What a rebase of a failed or cancelled run would run on the live release, with the changed upstream nodes and their last successful durations | `run-controller.PreviewRebase` |
| Per-node topology metadata (`node_type`, `test_count`, `test_count_known`, `inactive`) | `catalog.GetNode` (`include_inactive: true`) |
| Paginated release history | `release-controller GET /releases` |
| Release detail (per-node validation results) | `release-controller GET /releases/{id}` |
| Live release id + node count | `release-controller GET /live-release` |
| The release checks of a release's fixes | `release-controller GET /release-checks?verifies=<id>` |
| A fix's release check detail (status, transitions, per-node results) | `release-controller GET /release-checks/{id}` |
| Which release check holds the release queue right now, of either kind | `release-controller GET /release-queue` |
| Pod logs | continuo's copy of a failed attempt's log, through `execution-controller.ReadStoredFile` (via a task attempt's `log_s3_key`); every other log through `ReadLog`, from the customer's bucket |
| Release check leg logs | continuo's copy of a failed node's log, through `execution-controller.ReadStoredFile` (via `dbt_log_uri` from per-node results); a node with none but an `attempt_id` through `ReadLog`, from the customer's bucket |
| Remediation fixes (list + detail, incl. PR state) | `agent-remediation.ListFixes` / `GetFix` |
| Every changed file's corrected content, for PR creation | `execution-controller.ReadStoredFile` (one read per edit's `content_uri`, from the claim's `edits` list) |
| Every worker's connection (connected or disconnected since, source address, version, clock offset, the instance holding it, takeovers), whether it takes work and each check's last result | `execution-controller.ListWorkers` (internal port) |
| Login session records | Redis `continuo:uisession:<id>` keys (oidc mode) |

## What It Writes

| Data | Target |
|---|---|
| Rerun (reset failed task + downstream) | `run-controller.StartRerun` via `POST /api/runs/:id/rerun` |
| Rebase (restart a failed/cancelled run from its failure on the live release: the failed part, new nodes, what is below them and, as an option, changed upstream nodes) | `run-controller.StartRebase` via `POST /api/runs/:id/rebase` |
| Single-node run (one-task run for a specific dbt node, carrying the selected `operation`) | `run-controller.StartSingleNodeRun` via `POST /api/nodes/:project/:schema/:table/run` |
| Manual run (start a run of the whole schedule, carrying the selected `operation`) | `run-controller.StartRun` via `POST /api/schedules/:name/manual-run` |
| Run cancel | `run-controller.CancelRun` via `POST /api/runs/:id/cancel` |
| PR claim (BeginPullRequest), PR record (RecordPullRequest), PR failure reset (FailPullRequest) | `agent-remediation` gRPC (operator-only) |
| Check approval answer (AnswerCheckApproval) | `agent-remediation` gRPC (operator-only) |
| GitHub pull request (branch + file commit + PR open) | GitHub App API (operator-only, single dbt-demo repo) |
| Login session records (create at callback, sliding-TTL refresh per request, delete on logout) | Redis `continuo:uisession:<id>` keys (oidc mode) |
| Release submission (a single-project candidate; for a CI principal, `repo` and `commit_sha` taken from the token) | release-controller `POST /releases` via `POST /api/v1/releases` |
| Remediation retry for a rejected release (operator-only) | release-controller `POST /releases/{id}/retry-remediation` via `POST /api/releases/:id/retry-remediation` |

## Data Transformations

- **Statuses**: `run-controller` sends run, task and attempt statuses as the lowercase strings of the `run_status`, `task_status` and attempt status vocabularies (e.g. `"running"`), which pass through to the client unchanged.
- **Timestamp conversion**: proto `Timestamp` (seconds + nanos) is converted to ISO 8601 strings.
- **Node ID construction**: graph node IDs are constructed as `{project_name}.{schema_name}.{table_name}`.

## Run Graph Data Source

- **Primary**: `/api/runs/:run_id/graph` — served by `run-controller` from the release the run names; each node carries the status of the run's task.
- **Fallback**: `/api/schedules/:name/graph` — topology view without run status; used when no run snapshot exists yet.
- `resolveActiveGraph` (`detail-page-helpers.ts`) picks, in order, the snapshot of the run the page's address names, the newest run's snapshot, or the schedule's plain topology as the last resort; its result (`activeGraph`) feeds the Run tab's List (`RunNodeTable`) and Graph (`RunSwimlane`) views and, in latest mode, `ProjectRowsGraph`.
  Per-node status comes from `resolveNodeStatus`, which prefers the matching `run-controller` task row's status for the node and falls back to the status `GetRunGraph` reports for the run's task, then to `external` when neither is present.
  Every graph edge the server hands the client is in execution order — `from_node_id` runs first, `to_node_id` reads its output: `routes/schedules.ts` (`executionOrderEdges`) reverses the backend edge — `run-controller`'s `ScheduleGraphEdge` for the schedule graph and `run-controller`'s `RunGraphEdge` for a run graph, both dependent → dependency — exactly once at the API boundary, so dependency depth (`computeDepth`), swimlane columns and arrowheads, `intraProjectOrder`, the selected node's upstream/downstream sets and the switch counts of the latest graph's project boxes (`buildBoxes`) all read the edge the same way and seeds sit in the leftmost column.
- **Lease wait**: a pending task whose node another run is writing carries `wait_reason` `node_lease`, `waiting_on_run_id` and `waiting_since` on `/api/runs/:id/tasks`, and the run graph's nodes carry the same three fields.
  `leaseWaitOf` reads them from a task or a graph node, and `resolveNodeWait` reads a graph node's wait the way `resolveNodeStatus` reads its status: from the node's task when the run's tasks hold it, else from the run graph.
- **Latest mode** (`/schedule/:name/latest`): `DetailPage` is rendered with `mode="latest"`; `resolveActiveGraph` short-circuits to the topology graph (`/api/schedules/:name/graph`, polled every 5s).
  `useRunRows` polls the status of the run the page shows, and of the newest run when it is another one, every 5s until each is terminal, and reads no tasks or attempts.
  So the page's status follows the shown run to its end, and the `Current run` row, the Start run button and Past Runs follow the newest one.
  A `promotion <N>` chip (`aria-label="live promotion seq"`) is rendered in the page header, where N is the live promotion seq (`run-controller`'s `live_release.promotion_seq`, delivered as `promotion_seq`).
  The run-centric drift chip (`source N releases behind latest`) is suppressed in this mode — it compares a selected run's promotion seq to the live one, which is meaningless when the graph already shows the latest topology.
  The chip remains active inside `RerunDialog` and `RebaseDialog`, where the user is acting on a specific run.
  Runs started from this route still work; `run-controller` stamps the new run with the live release and its promotion seq in the transaction that creates it.
  In latest mode `ProjectRowsGraph` paints no run status: each node chip takes its look from `nodeLookOf` alone, whatever any past run's task statuses, and the graph badge is fixed to `catalog`.
  The `/api/runs/:lastRunId/tasks` endpoint is not polled in this mode.
  This is the only view that draws an `unknown-external` node: a run's graph holds tasks only, so a run view never shows one.

## Frontend Architecture

- React SPA (TypeScript + Vite)
- Auth shell: `useAuth` bootstraps identity from `GET /auth/me` on load and flips to unauthenticated when any later `/api` call returns 401 (server-side session expiry); the unauthenticated state renders `SignInPage` (which links to `/auth/login`) instead of the app; the authenticated state renders a `UserMenu` (the user's email and a sign-out action via `POST /auth/logout`).
  The chat panel mounts only for `operator` users (and only when the chat bridge is enabled).
- `RouteErrorBoundary` wraps the routes inside the app shell: an error thrown while a route renders shows "This page failed to display." with a Reload button in place of that page, keeps the shell and the chat panel mounted, and clears when navigation moves to another path.
- `UnknownAddressPage` (route `*`, the last one): an address no other route takes, such as `/topology`, shows "This page does not exist." with the address and a link to the dashboard.
- `DashboardPage`: five URL-routed tabs under the page header — in this order: `Runs` (default, `/?tab=runs`) shows the `SchedulerCard` list, or a neutral strip saying how a schedule appears when there are none, `Nodes` (`/?tab=nodes`) shows the node catalog (`NodesCatalogPanel`: every node the live release builds, newest run first and the nodes that never ran last, fetched when the tab opens and on each filter change, never polled, with a `Loading nodes…` strip and no count until its first page arrives; a `Dormant only` checkbox, kept in the URL as `dormant=1`, lists only the dormant nodes; a node's name is a link to its page, which a click anywhere on its row opens too, with the tab's Operation in the address (`/node/<project>.<schema>.<table>?operation=test`, none for Model) so that it survives a new tab; a dormant node carries a muted `dormant` chip after its name, titled with the dormant tooltip; a node that never ran shows `never` under Last run and `—` for Success, Runs and Median / p95; the Project filter offers every project of `/api/nodes/projects`, fetched once, whatever page is loaded or project is chosen, and the search suggests the names of `/api/nodes/names`; an empty list reads `No node in the live release matches this filter.` while a filter narrows it (search, project, Dormant only or the Test operation), otherwise `No release has been promoted yet.`), `Topology` (`/?tab=topology`) shows the `ScheduleTile` grid, followed, when the live release has a dormant node, by the `DormantTile` (titled `Dormant`, `<n> dormant nodes · run by hand`, `1 dormant node · run by hand` for one), which opens the Nodes tab filtered to dormant nodes (`/?tab=nodes&dormant=1`); a live release whose every node is dormant shows that tile alone, `Releases` (`/?tab=releases`) shows `ReleasesPanel`, and `Remediation` (`/?tab=remediation`) shows the `RemediationPage` fix inbox.
  Schedule and topology data sources poll every 5 seconds regardless of active tab: `/api/schedules` feeds the `Runs` tab and the `Runs` count pill; `/api/topology/schedules` feeds the `Topology` tab and its count pill.
  A poll that fails, a non-2xx answer included, keeps what is on screen and reports the failure: for `/api/schedules`, an error strip and the `Reconnecting…` badge.
  Each snapshot tile navigates to `/schedule/:name/latest`.
  The `Remediation` tab carries a count badge showing the number of fixes awaiting a human (`status='proposed'` AND `pr_state IN ('', 'failed')`).
- `ReleasesPanel`: displays the live release and a paginated, **candidate-only** release history list with status filtering — a fix's release check never appears in this history, matching the candidate-only scope of `GET /releases` itself.
  Fetches `/api/live-release` and `/api/releases` (with optional `status` and `cursor` params); supports load-more pagination via `next_cursor`.
  Each release row links to `ReleaseDetailPage`.
  The history table carries a `Reason` column: a rejected release shows its `reject_reason` humanized by `reasonLabel` (`release-helpers.ts`) — `Compilation`/`Seed build`/`Validation` for the three `*_failed` leg reasons, `Duplicate table`, `Could not build an upstream from production` for `upstream_build_from_prod_failed`, `Could not check which tables production holds` for `production_tables_not_checked`, `Recipe refused by the worker` for `recipe_refused`, `A Job ran out of memory` for `job_out_of_memory`, `A node asks for more than the maximum Job size` for `job_size_over_maximum`, or — for the parse leg — `Invalid SQL`/`Unqualified reference`/`Invalid contract`/`Invalid artifact`/`Internal error`; every other row renders a muted `—`.
  An in-flight strip above the history polls `GET /api/release-queue` every 5s: when the release check holding the queue is a candidate release's, the strip names it and links to its `ReleaseDetailPage`; when it is a fix's, the strip names it by the release it verifies, its try (`round 2, try 1`), and its project, and links to `ReleaseCheckDetailPage` at `/release-checks/:id` instead; when the queue is idle (`{"active": null}`) the strip reads "Nothing in flight."
  An operator has to be able to see what the system is doing on its own initiative — including a fix's release check holding the one shared queue slot that queued candidates are waiting behind — and the strip is what says so.
- `ReleaseDetailPage`: full detail view for a single release at `/releases/:id`.
  Fetches `/api/releases/:id` and, while the release status is non-terminal (anything other than `promoted`/`rejected`/`superseded`), self-schedules another fetch every 5s so the per-node validation results table — which the backend projects incrementally during `validating` — grows live without a manual refresh; polling stops as soon as a terminal status is observed.
  Shows status, the status pill suffixed `· round N` once `round` exceeds 1, a provenance line naming the project the release changes (`changed_project`) with its `repo` and abbreviated `commit_sha` linked to `commit_url` (the link is omitted when the server attached none), a **Projects** section (`ProjectTiles`) with one tile per entry of `image_tags` — project accent, name, image tag — marking `changed_project` as the one image new in this release and counting the rest as carried over from production, a **Timeline** (`ReleaseCheckTimeline`) with one step per transition (the `parsing` step carries two lines once the parse has reported them, `parsing <s> s` and `generating contracts <s> s · <n> contracts (dbt <d>, python <p>)`: `parseLines` in `release-helpers.ts` reads `parse_ms`, `contracts_ms` and `contracts_by_family`, writes seconds with one decimal, writes `1 contract` for a count of one, leaves a family with no contract out of the parentheses and writes no line for a duration the release did not report; a ghost step has none) and, while the release is still in flight, the stages its kind can still pass through ghosted after them (`upcomingStages` reads `manifest_kind` and `bootstrap`: no compile leg for a release whose kind is in `KINDS_WITHOUT_COMPILE` (`python` and `ontology`, the kinds `ManifestKind.HasCompileLeg()` of release-controller leaves out), no table check, seed build or validation for a bootstrap release, and no table check for an `ontology` release; `checking_tables` is captioned "if it copies a table", `seed_building` "if seeds changed" and `validating` "unless nothing changed", the three stages a run may skip), and — for a rejected release — an error strip carrying the humanized failed-stage reject reason (matching the `Releases` list) with the persisted `reject_detail` appended after an em dash when the release row carries one (empty for a rejection whose reject path supplied no detail, and for every release row written before the `reject_detail` column existed).
  Also shows the per-node validation results table (`NodeResultsTable`, the same component `ReleaseCheckDetailPage` renders) grouped by stage in `STAGE_ORDER` (`release-helpers.ts`: `parse` → `compile` → `table_check` → `seed_build` → `validation`, labeled Parse/Compilation/Table check/Seed build/Validation; a table check's rows are named by their project) — a row whose `node_type` is `dbt-test` carries a muted `test` pill next to its plain-text node id (never a link), and its status pill reads "binds" (ok) or "does not bind" (failed) instead of the raw status word every other row shows — and a **Release checks** section fetching `/api/releases/:id/release-checks` that lists the release check of every fix submitted against this release, each entry naming its check id, its try in a `Try` column (`round 2, try 1`), its project and its status and linking to `ReleaseCheckDetailPage` at `/release-checks/:id`.
  Each row with a `dbt_log_uri` includes an inline log viewer (`LogView`) that fetches `/api/logs?key=<uri>` on demand; a row with no `dbt_log_uri` but an `attempt_id` (a succeeded node, whose log lies only in the customer's bucket) gets the same viewer over `/api/attempts/<attempt_id>/log`, which the worker reads from the bucket; the viewer shows a log's first 256 KiB inline and stops the read there, with a line that says the log goes on, while its link opens the whole log; a log the viewer cannot read shows the route's own text, such as the sentence that names where the log lies in the bucket while the worker is offline; a row with a `detail` — a failed validation node and a project's failed table check, with what the Job said of the failure, and every parse-stage row, which has no log since a parse rejection precedes any Job — shows that diagnostic verbatim above the viewer, monospace with its line breaks kept, and a row with neither a log nor a `detail` shows an em dash.
  Each row also carries a status-aware FIX cell (see below) that surfaces the "Generating fix…", "Queued for its release check", and "Checking the fix…" chips, the "Proposed fix available →" link for a healable failed node, and — once a node's latest try has landed on a terminal-but-blank outcome with no fix in flight — a note explaining why it stopped.
  agent-remediation writes a hand-over code on the outcome of each node it leaves to a human, and a fix row with no remediation id writes none, so the hand-over text below appears only for a node whose outcome carries one.
  When the node's own outcome carries such a code (`node_outcomes[<node>].code`, a `handover_reason` value, which `fixCodeForNode` reads and treats as absent when empty or unknown), the note is the code's sentence from `HANDOVER_TEXT` (`handover-text.ts`, typed by the generated `HandoverReason` so every value has one; for example "An infrastructure error failed this node.
  Run the release again." for `classifier_infra`), with the outcome's own `reason` beneath it on one truncated line, the whole text as its hover title, behind a `more` toggle (`ErrorCell`, shared with the Run List, which shows the toggle for a text over 27 characters, the most the line's 180px width shows in its 11px monospace font); it never reads the fix's `rationale`, which on a batched try describes other nodes' fixes.
  Without a code the note is "The round's tries are spent." for `handed_over`, the node's own `reason` (else the try's `rationale`, else a default) for `failed`, and `Skipped try: <reason>. Fix it in the repository.` for `skipped`.
  The FIX cell's phase comes from the fix's own `release_checks[].phase`, not from a live poll of the fix's release check itself — see `RemediationPage` below.
  A rejected release with at least one failed node presents a remediation **action banner** once it is a dead end: the current round has produced at least one fix, none of those fixes has a node still generating/verifying/proposed, and no fix from any round has a PR out for review.
  The banner states that no fix was produced ("The last try couldn’t open a pull request.") and carries a prominent **Try again (round N of 3)** call-to-action, so the retry reads as the next thing to do rather than a stray control.
  Clicking it calls `POST /api/releases/:id/retry-remediation`; a `202` bumps the displayed round and restarts fix polling, a `409 rounds_exhausted` at the cap replaces the banner with a static "push a new commit" notice, and any other 409/502/500 renders its reason as an `info-strip--error` (`role="alert"`) below the banner — including `retry_in_progress` ("A retry is already in progress — wait for the new round to start.") for the window between the round bumping and its first fix landing, and `fix_open` naming the PR when release-controller supplies one.
- `ReleaseCheckDetailPage`: full detail view for a single fix's release check at `/release-checks/:id`.
  Fetches `GET /api/release-checks/:id` and, while the check's status is non-terminal (anything other than `passed`/`failed`), self-schedules another fetch every 5s the same way `ReleaseDetailPage` does for a candidate.
  Shows the check's status, its transitions as the same `ReleaseCheckTimeline` the release page uses (its upcoming stages previewed from the check's `manifest_kind`, and, under its `parsing` step, the `parsing <s> s` and `generating contracts <s> s · <n> contracts (...)` lines from the check's `parse_ms`, `contracts_ms` and `contracts_by_family` once its parse reported them; a step keeps the width its content needs and its pill the width of its text, so on a narrow screen the timeline scrolls sideways inside its own box), its `image_tags` as the same `ProjectTiles` (with `changed_project` marked and the rest counted as carried over from the verified release, whose image set a fix's release check reuses with the fixed project swapped in), which release it verifies (`verifies_release_id`, linked back to that release's `ReleaseDetailPage`) and its try (`round 2, try 1`), and the same per-node results table (`NodeResultsTable`) `ReleaseDetailPage` uses, grouped by stage (Parse/Compilation/Seed/Validation), with the same Log cell — the inline `dbt_log_uri` viewer, or a logless row's own `detail` shown verbatim.
  A fix's release check shares its per-node result shape with a candidate, so one component renders both.
  There is no FIX cell and no remediation action banner here: a fix's release check is never itself the subject of a new remediation try.
- `SchedulerCard`: one schedule on the `Runs` tab, on a `.detail-card` surface: its name, a status pill, its controls, one line of facts, then the last run's status bar and counts.
  The name is a real link to `/schedule/:name`, with `last_run_id` in its navigation state; a click elsewhere on the card is a mouse shortcut for it, which leaves a modified click to the browser and ignores the click that ends a text selection, and the controls, the drift chip and the no-models strip do not navigate.
  The pill is a `.pill-sm` through `taskPillClass`: the last run's status, `running` while a run is active, `cancelling` for a run being stopped, `never run` with no run.
  A failed run's card carries a red rail, and no other card has one.
  The facts line reads the cron in words (`cron_words`, its raw form in `title`; the raw cron in monospace when there are no words), its timezone and `next <day> <time>` in the schedule's own timezone; a paused schedule shows a `paused` pill, the cron struck through and `paused by <who> · <when>` (the latest editor and edit time, in the viewer's zone), and a manual schedule (`scheduleState`: no cron is manual) shows `No cron: runs only when someone starts it`.
  The line ends with `started <how long ago>`, from `last_run_at`, which is when the run was created, with the exact time in `title`.
  A warning strip says that no model in the live release has the schedule's tag and that each fire records a failed run, when a scheduled (not paused) schedule has a `model_count` of 0.
  An operator (`useCurrentUser()?.role === 'operator'`) gets **Edit cron**, or **Add cron** on a manual schedule, which opens `CronDialog` in a portal beside the card, so a click in it does not navigate the card; the dialog's mode is fixed when it opens, and closing it reads `/api/schedules` again.
  The card polls `/api/runs/:last_run_id/tasks` for task progress, walking every page via `fetchAllPages` so the progress total reflects the whole run rather than the first page, and `/api/runs/:last_run_id/graph` for topology-drift information (both every 5 s).
  It holds tasks with the run they were read for, so a new run never shows the counts of the run before it.
  Until the first read of a run settles, the card holds the height of its body as an empty track; a read that fails keeps the tasks the run already has; a failed first read, or a run with no tasks, leaves the card with no body.
  `TaskStatusBar` and `TaskStatusCounts` (`TaskStatusProgress.tsx`, shared with `RunProgressHeader`, with `summarizeTasks` giving both the counts and the one percentage) draw a bar segment for each status that has tasks and, with `hideZero`, a count for each such status, so the counts shown add up to the run's task total: succeeded, dispatched, queued, stopping, running, failed, skipped, cancelled and pending.
  Beside them the card reads `n of total nodes complete · p%` while a run is active, over the tasks that have ended (succeeded, failed, skipped or cancelled; a stopping task is not counted complete), and `total nodes` once the run has ended, so a failed run never reads 100%.
  The percentage reads 100 only once every task has ended, so 1,999 of 2,000 reads 99%, on the card and on the run page. after a start or a cancel succeeds it reads the run again at once instead of at the next poll: it calls `DashboardPage`'s `/api/schedules` read (a manual run's new run reaches the card as the new `last_run_id`), and after a cancel it also restarts its task reads, aborting the ones in flight, so the card reads `cancelling` with its `stopping` tasks as soon as run-controller accepts the cancel; `DashboardPage` numbers its `/api/schedules` reads and shows an answer only when no later-sent read has been shown, so a poll in flight during the action cannot put back the state from before it; shows a drift chip beside the status when the last run's `run_promotion_seq` is older than `run-controller`'s `latest_promotion_seq`, matching the drift logic used on the schedule detail page.
  While no run is active the card offers a split button: a verb-aware Start button ("Start run" / "Start test" / "Start build") that starts a whole-schedule run in the operation chosen from the native `<select>` joined to it (Run / Test / Build, default Run).
  While a run is active it offers **Cancel** instead.
  A press stays on screen until its request has answered and `Started` has shown, and Cancel appears as soon as a run is active, so both show for a moment.
  Focus on the control that leaves moves to the card's group of controls, which does nothing on a key press, so a key meant for Cancel cannot start a run through Start, which has no confirmation; the next Tab reaches the control that remains.
  A refused start's error strip goes once the card shows a newer run.
  A run that is `cancelling` is still active (`has_active_run`): the card reads `cancelling` with an amber pill and keeps its Cancel button, since a second cancel of it succeeds and changes nothing.
- `CronDialog` (`CronDialog({ schedule, mode, onClose })`): edits a schedule's cron (`edit`) or adds one to a manual schedule (`add`).
  It holds the Cron field (monospace, with a format hint and the cron in words beneath), a Timezone select (the browser's zones plus UTC; `add` defaults to the browser's zone) and a Description, and, in `edit` only, a "Last changed by" strip, a Paused option (while it is checked, Next runs says "None while paused") and a **Remove cron** row with the note "<name> then runs only when someone starts it".
  The preview (`GET /api/schedules/cron-preview`) runs 300 ms after the last change of the cron or the timezone, and at once for the values the dialog opened with; each change aborts the request before it, an answer to a superseded request is dropped, the last preview stays shown while the next loads, and an empty cron is not previewed.
  Next runs lists the preview's three fires in the zone it was made for.
  Save is enabled only once the preview of the cron and timezone as typed came back valid, and sends `PUT /api/schedules/:name/cron` with the `expected_version` of the schedule as the dialog opened it (a snapshot the card's 5 s poll does not change; 0 for `add`, which also sends `paused: false`); it reads Saving… → Saved (Adding… → Added) and closes 600 ms later.
  A cron the parser refuses marks the field `aria-invalid` and shows the parser's message in an error strip, with Save disabled.
  A 409 `stale_version` shows a warning strip, "<who> changed this schedule while you were editing.
  Close and open it again."
  ("This schedule was changed…" when nobody is named), and disables Save and Remove.
  **Remove cron** asks for no confirmation and sends `DELETE /api/schedules/:name/cron`.
  Any other refusal stays in the dialog as an error strip.
  The words line and the region that holds the Next runs section are `aria-live` regions that are in the dialog before a preview fills them (the Next runs region is empty and takes no room until a preview has come back), and the error and stale strips are `role="alert"`; a request disables every control, and when it ends with the dialog open, focus returns to the cron input if it was in the dialog.
  Escape and a click on the overlay close it unless a request is in flight.
  The version the dialog saves with counts the edits of the cron it opened on: if another operator removes that cron and sets one again while the dialog is open, the new cron starts at version 1, and a dialog opened on version 1 saves over it without a `stale_version`.
- `DetailPage`: renders one of two layouts depending on `mode`.
  - **Run mode** (`/schedule/:name`): the tabs and their content sit in a centered, width-capped column (`.detail-run`, `max-width: 1180px; margin: 0 auto`) so a wide monitor gets balanced margins instead of columns stretched edge to edge; everything the tab bar frames — the List table, the Graph swimlane, the Past runs list and the Performance cards — shares that column.
    Page tabs (`Tabs variant="page" param="panel"`) are **Run** (default slug `run`), **Past runs** (`runs`, carrying the run-count badge) and **Performance** (`performance`).
    While its address names no run, the page follows the schedule's newest run: `useLastRun` reads `/api/schedules` every 5 s and right after a start or rerun the page sent, and moves to a newer `last_run_id` however that run started (the page, the assistant, a cron fire, another tab), emptying the old run's rows at once.
    A schedule the list names no run for, such as the one of a single-node run, has the newest run the page has read on screen instead: the newest of its past runs, or a run the page has shown that was created after it.
    The newest past run is read by itself at once and every 5 s (`useNewestPastRun`, `GET /api/schedules/:name/runs?limit=1`), so the page moves to a run that ended anywhere; no read names an active run of such a schedule, so the page shows one only when its address does.
    A list that stops naming a run leaves the run as it is, and an unanswered read shows the page's read notice and is retried.
    The Past runs list is read again when the page sees a run end, the one on screen or the newest, and when the schedule has another newest run.
    The **Run** tab is status-first: a `.seg-toggle` List/Graph switch (List default) sits above `RunProgressHeader`; List renders `RunNodeTable` (task rows, plus the active run graph's `edges` for dependency ordering within a project); Graph renders `RunSwimlane` (the active run graph, tasks, project order, and per-lane collapse state).
    The switch, header and views render only when the resolved run has tasks: a schedule that has never run (the list names no run and the read of its newest past run found none), or whose first run, which the list does not name, has not ended, shows a "No runs yet." placeholder; a selected past run whose rows are still loading — or a live run whose tasks are still arriving — shows a "Loading run…" placeholder, or "Run unavailable" while the reads it waits for are failing; and a run whose tasks were read and are none (a cron fire recorded `failed` with `empty_selection` or `invalid_node_type`) shows "This run has no tasks.".
    The progress header never renders a fake "0 of 0 nodes complete / 0%" over an empty task list.
    Under its counts it shows the run's node time (`NodeTime`): the time of every attempt of every node added up, a bar of it split by system, a legend with what each system took (and, apart, the time that has no breakdown) and, once the run has completed, the run's length.
    It is an overview, so the legend leads with each system's share of the node time, and gives its time after it in grey: `warehouse 1.3% · 49s`.
    A share is a whole number from 10% on and has one decimal below that, and one above zero and below 0.1% reads `<0.1%`, never `0%` (`formatShare`).
    Its times, the node time and the run's length included, are to the second, and one under a second has one decimal, `0.4s` (`formatSeconds`).
    Nowhere else does the ui show a share: the bars of the nodes, the node's page and the Performance tab give times to the millisecond (`TimeStyle` of `stages.ts`).
    Nodes run in parallel, so the node time can be longer than the run, and a line says so; the block is absent until an attempt was dispatched.
    In both views a node's name is a link to the node's page ("Links between a run and its nodes" below).
    The **Past runs** tab lists the schedule's run history (`PastRunsPanel`).
    The **Performance** tab (`PerformanceView`, `src/client/performance/`) shows how long the schedule takes when it runs to its end, and where that time goes, from the one read `GET /api/schedules/:name/performance` (`useSchedulePerformance`).
    A `Show` select chooses the last 7, 14 or 30 runs; 14 is the default, and another choice is kept in the page's address (`runs=30`).
    The times are read when the tab opens, on another choice, and when a run the page holds starts or ends while the tab is open; they stay on screen while a newer read is under way or fails, and the page keeps them while another tab is open.
    After another choice, a line beside the select says which choice the times on screen are of (`Still shown: last 14 runs.`) until the read of the new one lands.
    The card `Node time per run` draws one bar for each time the schedule got to its end (`ScheduleRunChart`), the one whose first run is the oldest at the left: the node time split by system, and a dark line at the length on the same scale.
    A bar has no status dot, since the schedule got to its end in each; only the runs of an older run-controller have one, as said below.
    A failed run and the reruns and rebases that finished it are one bar, with their node times and their lengths added up; a failed run that nobody finished has none, and stays under Past runs.
    A run-controller of an older version answers with no `length_milliseconds` and lists each run by itself, the failed ones too: then a bar's length is the time from its run's start to its end, and the bar has the dot and the word of its run's status.
    A bar in which no node started has its line alone, and reads `no node started`.
    Above the bars stand the numbers of the bar that the pointer or the keyboard came to last and is still on, or else of the newest one with a node time: the date and the kind of its first run, how many reruns and rebases came after it (`Cron run · 2 reruns`), the node time and the length; each bar takes the focus, since its numbers stand nowhere else on the tab.
    The card `Nodes by median time` (`NodeTimesTable`) lists the nodes that count for the schedule, its own and the seeds they read, as run-controller orders them, the slowest first: the type, how many of these bars its medians are of (`5 of 14 runs`), and its median time, whole and per system.
    A median is of the bars in which an attempt of the node succeeded, each with the latest such attempt.
    A median that only some of those runs have a number for says how many, `6.400s (3 runs)`, and the median of a runtime with no breakdown stands on a line of its own, `41.000s (no breakdown, 2 runs)`.
    A node's name opens its page, whose way back leads to the tab with the same choice.
    Nothing marks a run or a node as slower than usual, nothing on the tab is about the nodes outside the schedule that its runs build, and a schedule that never got to its end shows "No complete run yet.".
    Page state (the resolved last run, the schedule's graph, the run list and what was read of each run's status and graph) is reset only when the schedule name changes; the dashboard card passes the schedule's `last_run_id` as navigation state so that arrival can skip the schedule-list lookup, and a navigation to another tab, view or filter, which changes only the query string, leaves everything loaded in place.
    Another run in the address empties the tasks and attempts until its own are read, drops the selected node and closes every project.
  - **Latest mode** (`/schedule/:name/latest`): a two-column layout — left column is a single `.detail-card.detail-graph-card` holding `ProjectRowsGraph`, the schedule's graph as project rows (catalog badge), which takes the width the right column leaves; the right column (`.detail-right-col`, 320 px) holds, while a node is selected, no past run is selected and the schedule has a last run, the `Selected node` card (`SelectedNodeCard`), then a `.detail-card` with a `.section-header` titled `Past Runs` (its count badge is the schedule's total run count) and a `Hide ›` button, followed by `PastRunsPanel`.
    The `Selected node` card's header has a `×` button that clears the selection; the card shows the node's type icon and the name its chip shows (`nodeLookOf`), `Depends on (<n>)` and `Required by (<n>)` with the focus role colours, each followed by up to 10 of those nodes in id order as buttons named as their chips are (a long name cut with an ellipsis) and titled with the full node id, then `+<n> more`, and an `Open node detail →` link with the schedule as the navigation state, which an `unknown-external` node does not get: it has no node page.
    A click on a listed node selects it, which opens its box and scrolls the graph to its chip.
    On a window 800 px wide or narrower the right column sits under the graph card, both at full width, the folded bar lies flat under the graph (40 px high, its text level), and neither the graph card nor the bar sticks while the page scrolls.
    `Hide ›` folds the right column, the card with it, into a bar (`.past-runs-bar`; on a window wider than 800 px it is 40 px wide, as tall and as sticky as the graph card, and reads `Past Runs (<n>)` vertically), and a click on the bar shows the column again; the graph keeps its focus colours meanwhile, the hidden state is held by `LatestView` alone and is gone when the page is left or reloaded, and the button that had focus hands it to the one that replaces it.
    The graph card is sized to the viewport (`height: calc(100vh - 160px)`, at least 480px, sticky), independent of the right column, and the run list is capped in height, so the graph is framed the same however many runs exist; the project rows scroll inside the card when they are larger than it.
    There is no page-tab bar in this mode — only the one panel remains, per `.claude/design-guideline/ui.md`.
  - Both modes show, after Start run in the action row (`DetailActions`), a `↺ Rerun` and a `↪ Rebase onto live release` button for the run on screen: the past run the user chose, else the latest run.
    Both are always shown; `runActions` (`detail-page-helpers.ts`) decides whether each is enabled, and a disabled one gives its reason as its hover title.
    Both act only on the latest run, once it ended `failed` or `cancelled` and no run is active: `This schedule has not run yet`, `A run is already active`, `Nothing to rerun: every node of this run succeeded` (`Nothing to rebase: …`; `this run was skipped` for a skipped run), and `A newer run has ended. Rerun only the latest run` (`Rebase only …`) for a past run a newer run came after, since a rerun of it would load its older release over what the newer run built.
    Rebase is also disabled for a run already on the live release (`This run is already on the live release`: the drift state of the run's graph, `run_promotion_seq` against `latest_promotion_seq`, is `fresh`), where it would run the same nodes as Rerun; an `unknown` drift (seq 0) leaves it enabled.
    Each dialog shows a drift strip (`source N releases behind latest`, or `source 1 release behind latest` when N is 1; N = live promotion seq minus the run's) when the latest run was created under an older promotion seq than the live one.
    - **Rerun** opens `RerunDialog` (`.dialog .dialog--wide`, titled "Rerun this run"), which names the release the rerun runs on ("On release <id>, the release this run ran on."), reads the run's tasks as it opens (`GET /api/runs/:id/tasks`, page by page through `fetchAllPages`) and lists the ones that did not succeed in a "Will run" `PreviewList` (`schema.table` and status, "of N nodes · M inherited").
      While the read is in flight a neutral strip says so; a failed read shows an error strip; `Rerun` stays disabled until the tasks are read, then posts `POST /api/runs/:id/rerun` with `{ request_id }`.
    - **Rebase onto live release** opens `RebaseDialog` (`.dialog .dialog--wide`, titled "Rebase onto live release": "Restarts this run from its failure on the live release.").
      As it opens it fetches `GET /api/runs/:id/rebase-preview` with `include_changed_upstream` and shows the preview: a "Will run" header with the number of nodes it runs, "of N nodes · M inherited", and the reasons (failed or skipped, new, changed upstream, downstream) as one line, each left out when zero.
      When the preview names changed upstream nodes, an "Include changed upstream nodes" checkbox (checked by default) and a "Changed upstream" `PreviewList` follow: each node with its project's accent dot from the page's `projectColors` (slate when the project has none), its `schema.table` id, `+N downstream` and, when it has succeeded before, `last run <duration>`; unchecked, the list says it is left out of this rebase.
      Toggling the checkbox fetches the preview again.
      While a preview loads a neutral strip says so and `Rebase` is disabled; a failed preview shows an error strip and keeps `Rebase` disabled.
      `Rebase` posts `POST /api/runs/:id/rebase` with `{ request_id, include_changed_upstream, expected_release_id }`, the release the preview named; a `409 release_moved` answer fetches the preview again and shows a warning strip ("The live release changed; review the updated selection").
    - In both dialogs any other refusal stays in the dialog as an error strip, and Escape and a click on the overlay close the dialog unless a request is being submitted.
      On success the dialog closes and the page's button reads `Reran` or `Rebased` with `.is-success` for about 3 s.
  - **The address of a schedule's page** says what the page shows, in both modes, so a link, a reload and the browser's Back button bring the same view back.
    `run=<run id>` names the run on screen; without it the page follows the newest run.
    `panel` is the open tab and `runs` the choice of the Performance tab.
    `view=graph` is the Graph; `status=failed` and `status=running` are the List's filter, and `search=<text>` is the text of its search box.
    A default (the newest run, the List, `All`, an empty search) writes nothing, and a tab, view or filter the page does not know counts as the default.
    Choosing a run keeps the tab, the view and the filter, and adds an entry to the browser's history; a view, a filter or a search replaces the entry, and a press that changes nothing adds none (`useAddressParam`).
    The router draws a new address at once (`useTransitions={false}` in `App.tsx`) instead of when React has the time, so a key press or a click meets what the one just before it changed.
    Projects and attempts opened by hand and graph lanes closed by hand are not in the address, so a way back from another page finds the projects and attempts closed and the lanes open.
  - **The run on screen** (`useShownRun`) is the run the address names, else the newest one.
    A named run stays on screen whichever run is the newest, is read every 5 s until it has ended as the newest one is, and has its status, its times and its release from its own `GET /api/runs/:id`.
    While the schedule list names no run for the schedule, which is always so for a single-node run, the newest run is the one created last among its past runs and the runs the page has shown, so an active run the address named stays the newest when an older one is chosen.
    A press on the row of such a newest run while it is on screen leaves it in the address.
    Every way back to an active one (`Return to live run`, `Current run`, a press on the row of the older run on screen) names it in the address, because neither the list nor Past runs have it, so a page opened without it would not find it.
    Rerun and Rebase stay disabled until the page knows the newest run.
    When another run is the newest, the page reads the status of that newest run every 5 s until it has ended too, for the Start run button, the `Current run` row and Past runs, and, unless continuo does not have the named run, the strip `PastRunStrip` says that a past run is on screen, with a way back to the latest.
    A named run of another schedule leads to the page of its own schedule, with the rest of the address kept.
    A dialog that is open for a run (Rerun, Rebase) closes when another run comes on screen.
    The status, the times and the graph read of a run are kept by the run's id, so the page has them at once when it comes back to the run, and an answer sent before a run's end does not overwrite the end.
    The tasks and attempts are those of the run on screen alone.
    When `GET /api/runs/:id` answers 404 or 400, the page stops reading that run, its status reads `not found`, the Run tab says `No run to show.`, and an error strip (`UnknownRunStrip`) says that continuo has no such run, with `Back to latest run`.
  - **Links between a run and its nodes**: a node's name in the Run List, the whole node box in the Run Graph, a node's name on the Performance tab and `Open node detail →` of the `Selected node` card are one component, `ScheduleNodeLink`.
    It leads to `/node/<project>.<schema>.<table>` (`nodePagePath`), with `?operation=test` or `?operation=build` when the task ran that operation, so the node's history opens on the runs that hold this one; a `run` and a `full_refresh` add nothing, because the history of `run` holds both.
    It passes the address of the schedule's page on in the navigation state, so the node page's `← Back to <schedule>` returns to the same run, tab, view and filter.
    A click on it does not reach the row beneath, so it opens no attempts; a click elsewhere on the row does.
    The status cells of a collapsed lane are no links, and the `waiting for node` pill stays a link of its own to the run that holds the node.
- **Project grouping**: the Run List (`RunNodeTable`/`NodeTableBody`) groups its rows under collapsible per-project headers — a chevron, an accent dot, the project name, its node count, and a rolled-up status pill (`failed` > `stopping` > `running` > `queued` > `dispatched` > `pending` > `skipped` > `succeeded` > `cancelled`) — defaulting to collapsed when the run spans more than one project and always expanded when it spans exactly one; filtering or searching force-expands every group so a match is never hidden inside a collapsed one.
  The chevron is a button (`RowToggle`, `Nodes of core`), and a click anywhere on the header does the same.
  A header that cannot close, that of a run's only project or any while the List is filtered or searched, has no chevron, no button and no pointer (`nodes-row--static`).
  Rows inside an expanded group are ordered by `intraProjectOrder` (dependency depth, then start time, then node id) whenever the active graph carries edges.
  The Run Graph (`RunSwimlane`) groups nodes into one horizontal lane per project instead, and lays each node's column out by dependency depth — a node's horizontal position is its depth in the run topology, so a project whose nodes span several depths appears across that many columns within its own lane; clicking a lane's label independently collapses just that lane to a strip of small status cells (`.swim-cell`) rather than full node boxes, and the lane header carries the same done/total rollup.
  A node box is coloured by its status alone — tinted fill, border and dot in the same nine statuses `RunProgressHeader` counts (succeeded, dispatched, queued, stopping, running, failed, skipped, cancelled, pending; dashed outline while pending, dashed amber while stopping, muted and struck through when skipped) — with a matching `.swim-legend` under the graph; pending is hollow wherever it is a filled shape elsewhere, in the legend key, a collapsed lane's cell and the dot and bar segment of `RunProgressHeader`, because nothing has happened yet; `RunProgressHeader` counts dispatched, queued and stopping tasks between succeeded and running, and none of them counts toward completion; the project accent colour (assigned by sorted project name in `project-helpers.ts`) appears only on the lane label's dot, since the lane already says which project a node belongs to.
  The label column is sized by `laneLabelColumnWidth` to the widest lane label (chevron, dot, project name and done/total pill, estimated from the label's font metrics, never below 104px) so the first node column never starts under a long project name.
  The Run List's expanded projects (`useProjectTree`) belong to the run view alone: the latest view's graph keeps its own open boxes and shares only the selected node.
- **Failed reads**: every read of `DetailPage` goes through `readJson` or `fetchAllPages`, both of which reject a non-2xx answer, so an error body is never taken for a run, a graph or a list, and abort a read left unanswered for 10 s, so a backend that has stopped answering counts as a failure.
  Reads can outlast the 5 s poll, so an answer that lands after a newer read settled is dropped.
  A read that fails leaves what the page already holds on screen (the status, the rows, the graph, the run list) and is made again every 5 s until one lands: the one-shot reads through `useRetriedRead`, the shown run's rows, live numbers and status, and the newest run's status beside it, through the poll of `useRunRows`, which starts even when the first read fails, and the newest past run of a schedule the schedule list names no run for, through the poll of `useNewestPastRun`.
  While any read is failing the page shows a warning strip, "Can't read the latest data from the server.
  Retrying every 5 seconds.", and a status pill with no status to show reads `unavailable`.
  A failed read of the live numbers shows the strip alone (`liveReadFailed`): the run, its status and its rows are read without it, so none of them reads `unavailable` for it, and the strip goes once the page learns that the run ended.
  While the schedule list cannot be read the last run stays unresolved, which is not a schedule that never ran.
  A status the page does not know does not disable Start run: only a status it read as active does.
  This is what a reader sees while `run-controller` is down, which every deploy causes briefly (one pod rolling with `Recreate`), and the page recovers without a reload.
- **Task attempts**: the run `DetailPage` shows (the one its address names, else the newest) has its tasks and every attempt of every task read from run-controller — `GET /api/runs/<run>/tasks` and `GET /api/runs/<run>/attempts`, each walked page by page through `fetchAllPages` — rather than derived from the run's graph.
  A run the page knows to have ended is read once; any other is read again every 5 s until it is terminal, with one more read of its tasks and attempts after the poll that first sees it terminal, and choosing another run clears the rows at once so the new run never renders over the previous run's tasks.
  Beside each of these reads but the ones of a run known to have ended, the page reads the live numbers of the run's running attempts (`GET /api/runs/<run>/live-numbers`) and puts them into the attempts (`withLiveNumbersOf`).
  No other read waits for this one, so the rows stay on time while execution-controller does not answer.
  The page keeps the last numbers of an attempt as long as run-controller tells that it goes on, and of two answers the newer (`addLiveNumbers`).
  `groupAttemptsByTask` gathers the attempts per task in attempt order (a row repeated across two page reads appears once, the later copy winning).
  In the Run List, a row's Error, Started, Completed and Logs cells read the task's highest-numbered attempt, and the Attempt column reads `attempt + 1` of `max_retries + 1` (just `attempt + 1` when the task has no retry budget).
  A task with attempts has an expander that opens a block (`AttemptsTable`) listing each attempt with the columns `#`, `Status`, `Class · reason` (the attempt's failure class and reason joined, `—` when neither is known), `Time`, `continuo`, `Kubernetes`, the node's runtime by its name (`dbt` or `Python`) and `warehouse` ("Where an attempt's time went" below) and `Log` (an "open log" link, `attemptLogHref`: to `/api/attempts/:id/logs?key=<log_s3_key>` when the attempt has one, else, once the attempt ended, to `/api/attempts/:taskId/:attempt/log`); a `dispatched` or `queued` attempt shows the pending pill, and a `stopped` attempt (stopped because its run was cancelled) a pill of its own (`attemptPillClass`).
  A task without attempts has no expander.
  A task of which an attempt ended `oom_killed` or `oom_killed_at_maximum` has a note (`MemoryNote`): how much memory its attempts had, and which setting to change, as in ``Try 1 was killed at 1 GiB. Try 2 ran with 2 GiB and used 1.3 GiB. Set `memory: 2Gi` on this node.`` or `Killed at 8 GiB, the maximum for project ml. An admin can raise it (worker.maxJobSize).`
  It stands in a row of its own under the task's row while the task's block is closed, and at the head of the block while it is open, so nobody has to open a task to see it.
  While a task goes on, it appears as soon as the memory limit of an attempt after the first kill is known; a task that has ended has it when any limit is known, also when it succeeded.
  It knows the limit alone, so it says "the maximum" of a size an admin set above the maximum too.
  The history table of a node's page shows the same note under each task it holds for.
  `memoryNote` (`src/client/attempt-stages/memory-note.ts`) writes it from the task's attempts alone; `continuo run attempts` says the same (see `components/cli.md`), and the tests of both read `cli/internal/cmd/run/testdata/memory_notes.json`.
  An expander is a button in the first cell of its row (`RowToggle`), here, on a project's header, in a node's history, in the block itself, on a line of an attempt's card and on the Remediation tab, and says what it opens (`Attempts of orders`, `Nodes of core`, `Stages of attempt 2`, `Queries of attempt 2`) and whether that is open.
  A click anywhere on the row does the same.
  Every row a page draws stays a table row, one that opens a page included, whose first cell holds a link, so a screen reader reads it cell by cell and reaches the links in it.
  A task's own status pill (`taskPillClass`) has a style for each of the nine task statuses, and any other value reads as pending; a `dispatched` task (its attempt sent, not yet accepted), a `queued` task (accepted, waiting for Job capacity; the pill's hover title reads "waiting for Job capacity") and a `stopping` task (a cancel is stopping its attempt; amber, hover title "stopping — its Job is being deleted") are listed just before the running ones (`NodesPanel` orders `failed`, `dispatched`, `queued`, `stopping`, `running`, `pending`, `skipped`, `succeeded`, `cancelled`), and `RunSwimlane` gives each a fill and border of its own.
  The Run List's Running filter and count include the stopping tasks.
  A run that is `cancelling` has an amber status pill of its own in the run header (`pill--cancelling`) and in `PastRunsPanel` (`pill-sm--cancelling`); it is not terminal, so the page keeps polling it until it reads `cancelled`, and it offers no Rerun, which needs a failed or cancelled run.
  The run header shows, beside the run's status pill, an error strip (`aria-label="run failure reason"`) reading `failed: <reason>` (`stalled`, `empty selection`, `invalid node type`) when the selected or latest run failed without a failed task (`runFailureLabel` over the run's `failure_reason`).
- **Where an attempt's time went** (`src/client/attempt-stages/`): the run page and the node page show, in milliseconds, the stages run-controller returns with each attempt (`telemetry`), each under the system that spent it: continuo (continuo lease wait, continuo wait and continuo end), Kubernetes (Kubernetes wait and Kubernetes start), the node's runtime (runtime start and runtime work) and the warehouse (warehouse time), one colour each.
  The browser adds the stages up and draws them; the only ones it works out are a running attempt's, from the start of its runtime on (`withLiveNumbers`, below).
  A stage whose name the browser does not know counts as the runtime's.
  The runtime goes by its own name, `dbt` or `Python` (`runtimeName`), and so do its stages: `dbt start`, `Python work`.
  The name comes from the node's type in the release of the run, which the run page reads from the run's own graph, never from the schedule's graph that stands in for it, and the node page from each row of its history (`node_type`).
  It is `runtime` while that type is not known, and where one word stands for several nodes: in the Run List's legend, in the run's node time and at the head of a node's history that holds both runtimes.
  In the Run List, `Time` (`TaskTime`) gives a task the time of all its attempts added up, beside a bar with one part per system, on the scale of the run's longest task, and the legend above the list (`SystemsLegend`) names the colours.
  While the newest attempt has not ended, the time reads `so far` with the stage the attempt is in (`in Kubernetes wait`, or `current stage unknown`), and a task with more than one attempt says how many the time adds up.
  In a task's block, `Time` (`AttemptTime`) is the attempt's whole time beside a bar with one part per stage, in the order they happened, on the scale of the task's longest attempt, and the columns `continuo`, `Kubernetes`, the runtime's name and `warehouse` say what each system took, `—` when the attempt did not reach it.
  An attempt's row opens and closes its Stages card (`StagesCard`): each stage with its time and a bar where it lies in the whole time, over an axis of round times, and the names of the attempt's pod and machine.
  The three stages of the runtime do not follow each other, as the queries lie inside the other two, so `runtimeOnAxis` (`runtime-on-axis.ts`) places them by the attempt's query list.
  The warehouse time has one mark for each query at the moment it waited, and queries that waited at the same time are one mark.
  The runtime's start is drawn from the start of the main container to the start of the node's code, and its work from there to the runtime's exit, each with a hole where a query waited, so the bars of each stage add up to its time.
  When every query is known, the start of the code is worked out from the runtime's start and the queries sent in it, which the pod measured by one clock, and `code_started_at` only says when in the last of them, if that one still waited then; otherwise it is `code_started_at`, no sooner than the runtime's start allows, no later than all of the warehouse time after it and on the right side of every listed query, because that moment and the start of the main container can come from messages of the pod with different clock offsets.
  The card reads the query list when it opens, one request for each open card, and shows the times at once and these three bars when the answer is there (`useAttemptQueries`); it asks nothing of an attempt that sent no query.
  A query can be missing from the list, because the attempt sent more than the list holds or was killed while one waited: then fewer are listed than were sent, or they waited more than 5 ms less than the warehouse time, and when the length of that time is unknown nobody can tell.
  In each of these cases the time outside the marks has the look of time with no breakdown and reads `dbt and warehouse`, in the runtime's start and work, in the card's legend and in the query list.
  Without a list, because it was deleted, lost or could not be read, the warehouse time has its time and no bar, and the runtime's start and work are drawn without holes.
  When the code did start and the pod did not tell when, without a list or with one that may lack queries, nobody knows where the runtime's start ended, and its start and its work have their times and no bars.
  A stage of the runtime of unknown length keeps its hollow bar, as when nobody saw the end of the attempt.
  Once an attempt that got to its runtime has ended, the card also says the CPU time its main container used and its memory peak in MiB, or `not measured`.
  Behind the memory peak stands the memory limit of that attempt's Job, `memory peak 217.0 MiB of 1 GiB` (`formatMemoryLimit`), also while the attempt runs; an attempt whose limit nobody told, or whose limit a server of an earlier version leaves out of its answer, shows the peak alone, and a peak that was not measured has no limit behind it.
  The median of the node's memory peaks has no limit, as each run can have had another one.
  While an attempt runs, both pages show its live numbers, which its pod tells about every second (`live-numbers.ts`): the node's page as they come, over the live output's socket, and the run's page every 5 s, with one read for all the attempts of the run ("Task attempts" above).
  run-controller returns one stage for all of the runtime's time until the attempt has ended, and on both pages the stages the pod tells take its place (`withLiveNumbers`), in the attempt itself, so that its card, its row, its task's row, the legend and the run's node time all say the same.
  The warehouse time is listed from the first query on and the runtime's work from the start of the node's code, however short they are.
  A pod that tells no split, such as one that runs dbt v2, says which stage it is in but not for how long, so the page shows the stages of run-controller's last answer, with the runtime as one stage.
  The card of such an attempt has a line of its own: the memory its main container uses now, its memory peak so far (with the memory limit) and its CPU time so far, each `not measured` when nobody measured it, when execution-controller took these numbers, and the query that has waited longest, by its number and its kind, with how long it has waited.
  When the numbers stay away for more than 10 s (`LATE_MS`), the time since the last ones is a part of its own, `dbt (no breakdown yet)`; less than that is no sign of it, since a page asks run-controller at least every 5 s, and has new numbers at least as often.
  Once run-controller tells that the runtime is over, such a shorter time counts as the stage the pod was in, so that no time is left out, and the card names no query that runs, also when the last numbers named one.
  Once a pod that tells its split says that the runtime exited, the time since then is the attempt's continuo end.
  The node's page reads the node's history, which holds what run-controller tells, every 5 s while a row has not ended or the last read failed (`useNodeHistory`).
  The live output can be ahead of it (`aheadOfHistory`): the pod tells its numbers while in the history the attempt has not got to its runtime, the pod tells that the runtime exited while there the runtime goes on, or the attempt has ended while there it runs.
  The page then reads the history at once and again every second until the history has caught up, so about a second after the live output told it the card shows the stage the attempt is in, also of a pod that tells no split, and an attempt that has ended leaves the card for its row in the history.
  When the history has not caught up after 10 s the page goes back to a read every 5 s, until the live output tells that the attempt has got further.
  What changes every second moves nothing else on the page: each number of the card's own line stands in a place with room for its longest text, the query's also while none waits, and the stage an attempt is in stands last beside its time, in a place of one width for every stage.
  Where the block that holds the card and the live output (`.live-attempt`) has 780px or less, such as on a phone, the bar of each stage stands under its name and its time, and the median under the time (a CSS container query).
  When the attempt sent at least one query, the card's line of the warehouse time says how many it sent, the runtime's own included, and opens and closes the query list beneath it (`QueryList`).
  The list shows what the card read (`GET /api/attempts/:taskId/:attempt/queries`): the queries added up per kind, the kind that took longest first, and beside them the queries one by one, slowest first or in the order they were sent, each with its number, its kind, when it was sent, counted from the start of the attempt as the card's axis is, how long it took and its rows, its table when the runtime named one, and a mark when it failed.
  A column draws each query where it lies between the first query sent and the last answer (`QuerySteps.tsx`), under round times of the card's axis: first the time before it in which no query waited, in the runtime's colour, and then the query, so that the queries in the order they were sent make a staircase.
  A dashed line through the rows, `model starts`, stands where the node's code started, and is not there when it never did or did outside the time the column draws.
  Each part says what it is and how long it took on hover and to a screen reader, `dbt 661ms` and `INSERT 42ms`.
  When nobody knows where the runtime starts on the axis, because stages before and after that moment are unknown, the list has no such column and reads `—` under `Sent at`.
  When the attempt sent more queries than the list holds, a line says so: `300 of 312 queries shown: the slowest`.
  While an attempt runs, its card counts, draws and lists the queries that ended so far, as its pod tells them, and draws the one that waits now up to now: the browser reads no query list, and the list says that a query is listed once it has ended.
  When continuo no longer has the list, or never got it, a sentence stands in its place that says which, and the numbers per kind stay.
  A read of the list that fails, or that has no answer after 10 s, leaves an error strip in the list, `Could not read the queries of this attempt. Close the list and open it again to retry.`
  Unlike the page's own reads it is not made again every 5 s, but when the person opens the list or the card again, or comes back to the card from another view.
  No page shows the text of a query, which continuo never keeps.
  The newest attempt's card is open when the block opens, and every query list closed, but the one of the card above the live output, which is open (`useLiveQueryList`); from then on only a person opens or closes a row, a card or a list.
  Neither a poll nor anything that hides the task for a while does, such as a filter, a closed project group, the run page's Graph view or another tab, because `RunView` and `NodeDetailPage` keep what is open (`useOpenAttempts`), each query list that was read, also of a list that is closed, and the order the person chose for an open one.
  What a person did to the list above the live output holds for that attempt alone, also when the page watched another attempt in between: closed or open, it keeps the order they chose, and a list they did nothing to is open, the slowest first.
  Only a task's first attempt can have a continuo lease wait: when it has one, the card of a later attempt says `first attempt only` in its place.
  Time nobody told never looks like no time.
  The stage `runtime` stands in the place of runtime start, warehouse time and runtime work when run-controller returns no split.
  It holds the warehouse's time too, so its part of a bar has a look of its own: a lighter green with an outline.
  Once the attempt has ended it reads `dbt (no breakdown)` wherever its time stands, known or not (`stageName`): nobody told how long the three took.
  While the attempt goes on and the page has no split of it, because no live numbers came or they tell none, it reads `dbt (no breakdown yet)`, also when the runtime has exited, since run-controller gets the split with the attempt's end.
  In the columns, the runtime's says that time with its mark, and the warehouse's says the mark alone, or after the time of the attempts that have a split (`35.600s + no breakdown`).
  A bar that adds up attempts, and the legend with times under the run's node time, say the same of the warehouse and give the time without a split a part of its own.
  In such a bar and in every legend that part stands in the runtime's place when it is all there is of the runtime, and otherwise after the warehouse, so that the colours of Kubernetes and the warehouse are never side by side (`splitParts`).
  Where the time of several attempts is added up, the mark is `no breakdown yet` only while each of those without a split goes on.
  A stage of unknown length reads `unknown`, never `0ms`, and is hollow in a bar; on the card its hollow bar covers the stretch of time it lies in, and a note says how long the unknown stages took together.
  A continuo lease wait nobody recorded is `unknown` too.
  The whole time leaves it out, as it leaves out what came after the last moment known of an attempt whose end nobody recorded; such a whole time reads `+ unknown` (`wholeIncomplete`).
  An attempt with no `telemetry` shows `—` and has no card.
  On the node's page a card also says the median of the node's last 10 succeeded runs beside each number: in a column beside the time of each stage, beside the whole time, and behind the CPU time and the memory peak, or behind the name of the machine while the attempt runs (`medians.ts`, over the `medians` run-controller returns with the history).
  A median that only some of those runs have a number for says how many, `6.100s (3 runs)`.
  Such a card's legend has a line of its own under the head, so in a card with room for the longest legend, about 590px, nothing moves when a name in it gets longer, such as `dbt (no breakdown yet)`.
  Where no run has the number, the column and the whole time read `—`, and nothing stands behind the CPU time and the memory peak.
  A node none of whose runs succeeded has no medians on its cards.
  The run page shows none.
  Nothing marks an attempt or a node as slower than usual, neither a chip, an alert nor a colour: a person reads the numbers and judges.
  A table that needs more width than its window has scrolls sideways in a box of its own.
- **Waiting for a node's lease**: a pending task that waits for another run to finish writing its node shows a `LeaseWaitPill` (the text "waiting for node", class `.pill-sm--waiting`, a dashed neutral pill) beside its pending pill in the Run List (`NodeTableBody`) and on the top border of its node box in the Run Graph (`RunSwimlane`, `.swim-wait`).
  While a run holds the node the pill is a link to `/run/<holder run id>` (`runPagePath`), and a click on it does not select the row or node beneath; while no run holds it (the grant is on its way) it is plain text.
  Its hover title (`leaseWaitTitle`) names the holder run (the first 8 characters of its id) and when the wait began.
- `RunRedirect` (route `/run/:id`): opens a run addressed by its id alone.
  It reads `GET /api/runs/:id`, replaces itself with `/schedule/<schedule_name>?run=<run id>`, which keeps that run on screen whichever run is the newest, and shows an error strip when the run cannot be read or names no schedule.
- `ProjectRowsGraph`: the latest-mode graph card's view, a schedule's graph as **project boxes** in **project rows**.
  It is the only view that draws an `unknown-external` node, and the run view (`RunSwimlane`, `RunNodeTable`) does not use it.
  - **Grouping** (`graph-boxes.ts`, `buildBoxes(nodes, edges, groupOf)`, a pure function that speaks of a group, not a project): the view passes `groupOf` = the node's project (the first part of its id), and null for a node whose `node_type` has the runtime `external` (`isExternalNodeType`, only `unknown-external`), which is never boxed.
    Each node gets a switch count: over a topological order of the nodes (Kahn's algorithm, the ready node with the smallest id first, from a binary heap), a node nothing feeds has 0, an edge from a node of the same group keeps the count, one from another group adds 1, an edge from or to a node with no group adds nothing, and a node reached by several chains takes the highest count.
    Late placement then walks the order backward: a grouped node at 0 (one no other group feeds, directly or through other nodes) with readers moves to the last place before them, taking a same-group reader's count or another group's reader's count minus 1, the lowest over its readers.
    A box is every node of one group with one count, with the id `<group>@<switch count>`.
    The merge rule then joins a box whose every outgoing edge goes to one box of its own group into that box, which keeps its count, until no box qualifies: a worklist of the boxes that qualify, where a merge re-points the boxes that fed the merged box and only those can start to qualify.
    The result does not depend on which qualifying box merges first (`pickMerge`, which a property test sets at random).
    Every edge between two boxes goes to a box with a higher count, so the boxes have no cycle; a topology with a cycle of nodes is never promoted, and the function does not handle one.
    The result (boxes sorted by count then group, each node's box, and the deduplicated edges between boxes and unboxed nodes) never depends on the order of the input.
    A dormant node and a seed of another schedule go into their project's box.
    On dev's `daily` (promotion 14) it gives 13 boxes in 7 rows and 5 columns.
  - **Layout** (`project-rows-layout.ts`, `layoutProjectRows`, pure, fixed sizes in `ROWS_SIZES`, nothing measured from the page): one row per group, ordered by its lowest switch count then by name, after a first `read from outside` row that holds the unboxed nodes as chips in the first column when there are any, in which case the first column starts after a gutter right of the label column, 36 px (`ROWS_SIZES.gutterMinWidth`) for up to three unboxed nodes and 4 px wider for each one more; one column per switch count, every second one banded; a closed box (fixed width) in its group's row and its count's column, vertically centred; an open box in the same cell, its column widened and its row grown to fit, its nodes as chips in columns by their depth inside the box (the longest chain of edges inside the box that leads to the node), each column in the box's order and centred.
    Arrows are cubic curves from the right side of their start to the left side of their end, or, when the two ends have no room side by side, from the bottom of the upper end to the top of the lower; an arrow from a `read from outside` chip to an end with no room side by side (a closed box of the first column, or a chip in the first column inside an open box there) instead leaves the chip's left side at its middle, runs left into the chip's own lane of the gutter (the top chip's 8 px right of the label column, each next one 4 px further right, so no chip's arrow crosses another chip's lane on its way in), down the lane, with tight corners (a radius of half the lane gap), so it runs level again before it crosses the next lane, and right into the end's left side at its middle, so the arrows of one chip share its lane and branch off at their ends, arrows of two chips share no lane (they cross straight, and run together only into an end both feed), each end gets its own arrowhead and no arrow passes behind a node; an arrow ends at a chip, or at a closed box when its node is inside one, and two edges with the same visible ends give one arrow: an arrow between two closed ends is an edge of `buildBoxes`'s box graph, and one with an end inside an open box is drawn from its node edges.
    The outside row and the row of a project named `outside` stay apart, since a row is told by its group (null for the outside row).
  - **Rendering**: a label column (`.rows-labels`, sticky at the left edge of the scroll area, so the row names stay while the rows scroll sideways, with the scroll area's `scroll-padding-left` set to its width so keyboard focus scrolls a box clear of it; as wide as its longest name up to `ROWS_SIZES.labelMaxWidth`, 200 px, a longer name cut with an ellipsis and titled with its full text) with each row's project accent dot and name (`.rows-label`); arrows in one SVG layer under the boxes and chips (`.rows-arrow`); a closed box (`button.rows-box`, left border in the project's accent) shows `<n> nodes` (`1 node`), the table names of its first two nodes in the order the work runs and `+<n> more`, no project name and no node type icon, with a hover title of up to 10 table names in id order (a dormant node's followed by `(dormant)`) and `and <n> more`; an open box (`.rows-open`) shows `<n> nodes` and `close ▴` in a header that closes it on a click.
    A box's toggle that had focus when it opened or closed hands the focus to the box's other toggle once it is drawn.
    A graph whose nodes all fall into one box shows that box open with no close control, and then no box counts as open.
  - **Node chips** (`.rows-chip`): the node's name, titled with its full text, is a button that selects the node and, pressed again, clears the selection, and a click anywhere else on the chip does the same.
    A dormant node's ▶ is a second button beside that one, neither inside the other, so a screen reader finds both.
    `nodeLookOf` (`node-look.ts`) decides every node's look in one place, from `NODE_TYPE_LOOKS`, one entry per node type of the generated vocabulary (a test fails a node type without one): a node continuo builds is white with its node-family icon (`NodeTypeIcon`: the dbt mark for `dbt-*`, the Python logo for `python-node` and `python-api`, the Python logo with a table badge for `python-csv`; an empty or unknown type renders none), its table name (everything after the id's project and schema, read by `parseNodeId`, so a versioned dbt model shows `<name>.v<version>`) and that name as its hover title.
    A hover title that says more than the name (an `unknown-external` or a dormant node's) is also the description of the name's button (`aria-description`).
    An `unknown-external` node is grey (fill `#e2e8f0`, border `#94a3b8`), with no icon, labelled `schema.table` (the only way to tell two such tables with the same name apart), carries a white `external` tag on its top border and the hover title `A table continuo reads and does not build. continuo does not know who builds it.`; clicking it highlights the nodes it feeds and opens no page.
    A dormant node (`dormant` true on the graph read: a node continuo builds that belongs to no schedule) keeps its kind's icon and label, is light grey (fill `#f1f5f9`, border `#94a3b8`, text `#475569`), carries a `dormant` tag, the hover title `No schedule tag: you run it by hand.` followed by its last run (`Last run 3h ago.`, or `Last run: never.`), and a ▶ (`DormantRunButton`, `.btn .btn--secondary .btn--icon`) that starts a run of that node alone from the live release (`POST /api/nodes/:project/:schema/:table/run`, through `useSingleNodeRun`, which the node page shares, so a retry sends the same request id until the server has answered; `DetailPage` holds each dormant node's id in a `RequestIdHolder` (`request-id.ts`, the take and renew rules of `useActionRequestId` outside a component), by node id, above the schedule boundary like the Start run id, so it survives the ▶ being unmounted with a closed box or with the view while a past run loads); a press does not select the node, and a run that does not start shows `Could not run <table>: <message>` in an error strip (`role="alert"`) above the graph, which the next press clears.
    The view sets a chip's look colours inline as the custom properties `--chip-fill`, `--chip-border` and `--chip-text`, which `.rows-chip` paints with.
    Every border is solid.
    A chip carries no project accent.
  - **Focus roles**: the selected node, its direct upstream nodes ("depends on") and its direct downstream nodes ("required by") override a chip's fill and border with a class (`.rows-chip--selected`, `--upstream`, `--downstream`), and every other chip is dimmed (`--dim`).
    A closed box holding a direct upstream node reads "depends on" (`.rows-box--upstream`), one holding a direct downstream node "required by" (`.rows-box--downstream`), one holding both "depends on", and every other closed box is dimmed; an arrow into the selected node takes the "depends on" colour, one out of it "required by", every other arrow is dimmed.
    The `Selected node` card (in `LatestView`) counts and lists nodes, not boxes.
  - **Open boxes**: the view holds its own set of open boxes, every box starting closed.
    They survive the 5 s poll; a box id that no longer exists drops out.
    The selected node's box opens (also for a selection made before the view mounted, which mounting never clears), and closing it unselects the node.
    A search (on the node id, first match in id order, on every keystroke) opens the match's box, selects it and scrolls the view's own scroll area, never the page, to centre the chip in the part of the area right of the sticky label column, at the position the layout gives (one `scrollTo` for both axes, smooth unless the reader asks for reduced motion); no match clears the selection, and a search box emptied or left with only spaces ends the search, dropping the selection the search made unless another selection (a chip click, a node listed in the `Selected node` card) was made since.
    The view remembers the box the current search opened, one that was closed before the search, and closes it once the match leaves it: the next keystroke matches a node in another box or in no box, matches no node, or ends the search.
    A box the user opens, closes or clicks a chip in is theirs from then on and stays open like any box they opened.
    The view keeps the id of the box the search opened while a poll takes that box away, so the box, once a poll brings it back, still closes when the match leaves it.
    A selection the view did not make itself with a chip click or a search, such as a click on a node listed in the `Selected node` card, opens the node's box and scrolls the view to its chip the same way; a chip click scrolls nothing, since the chip is on screen.
    `Reset layout` shows once a box is open; it closes every box, unselects a boxed selected node and scrolls the view back to its start, and focus a keyboard press left on it moves to the search box (a click or tap leaves focus alone, so no phone keyboard opens).
    Nothing is dragged or zoomed and there is no minimap: the view scrolls inside its card.
- `PastRunsPanel`: lists one page of historical runs from `run-controller.ListRuns` (10 per page, `RUNS_PAGE_SIZE` in `DetailPage`).
  When the schedule has more runs than fit a page, a pager below the list shows `Newer` / `Older` buttons and the range (`11–20 of 50`); moving to another page refetches with the new `offset`.
  A press on a run puts it in the page's address (`run`), and one on `Current run` or on the run on screen takes it out, so the page follows the newest run.
  On a schedule the schedule list names no run for, an active newest run is put in the address instead, and a newest run that is on screen stays in it ("The run on screen").
  `DetailPage` keeps what the row said of the run, so the header describes the run at once, and it reads the status only of a run that has not ended.
  The pager is absent when the parent passes no paging props.
- `LiveOutputPanel` (`src/client/live-output/`): the live output of one attempt, over `/ws/attempt-output` (`useAttemptOutput`).
  `LiveOutput` holds what the viewer took: each container's text in the order the containers appeared, decoded per container so a character two chunks split is joined, with every terminal control sequence (ECMA-48 CSI: `ESC [`, parameter bytes, intermediate bytes and a final byte, such as dbt's colour codes `ESC [ 0 m` and `ESC [ 32 m`) dropped and one a chunk ends inside held back until the next chunk completes it (a sequence longer than 128 characters is no colour code and shows as text, whole or split alike; a gap drops a held one with the bytes it lost, and one the output ends inside is never shown), how each ended, the attempt's newest live numbers with its newest query list, its acceptance, its worker's connection and its end, and the cursor of the last entry; a chunk past the position the viewer expects adds the line `… output cut …` (the buffer no longer held the bytes between), bytes it holds already are dropped, and a container's text keeps, of a longer text, the newest whole lines that fit in a million characters (the last million characters when no line starts among them, as in a longer line), marking the start as cut: what it keeps depends on the text alone, so two viewers that took the same bytes in different chunks keep the same text.
  A socket that closes before the attempt ended is opened again after 1 second, doubling to 15, with `after` set to the last cursor, so the viewer neither misses nor repeats output; after a `not_found` it asks again every 2 seconds and shows "Waiting for the attempt to start…"; after `invalid` or the attempt's end it opens none.
  The panel heads with **Live output**, when the worker accepted the attempt and the attempt's end pill; while the worker's connection is down, a warning strip says `Connection to worker <id> down since <time>`; each container shows its name, when it started and a pill (`running`, `exit 0`, or `exit <n> · <reason>`), then its text in a `.log-block` that keeps the newest line in view while the reader has not scrolled up.
  The panel shows no live numbers itself: it gives each new ones, and that the attempt has ended, with the attempt they are of, to the page that asks for them (`onNews`), as the node's page does.
- `NodeDetailPage`: per-node detail page; fetches recent run history via `GET /api/nodes/:project/:schema/:table/runs`, again every 5 s while a row has not ended or the last read failed, and every second while the live output of the attempt it watches is ahead of the history ("Where an attempt's time went" above), and node metadata via `GET /api/nodes/:project/:schema/:table/meta`; the header shows the node's family icon and its exact `node_type` in a neutral inline chip, and a `python-csv` node with a known `source_uri` adds a monospace `source: <uri>` line under the title (omitted whenever the URI is unknown, and on every other node type); a second neutral chip shows the timeout the node's tasks get, read from the catalog row `GET /api/nodes?project=<project>&search=<table>&operation=run` (the schema is matched client-side among the rows returned): `task timeout 8 h · declared` (whole hours when the timeout is a multiple of an hour, otherwise minutes) when the live release declares it, `task timeout 24 h · install default` when the node's tasks get the install default (`timeout_declared` false), and no chip when the node has no catalog row (the live release does not hold it) or the fetch fails; a dormant node gets a neutral `dormant` chip right after its type chip, titled with the dormant tooltip and read from the same catalog row, and keeps its run controls; each history row shows its task status pill (a `queued` pill titled "waiting for Job capacity") and, when the row's latest attempt failed, its failure class and reason joined by `·` under it; shows, above the history table, the attempt the page watches (`WatchedAttempt`): its Stages card with its live numbers while it runs, and beneath the card its `LiveOutputPanel`; it is the current attempt of the newest task whose attempt runs (`watchedRun`), since a newer task can wait for its turn to write the node, and when none runs the one of the newest task, until that task has ended; exposes an Operation `<select>` (Run / Test / Build, plus Full refresh for `dbt-model` and `dbt-seed` nodes only; the query parameter `operation` holds the one chosen, and Run, the default, writes nothing to the URL; a pick replaces the page's entry in the browser's history, so Back never steps through the picks, and Back to an entry shows the operation that entry holds) alongside a "Start run" control that opens `RunSourcePickerDialog` to select between latest metadata and a pinned source run.
  A poll starts no read of the history while another one is under way, so a slow answer still shows, and it gives up a read that has had no answer for 10 s.
  The page polls only a history it holds or one whose last read failed, so the first read of a history has no such limit.
  A change of the node or the operation, and a run started from the page, read the history at once and give up the read under way.
  A read that fails keeps the rows the page holds of the same history, and a change of the node or the operation whose read fails shows none.
  The history table has one row per task, the newest run first, with the columns `Run created`, `Kind`, `Status`, `Attempt`, `Time`, `continuo`, `Kubernetes`, the runtime's name, `warehouse`, `Image tag` and `Logs`; the time and what each system took add up every attempt of the task, on the scale of the history's longest task ("Where an attempt's time went" above).
  The date of a row (`Run created`) is a link to its run (`/run/<run id>`), with the run's schedule in grey under it, and a click on it does not open the row.
  Under the schedule stands the row's `plan_reason` when it has one (`.task-reason`, as in the Run List), such as `rebuild: dropped by the run of analytics.demo_orders_csv` for a view that a run of another schedule built again; it wraps, so it makes the table no wider.
  The row of a task with an attempt opens the block of attempts the Run List has, without the live output, which the page shows above the table; the row and the block of the attempt the page watches show its live numbers too.
  In this table and in the one of a schedule's Performance tab (`.times-table`), a time breaks before its marks `(no breakdown)` and `+ unknown`, and the cells have 8 px at their sides.
  `Image tag` shows the tag of an image reference alone, with the whole reference as its title (`tagOfImage`; a tag alone and a reference without one show as they are), so that `Logs` is in sight in a window of 1,440 px with the assistant open.
  Above the table a chart (`RunChart`, drawn by `RunBars` as the chart of a schedule's Performance tab is) draws how long each run of the table took: one bar per run, the oldest at the left, split by system as the row's bar is and on one scale from 0, whose round times stand left of the bars, with a dot in the colour of the task's status under each bar and the day or the time of some runs under the dots.
  A run whose task was never dispatched has a dot and no bar, and the words above the bars say why: `never started`, `not started yet`, or `inherited from an earlier run` for a rerun or a rebase that took over the node's success.
  A history in which no run has a bar has no chart.
  A dashed line across the bars is the median whole time of the last 10 succeeded runs, with its name and its number at its end.
  Over the bars stand when one run was created, its kind, its status, its time and what each system took: the run the pointer is on, or else the newest one that started.
  The bars take no focus, since the table holds the same numbers.
  In the section's header one line gives the history's statistics: `<n>% succeeded · median <time> (last 10 succeeded runs) · p95 <time> · last <time> ago`.
  The median is the one of the whole time run-controller returns, and `(9 of the last 10 succeeded runs)` says when some of those runs have no known whole time.
  The browser works out the rest from the rows it holds, at most 50: the share that succeeded (`computeNodeStats`) and the p95 of the whole times of the attempts that succeeded, without those that read `+ unknown` (`p95WholeTime`).
  The Nodes tab's median and p95 come from `ListNodes` and are of the main container's time alone, so they are shorter.
  With Full refresh selected, both the latest action and "Run on an older release…" open `FullRefreshConfirmDialog` first — it warns that the table is dropped and rebuilt from scratch and, for a model, that on Postgres dependent views are dropped until their models run again, or, for a seed, that the continuo views that read it are rebuilt in the same run, and lists the latest task's `blocking_objects` to tick; it focuses Cancel, and only on confirm POSTs `operation: "full_refresh"` (plus `source_run_id` on the snapshot path and `acknowledged_dependents` when objects were ticked); cancelling sends nothing.
  While Full refresh is selected the history panel shows the `run` dimension, and history rows whose `operation` is `full_refresh` carry a muted "Full refresh" badge next to their status.
  For a node `/meta` reports `inactive`, every latest-mode action is disabled whatever the operation (the latest path needs an active table), and one info strip points to "Run on an older release…", which stays enabled; the latest-test "no tests" strip is not shown for such a node.
  Until `/meta` resolves the node type, a Full refresh selection arriving through the address keeps both action buttons disabled; once the type is known to be anything but `dbt-model`/`dbt-seed`, the page shows Run and acts as Run.
  With Test selected on a node whose latest version has no tests (`/meta` reports `test_count` 0, or `test_count_known` false), the latest action is disabled and an info strip says why; "Run on an older release…" stays enabled.
  Whole-topology concerns don't apply here — the gate is per-node only.
  Under the header the page has two tabs (`Tabs`, variant `page`, query parameter `tab`): `History` (the default, which writes nothing to the URL, with the run count) holds the node history described above, and `Data contract` (`?tab=data-contract`) renders `NodeDataContractPanel`; switching tabs keeps the page's navigation state, so a `Back to <schedule>` link survives it, and the two sentences of the header's stats text that describe the history show only on the History tab.
  `NodeDataContractPanel` reads `GET /api/nodes/:project/:schema/:table/data-contract` and shows `Reading the data contract…`, a failure line (`Could not read this node's data contract. Reload the page to try again.`), or `This node has no data contract. A dbt test and an unknown-external table have none.` for a node with neither a contract nor a history.
  Otherwise it shows the `Current data contract` card (`Version <n> · release <release, linked to its release page> · <promotion time>` above the published YAML in a flush, scrolling `.log-block.contract-yaml`), or the strip `This node has no current data contract.` for a retired node that kept its history; then `Version history`, a table of every version newest first (version, promotion time, release, a `current` pill and, for a revert, `same as version <n>`); and, with two versions or more, `Compare versions`, two version pickers whose pair it diffs through `GET …/data-contract/diff`, listing each changed path with its before and after value, or `Version <a> and version <b> have the same data contract.` An answer is shown only beside the pair it was asked for.
- **Seed reloads**: `kindLabel` names each run kind: `Cron run`, `Manual run`, `Rerun`, `Rebase`, `Single-node run` and `Promote-seed run`.
  In the Run List each task's name carries a muted `Full refresh` pill when its operation is `full_refresh`, and its `plan_reason` on a line below (`.task-reason`); an attempt whose dependents check found objects outside the run, or whose drop of the acknowledged objects after a late-binding load failed for some of them, gets a row under it listing the outside objects (`schema.name (kind, owner …)`) and, as "not dropped", each object the drop could not remove with its error (`DependentsCheckFindings`).
  In a task's block of attempts on the run page (`AttemptsTable`), an attempt that is `dispatched`, `queued` or `running` gets a row under it with its `LiveOutputPanel`, so a viewer opens the socket only for a node they expanded.
  In the Run Graph a node's title adds its task's plan reason.
  The run header links to the release of the run the page shows (`RunProgressHeader`), from that run's own `release_id`; a run that names no release shows no link.
  On the release page (`ReleaseDetailPage`) each seed reload notice is one warning strip (`SeedReloadNotices`): the column change or `reloads new rows`, the load's reason, the views the run rebuilds, the nodes that refresh on their own schedule (a dormant one reads `<node> (<materialized>) is dormant: it refreshes only when run by hand.`), the objects outside continuo that read the seed, the prediction (`stops`, on every warehouse, says the reload will stop before the load and names the two ways forward, `refused` names its reason), `unvalidated`, and "The warehouse was not checked." once the seed-build stage has finished without a check; a notice is read defensively, so a malformed one counts its missing lists as empty.
  The release page and the page of a fix's release check show every release check warning in one warning strip (`ReleaseWarnings`): a line with their number that says they do not stop the release, then each node with its sentence, in a list that scrolls inside the strip once it is long; a check with none shows no strip.
  A promoted release also lists the promote-seed runs its promotion started (`ReleaseRunsPanel`, `GET /api/runs?release_id=<id>&kind=promote_seed`, each linking to `/run/<id>`), read again every 5 s while a run is active and, while the list is empty, for up to 6 reads in all.
  On `NodeDetailPage` a node with an open outage shows "Missing in production since …" (error strip) or "Stale since …" (warning strip), and names the seed or the Python node whose table was created again.
- `FullRefreshConfirmDialog`: confirms a single-node full refresh.
  As it opens it reads the plan of the run through `GET /api/nodes/:project/:schema/:table/run-preview?operation=full_refresh` (with `source_run_id` when the operator picked an older release) and shows it as an ordered list labelled "What this full refresh does", built by `planSteps` (`src/client/full-refresh-plan.ts`): for a seed, "Check what reads <schema>.<table>." when its load runs a dependents check, "Drop the table and load the CSV into a new one." (when `replaces_seed_table` says the seed load macro keeps the table, on Trino: "Replace the table with the CSV's rows in one commit, never dropping it."; with "This seed sets +full_refresh: false.
  Your full refresh overrides it for this run only." under it when the task overrides the setting), "Rebuild <n> continuo views: …" with "They are missing until their rebuild ends."
  (`schema_bound`) or "may be stale" (`late_binding`), and one line per node that refreshes on its own schedule ("refreshes only when run by hand" for a dormant one); for a model, "Drop <schema>.<table> and build it again from scratch.
  Only this node runs." with "Views that select from it may be missing or stale until their own models run again."; for a refused run, "This full refresh would be refused: <message>".
  While the plan loads, or when it cannot be read, the dialog shows a short summary (for a model it adds "Views that select from it may be missing or stale until their own models run again.") and, for a failed read, "continuo could not read the plan of this full refresh.
  You can still confirm it.".
  Full refresh is disabled while the plan loads; the read gives up after 10 s (`PLAN_READ_LIMIT_MS`, an aborted fetch), so a slow or failed read never blocks the confirmation, and a refusal leaves it enabled because the plan can be stale.
  When the node's latest task carries `blocking_objects`, the dialog lists each as a checkbox ("Reads this seed.
  Tick it to let the load drop it.") and sends the ticked ones as `acknowledged_dependents`.
- `RunSourcePickerDialog`: modal for choosing `metadata_source` (`latest` or `release_of_run`) before calling `POST /api/nodes/:project/:schema/:table/run` with the page's selected `operation` (for Full refresh, the pick opens `FullRefreshConfirmDialog` before anything is sent)
- `WorkersPage` (route `/workers`, opened by the **Workers** button in the dashboard header, since the dashboard keeps five tabs): reads `GET /api/workers` on load and every 10 s and shows one card per worker (`worker-helpers.ts` words each line): the worker id and tenant with a Connected or Disconnected pill; `Connected since <time> · from <address>`, `Disconnected since <time>` (with `· last from <address>`), or `No working connection · lease last renewed <time>` when the instance that held the connection stopped renewing it; the version (`not a release build` when empty); the clock offset (`<n> s ahead of continuo`, `<n> s behind continuo`, `in step with continuo` under 0.05 s, `not reported yet`); and the instance holding the connection.
  A connected worker carries a Ready, Paused (its customer paused it: the failed check is `pause`) or Not ready pill; a worker that takes no work shows a warning strip naming the check and its problem (`Takes no work: check Warehouse logins failed: …`), a paused one a strip saying it takes no new work while the Jobs already running finish (`Takes no new work: paused by the customer (…)`), one whose start-up check failed again while it takes work a strip saying it still takes work, and one whose check `node_telemetry` failed while it takes work a strip naming the problem and saying that every Job runs as before (`Check Node telemetry failed: …`).
  A table lists each check (`checkLabel` words it: Pause switch, Kubernetes permissions, Images, Warehouse logins, Namespace quota, Job network policy, Customer bucket, File folder, Policy file, Maximum Job size, Clock) with its state (`Passed`, `Failed`, `Running`, `Not run yet`, or `Off` for a check the worker's settings switch off), when it last ran (`watched` for the pause switch, the policy file, the maximum Job size and the clock, `never` before a run and for a check that is off) and its problem, the reason for a check that is off, cut to one line with a `more` toggle.
  A check that is off is no failed check: the strip of a worker that takes work names none.
  The `↻ Run checks again` button posts `POST /api/workers/:tenant/:worker/checks` (`Asking…`, then `Asked` for 3 s); a refusal, such as a viewer's 403, shows as an error strip below it.
  A disconnected worker's card has a red rail, a clock offset over 10 s either way and any takeover show as warning strips, and a failed read shows as an error strip; an empty list says `No worker has connected yet.`
- `RemediationPage`: the Remediation tab surface.
  Lists all fixes from `/api/remediation/fixes`, grouped by (release, round) as described under the Remediation tab above; each try row is expandable to a detail card showing diff, rationale, confidence, `source_resolved`, and origin (release + the nodes the try resolves).
  `operator` users see an active **Create PR** button (disabled with tooltip when `source_resolved=false`); `viewer` users see the surface read-only.
  A fix's pull requests are read via `fixPullRequests`/`fixPrProjects` (`release-helpers.ts`): `FixDTO.pull_requests` holds one entry per owning-project group when the fix is split, falling back to a single entry synthesized from the singular `pr_url`/`pr_state`/… fields (which the server still mirrors from `pull_requests[0]`) for a fix that carries no `pull_requests` entries.
  The detail card renders one **open PR ↗** link per entry with a `pr_url`, labeled with its owning project (`open PR (<project>) ↗`) except the unsplit group, whose link is the unlabeled `open PR ↗`.
  Clicking Create PR calls `POST /api/remediation/fixes/:id/pull-request`, which opens a pull request for every owning-project group that still needs one in a single request; the modal (`CreatePrModal`) lists a link per PR the call opened and, on a partial success (HTTP 207 — some projects opened, others didn't), stays open and shows the failed projects' errors instead of auto-closing, so the operator can retry just those.
  A response with `warnings` keeps the modal open too: it lists the pull request links and, in the existing warning strip, each `<project>: <warning>`, so the operator sees which owners GitHub would not take as reviewers.
  A row's `pr_state` chip is rendered per pull-request entry (`prStateBadgeLabeled`): every non-empty `pr_state` renders as a `pr-chip` badge — `merged` and `rejected` are the terminal outcomes (`pr_closed_at` carries the RFC 3339 close timestamp), `open` is awaiting review, `opening`/`failed` are the claim states — and a named-project entry's chip is prefixed with its project name.
  A fix is **actionable** (auto-expanded, offered the Create PR trigger) while *any* of its `pr_projects` groups still lacks a retryable-claim-state pull request (`pr_state` `''` or `'failed'` — the same precondition `BeginPullRequest`'s compare-and-set enforces per project; `'opening'`/`'open'`/`'merged'`/`'rejected'` are all settled or in flight).
  A fix's `status` renders as a `pill-sm` coloured by `fixPillClass` — the raw status word, with `verifying` and `generating` marked `aria-busy` since a fix is still being produced or judged, and `awaiting_approval` grey like `generating` — and any pull-request state chips follow it in the same cell.
  The detail card of an `awaiting_approval` fix says no release check runs its edits until a person approves it and links to its release page (`Approve its release check on the release page →`), where the buttons are.
  A fix's detail card additionally renders `verify_error` as the failure's reason ("Release check failed: …") when the try failed, and, for each entry in `release_checks[]`, a link to `ReleaseCheckDetailPage` at `/release-checks/<check_id>` labeled with that check's `project` and current `phase`: the release check (one per edited project) that judged the fix, which the release page's own **Release checks** section also links to.
  `ReleaseDetailPage`'s per-node FIX cell is status-aware, driven by polling `/api/remediation/fixes` every 5s.
  **One fix covers a whole rejected release**, so the page joins each fix to every node in its `resolved_node_ids` rather than to its single `node_id`, and reads that node's own outcome from `node_outcomes` rather than the try's overall status (a fix that is `verifying` overall can already be `skipped` for one of its members).
  A row whose fix carries neither field — written before batching, or by a rolling-upgrade instance — falls back to `[node_id]` and the fix's own `status`/`rationale`, so both shapes render identically.
  Each failed node is then bucketed by its per-node status, keeping the furthest-along of them along the progression `generating` → `awaiting_approval` → `verifying` → `proposed` (a node can be covered by several tries at once, and a later one can supersede an earlier in-flight one): `generating` renders a disabled "Generating fix…" chip, `awaiting_approval` a disabled "Waiting for check approval" chip (not marked busy: nothing runs until a person answers), `verifying` a disabled chip that reads its furthest-along fix's `release_checks[]` phase directly — "Queued for its release check" for `queued`, "Checking the fix…" for `running` — and `proposed` the "Proposed fix available →" back-link; a node with only terminal-but-blank outcomes (`skipped`/`failed`/`handed_over`) or no fix renders no chip, and the node's latest terminal outcome gives the note `ReleaseDetailPage` describes, its hand-over code first.
  Telling queued from running needs no extra fetch: the gate poller in agent-remediation already records the live `phase` of each fix's release check onto its `release_checks[]` entry as it polls release-controller (see `docs/arch/components/agent-remediation.md`), so the same `/api/remediation/fixes` poll that drives everything else on this page carries the phase directly; a fix from a rolling-upgrade instance whose `release_checks[]` is stale or absent keeps the flat "Checking the fix…".
  Polling stops once every failed node has **settled in the release's current round** — its latest current-round try landed on `proposed` or on a terminal-but-blank outcome (`skipped`/`failed`/`handed_over`) — and is capped at 3 minutes so unhealable failures do not poll indefinitely.
  Settling is scoped to the current round deliberately, while the FIX cell itself intentionally spans every round to keep showing the furthest-along try: right after "Try again" the round bumps before its first fix is written, and the previous round's now-stale terminal outcome must not read as settled during that gap, or polling would stop before ever seeing the retry's fix.
  Stopping on terminal-but-blank outcomes as well as on `proposed` is what keeps a release whose every node was skipped or failed from polling to the cap for a fix that is never coming.
  A fix of the release whose status is `awaiting_approval` renders a check approval card above the node table (`CheckApprovalCard`): the title `Approve the release check of this fix`, the nodes it fixes and its confidence, the line `No person has read these edits yet. Their release check runs them in your cluster only after you approve it.`, each edit's path with its diff (`DiffView`, the first open), the rationale, and for an operator the buttons **Run the check** and **Reject**, which `POST /api/remediation/fixes/:id/check-approval` with `run` or `reject` and then re-arm the fix polling, after a refusal too, since the fix moved on (another person may have answered first).
  A recorded answer replaces the buttons at once with who chose what, until the poll reads the fix again; a refusal shows the server's text in an alert strip.
  A viewer sees the draft with `An operator answers this.` in place of the buttons.
  A fix whose answer is recorded but not yet acted on (its `check_approval` set while it is still `awaiting_approval`) shows `<who> chose Run the check. The release check starts in a moment.` or `<who> chose Reject. The nodes go to their owners in a moment.` instead of the buttons.
  A node a person rejected the check of carries the code `check_rejected`, whose text is `A person rejected the release check of the fix, so the fix never ran. Fix it in the repository.`, with the node's message (`<who> rejected the release check of the fix`) beneath.
  An `awaiting_approval` node counts as a fix in flight, so the page offers no Try again while one waits.
  The cap is suspended while any failed node's furthest-along fix is `verifying`, and while a fix waits for a check approval a person already answered, which agent-remediation acts on within seconds; a fix waiting for an answer nobody gave is read every 30 s past the cap (one poll in six), so another person's answer shows on a page left open, a viewer's included, and answering on the page re-arms the full-speed poll: that verdict is produced by one or more release checks the backend runs behind the shared release queue, which routinely takes longer than the cap, and it always arrives — agent-remediation ends the try itself if a release check never answers.
  Without that exception a healthy `verifying → proposed` transition lands after polling stopped, leaving the page on "Checking the fix…" with no link until a manual reload.
  This lets each chip and then the link surface without a manual refresh.
  Under a node's "Proposed fix available" link, and under a handed-over node's hand-over text and message, the cell shows the node's owner (`OwnerNote`, plain text): `Owner: <owner>`, or `No owner, so no reviewer is asked.` for an approver entry whose owner is empty.
  The owner comes from the approvers of the try that decides the cell (`fixApproverForNode` reads only that node's own entry): the latest try that proposed a fix for a fixed node, and the node's latest try for a handed-over one.
  A fix row with no remediation id, which records no approvers, a node its try recorded no approver for (a maintenance-mode skipped try records approvers only for its unfixable nodes) and a node still generating or verifying show no note.

## Reliability Notes

- Mostly read-only; write-side effects are `StartRerun` (via `POST /api/runs/:id/rerun`), `StartRebase` (via `POST /api/runs/:id/rebase`), `StartSingleNodeRun` (via `POST /api/nodes/:project/:schema/:table/run`), `StartRun` (via `POST /api/schedules/:name/manual-run`), `CancelRun` (via `POST /api/runs/:id/cancel`), `UpsertSchedule` (via `PUT /api/schedules/:name/cron`) and `DeleteSchedule` (via `DELETE /api/schedules/:name/cron`).
  All the calls that start a run delegate atomicity and error semantics to `run-controller`, and carry the browser's `request_id`; the two cron writes carry none, and a stale cron save is guarded by its `expected_version` instead.
  `PreviewRebase` (via `GET /api/runs/:id/rebase-preview`) is a read: `run-controller` selects the rebase in a transaction it rolls back.
  The Create PR route (`POST /api/remediation/fixes/:id/pull-request`) is the only path that calls an external write API (GitHub); it loops the fix's owning-project groups independently, so a GitHub error for one project calls `FailPullRequest` on agent-remediation to reset just that project's `pr_state` to `failed` without losing a pull request another project already opened in the same request.
- gRPC errors are surfaced through `sendGrpcError` and its mapping, `grpcToHttpStatus`: `NOT_FOUND` → 404, `INVALID_ARGUMENT` → 400, `FAILED_PRECONDITION` and `ALREADY_EXISTS` → 409 (the rebase's release-moved refusal as `409 {error, code: "release_moved"}`), `ABORTED` → 503 with `Retry-After: 1`, a maintenance refusal → 503, anything else → 500.
  Every route answers with the component's own message (`grpcDetails`: the error's gRPC `details`, without the `<code> <NAME>:` prefix grpc-js puts on `message`; an error raised before the call reached the component keeps its `message`), and `PUT /api/schedules/:name/cron` answers `Aborted` with `409 {error, code: "stale_version", updated_by}`.
- A stored file's read is answered 404 when no file is stored at its key, 400 when the key names no object, 502 for any other failure (a sealed file that does not open, a read that fails), and 503 from an app built with no execution-controller client.
- Auth fails closed: a session-store (Redis) error returns 503 `auth_unavailable`; a request is never passed through unauthenticated.
- Kubernetes liveness/readiness probes target `GET /healthz`, which is public and bypasses auth; `GET /` serves the SPA shell.
- `log_s3_key` is reported by `execution-controller` and stored by `run-controller` on the task attempt; the UI does not resolve or generate S3 keys itself, and reads the file only through `ReadStoredFile`.
- The dashboard lists every schedule name the live release carries and every one that has a cron.
  A schedule that has a cron and no model in the live release is listed with `model_count` 0 and, while not paused, the card's warning strip; one with models and no cron reads `manual`.
