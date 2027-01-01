# Deploying continuo

continuo ships as a Helm chart, [`deploy/continuo`](continuo/), that
installs every backend component plus optional bundled quickstart datastores
(PostgreSQL, Redis, Neo4j, MinIO, Dex). This page is the entry point; the
chart's own [README](continuo/README.md) is the authoritative install
reference. A second chart, [`deploy/continuo-worker`](continuo-worker/),
installs the worker alone in a customer's own cluster, connecting out to an
existing control plane; both charts render the worker from one library chart,
`continuo-lib` (`deploy/continuo/charts/continuo-lib`), and each release
publishes both with one version.

## Install paths

| I want to… | Go to |
|---|---|
| Try continuo on any cluster with zero external accounts | [Quickstart](continuo/README.md#1-quickstart-bundled-everything) — one `helm install`, bundled datastores, demo login |
| Install from the published chart without cloning this repo | [OCI install](continuo/README.md#continuo-helm-chart) — `helm install continuo oci://ghcr.io/carolsimone/charts/continuo --version <X.Y.Z>` |
| Run it in production with my own Postgres/Redis/Neo4j/S3/OIDC | [Production (BYO datastores)](continuo/README.md#2-production-bring-your-own-datastores) + [`values-byo.yaml.example`](continuo/values-byo.yaml.example) |
| Create the Postgres and Redis logins continuo signs in with, and hand their passwords to the pods | [CREDENTIALS.md](CREDENTIALS.md) — every login, its rights, the statements and rules that create it, and env, file and Vault/CSI delivery |
| Give each project its own warehouse logins and grants, and map them in `worker.secretRoles` | [WAREHOUSE-LOGINS.md](WAREHOUSE-LOGINS.md) — the secret roles, what each login needs, and grants for Postgres, Trino and DuckDB |
| Run my tenant's Jobs in my own cluster, beside my data, with an existing control plane | [continuo-worker](continuo-worker/README.md) — `helm install continuo oci://ghcr.io/carolsimone/charts/continuo-worker --version <X.Y.Z>`, what the control plane's operator gives you, and the warehouse grant |
| Let Job pods reach my warehouse and nothing else | [JOB-NETWORK.md](JOB-NETWORK.md) — the Job network policy, `networkPolicy.jobs.destinations`, the API server's addresses, and the worker's network policy check |
| Decide how much CPU and memory my Jobs get, and how large a cluster they need | [Job sizes](#job-sizes) — `worker.jobSizes`, a size for one project, what a team may ask for (`worker.maxJobSize`), and what happens at the limit |
| Understand the security posture before adopting | [SECURITY.md](SECURITY.md) and the chart's [Security defaults](continuo/README.md#3-security-defaults) |
| Configure real OIDC authentication | [AUTH.md](AUTH.md) |
| Release a project from my CD pipeline | [Releasing from CI](#releasing-from-ci-github-actions) — the public `/api/v1` API with a GitHub Actions token |
| Release by hand, or try the API on a local install | [Releasing with your own token](#releasing-with-your-own-token) — mint an ID token and call `/api/v1` with it |
| Monitor continuo with my own Prometheus, Datadog or other tool | [OBSERVABILITY.md](OBSERVABILITY.md) — the metrics, the Job labels, example alert rules and what to leave out of them |
| Control which hosts the assistant and the fix proposer can reach | [Outbound traffic](#outbound-traffic) — the egress proxy and its allowlist |
| Back up the catalog graph, or restore it after Neo4j is lost | [Catalog backup and restore](continuo/README.md#5-catalog-backup-and-restore) — the nightly export to the bucket, `catalog-backup`, and the S3 actions the export needs |
| Give the fix proposer my own remediation flow and types | [Remediation files](continuo/README.md#7-remediation-files) — `agentRemediation.files`, replacing a built-in, and `remediation-check files` in CI |
| Build a dbt image for my team's models | [dbt-image-contract.md](dbt-image-contract.md) |
| Understand how releases are cut and verified | [Release flow and CI gates](continuo/README.md#6-release-flow-and-ci-gates) |

## What is NOT in this repo

The infrastructure that backs the reference production deployment (a
Bitnami-based Postgres/Redis/Neo4j stack with Hetzner-specific storage
classes) lives in a separate private repository, `continuo-infra`, deployed
manually from its own runbook. From this chart's point of view that stack is
simply "datastores you bring" via the `external*` values — any equivalently
reachable Postgres 15+, Redis 7+, and Neo4j 5.x work the same way.

## Licensing of the bundled datastores

continuo itself is Apache-2.0. The chart's optional quickstart mode
(`postgresql.enabled`, `redis.enabled`, `neo4j.enabled`, `minio.enabled`) pulls
upstream container images that carry their own licenses:

| Component | Image | License |
| --- | --- | --- |
| PostgreSQL | `postgres:18.3` | PostgreSQL License (permissive) |
| Redis | `redis:8.6.4` | AGPLv3 / RSALv2 / SSPLv1 (tri-licensed) |
| Neo4j | `neo4j:5.26.28-community` | GPLv3 |
| MinIO | `ghcr.io/carolsimone/continuo-minio` (Bitnami packaging of MinIO, mirrored) | AGPLv3 (MinIO) + Apache-2.0 (Bitnami packaging) |
| Dex | `dexidp/dex:v2.41.1` | Apache-2.0 |

These images are pulled and run as separate processes. continuo does not link
against, embed, modify, or redistribute their code, so their licenses do not
extend to continuo or to your use of it.

If your organisation's policy prohibits running copyleft-licensed datastores,
use the external datastore mode (`external*` / `existingSecret` values) and
bring your own — that is the supported production configuration anyway.

For the full dependency inventory across Go, npm, and Python, see
[docs/third-party-licenses.md](../docs/third-party-licenses.md).

## API credentials for python-api nodes

A `python-api` node can name a Secret in its contract (`secret_ref`) to receive
an API key. The Secret is called `continuo-api-<name>`, lives in the namespace
the worker runs Jobs in (its `K8S_NAMESPACE`, which the chart sets to the
release namespace), and is created by the operator: `kubectl create
secret`, an External Secrets Operator `ExternalSecret`, or a Vault Secrets
Operator `VaultStaticSecret`. The chart neither creates nor reads these Secrets.
The `continuo-api-` prefix is reserved for them: the chart refuses to render
when the release name, `fullnameOverride` or any Secret name in values falls
inside it.
See [python-api nodes](../docs/run-projects-in-continuo.md#python-api-nodes).

## Releasing from CI (GitHub Actions)

A CD pipeline releases a project with one authenticated HTTPS call to the
`ui`, at `https://<continuo-host>/api/v1/releases`. It needs no kubeconfig, no
SSH access and no stored secret: the workflow proves which repository it runs
in with its GitHub Actions OIDC token, and the chart's `ciAuth` values say which
repository may release which project.

### 1. Find the repository id

continuo trusts the numeric repository id, never the repository name (a name can
be taken over by a new owner after a rename; the id cannot).

```bash
gh api repos/OWNER/REPO --jq .id
```

### 2. Bind the repository to a project

```yaml
ciAuth:
  bindings:
    core:                              # the project name the release carries
      - repositoryId: "812345678"      # quoted: a bare number fails the chart's schema
        ref: [refs/heads/main]
        allowBootstrap: true           # first release only; set false afterwards
```

A binding grants one GitHub identity the right to release one project. Every
field you set must match the token; `repositoryId` is the only required one.

| Field | Matched against | Meaning |
|---|---|---|
| `repositoryId` | `repository_id` | Exact digits (required). |
| `ref` | `ref` | The token's ref is one of the listed values. |
| `refProtected` | `ref_protected` | `true` allows only protected refs. |
| `environment` | `environment` | The job's environment is one of the listed values. |
| `workflowRef` | `workflow_ref` | The workflow file and ref is one of the listed values. |
| `allowBootstrap` | none | Permits `"bootstrap": true` (default `false`). |

A project may list several bindings; a token that matches any one of them may
release it. With no bindings (the default) no pipeline can use the API: `ui`
does not trust the GitHub issuer at all, so every CI token is a `401`. A token
whose repository matches no binding is refused on every route, including
`GET /api/v1/live-release`. The other `ciAuth` keys are `issuer` (default
`https://token.actions.githubusercontent.com`; GitHub Enterprise Server uses
`https://<host>/_services/token`) and `audience`, which defaults to the origin of
`auth.publicUrl` (scheme, host and port, no path). Changing `ciAuth` rolls the
`ui` on `helm upgrade`.

### 3. Call the API from the workflow

The workflow requests a token whose audience is the same origin continuo expects,
then submits the release and polls it to a terminal status. This example
releases a dbt project, so it sends only the four required fields: `release_id`,
`project`, `image_tag` and `image_digest`, the digest the job's build step
reported for the image it pushed. `kind`
names how continuo reads the project's artifact: `dbt` (the default when absent),
`python` (a Python project's `odcs-bundle.json`, see
[Python contracts](../docs/contracts.md)) or `ontology` (the install's company
ontology, see [the company ontology](../docs/ontology.md)).
The first release of a project has no production version to validate against,
so it is sent with `"bootstrap": true`, which needs a binding with
`allowBootstrap: true`. These and the other submit fields are described below.

```yaml
permissions:
  id-token: write
  contents: read
jobs:
  release:
    runs-on: ubuntu-latest
    timeout-minutes: 60
    env:
      # The origin of auth.publicUrl: scheme://host[:port], no path, no trailing slash.
      CONTINUO_URL: https://continuo.example.com
    steps:
      # A build step that pushes <teamImagePrefix>/core:<short sha>, such as
      # docker/build-push-action with id: build, whose output digest is the
      # image's digest (sha256:<64 hex>), goes here.
      - name: Submit release to continuo
        env:
          IMAGE_DIGEST: ${{ steps.build.outputs.digest }}
        run: |
          token() {
            curl -sS -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN" \
              "$ACTIONS_ID_TOKEN_REQUEST_URL&audience=$CONTINUO_URL" | jq -r .value
          }
          RELEASE_ID="rel-${GITHUB_SHA::7}-${GITHUB_RUN_NUMBER}"
          curl --fail-with-body -sS -X POST "$CONTINUO_URL/api/v1/releases" \
            -H "Authorization: Bearer $(token)" -H 'content-type: application/json' \
            -d "$(jq -n --arg id "$RELEASE_ID" --arg tag "${GITHUB_SHA::7}" --arg digest "$IMAGE_DIGEST" \
                  '{release_id:$id, project:"core", image_tag:$tag, image_digest:$digest}')"
          for _ in $(seq 1 300); do              # 300 polls x 10 s = 50 minutes
            s=$(curl -sS -H "Authorization: Bearer $(token)" \
                  "$CONTINUO_URL/api/v1/releases/$RELEASE_ID") || s='{}'
            [ "$(jq -r .terminal <<<"$s")" = true ] && break
            sleep 10
          done
          jq . <<<"$s"; [ "$(jq -r .status <<<"$s")" = promoted ]
```

GitHub Actions tokens expire within minutes, so the example asks for a fresh
one on every call instead of reusing the first.

### The API

All three routes live under `/api/v1` on the `ui`. Each takes
`Authorization: Bearer <token>`; the scheme name is case-insensitive.

| Route | Purpose |
|---|---|
| `POST /api/v1/releases` | Submit a release. Answers `202` with `{release_id, status}`. |
| `GET /api/v1/releases/{id}` | Read a release (below). |
| `GET /api/v1/live-release` | Which release production is serving: `{live_release_id, node_count, updated_at}`. An empty `live_release_id` means production has never been seeded. |

**Submit body.** `release_id`, `project` and `image_tag` are required, and so
is `image_digest` (a string, below) for the kinds `dbt` and `python`;
`bootstrap` and `rebaseline` (JSON booleans), `kind` (`dbt`, the default,
`python` or `ontology`), `repo` and `commit_sha` are optional. Any other field is a `400`.
`image_digest` is the digest of the image `image_tag` names, as your registry
reports it after the push (`sha256:` followed by 64 lowercase hex digits; for
example `docker buildx build --push --metadata-file meta.json` writes it as
`containerimage.digest`). Every Job of the release (its compile and seed-build
legs, every task of a run on it, and a fix's release check of it) pulls the
image by that digest, `<image>@sha256:…`, so a tag moved after the release
cannot change what runs. A release of a `dbt` or `python` project without it is
a `400` that names the project (`invalid candidate: project "<name>" names its
image without a digest: …`), and so is a value of any other form. A release of
kind `ontology` runs no Job and needs none. An image loaded straight onto the
cluster's nodes (`kind load`) has no digest a Job can pull it by: push it to a
registry the cluster reaches. A stored release that names no digest names its image by tag, which the worker
refuses (`image_without_digest`): its Jobs fail `recipe_refused` until its
project releases again. `release_id` must
match `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`: it starts with a letter or digit and
continues with letters, digits, `.`, `_` or `-`, at most 128 characters in all;
anything else is a `400`. With a CI token, `repo` and `commit_sha` are taken from
the token (`repository` and `sha`): leave them out, or send values equal to the
token's, because a different value is a `403` `claim_mismatch`. A person calling
with their own token (see [AUTH.md](AUTH.md#bearer-tokens)) must send `repo` and
`commit_sha` in the body. `"bootstrap": true` promotes without validation and is
for the first release of a project; a CI token may send it only when its
binding sets `allowBootstrap`. `"rebaseline": true` is a bootstrap that also
records every live seed as loaded at its new fingerprint, so no seed is
reloaded ([below](#re-baseline-after-a-fingerprint-change)); it is accepted only
with `"bootstrap": true`, otherwise a `400`, and a CI token needs
`allowBootstrap` to send it. Submitting the same `release_id` again with the
same body is idempotent and answers `202`; the same `release_id` with a
different project, `image_tag`, `image_digest`, `kind`, bootstrap flag,
rebaseline flag, `repo` or `commit_sha` is a `409` `release_kind_conflict`, so
use a fresh id for a new release.

**Release read.** The answer carries `release_id`, `project`, `status`,
`terminal` (`true` once the status is `promoted`, `rejected` or `superseded`),
`bootstrap`, `rebaseline`, `repo`, `commit_sha`, `reject_reason`, `reject_detail`, `ui_url`,
the release's page in the dashboard, `continuo_contracts`, `notices` and `warnings`.
`continuo_contracts` is the version of the `continuo-contracts` library that
read the release's contracts: the version topology-controller runs, or `""`
until the parse ends. `notices` is an array with
one entry for each seed whose change reloads its table (`[]` when the release
has none): `kind`, `node_id`, `project`, `change`, `load` (the operation of the
seed's own load), `columns` (`added`, `removed` and `retyped` column names),
`rebuilds` (the views the run rebuilds after the load, each with `node_id` and
`operation`) and `stops_on` (the warehouse objects outside continuo that stop
the load, empty unless the load is predicted to stop). `warnings` is an array with
one entry for each release check warning (`[]` when the release has none), in node
id order: `node_id` and `message`, one sentence that says what may fail a later run
of that node and what to change, such as an
[enforced dbt contract that can be too small for its SQL](../docs/contracts.md#the-sizes-of-an-enforced-dbt-contract).
The last entry of a node with many such columns only names the others.
A warning never stops a release, so a `promoted` release can have some, and a
release that is still checked has those of the nodes checked so far. A CI token can read only releases of the
projects its bindings grant; a release of any other project answers `404`
`not_found`, exactly as a release that does not exist. A pipeline polling for
`terminal` stays well inside the read limit (300 a minute per principal) with
one read every few seconds.

**Errors.** Every failure is JSON, `{"error": "<message>", "code": "<code>"}`.

| Status | `code` | Meaning |
|---|---|---|
| 400 | `bad_request` | Malformed JSON, an unknown or mistyped field, a missing required field (`image_digest` included, for a `dbt` or `python` project), `rebaseline` without `"bootstrap": true`, a `release_id` outside the pattern above, an `image_digest` that is not `sha256:` followed by 64 lowercase hex digits, or a `kind` other than `dbt`, `python` or `ontology`: the kind `ontology` is refused while the install's ontology switch is off (`contracts.ontology.enabled`). |
| 401 | `invalid_token` | The bearer token is malformed, expired, for the wrong audience, from an untrusted issuer, signed with an algorithm other than RS256, or valid for longer than one hour. The response carries `WWW-Authenticate: Bearer error="invalid_token"`. A request with no credential at all answers `401` with code `unauthenticated`. |
| 403 | `forbidden` | The identity may not do this: a repository not bound to the project it submits, a repository bound to no project at all (on every route), a viewer submitting, or a CI token calling any other route. |
| 403 | `claim_mismatch` | The body's `repo` or `commit_sha` differs from the token's. |
| 403 | `bootstrap_not_allowed` | `"bootstrap": true` from a binding without `allowBootstrap`. |
| 404 | `not_found` | No such release, a release of a project the CI token's repository is not bound to, or an id outside the `release_id` pattern. |
| 409 | `release_kind_conflict` | The `release_id` already names a release with a different project, `image_tag`, `image_digest`, `kind`, bootstrap flag, rebaseline flag, `repo` or `commit_sha`. It is also the answer to the two ontology conflicts: the kind `ontology` for a project while another project is the install's ontology, and a project that changes between the kind `ontology` and a node kind. The release service makes these checks. A person's `error` carries its message. A CI token gets `release id already exists with different content`, which names no other release, except for the two ontology conflicts. The kind change, whose message names only the caller's own project (`project "<name>" is released as kind "<kind>": a project cannot change between kind "ontology" and a node kind`), reaches a CI token as it is. The second ontology project reaches it as `an install has one ontology project`, with the other project's name left out. The kind-change refusal also applies when queued releases come up to run: the second of two queued releases that change a project between `ontology` and a node kind is not a 409 but ends `rejected` with the reason `invalid_artifact`, the same text as its `reject_detail`, and nothing is promoted. |
| 429 | `rate_limited` | More than 30 submits, or more than 300 reads (`GET /api/v1/releases/{id}` and `GET /api/v1/live-release` together), in a minute from one principal (a repository for CI, a user for a person), counted per `ui` pod. Submits and reads have separate budgets. |
| 503 | `auth_unavailable` | The token's issuer could not be reached, its discovery document or signing keys could not be read, or its key set has no usable RS256 key, publishes a `kid` twice, or holds an RSA key shorter than 2048 bits; the dashboard keeps working. Retry. |
| 503 | `upstream_unavailable` | release-controller is unreachable or failed. Retry; a submit is idempotent. |

### Re-baseline after a fingerprint change

Every node carries a `content_hash`, a fingerprint of the code it runs. When a
continuo upgrade changes what the fingerprint covers, every node's hash moves
at once. Done through ordinary releases, the next release of each project would
validate the whole estate and reload every seed with unchanged data. A
`rebaseline` release avoids both: it is a bootstrap, so nothing is validated,
and its promotion records every live seed as loaded at its new fingerprint, so
no seed is reloaded. Each project is released once, because a stored artifact
lacks inputs that only a fresh compile (dbt) or a fresh CI run (Python)
produces. The release notes of a version that needs this say so; a fresh
install needs none of it, because its first release is a bootstrap with the new
fingerprint.

Before you start:

- Check every dbt team image: the compile Job runs `compile_extras.py` with the
  image's `python3`, so
  `docker run --rm --entrypoint python3 <team-image> -c 'import yaml, dbt'` must
  succeed for each one. An image where it fails fails its compile after the
  upgrade.

1. **Freeze producer merges.** No pipeline may release a project until step 6
   ends: an ordinary release inside the window validates a large set of nodes
   and reloads every seed.
2. **Upgrade continuo.**
3. **Release each dbt project** with its current `image_tag`, the image's
   `image_digest` and both flags.
   The pipeline that posts these releases needs `allowBootstrap: true` on its CI
   binding. `repo` and `commit_sha` (the full SHA) are required for a call with
   your own token, as in the CI example above:

   ```json
   {"release_id":"rel-rebase-finance-1","project":"finance","image_tag":"cddbcbc","image_digest":"sha256:<64 hex>","bootstrap":true,"rebaseline":true,"repo":"carolsimone/continuo-demo","commit_sha":"cddbcbc981380257edf435e2a0627246e9908129"}
   ```

4. **Release each Python project.** Build its image on
   `continuo-python-runtime` 0.13.0 or later (the image's `FROM` tag), pack its
   contracts with `continuo-runtime pack --project <name>` of runtime 0.15.0 or
   later (the runtime your CI installs), upload the `odcs-bundle.json` ([Python contracts](../docs/contracts.md#the-ci-steps))
   and release it with the same two flags and `"kind": "python"`. Its
   `image_tag` is the full registry reference, not the bare short SHA, for
   example `"image_tag":"docker.io/<user>/project-py:4e5f6a7"`.
5. **Check.** Release any one project normally with no change. Its release must
   validate nothing.
6. **Unfreeze.**

While the window is open, some nodes get two new hashes: the first when another
project's re-baseline re-parses their stored artifact, the second at their own
project's. Neither validates or reloads, and each is recorded as a healed code
version.

### Networking

- The ingress host (`ingress.host`) must be reachable from GitHub-hosted
  runners. A cluster behind a firewall needs self-hosted runners that can reach
  it.
- The `ui` pod fetches the issuer's signing keys over HTTPS, so it must reach
  `token.actions.githubusercontent.com` (or your GitHub Enterprise Server host)
  on port 443. The chart's NetworkPolicies restrict the `ui`'s ingress only, so
  this works by default; a cluster-wide egress policy or a forced proxy must
  allow it. While the issuer is unreachable, bearer calls answer `503`
  `auth_unavailable` and the browser login is unaffected.
- Where egress must go through a proxy, add `HTTPS_PROXY` together with
  `NODE_USE_ENV_PROXY=1` to the `ui` entry's `env` in `components`, plus
  `NO_PROXY` covering the in-cluster service names the `ui` calls
  (`release-controller`, `run-controller`, `catalog`, `agent-chat`,
  `agent-remediation`, and your IdP when it is in-cluster). The `ui` runs on
  Node.js 26, whose built-in `fetch` honours the proxy variables only when
  `NODE_USE_ENV_PROXY=1` is set; without it the key fetch ignores `HTTPS_PROXY`
  and tries the issuer directly.

## Releasing with your own token

A person calls the same `/api/v1` routes with their own bearer token: an ID
token from the `ui`'s login provider, for an identity with the operator role
(see [AUTH.md](AUTH.md#bearer-tokens)). It is valid for at most one hour; mint a
new one when a call answers `401`.

On a local install with the bundled Dex, forward the `ui` (the API) and Dex
(the token issuer), then trade the demo operator account's password for a
token:

```bash
kubectl -n continuo port-forward svc/ui 8090:8090 &
kubectl -n continuo port-forward svc/continuo-dex 5556:5556 &

CLIENT_SECRET=$(kubectl -n continuo get secret continuo-dex -o jsonpath='{.data.client-secret}' | base64 -d)
TOKEN=$(curl -s -u "continuo-ui:${CLIENT_SECRET}" http://localhost:5556/dex/token \
  -d grant_type=password -d scope="openid email profile" \
  -d username=admin@example.com -d password=password | jq -r .id_token)

curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8090/api/v1/live-release
```

If `echo $TOKEN` prints `null`, the login failed: check the Dex port-forward
and the password. A release posted with a person's token must carry `repo` and
`commit_sha` in its body, since there is no CI token to supply them:

```bash
curl -s -X POST http://localhost:8090/api/v1/releases \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"release_id":"rel-core-v1","project":"core","image_tag":"v1","image_digest":"sha256:<64 hex>","repo":"<owner>/<repo>","commit_sha":"<sha>"}'
```

With your own IdP, the token is an ID token it issues for the `ui`'s client id;
how a script obtains one depends on the IdP. An operator token may also
bootstrap a project (`"bootstrap": true`).

## Component deployment controls

Each `components` entry requires `name` and `enabled`. Setting `enabled: false`
omits that entry's Deployment, Service, ServiceAccount, Role and RoleBinding.
An enabled entry defaults to one replica when `replicas` is omitted; an explicit
`replicas: 0` keeps its resources and scales its Deployment to zero.

`httpPort` and `grpcPort` are independent optional Service ports. Either one
creates a Service exposing only the configured ports. An entry with neither
port still creates its Deployment and requested RBAC, without a Service.

Readiness and liveness probes follow the ports: an entry with `httpPort` is
probed over HTTP on it (`readinessPath`, `livenessPath`, `probePath`), a
gRPC-only entry by a TCP connect to its `grpcPort`, which works in the Go
component images, and an entry with neither port by a Python process check, so
its image must include Python.

Every enabled entry runs under its own ServiceAccount, named after the component,
which carries the entry's `serviceAccount.annotations` (a cloud role, or the
identity a Vault role is bound to) and the top-level `imagePullSecrets` (or the
entry's own `serviceAccount.imagePullSecrets`). Only an entry with
`rbac.enabled` gets a Role and RoleBinding and a Kubernetes token in its pods;
every other ServiceAccount sets `automountServiceAccountToken: false`. No entry
of the chart sets `rbac.enabled`: the worker, which has a ServiceAccount of its
own, is the only part of continuo that talks to Kubernetes. egress-proxy, the bundled
datastores, Dex, the migration Job and the bundled MinIO bucket-init Job run as
the namespace's `default` ServiceAccount. An entry also takes `podAnnotations`,
`credentialDelivery` and volumes of any type; the chart's
[values reference](continuo/README.md#4-values-reference) lists them with
`credentials.delivery` and `credentials.files`, which hand the credentials to
the pods as environment variables or as files.

### Validating component controls

The standard `bash scripts/install-test/lint.sh` gate includes render regressions
for enablement, replica counts, ports and RBAC. The optional live test uses the
production component templates in an isolated Helm release, without starting the
full continuo dependency stack. Its workload is a Go TCP echo on alpine
without Python, as the shipped Go images are. It checks scale-to-zero, that a
gRPC-only entry becomes ready, TCP routing through its Service, and resource
removal on disable. It deletes its test namespace.

With Helm, kubectl, [uv](https://docs.astral.sh/uv/) and a disposable current
cluster configured, build the fixture and make the image available to the cluster
(for kind, load it with `kind load docker-image continuo-chart-echo:test --name
<cluster>`), then run:

```bash
docker build -t continuo-chart-echo:test scripts/install-test/fixtures/component-controls
uv run --project scripts scripts/install-test/test-component-controls-live.py continuo-chart-echo:test
```

`scripts/pyproject.toml` names the Python version the test runs with.
uv downloads that version when the machine has none.

## Job sizes

Each task, each part of a release check and each of the worker's own checks runs
as a Kubernetes Job. `worker.jobSizes` says how much CPU and memory each
container of a Job gets, in both charts:

- **A request** is the room Kubernetes keeps free for the container on a
  machine, used or not. A Job whose requests fit on no machine waits.
- **A memory limit** is the most memory the container may use. Kubernetes kills
  a container that uses more, and nothing else on the machine.
- **A CPU limit** slows a container down at the limit and never kills it. No Job
  has one by default, so a Job may use the CPU that nobody else needs.

The size goes by the kind of work, the size group:

| Size group | What runs with it | CPU request | Memory request | Memory limit |
|---|---|---|---|---|
| `dbt` | a dbt task, and each Job of a release check in which your dbt creates a seed's, model's or snapshot's empty table | `250m` | `256Mi` | `1Gi` |
| `compile` | the compile of a release check, which reads the whole project | `250m` | `512Mi` | `2Gi` |
| `python-node`, `python-csv`, `python-api` | a Python task, by its node type | `250m` | `256Mi` | `2Gi` |
| `validation` | every other Job of a release check, and the worker's own checks | `250m` | `128Mi` | `1Gi` |
| `default` | every value a group leaves out | `250m` | `256Mi` | `1Gi` |

continuo's own steps in a Job, which copy its files in and out, have a fixed
size: they request `10m` and `32Mi` and use at most `256Mi`. Two kinds of Job
request nothing, so they start on a full cluster too: the drop of the tables that
depend on a seed, which must start within 20 seconds, and the worker's own
checks, without which the worker takes no work.

### How many Jobs fit in your cluster

Multiply the Jobs you want to run at once by the request of one Job. That much
CPU and memory must be free on your machines, beside what everything else
requests. For example, 50 dbt Jobs at once (`worker.jobCapacity`, default `50`)
reserve 12.5 CPU cores and 12.5 GiB of memory.

With less room, continuo still works, and fewer Jobs run at once. The others
wait for a machine, at most `execution.machineTimeoutMinutes` (default 60
minutes). Then they fail `machine_timeout`, and the message holds Kubernetes'
reason, such as `Insufficient cpu`. To run more Jobs at once:

- **Add machines**, or let your cluster add them.
- **Lower the CPU request**, when your Jobs mostly wait for the warehouse. A dbt
  Job uses CPU while it starts and little while its query runs. For example, to
  request a tenth of a core for every Job:

```yaml
worker:
  jobSizes:
    default:     {requests: {cpu: 100m}}
    dbt:         {requests: {cpu: 100m}}
    compile:     {requests: {cpu: 100m}}
    python-node: {requests: {cpu: 100m}}
    python-csv:  {requests: {cpu: 100m}}
    python-api:  {requests: {cpu: 100m}}
    validation:  {requests: {cpu: 100m}}
```

Set each group you want to change: each group has its own values in the chart,
and `default` fills in only what a group leaves out.

Keep the memory request near what your Jobs really use. When it is far below,
Kubernetes can put too many Jobs on one machine, and the machine itself runs out
of memory. The page of a node shows the most memory each attempt used beside the
limit it had, such as `memory peak 217.0 MiB of 1 GiB`.
[OBSERVABILITY.md](OBSERVABILITY.md#cpu-and-memory-per-table) shows how to read
the memory of all tables at once.

### A project that needs more

`worker.projectJobSizes` gives one project a size of its own, by the name it
releases under. A value you leave out is the size group's. For example, for a
project with too many models to compile in 2 GiB:

```yaml
worker:
  projectJobSizes:
    sales:
      compile: {requests: {memory: 2Gi}, limits: {memory: 4Gi}}
```

A changed size applies with `helm upgrade`, which restarts the worker, to the
Jobs it creates from then on. A Job that runs already keeps its size.

### What a team asks for, and the maximum

A team can ask for more memory and CPU for one of its nodes, in the node's own
code: `memory` and `cpu` under the `meta` of a dbt node, or as properties of a
Python contract. You do nothing for it. The memory is both the request and the
limit of the node's Jobs, and the CPU is their request.
[The guide for teams](../docs/contracts.md#memory-and-cpu-for-one-node) says how
to write them.

`worker.maxJobSize`, in both charts, is the most a team may ask for. `default`
holds for every project, and `projects` for one project, by the name it releases
under. A value a project leaves out is the default's. For example, for a project
that trains models:

```yaml
worker:
  maxJobSize:
    default: {cpu: "4", memory: 8Gi}   # the chart's own values
    projects:
      ml: {memory: 64Gi}
```

- **A release that asks for more** is rejected as `job_size_over_maximum`, right
  after its parse. The message names each node, what it asks for and the maximum.
- **A changed maximum applies within seconds**, with no restart of the worker, so
  the team can send the same release again. The chart writes it into the ConfigMap
  `<fullname>-worker-settings`.
- **A maximum you lower** also holds for the live nodes: the worker refuses a Job
  that asks for more, and its task fails without a retry.
- **It also bounds what continuo gives a task after a memory kill**
  ([What happens at the memory limit](#what-happens-at-the-memory-limit)).
- **It does not bound your own sizes.** Those in `worker.jobSizes` and
  `worker.projectJobSizes` may be larger. A task killed at such a size gets no more
  memory and is not tried again, so set the maximum above your own sizes.
- **Keep it below your largest machine.** A Job that asks for more than any
  machine has waits `execution.machineTimeoutMinutes` and then fails
  `machine_timeout`.

### What happens at the memory limit

- **A task** fails `oom_killed` and is tried again with twice the memory, request
  and limit, while it has retries left (`runs.taskMaxRetries`). With the default
  of 2 retries, a Job of `1Gi` gets `2Gi` and then `4Gi`. After any other failure
  it is tried again with the same memory. The next run starts with the normal size
  again, and the run page, the node page and `continuo run attempts` say which
  setting to change.
- **A task killed at the maximum of its project** (`worker.maxJobSize`) fails
  `oom_killed_at_maximum` and is not tried again.
- **A task whose continuo step was killed** (one of the steps that copy files in and
  out, with a fixed limit) fails `step_oom_killed` and is tried again with the same
  memory.
- **A release check** is not tried again. The release is rejected with the reason
  `job_out_of_memory`.

Each message says which Job it was, its limit and the setting that raises it: `the
compile Job of project sales was killed at its memory limit of 2Gi; an admin can
raise it (worker.projectJobSizes)`. The message of a Job whose memory continuo
raised names the node's own `memory`. The limit of continuo's own steps in a Job is
fixed, so the message of such a step names no setting.

### Quotas and limit ranges in the namespace of the Jobs

- **A ResourceQuota that limits `limits.cpu`** makes Kubernetes refuse every pod
  with a container that has no CPU limit, so no Job starts. Give every Job one
  there: `worker.jobSizes.default.limits.cpu`, which each group takes unless it
  sets its own.
- **A ResourceQuota that limits `requests.cpu`, `requests.memory` or
  `limits.memory`** counts the Jobs' values. Leave room for
  `worker.jobCapacity` Jobs, or fewer run at once.
- **A ResourceQuota with the scope `NotBestEffort`** counts the pods of the Jobs,
  and one with the scope `BestEffort` does not: every pod has requests or a
  memory limit.
- **A LimitRange with a `min` or a `maxLimitRequestRatio`** makes Kubernetes
  refuse a container that requests zero, so the worker's own checks fail, naming
  the LimitRange as a possible cause, and the worker takes no work. Remove both
  from the namespace of the Jobs.

## Outbound traffic

agent-chat and agent-remediation are the two components where a language model
decides what happens next, so they reach the outside world only through
**egress-proxy** (`egress.enabled`, on by default). The proxy admits a
connection only to a host and port on its allowlist, resolves the name itself,
refuses loopback, unspecified, link-local and cloud-metadata addresses always
and private addresses unless the entry allows them, and connects only to the
addresses it checked. The chart sets `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`
on both agents, and, with `networkPolicy.enabled`, their NetworkPolicy drops
every other outbound connection.

**The allowlist follows your settings.** The chart builds it from:

| Setting | Allowed |
|---|---|
| `llm.baseUrl` empty, `llm.provider: anthropic` | `api.anthropic.com:443` |
| `llm.baseUrl` empty, `llm.provider: openai` | `api.openai.com:443` |
| `llm.baseUrl` set | its host and port, which may resolve to a private address |
| `GITHUB_BASE_URL` in the `env` of agent-remediation's `components` entry (default `https://api.github.com`) | `api.github.com:443` and `codeload.github.com:443` |
| a GitHub Enterprise `GITHUB_BASE_URL` | its host and `codeload.<host>` on its port, which may resolve to private addresses |
| `s3.endpointUrl` (with `minio.enabled: false`) | its host and port, which may resolve to a private address |
| `egress.allowedDomains` / `egress.privateDomains` | the entries listed |

See what it holds with `kubectl -n <namespace> get configmap
<release>-egress-proxy -o yaml` (for a release named `continuo`, the ConfigMap
is `continuo-egress-proxy`). The agents' S3 client reaches the endpoint through
the proxy, and signs its requests with the static keys the chart gives it
(`s3.accessKeyId` and `s3.secretKey`, or `s3.existingSecret`; an external bucket
requires them), as variables or as files (`credentials.delivery`,
`credentials.files`), so it makes no call to STS or the instance metadata service.

**A model you host.** Point the chart at its root URL:

```yaml
llm:
  provider: openai-compatible
  baseUrl: http://gpu-box.internal:8000   # the root, without /v1
  model: llama-3.3-70b
```

A host name goes through the proxy and may resolve to a private address. An IP
address (`http://10.0.0.7:8000`) is reached directly: the chart leaves it out of
the allowlist, adds it to `NO_PROXY` and admits it, on its port, in the agents'
NetworkPolicy. Either way nothing else needs configuring, as long as the port is
one the model's pod listens on:

A NetworkPolicy sees a connection after a Service has translated it, as the
**pod's** address and port. So a port you configure must be one the pod listens
on, whether the address is reached directly or through the proxy: a Service
that maps port 80 to a pod port 8000 is not reachable on port 80, because the
proxy reaches private addresses only on the port of the allowlist entry, and
the agents only on the port of the direct destination. An IP address is for a
machine or a pod, not for a Service.

A host must be a DNS name of letters, digits and inner hyphens, or an IP
address. A `llm.baseUrl`, `GITHUB_BASE_URL` or `s3.endpointUrl` whose host is
anything else (`http://vllm_x:8000`, with an underscore, for one) fails the
render with a message that names the setting and the value; use a DNS-valid
name or the IP address. The same holds for a port outside 1-65535.

**Something else the agents reach.** Add a host name to `egress.allowedDomains`
(`host` or `host:port`, port 443 when omitted; `*.example.com` for every name
below it), or to `egress.privateDomains` when it resolves to a private address.

**An address that is not reached through the proxy** goes in
`egress.directDestinations`:

```yaml
egress:
  directDestinations:
    - {cidr: 203.0.113.10/32, ports: [5432]}
```

Postgres and Redis speak their own protocols and ignore the proxy. With
`networkPolicy.enabled`, an external Postgres or Redis on a private network, or
running as a pod of any namespace, is already admitted on its configured port
(`externalDatabase.port`, `externalRedis.port`), and one whose
`externalDatabase.host` or `externalRedis.host` is a public IP address is added
for you. One whose host is a name that resolves to a public address needs an
entry: the chart cannot know where the name points, and `helm upgrade` prints
the configured host as a reminder. Each entry is checked as written, and the
render fails naming it unless:

- `cidr` is an IPv4 or IPv6 range with a prefix length of 1 or more and no address
  bit set past it. `0.0.0.0/0` and `::/0` are refused.
- the range overlaps none of loopback, link-local, the unspecified network, a
  cloud metadata address, IPv4-mapped IPv6 and a NAT64 address standing for one
  of those. A whole `100.64.0.0/10` and a whole `fc00::/7` are refused because
  they contain metadata addresses (`100.100.100.200`, `fd00:ec2::/32`): list the
  narrower ranges you need.
- `ports` is a non-empty list of whole numbers from 1 to 65535. Write them
  without a leading zero: YAML reads an unquoted `0443` as the octal number 291,
  which the chart cannot tell from `291`, so it opens port 291 and renders
  silently. A quoted `"0443"` is not a number and fails the render.

**How the agents are kept to those rules.** `NO_PROXY` lists, so that the
agents reach them directly:

- `localhost`, `127.0.0.1` and `::1`;
- the release's own Services, in every form (`name`, `name.<namespace>`,
  `name.<namespace>.svc`, `name.<namespace>.svc.cluster.local`) and on every port;
- every other in-cluster address the agents are given (a `global.*GrpcAddr`, or a
  URL or `host:port` in their `env`) as `host:port`, when its host has no dot or
  ends in `.svc` or `.svc.cluster.local`, unless the allowlist admits that host
  and port, in which case the proxy carries it;
- every IP address the agents are given (the host of a URL, or of a URL or
  `host:port` in their `env` or a `global.*GrpcAddr`, which egress-proxy would
  refuse because it admits host names only), an external Postgres or Redis at a
  public IP address, and each `egress.directDestinations` range. A loopback
  address needs no entry, nor does a listen address (`0.0.0.0`) in their `env`;
  one in link-local or a cloud metadata range fails the render, naming the
  setting.

Every other address goes through the proxy. A `<name>.<namespace>` address in
another namespace written without `.svc`, and a name with a trailing dot, are not
treated as in-cluster: they go through the proxy, which refuses them unless the
allowlist names them. Write `<name>.<namespace>.svc`.

With `networkPolicy.enabled`, the agents may reach:

- DNS (port 53);
- every pod of the release namespace on any port: the proxy, the components and the
  bundled datastores;
- an external Postgres or Redis on its configured port, on the private ranges and
  on pods of any namespace;
- every pod of another namespace on the port of each in-cluster address the
  agents are given there (`foo.tools.svc:80` admits every pod of `tools` on port
  80, not only the target pods);
- the `egress.directDestinations` ranges and every IP address they are given,
  including an external Postgres or Redis at a public IP address, on their ports.

egress-proxy itself may resolve names, reach public addresses on its allowlisted
ports, and reach private addresses and pods of any namespace only on the ports of
entries that allow private addresses. Only the two agents may connect to it, on
its proxy port.

**When there is no proxy.** An install whose every destination is an IP address
(a model, GitHub Enterprise and S3 at IP addresses, or the bundled MinIO) and
that lists no `egress.allowedDomains` or `egress.privateDomains` has an empty
allowlist, which the proxy refuses to start on. The chart then renders no
egress-proxy object and sets no proxy variable; the agents reach those addresses
directly, and their NetworkPolicy still limits them to the destinations above.

**When a call is refused,** egress-proxy logs a warning `egress denied` with the
host, port, client address, method and reason, and counts it in
`continuo_egress_requests_total{decision="denied"}`:

```bash
kubectl -n <namespace> logs -l app.kubernetes.io/name=egress-proxy --tail=-1 | grep "egress denied"
```

| Reason | Meaning |
|---|---|
| `not_allowed` | The host and port are not on the allowlist. An IP address, which the proxy never admits, belongs in `egress.directDestinations`. |
| `private_address` | The name resolved to a loopback, unspecified or link-local address, or to a private address its entry does not allow. |
| `metadata` | The name resolved to a cloud metadata address. |
| `resolve_failed` | The name did not resolve. |
| `dial_failed` | The connection to the destination failed. |
| `upstream_error` | The exchange with the destination failed other than while connecting. |
| `capacity` | The replica holds its maximum number of open tunnels and forwarded requests (`egress.proxy.maxTunnels`). |
| `bad_request` | The destination host and port of the request cannot be read. |
| `unsupported` | The method is neither `CONNECT` nor an absolute-form HTTP request, or the request asks for a protocol upgrade, which is not forwarded. |

**Your own egress controls.** On Cilium or GKE Dataplane V2 you can write
host-name rules natively. Set `egress.enabled: false` to run no proxy and manage
the agents' egress yourself: the chart then sets no proxy variable and renders no
egress NetworkPolicy, so you may set `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` in
the agents' `env`.

**What it does not stop.**

- A CNI that does not enforce NetworkPolicy, or `networkPolicy.enabled: false`:
  the proxy variables only direct the agents' own clients, and nothing stops a
  connection that skips the proxy. `helm upgrade` warns when
  `networkPolicy.enabled` is false.
- Name resolution: the agents may resolve any name, so a DNS query can carry data
  to a name server.
- An allowed host: the proxy sees host names and ports, not the encrypted
  traffic. It cannot stop a client that opens a tunnel to an allowed host and then
  reaches another site through a shared network behind it, nor a request to an
  allowed provider made with another account's key.
- Everything inside the release namespace, and the namespaces and ports the lists
  above open.

## Requirements at a glance

- Kubernetes `>=1.27`, Helm 3.14+.
- On Kubernetes 1.30 or later the published chart installs the worker's
  admission policy (`worker.admissionPolicy.mode`, default `auto`), a
  cluster-wide ValidatingAdmissionPolicy and its binding, so the identity that
  runs Helm needs the right to create and delete them (an upgrade's setup Jobs
  are left out of the policy only for an identity that may delete its
  binding); without it, set the mode to `off`.
  The policy refuses every Job in the release namespace that breaks the
  worker's rules, whoever creates it, the chart's own setup Jobs aside when
  whoever installs the chart creates them: run your own Jobs in another
  namespace. On Kubernetes 1.27 to 1.29, and with a chart from the source tree,
  which names continuo's images by tag, `auto` leaves it out and the install
  notes say why. See the
  [values reference](continuo/README.md#4-values-reference).
- PostgreSQL only, today. The `externalDatabase.*` keys are deliberately
  engine-agnostic, but every migration and query assumes Postgres; MySQL is
  a roadmap item, not a supported option.
- One Postgres login per component plus a migration login that owns every
  continuo database (no superuser, no `CREATEROLE`), and one Redis ACL user per
  component plus one for `streams-init` (Redis 7 or later; a Redis with no ACL
  users runs `credentials.redis.mode: shared`). See
  [CREDENTIALS.md](CREDENTIALS.md).
- In-cluster encryption is the operator's: the chart configures no mTLS; run
  a service mesh (Istio, Linkerd) or CNI-level encryption if you need
  encrypted pod-to-pod traffic. External datastore connections use whatever
  transport you configure (`externalDatabase.sslMode: require`, TLS
  endpoints for S3, etc.).
