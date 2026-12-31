# dbt

Dockerized dbt (PostgreSQL) job images. The platform owns the shared image
and the command-dispatch mechanism (`base/`, `dbt-commands.yaml`) — it does
not own dbt model definitions. `projects/service-1/2/3` below are throwaway
e2e test fixtures, not production content; real teams own their dbt models
in their own repo (e.g. [`continuo-demo`](https://github.com/carolsimone/continuo-demo))
and ship them as their own project image built on this base.

## Job, not a component

The images built from `base/` and `projects/*` are not long-running components
(see the [top-level README](../README.md) for those) — `execution-controller`
dispatches each as a one-shot Kubernetes `Job` per attempt of a task, setting the
container's `Command` explicitly from
[`deploy/continuo/files/dbt-commands.yaml`](../deploy/continuo/files/dbt-commands.yaml)
(via execution-controller's `CommandResolver` — the default dialect, or a per-team
override such as `customname-dbt run-model`). That `Command` replaces the image's
own `base/entrypoint.sh` ENTRYPOINT entirely for every dispatched Job — the
resolved verb depends on the run's Operation and node type (`run`/`seed`/
`snapshot`/`test`/`build`), not always a plain `dbt run`. The base image
installs `dbt-postgres`, and every project's `profiles.yml` targets a real
Postgres warehouse via `POSTGRES_HOST`/`POSTGRES_DB`/etc. env vars, not a
throwaway file-based database. Either way, a Job runs one dbt invocation and
exits — no gRPC/HTTP surface, no owned datastore, no persistent process. Its
behavior is pinned to whatever `dbt-commands.yaml` resolves, so this image
itself is very unlikely to need touching for a new team. Day-to-day changes
to platform-owned pieces are the shared `base/` image or `dbt-commands.yaml`
for a new command dialect — the dbt models themselves are each team's own,
living in their own repo, not under `projects/*` here (those are e2e
fixtures only).

`dbt_upload` (below) is a different kind of container: a producer-side CLI
that compiles and publishes a project's manifest, run manually via
`docker exec` rather than dispatched as a Job by continuo — see
[Producing a release for continuo](#producing-a-release-for-continuo).

## Structure

```
dbt/
  dbt_upload/               # Python package: compile + upload CLI
    __init__.py
    __main__.py              # Entry point: python -m dbt_upload
    cli.py                   # Argparse: compile, upload, load subcommands
    config.py                # Target profile loading, project dir resolution
    paths.py                 # Each project's build directory under /app/build
    compile.py               # dbt compile wrapper
    upload.py                # Manifest filtering, compile extras + S3 upload
  targets.yaml              # Named S3 target profiles (minio, hetzner)
  .env.hetzner              # Hetzner credentials (gitignored)
  Dockerfile.upload         # Image for dbt-compile-and-load service
  base/                     # the dbt base image the e2e projects build on (Python 3.12 +
                            #   dbt-postgres, user 1000); not published
  projects/                # e2e test fixtures only, not production content
    service-1/              # models: table_a, table_b, table_c
    service-2/              # models: table_g, table_h
    service-3/              # models: table_d, table_e, table_f, table_i, table_j
  tests/
    conftest.py              # build_root fixture: a build root under tmp_path
    test_config.py           # Unit tests for config module
    test_paths.py            # Unit tests for paths module
    test_compile.py          # Unit tests for compile module
    test_cli.py              # Unit tests for CLI
    test_upload.py           # Manifest filter + S3 key unit tests, plus
                             #   minio integration tests (@pytest.mark.integration)
    test_projects_mount.py   # Integration test: /app/projects is mounted read-only
    test_continuo_dbt.py     # continuo-dbt (execution-controller/cmd/continuo-dbt, copied from
                             #   the continuo-dbt image) with a fake dbt: the copy, the overlay,
                             #   the full refresh macro, exit codes and the termination message;
                             #   and with a real dbt compile, the compiled code archive
    test_full_refresh_macro.py # continuo-dbt's full refresh against a real dbt and Postgres
    test_empty_seed_load.py  # continuo-dbt's empty seed load (a release check's seed build)
                             #   against a real dbt and Postgres: production's types, no row
    test_empty_run.py        # continuo-dbt's empty run (a release check's models and snapshots)
                             #   against a real dbt and Postgres: production's table, no row,
                             #   no hook and no grant
    postgres.py              # The Postgres and the dbt profile these three run against
```

## dbt_upload CLI

The `dbt_upload` package provides three subcommands for compiling dbt projects and uploading manifests to S3.

### Subcommands

| Command   | What it does |
|-----------|-------------|
| `compile` | Run `dbt compile` for each project as its image compiles it: in `/app/build/<project>/staged-project`, a copy of the dbt base image's `/project` (its shared macros) with the project's files over it, through `continuo-dbt` as the compile Job's `compile` container runs it, writing the manifest and the compiled code archive (`compiled-code.tar`) to `/app/build/<project>/` |
| `upload`  | Filter manifests (keep models, seeds, snapshots, tests and operations, strip `local_stub`), write each project's `compile-extras.json` with `/compile_extras.py` and the Python that runs dbt, and upload both to `tenants/default/projects/<project>/<release_id>/` in S3, with each node's compiled code under `tenants/default/projects/<project>/<release_id>/compiled/`, one object per member of the archive `continuo-dbt` wrote at compile time, so a validation Job can read a node of this release. Every file it uploads is sealed with the install key in `OBJECT_ENCRYPTION_KEY` (`dbt_upload/sealed_object.py`, a byte-for-byte copy of topology-controller's), as execution-controller seals a compile's outputs; without the key it stops before it uploads anything |
| `load`    | Compile + upload in one step (primary workflow) |

### Usage

The container starts idle (`tail -f /dev/null`). Use `docker exec` to run any subcommand.

`docker-compose.yml` mounts `dbt/projects` at `/app/projects` read-only, so
nothing the container runs writes into your checkout, whichever user owns it.
Each project's compile output (the staged project, `manifest.json`,
`compile-extras.json`) lives in the container under `/app/build/<project>/`.
Any other dbt command run in a project directory writes its `target/` and
`logs/` to the image's `DBT_TARGET_PATH` (`/app/dbt-output/target`) and
`DBT_LOG_PATH` (`/app/dbt-output/logs`). Read a compiled manifest with
`docker exec dbt-compile-and-load cat /app/build/service-1/manifest.json`.

```bash
# Compile + upload (full load)
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload load --projects-dir /app/projects

# Upload only (skip compile) to hetzner
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload upload --projects-dir /app/projects --target hetzner

# Compile only
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload compile --projects-dir /app/projects

# Compile specific projects
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload compile /app/projects/service-1 /app/projects/service-3
```

### S3 Target Profiles

Targets are defined in `targets.yaml`:

```yaml
targets:
  minio:                   # Local development (docker-compose)
    endpoint_url: http://minio:9000
    bucket: continuo
    region: us-east-1
    env: local
    access_key_id: test
    secret_access_key: test

  hetzner:                 # Hetzner Object Storage (production/dev)
    endpoint_url: https://nbg1.your-objectstorage.com
    bucket: continuo-dev
    region: eu-central-1
    env: dev
    # Credentials come from env vars (see below)
```

**Credential resolution order:**
1. Environment variables `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (highest priority)
2. Values in `targets.yaml`
3. If neither is set, the CLI exits with a clear error

**The install key.** `upload` and `load` seal every file with the install key
in `OBJECT_ENCRYPTION_KEY` (standard base64 of 32 bytes), the key the stack's
components open those files with; with no key they stop with
`OBJECT_ENCRYPTION_KEY is required: the baseline's files are sealed with it`.
docker-compose hands the container the key `scripts/ensure-dev-env.sh` wrote
into the repository's `.env`. For another target, pass that install's key.

### Targeting MinIO (local dev)

MinIO credentials are baked into `targets.yaml`. No extra setup needed:

```bash
# Start the container (it idles until exec'd)
docker compose up -d dbt-compile-and-load

# Then run the load
docker exec dbt-compile-and-load \
  uv run python -m dbt_upload load --projects-dir /app/projects
```

### Targeting Hetzner Object Storage

1. Create `dbt/.env.hetzner` (gitignored):

```
AWS_ACCESS_KEY_ID=<your-hetzner-access-key>
AWS_SECRET_ACCESS_KEY=<your-hetzner-secret-key>
OBJECT_ENCRYPTION_KEY=<the install key of that install>
```

2. Run with `--target hetzner`:

```bash
docker exec --env-file dbt/.env.hetzner \
  dbt-compile-and-load \
  uv run python -m dbt_upload load --projects-dir /app/projects --target hetzner
```

Manifests are uploaded to `s3://continuo-dev/dev/manifest/<project-name>/manifest_v{N}.json`.

### S3 Key Structure

```
s3://<bucket>/<env>/manifest/<project-name>/manifest_v{N}.json
```

Each upload increments `N` from the highest existing version (1 if none exist). Example keys for minio after three load runs:

```
s3://continuo/local/manifest/service-1/manifest_v1.json
s3://continuo/local/manifest/service-1/manifest_v2.json
s3://continuo/local/manifest/service-1/manifest_v3.json
```

## How dbt projects work

Each project has its own `Dockerfile`, `dbt_project.yml`, and `profiles.yml`.
`profiles.yml` targets Postgres via `POSTGRES_HOST`/`POSTGRES_PORT`/
`POSTGRES_DB`/`POSTGRES_USER`/`POSTGRES_PASSWORD` env vars (see
`projects/*/profiles.yml`). `base/entrypoint.sh` (which logs the job
parameters — `schedule_name`, `table_name`, `schema_name`, `job_name`,
`project_name` — then runs `dbt run --select $TABLE_NAME`) is the image's
default `ENTRYPOINT`, but execution-controller-created Jobs override `Command`
explicitly (see [Job, not a component](#job-not-a-component) above), so it only
runs when a Job is launched *without* an explicit command — e.g. manual
debugging via `docker run`/`kubectl run`, not the production dispatch path.

Models use direct `SELECT ... FROM a JOIN b USING (id)` SQL so that sqlglot
can extract real cross-project upstream dependencies when the
topology-controller resolves the graph.

### Model metadata

Every project's `dbt_project.yml` declares the required `+meta` (`owner`, `criticality`) under the `models:` key, and `profiles.yml` sets `schema: e2e_schema`. A model's schedule name is its tag: a `+tags` entry in `dbt_project.yml`, or `config.tags` in the project's `models/schema.yml`. These fields are embedded in `manifest.json` by `dbt compile` and consumed by the topology-controller parser. A model with an owner and no tag is a dormant node: it is in the topology with no schedule, and a run started by hand builds it. No other run builds it, with one exception: a run whose task creates the table of a seed or of a Python node again rebuilds the dormant views and materialized views below that node. service-1's `dormant_probe`, a table, is a dormant node no run rebuilds.

## Building

Build the base image first (required once before building any project):

```bash
DOCKER_BUILDKIT=1 docker build -t dbt-base:latest ./base
```

Build the compile-and-load image:

```bash
DOCKER_BUILDKIT=1 docker build -t dbt-compile-and-load:latest -f Dockerfile.upload .
```

Build individual project images:

```bash
DOCKER_BUILDKIT=1 docker build -t service-1:latest ./projects/service-1
DOCKER_BUILDKIT=1 docker build -t service-2:latest ./projects/service-2
DOCKER_BUILDKIT=1 docker build -t service-3:latest ./projects/service-3
```

## Running tests

```bash
# Unit tests (no Docker needed)
cd dbt && uv run pytest tests/test_config.py tests/test_compile.py tests/test_cli.py -v

# Integration tests (requires docker compose up -d minio-init postgres dbt-compile-and-load)
docker exec \
  -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin \
  -e AWS_DEFAULT_REGION=us-east-1 \
  -e S3_ENDPOINT_URL=http://minio:9000 \
  -e S3_BUCKET=continuo -e S3_ENV=local \
  -e POSTGRES_HOST=postgres -e POSTGRES_PORT=5432 \
  -e POSTGRES_DB=continuo_dbt -e POSTGRES_USER=continuo_svc \
  -e POSTGRES_PASSWORD=continuo \
  dbt-compile-and-load \
  uv run --with pytest pytest tests/test_upload.py -v
```


## Producing a release for continuo

`dbt_upload` compiles a dbt project and uploads its filtered manifest to the
canonical S3 key `s3://<bucket>/tenants/<tenant>/projects/<project>/<release_id>/manifest.json`. Uploading
the manifest is one step of shipping a change through continuo's
release check; it does not, by itself, promote anything. To register the change,
build and push the project image, upload the manifest, then `POST /api/v1/releases`
on continuo's public API. Only one object is uploaded per release — the
filtered `manifest.json`. There is no metadata sidecar file, and the
image tag travels in the HTTP request body, not in object storage.

The public release API (`GET /api/v1/live-release`, `POST /api/v1/releases`,
`GET /api/v1/releases/{id}`), its authentication, bootstrap, and polling to a
terminal status are documented in
[Releasing from CI](../deploy/README.md#releasing-from-ci-github-actions).
A runnable reference producer lives at
<https://github.com/carolsimone/continuo-demo>.
