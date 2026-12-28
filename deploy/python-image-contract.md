# Python image contract

What a domain team's python image must provide to run under continuo.
continuo runs your image as a Kubernetes Job for every run of your
`python-node` nodes: execution-controller writes the Job's recipe, and the
worker creates it; this page is continuo's side of that contract.

The normative specification of what the image must *do* with the environment
below — the harness, the baked contract files, output conformance, the result
block — lives in
[`continuo-python-runtime`](https://github.com/carolsimone/continuo-python-runtime)
under `docs/boundary-contract.md`. Where the two disagree, that document wins.
That contract defines the keys of a node's contract entry, among them
`timeout_minutes`, the node's task timeout in minutes (1 to 10,080; runtime 0.10.0
or later).

For dbt nodes, whose images are resolved and configured differently, see
[`dbt-image-contract.md`](dbt-image-contract.md).

## Image resolution

Unlike dbt images, a python node's image is **not** composed from the project
name. The `image_tag` you send on `POST /api/v1/releases` is a complete registry
reference (`<registry>/<image>:<tag>`), and execution-controller runs it verbatim: no
prefix is prepended, and the project name is not used. `global.teamImagePrefix`
does not apply.

The reference must carry an explicit tag or digest. An untagged reference is
refused permanently, because `:latest` would make the code that actually ran
unidentifiable from the release that promoted it.

The release also names the image's digest (`image_digest`, `sha256:`
followed by 64 lowercase hex digits, as your registry reports it after the
push), and the node's Job runs the repository the reference names by that
digest (`<registry>/<image>@<digest>`), whatever tag the reference carries. A
release without it is refused (`400`). Only a stored release that names no digest runs its image by the reference
alone.

Build your image `FROM` the engine-matched runtime base
(`ghcr.io/carolsimone/continuo-python-runtime-<engine>:<version>`), which sets
the entrypoint, the contract directory, and the import root. One image serves
all of the project's nodes — the harness selects the right one at run time.
The engine is part of the image **name**, not the tag, so the tag position
stays free for an immutable `<version>@sha256:<digest>` pin.

The base is dual-role: the same image serves the release check's validation Jobs
(which execution-controller runs with an explicit `validation-op` command) and your
domain image (whose Job runs the node harness, `continuo-runtime run`). You
never set a command yourself.

## What your container must do

The node's Job, which the tenant's worker creates, runs the command
`continuo-runtime run`, the runtime harness, whatever your image's `ENTRYPOINT`
and `CMD` say: your image must keep the `continuo-runtime` CLI on its `PATH`,
which every image built on the continuo-python-runtime base does. The harness
looks up the node named by `NODE_ID` in the contract files baked into the
image, imports its `script`, runs it, conforms the returned dataframe to the
declared columns, and performs the only write.

## Environment your container receives

| Variable | Meaning |
|---|---|
| `NODE_ID` | The node's identity, `<schema>.<table>`. The harness matches its trailing two dot-separated segments against the contract files in your image. |
| `TABLE_NAME` | The target table. Must match the selected node's `table`. |
| `TARGET_SCHEMA` | The node's declared schema. Must match the selected node's `schema`. There is **no fallback** — `SCHEMA` and `DBT_TARGET_SCHEMA` are dbt names and are deliberately not set. |
| `CONTINUO_NODE_TELEMETRY_FOLDER` | The telemetry folder of a task's pod, `/continuo/telemetry`. The harness of continuo-python-runtime 0.22.0 or later writes there when your script starts and what each query took, and version 0.23.0 or later also each query as it is sent, which continuo reads ("What continuo measures in the pod" in [where-a-nodes-time-goes.md](../docs/where-a-nodes-time-goes.md)). An older one ignores it: the node runs the same, and only these numbers are missing. Not set in a release check. |

Plus the warehouse connection: the login Secret `worker.secretRoles` maps your
project's `warehouse` role to (the company's login for your project, or, in a
fix's release check, its `warehouse_verify` login) is attached to your
container verbatim via `envFrom`, exactly as for dbt images, so the
runtime adapter baked into your image reads the deployment engine's native keys
(`POSTGRES_HOST` / `POSTGRES_DB` / `POSTGRES_USER` / …, or that engine's
equivalents). A missing one fails the node with a `LoadError`.

A `python-api` node may also name a `continuo-api-*` Secret (`secret_ref` in its
contract), which your project's `api_secret` list in `worker.secretRoles` must
name. That Secret is attached through `envFrom` as well, listed before the
login Secret, so its keys reach your container as env vars and a login key of
the same name wins. An explicitly set variable (`NODE_ID`, `TABLE_NAME`,
`TARGET_SCHEMA`) beats both.

`CONTRACT_DIR` and `APP_ROOT` are **not** set by execution-controller — the runtime base
image declares them, because the image owns its own layout.

A `python-csv` node's container also receives what its harness needs to read
the node's CSV source itself, from your project's `csv_source` role in
`worker.secretRoles`: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, which
Kubernetes reads from the keys of the Secret the role names, and
`S3_ENDPOINT_URL` and `AWS_DEFAULT_REGION` as its plain values. continuo names
the Secret and the keys, never the values, and the CSV never passes through
continuo.

The image of any other node never receives S3 credentials.

Nothing of your project is mounted into the pod: your contract files and scripts
travel inside the image itself. Your container mounts these folders, and can
only read them:

| Folder | What it holds |
|---|---|
| `/continuo-bin` | continuo's programs, which a first container of continuo's image copies into the pod |
| `/continuo/secrets` | the Secrets above as files, which `mask`, one of those programs, reads to keep their values out of the log |
| `/continuo/pod-token` | the pod token, a short-lived token for continuo's worker alone, which `mask` keeps out of the log too |

It can also write into one more folder, `/continuo/telemetry`, the telemetry
folder. It starts empty, lies on the machine's disk and is gone with the pod.
Your code should leave it alone.

## Run as a non-root user

The Job's container runs under Kubernetes' Restricted settings: it drops every
Linux capability, forbids privilege escalation, carries the `RuntimeDefault`
seccomp profile and `runAsNonRoot`, and starts in the working folder your image
names. It sets no uid: the user is left to your image, exactly as it is for dbt
images, and it must be a number other than 0, so Kubernetes can check that it is
not root. The kubelet refuses to start an image whose user is a name, or root
(user 0, or no `USER` at all), and every attempt of it fails as `start`
`image_user`. The runtime base already declares `USER 65532:65532`, so a plain
image that only copies files inherits an unprivileged uid and needs no `USER`
line of its own; a `USER` line of your own names a number too. The harness
reads only the contracts and scripts baked into the image and writes solely to
the warehouse, so that uid needs no ownership changes. The root filesystem stays
writable, since your code may write temporary files where it chooses. The e2e
fixture in this repository (`tests/e2e/fixtures/py-probe/Dockerfile`) is the
worked example.

Because the base runs as non-root, a `RUN` step that installs packages cannot
write to site-packages. Switch to root for the install and switch back, so the
image still ends on the uid execution-controller expects:

```dockerfile
USER root
RUN pip install --no-cache-dir polars==1.34.0
USER 65532:65532
```

## Which operations reach your image

Only `run` and `build`, and both dispatch identically. A python node's contract
declares no tests, so `build` — materialize and test in one step — reduces to
the same work as `run`, exactly as `dbt build` does on a model with no tests. A
`test` run skips python nodes entirely and never starts a pod.

## What continuo does with your output

Your container's stdout must end with exactly one sentinel-framed result block
(the harness emits it); every other diagnostic goes to stderr. On a terminal
Job, continuo strips that block from the text log, uploads the log and the
block's JSON to S3 — on success as well as failure — and records both keys on
the run's execution row. A non-zero exit fails the node, and the block's error
class (`ContractError`, `ReadError`, `ScriptError`, `ConformError`, `LoadError`)
is what downstream remediation keys off.
