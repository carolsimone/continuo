# `cli/` — the `continuo` CLI
One sentence per line, so git merges edits to different sentences.

The `continuo` CLI is a standalone client of the system, intended primarily for the LLM chat to call.
It is a separate Go module (`github.com/carolsimone/continuo/cli`), deliberately kept outside the parent `go.work`, and emits machine-readable JSON to stdout (human text to stderr).

Hard constraint: the CLI may consume components **only through their public gRPC interfaces**.
It must never import or reuse any backend internal implementation — no `run-controller/*`, `catalog/*`, `pkg/*`, or any domain/service/adapter package.
Its only dependencies are cobra, grpc, protobuf, and the generated stubs of the public `.proto` contracts vendored under `cli/proto/`.
New behavior composes public RPCs client-side; it does not reach into component internals, and even at gen-time the stubs are regenerated from the vendored `.proto` copy, never from a component's source tree.

Every CLI command that starts a run, and `schedule cancel`, sends one UUID `request_id` per invocation (`CONTINUO_REQUEST_ID` when set, otherwise a fresh UUIDv4) to `run-controller`'s `run.v1.RunService`, and retries the command on `UNAVAILABLE` (not for maintenance mode) and `ABORTED` with the same id, so a lost response never starts a second run.
`continuo schedule graph` reads the schedule graph from `RunService`, and its JSON carries the schedule name, its nodes (table, schema, project, node type and `dormant`) and its edges.
`dormant` is true for a node continuo builds that belongs to no schedule.
Only a run started by hand executes such a node, with one exception: a run whose task creates the table of a seed (a full refresh) or of a Python node (mode `replace`) again rebuilds the dormant views and materialized views below that node.
`continuo node list` lists every node the live release builds, one that never ran included (`task_count` 0 and no `last_run_at`), each with its `node_type` and `dormant`, and `--dormant` lists only the dormant nodes.

`schedule set-cron <name> <cron> <timezone> [description]`, `schedule remove-cron <name>`, `schedule pause <name>` and `schedule resume <name>` edit a schedule's cron through `UpsertSchedule` and `DeleteSchedule`.
They are mutating, send no request id, and the client retries them on a plain `UNAVAILABLE` only and returns their `ABORTED` at once: with a version above 0 it is a stale version, which sending the same request again cannot settle, and with version 0 (a first cron) it means other edits saved first on each of the server's three tries, which sending it again can settle.
`set-cron`, `pause` and `resume` read the schedule first (`ListSchedules`) and send the version they read: `pause` and `resume` exit 4 (`conflict`) when another edit saved in between, and `set-cron` reads again and saves once more before it does.
All four exit 7 (`maintenance`) in maintenance mode.
`schedule list` emits each schedule's `cron` (empty while it has none), `version` (0 while it has none), `has_cron`, `paused`, `next_fire_at`, `model_count` and `cron_words` beside its last run.

The `run` group reads and acts on one run by id: `run show` (the run and the status, attempt, failure class and reason and node-lease wait of each task), `run graph`, `run attempts`, `run queries`, `run cancel`, `run rerun`, `run rebase-preview` and `run rebase`.
`run attempts` prints where the time of each attempt went (`telemetry`): its stages and their lengths as `run-controller` returns them, never worked out in the CLI, the times they come from, the attempt's pod and machine, its CPU time, its memory peak, its memory limit and its queries added up per kind.
The memory limit prints only when `run-controller` returns one, so an attempt with no known limit never reads `of 0 MiB`.
It also prints a note for each task of which an attempt was killed for its memory (`memory_notes`, `memoryNote`): how much memory the attempts had and which setting to change; the ui says the same, and `internal/cmd/run/testdata/memory_notes.json` holds the cases of both.
A stage whose length is `unknown` prints no `milliseconds`, and a number that was not measured is left out (`not measured` with `--human`), so neither reads as 0.
`run queries <task-id> <attempt>` prints the query list of one attempt as `run-controller` returns it (`ListAttemptQueries`), with `state`, which says why a list is not there; a missing list is an answer (exit 0), and an attempt that does not exist is `not_found`.
`schedule runs` lists a schedule's completed runs, newest first.
`schedule status <schedule-name>` prints the `run show` shape for the schedule's latest run, `{"run":{...},"tasks":[...]}`, and `{"run":null,"tasks":[]}` for a schedule that never ran.
`run cancel`, `run rerun` and `run rebase` are mutating (the chat asks the user to approve each); `run cancel` cancels one run by id and sends no request id (a second cancel of it changes nothing).
A rebase is two steps: `run rebase-preview` is read-only and prints the `release_id` of the live release with the counts of what would re-execute, and `run rebase` requires that `release_id` (its second positional, after the run id; `[with-changed-upstream]` is an optional third) and is refused with exit 4 (`conflict`) when the live release is no longer that one.

`release notices <release-id>` reads a candidate release's seed reload notices, and `release warnings <release-id>` its release check warnings, from `release-controller`'s `release.v1.ReleaseQuery` (`CONTINUO_RELEASE_CONTROLLER_ADDR`, default `localhost:20056`); both are read-only.
`node full-refresh` takes a repeatable `--acknowledge <schema>.<name>`, sent as `acknowledged_dependents`: an object outside continuo that a seed's full refresh may drop.
The server refuses it on anything but a seed's full refresh (exit 2, `usage`).
`node full-refresh-preview <project> <schema> <table> [source-run-id]`, with the same `--acknowledge` (a chat flag), is read-only: it prints, through `PreviewSingleNodeRun`, the plan `node full-refresh` with the same arguments would create (`tasks`, `refresh_on_schedule`, `drop_semantics`, `replaces_seed_table`), and a run that would be refused as `refused` with the `refusal_code` `node full-refresh` would exit with, so the chat shows the plan before it asks the user to approve the full refresh.
`node data-contract <unique_id>`, `node data-contract-history <unique_id> [limit]` and `node data-contract-diff <unique_id> <from> <to>` read a node's contract through catalog's `GetNodeDataContract`, `ListNodeDataContractVersions` and `GetNodeDataContractDiff`.
`<unique_id>` is `<schema>.<table>`, and all three are read-only.

`erase tenant <tenant-id>`, `erase attempts <task-id>/<attempt>...` and `erase precedents <release-id>/<node-id>...` are failed-log erasure, an admin's command and not one for the chat (each carries the `not_for_chat` annotation): they call the `FailedLogErasure` service of each component that holds such text, in a fixed order (execution-controller, catalog, release-controller, agent-remediation, run-controller; `erase attempts` calls only execution-controller and run-controller, `erase precedents` all but run-controller).
Each takes a required `--reason` and a `--dry-run`, neither a chat flag, sends `CONTINUO_ACTOR` as `x-continuo-user-id`, and sends no request id, since every erase RPC is idempotent.
An attempt argument is split at its first `/` into the task id and a whole attempt number of 0 or more (0 is the first try), and a precedent argument at its first `/` into the release id and the node id.
The command first sends every component the call with `dry_run` set, and a refusal (`FAILED_PRECONDITION`, exit 4) or any other error stops it before anything is erased.
With `--dry-run` it prints those counts and stops; otherwise it sends the real calls in the same order and stops at the first error, its message naming the component, and lists on stderr what the components before it erased, so the same command run again finishes the failed-log erasure.
Its JSON is `{"dry_run":bool,"components":[{"component","failed_log_copies","failure_messages","failure_lines"}],"total":{...}}`, one entry per component in call order.
It reaches execution-controller's public `execution.v1` contract, which execution-controller serves on the port its chart calls internal, at `CONTINUO_EXECUTION_CONTROLLER_ADDR` (`--execution-endpoint`, default `localhost:20058`) and agent-remediation at `CONTINUO_AGENT_REMEDIATION_ADDR` (`--agent-remediation-endpoint`, default `localhost:20054`), and the other three at their usual endpoints.

LLM-friendliness is a requirement, not a nicety.
The CLI is consumed primarily by an LLM, so it must be self-describing:
- Every command MUST populate `Short`, a full `Long` (purpose phrased as user intent → arguments → stdout JSON shape → the `CLIError` codes / exit codes it can return), at least one `Example`, and a clear `Usage` on every flag.
  Machine-readable extras go in cobra `Annotations`: `output_schema` (success-payload field names + types) and `exit_codes`.
- `continuo describe` emits a machine-readable catalog of every command, **derived** from the cobra tree (never a hand-maintained manifest).
  Adding a command means it appears in `describe` automatically; a test enforces that every command carries a non-empty `Long` and an `Example`, and that each `output_schema` matches the JSON the command actually emits.
- The chat sets only the flags a command lists in its `chat_flags` cobra annotation (comma-separated names of its own string or string-array flags, which a test enforces); `describe` marks them `"chat": true`, and marks a flag that may be repeated `"repeated": true`.
  Every other value the chat passes is a positional argument, so an optional value the chat must reach is a bracketed positional or a chat flag.
- The chat makes a tool of every command but `describe` itself and the ones whose cobra annotation `not_for_chat` is `"true"`, which `describe` marks `"not_for_chat": true`; the three `erase` commands have it, and a test fails when any other command does.
- The chat names a tool parameter after each argument, without its brackets, and Anthropic's API refuses every message whose tools hold one name outside `^[a-zA-Z0-9_.-]{1,64}$`, so each argument of a command without `not_for_chat` is one `<name>`, `[name]` or `[<name>]` whose name matches, which a test enforces.
- agent-chat's tests build the chat's tools from a copy of what `continuo describe` prints (`agent-chat/adapters/cliexec/testdata/describe.json`).
  A change to a command, an argument, a flag or a help text changes it: run `make -C cli describe-copy` (it needs `jq`) and commit the copy with the change, or `TestAgentChatsCopyOfDescribeIsWhatTheCLIPrints` fails.
