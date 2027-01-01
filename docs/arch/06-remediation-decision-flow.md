# Remediation Decision Flow
One sentence per line, so git merges edits to different sentences.

> **Status:** load-bearing.
> Describes every branch a **rejected release** can
> take, from the reject reason in `release-controller` to the pull request
> opened by `ui`: which gate drops it, how it is classified, how it is grouped,
> which type and which LLM prompt handle it, how the fix is verified, and when
> the loop stops.
>
> Complements `components/agent-remediation.md` (per-type prose),
> `components/remediation.md` (classifier) and `05-error-classification.md`
> (stream error classes, unrelated to this flow).
> Line numbers drift; the
> function and file names are the stable anchors.

Paths are relative to the repo root unless prefixed `AR/` (`agent-remediation/`).

## 1. End-to-end map

```mermaid
flowchart TD
  REJ["release-controller rejects a candidate release<br/>8 rejection sites, section 2"] -->|"release.rejected:v1"| BIND{"remediation binding<br/>section 3"}
  BIND -->|"dropped"| END1(["no remediation"])
  BIND -->|"forwarded with per-node evidence"| CLS{"remediation classifier<br/>section 4"}
  CLS -->|"emit, or drop: infra or unhealable parse kind"| REQ["heal.triggered:v1<br/>one batch per release per round,<br/>a dropped node marked unfixable"]
  REQ --> ACC["agent-remediation records a remediation<br/>and a worker opens its try, section 6"]
  ACC --> GATE{"preconditions<br/>tries, maintenance, repo"}
  GATE -->|"tries spent"| ESC(["status handed_over, nodes handed over"])
  GATE -->|"maintenance or no repo"| SKIP1(["status skipped or failed"])
  GATE -->|"ok"| GRP["cluster grouping<br/>section 5"]
  GRP --> FIX["per cluster: context steps, then one LLM call<br/>and one pre-flight pass per draft<br/>sections 7 and 8"]
  FIX -->|"edits"| VER["one release check per edited project<br/>the whole release check, no promotion<br/>section 9"]
  FIX -->|"no edits"| SKIP2(["status skipped or failed, nodes handed over"])
  VER -->|"every run passed"| PROP(["status proposed, fix.proposed:v1"])
  VER -->|"a run failed"| RETRY["next try over the whole failing set<br/>until the flow's tries are spent"]
  RETRY --> GATE
  PROP --> UI["ui Remediation tab: user clicks Create PR<br/>GitHub App opens the PR, base main<br/>section 10"]
  UI --> MERGE["user merges, new release promotes"]
```

Each node a human must fix carries a reason code, and a remediation that ends
with such nodes writes one `remediation.handed_over:v1`.
Every decision lives
in a flow file and type files as named steps, and each is recorded in a journal
row (section 15).

## 2. Where a release is rejected (`release-controller`)

Reject codes: `pkg/domain/model/vocabulary.gen.go:70-95`.
Healable set
(`Healable()`, `:152-166`) decides which reasons may start remediation at all.

| # | Site | Condition | `reason` | Healable | Emits `release.rejected`? |
|---|---|---|---|---|---|
| 1 | `handle_compile_result.go` | compile result not ok; first failed container decides | `recipe_refused` when the result says the worker refused the compile's recipe, else `job_out_of_memory` when it says a container of the compile was killed at its memory limit, else a parse-export container (`parse-<ctx>`, `parse-<ctx>-rehearsal`, `parse-<ctx>-check`) gives `parse_rehearsal_failed`; a step that moves the pod's files (the worker's `stage-in` or `stage-out`, `mask-setup`, or `upload` of a compile Job an earlier version created before the upgrade), or a `compile` container that named `compiled_code_unwritten` (the result's `failure_reason`), gives `artifact_upload_failed`; else `compile_failed` | only `compile_failed` | yes (candidate runs only) |
| 2 | `handle_seed_build_result.go` | seed build not ok | `recipe_refused` when the result says the worker refused a recipe (a seed's or the schema Job's), else `job_out_of_memory` when it says one of those Jobs was killed at its memory limit, else `candidate_schema_not_created` when it says the candidate schema could not be created, else `seed_build_failed` | only `seed_build_failed` | yes |
| 3 | `handle_parsed_manifest.go` | parse result `failed` | `invalid_sql`, `unqualified_reference`, `invalid_contract`, `invalid_artifact`, `internal_error` | first two | yes |
| 4 | `handle_parsed_manifest.go` | topology ref zero, artifact missing, checksum corrupt | `internal_error` | no | yes |
| 5 | `handle_parsed_manifest.go` | two nodes claim one relation | `duplicate_table` | yes | yes (identity collisions carry no `per_node`, so no heal trigger) |
| 5a | `handle_parsed_manifest.go` | a node of the check's own project asks for more than the maximum Job size a worker told | `job_size_over_maximum` | no | yes (`failing_nodes`, no `per_node` and no `stage`) |
| 6 | `handle_parsed_manifest.go` | changed node's upstream absent from candidate topology | `unbuildable_cross_project_upstream` | no | yes (payload has no per-node data) |
| 7 | `handle_validation_result.go` | any failing node or aggregate not ok | `recipe_refused` when the result says the worker refused a recipe (a node's or the schema Job's), else `job_out_of_memory` when it says one of those Jobs was killed at its memory limit, else `candidate_schema_not_created` when it says the candidate schema could not be created, else `upstream_build_from_prod_failed` when every failed node is an unchanged upstream built from its production table (`build_from_prod`) or a table production lacks that the check rebuilt from its own code (`ValidationPlan.Missing`), else `validation_failed` | only `validation_failed` | yes |
| 7a | `handle_table_check_result.go` | a table check Job failed, or one answered nothing for a table it was asked about, so the check cannot learn which tables production holds | `recipe_refused` when the result says the worker refused a table check Job's recipe, else `job_out_of_memory` when it says one was killed at its memory limit, else `production_tables_not_checked` | no | yes (stage `table_check`, no `failing_nodes`, no `per_node`) |
| 7b | `handle_table_check_result.go` | a rebuilt node of the plan the table check fixes (a table production lacks included) has an upstream absent from the candidate topology | `unbuildable_cross_project_upstream` | no | yes (payload has no per-node data) |
| 8 | `handle_parsed_manifest.go` | a fix's release check with empty topology | `nothing_to_validate` | no | no, only `release_check.finished` |
| 9 | none in Go | `upgrade_interrupted` appears only in a migration comment | `upgrade_interrupted` | no | not found |

A fix's release check never emits `release.rejected`: `emitReleaseRejected` returns
early when the check kind is not `candidate` (`finish.go:76`).
A failed
fix's release check ends as `failed`, not `rejected`.

### `release.rejected:v1` payload, by shape

Encoder: `release-controller/adapters/serialization/release_rejected.go`.

| Shape | Notable keys | `per_node` fields |
|---|---|---|
| parse | `stage=parse`, `error_detail` | `node_id, status, kind, detail, file_path, project, node_type` |
| compile | `stage=compile`, `error_detail` | `node_id, status, dbt_log_uri, run_results_uri` (no `file_path`; remediation reads it from the dbt log) |
| seed_build | `stage=seed_build`, `candidate_schema` | adds `file_path`, `project` |
| validation | `stage=validation`, `aggregate_status`, **no `error_detail`** | adds `candidate_artifact_uri, node_type, file_path, project, validation_op, changed_ancestors[]` |
| duplicate_table | no `stage`, `error_detail` | `node_id, project, file_path, node_type, relation_id, other_project, other_file_path` |
| unbuildable upstream | `release_id, reason, error_detail` only | none |

The validation shape carries no `error_detail`, by design: its evidence is per
node.
execution-controller sends an error text for the whole leg only when a setting,
a memory limit or the candidate schema stopped it, so release-controller writes
the stored `fail_detail` (public name `reject_detail`) of a validation, compile or
seed rejection from the topology: the nodes that failed with their project, how
many more were skipped because an upstream failed, and the changed upstream
nodes that did not fail (validation: stored only, never on the event; seed and
compile: also on the event's `error_detail`).
The why of each node stays in its
dbt or runner log and, for a validation node, in its result's `detail`.

`validation_op`, a value of the contract's `validation_op` vocabulary, says
how the validation leg prepared each node: `build_from_sql` (by the project's own dbt or the validation runtime),
`build_from_columns`, `check_binds`, or `build_from_prod` for an unchanged
upstream built empty from its production table, a dormant node included.
A
build from production that fails failed on its production table, not on the
release's code, and `release.DecideValidationRejection` decides the rejection
from that.
A table production lacks, which the release check rebuilt from its own
unchanged code (`ValidationPlan.Missing`), counts the same way.
When only such upstreams failed, the reason is
`upstream_build_from_prod_failed`, `failing_nodes` names those nodes, and the
detail is `Could not build <ids> from their production tables. Run them, then
release again.` (`from its production table` and `Run it` for one node), then,
for the tables production lacks, `Could not build <ids> from their code, and
production has no tables for them. Run them, then release again.` (`from its
code`, `no table for it` and `Run it` for one node).
`<ids>` names up to five nodes in id order and counts the rest (`a, b, c, d, e
and 7 more`).
When a node built from the release's code failed
too, the reason stays `validation_failed`, those upstreams leave `failing_nodes`,
and the detail ends with those sentences.
`failing_nodes` is sorted by id.

### Where `changed_ancestors` and `project` come from

`handle_validation_result.go` stamps every failing validation node.
`project`
and `file_path` come from the candidate topology.
`changed_ancestors` comes
from `release.ChangedAncestors(topo, nodeID, changedSet)`
(`domain/release/topology_walker.go`): a breadth-first walk over
`UpstreamUniqueIDs`, across project boundaries, keeping ancestors in the
changed set, each with its `project`, `file_path` and minimum hop `depth`.
The
changed set is `DerivedChangedNodeIDs(topo, live)`: candidate nodes whose
content hash differs from the live release, or that are new.
Removed nodes are not
included, and neither is an `unknown-external` node, which has no content and is never
changed.
An empty live release makes every other node changed.

## 3. Binding: what `remediation` forwards

`remediation/adapters/redis/release_rejected_binding.go`.
`release.rejected:v1`
uses this handler, with the tenant its `tenant_id` field names (the default
tenant when it names none).
`round.requested:v1`
(`round_requested_binding.go`) decodes its envelope and passes the
`rejection` it carries to the same code, stamped with its round and stored
under the envelope's tenant.

```mermaid
flowchart TD
  M["release.rejected message"] --> P{"payload present and decodes?"}
  P -->|"no"| DL(["ErrPermanent, dead-letter"])
  P -->|"yes"| SH{"shadow flag?"}
  SH -->|"true"| D1(["dropped, never set by release-controller"])
  SH -->|"false"| R1{"reason declared in the contract<br/>and not healable?"}
  R1 -->|"yes"| D2(["dropped"])
  R1 -->|"no"| ST{"stage"}
  ST -->|"parse, compile, seed_build, validation"| F["forward as that source"]
  ST -->|"empty"| RE{"reason in compile_failed, seed_build_failed,<br/>validation_failed, duplicate_table?"}
  ST -->|"unknown non-empty"| D3(["dropped"])
  RE -->|"yes"| F
  RE -->|"no: an empty or undeclared reason"| D4(["dropped"])
  F --> N["per_node entries with status failed become evidence,<br/>except a validation_op of build_from_prod"]
  N --> Z{"any failed node?"}
  Z -->|"no"| D5(["nothing recorded"])
  Z -->|"yes"| C["classifier"]
```

The binding drops every reason the `reject_reason` vocabulary declares and
marks not healable (`parse_rehearsal_failed`, `artifact_upload_failed`,
`invalid_contract`, `invalid_artifact`, `internal_error`, `unbuildable_cross_project_upstream`,
`nothing_to_validate`, `upgrade_interrupted`, `upstream_build_from_prod_failed`,
`production_tables_not_checked`, `candidate_schema_not_created`, `recipe_refused`, `job_out_of_memory`, `job_size_over_maximum`) before it reads a node, so such a rejection leaves no decision row, only a DEBUG log
line naming its release, stage and reason (`release rejection has no failed
node to classify`, which every rejection that yields no failed node logs).
An
empty reason,
or one this build does not declare, goes on to the stage check.
`ClassifyParse`
drops a parse node whose kind is not healable (`parse:not_healable`).
Only a
producer newer than this build reaches that drop: topology-controller reports
failed nodes only for the two healable kinds (`candidate_manifest_handler.py`
builds a `FailedNode` only from `UnqualifiedTableReferenceError` and
`InvalidCompiledSqlError`), and release-controller forwards each node's kind
as it receives it (`handleParseFailed`).

## 4. Classifier

`remediation/service/handlers/classify.go` and
`remediation/domain/failure/classify.go`.
One decision row is recorded per node,
for emit and drop alike; the natural key `(source, release_id,
round, node_id)` with `ON CONFLICT DO NOTHING` makes redelivery a
no-op.

```mermaid
flowchart TD
  E["node evidence"] --> S{"source"}
  S -->|"duplicate_table"| DT["logic, emit<br/>logic:duplicate_table"]
  S -->|"parse"| PK{"kind healable?<br/>invalid_sql or unqualified_reference"}
  PK -->|"yes"| PL["logic, emit<br/>logic:kind"]
  PK -->|"no"| PD["unknown, DROP<br/>parse:not_healable<br/>unfixable: classifier_unhealable_parse"]
  S -->|"compile, seed_build, validation"| LG["fetch dbt log from S3<br/>missing log is empty text"]
  LG --> RR{"run_results_uri set and parses?"}
  RR -->|"yes"| ST{"structured status"}
  ST -->|"fail"| TF["test, emit<br/>test:status_fail"]
  ST -->|"other"| MSG["classify the message text"]
  RR -->|"no"| TXT["classify the log text"]
  MSG --> NEEDLES
  TXT --> NEEDLES
  NEEDLES{"first needle match wins"}
  NEEDLES -->|"1 infra"| INF["infra_transient, DROP<br/>connection refused, could not connect to database,<br/>oomkilled, imagepullbackoff, back-off pulling image,<br/>invalidaccesskeyid, accessdenied<br/>unfixable: classifier_infra"]
  NEEDLES -->|"2 test, text path only"| TST["test, emit<br/>failure in test, configured to fail if"]
  NEEDLES -->|"3 logic"| LGC["logic, emit<br/>does not exist, compilation error, syntax error,<br/>depends on a node named, type mismatch, is ambiguous"]
  NEEDLES -->|"4 none"| UNK["unknown, emit<br/>unknown:unmatched, or unknown:log_unavailable if blank"]
```

Notes:

- Compile with an empty `file_path` extracts the path from the log.
- The structured path has no test-needle step.
- **Signature** (`signature.go`): `sha256(category|normalized message)`.
  The
  message is lowercased, the echoed `LINE n:` statement is cut, and
  `candidate_<x>`, UUIDs, timestamps, row counts, line and column numbers and
  leftover digits are replaced by placeholders.
  Two nodes failing the same way
  therefore share a signature even across different schemas.
- **Emit rule** (`classify_rejection.go`): a node joins the batch when its
  decision row was newly inserted, whatever the decision.
  A dropped node is
  carried marked `unfixable`, with the reason `classifier_infra` (an infra
  needle) or `classifier_unhealable_parse` (`parse:not_healable`) and what
  failed as its detail: the failure's key error line (the excerpt, capped at
  4 KiB; the parser's detail for a parse node), or the matched rule when the
  classification holds no line.
  The matched rule stays in the node's `reason`
  and in its `classification_decision` row.
  One `heal.triggered:v1` per release per
  round, carrying every newly recorded node, stored under the tenant of the
  consumed message.
  If no node is newly recorded, no event is written.
- Event id: `uuid5(ns, releaseID)` for round 1, `uuid5(ns, releaseID|round|N)`
  for later rounds.
  The transaction commits decisions and the outbox row
  together.

### `heal.triggered:v1` payload

The entry carries the envelope (`event_id`, the outbox row's id; `tenant_id`;
`occurred_at`; `producer` `remediation`; `schema_version` `1`) beside
`payload` and `outbox_entry_id`.
Payload top level: `source, release_id,
round, repo, commit_sha, code_bundle_uri, classified_at, nodes[]`.
Node: `node_id, relation_id, category, error_signature, reason, error_excerpt,
dbt_log_uri, candidate_artifact_uri, file_path, project, node_type,
other_project, other_file_path, changed_ancestors[]` and, on a dropped node
only, `unfixable` (`{reason, detail}`).
`source` is the first recorded node's
source, a value of the `remediation_source` vocabulary.

## 5. Grouping the failing set (`AR/domain/cluster`)

Production call (`AR/service/runner/try.go`, `groupClusters`):
`coalesceUpstream(Group(nodes, view, CrossProjectCause{}, SharedUpstreamCause{}))`.
`Group` runs the strategies **in that order**, then turns every unclaimed node
into an independent cluster.
It uses the trigger only, with no I/O.

```mermaid
flowchart TD
  F["failing nodes with project and changed_ancestors"] --> X1["CrossProjectCause runs first"]
  X1 --> X2{"node has a changed ancestor in a DIFFERENT project?<br/>empty project on either side never matches"}
  X2 -->|"no"| REST1["unclaimed"]
  X2 -->|"yes"| X3["assign to nearest such ancestor<br/>fewest hops, ties by smallest id<br/>ignores error signature, no minimum size"]
  X3 --> X4{"cluster made only of dbt-test nodes?"}
  X4 -->|"yes"| REST1
  X4 -->|"no"| CX(["cluster kind cross_project_upstream"])
  REST1 --> S1["SharedUpstreamCause runs second"]
  S1 --> S2{"signature non-empty and group of 2 or more?"}
  S2 -->|"no"| REST2["unclaimed"]
  S2 -->|"yes"| S3["per ancestor in ascending id order, skipping an ancestor with no project:<br/>unclaimed members descending from it<br/>cluster only if 2 or more members"]
  S3 --> S4{"all dbt-test members?"}
  S4 -->|"yes"| REST2
  S4 -->|"no"| SH(["cluster kind shared_upstream"])
  REST2 --> IND(["one independent cluster per node, sorted by node id"])
  CX --> CO["coalesceUpstream: clusters naming the same target merge,<br/>any cross-project member makes the merged cluster cross-project"]
  SH --> CO
```

Only three kinds exist: `independent`, `shared_upstream`,
`cross_project_upstream`.
Parse, compile, seed, duplicate-table, python and csv
are **not** kinds; a flow type selects them by trigger `source` plus `node_type`
(section 7).

An all-test cluster is never a fix target: a test binds again once the model it
guards is fixed, and a wrong test is a human edit.
Members fall through to
independent clusters, where no type matches a `dbt-test` target and the node is
handed over with `no_type`.

## 6. Accepting a trigger and opening a try (`AR/service/runner`)

The consumer of `heal.triggered:v1` hands each trigger to
`Runner.Accept`, which records it as a **remediation** (one per tenant, release
and round) and returns.
A worker then drives the remediation one committed step
at a time (section 15).

### Preconditions, evaluated in order

| Condition | Outcome |
|---|---|
| round below 1 | treated as round 1 |
| no failing node | acknowledged, nothing written |
| trigger already processed (message id or outbox id) | ACK, nothing written |
| a remediation of the round that runs or is done, or the release has a later round | message completed, nothing started |
| a remediation of the round that is a `system_failure` (a redrive of its dead letter) | resumed from the try and step it stopped at |
| nodes the trigger marks `unfixable` | kept: each is handed over with its classifier code, no model call |
| terminal tries in this round at or above the flow's `tries` (3 in `rejected-release`) | the round's hand-over row (try 0), status `handed_over` for all nodes, **no model call** |
| maintenance mode on | a skipped try, status `skipped`, no model call |
| `repo` empty | status `failed` (code `no_repository`), no model call |

The try number is the count of the round's terminal rows (not `generating`
or `verifying`, and not the round's hand-over row), plus 1, so it restarts at 1
in each round.
The budget applies per release per round.

### Per-cluster outcome

| Condition | Outcome |
|---|---|
| independent cluster, `node_type` is `dbt-test`, or no type matches | members `skipped` with `no_type` when the try opens |
| a context step declines (no source, no file path, no repository mapping, a file over the reader's cap) | cluster ends by its shape with `declined` |
| the model provider refuses the prompt step's request (a Model refusal), in any draft | cluster ends by its shape with `model_refused`, and the request is not sent again |
| step error (model, a non-404 read, an answer cut off at the token limit or with no call of the tool) | counted as a failure of the step and run again; five in a row end the remediation as a `system_failure` |
| cluster `shared_upstream` ended without a draft | **fallback**: each member becomes a cluster of its own |
| cluster `cross_project_upstream` ended without a draft | members `skipped` ("change lives in project X; own-project fix cannot ship before it"), **no fallback** |
| the last draft refused by pre-flight | members `failed`, `drafts_spent`, first finding as the reason |
| draft with no edit that passed pre-flight | members `failed`, `declined` |
| draft with edits that passed pre-flight | cluster `checked`; the try's confidence is the minimum across clusters |

After all clusters:

| Condition | Outcome |
|---|---|
| no checked cluster | the try's fix row settled, `skipped` if every node skipped, else `failed` |
| a cross-cluster check finds something (`edits_map_to_a_project`, `no_path_edited_twice`, `one_manifest_kind`), or the gate refuses the drafts at submit | fix row `failed`, each drafted member `unverifiable_edits`, try `failed`, the next try opens |
| every cross-cluster check passed, and check approval is on | status `awaiting_approval`: the try waits for a person's Run the check or Reject (section 9) |
| the gate submitted its runs | status `verifying` |

### Fix statuses

`generating`, `awaiting_approval`, `verifying`, `proposed`, `skipped`, `failed`, `handed_over`
(`AR/domain/fix/fix.go`).
There is no `ready`, `unverifiable` or
`exhausted` status.

### Repo gating

`PROJECT_REPO_MAP_PATH` maps project name to repository path.
With no entry the
context steps that read source decline the cluster ("project has no repository
path mapping"); an edit with no mapping is refused by the cross-cluster check
`edits_map_to_a_project`.
An empty or unreadable map file yields an empty map
and the same result for every project.

## 7. Types

Each cluster is matched to the first type, in the flow's `types` order, whose
`match` selects its cluster shape, the trigger's source and the target node's
type (`AR/domain/flow`, `Match.Selects`).
The built-in types are the files
under `AR/files/types/`.

```mermaid
flowchart TD
  C["cluster"] --> K{"cluster kind"}
  K -->|"shared_upstream"| SU["type shared-upstream<br/>dbt only, ignores source"]
  K -->|"cross_project_upstream"| CS["type cross-project-upstream<br/>dbt only, ignores source"]
  K -->|"independent"| SRC{"trigger source"}
  SRC -->|"parse"| PN{"node_type"}
  PN -->|"python-node"| PPF["type python-parse"]
  PN -->|"python-csv, python-api"| PS["no type matches:<br/>handed over, no_type"]
  PN -->|"anything else"| PF["type dbt-parse"]
  SRC -->|"compile"| CF["type dbt-compile"]
  SRC -->|"seed_build"| SF["type seed-build"]
  SRC -->|"duplicate_table"| DF["type duplicate-table"]
  SRC -->|"validation"| VN{"node_type"}
  VN -->|"python-node, python-api"| PVF["type python-validation"]
  VN -->|"python-csv"| CVF["type csv-validation"]
  VN -->|"anything else"| VF["type dbt-validation<br/>two LLM calls per draft"]
```

### Evidence each type reads

| Type | Reads |
|---|---|
| dbt-compile | offending file and sibling `.yml`/`.yaml` plus `dbt_project.yml` from GitHub at the commit; dbt log; precedents. No code bundle yet. |
| dbt-parse | same files; the parser's error excerpt instead of a dbt log |
| seed-build | the CSV only; dbt log; precedents. Path from trigger, else promoted graph. |
| duplicate-table | the **changing claimant's** file and, through `model_rename` over a checkout, every file of its project that names it (its `models:` properties entry, each `ref('<name>')`); the competing claimant is named, never read. A claimant in another team's repo gives a 404 and a decline. Python and seed claimants are declined, and so is a model with no `continuo.entity`/`continuo.grain` in a project whose other models declare one. |
| dbt-validation | candidate SQL from S3 (dbt's own compiled SQL of the node, as its project's compile Job stored it); dbt log; real source from the S3 code bundle (GitHub fallback); own-change diff against the promoted version (capped 8192 bytes); the 3 nearest changed ancestors diffed against their promoted versions; recent upstream history; precedents |
| shared-upstream, cross-project-upstream | ancestor source from the code bundle; ancestor location from trigger topology, else promoted graph (a brand-new ancestor cannot be located and is declined); ancestor's diff; members with errors; precedents from the **first member's** signature |
| python-validation, python-parse | whole-repo tarball; ODCS contract file verbatim; runner log; contract entry from the bundle; the node's current contract; upstream changes; the image's package list; precedents |
| csv-validation | as python-validation; the log names the missing header columns |

Every type also reads the earlier tries at the failure (`previous_tries`, section
15).
The runner is the only cleaner of model input: it replaces each
credential, private key and email address in every text the model is shown with
a numbered placeholder, and puts a value back into the draft only where the code
showed it (section 15, "What reaches the model").

## 8. LLM calls and prompts

Every provider makes **one request per call** that offers the prompt step's tool
(`AR/adapters/llm/`).
The OpenAI providers (`openai`, `openai-compatible`) force the tool and make one
plain request, `max_tokens` 16000, bounded by 120 seconds.
The Anthropic provider supports the current Claude models (Haiku 5.5, Sonnet 5.5,
Opus 5.5 and Fable 5.2), which refuse a forced tool: it offers a `strict` tool with
`tool_choice` `auto`, asks for adaptive thinking at effort `high` with its summary
streamed, allows
`max_tokens` 64000 and streams the answer, stopping a request that sends no data
for 60 seconds.
A Model refusal (`stop_reason` `refusal`) hands the cluster over with
`model_refused` and is not sent again; an answer cut off at the token limit or with
no call of the tool fails the step, which runs again
(`docs/arch/components/agent-remediation.md`, "LLM Integration").
There is no tool-using loop; the model cannot read
anything it was not handed.
A Redis cache keyed `sha256(model|idempotencyKey|request)`
wraps a prompt logger (a cache hit logs nothing).
The idempotency key is derived
from the remediation, try, cluster and draft.

### Prompt catalog

| Prompt step | Calls per draft | System prompt (`AR/domain/prompt/`) | Tool and output |
|---|---|---|---|
| dbt-compile | 1 | `compileFixSystemPrompt`: pick ONE shown file, return its COMPLETE content; never `ref()` or `source()`; unsure means unchanged with low confidence | `propose_fix`: `target_file, proposed_content, rationale, confidence` |
| dbt-parse | 1 | `parseFixSystemPrompt`: same rules, goal "so the SQL parses"; schema-qualify tables | same as compile |
| seed | 1 | `seedFixSystemPrompt`: COMPLETE corrected CSV; change only what the error needs; **do not invent data values**; uninferable means unchanged with low confidence | `propose_fix`: `proposed_content, rationale, confidence` |
| duplicate-table | 1 | `modelRenameSystemPrompt`: the model moves, in the same schema, to the name `model_rename` chose (`<name>_v2`, or the next free version); return the model's file at its new path, unchanged unless it names the model, and every other file shown with the model renamed; change nothing else | `updated_files[{path, content}], rationale, confidence` |
| dbt-validation, call 1 | 1 | `systemPrompt`: fix so validation passes "without weakening tests or contracts"; COMPLETE SQL; physical `schema.table` names, never `ref()`/`source()`; do not invent columns; **treat upstream change diffs as the most likely root cause**; weigh precedents | `propose_fix`: `proposed_sql, rationale, confidence, suspected_root_cause_node` |
| dbt-validation, call 2 | 1 | `sourceFixSystemPrompt`: apply the step-1 diagnosis to the real source, preserve formatting, config block and macros; never introduce `ref()`/`source()`; cannot apply safely means original unchanged with low confidence. **No precedent bullet.** | `propose_fix`: `proposed_sql, rationale, confidence` |
| upstream (shared-upstream) | 1 | `upstreamFixSystemPrompt`: correct the changed model so every listed downstream model validates, typically by restoring a removed or renamed column, without reverting unrelated parts; COMPLETE SQL of the changed model only | `propose_fix`: `proposed_sql, rationale, confidence` |
| upstream (cross-project-upstream) | 1 | the prompt above **plus `crossProjectClause`** (below) | same |
| python-contract | 1 | `pythonContractFixSystemPrompt`: change ONLY declared reads' SQL, `output_columns` and config; never schema, table, script, owner, schedule, criticality, `secret_ref`; keep every read; other nodes byte-for-byte; no weakening a column type or dropping a column to pass; do not repeat a rejected earlier try | `propose_python_fix`: `updated_files[{path,content}], rationale, confidence` |
| python-contract, python-api node (no reads) | 1 | rewrite of the above by `noReadsSystemPrompt`: the node declares no reads, scope shrinks to `output_columns` and config, and "never add a read" | same |
| python-parse | 1 | `pythonParseFixSystemPrompt`: change ONLY the reads' SQL so each parses and every relation is qualified; do not invent a schema | same |
| csv-contract | 1 | `csvContractFixSystemPrompt`: **the CSV file is the source of truth**; correct the contract to the file's header; the `csv` read key may be re-pointed but never deleted | `propose_csv_fix`: same fields |

The only two **conditional system-prompt clauses** in the whole agent are
`crossProjectClause` and the python no-reads rewrite.
Every other conditional is
a section of the user message that is omitted when empty: own-change diff,
release-upstream diffs, recent upstream history, precedents, earlier tries,
runner log.

### `crossProjectClause` (`AR/domain/prompt/upstream.go`)

Appended iff the cluster kind is `cross_project_upstream`:

> The failing downstream models live in other projects and cannot change in this
> release: a fix in their own project can never ship before this change.
> Repair the changed model so it keeps what it now produces AND keeps the column
> or relation the downstream models read — keep both, typically by selecting the
> old name alongside the new one.
> Do not revert the change and do not edit the
> downstream models.

Consequence: on a cross-project break the fix **adds the old name beside
the new one**; it does not revert.
The PR rationale says so (section 10).

### Precedents

Stored in catalog's graph as `FailurePrecedent` nodes with signature, resolution
(version or fix) and PR provenance.
Retrieved by `GetPrecedents` (limit 10,
by error signature first, then by category and reason if empty), ranked resolved
first then newest.
The same release and node is filtered out.
The first 5
resolved precedents render with full diff and PR URL; the rest are one-liners.
A precedent a human amended before merge is labelled as such.
Every system
prompt except dbt validation step 2 tells the model to weigh them "only where
[they] fit the code you are shown".

### Output checks after the model answers

The model's answer is a draft.
Every check below is a pre-flight check of the
type, run over a patched checkout, and every finding of one pass reaches the
model in its revision (section 15, "Drafts").
A cluster whose last draft is
still refused ends by its shape with `drafts_spent`.

| Type | Check | On a finding |
|---|---|---|
| dbt-compile, dbt-parse, duplicate-table | `target_file_was_shown` accepts only a shown file (unambiguous suffix match tolerated; empty target allowed only when exactly one file was shown) | finding, a revision |
| duplicate-table | `rename_matches_plan`: the draft moves the old path to the planned new path, edits no file but the plan's references, and, written over a checkout, leaves no file of the project naming the old model (read by the same finder as `model_rename`) | finding, next round |
| every type but the python and csv ones | `content_changed`: the draft has an edit, and it is not empty, nor, for an edit that moves no file, equal to the file it was read from | finding, a revision |
| every type but the python and csv ones | `confidence_not_low` | finding, a revision |
| dbt-validation | call 1 gave no SQL | a draft with no edit, so `content_changed` finds it |
| dbt-validation | call 2 gives an empty, unchanged or low-confidence answer | the answer is the draft's one edit whatever it holds, and `content_changed` and `confidence_not_low` judge it |
| python-validation, python-parse, csv-validation | `contract_paths_inside_folder` (no files; path outside the contract dir; duplicate paths); `yaml_reads`; `declared_once` (a node no longer declared exactly once); `node_identity_unchanged` (node removed, or id, script, kind, owner, schedule, criticality or `secret_ref` changed); `reads_kept` or `csv_read_kept`; `no_new_secret_ref`; `contract_packages` (the packaging tool refuses the contract) | finding, a revision |
| python-validation, python-parse, csv-validation | sibling node failed in the same release and contract dir (`failing_siblings`) | the cluster is declined: "fix both nodes together" |
| shared-upstream, cross-project-upstream | an empty or unchanged answer, or a low-confidence one | finding, a revision; in the last draft the cluster ends by its shape: shared members fall back to clusters of their own, cross-project members are skipped |

`confidence` is a free-form string; anything not `low` or `high` is treated as
medium.

## 9. The release check of a fix (`AR/service/steps/gate`, `AR/service/runner`)

A draft becomes a fix, offered for review, only after it passes the release check.

```mermaid
stateDiagram-v2
  [*] --> generating : the try's in-flight row, before the first model call
  generating --> verifying : edits checked, release checks submitted
  generating --> awaiting_approval : edits checked, check approval on
  awaiting_approval --> verifying : Run the check, release checks submitted
  awaiting_approval --> failed : Reject (check_rejected), or a system failure
  failed --> awaiting_approval : a redrive reopens a system failure of a waiting try
  generating --> skipped : no edits, all skipped
  generating --> failed : no edits, a check or the gate refused the drafts, or a system failure
  generating --> handed_over : tries spent
  verifying --> proposed : every release check passed
  verifying --> failed : a release check failed, or timeout
  failed --> generating : the next try opens a new fix row, or a redrive reopens a system failure
  proposed --> [*] : fix.proposed:v1
  skipped --> [*]
  handed_over --> [*]
```

- **Submission.**
  The gate `release_check` submits one release check per edited
  project. dbt: edits become a deterministic `source-overlay.tar.gz` uploaded
  to `<project>/<checkId>/`; python: the packed `odcs-bundle.json`.
  Its id is
  `CheckID(release, project, round, try)` (`AR/service/steps/gate/check_id.go`),
  `verify-<release>-<project>-r<round>-t<try>`, at
  most 52 characters, so resubmission is idempotent.
  Each check carries the
  failing release's image tag and `VerifiesReleaseID`.
- **What a check does.**
  The full compile, parse, seed and validate path with the
  overlay applied, **without promotion**.
- **Check approval.**
  With `agentRemediation.approveBeforeCheck` on
  (`AGENT_REMEDIATION_APPROVE_BEFORE_CHECK`), nothing is submitted until a person
  answers: the try and its fix row wait as `awaiting_approval`, the fix row
  showing the drafts, with no deadline and claimed by no worker.
  The release
  page's Run the check submits them as above; Reject fails the fix row, hands each
  drafted node over with `check_rejected` and ends the remediation, with no
  next try.
  The answer is recorded once on the fix row (`check_approval`,
  `check_approval_by`, `check_approval_at`) through
  `RemediationFixes.AnswerCheckApproval`, and kept whatever the row becomes.
- **Gate poller.**
  Polls every 15 s (`RELEASE_CHECK_POLL_INTERVAL`), times out at
  80 min: 20 min (`RELEASE_CHECK_TIMEOUT`) plus the machine timeout, 60 min
  (`JOB_MACHINE_TIMEOUT_SECONDS`).

| Gate observation | Outcome |
|---|---|
| any release check `failed` | fix row `failed`, `verify_error` recorded, try `failed`, the next try opens |
| all release checks terminal, none failed | the `pull_request` output: `proposed`; `fix.proposed:v1` enqueued in the same transaction |
| release checks still queued or running | wait; a release check is timed out only 80 min after it **activated**, so a queued one never times out |
| status read errors | not a failure until 80 min after the gate step started; five failed polls in a row end the remediation as a `system_failure` |
| compare-and-set misses | no-op, nothing emitted |

- **Retry.**
  The next try opens from the remediation's stored trigger over the
  whole failing set, once the failed fix row is committed, so the try
  count and the budget are correct.
- **Failure feedback.**
  The verify error reaches the model in every type: the
  `previous_tries` step shows the last 3 earlier tries at a cluster's failure,
  with the diffs they applied and why each was refused (section 15).

## 10. Fix to pull request (`ui`)

```mermaid
sequenceDiagram
  participant U as user
  participant UI as ui Remediation tab
  participant GH as GitHub App
  U->>UI: Create PR on a proposed fix
  UI->>UI: BeginPullRequest claims the fix per owning project
  UI->>UI: fetch edited files from S3
  UI->>GH: compare the edited files at the fix commit_sha and on main
  UI->>GH: create branch remediation/release/roundR/tryT/project from main's head
  UI->>GH: commit files, open PR with base main
  UI->>UI: RecordPullRequest
  GH-->>U: PR "[remediation] fix node (release X)"
```

- Route: `POST /api/remediation/fixes/:id/pull-request`
  (`ui/src/server/routes/remediation.ts`).
  Returns 503 unless the GitHub App
  (`GITHUB_APP_ID`, `GITHUB_APP_INSTALLATION_ID`, `GITHUB_APP_PRIVATE_KEY`) is
  configured.
  A personal access token cannot open the PR.
- Base branch is hard-coded `main`; the head branch is cut from `main`'s head
  once every file the fix edits is the same at the fix's `commit_sha` and on
  `main`.
  A file that changed on `main` refuses the pull request, naming the file,
  so a fix never overwrites a newer version.
- One PR per owning project.
- Body (`ui/src/server/routes/pr-body.ts`): nodes, release, error signature,
  model, confidence, files changed, the diff, then the rationale, then a
  footer "review before merge".
- Rationale (`AR/domain/fix/rationale.go`, `ComposeRationale`) is built
  from facts, not from the model: the failure and its error line (data values
  redacted), for validation the upstream changes of this release, the edited
  path, **for cross-project clusters one line per consumer: "lives in project S
  and cannot change in this release; this edit keeps the contract it reads.
  Moving it to the new shape is a follow-up for project S."**, then the model's
  one-sentence note.

## 11. Rounds, retries and the stop conditions

| Limit | Where | Value |
|---|---|---|
| tries per release per round | `agent-remediation`, the flow's `tries` | 3, then status `handed_over` |
| rounds per release | `release-controller`, `MaxRounds` (`domain/releasecheck/check.go`) | 3 (the rejection plus 2 retries), then `ErrRoundsExhausted` |
| release check timeout | `RELEASE_CHECK_TIMEOUT` plus `JOB_MACHINE_TIMEOUT_SECONDS`, the machine timeout | 20 min plus 60 min |

The `remediation` component never counts rounds and has no hand-over path: it
records each node as emit or drop, and forwards both, a dropped node marked
`unfixable`.
A new round is user-initiated through `RetryRemediation`
(`release-controller/service/handlers/retry_remediation.go`), which requires the
release `rejected`, kind `candidate`, a healable reason, a stored payload,
rounds below 3, the current round to have a fix row, and no open fix.
It writes the stored rejection, unchanged, with the next round on
`round.requested:v1`.

## 12. Not remediable, and why (quick reference)

| Situation | Dropped at |
|---|---|
| `parse_rehearsal_failed`, `artifact_upload_failed`, `invalid_contract`, `invalid_artifact`, `internal_error`, `upstream_build_from_prod_failed`, `production_tables_not_checked`, `candidate_schema_not_created`, `recipe_refused`, `job_out_of_memory`, `job_size_over_maximum` | binding (the reason is not healable) |
| `unbuildable_cross_project_upstream`, `nothing_to_validate`, `upgrade_interrupted` | binding (or never emitted) |
| a failed build of an unchanged upstream from production (`validation_op` `build_from_prod`) in a `validation_failed` rejection | binding (the node is skipped) |
| a parse node whose kind is not healable | classifier (`parse:not_healable`): forwarded `unfixable` with `classifier_unhealable_parse`, handed over without a model call |
| infra needles (connection refused, oomkilled, image pull, S3 credentials) | classifier: forwarded `unfixable` with `classifier_infra`, handed over without a model call |
| only failing nodes are dbt tests | cluster grouping, then type matching: no type matches a dbt test, so each is handed over with `no_type` (`dbt tests are not fix targets`) |
| project missing from the repo map | a context step declines, or `edits_map_to_a_project` refuses the edit |
| ancestor is brand new | `upstream_target` declines (cannot be located) |
| cross-project ancestor cannot be fixed | members skipped, no consumer-side fallback |
| tries spent | `handed_over` (each node `tries_spent` or `unverifiable_edits`) |
| maintenance mode | `skipped` (no code) |

## 13. Worked example: the 2026-11-05 test run

Change: `finance.fx_transactions_eur` renamed `amount_eur` to
`amount_converted_eur` (PR #165, release `rel-af3397c-186`).

| Step | What happened |
|---|---|
| reject | `compiling`, `parsing`, `validating`, then `rejected` with `validation_failed` (site 7, validation shape) |
| binding | `stage=validation`, forwarded |
| classifier | three nodes, all `logic:missing_object`, all emitted: `analytics.daily_transactions` (project core) and two finance tests |
| grouping | `daily_transactions` has changed ancestor `fx_transactions_eur` in **finance**, a different project, so `CrossProjectCause` claimed it. The two tests, in the same project, were not claimed by it. Inferred from the agent log (`nodes: 3, clusters: 3, edits: 1`): they ended in non-fixing clusters and only `daily_transactions` produced the edit. |
| prompt | upstream system prompt **plus `crossProjectClause`**; user message: the ancestor's source, its diff, and the core error `column "amount_eur" does not exist` |
| output | one edit to `fx_transactions_eur.sql` that keeps both column names |
| release check | `verify-rel-af3397c-186-finance-a1` passed about 90 s later; fix `proposed` |
| PR | user-initiated from the Remediation tab, base `main` |

## 14. Open questions

- `reject_detail` now says which nodes did not pass, not why.
  The why is only in
  the logs and in execution-controller's own attempt facts, which are not sent to
  release-controller.
- `DerivedChangedNodeIDs` ignores removed nodes, so a deleted model that a
  consumer still reads is not a "changed ancestor"; whether such a break reaches
  a type was not traced.
- The cross-project rule compares `Project` on the failing node and on the
  ancestor.
  It does not check that the failing node is outside the release's own
  project, and how the topology fills `ProjectName` was not traced.
- Whether code rejects a plain revert on a cross-project break was not checked;
  its release check would pass one.

## 15. Steps, drafts and hand-over

The consumer of `heal.triggered:v1` records each trigger as a
**remediation**, under the envelope's tenant, and returns.
A worker then drives
it one committed step at a time.
The outcomes are the ones of sections 6 to 9:
fix rows (stamped with `fix.remediation_id`), statuses, release
checks and `fix.proposed:v1`.
Each node the runner leaves to a human
carries a reason code, and a remediation that ends with such nodes writes one
`remediation.handed_over:v1`.
Each decision lives in a flow file and type files,
as named steps, and is recorded in a journal row.
The full description is
`components/agent-remediation.md`, "Remediations of committed steps".

**Decisions at each level**

| Level | Decision | Outcome |
|---|---|---|
| trigger | a remediation exists for the `(tenant, release, round)` that is `running` or `done`, or the release has a later round | message completed, nothing started |
| trigger | a remediation exists for the `(tenant, release, round)` that is a `system_failure` (a redrive of its dead letter) | resumed: it runs again from the try and step it stopped at |
| trigger | no failing node | acknowledged, nothing written |
| try | the release's terminal tries of the round reached the flow's `tries` | the round's hand-over row (try 0) `handed_over`, each node `tries_spent` or `unverifiable_edits` unless it keeps a code below, nodes handed over, remediation `done` |
| try | maintenance mode on | a skipped try, `skipped` for every node with no code, an unfixable node keeping its classifier code, remediation `done` |
| try | the trigger names no repository | a skipped try, `failed`, every node `no_repository` but the unfixable ones, nodes handed over, remediation `done` |
| try | otherwise | try `drafting`; each node settled for good is a cluster already handed over, and the rest is grouped into clusters as in section 5 |
| cluster | target is a dbt test, or no listed type matches | handed over when the try opens, members `skipped` with `no_type` |
| cluster | a context step, or the model, declines | the cluster ends by its shape with `declined` |
| cluster | the model provider refuses the prompt step's request (a Model refusal) | the cluster ends by its shape with `model_refused`, and no request of it is sent again |
| try | a checked draft, rebuilt from the journal before the cross-cluster checks and the gate, edits a file outside the edit scope (a draft checked by a runner of an earlier release) | flow-level check row `edit_out_of_scope`, the try fails as on a cross-cluster check's finding, members `unverifiable_edits` |
| cluster | the draft changes, writes or moves away a file outside the edit scope (a CI file, a file that builds the project's image, a dependency list, a connection profile or a file under `.continuo/`; `dbt_project.yml` stays inside), whatever the type lists | pre-flight finding `edit_out_of_scope`, the pass's first, decided like any other finding of the pass |
| cluster | the draft holds a placeholder the model was never shown, a placeholder for a value only a log held (in a file or a path), or a redaction marker its file did not hold | pre-flight finding `unknown_placeholder`, decided like any other finding of the pass |
| cluster | pre-flight finds something, and the cluster has a draft left | the cluster goes back to the model, whose revision revises its draft with every finding |
| cluster | pre-flight finds something in the cluster's last draft | the cluster ends by its shape: members `failed` with `drafts_spent` and the first finding as reason |
| cluster | pre-flight finds nothing, and the draft has no edit | the cluster ends by its shape with `declined`: nothing to verify |
| cluster | pre-flight finds nothing | `checked`, with its draft stored |
| try | every cluster was handed over or fell back | fix row settled (`skipped` if every node was skipped, else `failed`), nodes handed over, try `failed`, remediation `done` |
| try | a cross-cluster check finds something (`edits_map_to_a_project`, `no_path_edited_twice`, `one_manifest_kind`), or the gate refuses the drafts at submit | fix row `failed` with the findings, each drafted member `unverifiable_edits`, try `failed`, the next try opens (hand-over once the tries are spent) |
| try | the gate submits its runs | try `verifying`, fix row `verifying` |
| try | every run passed | `pull_request` output: fix `proposed`, `fix.proposed:v1`, the owners of the fixed and the handed-over nodes stored on the row, the nodes with a code handed over, remediation `done` |
| try | a run failed | fix row `failed` with the runs' errors, try `failed`, the next try opens over the whole failing set |

```mermaid
flowchart TD
  CL["cluster opens,<br/>matched to the first listed type"] -->|"target is a dbt test, or no type matches"| HO0(["handed over, members skipped, no_type"])
  CL --> CTX["flow and type context steps"]
  CTX -->|"a step declines"| END{"cluster shape"}
  CTX --> PR["prompt step, one model call per draft"]
  PR -->|"the model declines"| END
  PR --> PF["pre-flight pass, every check runs"]
  PF -->|"a finding, and a draft left"| PR
  PF -->|"a finding in the last draft"| END
  PF -->|"no finding, no edit"| END
  PF -->|"no finding"| OK(["checked"])
  END -->|"single"| HO(["handed over, members skipped or failed"])
  END -->|"shared upstream"| FB(["fell back, each member becomes a cluster of its own"])
  END -->|"cross project"| SK(["fell back, members skipped, no fallback"])
```

**Step stages.**
A cluster runs the flow's `context` steps, the type's `context`
steps, the type's prompt and the type's `preflight` checks.
A try then runs the
flow's `across_clusters` checks, its `gate` and its `output`.
A file may place a
step only at a stage the step declares, and the startup check refuses anything
else naming file and line.
A type's `agent.drafts` is how many drafts a cluster has in a try (at least 1, 3 in every built-in type).

**Drafts.**
The context steps run once per try.
The prompt step and the pre-flight pass run once per draft: a
pass that finds something sends the cluster back to the prompt step while it has a draft left, and the next
draft is a revision.
The revision is one new request made of the last request of the draft before, the
answer the model gave to it and one line per finding of the pass, so the model corrects its own answer with
everything the checks found; the model port stays a single call, and each draft has its own idempotency
key.
The model's refusals (an empty, unchanged or low-confidence answer, a file it was not shown, a
contract the packaging tool refuses) are findings of the pre-flight checks, so they reach a revision
instead of ending the cluster.
A cluster whose last draft is still refused ends by its shape: a single
cluster is handed over with its members `failed`, a shared-upstream cluster falls back to one cluster per
member, and a cross-project cluster skips its members.

**Earlier tries.**
The flow's `previous_tries` context step lists the earlier tries at a cluster's failing
nodes in the release: the runner's tries of this round and the rounds before it, read from their journals,
and the fix rows with no remediation id (a row the startup sweep failed is left out, since no gate judged it).
The first-draft request of every prompt step carries the last 3, each
with its diffs, how each of its clusters ended (status, code and reason), what its pre-flight and
cross-cluster checks found and why its gate failed, so the model is told what each earlier try changed and
why it was refused.

**What reaches the model.**
Each kind of evidence has a data class (`code`,
`logs` or `rows`), and the flow's `model_may_see` (`[code, logs]`) says which
classes a model may be shown: the startup check refuses a flow whose steps
provide, or whose prompts read, evidence of another class.
The runner cleans
every string of the evidence it hands a prompt step, and on a revision the
findings of the earlier drafts, replacing each credential, private key and email
address with a numbered placeholder (`[redacted:email:1]`), so no request holds
one.
It restores the model's draft before pre-flight: a placeholder becomes its
value again only when the file being edited, or code the cluster was shown, held
that value, so a value only a log held never reaches a file or a pull request.
A
placeholder the model was never shown, a placeholder for a value only a log held
in a file or a path, and a redaction marker an edit adds are findings of the
pass (`unknown_placeholder`): a revision while a draft is left,
`drafts_spent` in the last.

**The edit scope.**
A fix may not change a CI file, a file that builds the
project's image, a dependency list, a connection profile or a file continuo
reserves for its release check, whatever the type files list.
The runner checks every draft for it first in the pre-flight pass:
an edit of such a file, or one that moves it away, is the finding
`edit_out_of_scope`, which names the file.
The model can drop the edit in its
revision; a fix that needs the change is handed over `drafts_spent`, with the
finding as its reason.
`dbt_project.yml` stays editable, since the fix of a
duplicate table may rename a model there.

**Approvers.**
Each node the remediation settles at its end, fixed or handed
over, gets its owner as its approver.
The flow's `approver` step (`node_owner`)
reads it from the release's code bundle (a dbt node's `meta.owner`, a python
node's ODCS `team.name`), else from the ODCS contract file the cluster that
worked the node gathered (for a node a later try carried as settled, the
cluster of the earlier try that settled it), else
records that the node has none; a bundle it cannot read is logged and read as
naming no owner, so an owner never stops the end.
The approvers are stored on the try's
fix row, returned with the fix and with the pull request's claim, and
named on `remediation.handed_over:v1`.
When a user opens the pull request, ui
asks the owners of the fixed nodes to review it.

**Metrics.**
The runner counts each cluster a try worked, each pre-flight
pass, each node's outcome when its remediation ends (`fixed`, or `handed_over`
with its code), each remediation it stops as a system failure, the time of each
committed step and the tokens of each model call, by the flow and the type of
the cluster.
`remediation` counts the classifier's decisions.
The series are in
`metrics.md`.

**Hand-over.**
Every node the runner leaves to a human carries a code of the `handover_reason` vocabulary
on its outcome, beside its message: `classifier_infra` or `classifier_unhealable_parse` for a node the
trigger marks unfixable (`skipped`, no model call, the failure's key error line as its message, cleaned of credentials and email addresses), `no_type`, `declined` (a step that gives no reason reads
`step <name> declined the fix`), `model_refused` (the model provider refused the prompt step's request), `drafts_spent`, `no_repository`, `unverifiable_edits`, and on
the round's `handed_over` hand-over row, written once its tries are spent, `tries_spent` or `unverifiable_edits`, with the message `tried <n>
times; the last try failed: <why>` (`tried 1 time` when n is 1).
A cross-project cluster's members keep the code of what ended the
upstream fix, `declined`, `model_refused` or `drafts_spent`.
A node settled with `declined`, `model_refused`, `no_type` or a
classifier code is carried into every later try as a cluster already handed over and is never grouped
again; a `drafts_spent` node is grouped again in the next try.
A trigger whose every node is
unfixable gives one skipped try (a `skipped` fix row).
At every end with a coded node, in the transaction that ends
the remediation, the flow's `on_give_up` output `hand_over` writes one `remediation.handed_over:v1` naming
each such node with its code, its message and its owner; its id is derived from the remediation, so it is written once.
The message of every coded outcome is cleaned of credentials and email addresses where the runner records it.

**What survives a stop.**
Every step commits its journal row with what it
changes, so a restart continues at the first step with no done row, and the
model's idempotency key makes a repeated call free.
A lease keeps two processes
off one remediation: the worker renews it every third of its five minutes while
it drives, and the gate poller does the same while it polls.
A step stopped after ten minutes counts as a failure.
Five
failures in a row of one step, five failures in a row of the remediation itself
(it could not be loaded, or its next try could not open), or a drafting or
checking try past its deadline end the remediation as `system_failure`: its try
stays in its status, its fix row is failed with a reason that names the
dead letter, and the heal trigger is dead-lettered on `consumer.dead_letter:v1`
in the same transaction.
Nothing drives, polls or sweeps a remediation that is
not `running`.
A redrive of the dead letter resumes the same remediation and
try with its failures cleared, so no committed step runs again.
The runner checks these rules
before every step, before a try opens and before every gate poll, so a drive
that keeps its lease stops at the deadline, and the sweeper checks them every
minute for the remediations nobody drives.
A verifying try has no deadline that
ends it: the gate's own timeouts do, and five failed polls in a row.

**Files.**
`agent-remediation/files/` holds the flow `rejected-release`
(ten types with `drafts: 3` each, the context step `previous_tries`, three cross-cluster checks, the gate `release_check`, `tries: 3`,
`model_may_see: [code, logs]`, the approver `node_owner`, outputs `pull_request` and `hand_over`) and a fixture for each type and each flow
scenario.
An install's own flow, type and fixture files load over them at
startup from `AGENT_REMEDIATION_FILES_DIR` (default `/etc/continuo-remediation-files`,
filled by the chart from `agentRemediation.files`): a file with the
`kind` and `name` of a built-in replaces it whole, with no merge of lists, and
any other file is added.
Every heal trigger runs the flow named
`rejected-release`, so an install adds a type by replacing that flow file with the type listed in its
`types`; a flow of another name is loaded and checked but no trigger runs it,
and startup warns `flow <name>: no heal trigger runs it`.
An install file at the
path of a built-in file must replace what that file defines, so a path names
one loaded file across flows, types and fixtures.
A remediation runs the files
loaded at startup, so a cluster whose type an install removed while it was in
flight fails its plan step until the remediation ends as a system failure; a
redrive once the type is back resumes it.
`remediation-check files <dir>` in the image loads the
built-in files and then a directory of such files over them, validates the result
and runs the conformance scenarios over it, each flow played as itself and each
type in `rejected-release` when that flow lists it, else in the first flow by
name that lists it, and `remediation-check steps` lists
the steps a file may name.
It leaves out the built-in fixture of a built-in type
no loaded flow lists, with a warning, plays every other built-in fixture, and
fails an install fixture that nothing plays (one of a type no flow lists, or of
a flow no file defines).
