# `remediation`
One sentence per line, so git merges edits to different sentences.

`remediation` — failure classifier; triages a rejected release's failing nodes one by one, records every decision, and emits ONE `heal.triggered:v1` heal trigger per (release, round) carrying every failing node it newly recorded: a node it drops, which no change to the release's source fixes, is carried marked `unfixable` with the reason `classifier_infra` (an infrastructure rule matched) or `classifier_unhealable_parse` (a parse failure of a kind not healable) and what actually failed as its detail: the failure's key error line (cleaned of credentials and email addresses with `pkg/sanitize.Text`, then capped at 4 KiB, the parser's detail for a parse node), or the matched rule when there is no line.
The matched rule stays in the node's `reason` and in its `classification_decision`.
The trigger is enveloped, its `source` a value of the `remediation_source` vocabulary, and stored under the tenant of the message it answers: a `release.rejected:v1`'s `tenant_id` field (the default tenant when it names none), or the envelope's tenant of a `round.requested:v1`, the enveloped "Try again" of release-controller that carries the release's stored rejection unchanged as `rejection` and the next round (one that names no tenant is dead-lettered as permanent).
It drops a rejection whose reason the `reject_reason` vocabulary marks not healable (`upstream_build_from_prod_failed` among them) before it reads a node, recording no decision, and never turns into a failure to fix a validation entry whose `validation_op` is `build_from_prod`, or a failed validation entry the rejection's `failing_nodes` leaves out (an upstream production has no table for, built from its own unchanged code).
It counts each failing node's decision once, when it records it, in `continuo_remediation_classified_total{decision,reason}` (`decision` `emit` or `drop`, `reason` the family of the rule that matched: `infra`, `parse`, `logic`, `test` or `unknown`).
It reads each failing node's log and run result through a sealed store over its object-storage client (`pkg/objectstore/sealed`), which opens a file of a tenant's sealed folder, where execution-controller stores them (`tenants/<tenant>/logs/`, `tenants/<tenant>/run-results/`), with the tenant's key.
A log that is missing, over 64 MiB, sealed and does not open with the tenant's key, or at a key in the tenants' folder that names no tenant, is a log that cannot be read for good, so the node is classified without it (`unknown:log_unavailable`).
The component refuses to start without the install key, the credential `OBJECT_ENCRYPTION_KEY` (or `OBJECT_ENCRYPTION_KEY_FILE`), the standard base64 of 32 bytes.

## Ports

`main` binds every port the component listens on before its first outgoing connection, and serves each one once what it serves exists (`docs/arch/04-component-ownership.md`, "Port Binding Convention").
