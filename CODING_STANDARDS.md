# Coding standards for review
One sentence per line, so git merges edits to different sentences.

These are the judgement calls a reviewer checks in a diff, beside the rules of `AGENTS.md`, each component's `AGENTS.md` and `docs/arch/RULES.md`.
A rule a tool can check belongs in a guard (`make guards`, a test or the linter), not here.
Report each breach with the file, the line and the rule's heading.

## Mixed versions

Every change to what one component sends another, or reads from another, holds while the two run different builds.
A rolling upgrade runs the previous build beside the new one: execution-controller accepts a worker of its own minor version or the one before, and every consumer of a stream reads messages an older producer wrote.
Check each new field, message and meaning for the older peer: a receiver that relies on something an older sender never sends needs a new version that refuses that sender (for the worker, `pkg/workerprotocol.ProtocolVersion`), or a default that keeps the old behaviour.
The worker protocol's guard catches a changed proto without a new version; it cannot tell whether a side relies on the change, so that part is the reviewer's.

## Resource ownership

A resource a caller creates by a fixed name is one any other caller with the same input creates too: a Kubernetes Job, an object key, a row with a natural key.
When two callers can run at once (a retry, a reconnect, a second instance), each one either owns a resource of its own (`generateName`, a unique key) or adopts the shared one without deleting it.
A `defer` that deletes a shared resource ends the work of every other caller that waits on it.

## Waiting in tests

A test that waits on a context, a channel or a goroutine bounds the wait with a deadline, so a broken test fails instead of hanging until the package's timeout.
A helper that runs in a goroutine reports with `assert`, not `require`: `require` stops only that goroutine, and the test then waits for work that never comes.
