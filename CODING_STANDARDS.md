# Coding standards for review

These are the judgement calls a reviewer checks in a diff, beside the rules of `AGENTS.md`, each component's `AGENTS.md` and `docs/arch/RULES.md`.
A rule a tool can check belongs in a guard (`make guards`, a test or the linter), not here.
Each rule comes from a fix that only a late review caught.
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

## Changes that reach beyond the diff

- **An identifier that changes is followed to every place it is a key.** When a change adds
  or replaces an identifier (an id, a tag, a digest, a name), list every place the old
  identifier is used as a key, a cache path, a storage path or a deduplication id, and say
  for each whether it must change too. An image tag, for example, also named the parse
  cache of that image.
- **A documented mode keeps working.** When a change alters what the chart renders or what a
  script does, list every mode the values comments and the docs describe (side-loaded
  images with an empty `global.imageRegistry`, bring-your-own datastores, a component
  turned off), and say for each whether its output still works. A published chart that
  named every image by digest, for example, broke side-loaded images, which have no
  registry digest.
- **A check says why it fails.** A script that refuses something prints the reason, and
  its test covers the case where what it looks for is absent and asserts that message.
  Under `set -euo pipefail`, a `grep` inside `$(…)` that matches nothing ends the script
  before it prints a word.
- **Two checks of one value agree on every branch.** When a test pins two checks of the same
  value to each other (a chart's `values.schema.json` pattern and the component's own check
  of the setting, say), its examples come from the code of both checks, branch by branch:
  each form one side refuses (another scheme, a missing part, a path, a query), both ends
  of every range and one value past each (port 0, 1, 65535, 65536), and every character one
  side's pattern admits that the other may refuse (`?`, `#`, a space). A proxy setting the
  chart accepted and the worker refused, for example, rendered and then stopped the worker
  at startup.
- **An end-to-end test waits for the state it asserts.** An assertion on state another
  process sets on its own schedule polls until the state holds (`pollUntilDescribed` in
  `tests/e2e`), even right after a signal that usually comes first. A worker's lease, for
  example, is written before the Welcome that makes the worker report its connection open,
  so one read of its status right after the lease races.
- **What a job reads outlives the job that reads it.** When a workflow or script reads an
  artifact, a cache or a run another workflow made, compare how long that is kept with how
  late the reader may come. A refresh that took its shard count from artifacts kept 14
  days, for example, could not plan from times kept 30.
- **A workflow that writes acts on the default branch and on its own pull requests.** When
  a workflow commits, pushes or opens a pull request, say which branch it starts from and
  how it recognises its own pull requests. It checks out the default branch (`ref:`),
  because a run started by hand from another branch would carry that branch's commits. It
  matches its pull requests by head repository as well as branch name
  (`isCrossRepository`), because `gh pr list --head` also matches a fork's branch of the
  same name.
- **A secret stays out of every message.** When a script prints an error that may hold a
  token, say how the token is masked. A literal replacement holds for any token; a regular
  expression breaks on the token's own characters.
- **Output a program reads is valid in its format.** When a script prints JSON or another
  format for a program to parse, say what happens to values the format cannot hold.
  Python's `json.dumps`, for example, writes `Infinity`, which is not JSON, unless
  `allow_nan=False` refuses it.
