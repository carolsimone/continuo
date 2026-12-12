# Coding standards

The rules a reviewer applies to a diff, beyond what the guards of `make guards` and the linters already check. Each rule needs judgement, so no guard can stand in for it.
They sit beside the rules of `AGENTS.md`, each component's `AGENTS.md` and `docs/arch/RULES.md`; a rule a tool can check belongs in a guard, not here.
Report each breach with the file, the line and the rule's heading.

## Scope sweep

When a change widens or narrows the set of things a path handles (which node types go to the worker, which operations a recipe carries, which Jobs execution-controller creates itself), every sentence that states the old set is now false.

- Search the whole repository for the old set's wording, not only the files in the diff: code comments, error messages, every `AGENTS.md`, `docs/arch/`, `docs/*.md`, `deploy/*.md`, `tests/e2e/README.md` and comments in `docker-compose.yml` and `deploy/continuo/values.yaml`.
- Leave out what describes history or a released chart: released sections of `deploy/continuo/CHANGELOG.md` and `docs/release-notes.md`, and the guides that pin a chart version (`README.md`, `docs/instantiate-continuo.md`, `docs/run-projects-in-continuo.md`).
- The attempts the worker runs have one list, "What it runs" in `docs/arch/components/worker.md`, beside the code that decides them (`model.DispatchProblem`, `model.WorkerModes`): a change to the set updates that list, and every other sentence links to it or says "the worker's attempts" rather than listing them.
- Report each sentence that still states the old set, with its file and line.

Done when the search for the old set's wording finds no sentence outside history.

## Mixed versions

Every change to what one component sends another, or reads from another, holds while the two run different builds.
A rolling upgrade runs the previous build beside the new one: execution-controller accepts a worker of its own minor version or the one before, and every consumer of a stream reads messages an older producer wrote.
Check each new field, message and meaning for the older peer: a receiver that relies on something an older sender never sends needs a new version that refuses that sender (for the worker, `pkg/workerprotocol.ProtocolVersion`), or a default that keeps the old behaviour.
The worker protocol's guard catches a changed proto without a new version; it cannot tell whether a side relies on the change, so that part is the reviewer's.

## Resource ownership

A resource a caller creates by a fixed name is one any other caller with the same input creates too: a Kubernetes Job, an object key, a row with a natural key.
When two callers can run at once (a retry, a reconnect, a second instance), each one either owns a resource of its own (`generateName`, a unique key) or adopts the shared one without deleting it.
A `defer` that deletes a shared resource ends the work of every other caller that waits on it.

## Tests

Every test in the diff follows the "Tests" section of `AGENTS.md`.
Report each test that:

- uses a mock (`go-sqlmock`, `unittest.mock`, `vi.mock`) that the issue's `## Tests` section does not plan, or that has no comment naming the edge case no fake and no real dependency can reach;
- uses a fake and checks which calls the fake received, instead of the state it holds or what it was asked to publish;
- checks an adapter against a fake instead of its real dependency, or a flow that crosses components with no end-to-end test;
- adds a fake, or a method to a fake, with no contract test that runs the same assertions against the real adapter, unless the fake's doc comment says its real adapter cannot run in a test.

Done when every test in the diff meets the section, or is reported.

## Waiting in tests

A test that waits on a context, a channel or a goroutine bounds the wait with a deadline, so a broken test fails instead of hanging until the package's timeout.
A helper that runs in a goroutine reports with `assert`, not `require`: `require` stops only that goroutine, and the test then waits for work that never comes.

## Numbers parsed from text

A number parsed from a string into a type narrower than `int`, or of another sign, is parsed at that size and sign: `strconv.ParseUint(s, 10, 32)` for a `uint32`, `strconv.ParseInt(s, 10, 16)` for an `int16`.
Its range is checked in the same function, before the conversion, when the type's own range is wider than the values the setting allows.
A setting that is narrower than `int` has that type in its config struct, so the conversion happens where the value is parsed and never in a caller.
Never parse with `strconv.Atoi`, or `ParseInt(s, 10, 64)`, and convert the result somewhere else, even when the bound is checked one call away.

CodeQL's `go/incorrect-integer-conversion` fails the pull request on such a conversion.
It reads no `//nolint` and does not follow a bound across calls, so `//nolint:gosec // G115` on the conversion silences the linter and leaves the CodeQL alert.
Report each conversion of a parsed value to a narrower or differently signed integer type that does not follow this rule, and each `G115` marker on a value parsed from a string.

Done when `git grep -n 'G115' -- '*.go'` shows no marker on a value parsed from a string.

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
- **A fixed size says what happens on a narrow window.** When a change gives a page element
  a fixed width or height (`flex: 0 0 <n>px`, `width: <n>px`), say what the rest of the page
  gets at a phone width, and at a window narrower than the fixed part plus the least width
  its neighbour is still useful at, and what the change does there (stack, fold, scroll).
  The 320 px Past Runs column of the schedule's latest page, for example, left the
  dependency graph almost no width on a window narrower than about 800 px, where the 3:2
  split it replaced always left the graph some.
- **A control's state survives the other controls.** When a control keeps state between
  the user's actions (what a search opened or selected, a folded panel, a draft), list the
  other controls that change the same state, and say what each sequence leaves: the
  control's action, another control's action, then the control's next action. On the
  schedule's latest page, for example, the search, the Selected node card and a chip click
  all set the selected node, and emptying the search box cleared a node the user had picked
  in the card after searching.
- **Output a program reads is valid in its format.** When a script prints JSON or another
  format for a program to parse, say what happens to values the format cannot hold.
  Python's `json.dumps`, for example, writes `Infinity`, which is not JSON, unless
  `allow_nan=False` refuses it.
