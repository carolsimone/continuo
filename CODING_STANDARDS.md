# Coding standards

The rules a reviewer applies to a diff, beyond what the guards of `make guards` and the linters already check. Each rule needs judgement, so no guard can stand in for it.

## Scope sweep

When a change widens or narrows the set of things a path handles (which node types go to the worker, which operations a recipe carries, which Jobs execution-controller creates itself), every sentence that states the old set is now false.

- Search the whole repository for the old set's wording, not only the files in the diff: code comments, error messages, every `AGENTS.md`, `docs/arch/`, `docs/*.md`, `deploy/*.md`, `tests/e2e/README.md` and comments in `docker-compose.yml` and `deploy/continuo/values.yaml`.
- Leave out what describes history or a released chart: released sections of `deploy/continuo/CHANGELOG.md` and `docs/release-notes.md`, and the guides that pin a chart version (`README.md`, `docs/instantiate-continuo.md`, `docs/run-projects-in-continuo.md`).
- Report each sentence that still states the old set, with its file and line.

Done when the search for the old set's wording finds no sentence outside history.

## Tests

Every test in the diff follows the "Tests" section of `AGENTS.md`. Report each test, with its file and line, that:

- uses a mock (`go-sqlmock`, `unittest.mock`, `vi.mock`) that the issue's `## Tests` section does not plan, or that has no comment naming the edge case no fake and no real dependency can reach;
- uses a fake and checks which calls the fake received, instead of the state it holds or what it was asked to publish;
- checks an adapter against a fake instead of its real dependency, or a flow that crosses components with no end-to-end test;
- adds a fake, or a method to a fake, with no contract test that runs the same assertions against the real adapter, unless the fake's doc comment says its real adapter cannot run in a test.

Done when every test in the diff meets the section, or is reported.
