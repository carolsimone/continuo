# Coding standards for review

These are judgement rules the reviewer applies to a diff.
A rule a machine can check lives in a guard instead (`make guards`, `make lint-go`), and the repository's other rules are in `AGENTS.md`, each component's `AGENTS.md` and `docs/arch/RULES.md`.

## Two checks of one value agree
Where a test pins two checks of the same value to each other, such as a chart's `values.schema.json` pattern and the component's own check of the setting, its examples cover every branch of each side:
- each form one side refuses, such as another scheme, a missing part, a path or a query;
- both ends of every range and one value past each, such as port 0, 1, 65535 and 65536;
- every character one side's pattern admits that the other may refuse, such as `?`, `#` or a space.

The examples come from the code of both checks, branch by branch, not from the values a user is likely to type: a value the chart accepts and the component refuses renders, then stops the component at startup.

## End-to-end tests wait for the state they assert
An end-to-end assertion on state another process sets on its own schedule polls until the state holds (`pollUntilDescribed` in `tests/e2e`), with a bound that names what never arrived.
This holds right after a signal that usually comes first, such as a database row written before the message that makes the process change its state: a single read there passes on a fast machine and fails on a slow one.
