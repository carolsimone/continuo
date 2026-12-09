# Triage Labels

The skills speak in terms of five canonical triage roles. This file maps those roles to the actual label strings used in this repo's issue tracker.

| Label in mattpocock/skills | Label in our tracker | Meaning                                  |
| -------------------------- | -------------------- | ---------------------------------------- |
| `needs-triage`             | `needs-triage`       | Maintainer needs to evaluate this issue  |
| `needs-info`               | `needs-info`         | Waiting on reporter for more information |
| `ready-for-agent`          | `ready-for-agent`    | Fully specified, ready for an AFK agent  |
| `ready-for-human`          | `ready-for-human`    | Requires human implementation            |
| `wontfix`                  | `wontfix`            | Will not be actioned                     |

When a skill mentions a role (e.g. "apply the AFK-ready triage label"), use the corresponding label string from this table.

Edit the "Label in our tracker" column to match whatever vocabulary you actually use.

## Model

Every issue a retrospective files or updates (the `retro-issues` skill) carries exactly one label naming the Claude model best suited to build it, by how hard the work is:

| Label    | Work                                                                                                                    | Example                                                                          |
| -------- | ----------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `haiku`  | Small and mechanical: one or two files, a pattern to copy, no judgement                                                 | a label definition in a doc; one more line in the `guards` target                |
| `sonnet` | A clear pattern across a few files, or one script over many files; needs two parts of the code read side by side        | a table-driven test held by two code paths; a Makefile port picker with its test |
| `opus`   | Judgement across many files, a design decision, or a change that can break something silently; also any issue whose difficulty is unclear | rewording 15 doc sentences without losing their meaning; slimming `AGENTS.md`    |

Between two labels, take the harder one; when unsure at all, `opus`.
