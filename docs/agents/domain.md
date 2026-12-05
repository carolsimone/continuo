# Domain docs

How the engineering skills read continuo's domain documentation. Layout: multi-context, one context per component (run-controller, catalog, …) plus one for the words the components share.

## Before exploring, read these

- **`GLOSSARY-MAP.md`** at the repository root. It lists every context and where its `GLOSSARY.md` lives. Read the shared glossary (`GLOSSARY.md` at the root) and the glossary of each component you are about to work in.
- **ADRs** in `/Users/simonecarolini/github/arch/continuo/adr/` (a clone of the private repository; see the root `AGENTS.md`): read the ones that touch the area you are about to work in. Each ADR's `Area:` line names the component or subsystem it covers. That area's design (`/Users/simonecarolini/github/arch/continuo/design/`) and plan (`/Users/simonecarolini/github/arch/continuo/plans/`) explain its intent.

If any of these files don't exist, **proceed silently**. Don't flag their absence; don't suggest creating them upfront. The `/matt-domain-modeling` skill creates a component's `GLOSSARY.md`, or an ADR, when a term or a decision is actually settled.

An ADR, design or plan describes the system as of its date. It ranks below the code, the tests, the `AGENTS.md` files and `docs/arch/` (the root `AGENTS.md` gives the full order). Check any file, function or line detail against the code before you rely on it.

## File structure

```
this repository                         /Users/simonecarolini/github/arch
├── GLOSSARY-MAP.md                     └── continuo/
├── GLOSSARY.md         ← shared words      ├── design/
├── run-controller/                         ├── plans/
│   └── GLOSSARY.md                         └── adr/
├── agent-remediation/                          ├── TEMPLATE-adr.md
│   └── GLOSSARY.md                             └── 2026-10-14-rebase-restarts-from-the-failure.md
└── …one per component
```

A term goes in the shared `GLOSSARY.md` when more than one component uses it (release, run, node), and in a component's `GLOSSARY.md` when only that component uses it (agent-remediation's cluster, run-controller's write lease). ADRs are never kept per component: they all live in `/Users/simonecarolini/github/arch/continuo/adr/`.

## Writing an ADR

Use `/Users/simonecarolini/github/arch/continuo/adr/TEMPLATE-adr.md`, not the skill's own format: a title, then `Date`, `Status`, `Product: continuo` and `Area` (the component or subsystem), then Context, Decision, Consequences and Notes. Name the file `YYYY-MM-DD-<the-decision-as-a-sentence>.md`, for example `2026-10-29-consumer-groups-follow-the-service-name.md`. ADRs have no numbers.

In `/Users/simonecarolini/github/arch`, `git add` the exact file path, never a directory (the clone holds the owner's untracked drafts), and commit as `continuo: decision — <one-line summary>`. Don't push without asking.

An ADR is never rewritten. To reverse one, write a new ADR and set the old one's `Status` to `Superseded by <file>`; nothing else in it changes.

## Use the glossary's vocabulary

When your output names a domain concept (in an issue title, a refactor plan, a hypothesis, a test name), use the term as defined in the glossaries. Don't drift to synonyms a glossary explicitly avoids.

If the concept you need isn't in a glossary yet, that's a signal: either you're inventing language the project doesn't use (reconsider) or there's a real gap (note it for `/matt-domain-modeling`).

## Flag ADR conflicts

If your output contradicts an existing ADR, surface it explicitly rather than silently overriding:

> _Contradicts `2026-10-21-no-compatibility-work-before-users`, but worth reopening because…_
