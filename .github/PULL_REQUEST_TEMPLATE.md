## What this changes

<!-- One or two sentences. Link the issue this addresses. -->

Closes #

## Why

<!-- What problem does this solve? -->

## How it was verified

<!-- The commands you ran and what they printed. "Tests pass" on its own is not enough. -->

## Checklist

- [ ] Every commit is signed off (`git commit -s`) — the `dco` check enforces this
- [ ] The title is `<type>[(<scope>)][!]: <summary>` — the `pr-title` check enforces this
- [ ] Tests added or updated for the behavior changed
- [ ] `scripts/lint-go.sh --ci` passes (Go changes)
- [ ] Full `npm test` and `npm run build` pass (ui changes)
- [ ] `<component>/AGENTS.md`, or the `docs/arch/` file it points to, updated if a component's behavior changed
- [ ] `docs/arch/` updated as `docs/arch/RULES.md` says, if a component's behavior changed
- [ ] Chart changes also update `deploy/continuo/values.schema.json` and
      `deploy/continuo/CHANGELOG.md`
- [ ] New Redis streams or consumer groups are declared in `pkg/streams/contract.yaml`
      with the regenerated files committed
