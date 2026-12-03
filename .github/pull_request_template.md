<!--
Every commit and the title are Conventional Commits, for example "feat(storage): add sparse time index".
Add "!" after the type for a breaking change. Pull requests are merged with a merge commit: each commit lands on main as is.
-->

## What and why

<!-- What does this change do, and why is it needed? Link the issue: "Closes #123". -->

## How it was tested

<!-- Tests added or changed, simulation seeds, benchmark numbers for hot-path changes. -->

## Checklist

- [ ] `cargo xtask ci` passes locally
- [ ] Tests at the layer `CLAUDE.md` requires (unit, property, model, simulation, fuzz)
- [ ] Docs updated for user-facing changes (`site/`, config, CLI, errors, metrics)
- [ ] No change to on-disk format, wire protocol, or public API, or it is versioned, gated, and has an ADR
