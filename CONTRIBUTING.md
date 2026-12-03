<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# Contributing to Deras

Thanks for your interest. Deras is in early development; the design lives in [PLAN.md](PLAN.md), and the working rules in [CLAUDE.md](CLAUDE.md) apply to every contributor, human or agent.

## Before you start

- For anything larger than a small fix, open an issue or a discussion first. Changes to architecture, on-disk formats, the wire protocol, or public APIs need an ADR in `docs/adr/`.
- Work follows the milestones in `PLAN.md` section 11. Features from later milestones are not started early.

## Making a change

1. Install the toolchain from `rust-toolchain.toml` (rustup does this on first build).
2. Make the change with tests at the layer `CLAUDE.md` requires.
3. Run `cargo xtask ci` until it passes.
4. Commit each meaningful change on its own; an issue usually takes several commits. Every commit is a Conventional Commit and references its issue:

   ```
   fix(storage): repair torn tail on recovery

   A crash during an append can leave a partial record at the end of
   the active segment. Recovery now truncates it instead of failing.

   Closes: #42
   ```

   - Subject: `type(scope): summary`, lowercase, imperative, at most 72 characters. Add `!` after the type for breaking changes, with a `BREAKING CHANGE:` trailer.
   - Body: why the change is needed, wrapped at 72 characters.
   - Trailer: `Refs: #N` on every commit; `Closes: #N` or `Fixes: #N` on the commit that completes the issue. Open an issue first if none exists.

   Give the pull request a title in the same style. Pull requests are merged with a merge commit that names the pull request (`Merge pull request #N from …`), and each commit underneath lands on `main` as is: keep them focused, clean up with `git rebase -i` before review, and rebase on `main` rather than merging it into your branch.

CI and labels run on every pull request. A maintainer reviews and merges.

## Releases

Maintainers do not tag or publish by hand. Merging to `main` releases nothing. When a release is due, a maintainer runs the Release workflow by hand, which opens a release pull request with the next version and changelog; merging that pull request tags `vX.Y.Z`, creates the GitHub Release, and publishes the crates. The next release, 0.0.2, ships once M0 to M9 are complete. See `PLAN.md` section 12.

## License

By contributing, you agree that your contributions are licensed under the Apache License 2.0. Every new source file starts with SPDX headers (`reuse lint` checks this).
