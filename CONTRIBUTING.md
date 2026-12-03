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
4. Make every commit a Conventional Commit, for example `fix(storage): repair torn tail on recovery`, and give the pull request a title in the same style. Add `!` after the type for breaking changes. Pull requests are merged with a merge commit that names the pull request (`Merge pull request #N from …`), and each commit underneath lands on `main` as is: keep them focused, clean up with `git rebase -i` before review, and rebase on `main` rather than merging it into your branch.

CI and labels run on every pull request. A maintainer reviews and merges.

## Releases

Maintainers do not tag or publish by hand. Every merge to `main` updates a release pull request with the next version and changelog; merging that pull request tags `vX.Y.Z`, creates the GitHub Release, and publishes the crates. See `PLAN.md` section 12.

## License

By contributing, you agree that your contributions are licensed under the Apache License 2.0. Every new source file starts with SPDX headers (`reuse lint` checks this).
