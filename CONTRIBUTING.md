<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# Contributing to Deras

Thanks for your interest. Deras is in early development; the design lives in [PLAN.md](PLAN.md), and the working rules in [CLAUDE.md](CLAUDE.md) apply to every contributor, human or agent.

## Before you start

- For anything larger than a small fix, open an issue or a discussion first. Changes to architecture, on-disk formats, the wire protocol, or public APIs need an ADR in `docs/adr/`.
- Work follows the milestones in `PLAN.md` section 11. Features from later milestones are not started early.
- Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report a concern through [GitHub private reporting](https://github.com/aprian1337/deras/security/advisories/new), with a title starting "Code of conduct".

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

CI and labels run on every pull request. When CI finishes, a comment on the pull request lists any failed checks with the failing step, the error lines from the log, and how to fix them, and it is updated on every later run. A maintainer reviews and merges.

### Snapshot tests

Stable outputs, such as simulator traces for fixed seeds, are pinned with [insta](https://insta.rs) snapshots. When a snapshot changes on purpose, run `cargo insta review` (install with `cargo install cargo-insta`), accept the new output, and say in the commit why it changed.

### Benchmarks

Hot paths have [Gungraun](https://github.com/gungraun/gungraun) benchmarks, which count instructions under Valgrind instead of timing. Counts barely move between runs, so CI compares every pull request with its base branch on the same runner and fails if any benchmark needs more than 2% more instructions. The comparison is in the job summary. To run them locally you need Valgrind and the runner at the same version as the `gungraun` crate:

```sh
cargo install gungraun-runner --version 0.20.1
GUNGRAUN_SAVE_BASELINE=main cargo bench   # on main
GUNGRAUN_BASELINE=main cargo bench        # on your branch
```

If a slower result is worth it, for example for a correctness fix, add a line to the pull request description that starts with `Accepted regression:` and says why, then push again; the job then warns instead of failing, and the reviewer decides.

### Fuzzing and Miri

Anything that parses bytes from the network or disk has a [cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html) target in `fuzz/`, and CI runs each target for 60 seconds on every pull request. Both need nightly Rust:

```sh
cargo install cargo-fuzz
cargo +nightly fuzz run decode -- -max_total_time=60
```

A crash saves its input under `fuzz/artifacts/`. Fix the bug, add a unit test with that input, and add the input to `fuzz/corpus/<target>/` if it reaches code the seeds did not.

CI also runs the tests of `deras-proto` and `deras-io` under [Miri](https://github.com/rust-lang/miri), which catches undefined behavior and out-of-bounds access:

```sh
rustup toolchain install nightly --component miri,rust-src
MIRIFLAGS=-Zmiri-disable-isolation PROPTEST_CASES=8 cargo +nightly miri test -p deras-proto -p deras-io
```

### The systemd unit

`packaging/systemd/deras.service` must score 2.0 or lower on `systemd-analyze security`, and CI runs a node under it on a real systemd: readiness, the sandbox, a restart after a crash, the watchdog, and a clean stop. The check installs a user, files, and a service, so run it only on a disposable machine or VM:

```sh
systemd-analyze security --offline=true packaging/systemd/deras.service   # the score alone, safe anywhere
cargo build -p deras-server && sudo packaging/systemd/test-unit.sh target/debug/deras-server
```

### Mutation testing

CI runs [cargo-mutants](https://mutants.rs) on the lines each pull request changes, and fails if a mutant survives: that means no test notices when the code is broken in that spot. Each survivor also gets an inline review comment on its line, with the change that went unnoticed, so everyone reading the pull request sees it. Run the same check locally with:

```sh
git diff origin/main... -- '*.rs' > pr.diff
cargo mutants --in-diff pr.diff
```

Fix a survivor by adding or sharpening a test. If a mutant truly cannot be caught, or catching it is not worth a test, add it to `exclude_re` in `.cargo/mutants.toml` with a comment saying why; the reviewer decides whether that is acceptable.

## Releases

Maintainers do not tag or publish by hand. Merging to `main` releases nothing. When a release is due, a maintainer runs the Release workflow by hand, which opens a release pull request with the next version and changelog; merging that pull request tags `vX.Y.Z`, creates the GitHub Release, and publishes the crates. Releases follow milestones: M1 ships as 0.0.2, each later milestone as the next 0.0.x, and fixes for security or data-loss bugs ship in between. See `PLAN.md` section 12.

## License

By contributing, you agree that your contributions are licensed under the Apache License 2.0. Every new source file starts with SPDX headers (`reuse lint` checks this).
