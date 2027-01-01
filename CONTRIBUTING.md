<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# Contributing to Deras

Thanks for your interest. Deras is in early development; the design lives in [PLAN.md](PLAN.md), and the working rules in [AGENTS.md](AGENTS.md) apply to every contributor, human or agent.

## Before you start

- For anything larger than a small fix, open an issue or a discussion first. Changes to architecture, on-disk formats, the wire protocol, or public APIs need an ADR in `docs/adr/`.
- Work follows the milestones in `PLAN.md` section 11. Features from later milestones are not started early.
- Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report a concern through [GitHub private reporting](https://github.com/aprian1337/deras/security/advisories/new), with a title starting "Code of conduct".

## Making a change

1. Install the toolchain from `rust-toolchain.toml` (rustup does this on first build).
2. Make the change with tests at the layer `AGENTS.md` requires.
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

CI and labels run on every pull request. CI posts its verdict as one comment on the pull request and keeps it up to date on every push; a maintainer reviews and merges.

### The CI verdict

Every problem a check finds is a finding with one of three levels:

- **Critical** blocks the merge: the code is wrong, unsafe, or insecure, or a test fails.
- **Must fix** blocks the merge: the code works but breaks a rule this project keeps, such as a lint, an uncaught mutant, or a slowdown over the limit.
- **Suggestion** never blocks: worth a look, and the reviewer decides.

The required check, **CI result**, fails only on a Critical or Must fix finding that the pull request itself introduced. A finding that is already on `main`, such as a new advisory against an existing dependency or a fuzz crash that the base branch has too, is listed under "Already failing on main" and does not block. A job that fails without saying why counts as Must fix, so a broken check can never pass quietly.

Each finding says where it is, what is wrong, the command that reproduces it, and how to fix it. Blocking findings on changed lines also get an inline review comment. When a push fixes one, CI resolves its thread and replies with the commit that fixed it; you never need to resolve those threads yourself. If GitHub refuses to resolve one, the CI review job fails with GitHub's reason, so the open thread never blocks the merge without a word.

| Check | Critical | Must fix | Suggestion |
| --- | --- | --- | --- |
| Test | A test or doc test fails on all three attempts; the code does not build | A test is flaky (fails, then passes on a retry) in a crate the pull request changes | A test is flaky in a crate the pull request does not change |
| Clippy, Docs, Feature combinations, MSRV | The code does not build (except under MSRV and feature combinations, where it is Must fix) | A lint or rustdoc error | A compiler warning |
| Format | | `cargo fmt` or `taplo fmt` would change a file | |
| Dependencies | A new vulnerability or unsoundness advisory | Any other cargo-deny error (license, source, ban, yanked or unmaintained crate); an unused dependency; an `xtask` lint | Two versions of one crate; other cargo-deny warnings |
| SemVer | | A breaking API change without a major version bump | |
| Commit messages | | A subject that is not a Conventional Commit | A subject over 72 characters; a commit without `Refs:`, `Closes:`, or `Fixes:` |
| Mutation testing | | A mutant on a changed line that no test catches | A mutant that makes a test hang (it counts as caught) |
| Instruction counts | | A benchmark needs more than 2% more instructions than the base branch | The same with `Accepted regression:` in the description; any rise from 0.5% |
| Fuzz smoke | A crash or out-of-memory that happens again on its saved input | A timeout | A crash that does not happen again |
| Miri | Undefined behavior, or a test that fails under Miri | | |
| Crash tests | An acknowledged batch or record lost, written twice, or read back wrong after a crash; a run with one kind of sync removed that loses nothing | The runs could not go on (LazyFS did not build or mount) | |
| Spelling, licenses, and workflows | A high-severity workflow finding | A file without an SPDX header; a medium-severity workflow finding; a failing test of the CI scripts | A misspelling; a low-severity workflow finding |
| Documentation site, Packaging, Release build | | The check fails; a Release build finding names the failed step | |
| Resource budgets | The node does not start and report ready | The median time to ready or idle memory, or the memory of each empty partition, is over its budget in `docs/quality/budgets.toml`; under load, the node takes more memory than it says its caches and buffers take, plus a tenth | A clear rise from the base branch: the ranges do not overlap and the change is past the notable size in the budgets file; the base branch could not be measured |

The resource budgets check starts the release node five times per driver, alternating with the base branch built on the same runner, and compares medians. It then creates 10,000 empty partitions on each to see what one costs, and puts the node under the load of W1 for a few seconds to see that its memory stays within what it logs at start. Run it locally with `cargo xtask budgets` (Linux only); `--baseline <binary>` compares against another build. The load is `cargo xtask bench run W1 --profile smoke --check-memory`.

A workflow finding that zizmor is not confident about moves down one level. Benchmarks that get 2% or more faster are listed under "Faster than main". The rules live in `.github/scripts/collect.py` and are tested against real tool output in `.github/scripts/tests/`; change both together.

### Slow checks

A pull request runs the build, lints, docs, dependency checks, and the tests: all of them on Linux, and on macOS those that reach the system there, without the simulator and the models. It does not wait for mutation testing, instruction counts, fuzzing, crash tests, Miri, resource budgets, the release build, CodeQL, the tests on Arm, and the rest of the tests on macOS; the verdict lists them. Run the ones your change can break on your own machine before you merge, for the crates it touches. They run on `main`: most after each merge, and the ones that compare with a base (mutation testing, instruction counts, fuzzing) once a day over everything that merged since the day before. Whoever merged the change fixes what they find.

To have pull requests wait for all of them, set `SLOW_CHECKS_ON_PULL_REQUESTS` to `"true"` at the top of `.github/workflows/ci.yml`. To run everything on `main` over the changes since some commit:

```sh
gh workflow run ci.yml --ref main -f base=<full commit SHA>
```

### Command output

Anything a command prints follows [docs/terminal-output.md](docs/terminal-output.md): results on stdout, problems on stderr as `error:` and `fix:` lines, color only on a terminal and never with `NO_COLOR`, stable JSON with `--output json`, and one table of exit statuses. Use the `deras-term` crate rather than writing escape codes or exit codes by hand.

### Snapshot tests

Stable outputs, such as simulator traces for fixed seeds, are pinned with [insta](https://insta.rs) snapshots. When a snapshot changes on purpose, run `cargo insta review` (install with `cargo install cargo-insta`), accept the new output, and say in the commit why it changed.

### Benchmarks

Hot paths have [Gungraun](https://github.com/gungraun/gungraun) benchmarks, which count instructions under Valgrind instead of timing. Counts barely move between runs, so CI compares every pull request with its base branch on the same runner: more than 2% more instructions is Must fix, a rise from 0.5% is a Suggestion, and the old and new counts are in the verdict. To run them locally you need Valgrind and the runner at the same version as the `gungraun` crate:

```sh
cargo install gungraun-runner --version 0.20.2
GUNGRAUN_SAVE_BASELINE=main cargo bench   # on main
GUNGRAUN_BASELINE=main cargo bench        # on your branch
```

Everything a benchmark function does is counted, including dropping its arguments. Build test fixtures such as the in-memory file system in `setup`, and return them along with the result to a `teardown` that drops them, so that a change to the fixture does not show up as a change to the code under test.

If a slower result is worth it, for example for a correctness fix, add a line to the pull request description that starts with `Accepted regression:` and says why, then re-run the Instruction counts check (it reads the description as it is when it runs); the finding becomes a Suggestion, and the reviewer decides.

To see what a node does under load, run `cargo xtask bench run`. It builds the node and `deras-bench`, gives each half of the machine's CPUs, and runs W1 (highest rate), W2 (latency at fixed rates) and W3 (100-byte records) from [PLAN 9.3](PLAN.md#93-workloads); name W6 (a work queue) or W7 (a million messages scheduled over an hour) to run those; put `--data-root` on the disk to measure, and see `--help` for shorter and longer runs. Results land in `target/bench`, and `cargo xtask bench report DIR --data URL` turns them into the page under "How it works" on the site. Numbers from a laptop or a shared machine show what a change does on that machine, before and after; they are not published as a comparison.

`cargo xtask compare run` puts Deras and other brokers under the same load, one after the other, each in a container. The load is in `bench/`, outside the workspace, because the clients of the others bring C code and many crates; it needs Docker, CMake, and `protoc`. To add a system, or to set one up better, see `bench/src/plan.rs` and the file of the system in `bench/src/systems/`. `cargo xtask compare publish DIR` writes [the page on the site](https://deras.aprian1337.dev/docs/how-it-works/comparison/) and the table in the README, so neither is edited by hand. With `--queues` it compares them as work queues instead, and `publish` writes [that page](https://deras.aprian1337.dev/docs/how-it-works/queue-comparison/) from those results. Update every image to the newest stable version before a run, and publish what comes out, whoever wins.

### Fuzzing and Miri

Anything that parses bytes from the network or disk has a [cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html) target in `fuzz/`, and CI runs every target for 60 seconds on every pull request, with a seed taken from the commit so a run can be repeated. Each crash is run again on its saved input, on the pull request and on the base branch, so a crash the pull request did not cause does not block it. The crashing inputs are kept as the `fuzz-crashes` artifact of the run. Both need nightly Rust; CI pins the version in `NIGHTLY` in `.github/workflows/ci.yml`:

```sh
cargo install cargo-fuzz
cargo +nightly fuzz run decode -- -max_total_time=60
```

A crash saves its input under `fuzz/artifacts/`. Fix the bug, add a unit test with that input, and add the input to `fuzz/corpus/<target>/` if it reaches code the seeds did not.

The `config` target fuzzes the configuration file, the `DERAS_*` variables, and the command line together. Its checks also run on stable Rust in `cargo test -p deras-server`, over every input in `fuzz/corpus/config/` and then random inputs. To see the configuration a saved input stands for, run it with `DERAS_FUZZ_DEBUG=1 cargo +nightly fuzz run config <input>`. Its seeds are written from the TOML in `crates/deras-server/src/fuzzing/tests.rs`; after changing one, run `DERAS_WRITE_SEEDS=1 cargo test -p deras-server seeds_are_current`.

CI also runs the tests of `deras-proto` and `deras-io` under [Miri](https://github.com/rust-lang/miri), which catches undefined behavior and out-of-bounds access:

```sh
rustup toolchain install nightly --component miri,rust-src
MIRIFLAGS=-Zmiri-disable-isolation PROPTEST_CASES=8 cargo +nightly miri test -p deras-proto -p deras-io
```

### Crash tests

`crates/deras-crash` crashes Deras on a real file system, where the simulator cannot see a wrong system call. It has two kinds of run:

- `run` crashes the partition log. Each cycle starts a writer that appends with `per-batch` fsync and prints every acknowledged batch, kills it with `SIGKILL` at a seeded point, recovers the log as a restart would, and checks that every acknowledged batch is there and every batch read back is the one written at its offset.
- `server` crashes a whole node while clients of the Rust SDK use it. The clients live through every crash and send again what was not confirmed. After each restart every partition is read back: what was acknowledged must be at its offset, and nothing may be there twice, out of order, or changed. At the end, every record ever published must be there. Meanwhile a queue and a consumer group work through one of the streams: no message whose ack was confirmed may come again, and no record below a confirmed commit.

With `--lazyfs` every kill is also a power loss. [LazyFS](https://github.com/dsrhaslab/lazyfs) drops file data that was not synced, and some cycles tear a write in the middle. The tester itself keeps a journal of changes to directories and takes back those no sync covered, since LazyFS does not. The last runs leave out the syncs of segments, or of directories, and must lose data, which shows the checks can see those bugs.

On every pull request that touches the SDK, `deras-storage`, `deras-io`, `deras-meta`, `deras-proto`, `deras-server`, or the tester, CI runs 300 kill cycles and 200 power-loss cycles of the log, and 200 and 100 of a node, on ext4 and on XFS, with each compio driver. A failed cycle prints its seed, its kill point, and a command that runs the same cycles again; the logs are kept as the `crash-logs-<file system>-<driver>` artifact. To run them locally on Linux (`crash-setup.sh` needs sudo and mounts a fresh file system):

```sh
cargo build --release -p deras-crash -p deras-server
target/release/deras-crash run --work /tmp/crash-kill --cycles 300              # kill runs, any file system
target/release/deras-crash server --work /tmp/crash-node --cycles 200 --server target/release/deras-server
.github/scripts/crash-setup.sh ext4 /mnt/crash /tmp/lazyfs                      # LazyFS and a fresh ext4
target/release/deras-crash run --work /mnt/crash/power-loss --cycles 200 --lazyfs /tmp/lazyfs/lazyfs/build/lazyfs
target/release/deras-crash server --work /mnt/crash/node --cycles 100 --lazyfs /tmp/lazyfs/lazyfs/build/lazyfs
```

### Tests of the SDK

The tests of `crates/deras`, and every example in its documentation and in the site's [SDK guide](site/content/docs/guides/rust-sdk.md), run against a node from the same commit, started inside the test by `deras-embedded`. `tests/support` has a network between the two that cuts connections, loses answers, and hides the shards' own ports.

`deras-testcontainers` starts the container image instead. Its test needs Docker and an image:

```sh
DERAS_TEST_IMAGE=deras:dev cargo nextest run -p deras-testcontainers --run-ignored all
```

### The systemd unit

`packaging/systemd/deras.service` must score 2.0 or lower on `systemd-analyze security`, and CI runs a node under it on a real systemd: readiness, the sandbox, a restart after a crash, the watchdog, and a clean stop. The check installs a user, files, and a service, so run it only on a disposable machine or VM:

```sh
systemd-analyze security --offline=true packaging/systemd/deras.service   # the score alone, safe anywhere
cargo build -p deras-cli && sudo packaging/systemd/test-unit.sh target/debug/deras
```

### Tuning a machine

`packaging/test-tune.sh` runs `deras tune` in a container and compares every file before and after: a check changes nothing, `--apply` writes only its own files under `/etc`, and `--revert` leaves nothing behind. It needs Docker:

```sh
cargo build -p deras-cli && packaging/test-tune.sh target/debug/deras
```

### Packages and the container image

`packaging/test-packages.sh` signs apt and dnf repositories with a key it makes, then installs, upgrades, and removes the packages in clean containers. Pack two versions of a binary first. Name the images whose glibc is as new as your machine's, unless you built the binary on an old one, as a release does:

```sh
cargo build -p deras-cli
packaging/packages.sh target/debug/deras /tmp/old
packaging/packages.sh target/debug/deras /tmp/new 99.0.0
packaging/test-packages.sh /tmp/old /tmp/new debian:13 fedora:45
```

It needs Docker, `cargo-deb`, `cargo-generate-rpm`, `apt-utils`, `createrepo-c`, and `rpm`. The container image needs Docker alone:

```sh
packaging/container/build.sh --amd64 target/debug/deras -- --load --tag deras:dev
packaging/container/test-image.sh deras:dev
```

### Mutation testing

CI runs [cargo-mutants](https://mutants.rs) on the lines each pull request changes, and fails if a mutant survives: that means no test notices when the code is broken in that spot. Each survivor also gets an inline review comment on its line, with the change that went unnoticed, and its thread resolves itself once a test catches it. Large changes are split across up to 18 jobs that run side by side. Each process in the job is capped at 3 GiB of memory, so a mutant that keeps growing a buffer fails its own tests instead of exhausting the runner and losing the rest of its job. Run the same check locally with:

```sh
git diff origin/main... -- '*.rs' > pr.diff
cargo mutants --in-diff pr.diff
```

Fix a survivor by adding or sharpening a test. Doc examples do not count here: the mutation run uses nextest, which does not run doctests, so behavior that only a doc example checks still needs a unit test. If a mutant truly cannot be caught, or catching it is not worth a test, add it to `exclude_re` in `.cargo/mutants.toml` with a comment saying why; the reviewer decides whether that is acceptable.

### Nightly runs

Pull requests run short versions of the long checks. Every night, `.github/workflows/nightly.yml` runs them at length on `main`:

| Check | Each night |
| --- | --- |
| Simulation | 1.2 million seeds that no earlier night ran, in eight jobs, each using every core |
| Fuzzing | 30 minutes per target on every core, starting from the corpus the earlier nights grew |
| Crash tests | 5,000 kill cycles and 2,000 power-loss cycles for each of ext4 and XFS with each compio driver |
| Mutation testing | Sundays: every mutant of `deras-storage`, `deras-core`, and `deras-proto` |

Nightly results never block a pull request. Instead, each distinct failure gets one issue, labelled `bug`, with the exact command that reproduces it: a seed for the simulator, the crash input itself (base64, small enough to paste) for a fuzz target, a `cargo mutants` command for a survivor, a seed and a cycle count for the crash tests. A failure that comes back the next night updates the same issue rather than opening another. Before each night's new work, the seeds and inputs of open issues run again, and an issue closes itself only when its own failure passes. A check that does not finish gets an issue too, labelled `area/ci`. The run's summary says how many seeds, inputs, and mutants ran.

To fix a nightly failure, fix the bug and add the seed or input as a regression test in the same pull request (see "Testing requirements" in `AGENTS.md`): a test in `crates/deras-sim/tests/` that runs the seed, or a unit test with the input plus the input in `fuzz/corpus/<target>/`. The night after it merges, the issue closes.

Maintainers can start a run from the Actions tab with other sizes or a fixed seed range. A run on a branch only reports what it would change in issues, unless "Open and close issues" is ticked. The logic lives in `.github/scripts/nightly.py`, tested in `.github/scripts/tests/test_nightly.py`.

## Releases

Maintainers do not tag or publish by hand. Merging to `main` releases nothing. When a release is due, a maintainer runs the Release workflow by hand, which opens a release pull request with the next version and changelog; merging that pull request publishes the crates, tags `vX.Y.Z`, and builds, signs, and attaches the binaries before the GitHub Release goes public. Releases follow milestones: M1 ships as 0.0.2, each later milestone as the next 0.0.x, and fixes for security or data-loss bugs ship in between. See `PLAN.md` section 12.

## License

By contributing, you agree that your contributions are licensed under the Apache License 2.0. Every new source file starts with SPDX headers (`reuse lint` checks this).
