# AGENTS.md

Guidance for AI coding agents working in this repository. `CLAUDE.md` imports this file.

## Project

Deras is a message broker that unifies event streaming and message queuing on one replicated log, written entirely in Rust, with a built-in web console. It aims to be a serious open source project, not a prototype.

- **`PLAN.md` is the source of truth** for scope, architecture, milestones, and benchmarks. Read the relevant section before starting any task.
- Work follows the milestones in `PLAN.md` section 11, in order; the open ones are on GitHub. Do not start features from a later milestone.
- Everything in this repository is written in **English**: code, comments, docs, commit messages, issues.

## Architecture rules

These are invariants. Do not break them without an accepted ADR in `docs/adr/`.

1. **Sans-I/O core.** `deras-raft`, `deras-core`, `deras-storage`, and `deras-meta` must not perform I/O, read clocks, spawn tasks, or use randomness directly. They receive time, randomness, and I/O completions as inputs and emit requests as outputs. If you need one of these, add it to the `deras-io` traits.
2. **Thread-per-core data plane.** Data-plane code runs on `compio` shards. No `tokio`, no `Arc<Mutex<_>>`, and no blocking calls in data-plane crates. Cross-shard communication goes through the message-passing layer only.
3. **Control plane is separate.** `tokio`, `axum`, and Leptos SSR live only in control-plane crates (`deras-admin`, `deras-console`, `deras-gateway-http`, the control-plane part of `deras-server`).
4. **No allocation on the produce/fetch hot path.** Use the shard buffer pools.
5. **Bounded everything.** Every channel, queue, buffer, and cache needs an explicit limit and a backpressure path.
6. **The partition log is the Raft log.** Never introduce a second write of record data.
7. **fsync failures are fatal** for the affected replica. Never retry them silently.
8. **Shared types live in `deras-proto`.** The server, SDK, CLI, and console use the same request/response types.
9. **io_uring is optional at runtime.** Every data-plane path must work on the polling driver too. CI runs the test suite on both drivers.
10. **The SDK stays thin.** The Rust SDK (`crates/deras`, published as `deras`) handles connections, routing, batching, retries, and flow control only. Logic that every SDK would need to reimplement belongs in the broker. Any change to the native protocol updates the specification and `deras-conformance` in the same pull request.
11. **API contracts are generated, not written.** OpenAPI comes from the HTTP handlers and AsyncAPI from streams and schemas. Never hand-edit generated specs; change the code.

## Reliability and security rules

These come from `PLAN.md` sections 5.10 and 5.18. Breaking one is a bug, even if tests pass.

- Never weaken a durability default (`acks=quorum`, fsync before ack, delivery limit with dead-lettering, `reject-publish` for queues). Faster modes must be opt-in, named as trade-offs, and visible in metrics and the console.
- Never treat a checksum failure as end of log, never truncate committed entries, and never delete data because local metadata is unreadable.
- Every message that is not delivered must have an explicit reason that is logged and counted.
- Every new API endpoint needs an entry in the authorization matrix and an RBAC check, including read-only endpoints. Only `/livez` and `/readyz` may be unauthenticated.
- Secrets are write-only: never return, log, or export a stored secret, and redact them in debug bundles.
- All outbound network requests go through the egress policy. No new code path may open arbitrary URLs from config or user input.
- No dynamic code loading. Extensions are WASM components only.
- Every limit (sizes, counts, rates, decompression ratio) has a default and is enforced before the work is done.
- New metrics and spans follow the OpenTelemetry messaging semantic conventions at the version pinned for the release.

## Agent skills

Project skills live in `.claude/skills/` and are pinned in `skills-lock.json` (restore with `npx skills install`, update with `cargo xtask skills update`, which commits nothing: read what changed before you do). Read the skill before the work it is for begins. "Required" means that the work is not done without it.

| Skill | Use it for |
|---|---|
| [`build-ui`](.claude/skills/build-ui/SKILL.md) | **Required** for every page, console screen, component, chart and image that people see. Start here, with [DESIGN.md](DESIGN.md) beside it: that is the direction, and it wins over the skill's own |
| [`find-ui-references`](.claude/skills/find-ui-references/SKILL.md) | **Required** before a new page, screen or kind of chart: what it is based on |
| [`make-ui-images`](.claude/skills/make-ui-images/SKILL.md) | **Required** for images and illustrations |
| [`add-ui-motion`](.claude/skills/add-ui-motion/SKILL.md) | **Required** for animation and transitions |
| [`check-ui`](.claude/skills/check-ui/SKILL.md) | **Required** before any of the above is called finished |
| [`no-slop`](.claude/skills/no-slop/SKILL.md) | **Required** for what people read or see: pages, docs, messages |
| [`diagnosing-bugs`](.claude/skills/diagnosing-bugs/SKILL.md) | **Required** for a hard bug, a failing simulation seed, and performance work |
| [`tdd`](.claude/skills/tdd/SKILL.md) | A feature or a fix that can begin with a test |
| [`codebase-design`](.claude/skills/codebase-design/SKILL.md) | The interface of a crate or module, where a seam goes, code that is hard to test |
| [`domain-modeling`](.claude/skills/domain-modeling/SKILL.md) | Naming a concept, `GLOSSARY.md`, an ADR in `docs/adr/` |
| [`research`](.claude/skills/research/SKILL.md) | A technology decision checked against primary sources; results go into `PLAN.md` Appendix A |
| [`perfect-docs`](.claude/skills/perfect-docs/SKILL.md) | A page of the documentation website (`PLAN.md` section 17) |
| [`writing-for-agents`](.claude/skills/writing-for-agents/SKILL.md) | **Required** before editing this file or a skill |

Where a skill's general advice conflicts with this file or `PLAN.md`, this file and `PLAN.md` win. `cargo xtask skills` checks that this table, the directory and the lock file name the same skills.

### Issue tracker

GitHub Issues on `deras-io/deras`, grouped by milestones that match `PLAN.md` section 11. See `docs/agents/issue-tracker.md`.

### Triage labels

`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` and `docs/adr/` at the repository root. See `docs/agents/domain.md`.

## Dependency policy

- Pure Rust only. The single approved exception is the `rustls` crypto provider (`aws-lc-rs`), with a `pure-rust` feature using `rustls-graviola`.
- Before adding a dependency: check that it has no C/C++ build step, is maintained, and is license-compatible with Apache-2.0 (`cargo deny check` must pass). Prefer what is already in the workspace.
- Put versions in `[workspace.dependencies]` only; crates reference them with `workspace = true`.

### Always use current versions and current docs

- **Docs:** before writing code against any library, look up its current documentation through the Context7 MCP server (configured in `.mcp.json`): resolve the library ID, then fetch the docs for the topic you need. Do not rely on memory for APIs; crates in this stack (compio, leptos, wasmtime, rustls, axum) change between releases.
- **Versions:** add dependencies with `cargo add <crate>` (run from the workspace root, then move the entry into `[workspace.dependencies]`), which resolves the latest release from crates.io. Never type a version number from memory. To check what is newest, use `cargo search <crate> --limit 1` or `cargo info <crate>`.
- **Upgrades:** run `cargo update` for compatible updates and `cargo upgrade --incompatible` (cargo-edit) for new major versions; read the changelog through Context7 or the crate's repository before accepting a breaking upgrade.
- **Pre-releases:** do not depend on alpha, beta, or release-candidate versions unless an ADR accepts the risk.
- **Lockfile:** `Cargo.lock` is committed. Dependabot opens weekly grouped PRs for Cargo and GitHub Actions; CI must pass before merging.
- **Tools and actions:** pin GitHub Actions to the latest release by full commit SHA, and install CLI tools (`cargo-nextest`, `cargo-deny`, `dist`) at their latest release in CI with `cargo binstall`.

## Code standards

- Rust edition 2024, stable toolchain. MSRV policy is in `PLAN.md` section 12.
- `cargo fmt` and `cargo clippy --workspace --all-targets -- -D warnings` must be clean. Workspace lints are configured in the root `Cargo.toml`.
- Libraries use `thiserror` with typed errors. `anyhow` is allowed only in binaries, `xtask`, and tests.
- No `unwrap()`, `expect()`, or `panic!` in non-test code unless the invariant is proven locally; when used, the message states the invariant.
- Assert invariants in production code (`assert!`, not only `debug_assert!`) in storage, Raft, share-group, and metadata code: preconditions, postconditions, and what must never happen. Check data when it is written and again when it is read. See `PLAN.md` 16.1.
- Use newtypes for identifiers and units (`Offset`, `Term`, `PartitionId`, `Bytes`, `Millis`). When a plain number is unavoidable, put the unit in the name (`timeout_ms`).
- No wildcard `_` arms when matching enums the crate owns. Public enums and structs are `#[non_exhaustive]`.
- Every loop over external input, every retry loop, and every network wait has an explicit bound or timeout.
- Correctness never depends on a clean shutdown. The server aborts on panic and recovers on start; never use `catch_unwind` for control flow. Library crates (`deras`, `deras-embedded`) must not panic on any network input.
- `unsafe` requires a `// SAFETY:` comment explaining why it is sound, a test that runs under Miri, and a reviewer sign-off. Keep it inside small, dedicated modules.
- Public items in library crates have doc comments. Comments explain why, not what.
- On-disk formats and wire formats are versioned. Any change to them needs a version bump, a migration or negotiation path, and an ADR, and it is gated behind a cluster feature level so that the previous binary can still run until the level is finalized (`PLAN.md` 16.5).
- Every crate sets `[lints] workspace = true`. Do not add crate-level `allow` attributes to silence a workspace lint without a comment saying why.
<!-- REUSE-IgnoreStart -->
- Every source file starts with SPDX headers (`SPDX-License-Identifier: Apache-2.0` and `SPDX-FileCopyrightText`).
<!-- REUSE-IgnoreEnd -->

## Errors and APIs

See `PLAN.md` 16.3 and 16.4.

- A new error gets a stable numeric code in `deras-proto` and a class (`retryable`, `refresh_and_retry`, `throttled`, `fatal`). Never reuse or renumber a code.
- HTTP errors are RFC 9457 problem details carrying the same code. Error messages state what happened, the expected value or limit, and what to do; never secrets or payload data.
- Retries live in the SDK only: capped exponential backoff with full jitter, inside the client's retry budget, for retryable classes only, and for writes only when they are idempotent.
- Every request has a deadline, and it is passed down to every call the request makes.
- New list endpoints paginate with opaque page tokens from the start. Long-running admin work returns an operation resource. Mutating endpoints accept a request ID.
- Breaking a published API (Rust crate, HTTP API, native protocol, on-disk format) needs a `BREAKING CHANGE` commit with upgrade notes while on 0.0.x, and from 0.1.0 also an ADR and a new release line; `cargo-semver-checks` and the spec diffs must pass or the version must change (PLAN.md 12.1).

## Testing requirements

A change is not done until it is tested at the right layer (see `PLAN.md` section 10):

- New logic: unit tests plus property tests for anything with invariants.
- Changes to Raft, share groups, consumer groups, transactions, or diskless commit: update the `stateright` model in `models/` and add simulation scenarios in `deras-sim`.
- Changes to codecs or parsers: add or extend a `cargo-fuzz` target.
- Bugs found by simulation must be fixed together with the seed that reproduces them as a regression test.
- Bugs in core crates: check that a test would have caught them by running `cargo mutants` on the changed code. A surviving mutant means a test is missing.
- CLI output, error messages, and generated specs use `insta` snapshot tests; review snapshot changes like code.
- A flaky test is a bug: open an issue with an owner. Quarantine lasts at most 14 days, then the test is fixed or deleted. Never add sleeps or retries to make a test pass.
- Hot-path changes need instruction-count benchmark results (and a flame graph for optimizations) in the commit or PR description.

## Commands

Keep this list current:

```sh
cargo xtask ci            # fmt, clippy, tests, doc tests, lint inheritance, pure-Rust check
cargo xtask lints         # every crate inherits the workspace lints
cargo xtask pure-rust     # no C or C++ in the default build except the crypto provider
cargo xtask skills        # the skills table above, .claude/skills and skills-lock.json agree
cargo xtask sans-io       # state machine crates reach no runtime or simulator
cargo xtask budgets       # release node's time to ready and idle memory against docs/quality/budgets.toml (Linux)
cargo nextest run         # tests
DERAS_UPDATE_REFERENCE=1 cargo test -p deras-cli  # regenerate the command reference on the site
cargo insta review        # accept or reject changed snapshots
cargo mutants --in-diff pr.diff  # mutation testing on a diff, as CI runs it (CONTRIBUTING.md)
cargo +nightly fuzz run decode -- -max_total_time=60  # fuzz the frame decoder (`message`: every API's messages, `client`: what the SDK reads)
cargo +nightly miri test -p deras-proto -p deras-io   # Miri (MIRIFLAGS=-Zmiri-disable-isolation PROPTEST_CASES=8)
cargo xtask sim --seeds 10000   # deterministic simulation; a failure prints its seed
cargo run --release -p deras-crash -- run --work /tmp/crash --cycles 300  # kill-and-recover runs of the partition log (Linux)
cargo run --release -p deras-crash -- server --work /tmp/crash-node --cycles 200  # the same for a whole node with SDK clients
.github/scripts/crash-setup.sh ext4 /mnt/crash /tmp/lazyfs  # LazyFS and a fresh file system for power-loss runs (sudo)
cargo xtask sim --seed 42       # replay one seed
cargo bench -p deras-core --bench counter  # Gungraun instruction counts (needs valgrind and gungraun-runner)
cargo bench -p deras-proto --bench protocol -- --tools=dhat  # protocol hot paths, with allocation counts
cargo xtask bench run W1  # macro benchmark workload, see PLAN.md section 9
cargo xtask compare run   # Deras and other brokers under the same load (needs Docker), see bench/
cargo xtask site          # build the documentation website (Astro, Starlight, Pagefind; needs Node.js)
cargo xtask site serve    # serve it locally with live reload
cargo xtask site check    # test the landing page's model, build, and check every internal link
cargo mutants --in-diff <(git diff main)   # mutation testing on changed code
reuse lint                # license headers
packaging/test-tune.sh target/debug/deras  # what `deras tune --apply` and `--revert` do to a machine (Docker)
sudo packaging/systemd/test-unit.sh target/debug/deras  # the systemd unit; disposable machines only
zizmor .github/workflows  # workflow security audit
```

## Deployment and integration

- A change that adds a config option must document it, give it a safe default, and make `deras config validate` check it.
- A change to startup, shutdown, or clustering must keep `deras dev`, the container image, the compose file, and the Helm chart working; CI starts each one.
- Prefer open standards for integration (CloudEvents, W3C Trace Context, OpenTelemetry, Standard Webhooks) over custom formats.
- A user-facing change updates the website docs in `site/` in the same change (`PLAN.md` section 17). Tutorial commands must stay runnable; CI executes them.
- Software never upgrades itself and never sends identifying data when checking for updates. Update checks read only the signed release manifest, go through the egress policy, and stay silent in non-interactive use (`PLAN.md` section 18).
- A change that removes or deprecates a config option, API, or protocol version must also be detected by `deras upgrade preflight`.
- Every new alert links to a runbook. Every new config option, metric, CLI command, and error code appears in the generated reference; do not document them by hand.

## CI and repository security

- Pin every GitHub Action to a full commit SHA. Workflows start from `permissions: {}` and grant the minimum per job. Use `pull_request_target` only in `pull-request.yml`, whose jobs never check out or run pull request code; never expose secrets to jobs that run fork code, and set `persist-credentials: false` on checkout. `zizmor` must pass.
- Publishing to crates.io uses trusted publishing only. Never create or store a long-lived registry token.
- Releases come from `release-plz` release PRs; do not bump versions, edit the changelog, or create tags by hand. Merging to `main` never publishes; merging the release PR does.
- A new CI job is added to the `needs` list of the `CI result` job in `ci.yml`, which is the only check branch rules require.
- Validate workflow changes locally with `actionlint` and `zizmor --persona pedantic .github` before pushing.

## Keeping decisions current

`PLAN.md` Appendix A records what each technology decision was checked against and when. Before starting a milestone, re-check the rows that milestone depends on and update the appendix with sources. If a finding changes a decision, write an ADR first.

**Research comes before every design decision.** Read how established systems solve the same problem, begin with what has proven itself, and adapt it so that Deras does the work faster and with less.

- An architecture decision needs an ADR with the systems and sources that were read, the options that were weighed, a measurement or a model behind the choice, and why it fits Deras.
- A smaller choice needs its reason in the pull request.

## Benchmarks

Benchmark code and results follow the fairness rules in `PLAN.md` section 9.2. Never publish or commit comparison numbers that do not include configs, versions, hardware, and raw histograms. Never tune a competitor below its vendor-recommended production settings.

## Git

- Commit each meaningful, self-contained change on its own; a ticket usually takes several commits, not one. Every commit builds and passes tests on its own.
- Commit messages follow Conventional Commits, in English:
  - Subject: `type(scope): summary`, lowercase, imperative mood, no trailing period, at most 72 characters. Types: `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`, `revert`. Scope is the area (`storage`, `raft`, `io`, `ci`, ...). Add `!` after the type for a breaking change and explain it in a `BREAKING CHANGE:` trailer.
  - Body, after a blank line and wrapped at 72 characters: why the change is needed and what it changes in behaviour, not a restatement of the diff. Omit it only when the subject says everything.
  - Trailers, after a blank line: every commit references the issue it belongs to with `Refs: #N`; the commit that completes the issue uses `Closes: #N` (or `Fixes: #N` for a bug). Work without an issue gets one first.
- Example:

  ```
  feat(io): add in-memory file double with fault hooks

  Tests inject failed writes and short reads, so recovery code can
  be exercised without a real disk.

  Refs: #10
  ```
- Changes go through pull requests to `main`; CI and labels run on every pull request. Pull requests are merged with a merge commit (`Merge pull request #N from …`, with the pull request title as its body), so `main` shows which pull request brought each change and every commit underneath lands as is and feeds the changelog: each commit must be a Conventional Commit, build, and pass tests on its own. Clean up history (`git rebase -i`) before asking for review; rebase on `main` instead of merging `main` into the branch. Run `cargo xtask ci` before opening one.
- Do not add a `Co-Authored-By` or any agent or session trailer to a commit.
- Never mention Claude, AI assistance, or any agent in commit messages, release notes, or changelogs, and do not write such mentions into pull request or issue text yourself. A footer that the posting tool appends automatically to a pull request or issue is accepted.
- Architecture changes start as an ADR in `docs/adr/NNNN-title.md`.
- Name another broker in a pull request, issue, commit, branch or changelog only where the comparison is the subject (the benchmark, its results and pages) or it is part of a feature's name. ADRs and `PLAN.md` cite them as sources.
- Say what changed and what was measured, also where another system does better. No text sells Deras or keeps score.
