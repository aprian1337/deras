+++
title = "Testing"
description = "The checks every pull request runs, and how to run them yourself."
weight = 3
+++

Every pull request runs the same checks, and a single required job, "CI result", gates the merge. Run the core of it locally with:

```sh
cargo xtask ci
```

That runs formatting, clippy, the tests, and the doc tests as CI does. The checks below run in CI as well.

| Check | What it catches |
|---|---|
| Property tests (proptest) | Encoders and state machines that break on inputs nobody wrote by hand |
| Snapshots (insta) | Unintended changes to stable output, such as simulator traces |
| Storage fault simulation | Recovery that loses an acknowledged batch or returns a corrupted one, under bit flips, torn, misdirected and lost writes, and failed syncs; 128 seeds per fault |
| Mutation testing (cargo-mutants) | Changed lines where breaking the code fails no test |
| Instruction counts (Gungraun) | Hot paths that got more than 2% more expensive than the base branch |
| Crash tests (`deras-crash`) | Acknowledged messages lost or written twice when a node is killed or loses power, on ext4 and XFS, while clients publish to it |
| Fuzzing (cargo-fuzz) | Parsers that crash on malformed bytes; each target runs for 60 seconds |
| Miri | Undefined behavior and out-of-bounds access in `deras-proto` and `deras-io` |
| Dependency and license checks | Advisories, banned licenses, and C or C++ code outside the crypto provider |

## Every night

Some bugs need far more runs than a pull request can wait for. Every night, `main` gets:

| Check | How much |
|---|---|
| Deterministic simulation | 1.2 million seeds that no earlier night ran |
| Crash tests | About 40,000 kills and power losses, with new seeds |
| Fuzzing | 30 minutes per target on every core, with a corpus that grows from night to night |
| Mutation testing | Every mutant of the storage, core, and protocol crates, once a week |

Nightly results do not block pull requests. Each distinct failure opens one issue with the seed or input that reproduces it; the issue is updated while the failure keeps coming back and closes itself once it passes.

[CONTRIBUTING.md](https://github.com/aprian1337/deras/blob/main/CONTRIBUTING.md) has the commands for running each one locally.
