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
| Mutation testing (cargo-mutants) | Changed lines where breaking the code fails no test |
| Instruction counts (Gungraun) | Hot paths that got more than 2% more expensive than the base branch |
| Fuzzing (cargo-fuzz) | Parsers that crash on malformed bytes; each target runs for 60 seconds |
| Miri | Undefined behavior and out-of-bounds access in `deras-proto` and `deras-io` |
| Dependency and license checks | Advisories, banned licenses, and C or C++ code outside the crypto provider |

[CONTRIBUTING.md](https://github.com/aprian1337/deras/blob/main/CONTRIBUTING.md) has the commands for running each one locally.
