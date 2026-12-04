+++
title = "Try it before the first release"
description = "Clone the repository, run the simulator and the checks CI runs, and pick a first issue."
weight = 1
+++

There is no release to install until 0.0.2. You can still run Deras's simulator and its test suite today, which is also the setup for contributing.

## What you need

- Git, and Rust through [rustup](https://rustup.rs). The repository pins its toolchain in `rust-toolchain.toml`, and rustup installs it on the first build.
- Linux or macOS. Linux uses `io_uring` when the kernel allows it.

## Clone and build

```sh
git clone https://github.com/aprian1337/deras.git
cd deras
cargo build
```

## Replay a cluster under faults

```sh
cargo xtask sim --seeds 1000
```

```text
1000 seeds, 1554686 steps, 0 failed
```

Each seed is a full run of a simulated cluster: messages are delayed, dropped, duplicated, and reordered, and the network splits and heals while invariants are checked after every event. Run one seed on its own to see its trace:

```sh
cargo xtask sim --seed 7
```

```text
seed 7: 2064 steps, trace ec0b91b18817083a
all invariants held
```

Run it twice, or on another machine, and the trace is the same. That is how a failure CI finds replays exactly on your laptop. [Simulation](@/docs/internals/simulation.md) explains what is checked.

## Run the checks CI runs

```sh
cargo xtask ci
```

This runs formatting, clippy, the tests, and the doc tests. When it passes locally, the same checks pass on your pull request.

## Make a first change

1. Pick an issue labeled [good first issue](https://github.com/aprian1337/deras/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22). Each one says what done looks like and where to start.
2. Comment on the issue so nobody else picks it up.
3. Follow [CONTRIBUTING.md](https://github.com/aprian1337/deras/blob/main/CONTRIBUTING.md) for commits and pull requests.

Questions are welcome on the issue itself, or in a new issue if none fits.
