+++
title = "Run from source"
description = "Clone the repository, run a node, replay a cluster under faults, and pick a first issue."
weight = 8
+++

Build Deras yourself to run its simulator and its tests, or to try what has not been released yet. It is also the setup for contributing.

## What you need

- Git, and Rust through [rustup](https://rustup.rs). The repository pins its toolchain in `rust-toolchain.toml`, and rustup installs it on the first build.
- Linux or macOS. Linux uses `io_uring` when the kernel allows it.

## Clone and build

```sh
git clone https://github.com/aprian1337/deras.git
cd deras
cargo build
```

## Run a node

```sh
export PATH="$PWD/target/debug:$PATH"
deras dev
```

It runs until Ctrl-C. In a second terminal, with the same `PATH`, follow the [Quickstart](@/docs/get-started/quickstart.md) from "Create a stream" on.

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
seed 7: counter: 2064 steps, trace ec0b91b18817083a
seed 7: partition log: 350 steps, trace e8e12c387d86408e
seed 7: retention: 439 steps, trace fc7e4f7b49e4308a
seed 7: disk full: 665 steps, trace eb3eeb7360b0661c
seed 7: stream catalog: 239 steps, trace 30344f0d23a62be3
seed 7: cold reads: 619 steps, trace 8e30f7f2d58010c5
seed 7: idempotent producer: 286 steps, trace 81c178cb91d568ce
seed 7: serving: 406 steps, trace 1cb9b044674e7b8e
seed 7: share groups: 350 steps, trace d6f438f8e6b439c0
seed 7: consumer groups: 645 steps, trace 89436f66f6459fc4
seed 7: stream limits: 100 steps, trace c126402673723a8b
seed 7: storage faults (misdirected write): 87 steps, trace a230ab8b5377bf94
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
