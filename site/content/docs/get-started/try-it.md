+++
title = "Run from source"
description = "Clone the repository, write and read a stream, replay a cluster under faults, and pick a first issue."
weight = 1
+++

There is no release to install until 0.0.2. You can still build Deras, try a node on your own machine, and run its simulator and its tests today, which is also the setup for contributing.

## What you need

- Git, and Rust through [rustup](https://rustup.rs). The repository pins its toolchain in `rust-toolchain.toml`, and rustup installs it on the first build.
- Linux or macOS. Linux uses `io_uring` when the kernel allows it.

## Clone and build

```sh
git clone https://github.com/aprian1337/deras.git
cd deras
cargo build
```

## Write and read a stream

`deras dev` runs a node to try things on. It listens on your own machine only, has no authentication, and forgets everything when it stops:

```sh
export PATH="$PWD/target/debug:$PATH"
deras dev
```

```text
warning: this node is for development: anyone who can reach it can read and change everything
  fix: use `deras start` for data you need
ready on deras://127.0.0.1:7400; Ctrl-C stops it
  read:   deras tail sample
  write:  deras produce sample hello
```

In a second terminal, create a stream, write to it, and read it back:

```sh
deras stream create orders --partitions 3
deras produce orders '{"id":7}' --key customer-1
deras consume orders
```

```text
created stream orders with 3 partitions
wrote 1 record to orders
{"id":7}
read 1 record from orders
```

`deras tail orders -v` keeps printing what arrives, with the partition, offset, time, and key of each record. Every command takes `--output json` for scripts and explains itself with `--help`; [Commands](@/docs/reference/commands.md) lists them all.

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
seed 7: partition log: 350 steps, trace efec4380fc9b1606
seed 7: retention: 439 steps, trace 34ae8f4e4699613e
seed 7: disk full: 665 steps, trace 334efbd289de367e
seed 7: stream catalog: 239 steps, trace bfc6c4e38eae0125
seed 7: cold reads: 619 steps, trace 06b512cd2f8cbb85
seed 7: idempotent producer: 286 steps, trace 9622cfc96a7d7517
seed 7: serving: 406 steps, trace 7ef43144c1fa3848
seed 7: storage faults (misdirected write): 87 steps, trace 12df7672d7b917b8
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
