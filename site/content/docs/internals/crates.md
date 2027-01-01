+++
title = "Crates"
description = "What each crate in the workspace does."
weight = 1
+++

The workspace keeps protocol and consensus logic apart from anything that does I/O. A CI check fails if the logic crates ever depend on a runtime.

| Crate | Holds |
|---|---|
| `deras-core` | State machines: pure logic with no I/O, driven by `step(now, input)` |
| `deras-proto` | Wire types and frame encoding, also free of I/O |
| `deras-io` | The seam to the outside world: clock, randomness, network, and storage traits, with in-memory doubles for tests and the real implementation on the compio runtime |
| `deras-sim` | The deterministic simulator that runs state machines on a virtual clock and network |
| `deras-server` | The node: one shard per core, each running the state machines on the real runtime |
| `deras-cli` | The `deras` command, the one program a release ships: it runs a node, works with streams, checks the machine, and upgrades itself |
| `deras-term` | How every command writes to the terminal |
| `deras-release` | The signed list of releases that update checks read |
| `deras` | The Rust SDK, published for users |
| `deras-embedded` | A whole node inside another program, for tests |
| `deras-testcontainers` | The container image as a Testcontainers module |
| `deras-bench` | The load generator: it sends at a fixed rate, times each record from when it was due, and writes the report |
| `deras-crash` | The tester that kills a node, or cuts its power, and checks what is left |

## State machines without I/O

Every piece of core logic is a state machine that takes an input and the current time and returns outputs. It never reads a clock, opens a socket, or touches a disk. The server feeds it real events; the simulator feeds it simulated ones. Because the same code runs in both, a bug the simulator finds is a bug in the shipped code, not in a model of it. [ADR 0002](https://github.com/aprian1337/deras/blob/main/docs/adr/0002-sans-io-state-machines.md) records the decision.
