+++
title = "Simulation"
description = "Run whole clusters under faults and replay any run from its seed."
weight = 2
+++

The simulator runs a cluster of state machines on a virtual clock and delivers their messages through a simulated network. Every random choice comes from one seeded generator, so a run is fully decided by its seed: the same seed always produces the same events in the same order.

## Run it

```sh
cargo xtask sim --seeds 100
```

This runs seeds 0 to 99 in release mode and prints a summary. Start somewhere else with `--from`:

```sh
cargo xtask sim --seeds 100 --from 5000
```

## Replay a seed

When a seed fails, run it alone to see its trace:

```sh
cargo xtask sim --seed 7
```

```text
seed 7: 2064 steps, trace ec0b91b18817083a
all invariants held
```

The trace is a hash of every event processed. The same seed gives the same hash on every machine, which is how a failure found in CI replays exactly on your laptop.

## What a scenario checks

Today the simulator runs a toy replicated counter, which exists to prove the machinery before the real storage and consensus code arrives. For three seconds of virtual time, the network delays, drops, duplicates, and reorders messages, and partitions come and go while clients increment random nodes. Then the network heals for two seconds. Two invariants are checked:

- **Safety, after every event:** no node believes another node counted more than that node did.
- **Liveness, at the end:** every node agrees on every count.

Traces for a few fixed seeds are pinned as snapshots, so a change that alters the simulator's behavior shows up in review.
