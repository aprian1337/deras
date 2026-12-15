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
seed 7: counter: 2064 steps, trace ec0b91b18817083a
seed 7: partition log: 350 steps, trace efec4380fc9b1606
seed 7: disk full: 665 steps, trace aff1f79ea8f74f10
all invariants held
```

The trace is a hash of every event processed. The same seed gives the same hash on every machine, which is how a failure found in CI replays exactly on your laptop.

## What the scenarios check

Each seed runs every scenario. A scenario that breaks an invariant names it and the virtual time it happened.

**Counter.** A toy replicated counter that proves the network machinery. For three seconds of virtual time, the network delays, drops, duplicates, and reorders messages, and partitions come and go while clients increment random nodes. Then the network heals for two seconds.

- **Safety, after every event:** no node believes another node counted more than that node did.
- **Liveness, at the end:** every node agrees on every count.

**Partition log.** One partition's log on a simulated disk, driven by a group-commit loop: producers arrive while fsyncs run, consumers read by offset and by time, and the process crashes at random points, sometimes tearing writes and sometimes crashing again during recovery.

- After every recovery the log holds a prefix of what was appended, ending on a batch boundary, and never less than what was synced.
- Every read returns exactly the batches the model holds, never past the committed offset.
- After a clean close and a crash, every batch is there.

**Disk full.** The same log on a disk that fills up. Producers arrive faster than the disk has room for, something else on the disk now and then takes all but a few blocks, retention frees space, and the process crashes on a full disk. At the end, space returns for good.

- A write on a full disk fails with a retryable error that names the disk, and the log keeps working.
- Only batches nobody was told are written are ever discarded.
- Every read succeeds while the disk is full.
- After a crash, no discarded batch comes back.
- Once space returns, every new write gets in.

Each scenario also runs with known bugs planted, such as a read that flips a byte or a full disk that never lets writes resume, to show that its checks catch them. The totals and a digest of 256 fixed seeds are pinned as snapshots, so a change that alters any run shows up in review.
