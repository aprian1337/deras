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
seed 7: retention: 439 steps, trace 34ae8f4e4699613e
seed 7: disk full: 665 steps, trace 334efbd289de367e
seed 7: stream catalog: 239 steps, trace bfc6c4e38eae0125
seed 7: cold reads: 619 steps, trace 06b512cd2f8cbb85
seed 7: idempotent producer: 286 steps, trace 9622cfc96a7d7517
seed 7: serving: 406 steps, trace 7ef43144c1fa3848
seed 7: storage faults (misdirected write): 87 steps, trace 12df7672d7b917b8
all invariants held
```

The trace is a hash of every event processed. The same seed gives the same hash on every machine, which is how a failure found in CI replays exactly on your laptop.

## What a scenario checks

Each seed runs every scenario.

- **Counter:** a toy replicated counter that proves the machinery before the real consensus code arrives. For three seconds of virtual time, the network delays, drops, duplicates, and reorders messages, and partitions come and go while clients increment random nodes, then the network heals for two seconds. After every event, no node believes another counted more than it did; at the end, every node agrees on every count.
- **Partition log:** producers append to one partition and consumers read it, while the node crashes now and then, sometimes tearing writes, and sometimes crashes again while it recovers. After every recovery the log holds a prefix of what was appended, never less than was synced, and every read returns what a model of the log holds.
- **Disk full:** the same log on a disk that fills up. Producers arrive faster than the disk has room for, something else on the disk now and then takes all but a few blocks, retention frees space, and the node crashes on a full disk, until space returns for good. A write on a full disk fails with a retryable error that names the disk, only batches nobody was told are written are ever discarded, every read succeeds while the disk is full, no discarded batch comes back after a crash, and once space returns every new write gets in.
- **Stream catalog:** requests create, change, and delete streams, with bad settings and stale epochs among them, while the disk halts partway through a change and the node crashes, sometimes again while it recovers. After each restart the streams are as before the interrupted request or as after it, a retry with the request's token acts at most once, the directories on disk match the streams, and a directory the node never made is moved aside with what it holds, never deleted.
- **Serving:** clients talk to a node of two shards in the native protocol, through the server's own sessions and engines. Producers keep up to five batches in flight, often through the shard that does not serve their partition, and fetchers wait at the end of each partition for new records. Bytes reach either side in pieces, connections are cut with requests and answers on the wire, and the node crashes. Every request is answered once, a request on the wrong shard names the right one, an offset once read always holds the same batch, every acknowledged batch survives each crash at its offsets, and each producer's retries leave its batches in the log once each, in order.

Each scenario also runs with bugs planted on purpose, and a test checks that the scenario catches every one, so a check that stops checking shows up as a failing test.

Traces for a few fixed seeds are pinned as snapshots, so a change that alters the simulator's behavior shows up in review.
