+++
title = "Simulation"
description = "Run whole clusters under faults and replay any run from its seed."
weight = 2
+++

The simulator runs a cluster of state machines on a virtual clock and delivers their messages through a simulated network. Every random choice comes from one seeded generator, so a run is fully decided by its seed: the same seed always produces the same events in the same order.

![One seed decides what the simulated clock, network and disk do: when time moves, which messages are late, lost or out of order, and which writes are torn. They drive the same log, queue and group code that a node runs. Every promise is checked while it runs, and the run ends in a trace that is the same for that seed on every machine.](@/diagrams/simulation.svg)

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
seed 7: partition log: 350 steps, trace e8e12c387d86408e
seed 7: retention: 439 steps, trace fc7e4f7b49e4308a
seed 7: disk full: 665 steps, trace eb3eeb7360b0661c
seed 7: stream catalog: 239 steps, trace 30344f0d23a62be3
seed 7: cold reads: 619 steps, trace 8e30f7f2d58010c5
seed 7: idempotent producer: 286 steps, trace 81c178cb91d568ce
seed 7: serving: 406 steps, trace 1cb9b044674e7b8e
seed 7: share groups: 549 steps, trace 5883bd97d1f18ddd
seed 7: consumer groups: 645 steps, trace 89436f66f6459fc4
seed 7: stream limits: 100 steps, trace c126402673723a8b
seed 7: storage faults (misdirected write): 87 steps, trace a230ab8b5377bf94
all invariants held
```

The trace is a hash of every event processed. The same seed gives the same hash on every machine, which is how a failure found in CI replays exactly on your laptop.

## What a scenario checks

Each seed runs every scenario.

- **Counter:** a toy replicated counter that proves the machinery before the real consensus code arrives. For three seconds of virtual time, the network delays, drops, duplicates, and reorders messages, and partitions come and go while clients increment random nodes, then the network heals for two seconds. After every event, no node believes another counted more than it did; at the end, every node agrees on every count.
- **Partition log:** producers append to one partition and consumers read it, while the node crashes now and then, sometimes tearing writes, and sometimes crashes again while it recovers. After every recovery the log holds a prefix of what was appended, never less than was synced, and every read returns what a model of the log holds.
- **Disk full:** the same log on a disk that fills up. Producers arrive faster than the disk has room for, something else on the disk now and then takes all but a few blocks, retention frees space, and the node crashes on a full disk, until space returns for good. A write on a full disk fails with a retryable error that names the disk, only batches nobody was told are written are ever discarded, every read succeeds while the disk is full, no discarded batch comes back after a crash, and once space returns every new write gets in.
- **Stream catalog:** requests create, change, and delete streams, with bad settings and stale epochs among them, while the disk halts partway through a change and the node crashes, sometimes again while it recovers. After each restart the streams are as before the interrupted request or as after it, a retry with the request's token acts at most once, the directories on disk match the streams, and a directory the node never made is moved aside with what it holds, never deleted.
- **Serving:** clients talk to a node of two shards in the native protocol, through the server's own sessions and engines. Producers keep up to five batches in flight, often through the shard that does not serve their partition, and fetchers wait at the end of each partition for new records. Bytes reach either side in pieces, connections are cut with requests and answers on the wire, syncs take a while so that requests meet a partition that is still being written, and the node crashes. Every request is answered once, a request on the wrong shard names the right one, an offset once read always holds the same batch, every acknowledged batch survives each crash at its offsets, and each producer's retries leave its batches in the log once each, in order.
- **Share groups:** consumers of two subscriptions with random modes take messages one by one through the same sessions. They ack, reject, give back and touch what they get, forget about it, settle it late, leave in order and are cut off, while the node loses power between steps and in the middle of a write, with any of the blocks it had not synced on the disk or not. No message goes out after its ack was confirmed, nobody gets one while another has it, none is delivered more often than `max_deliveries`, messages of a key go to one consumer in order, and none goes out before its time or past its time to live. For a while nobody is connected, and after it every message whose time to live ended is gone. At the end every message was acked, or is gone for a reason that was counted, with a copy in the dead-letter stream where one is due.
- **Consumer groups:** up to five members of a group read the partitions of a stream together. They handle records at their own pace, commit now and then, leave, crash and come back, some under the name they had, and hang for up to three sessions, while their connections break and the node loses power between steps and in the middle of a write. A partition is given to one member per epoch, and epochs only go up, across crashes. Once a member attached with an epoch, nobody with a lower one gets a record or commits. A member starts at or after the last offset that was confirmed, and never past a record that nobody handled. At the end every member has its share of the partitions, every record was handled, and all of it is committed.
- **Stream limits:** publishers race for one partition with batches of mixed subjects, some of which expect a certain last message, of the partition or of their subject. Meanwhile the stream's limits change again and again, somebody purges it, messages get old, and the node loses power between steps and in the middle of a write. A model that remembers every message says what has to be there. After each step no message is over a limit or too old, none went without a reason, none that went comes back, a publish that expects something goes through exactly if it was right, and a purge that was answered holds.

Each scenario also runs with bugs planted on purpose, and a test checks that the scenario catches every one, so a check that stops checking shows up as a failing test.

Traces for a few fixed seeds are pinned as snapshots, so a change that alters the simulator's behavior shows up in review.
