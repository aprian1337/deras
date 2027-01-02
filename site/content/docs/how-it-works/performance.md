+++
title = "Performance"
description = "What Deras is built to reach, what has been measured so far, and how to measure it yourself."
weight = 12
+++

[Benchmark results](@/docs/how-it-works/benchmarks.md) has what one node did so far: how much it takes in with every message synced to disk, how long a message waits at fixed rates, and how much CPU and memory that costs, with the machine and the raw histograms behind each number. [Compared with other brokers](@/docs/how-it-works/comparison.md) puts Kafka, Redpanda, NATS, Pulsar, RabbitMQ, RocketMQ and Redis under the same load, and [Work queues compared](@/docs/how-it-works/queue-comparison.md) does so for messages that are worked on one by one. This page has what Deras is built to reach, and how to measure it yourself.

## Targets

The numbers Deras is built for. Each is replaced by a result when a published report backs it.

| What | Target |
|---|---|
| Write latency, 3 nodes, every write on disk on a majority | p99 at most 5 ms, p99.9 at most 10 ms, same zone, at half of peak throughput |
| Produce to consume, same conditions | p99 at most 8 ms |
| Small messages (100 bytes), one node | At least 5 million messages per second ingested |
| Queue with an ack per message, 64 consumers, 3 nodes | At least 500,000 acknowledged messages per second |
| One node, 1 KiB messages, fsync per batch | Fills the disk's write bandwidth with at most 8 cores |
| Idle memory, one node with defaults | At most 100 MiB; measured at 8 MiB, and checked on every change |
| Restart with 1 TiB on disk | Serving within 10 seconds |
| Leader failover | A new leader serving within 2 seconds of detecting the failure |
| Partitions per node | At least 20,000 with steady heartbeat overhead |

## Why these are reachable

The targets follow from the design:

- **One thread per core.** Each core owns its partitions, connections, and memory, so cores do not wait on each other's locks.
- **Completion-based I/O.** On Linux, disk and network work goes through `io_uring`, with fewer system calls per message. The newest segment of each partition is written past the page cache.
- **The disk does not stop a core.** While one partition is being written and synced, its core works on the others. What arrives for that partition meanwhile shares its next sync, so a slower disk makes for larger writes, not for more of them.
- **Write once.** A partition's log is also its replication log, so data is not copied into a second log for consensus.
- **No allocation on the hot path.** Buffers are sized when a shard starts, and nothing is allocated per message.
- **Bounded memory.** Caches, requests under way and answers not sent yet each have a limit per core. The node holds what consumers have yet to read, so it grows while they are behind, up to that limit and no further.

## What small commits cost

Most of the time a message waits for is the disk's. A message sent alone is written and synced alone, so at low rates the disk decides the latency, and at high rates many messages share each sync. Between the two, many partitions with small batches each make a disk do the most work for the fewest bytes. That is where a node is furthest from its targets today, as the lowest rate of the second workload shows. [Fewer disk operations for small commits](https://github.com/deras-io/deras/issues/197) is planned for the performance pass in M5.

## Measure it yourself

`deras-bench` runs a node and a load on one machine, and gives each half of the CPUs:

```sh
git clone https://github.com/deras-io/deras.git && cd deras
cargo xtask bench run --data-root /path/on/the/disk/to/measure
```

- **The load does not wait for the node.** Messages are due at a fixed rate, and each is timed from when it was due. A node that stalls for a second is charged for every message of that second.
- **The disk is measured first,** by itself, so a result can be read against what the machine can do.
- **Everything is kept:** the configuration, the hardware, each second of each run, and the full histograms.
- **Memory is checked** against the limits the node logs at start, in CI after each merge.

On every change, CI also counts the instructions of the hot paths and compares them with the day before, so a slow creep shows before any benchmark does.

The first report that compares Deras with other brokers, over eleven workloads on fixed hardware, comes with M5. Its rules are in [PLAN.md](https://github.com/deras-io/deras/blob/main/PLAN.md), section 9.
