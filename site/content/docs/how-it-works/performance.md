+++
title = "Performance targets"
description = "What Deras is built to reach, and how each number will be measured before it is claimed."
weight = 2
+++

Deras is built to be fast and light, but no benchmark has run yet, so this page lists targets, not results. Each row is replaced by a measured number when a published report backs it, with the configuration and raw histograms needed to reproduce it.

## Targets

| What | Target |
|---|---|
| Write latency, 3 nodes, every write on disk on a majority | p99 at most 5 ms, p99.9 at most 10 ms, same zone, at half of peak throughput |
| Produce to consume, same conditions | p99 at most 8 ms |
| Small messages (100 bytes), one node | At least 5 million messages per second ingested |
| Queue with an ack per message, 64 consumers, 3 nodes | At least 500,000 acknowledged messages per second |
| One node, 1 KiB messages, fsync per batch | Fills the disk's write bandwidth with at most 8 cores |
| Idle memory, one node with defaults | At most 100 MiB |
| Restart with 1 TiB on disk | Serving within 10 seconds |
| Leader failover | A new leader serving within 2 seconds of detecting the failure |
| Partitions per node | At least 20,000 with steady heartbeat overhead |

## Why these are reachable

The targets follow from the design, not from tuning after the fact:

- **One thread per core.** Each core owns its partitions, connections, and memory, so cores do not wait on each other's locks.
- **Completion-based I/O.** On Linux, disk and network work goes through `io_uring`, with fewer system calls per message.
- **Write once.** A partition's log is also its replication log, so data is not copied into a second log for consensus.
- **No allocation on the hot path.** Buffers are sized when a shard starts, and nothing is allocated per message.
- **No runtime underneath.** A single native binary, with no virtual machine, no garbage collector pauses, and no external coordination service to run beside it.

## How it will be measured

- A benchmark tool, `deras-bench`, ships with the first release, 0.0.2, and records single-node numbers for maximum throughput, latency at a fixed rate, and queue throughput.
- The first public report comes with milestone M5 and covers eleven workloads on fixed hardware profiles. Every run publishes its configuration, hardware, and full latency histograms, so anyone can run it again.
- Latency is measured without coordinated omission, at fixed rates as well as at peak, and with fsync settings stated for every number.
- Until then, CI counts the instructions of hot paths on every pull request and fails a change that makes one more than 2% more expensive.

The full methodology is in [PLAN.md](https://github.com/aprian1337/deras/blob/main/PLAN.md), sections 8 and 9.
