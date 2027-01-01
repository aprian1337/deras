# 0025. Caches take a part of the memory there is

- Status: Accepted
- Date: 2027-01-01
- Issue: #229

## Context

A node writes with direct I/O and keeps the newest batches itself (PLAN 5.4). Each shard had 64 MiB for them, and 64 MiB for older blocks, on every machine, with no setting. At 1 GB/s on two shards that is an eighth of a second. A consumer that is later than that reads from the disk, which the writes need at the same time.

The comparison of streams showed it. 16 producers and 16 consumers, 1 KiB messages and 2 CPUs for the server: half of the messages arrived within 55 to 65 ms, but 1% took 0.8 to 1.5 s. The consumers were never more than 128 MiB behind together. The node used 460 MiB of the 8 GiB it was given.

### How others do it

| System | What holds the newest messages | Source |
|---|---|---|
| Kafka | The page cache: all memory that nothing else uses. The advice is room for 30 seconds of writes | [Deployment](https://docs.confluent.io/platform/current/kafka/deployment.md) |
| Redpanda | Its own cache. The process takes all memory but 1.5 GiB and divides it among its cores | [Memory](https://redpanda.com/blog/solve-out-of-memory-killer-events) |
| Pulsar | A cache of a third of the direct memory in the broker. The bookies take a quarter for writes and a quarter for reads | [PIP-24](https://github.com/apache/pulsar/wiki/PIP-24:-Simplify-memory-settings) |
| PostgreSQL | Its own cache. The advice is a quarter of the memory, and more for some loads | [Settings](https://www.postgresql.org/docs/18/runtime-config-resource.html) |

None has a fixed size. Those with a cache of their own size it by the memory of the machine, and let an operator change it.

## Decision

**The caches of all shards together take a quarter of the memory that the process may use. `storage.cache_bytes` sets another size.**

- **What there is.** The memory of the machine, or the strictest limit of the control groups the process is in, of either version, `memory.high` included. Where the system does not say, each shard takes 128 MiB, as before.
- **How it is divided.** The shards get equal parts. Three quarters of each hold the newest batches, which every consumer that keeps up reads. A quarter holds blocks that were read from older segments.
- **Limits.** At least 16 MiB for each shard, so that blocks read ahead are still there when they are used. A size that is all of the memory or more is refused at start, since it would end the node later.
- **Small batches.** The ring has room for the notes on one batch in 512 bytes, so a stream of tiny batches cannot make the notes larger than the ring itself.
- **Embedded nodes and tests** keep their small caches.

The ring is address space until messages fill it, so a quiet node takes as little memory as before. Once full, it stays.

## Alternatives

- **A larger fixed size.** It is wrong on most machines: too much for a container with 512 MiB, too little for a server with 128 GiB.
- **Most of the memory, as Redpanda does.** It suits a machine that runs nothing else. Many run Deras beside their application, where a node that takes everything is a surprise. Half the memory is one setting away.
- **The page cache.** It takes and gives back memory by itself. Direct I/O does without it for writes whose time does not depend on when the system writes them back, and for knowing what a node takes.
- **Give memory back when the node is quiet.** The ring would have to be made of pieces. It may follow if someone needs it.

## Consequences

The comparison of streams on the same machine, which now begins gently and ends before the disk gets slower, two runs each:

| | Before | After |
|---|---:|---:|
| Every message on the disk before its ack | 788 and 861 MB/s | 912 and 926 MB/s |
| 99% of them read within | 1.0 and 1.5 s | 0.51 and 0.54 s |
| The system writes when it likes | 938 and 1,000 MB/s | 1,019 and 1,021 MB/s |
| 99% of them read within | 0.80 and 0.93 s | 0.46 and 0.50 s |
| Memory of the node | 0.46 GiB | 1.7 to 2.0 GiB |

- Half of the messages now take 87 to 102 ms, where it was 54 to 65 ms. The producers of this load let consumers fall 128 MiB behind in all. Before, a few partitions were far behind and the others close. Now all of them are about as far.
- A node with many messages takes more memory than before. Who runs it beside something else sets `storage.cache_bytes`.
- Consumers that are further behind than the cache reaches still read from the disk.
