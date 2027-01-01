# 0028. The tail cache is as large as its readers need

- Status: Accepted
- Date: 2027-01-01
- Issue: #229

## Context

Since [ADR 0025](0025-caches-by-the-memory-there-is.md) the newest messages may take three sixteenths of the memory there is. The cache was one ring, and a ring goes through all of its bytes before it uses one again. So a node with 8 GiB took 1.7 GiB once 1.5 GiB of messages had passed, though its consumers read the last few megabytes only. In the comparison of streams and queues that is more than most others.

### How others do it

| System | What holds the newest messages | What decides how much |
|---|---|---|
| Kafka, NATS, RabbitMQ streams | The page cache of the system | The system: what nobody else uses |
| Iggy | The page cache by default, and a window of the newest batches | The window shrinks when memory is short ([storage engine](https://iggy.apache.org/docs/server/storage-engine)) |
| ScyllaDB | Its own cache | It grows into free memory, and writes take it back ([memory](https://www.scylladb.com/product/architecture/memory-management)) |
| Pulsar | A cache in the broker | Messages go once the slowest consumer that is near the end has read them, or after a time ([PIP 430](https://apache.googlesource.com/pulsar/+show/HEAD/pip/pip-430.md)) |

Systems that lean on the page cache hold little memory of their own, and the system counts the rest elsewhere. Deras writes with direct I/O, so what it keeps, it has to hold itself, and what it holds should be of use.

Pulsar is the nearest. It knows its consumers as cursors, and looks about once a minute which of them are near the end. Consumers that come all at once, or that go back to messages they had, are its weak spots.

## Decision

**The cache keeps what the slowest reader of a partition has yet to read, and 64 MiB for each shard in any case.**

- **Readers are known by their reads.** A reader is where a read ended. The next read that begins there, or inside what was read last, moves it on. Two readers at one place stay two. So streams, consumer groups and share groups need to tell the cache nothing, and it is never late.
- **What goes.** Once a shard holds more than 64 MiB, a batch goes when every reader of its partition is past it. The batch a reader read last stays for the case that it used only a part of it.
- **Readers that come from the log.** A partition remembers where eight of its evicted batches were. So a reader that misses one is still known to be somewhere, and what follows it stays until it is back in the cache. If it is further back than the largest cache holds, the cache leaves it to the log.
- **Readers that leave.** One that has read nothing while the shard took half of the largest size in new messages counts no more. For one that never went on, a sixteenth is enough, because share groups look back at single batches.
- **The largest size.** When everything that readers need is more than `storage.cache_bytes` allows, the oldest pieces go, of whatever partition. The setting was the size and is now the ceiling.
- **Pieces.** Every partition has buffers of its own, of an eighth of what it holds, from 4 KiB to 1 MiB. A piece in which nobody needs anything goes back.

## Alternatives

- **A smaller fixed size.** Less memory for everyone, and the disk for every consumer that hiccups. That was the state before ADR 0025.
- **The page cache.** The figure would be small because the memory is counted elsewhere. Direct I/O keeps the time of a write apart from what the system writes back.
- **Twice as much as the readers were behind lately.** This was built and measured first, for the whole shard and then for each partition. Partitions fall behind at different times, and each kept room for its worst moment. It took 1.2 to 1.8 GB where consumers were 128 MB behind in all.
- **Ask the consumers where they are.** Pushes, fetches and share groups each know a position in another way. Their reads tell it for all of them.

## Consequences

Three pairs of runs on one machine with 2 CPUs for a server of 8 GiB, before and after:

| Load | Rate before | Rate after | Memory before | Memory after |
|---|---|---|---|---|
| Streams, all it takes | 716, 862 and 842 MB/s | 870, 789 and 862 MB/s | 1,711 to 1,714 MiB | 440 to 457 MiB |
| Queues, all it takes | 499, 508 and 546 thousand/s | 505, 513 and 562 thousand/s | 1,726 to 1,741 MiB | 1,029 to 1,121 MiB |
| Streams, 10,000 messages a second | the same | the same | 418 and 421 MiB | 172 and 174 MiB |
| Queues, 5,000 messages a second | the same | the same | 212 and 214 MiB | 174 and 176 MiB |

- Rates and latencies stayed within the spread of the runs.
- At 100,000 messages a second the memory of the node stays flat: 219 MiB after 20 seconds and 229 MiB after 130. Before, it was 1.6 GiB after 16.
- The memory of a node follows its slowest consumers. One that stops reading holds its messages until the shard took half of the largest size in new ones.
- A queue whose workers are behind holds what they have yet to get, and takes more than a stream does.
- A shard looks at each reader of a partition for every batch it stores. It follows 64 of them, and of more the one that was idle longest is forgotten.
