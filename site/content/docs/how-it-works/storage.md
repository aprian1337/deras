+++
title = "Storage"
description = "How a partition is laid out on disk, when a write counts as written, and what happens after a crash, a full disk or a damaged file."
weight = 4
+++

The **Deras Log** is the part of a node that keeps messages: a log for each partition, in files of its own. An acknowledged message is on disk. The node writes it, asks the disk to make it permanent, and only then answers the producer. After a power cut the message is still there, and anything the disk damaged since is found by its checksum and reported, never handed out as if it were right.

## A partition on disk

Each partition is a directory, and its log is a row of segment files:

```text
/var/lib/deras/streams/<stream id>/<partition>/
├── partition.meta                which stream and partition this is
├── raft.state.0, raft.state.1    where the log is known to be good, in two copies
├── 00000000000000000000.log      a sealed segment: offsets 0 to 81,919
├── 00000000000000000000.idx        finds an offset in it
├── 00000000000000000000.tix        finds a time in it
├── 00000000000000081920.log      the active segment, which new messages go to
├── ...
└── share/                        what subscriptions are done with, if there are any
```

A segment is named after its first offset. It is sealed once it holds an eighth of what the partition is to keep, but no less than 16 MiB, or at 1 GiB, or after a week, whichever comes first, and a new one starts. Sealed segments never change, and retention removes them whole, oldest first. The active segment is removed only after nobody wrote to it for a while. [What a stream keeps](@/docs/how-it-works/limits.md) says when each goes.

Messages are stored in the batches producers sent them in, still compressed. The node neither unpacks nor repacks them, and sends the same bytes to readers.

## From a request to the disk

![Batches arrive while the disk writes and syncs. The first batch is written alone. The four that arrive during its sync are written and synced together, and so are the seven that arrive during theirs. Each group is answered when its sync ends.](@/diagrams/storage-write.svg)

A sync to the disk takes from tens of microseconds to milliseconds, and it costs the same for one message as for a thousand. So whatever arrives while one is running goes out together in the next. Nothing waits for a timer: a lone message is written at once, and under load the groups grow by themselves.

The active segment is written with direct I/O, past the operating system's page cache. The node keeps its own cache of the newest messages, so readers that keep up are served from memory. Readers that are further behind read from the files, beside the writes and never in front of them.

The cache takes as much memory as its readers need. Each shard keeps its newest 64 MiB. Beyond that, a message stays until the slowest reader of its partition has read it, and then its memory is free again. So a node whose consumers keep up needs little memory, however many messages pass through it. When a consumer falls behind, memory grows with what it has yet to read, and shrinks again as it catches up.

It never takes more than a quarter of the memory the process may use, unless [`storage.cache_bytes`](@/docs/reference/configuration.md) says otherwise. That ceiling decides how far behind a reader may be before the disk has to help: with 4 GiB and 500 MB of messages a second, about six seconds.

When a batch counts as written is a setting of the stream:

| `fsync` | Acknowledged | After a power cut |
|---|---|---|
| `per-batch`, the default | Once the batch is on disk | Nothing acknowledged is lost |
| `interval:<ms>` | Once it is written, and synced at most that often | Up to that many milliseconds can be lost |
| `none` | Once it is written | Whatever the system had not written yet is lost. For benchmarks and caches |

That is about the machine losing power. When only the node crashes, nothing acknowledged is lost with any of them, because the write itself was done.

## After a crash

The node notes at regular points how far each log is known to be good. At start it reads each partition's files only from its last point on, so a start takes the same time with a gigabyte or a terabyte on disk. A batch torn by the crash was never acknowledged, and it is cut off. `systemctl stop` lets the node finish and leaves a point at the very end, so the next start reads no messages at all.

What was written after the last point could be torn or could be damage, and the two look the same. So each group of batches records that everything before it had reached the disk. If something after a hole says so, the hole is damage: it is reported, and what follows it is kept.

![Two logs after a crash. In the first, the last batch after the known good part is torn: nobody was told that it was written, and it is cut off. In the second, a batch in the middle is a hole and intact batches follow it, which shows that it is damage: its offsets are reported and the rest is kept.](@/diagrams/storage-recovery.svg)

The log says how many bytes a start cut, if any.

## When a disk goes bad

Every batch carries two checksums, its own offset and partition, and a link to the batch before it. That is enough to tell a flipped bit, a write that went to the wrong place, and a write the disk confirmed and lost.

A damaged range is logged with its partition and offsets, and a fetch of it fails with `data_damaged` and the offset to read on from. A subscription skips it, and the SDK counts and logs the offsets it did not get. Everything around it is served as before. A file is never cut because something in its middle is unreadable: damage there is not the end of the log. On one node there is no second copy to repair it from. From M4 on, replicas have one.

The node does not wait for a reader to find out. It reads through its own data in the background, at 8 MiB a second by default, and checks every batch once a day at most. Requests come first, and [`storage.scrub_bytes_per_sec`](@/docs/reference/configuration.md) sets the rate.

If the disk refuses to make a write permanent, the node stops trusting that partition's log. It refuses to serve it, and says so, until the node is started again and has read back what the disk really holds. Trying the sync again and believing the answer is how databases have lost data.

A full disk is not a failure. Below a reserve, 5% by default, writes are refused with an error that clients retry, and reads go on. [Self-hosting](@/docs/get-started/self-hosting.md#when-the-disk-fills-up) shows what the node says and does.

## How this is tested

The log runs in a [simulator](@/docs/internals/simulation.md) that tears writes, flips bits and loses syncs, with new seeds every night, and as real processes that are killed, and whose power is cut, in the middle of writing. After each, every acknowledged message is there or inside a range the node reported as damaged. The format is specified in [ADR 0006](https://github.com/deras-io/deras/blob/main/docs/adr/0006-on-disk-format-v1.md), and recovery in [ADR 0010](https://github.com/deras-io/deras/blob/main/docs/adr/0010-crash-recovery-and-storage-faults.md) and [ADR 0017](https://github.com/deras-io/deras/blob/main/docs/adr/0017-damage-past-the-recovery-point.md). The second also names the one case that can lose acknowledged messages on a single node without a word: a disk that confirms the very last write before a crash and loses it.
