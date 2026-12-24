# 0011. Idempotent producers: state per partition, IDs from the metadata log

- Status: Accepted
- Date: 2026-12-15
- Issue: #86
- Amends: the `snapshot/` directory in [0006](0006-on-disk-format-v1.md), which gains producer state snapshots, and the records of the metadata log in [0009](0009-node-metadata-log.md), which gain producer IDs

## Context

A producer that times out does not know whether its batch was written, so it sends it again. Without help from the broker, every such retry can write the batch twice. PLAN 3 makes the idempotent producer the default for that reason, and PLAN 5.18 item 6 says a producer must never lose or duplicate messages silently.

The client already sends what the broker needs: every batch carries a producer ID, an epoch, and the sequence number of its first record in the body (ADR 0006), and `InitProducerId` issues the ID and epoch (ADR 0007). What remains to decide is what the broker remembers, where, and for how long.

Facts this decision relies on:

- The SDK keeps at most 5 batches in flight per partition (PLAN 6, `max_in_flight_batches`), as Kafka does. A retry is therefore always one of the last 5 batches the producer sent to that partition.
- A partition log is read whole only at recovery. Replaying a log of many gigabytes to rebuild a few kilobytes of producer state would make every restart slow.
- The batch is the unit that is written, synced, and replicated. Producer state that the log does not hold can be rebuilt from it; producer state ahead of the log would answer a retry with offsets that do not exist.
- Producer IDs live as long as their producers, across broker restarts. An ID issued twice lets one producer's batches be taken for another's retries.
- Kafka's design is the reference here (KIP-98, KIP-360, KIP-679): the same 5-batch window, epochs for fencing, and producer state snapshots written when a segment rolls. Its long-standing weak spot is broker memory that grows with the number of producer IDs, which Kafka bounds only by expiring idle IDs (KIP-854).

## Decision

**Each partition remembers, per producer, its epoch and its last 5 batches, and answers a batch it already holds with the offsets it was first written at. The node's metadata log issues producer IDs and fences older instances of a named producer.**

### In the partition

For each producer ID, the partition keeps the epoch and the first and last sequence and offset of its last 5 batches. A batch with producer fields is checked before it is appended:

| The batch | Answer |
|---|---|
| A producer it does not know, at sequence 0 | Appended |
| The next sequence after the producer's last batch, same epoch | Appended |
| Sequence 0 with a higher epoch | Appended; the older epoch's batches are forgotten |
| The same sequences as one of the last 5 batches, same epoch | `Duplicate` with its original offsets; nothing is appended |
| An older epoch | `producer_fenced` (41) |
| Any other sequence | `out_of_order_sequence` (40) |
| An unknown producer with a sequence other than 0 | `unknown_producer` (42) |

Sequences are 31-bit and wrap from 2,147,483,647 to 0. A batch with no producer fields is appended as it is. A duplicate or a refused batch is still checked whole, checksums included, so a damaged batch is never answered as a retry. The server waits until the original offsets are committed before it answers a duplicate, as it would for the original.

The state is bounded. A producer idle for 24 hours is forgotten. At most 4096 producers are kept per partition by default, and never more than 1,048,576. A new producer at the limit takes the place of the one idle longest, only if that one has been idle at least 15 minutes, longer than any SDK keeps a batch in flight; otherwise it gets `too_many_producers` (43, throttled) and retries later. A producer is never dropped while it may still retry.

### On disk

A snapshot of the producer state is written to `snapshot/<offset>.producers` in the partition directory, where `<offset>` is the 20-digit offset the snapshot stands at: it holds every batch below that offset and none at or above it. A snapshot is written:

- when the log rolls to a new segment, at the first offset of the new segment, whose earlier batches are all on disk;
- when the partition is closed, at the next offset, after the log is synced.

```
Header (48 bytes, little-endian)
offset  size  field
     0     4  magic            "DRPS"
     4     2  format_version   1
     6     2  header_len       48
     8     8  offset           the snapshot holds the batches below it
    16    16  partition_uid
    32     4  producer_count
    36     8  reserved         zero
    44     4  header_crc       CRC32C of bytes 0 to 43

Producer (20 bytes, then its batches), by increasing producer_id
     0     8  producer_id
     8     2  producer_epoch
    10     1  batch_count      1 to 5
    11     1  reserved         zero
    12     8  idle_ms          how long it had been idle

Batch (24 bytes), oldest first, each following the one before
     0     4  first_sequence
     4     4  last_sequence
     8     8  base_offset
    16     8  last_offset

Trailer
     0     4  crc              CRC32C of every byte after the header
```

Snapshots are written under a temporary name, synced, renamed into place, and followed by a directory sync, as ADR 0006 does for its other whole files. The newest two are kept; a failed snapshot write is counted and the partition carries on, because the log still holds everything.

Opening a partition takes the newest snapshot that reads whole, belongs to this partition, and stands at an offset where a batch of the log starts, between the log's first and next offset. It replays the batches from that offset on. A snapshot that fails any of those checks is removed, an older one is tried, and without one the whole log is replayed. A snapshot is derived data: losing every snapshot costs a longer start, never a wrong answer.

Idle times are stored as durations, so the monotonic clock of the next start continues them.

### Producer IDs

`InitProducerId` is answered from the node's metadata log (ADR 0009), so that an ID is never issued twice across restarts:

- IDs are reserved in blocks of 1024. Issuing the first ID of a block writes one record, `reserve_producer_ids` with the end of the block, before the ID is returned. A restart continues after the last reserved block, so IDs in flight during a crash are skipped, never reissued.
- A request with a `producer_name` writes a `named_producer` record with the name's new ID and epoch before it answers. The first request for a name gets a fresh ID at epoch 0; each later one bumps the epoch, so the partitions fence the instance holding the older one. A client that sends the identity it holds and lost the answer gets the same answer again; an instance whose identity was replaced by a request without one is fenced. A name whose epochs reach 65,535 moves to a fresh ID at epoch 0.
- At most 65,536 names are kept. A new name at the limit forgets the name unused longest, only if it has been unused for 7 days; otherwise `too_many_producers`. Names are 1 to 255 printable ASCII characters.

The two records are new tags (8 and 9) in the metadata codec, and its snapshot gains a producer section, written only when it holds something. The metadata log has not shipped in a release yet (#85, milestone M1), so the format version stays 1.

## Alternatives

- **Remember every sequence, or a time window of them.** Answers any retry, however late. Rejected because memory grows with traffic, and the 5-batch window already covers every retry the SDK can make.
- **Deduplicate by a message ID or a key** (as NATS JetStream's `Nats-Msg-Id` window does). Works for any client, but needs a lookup per message and memory per message, and still cannot tell a retry from a new message with the same ID. Sequences cost one comparison per batch. Message IDs may come later for the HTTP API, which already has request IDs.
- **Keep producer state only in memory, rebuilt from the whole log at start.** Simplest. Rejected because start-up time would grow with the log, against the time-to-ready budget in `docs/quality/budgets.toml`.
- **Write producer state to the log itself, as control records.** One file instead of two. Rejected because it writes to the log what the log already says, and the partition log is the Raft log: every record in it is replicated.
- **Bound producers by time alone, as Kafka does.** Rejected because many short-lived producers within the expiry still grow memory without limit. **Or drop the oldest producer whenever the limit is reached.** Rejected because dropping a producer that is still sending turns its next retry into `unknown_producer`, which the SDK cannot tell from a lost producer. Refusing a new producer instead keeps every guarantee and is visible.
- **Issue producer IDs from a random 64-bit space.** Needs no write. Rejected because a collision silently merges two producers, and because fencing needs durable state for names anyway.

## Consequences

- A retried batch is never written twice, and its answer carries the offsets of the first write, as long as the producer was active in the last 24 hours. A gap is refused, so a producer never leaves a hole in its own sequence.
- Each partition keeps about 140 bytes per producer, up to about 560 KiB with 4096 producers, and a snapshot of at most that size on each roll and close. A restart replays at most the last segment.
- A producer whose state expired gets `unknown_producer` and re-initializes. A partition full of active producers throttles new ones; `too_many_producers` and the snapshot counters show it.
- Each `InitProducerId` writes at most two metadata records; unnamed producers write one per 1024.
- The SDK must keep idempotence on by default and retry with the same sequence (#90); the server must wire `InitProducerId` and the duplicate answer into `Produce` (#88).
- Transactions (M5) extend the same state with a transaction marker per producer. The snapshot format then needs version 2 and a superseding ADR.
- The `producer_snapshot` fuzz target reads snapshots made of arbitrary bytes, the `catalog` target the new metadata records, and the `idempotent-producer` simulation scenario retries batches whose answers were dropped across crashes and restarts.
