# 0017. A batch says that everything before it was synced

- Status: Accepted
- Date: 2026-12-25
- Issue: #160, #161, #165
- Amends: the batch header flags of [0006](0006-on-disk-format-v1.md); what a start does past the recovery point in [0010](0010-crash-recovery-and-storage-faults.md)

## Context

ADR 0010 takes a recovery point every 512 KiB of synced batches. A batch before the point that fails a check is damage: it is reported, and everything after it is kept. A batch past the point that fails a check was taken for a write that the crash tore, and the log was cut there.

Most of what lies past the point was synced too, and acknowledged. If the disk lost or misplaced one of those writes, the cut took that batch and every batch after it, up to 512 KiB of acknowledged data, and nobody was told. In the simulator's 128 seeds per fault, 110 of 13,587 acknowledged batches went this way under misdirected writes and 104 under lost writes.

A start cannot tell a torn write from a damaged one by looking at the bytes that fail. It can by looking further: the log writes a batch only after the ones before it, and a later batch may know that those before it had reached the disk.

Two more gaps close with this one. The server threw away what recovery found (#160), so a cut was never logged. And `max_segment_bytes` bounded what a start read, so lowering it could cut batches or refuse the partition (#165).

## Decision

### Header flag bit 1

```
     5     1  flags            bit 0: queue fields present; bit 1: synced before; bits 2-7: zero
```

Bit 1 says that every batch of the partition before this one was durable when this one was written. The log sets or clears it in every batch it appends, whatever the producer sent, and computes `header_crc` after it. It is set on the first batch after a sync has covered the whole log, so on the first batch of each group commit. The bit is covered by the batch's link like the rest of the header.

Nothing released has written format version 1, so the version stays 1.

### What a start does with it

When the scan past the recovery point stops at a byte that is no valid batch, and the log is not sealed there, the start searches on for the header of a batch of the partition that has the flag and a base offset past the one expected. The header passes its checksum only if it was written whole, and what it says holds even if the rest of its batch is gone.

- **One is found.** Everything before it was synced, so what cannot be read is damage. It is reported as ADR 0010 reports damage before the point, the batches after it are kept, and the scan goes on from there. The one with the highest offset is used.
- **None is found.** The log ends where the scan stopped, and the rest is cut as a torn write.

The search covers `checkpoint_bytes` past the point, which is as far as synced batches go before the next point is taken, plus the batch that starts there. A start now reads that range whole after every crash, since a hole of zeros may have data behind it: about 670 KiB with the defaults, against 92 to 455 KiB before, and still under the 1 MiB that `docs/quality/m1-targets.md` allows. A start after a clean stop reads no batch, as before.

### What still cannot be told

The last flush before a crash has no later batch to vouch for it. If the disk acknowledged that sync and dropped the write, the log ends before it, as if the write had been torn. One disk holds nothing that says otherwise. If the disk wrote that flush to the wrong place, over batches past the recovery point, those may go with it. The start logs how many bytes it cut and why, and `docs/quality/m1-targets.md` lists the case. With replicas (M4), a replica that starts after a crash fetches what it lacks from the leader.

### The setting does not bound what is read

A start reads a segment as far as the format allows and its seal trailer says. `max_segment_bytes` decides only when the active segment rolls. A segment written before the setting was lowered is read in full, and an active one past the new setting rolls at its next append.

### The server uses what the storage reports

- A fetch that reaches damaged offsets fails with error 36, `data_damaged`, which is not retried. Each partition of a `Fetch` response now ends with `next_offset`, where to read on, which is after the damage then. A subscription skips them, and the SDK reports the offsets it did not get. Every other offset is served.
- Each partition logs once at start what recovery found, if it found anything: the bytes cut, a header or index written again, damage.
- Each shard scrubs its partitions one after the other, a pass a day at most. The node reads at most `storage.scrub_bytes_per_sec` (8 MiB by default, 0 turns it off), split over its shards. The scrubber waits while the disk is full, and for up to 5 seconds before each read while requests or their reads are under way.
- A graceful stop writes the clean-shutdown marker after every partition log is closed.

## Alternatives

- **Take a recovery point on every commit.** Leaves nothing past the point to mistake. Rejected in ADR 0010 already: it adds three syncs to every commit.
- **Write the synced offset in each batch.** Says more than one bit does, and would let a start tell apart batches in one flush. Rejected because the header has 4 reserved bytes and an offset needs 8, and because only the first batch of a flush can prove anything the start does not know.
- **A commit record after each flush.** Would also cover the last flush when the record itself survives. Rejected because it needs a second write and sync per commit to say more than the flag does.
- **Never cut a hole, always report it.** Rejected because after most crashes the hole is a write that was never acknowledged, and reporting those as lost data would teach people to ignore the report.

## Consequences

- In the same 128 seeds per fault, acknowledged batches cut without a report fall from 110 to 3 under misdirected writes and from 104 to 2 under lost writes. Every one of them was the last flush. In 170,000 more seeds, about 1 in 1,000 runs with a misdirected last write also lost the batch that write had landed on. The `storage_faults` scenario now fails on any other.
- Good batches between two holes past the point are reported with them, since no index entry places them (ADR 0010 has the same limit without an index).
- A record whose value holds a copy of a batch of its own partition could be found by the search, if the write of the record's batch was torn by the crash. The start would then report damage where there was only a torn write that nobody was told about. It serves no wrong data.
- A leader's flag says nothing about a follower's disk. In M4 a follower that finds a hole before a flagged batch fetches the range again, which is right in both cases.
