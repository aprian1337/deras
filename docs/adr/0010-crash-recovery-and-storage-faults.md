# 0010. Recover from a recovery point, and report damage instead of cutting it

- Status: Accepted; a hole past the recovery point, and a lowered `max_segment_bytes`, are superseded by [0017](0017-damage-past-the-recovery-point.md)
- Date: 2026-12-15
- Issue: #80
- Supersedes: the record layout of `raft.state` in [0006](0006-on-disk-format-v1.md) ("Raft state")

## Context

ADR 0006 says recovery validates only what can be torn: the tail of the active segment. Until this change the partition log (#79) could not tell where that tail starts, so a start after a crash read the whole active segment, up to 1 GiB per partition. The bar in `docs/quality/m1-targets.md` is a start within 10 s for 1,000 partitions, reading at most 1 MiB per partition besides its index files. Kafka's KIP-831 describes unclean-shutdown recovery that "might take hours or days" because it grows with the data.

Reading less is only safe if what is not read is trusted for a reason, and if damage found later is handled well. Disks do more than tear the last write. Protocol-aware recovery (Alagappan et al., FAST '18) and TigerBeetle's storage fault model list the faults this design has to survive: bit flips in data at rest, writes torn on a crash, writes sent to the wrong place, writes the disk acknowledged and dropped, and failed syncs. Jepsen's NATS 2.12.1 analysis shows the cost of getting this wrong: corrupted files made nodes delete a stream. PLAN 5.18 states the rule: committed entries are never dropped without a reported reason.

Facts this decision relies on:

- A batch carries its offset, partition, term, a CRC32C and the link of the batch before it (ADR 0006), so a batch is checked on its own and against its neighbours.
- Under ADR 0006 the device writes each logical block atomically, and the active segment rewrites its last partial block with its earlier bytes unchanged.
- `raft.state` already exists as two alternating synced copies, and nothing released has written one.
- On one node there is no other copy. A batch a disk lost after it was acknowledged cannot be brought back, only reported. From M4, a node that starts after a crash rejoins as a learner (ADR 0006) and fetches what it lacks from the leader.

## Decision

### A recovery point in `raft.state`

Each write of `raft.state` carries a recovery point for the active segment: where its synced batches end, the next offset, the link and term of the last batch, the largest timestamp, and how many entries of each index file are synced, with a CRC32C of those entries. The point is written after the batches and index entries it vouches for are synced.

The partition log takes a point every `checkpoint_bytes` of synced batches (512 KiB by default), and when it creates, rolls, opens or closes the active segment. A point taken on close sets a `closed` flag: nothing follows it.

A full disk (#81) skips a point instead of poisoning the log: when index entries could not be written, or the state copy could not be, the last point stands and still covers the log, and a restart reads a little more. The skip is counted, and the next commit tries again. A failed sync still poisons the log.

The record is 128 bytes at the start of the 4 KiB block, and its CRC32C covers the record, not the block. This supersedes the record layout ADR 0006 gave; the rest of that section stands.

```
Raft state record (128 bytes, little-endian), at the start of raft.state.0 and raft.state.1
offset  size  field
     0     4  magic            "DRRS"
     4     1  version          1
     5     1  flags            1 a vote, 2 a recovery point, 4 a last term, 8 closed at the point
     6     2  reserved         zero
     8     8  sequence         raised by every write; the valid copy with the higher one wins
    16     8  term
    24     8  voted_for        zero without a vote
    32     8  commit_index
    40    16  partition_uid
    56     8  point: base_offset of the active segment
    64     4  point: end, where the synced batches end
    68     4  point: entries in the offset index file
    72     4  point: entries in the time index file
    76     4  point: CRC32C of those offset index entries
    80     4  point: CRC32C of those time index entries
    84     4  reserved         zero
    88     8  point: next_offset, the offset after the last batch
    96     8  point: last_link, the link of the last batch
   104     8  point: last_term, the term of the last batch
   112     8  point: largest timestamp of the batches, in milliseconds
   120     4  reserved         zero
   124     4  crc              CRC32C of bytes 0 to 123
```

A start takes the valid copy with the higher sequence. It refuses to open, rather than fall back to a default state, when:

- neither copy is valid, unless the second copy was never written (a crash during the very first write), because a default term and vote could let a replica vote twice in a term;
- either copy was written by another format version or for another partition, even with the other copy valid, because the newest state could be in it;
- the point does not fit the segment it names, or lies past a lowered `max_segment_bytes`, because recovering without it could cut synced batches;
- the recovered log ends before the committed offset the record holds.

### What a start reads

- **Sealed segments** are opened on first use. A start reads each one's header and seal trailer (ADR 0008), which is enough to chain the segments and answer offset ranges; the index files and batches are read when something reads that segment.
- **The active segment** resumes its index files when their synced entries still match the counts and CRCs in the point, and rebuilds them up to the point otherwise. Then it reads the batches from the point to the end of the file. A torn write there is cut, as before.
- **After a clean close** the point says nothing follows it. The start checks that the file holds only zeros past the point, and reads no batch.

Below the point every batch was synced, so a batch there that fails a check was damaged since. It is never taken for a torn tail and never cut. A log shorter than its point is corruption, reported and never cut.

When a write lands on the active segment's header after a point was taken, everything the header records is known from the point and the previous segment, so the header is written again and the start goes on. Its creation time is lost and reads as the epoch, so the segment rolls at its next append. A header that names another partition or offset is never rewritten. An active log longer than a segment, from a write past its end, is cut like any other tail.

### Damage is reported, and the partition keeps serving

A batch below the point, or in a sealed segment, that fails a check is recorded as damage: the segment, the first offset it takes out, the first offset readable again, the byte range, and what failed. Reads and lookups that reach the range are refused with `StorageError::Damaged`, which names all of that; every other offset is served as before, and the log lists its damage with `PartitionLog::damages`. A damaged batch's timestamps cannot be read, so a lookup by time is refused when damage before its answer could hold an earlier match, rather than answered from past the damage.

To find where readable batches start again, the reader searches past the damage for a batch that passes its checks. It accepts one only if the index places it no later than where it was found, and if the batches from it link on, offsets and links included, to the next place known to be right: the batch the next index entry places, or the end of the segment. A batch that an index entry places is itself such a place, so it ends the damage before it. A whole copy of a later batch, as a misdirected write leaves, and an older copy of the same batch, as a lost write leaves, are both valid on their own and both fail this test, so neither is ever served. The search passes over such a copy, so it hides no batch after it. The price is that good batches between two damages with no index entry between them cannot be shown to link on either, so they count as part of the first damage.

### A scrubber

`PartitionLog::scrub(max_bytes)` reads and checks about `max_bytes` of batches, going on where the last call stopped: the sealed segments oldest first, then the active segment up to its newest flushed batch. Damage it finds is recorded as a read would record it. A pass opens a sealed segment's indexes only while it reads that segment. The caller paces the calls, so the scrubber's share of the disk is the caller's choice.

### A clean-shutdown marker

`clean-shutdown` in the data directory is 16 bytes: `DRSCLEAN`, a version (1) and a CRC32C. A graceful stop writes and syncs it, then syncs the directory, as its last step. A start takes it away, with a directory sync, before it writes anything, and reports whether it was there and valid.

The marker informs the node, not the logs. Each partition decides how much to read from its own point and its `closed` flag, and checks that the segment agrees. A marker left behind by mistake, say restored from a backup, never makes a log skip a check.

### Faults in the simulator

The in-memory file system can flip a stored bit, send a write elsewhere in the file, lose a write (reads see it, a sync never stores it), tear writes on a crash, and fail a sync. The `storage_faults` scenario runs each against a partition log and checks, for every seed, that no damaged batch is returned as valid, that every acknowledged batch is either read back byte for byte or inside a reported damaged range, that a torn write or a failed sync loses nothing and leaves no damage, and that the scrubber agrees with what reads found.

## Alternatives

- **Scan the whole active segment, as #79 did.** Needs no new state. Rejected because start time grows with the segment size and the partition count, against the 10 s bar.
- **Treat any checksum failure as the end of the log.** What most logs do, and simple. Rejected because a bit flip in the middle of a segment would then cut every batch after it, acknowledged or not: the failure Jepsen found in NATS.
- **Keep the recovery point in its own file.** Rejected because `raft.state` is already written and synced at the same moments a point is needed, and already survives torn writes with two copies. A separate file would add a sync and a second torn-write scheme.
- **Write a point on every commit.** Would leave no window past the point. Rejected because each point costs a sync of both index files and of `raft.state`, and under `per-batch` fsync that would add three syncs to every commit.
- **Read sealed segments' index files at start.** Rejected because it reads two files per segment for segments no one may read, and the index files are checked when first used anyway.

## Consequences

- A start after a crash reads the active segment's tail past the last point, at most about `checkpoint_bytes` plus one batch, plus its index files, `raft.state` and each sealed segment's header and trailer. The `restart` tests measure it, besides the index files: 455 KiB for a 6 MiB log and 92 KiB for 40 MiB, against a bound of 576 KiB. After a clean stop: 7.4 KiB and 27.7 KiB, with no batch read.
- A point costs a sync of both index files and one 4 KiB write and sync of `raft.state`, once per 512 KiB of batches by default.
- **A fault past the last point is cut as a torn tail.** A lost or misdirected write to batches synced after the last point looks like a torn write, so recovery cuts from there. On one node that loses acknowledged batches, at most `checkpoint_bytes` of them, and recovery reports it as a torn tail it cut. In the scenario's 128 seeds per fault, this cut 110 of 13,587 acknowledged batches under misdirected writes and 104 under lost writes; bit flips, torn writes and failed syncs lost none. From M4, the rejoining learner fetches them from the leader. Lowering `checkpoint_bytes` narrows the window at the cost of more syncs; #161 closes it or makes it visible.
- The indexes of a segment rebuilt without a point have nothing to check a found batch against but the chain to the end of the segment. A stray batch that is also chained correctly would need two independent faults.
- Damaged data stays on disk and in `damages()` until retention removes its segment; nothing repairs it on one node. The server maps `StorageError::Damaged` to a protocol error, paces the scrubber and writes the marker on a graceful stop (#160).
- Changing the record after 0.0.2 needs a new `raft.state` version and a superseding ADR, as for the rest of ADR 0006.
