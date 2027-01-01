# 0006. On-disk format v1

- Status: Accepted; how a sealed log ends is superseded by [0008](0008-seal-trailer.md), and [0017](0017-damage-past-the-recovery-point.md) adds a batch header flag
- Date: 2026-12-06
- Issue: #75

## Context

The storage engine (PLAN 5.4) is the first code in Deras that writes data meant to outlive a release. A format on disk is the hardest thing to change later: every byte written by 0.0.2 has to be readable by the releases after it, or upgraded in place. So the format is fixed here, before the codec (#77) and the segment code (#78) write it.

The format has to serve several requirements at once:

- **Durability checks (PLAN 5.18 item 3).** Every batch must carry a checksum and its own partition ID, offset, and term, so a batch written to the wrong place or a stale sector is detected. Segments must be hash-chained. Small critical files must survive a torn write. The record batch sketch in PLAN 5.4 has no partition ID and no chain, so it cannot meet these checks as written.
- **Partition mobility (PLAN 5.20).** Moving a partition to another core of the same node must copy nothing, and moving it to another node must be a plain file transfer.
- **Kafka compatibility (PLAN 5.4, M6).** The Kafka gateway must convert batches with a header rewrite, not a re-encode of every record.
- **Direct I/O (PLAN 5.4).** Writes use `O_DIRECT`, so every write is aligned to the device's direct-I/O alignment.
- **Queue fields (PLAN 3).** Messages carry `deliver_at`, `expires_at`, `priority`, `group_id`, and `dedup_id`. Queues arrive in M2, but the format must hold these fields from the start.
- **Upgrades (PLAN 16.5).** A later format version must be introduced behind a feature level, so an old binary never meets data it cannot read.

Facts this decision relies on:

- Kafka's record batch v2 places `baseOffset`, `batchLength`, `partitionLeaderEpoch`, `magic`, and `crc` in a 21-byte prefix. The CRC32C covers everything from `attributes` to the end of the batch, and does not cover the prefix. Records inside the batch are varint-encoded and carry attributes, a timestamp delta, an offset delta, a key, a value, and headers.
- Kafka added topic IDs (KIP-516) because naming data by topic name caused bugs when a topic was deleted and re-created with the same name.
- Linux 6.1 and later report a file's direct-I/O alignment through `statx` (`STATX_DIOALIGN`).
- NVMe devices write at least one logical block atomically on power loss (the AWUPF field is at least one block).
- On ext4 and XFS, a new file survives a crash only after both the file and its parent directory are synced.

## Decision

All multi-byte integers in Deras-defined structures are **little-endian**. The batch body keeps Kafka's **big-endian** layout so that it stays identical to Kafka's on the wire. Checksums are **CRC32C**, and links in the hash chain are **xxh3-64**. Timestamps are **milliseconds since the Unix epoch**, as in Kafka.

### Directory layout

Data is named by IDs, not by names:

```
<data_dir>/
├── deras.format                      format version, node ID, cluster ID; written once
├── clean-shutdown                    present only between a graceful stop and the next start
└── streams/
    └── <stream_uid>/                 32 lowercase hex characters
        └── <partition_index>/        decimal, no padding
            ├── partition.meta        stream_uid, partition_index, partition_uid, names at creation
            ├── raft.state.0          two alternating copies, see below
            ├── raft.state.1
            ├── 00000000000000000000.log
            ├── 00000000000000000000.idx
            ├── 00000000000000000000.tix
            ├── 00000000000004194304.log
            ├── …
            └── snapshot/             producer state, compaction and share-group snapshots
```

- Streams are named by a random 128-bit `stream_uid`. Every partition also gets a random 128-bit `partition_uid`, recorded in the metadata and in every batch. Renaming a stream moves nothing. A stream deleted and re-created with the same name gets new IDs, so old files can never be mistaken for the new stream's data. `partition.meta` keeps the names a stream had at creation, so `deras debug` and a person looking at the directory can tell what a partition is.
- Directories belong to partitions, not shards. A partition moves to another core by being closed on one core and opened on another, and moves to another node as a plain copy of its directory (PLAN 5.20).
- `deras.format` holds the format version, the node ID, and the cluster ID. A node refuses to start on a data directory whose cluster ID differs from its own, or whose version it cannot read.
- Segment files are named by base offset, zero-padded to 20 digits so they sort in offset order.
- Creating a file or directory is followed by a sync of the file and of its parent directory.

### Record batch

A batch is a 64-byte Deras header followed by a body. The body is byte-for-byte Kafka's record batch v2 from `attributes` to the end.

```
Deras header (64 bytes, little-endian)
offset  size  field
     0     4  magic            "DRSB" (0x44 0x52 0x53 0x42)
     4     1  header_version   1
     5     1  flags            bit 0: queue fields present; bits 1-7: zero
     6     2  header_len       64
     8     4  batch_len        header_len + body length, in bytes
    12     4  header_crc       CRC32C of the 64 header bytes, computed with this field set to zero
    16     4  body_crc         CRC32C of the body; equal to Kafka's batch crc
    20     4  reserved         zero
    24     8  base_offset
    32     8  term             Raft term the batch was written in
    40     8  prev_link        link of the previous batch in this partition
    48    16  partition_uid

Body (Kafka record batch v2 from `attributes`, big-endian)
     0     2  attributes       compression codec, timestamp type, transactional, control
     2     4  last_offset_delta
     6     8  base_timestamp
    14     8  max_timestamp
    22     8  producer_id
    30     2  producer_epoch
    32     4  base_sequence
    36     4  record_count
    40     …  records          Kafka v2 records, compressed as a whole when the codec is not none
```

- **Two checksums.** `header_crc` protects the header, so `batch_len` is trusted only after it checks out. A reader never follows a length from an unverified header. `body_crc` covers the body exactly as Kafka's `crc` does, so the Kafka gateway reuses it without computing anything.
- **Hash chain.** The link of a batch is `xxh3_64` of its 64 header bytes. Because the header holds `body_crc` and `prev_link`, a link commits to the batch's content and to the whole chain before it. Each batch stores the link of the previous batch in `prev_link`. The first batch of a partition stores the genesis link, `xxh3_64(partition_uid)`.
- **What each check catches.**
  - A torn or partly written batch fails `header_crc` or `body_crc`.
  - A batch from another partition, a misdirected write, has the wrong `partition_uid`.
  - A stale sector from an earlier write at the same place has the wrong `base_offset`, `term`, or `prev_link`.
  - A lost write, where the device acknowledged a write but kept the old contents, breaks the chain or shows zeros.
  - Zeroed space after the end of the log fails the magic.
- **Records.** Records use Kafka's v2 record encoding unchanged.
- **Queue fields.** `deliver_at`, `expires_at`, `priority`, `group_id`, and `dedup_id` are carried as record headers whose keys start with the reserved prefix `__deras.`, and flag bit 0 marks a batch that has any. Producers may not use that prefix for their own headers; the server rejects any `__deras.` key that Deras does not define. The Kafka gateway sends a batch without the flag as is, and strips the reserved headers from a flagged batch (the only case that needs a re-encode). Plain streaming traffic never has the flag. Each record's subject also travels in a reserved header, `__deras.subject`, which does not set the flag (ADR 0007).
- **Kafka mapping.** The gateway builds Kafka's 21-byte prefix from `base_offset`, the length, `term` as the leader epoch, `magic = 2`, and `body_crc`, then sends the body unchanged. A term above `i32::MAX` is clamped and logged; reaching it would take more than two billion leader elections on one partition.
- **Sizes.** A batch is at most 64 MiB plus overhead, matching the largest `max_message_bytes`.

### Segment file (`.log`)

```
offset 0      segment header, one 4 KiB block
offset 4096   batches, back to back
```

The segment header holds:

- the magic `DRSG`, `format_version` (1), `partition_uid`, and `base_offset`;
- `prev_link`, the link of the last batch of the previous segment, or the genesis link;
- the creation time;
- a CRC32C of the block.

It chains segments the way `prev_link` chains batches, so a missing or swapped segment file is detected. Its layout, fixed when the segment code was written (#78):

```
Segment header (4096 bytes, little-endian)
offset  size  field
     0     4  magic            "DRSG" (0x44 0x52 0x53 0x47)
     4     1  format_version   1
     5     3  reserved         zero
     8     8  base_offset      offset of the segment's first batch; also its file name
    16     8  prev_link        link of the last batch of the previous segment, or the genesis link
    24     8  created_at       milliseconds since the Unix epoch
    32    16  partition_uid
    48  4044  padding          zero
  4092     4  crc              CRC32C of bytes 0 to 4091
```

A reader refuses a header whose magic, version, CRC, `partition_uid`, or `base_offset` (against the file name) does not match, and any non-zero reserved or padding byte.

- A segment holds at most 4 GiB, so positions fit in 32 bits. `segment_bytes` (default 1 GiB) may not exceed it.
- Files grow in preallocated chunks (`fallocate`, 32 MiB by default) so most appends do not change file metadata, which keeps `fdatasync` cheap. A sealed segment is truncated to its last batch.
- Writes are aligned to the direct-I/O alignment that `statx` reports, or 4 KiB when it cannot be read. The last partial block of the active segment is kept in memory. The next flush rewrites that whole block with the old bytes unchanged in front of the new ones.

  This is safe because the device writes each logical block atomically on power loss. After a crash, each block holds either its old contents or its new contents, and the bytes already acknowledged are the same in both. A crash can lose only the batches that had not yet been acknowledged, and recovery detects them as a torn tail.

### Offset index (`.idx`) and time index (`.tix`)

- `.idx` entries are 8 bytes: the offset relative to the segment's base offset (`u32`) and the file position of the batch (`u32`). An entry is added every `index_interval_bytes` (default 4 KiB).
- `.tix` entries are 12 bytes: the largest timestamp so far in the segment (`i64`) and a relative offset (`u32`), so a search for the first message at or after a time never goes backward.
- Indexes are derived data. While a segment is active they are written without syncing. On seal they are synced and get a 64-byte trailer with the magic (`DRIX` or `DRTX`), the version, `partition_uid`, `base_offset`, the entry count, and a CRC32C of the entries.
- An index without a valid trailer is rebuilt from its segment. Index files are never trusted over the log.

The entries and the trailer, fixed when the segment code was written (#78):

```
.idx entry (8 bytes, little-endian)      .tix entry (12 bytes, little-endian)
offset  size  field                      offset  size  field
     0     4  relative offset                 0     8  largest timestamp so far
     4     4  file position of the batch      8     4  relative offset of the batch

Index trailer (64 bytes, little-endian), the last 64 bytes of a sealed index file
offset  size  field
     0     4  magic            "DRIX" for .idx, "DRTX" for .tix
     4     1  format_version   1
     5     3  reserved         zero
     8     4  entry_count
    12     4  entries_crc      CRC32C of the entries before the trailer
    16     8  base_offset
    24    16  partition_uid
    40    20  padding          zero
    60     4  crc              CRC32C of bytes 0 to 59
```

- Both indexes are sparse and point at batches, not records. An offset entry is added for the first batch, then for the first batch that starts at least `index_interval_bytes` after the last entry. A time entry is added beside an offset entry only when the largest timestamp has grown since the last time entry, so a time lookup finds the first batch whose `max_timestamp` is at or after the time asked for; finding the record within it is the partition log's work (#79).
- A sealed index is used only if its trailer is valid, its entries rise strictly and point inside the log, its last entry points at a batch, and the batches after that entry reach the end of the log without one starting a whole interval past it. Anything else is rebuilt from the log and written again. Entries further apart than the interval elsewhere in the file still give right answers, only more slowly. The log's batch checksums are checked on every read, so a wrong but plausible entry can make a lookup fail, never return a wrong batch.

### Raft state (`raft.state.0`, `raft.state.1`)

- Each copy is one 4 KiB block. It holds the magic `DRRS`, the version, a sequence number (`u64`), `term`, `voted_for` (node ID), `commit_index`, and a CRC32C of the block.
- Updates alternate between the two files, so each write raises the sequence number, uses `O_DIRECT`, and is followed by `fdatasync`. On start, the valid copy with the higher sequence number wins.
- A torn write damages only the copy being written, and the other copy still holds the previous state.
- On a single node in M1, the term is 0 and there is no vote; the file exists so the layout does not change in M4.

### Clean shutdown marker

`clean-shutdown` is written and synced as the last step of a graceful stop, and removed (with a directory sync) as the first step of a start. A start without the marker validates every active segment's tail and, from M4, rejoins as a learner where PLAN 5.18 item 2 requires it.

### Small files

`deras.format`, `partition.meta`, and snapshots are written to a temporary name, synced, renamed into place, and followed by a directory sync. Each ends with a CRC32C. They change rarely, so the rename is not on the hot path. `raft.state` changes on every vote and term, which is why it uses the alternating copies instead.

### Versions

- Each structure has its own version field: `header_version` for batches, `format_version` for segments and indexes, and a version line in `deras.format`.
- A binary reads its own version and the one before it.
- A binary writes a new version only after the cluster's feature level allows it (PLAN 16.5). Until then, it writes the version every node can read.
- A file with an unknown version is quarantined and reported, never deleted or rewritten. Upgrading old segments happens when they are rewritten anyway (compaction, tiering), not in a pass of its own.

## Alternatives

- **One log file per shard, with all its partitions interleaved.** Fewer files and fewer `fsync` calls under many partitions. Rejected because moving a partition would mean extracting and rewriting its data, retention per partition would need compaction of a shared file, and a corrupted region would affect every partition in it. The cost of one file per partition is many `fdatasync` calls; group commit submits them together through io_uring (PLAN 5.4), and W9 (10,000 and 50,000 partitions) measures whether that holds.
- **Kafka's batch format exactly, with no extra header.** Simplest for the gateway, but it has no partition ID, no chain, a 32-bit leader epoch, and a CRC that leaves the offset uncovered, so it cannot meet PLAN 5.18 item 3.
- **A new record encoding instead of Kafka's.** Could store the queue fields natively and use little-endian throughout. Rejected because every batch read by a Kafka client would need a re-encode. The reserved-header approach keeps the common case free and costs a re-encode only for queue batches read through Kafka.
- **One strong 128-bit checksum per batch** (as in some purpose-built databases). Better at catching deliberate tampering, but corruption detection, not tamper-proofing, is the goal here. CRC32C has hardware support on x86-64 and aarch64, and a different checksum would break the reuse of Kafka's CRC. End-to-end payload encryption (M5) and signed releases cover tampering where it matters.
- **Paths by stream and namespace name.** Readable, but a rename moves files, names need escaping, and a re-created stream can meet the files of a deleted one, the bug class KIP-516 fixed in Kafka. `partition.meta` keeps readability without those problems.
- **Padding every flush to a block boundary instead of rewriting the tail block.** Never rewrites a block that holds acknowledged data. Rejected because with `per-batch` fsync and small messages it wastes most of each block, up to 4 KiB per 100-byte message. Rewriting the tail block keeps the acknowledged bytes identical, so a torn rewrite cannot damage them.
- **Big-endian throughout, like Kafka.** Consistent, but every header access on x86-64 and aarch64 would swap bytes. Only the Deras structures are little-endian; the Kafka body stays as it is.

## Consequences

- The codec (#77), segments and indexes (#78), the partition log (#79), and recovery (#80) implement this layout, and PLAN 5.4 shows it.
- Every PLAN 5.18 item 3 check has a field behind it, and recovery can verify a batch before trusting its length.
- Partitions move between cores and nodes without rewriting data, as PLAN 5.20 needs.
- The Kafka gateway serves plain streaming batches with a 21-byte prefix rewrite and no checksum work.
- Each batch costs 64 bytes of header, 43 more than Kafka's 21. That is 4% of a single 1 KiB message and much less for typical batches.
- A node with many partitions has many open files and many `fdatasync` calls. W9 results, or a `fdatasync` rate that limits throughput under group commit, would be the signal to revisit with a shared journal in front of per-partition segments.
- Changing any of this after 0.0.2 needs a new format version, a feature level, and a superseding ADR.
