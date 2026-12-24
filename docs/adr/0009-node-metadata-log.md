# 0009. A mirrored metadata log on each node

- Status: Accepted
- Date: 2026-12-15
- Issue: #85
- Amends: the directory layout in [0006](0006-on-disk-format-v1.md), which gains a `meta/` directory

## Context

A single node has to remember which streams exist, their settings, their partitions, and which of them are being deleted (#85). PLAN 5.7 puts that in the metadata log of a controller Raft group, which arrives with clustering. Until then, and for each node's own copy of that log afterwards, the node needs a log of its own on disk.

What it holds decides whether data lives. PLAN 5.18 and `CLAUDE.md` say:

- Corrupted metadata never causes data deletion. Deleting a stream requires a committed decision in the metadata log, and a node that cannot read its metadata quarantines files instead of removing them.
- A checksum failure is never taken for the end of the log.

The partition log can afford to cut a torn tail after a crash because Raft re-replicates what one node lost. A single node's metadata has no other copy: a record lost to one bad sector is a stream forgotten, and a node that forgets a stream at startup would see its files as unknown. So the metadata log must survive a damaged sector, not only a crash, and must tell a torn last write from a lost record.

Facts this decision relies on:

- Metadata changes are rare: stream creates, alters and deletes, at most a few per second, each a few hundred bytes. Two `fdatasync` calls per change cost nothing that matters.
- The device writes each logical block atomically (ADR 0006), but a crash may keep any subset of the blocks written since the last sync.
- `rename` over a file is atomic, and durable once the directory is synced (#148).

## Decision

**The node keeps its metadata log in two copies, `meta/meta.0` and `meta/meta.1`, and every append is synced to both before it returns.**

```
<data_dir>/
├── deras.format
├── meta/
│   ├── meta.0                        the metadata log
│   └── meta.1                        its mirror, written after meta.0
└── streams/…
```

Each copy is a 64-byte header followed by records:

```
Copy header (64 bytes, little-endian)
offset  size  field
     0     4  magic            "DRML"
     4     2  format_version   1
     6     2  header_len       64
     8     8  generation       0, then one more for each compaction
    16     8  first_index      index of the first record in this copy
    24    36  reserved         zero
    60     4  crc              CRC32C of bytes 0 to 59

Record (24-byte header, then the payload)
offset  size  field
     0     4  magic            "DRMR"
     4     4  payload_len      at most 64 MiB
     8     8  index            first_index, then one more for each record
    16     1  kind             0 an entry, 1 a snapshot
    17     3  reserved         zero
    20     4  crc              CRC32C of bytes 0 to 19, then of the payload
    24     …  payload          opaque to the log
```

- **Appending** writes the record to `meta.0`, syncs it, writes it to `meta.1`, and syncs that. A failed write or sync poisons the log; the node reopens it from disk and never retries a sync.
- **Compacting** replaces every record with one snapshot record that stands for them. Each copy is written whole under a temporary name, synced, renamed over the copy, and the directory synced, `meta.0` first. The new copies have the next generation, and start with the snapshot at the index the next record would have had.
- **Opening** reads both copies and reads each record from whichever copy holds it whole:
  - A record in only one copy is kept. Records are written to `meta.0` first, so `meta.1` lacking the last record is a crash between the two syncs; any other record one copy lacks was taken by damage.
  - Two copies that hold different records at the same index are corruption.
  - A record that neither copy holds whole, with a later record readable in either copy, is corruption: records were lost, not left unwritten.
  - With different generations, the newer copy wins if its snapshot is readable, and otherwise the older copy, which still holds everything the snapshot stood for.
  - A copy with a damaged header is read from the other copy. A copy no longer than a header that does not check out was cut by a crash during creation and held nothing.
  - An unknown `format_version` stops the open with an error and changes nothing.
- **Repair** follows a successful open: each copy whose bytes differ from what the log holds is rewritten in full and synced, and leftover temporary files are removed. When the open fails, nothing is written.
- `MetaLog::needs_compaction` asks for a compaction once the entries since the last snapshot outweigh it and 4 MiB. A copy is never longer than 1 GiB; an append that would pass that is refused until the caller compacts.

The log stores opaque bytes. What the records mean, and how a snapshot is built and replayed, belong to the catalog that uses the log (`deras-meta`, #85).

## Alternatives

- **One copy, read like a partition log.** Simplest, and enough after a crash. Rejected because a damaged sector loses a record for good, and the node can then only refuse to start, which on one node means an operator restoring from backup.
- **A whole-file snapshot rewritten on every change** (temporary file, sync, rename, directory sync). Easy to read, and the scheme ADR 0006 uses for `partition.meta`. Rejected because each change rewrites everything, which grows with the number of streams, and still keeps a single copy.
- **Two alternating copies, as `raft.state` uses.** Each write goes to the older copy, so one is always whole. Rejected because that holds one value, not a sequence: appending would mean rewriting the whole state each time, as above.
- **An embedded database** (SQLite, redb). Rejected by the pure-Rust rule and the sans-I/O rule (ADRs 0002 and 0004), and because Deras must decide what happens to every byte after a crash.
- **Wait for the controller Raft group.** Rejected because single-node streams are milestone 1 (#85), and each node will keep a local copy of the controller's log anyway (PLAN 5.7).

## Consequences

- A sector that goes bad in one copy costs nothing: the record is read from the other copy, and the damaged copy is rewritten at the next open. Losing the same record in both copies, or the two copies disagreeing, stops the node with an error that names the record, before any file is touched.
- Each metadata change costs two writes and two `fdatasync` calls, and twice the space. Both are small at the rate metadata changes.
- Opening reads both copies whole, which is cheap while compaction keeps them small.
- A record whose payload happens to hold bytes that read as a whole record can, only if the record carrying it is also damaged in one copy, look like a record past the damage. Such bytes are used only where the other copy agrees with them or has nothing at that index, so they can at worst make the open refuse; a unit test covers the case.
- The `meta` fuzz target opens copies made of arbitrary bytes, and copies from real appends torn by a crash with bits flipped in one copy; the crash tests stop the file system after every change of an append and compaction workload.
- When clustering arrives, the controller's Raft log becomes the source of truth and this log holds the node's replayed copy of it. Its format changes then need a new `format_version`, a feature level, and a superseding ADR, as for ADR 0006.
