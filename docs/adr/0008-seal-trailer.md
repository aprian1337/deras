# 0008. A seal trailer ends every sealed log

- Status: Proposed
- Date: 2026-12-15
- Issue: #112
- Supersedes: the end of a sealed log in [0006](0006-on-disk-format-v1.md) ("A sealed segment is truncated to its last batch")

## Context

ADR 0006 cuts a sealed log right after its last batch, and nothing on disk records where that is. The segment header records where the log starts. The index trailers record entry counts, but indexes are derived data: when they look wrong they are rebuilt from the log.

The `segment` fuzz target found what follows (#112). Cut a sealed log back to the start of one of its batches, as a file system that loses the end of a file after a crash can, or a person can by hand. Every batch left is whole and chained, so the log looks like a shorter segment. The index entries now point past the end, so the indexes are rebuilt from the shortened log, and the segment opens without an error. Lookups for the lost batches answer "not here" instead of reporting corruption. This holds even with both index files intact.

That breaks a rule of PLAN 5.18 and `CLAUDE.md`: committed entries must never be dropped without a reported reason. The partition log notices one level up, because the next segment's header records the offset and link it follows. But that names the wrong segment, and anything that opens a sealed segment alone (tiering in M8, `deras debug`, a scrubber) would read a short segment as whole.

Facts this decision relies on:

- A cut never removes bytes from the middle of a file, so a record at the very end of the log is lost whenever any batch is.
- Under ADR 0006 the device writes each logical block atomically, and the stage rewrites the last partial block with its earlier bytes unchanged.
- No release has written a segment. The storage crate merged on 2026-12-15 (#78), is not published, and no binary writes partition data yet.

## Decision

**Sealing ends the log with a 64-byte seal trailer, right after the last batch.** It is the last thing written to the log before the log is synced, so a log that does not end with a valid trailer was cut, or never finished sealing.

```
Seal trailer (64 bytes, little-endian), the last 64 bytes of a sealed log
offset  size  field
     0     4  magic            "DRSE" (0x44 0x52 0x53 0x45)
     4     1  format_version   2
     5     3  reserved         zero
     8     4  end              position of the trailer: the end of the last batch
    12     4  reserved         zero
    16     8  base_offset
    24     8  next_offset      the offset after the last batch, or base_offset if none
    32     8  last_link        link of the last batch, or the header's prev_link if none
    40    16  partition_uid
    56     4  padding          zero
    60     4  crc              CRC32C of bytes 0 to 59
```

- The trailer is staged like a batch, so it is written in whole aligned blocks, and the block it shares with the last batch keeps that batch's bytes. Then the log is cut to the trailer's end and synced, and the index files are sealed as before.
- Opening a sealed segment reads the trailer from the last 64 bytes and refuses the segment if its magic, version, CRC, reserved bytes, `partition_uid`, `base_offset` or `end` (against where it was read) is wrong. Batches are read up to `end`, never into the trailer.
- After the indexes are used or rebuilt, the last batch must end the way the trailer records: its next offset is `next_offset` and its link is `last_link`. Anything else is corruption, reported at `end`.
- `max_segment_bytes` still bounds where batches end, so positions stay 32-bit. The trailer may take the file 64 bytes past it.
- An active segment has no trailer. A newest segment that ends with a valid trailer was sealed before the next segment was created; the partition log may open it as sealed instead of recovering it.

**The segment format version becomes 2,** for the log header, the seal trailer and the index trailers, which share it. Version 1 never reached a release, so this build does not read it: a version 1 file is reported as an unknown version, as ADR 0006 says, instead of looking like a log cut short. ADR 0006's rule that a binary reads the version before its own applies from the first released version, which is 2. No feature level gates the change, because no released binary writes or reads either version.

## Alternatives

- **Record the sealed length in the segment header.** One field, no new structure. Rejected because sealing would rewrite the header block, and a header write torn across the device's atomic unit fails the header CRC: a crash during seal would then make every batch of the segment unreadable. The trailer is new bytes after the last batch, so a torn trailer only means the segment was not sealed.
- **Record it in the index trailers.** No change to the log. Rejected because indexes are derived data that may be missing or damaged and are then rebuilt from the log. With both index files damaged, the cut would again go unseen.
- **Rely on the partition log's chain check.** The next segment's header already records the offset and link it follows. Rejected as the only check because it blames the next segment, does nothing for the newest sealed segment or for a sealed segment opened alone, and leaves `SealedSegment::open` answering wrongly.
- **Keep format version 1.** Nothing released wrote version 1, so its layout could change in place. Rejected because files that builds of `main` wrote between #78 and this change would then fail as cut-short logs, and a version that changed meaning without a bump breaks the rule this project holds for every later change.

## Consequences

- A sealed log cut anywhere, at a batch boundary or inside a batch, is refused when opened, with or without its index files. The fuzz inputs that found the bug are in the `segment` corpus, and the fuzz target now also cuts logs back to batch boundaries and forges trailers there.
- Opening a sealed segment reads 64 more bytes, in one more read. Sealing writes one more block at most.
- A crash after a segment is sealed and before the next one is created leaves the newest segment ending with a trailer. Recovering the newest segment (the partition log, #79) recognises a trailer that agrees with the batches before it, cuts it, and makes the segment active again with every batch, reporting it as sealed rather than as a torn tail. A trailer the crash tore is a torn tail like any other.
- A log file may be as long as `max_segment_bytes` plus the trailer, rounded up to a block, so the length checks on open and recovery allow that much.
- Changing this after 0.0.2 needs a new format version, a feature level, and a superseding ADR, as for the rest of ADR 0006.
