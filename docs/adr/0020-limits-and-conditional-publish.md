# 0020. Stream limits, purges, and conditional publish

- Status: Accepted
- Date: 2026-12-26
- Issue: #201

## Context

Retention (ADR 0006, PLAN 5.3) removes whole segments that are old or make a partition too large. That is right for space, and too coarse for three things people ask of a stream:

- **An exact limit, and a choice at the limit.** A buffer keeps the newest messages and forgets the rest. A queue must not: it pushes back on its producers (PLAN 5.18 item 6, invariant 9 of PLAN 10.2).
- **The newest per subject.** `device.42.status` needs its last value, not a week of them, while `device.42.log` in the same stream needs the week.
- **A decision that rests on what was read.** An event-sourced application writes only if nobody else wrote to the same entity since it looked.

Facts this decision relies on:

- Offsets are dense. Everything that reads a partition, consumers, share groups and later replicas, already accepts that some offsets have nothing behind them: a subject filter leaves records out, and a damaged range is skipped.
- A segment is never rewritten before compaction arrives (M4). Until then, only the oldest segment can go.
- One shard owns a partition and does its work in order. A check followed by an append, with nothing awaited in between, is atomic.
- Most streams use none of this, and must not pay for it.

## Decision

**A partition has a cut: what is no longer there although the log may still hold it. Readers never see past the cut, and segments that are wholly behind it are removed like expired ones.**

### The cut

| Part | Says | Moved by |
|---|---|---|
| `start` | Every record below this offset is gone | `max_messages` and `max_bytes` with `drop-oldest`, a purge |
| Floors | For one subject, every record below this offset is gone | `subject_limits` |
| Purges | For a subject pattern, every record below this offset is gone | A purge with a filter |

A record is there if it is at or above `start`, at or above its subject's floor, and below no purge that matches its subject. Each part only ever moves up, so a record that is gone stays gone.

The cut is state of its own, because it depends on the settings that were in effect when a record came, and not only on the log. It is kept in memory and written to one file next to the log, `cut.state`, which is synced and renamed into place. That happens before a purge is answered, when the stream has new limits, and after every 64 MiB of batches. Opening a partition reads the file and tells the cut of the batches after it, and the same batches make the same records go. The one thing the log cannot repeat is when old records were looked for, so a cut with an age rule and a limit is also written whenever its `start` moves.

The cut learns of a batch once it is committed. What a crash or a full disk takes back never counted. A partition reads the batches from the tail cache, so nothing waits for the disk.

### Limits

| Setting | Default | |
|---|---|---|
| `max_messages` | -1 | Messages each partition keeps |
| `max_bytes` | -1 | Bytes each partition keeps |
| `overflow` | `auto` | At the limit: `drop-oldest`, or `reject-publish`. `auto` rejects on a stream with `delete_acked`, a queue, and drops on any other |
| `subject_limits` | none | Rules such as `device.*.status messages=1; device.*.log bytes=1048576 age=1h`. The first whose pattern matches a subject holds for it |
| `subject_index` | `false` | Keeps the last offset of every subject in memory, for publishes that expect one |

`drop-oldest` and `subject_limits` are refused together with `delete_acked`: a queue never drops a message to make room. `drop-oldest` also stops at the oldest message that a subscription still needs while `keep_unread` is on, and then the publish is refused, as with `reject-publish`. On a queue, a message that is done no longer counts.

A publish that does not fit is refused whole with `stream_full` and a wait. The SDK tries again until the delivery timeout, so producers slow down to the pace of the consumers, and then says so.

Removals are counted by stream and reason: `age`, `size`, `done`, `overflow`, `subject` and `purge`.

### Conditional publish

A partition of a produce request can say what it expects: that the partition's last record has this offset, or that the last record with the batch's subject has it, or that there is none. The last record is the last one that is still there, so a subject that was purged is as good as new. The shard compares and appends in one step. If the expectation is wrong, nothing is written and `wrong_last_offset` says which offset is the last one.

The producer check comes first. A retry of a batch that was written is answered with its offsets, although its own write made the expectation wrong. So a timeout is never mistaken for a lost race. A refused batch does not use up its sequence number.

### Purge

`PurgeStream` moves the cut on one partition to an offset, a time, or the end, for all subjects or for those a pattern matches. It is an operator's act and takes unread messages, too; subscriptions go on after them. At most 64 purges with a pattern are remembered per partition. One is forgotten once `start` is past it.

### A partition nobody writes to

Retention could not remove the active segment. Now a partition whose newest record is past `retention_ms` seals it, so that it goes as well.

## Consequences

- A stream without these settings has an empty cut, and the produce path tests one flag.
- With floors or purges, the server reads each batch that may hold a removed record and cuts it to what is left, as with a subject filter. Zero-copy reads are lost for those batches.
- One old record that is still there keeps its segment and every later one on disk. Compaction (M4) will rewrite such segments; until then `retention_bytes` bounds them.
- The index holds one entry per subject, and with a rule one per record that is there. A partition takes at most a million subjects; a publish to one more is refused with `too_many_subjects` instead of using the node's memory.
- The lag of a consumer group counts offsets, so it includes records that are gone until the group is past them.

## Alternatives considered

- **Tombstones in the log.** Purges as control batches would replicate for free, but limits depend on settings, which are not in the log, and every reader would have to know them. The cut can become a replicated record in M4.
- **A log per subject.** It makes limits per subject exact on disk, and a million subjects a million files.
- **One limit for every subject**, as some systems have. A stream mixes subjects with different needs; rules cost little more.
- **Deleting by rewriting segments now.** It is compaction, and belongs with it.
