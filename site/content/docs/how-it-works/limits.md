+++
title = "What a stream keeps"
description = "Retention, exact limits, limits per subject and purges: what removes messages, when, and what a full stream does with the next one."
weight = 5
+++

A stream keeps its messages until a rule you can read in its settings says otherwise, or until somebody purges it. Every removal is counted, by stream and by reason.

## Which one to use

| You want to | Use | How exact |
|---|---|---|
| Keep a week of messages, or a disk of a certain size | [`retention_ms`, `retention_bytes`](#retention) | By segment |
| Keep the newest messages, or have producers wait | [`max_messages`, `max_bytes`](#a-stream-that-is-full) | By batch |
| Keep the last value of each device | [`subject_limits`](#limits-per-subject) | By message |
| Remove what a queue has done | [`delete_acked`](@/docs/how-it-works/queues.md#how-long-messages-stay) | By segment |
| Remove something now | [`deras stream purge`](#purge) | By message |

All limits hold for each partition on its own, as partitions do not know of each other.

![Retention removes whole segment files from the old end, once all messages of one are too old or the size limit is reached without it. An exact limit, here of 12 messages, removes the oldest message as soon as there is one more.](@/diagrams/limits-retention.svg)

## Retention

Retention is about space. It removes whole segment files from the old end, which costs next to nothing: a segment goes once its newest message is older than `retention_ms`, or once the partition is still at or over `retention_bytes` without it. A segment holds at most an eighth of what the limits keep, so a partition holds a little more than its limits, and never less.

The segment that new messages go to stays while somebody writes to it. After nobody wrote for as long as the stream keeps messages, or for an hour if that is less, it goes as well once its messages are too old. So a stream that is no longer used ends up empty.

A subscription that is not done with a segment keeps it, unless the stream has `keep_unread=false`.

## A stream that is full

`max_messages` and `max_bytes` are limits to rely on. With `max_messages=1000`, a partition has at most 1,000 messages after every write. `overflow` says what happens to one more:

- **`drop-oldest`** removes the oldest. This is a buffer: the newest values, a bounded log.
- **`reject-publish`** refuses the new one with `stream_full`. The producer tries again until its delivery timeout, so whoever publishes slows down to the pace of whoever reads. This is a queue: nothing is lost to make room.

![A full partition with seven messages gets one more. With drop-oldest it is written at once and the oldest is removed. With reject-publish it waits with its producer until the oldest is done.](@/diagrams/limits-full.svg)

If you set neither, a stream with `delete_acked` refuses and every other drops. A queue cannot be told to drop, because a message that nobody handled would be gone without a word. For the same reason `drop-oldest` stops at the oldest message that a subscription still needs, and then refuses, unless the stream has `keep_unread=false`.

On a queue, a message stops counting once it is done and so is every message before it. One that takes long therefore holds on to the room of those after it.

## Limits per subject

A stream often mixes subjects with different needs. `device.42.status` needs its last value and `device.42.log` needs an hour:

```sh
deras stream create devices --subjects 'device.>' \
  --set 'subject_limits=device.*.status messages=1; device.*.log age=3600000 messages=500'
```

Each rule is a pattern and one or more of `messages`, `bytes` and `age` in milliseconds. The first rule whose pattern matches a subject holds for it, and each subject counts on its own. The oldest messages of a subject go when a new one is written, or within about a second of being too old.

The node keeps about 100 bytes in memory for each subject, and 24 for each message under a rule. A partition knows at most a million subjects, and refuses one more with `too_many_subjects`.

## Purge

A purge removes messages for good, whether they were read or not. It takes all there are, or those before a time or an offset, or those of a subject:

```sh
deras stream purge devices --subject 'device.42.>' --before 2026-01-01T00:00:00Z
```

It takes effect at once, is on the disk before it is answered, and holds after a crash. Subscriptions go on after it, and a consumer that has one of the messages finds its lock gone. To skip messages for one subscription only, and keep them for the others, [purge the subscription](@/docs/how-it-works/subscriptions.md#pause-change-purge-delete).

A partition remembers up to 64 purges with a pattern, each until everything before it is gone.

## What readers see

A message that was removed is never handed out again, whatever the disk still holds. Its offset stays empty. A consumer reads past it, as it does with a filter, and offsets keep their order. A read that starts below the first offset gets `offset_out_of_range`, which names the offsets there are.

## What it costs

- **Disk:** a segment leaves the disk once all of it is gone. With limits per subject, one message that stays keeps its segment, and `drop-oldest` frees space a segment at a time. `retention_bytes` bounds the disk whatever the other limits do.
- **Reading:** where removed messages lie between others, the node reads the batches there to leave them out, instead of sending them from the disk as they are.
- **Opening:** the node writes down what is gone after every 64 MiB of a partition, and reads what came after that when it starts.
- **Nothing** for a stream that uses none of it.
