+++
title = "Delivery semantics"
description = "How a producer that retries never writes a message twice, how often a consumer can see one, and what each promise rests on."
weight = 8
+++

A producer that sends a batch and hears nothing back cannot know whether the batch was written. It sends the batch again. Deras recognizes the second copy and answers it with the offsets the first copy was written at, so a retry never writes a message twice and never leaves a gap. This is on by default; nothing has to be configured.

## Producer IDs, epochs, and sequences

Before it sends anything, a producer asks the broker for an identity with `InitProducerId`: a producer ID and an epoch. Every batch it sends carries that identity and a sequence number: the number of its first record, counted per partition from 0.

The partition remembers, for each producer, the last 5 batches it wrote, which is as many as a producer may have in flight to one partition. When a batch arrives:

| The batch | The partition |
|---|---|
| Continues the producer's sequence | Appends it |
| Repeats one of its last 5 batches | Appends nothing, and answers with the offsets of the first write |
| Skips ahead or goes back | Refuses it with `out_of_order_sequence` |
| Comes from an older epoch | Refuses it with `producer_fenced` |
| Comes from a producer it has forgotten | Refuses it with `unknown_producer`, unless it starts at sequence 0 |

![A producer sends a batch with sequence 200 and the partition writes it at offsets 1,500 to 1,599, but the answer is lost. The producer sends the same batch again. The partition has seen it, writes nothing, and answers with the same offsets, so the batch is written once.](@/diagrams/delivery-batch.svg)

The duplicate's answer waits until the first write is as durable as the acknowledgement asked for, so a producer never hears "written" for data that could still be lost.

## Restarts and fencing

A producer can give itself a stable name. Each `InitProducerId` with that name keeps the same producer ID and raises the epoch. When an application instance restarts, or a second instance starts by mistake, the newest one wins: the partitions refuse the older epoch with `producer_fenced`, so two instances never write interleaved copies of the same sequence. A producer without a name gets a fresh ID every time.

The broker writes each producer ID and each named producer's epoch to the node's metadata log before it answers, so an ID is never handed out twice, even across a crash.

## After a crash

Each partition writes a snapshot of what it remembers about its producers whenever its log rolls to a new segment and when it shuts down. After a crash, it loads the newest snapshot and reads only the batches written after it. A retry that arrives after the restart is answered exactly as before the crash. If every snapshot is lost or damaged, the partition rebuilds the same state from its log; starting takes longer, but no answer changes.

## Limits

What a partition remembers is bounded, so a flood of producers cannot exhaust a node's memory:

- A producer idle for 24 hours is forgotten. Its next batch gets `unknown_producer`, and the SDK asks for a new identity.
- A partition remembers at most 4096 producers by default. A new producer takes the place of the one idle longest, but only if that one has been idle for at least 15 minutes, longer than any batch stays in flight. Otherwise the new producer gets `too_many_producers` and retries a little later. An active producer is never forgotten to make room.
- A node remembers at most 65,536 producer names. A name unused for 7 days can make room for a new one.

## How often a consumer sees a message

Writing a message once is one half. The other is how often it is handled, and that depends on who keeps track.

**A plain consumer** gets each message once per run, in order, also when its connection breaks. After a restart it reads from the position your program stored. If that is stored in the same transaction as the results, each message counts exactly once. If it is stored after the work, the messages in between are handled again.

**A consumer group** handles each message at least once, in the order of its partition:

| What happens | How often it is handled |
|---|---|
| The handler returns | Once, and committed within a second |
| The connection breaks | Once; the member goes on where it was |
| The handler fails, or panics | Again, until it succeeds. The partition waits |
| A partition moves to another member in order | Once; the first commits before the second begins |
| The member's process dies | Again, from the last commit: up to `commit_interval_ms` of messages |
| The member was silent for longer than its session | Again, by the member that has the partition now. The first one's commits are refused with `member_fenced` |
| The node dies | What was committed, once. What was handled since, again |

**A queue** delivers each message at least once and at most `max_deliveries` times:

| What happens | How often it is handled |
|---|---|
| The handler returns and the ack arrives | Once |
| The connection breaks before the answer to the ack | Once; the ack is sent again, and counts if nobody got the message since |
| The handler fails, or panics | Again, after a wait |
| The consumer's process dies | Again, when the lock runs out. What it had finished and not yet acked is handled twice |
| The handler takes longer than `auto_touch_max_ms` | Again, by another consumer, while the first may still be at work |
| The node dies | What was acked, once. What was out, again |

![A consumer does the work of message 7 and sends the ack. The queue writes down that 7 is done, but the connection breaks before the answer arrives. The consumer sends the ack again on a new connection, and the queue answers that it is done.](@/diagrams/delivery-ack.svg)

An ack that returned without an error holds, also through a power cut. An ack that comes too late fails with `lock_lost`, and that is how a handler learns that someone else has the message.

At most once is a choice too: ack before the work, and a message that fails is never seen again. In the SDK that is the [ack mode](@/docs/reference/sdk-options.md#queueack) `manual` and an ack at the start of the handler.

For work that must not happen twice, make the second time harmless. [Retry failed messages](@/docs/guides/retries.md#make-a-second-try-harmless) shows how.

## Counting and design

Every refusal, duplicate, and snapshot is counted, and the error codes are listed in the [protocol reference](@/docs/reference/protocol.md). The design and the alternatives it was weighed against are in ADR 0011 in the repository.
