+++
title = "Delivery semantics"
description = "How a producer that retries never writes a message twice, and what it takes to break that."
weight = 4
+++

> The broker side of this page is built in milestone M1. The server answers `Produce` and `InitProducerId` with it once the native server lands, and the Rust SDK turns it on by default.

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

Every refusal, duplicate, and snapshot is counted, and the error codes are listed in the [protocol reference](@/docs/reference/protocol.md). The design and the alternatives it was weighed against are in ADR 0011 in the repository.
