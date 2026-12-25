+++
title = "Architecture overview"
description = "One log, many ways to read it."
weight = 1
+++

> This page describes the whole design. The log, streams, partitions, subjects and live tail work today on a single node. The node also hands out messages as a queue, over the native protocol; the SDK and the commands for that, and consumer groups, arrive with M2, replication with M4, and namespaces with M5.

Every message in Deras lands in one durable, replicated, partitioned log. Everything else is a way of reading that log: as an ordered stream, as a work queue, or as a live feed.

## The log

A **stream** is a partitioned log. Each **partition** is ordered and append-only, and each one is replicated with Raft. A write is acknowledged once it is on disk on a majority of the partition's replicas, so an acknowledged message survives the loss of any minority of them.

Messages are never dropped silently. A message is removed only for an explicit, counted reason, such as retention or every subscriber being done with it.

Retention keeps a stream within a time limit, a size limit, or both. It removes whole segment files, oldest first: a segment goes once its newest message is older than the time limit, or once the partition is still at or over the size limit without it. A segment holds at most an eighth of what the limits keep, between 16 MiB and 1 GiB, so a partition holds little more than its limits; the one being written is never removed. Removal runs only when the partition has no writes waiting and within a budget of disk operations, so a producer waits at most for the one removal already running when it arrives. A read before the earliest offset still kept fails with an "offset out of range" error that names that offset. Each shard shares one budget among all its partitions, so one busy partition cannot take a core's whole disk budget. It looks for due segments right after a segment rolls over and otherwise once a second, and a change to a stream's limits applies from the next look. Every removal is counted by stream and by reason, size or time.

## Subjects

Producers publish to a **subject**, a channel name such as `orders.eu.created`. Streams capture subject patterns, with `*` matching one segment and `>` matching the rest, and subscriptions can filter by subject. You get as many fine-grained channels as you need without creating thousands of streams.

Publishing to a subject that no stream captures is rejected, never silently dropped.

Subject names are made of tokens separated by dots. Each token uses ASCII letters, digits, and `- _ : @ = ~`, and names are case-sensitive. A name is at most 255 bytes and 32 tokens. In patterns, `*` and `>` must be whole tokens, and `>` can only be the last one. Two streams in the same namespace cannot capture the same subject, so creating a stream whose patterns overlap another stream's is refused.

## Ways to read

A **subscription** reads a stream. Its kind decides how messages are handed out:

| Subscription | How it reads |
|---|---|
| Consumer group | In order per partition; partitions are assigned to members and offsets are committed |
| Share group | As a queue: each message goes to one member, which acknowledges it; failures are redelivered and can move to a dead-letter stream |
| Key-shared | As a queue with strict order per key, in parallel across keys |
| Failover | One active consumer, with a standby that takes over |
| Live tail | New messages as they land, with no stored state |
| Push | Delivery to an HTTPS endpoint as signed webhooks |

Several subscriptions can read the same stream at once, so the same history can feed an ordered consumer and a work queue side by side.

## Queues

A **queue** in Deras is a stream with a share group attached and queue-friendly defaults: messages are removed once every subscriber is done with them, and failed messages move to a dead-letter stream. [Queues](@/docs/how-it-works/queues.md) goes through it step by step.

## Namespaces

A **namespace** is the isolation boundary inside a cluster. Quotas, access rules, and encryption keys apply per namespace, and subjects and streams live inside one.
