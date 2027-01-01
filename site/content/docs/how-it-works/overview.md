+++
title = "Architecture overview"
description = "One log, many ways to read it."
weight = 1
+++

Every message in Deras lands in the **Deras Log**, one durable, replicated, partitioned log. Everything else is a way of reading it: as an ordered stream, as a work queue, or as a live feed.

This is the design that Deras is built towards:

![The architecture of Deras. Clients connect over the Deras protocol, the Kafka protocol, MQTT, HTTP or the console to a cluster of nodes that all run the same binary. In a node, a control plane stands beside a data plane with one thread for each core, and each core has its own connections, partitions, cache and part of the log. Each partition has a leader on one node and followers on the others, kept equal by Raft, and older segments move to object storage. Below, one log is read as a stream by consumer groups and as a queue by workers.](@/diagrams/architecture.svg)

> One node of this works today, with the log, streams, partitions, subjects, live tail, queues and consumer groups, from the command line and the Rust SDK. The [roadmap](https://github.com/aprian1337/deras/blob/main/PLAN.md#11-roadmap) says when the rest arrives.

## The Deras Log

A **stream** is a partitioned log. Each **partition** is ordered and append-only, and each one is replicated with Raft. A write is acknowledged once it is on disk on a majority of the partition's replicas, so an acknowledged message survives the loss of any minority of them.

Messages are never dropped silently. A message is removed only for an explicit, counted reason, such as retention or every subscriber being done with it.

Retention keeps a stream within a time limit, a size limit, or both. It removes whole segment files, oldest first. A stream can also have an exact limit, at which it drops its oldest messages or has its producers wait, and limits for each subject. [What a stream keeps](@/docs/how-it-works/limits.md) has the details.

Removal runs only when the partition has no writes waiting and within a budget of disk operations, so a producer waits at most for the one removal already running when it arrives. Each shard shares one budget among all its partitions, so one busy partition cannot take a core's whole disk budget. It looks for due segments right after a segment rolls over and otherwise once a second, and a change to a stream's limits applies from the next look.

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
