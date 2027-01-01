+++
title = "Subjects and streams"
description = "A message is published to a subject, and a stream keeps the subjects it captures. How the two fit together, and which patterns there are."
weight = 2
+++

A producer names a **subject**, such as `orders.eu.created`. A **stream** keeps every message whose subject it captures. Readers read a stream, all of it or only some of its subjects. So the names your code publishes to can be as fine as you like, while the number of logs on disk stays as small as you choose.

![Three subjects, orders.eu.created, orders.eu.paid and orders.us.created, are published to and kept in one stream named orders, at offsets 0, 1 and 2. One reader takes the whole stream, one the messages of orders.eu.>, which are 0 and 1, and one those of orders.*.created, which are 0 and 2.](@/diagrams/subjects.svg)

## Subjects

A subject is made of tokens separated by dots. A token uses ASCII letters, digits and `- _ : @ = ~`, and names are case-sensitive. A subject is at most 255 bytes and 32 tokens. Nothing has to be created first: a subject exists because something is published to it.

Every message travels with its subject and is stored with it, so a reader always knows which one it was.

## Patterns

Streams capture patterns, and readers filter with the same patterns:

| Pattern | Matches | Does not match |
|---|---|---|
| `orders.eu` | `orders.eu` | `orders.eu.created` |
| `orders.*.created` | `orders.eu.created`, `orders.us.created` | `orders.created`, `orders.eu.de.created` |
| `orders.>` | `orders.eu`, `orders.eu.created` | `orders` |

`*` stands for exactly one token, and `>` for one or more at the end. Both have to be whole tokens, and `>` can only be the last. A filter can hold several patterns separated by commas.

## What a stream captures

A stream created without subjects captures its own name and every subject below it: `deras stream create orders` takes `orders` and `orders.>`. `--subjects` names others.

Two rules keep the answer to "where did my message go" simple:

- **A subject belongs to at most one stream.** Creating a stream whose patterns overlap another's is refused, with a message that names both.
- **A message nobody captures is an error.** Publishing to a subject that no stream captures is rejected, and the producer hears about it. It is never dropped in silence.

## One stream or many

Put messages in one stream when they are read together, need order between them, or are kept for the same time. The order of a stream's messages, how long they are kept and how they are synced to disk are settings of the stream, so messages that need different ones belong in different streams.

Subjects cost nothing, so use them for what a reader might want to pick out: a region, a kind of event, a tenant. A filter runs on the node, before anything is sent. It still has to look at the messages it passes over, so a reader that wants one message in ten thousand is better off with a stream of its own.

## Limits

A stream captures at most 64 patterns, and a node holds at most 10,000 streams. [Streams](@/docs/reference/streams.md) lists every setting and what changing it does. Namespaces, which let two teams use the same names, arrive with M5.
