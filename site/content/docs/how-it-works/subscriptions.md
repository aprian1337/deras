+++
title = "Subscriptions"
description = "The three ways to read a stream, when to use which, and how several subscriptions share one stream without getting in each other's way."
weight = 10
+++

There are three ways to read a stream. A plain consumer reads it from a place it chooses, and keeps its own position. A consumer group shares the partitions among its members, and the node keeps how far it got. A share group, which is what a queue uses, keeps track of every message and hands each to one of its consumers until it is done. All read the same messages, at the same time if you like.

The two groups are subscriptions: they have a name on the stream, settings, and a place that the node remembers.

## Which one to use

| | Plain consumer | Consumer group | Share group |
|---|---|---|---|
| Who gets a message | Every consumer | The member that has its partition | Any of its consumers |
| Who knows what is done | Your program, by the position it stores | The node, one offset per partition | The node, message by message |
| When handling one fails | Your program decides whether to stop or go on | It is tried again, and its partition waits | It comes back after a wait, and the others go on |
| Order | Every partition in order | Every partition in order | By mode: none, by key, or by partition |
| Reading again | From any offset or time | Reset the group to any offset or time | Publish again |
| How many work at once | One | As many as there are partitions | As many as you start |
| Good for | Tailing, replication, a position stored with the results | Projections, analytics, stream processing | Work: emails, payments, builds, webhooks |

Ask what a failure means. If the ninth message must not be handled before the eighth is, read the stream in order, with a consumer group. If the eighth can wait while the ninth goes ahead, use a share group.

## Several on one stream

A stream can have any number of subscriptions, and each gets every message. An order can go to billing, to shipping and to a mailing list, each at its own pace, with its own retries and its own consumers:

![One log of twelve orders, read by three subscriptions at their own pace. Billing is done with the first four and has two with its consumers. Shipping has six with its consumers. Mail-eu passes over every order that is not from orders.eu.](@/diagrams/subscriptions.svg)

```sh
deras subscription create orders billing --mode key-shared
deras subscription create orders mail-eu --filter 'orders.eu.>'
```

One that falls behind does not slow the others. A subscription with a filter passes over what does not match, on the node, so its consumers never see it.

A **queue** is the common case of one stream with one subscription of the same name, which `deras queue create` makes in one step. Its stream also has `delete_acked` set, so a message leaves the disk once it is done.

## Where it starts, and what it holds on to

A new subscription starts at the oldest message the stream still has. It can start at the next one instead, or at a time.

From then on the stream keeps what the subscription is not done with, even past its retention time. A subscription that nobody uses therefore keeps messages forever, so delete it, or set `keep_unread=false` on the stream. `deras subscription list` shows how many messages each still has to do and how old the first of them is.

## Modes and order

The mode is chosen when the subscription is created and stays.

- **`shared`** gives each message to whoever has room. It is the fastest, and one slow or failing message holds up nothing.
- **`key-shared`** keeps messages of the same key in order. A failing message holds up the later ones of its key, and no others.
- **`failover`** keeps every partition in order. One consumer handles it, and another stands by to take over.
- **`exclusive`** does the same and refuses a second consumer.
- **`group`** makes it a consumer group. Its members share the partitions, and each partition goes out as a stream, in whole batches, without a word about each message. It is the fastest way to work through a stream in order. [Consumer groups](@/docs/how-it-works/consumer-groups.md) has the details.

More order means less at once. In `key-shared` the number of busy keys is the most that can run side by side, and in the last three it is the number of partitions. More about how each works is in [Queues](@/docs/how-it-works/queues.md#order).

## Pause, change, purge, delete

All of these work while consumers are connected:

- **Pause** hands out nothing until it is resumed. Consumers stay connected, and what they hold can still be settled.
- **Change** a setting or the filter, and it applies at once. A new filter applies to messages the subscription has not looked at.
- **Purge** drops what is not done, up to a time or all of it. The messages stay in the stream for others; `deras stream purge` removes them for everybody. A consumer group is moved with `deras group reset` instead, forward or back.
- **Delete** forgets the subscription and what it knew. Its consumers end with `unknown_subscription`.

[Commands](@/docs/reference/commands.md) has each of them, and every setting is in the [subscriptions reference](@/docs/reference/subscriptions.md).
