+++
title = "Queues"
description = "How a subscription hands out messages one by one, what an ack promises, and what happens to a message that fails, waits, or loses its consumer."
weight = 9
+++

A subscription turns a stream into a queue. Any number of consumers take messages from it, each message goes to one of them, and the consumer says when it is done. An ack that succeeds means that nobody gets the message again, not even after a power cut. A message that nobody acks comes back until it is handled, or until it has failed so often that it moves to a dead-letter stream.

The messages stay in the stream, where other subscriptions and plain readers see them too. The subscription only keeps track of what is done.

[Your first queue](@/docs/get-started/first-queue.md) shows it from the command line, and [Your first worker](@/docs/get-started/first-worker.md) from a program. This page is about what happens underneath.

## One message, step by step

A consumer attaches to a partition of the subscription and says how many messages and bytes it can hold. The node sends it messages up to that, and more as it settles them. Each message is locked for the consumer for a time the consumer chose, and carries an attempt number that goes up each time the message is handed out.

Messages travel together when that costs nobody a wait. A consumer gets up to 8 at a time. If it is done with them in no time, piece after piece, the node sends it more at once, up to 64, and waits until half of its room is free again. As soon as one message takes longer or fails, it is back to 8, so that few messages wait behind a slow one while others have nothing to do.

![The life of a message. It is ready, then handed out, which uses one try and locks it for one consumer. An ack ends it. After a nack it waits, for one second, then two, then four and so on, and is ready again. If the lock runs out it is ready at once. Rejected or out of tries, it goes to the dead letters.](@/diagrams/queue-message.svg)

The consumer settles each message, or a range of them, with one of these:

| Settlement | Meaning | What happens |
|---|---|---|
| `ack` | It is done | Nobody gets it again |
| `nack` | It failed | It comes back after a wait, which grows with each failure |
| `release` | It was not begun | It goes to someone else at once, and the delivery does not count |
| `reject` | It can never succeed | It goes to the dead-letter stream, with a reason |
| `touch` | It takes longer | The lock starts again |

If the consumer says nothing before the lock runs out, the message is ready for others. The first consumer can still ack it as long as nobody else has received it. After that, its ack is refused, because the message belongs to someone else.

A consumer that closes in order gives back what it holds. One whose connection breaks keeps its locks, since it may still be working. It can reconnect and settle what it has.

## What survives a crash

Each partition keeps a journal beside its log. The node writes down that a message goes out before it sends it, and that a message is done before it confirms the ack. Both use the stream's `fsync` setting, as messages do.

- An ack that was confirmed holds. The message is not handed out again.
- A message that was out with a consumer when the node crashed is handed out again. Its earlier deliveries still count, so a message that crashes its consumer, or the node, does not come back forever.
- A crash can cost a delivery that was counted and never sent. It never adds one that was not counted.

So a message is delivered at least once and at most `max_deliveries` times. A consumer can see the same message twice when it did the work and the ack did not get through, so the work should be safe to repeat.

If the disk is full, the node refuses acks with an error instead of confirming what it cannot write, and goes on once there is room. If a journal cannot be read, the node serves the partition's messages and refuses its subscriptions with an error that says why. It never starts a subscription over on its own.

## Failures, delays, and dead letters

After a nack a message waits: one second at first, then twice as long each time, up to five minutes, with some jitter. The `retry` setting changes that, or lists the waits. A consumer can also name the wait itself.

Once a message was delivered `max_deliveries` times without an ack, ten by default, it is copied to the stream `<stream>.dlq` with headers that say where it came from and why, and then dropped from the subscription. The copy is on disk before the message is dropped. If the dead-letter stream refuses one message, that message is kept and tried again every minute, and [the others go on](@/docs/guides/dead-letters.md#when-they-do-not-arrive).

A producer can hold a message back until a time, up to 90 days ahead. The message is in the stream from the start, so a consumer that reads the stream itself, or a consumer group, sees it at once. Messages that wait do not hold up the ones behind them, and neither does one that takes an hour to handle.

## A time to live

A producer can also say how long a message is of use. When that time ends and nobody handled the message, the subscription is done with it: it is dropped and counted, or copied to the dead-letter stream first if `dead_letter_expired` is `true`. That happens on time, also if the subscription has no consumer or is paused.

- A message that is out with a consumer does not expire. If it comes back, it expires then.
- A partition watches as many messages as twice `max_in_flight`, about 4,000 by default. Behind that many that stay, a message expires when its turn comes. If all of a queue's messages have the same time to live, each expires on time however many there are.

## Order

With the mode `shared`, messages go to whichever consumer has room, and order is only a tendency. The other modes keep it:

- `key-shared` keeps the order of each key. A message waits until every earlier one with its key is done, or goes to the consumer that has them. If one fails, the later ones of its key that are out go back with it. Different keys run in parallel, and consumers can come and go without moving keys around.
- `failover` keeps the order of the whole partition. One consumer gets everything, and the next in line takes over when it leaves.
- `exclusive` does the same and allows only one consumer.

![Five messages, a1, b1, a2, c1 and b2, and three consumers. In the mode shared, a1 and a2 go to two consumers and either can finish first. In the mode key-shared, a1 and a2 go to the same consumer, one after the other.](@/diagrams/queue-order.svg)

A message that is rejected or out of deliveries leaves the order, so it does not block its key for good.

## How long messages stay

By default a stream keeps messages for its retention time, and longer if a subscription still needs them. Two [stream settings](@/docs/reference/streams.md#settings) change that:

- `delete_acked=true` removes messages as soon as every subscription is done with them, which is what a queue wants.
- `keep_unread=false` lets the retention limits win. What a subscription loses that way is counted.

Messages leave the disk a segment at a time, so one message that waits for weeks keeps its segment for as long.

`max_messages` and `max_bytes` bound a queue. When it is full, its producers wait until messages are done, and get `stream_full` if that takes longer than their delivery timeout. A queue never drops a message to make room. More in [What a stream keeps](@/docs/how-it-works/limits.md#a-stream-that-is-full).

## Limits

- 2,000 messages of each partition are out with consumers at once, by default. More partitions or a higher `max_in_flight` allow more.
- At most 100,000 messages of a partition can wait for a time or lag behind the rest. At that point the subscription looks at no more until some are done.
- All messages of a shard that wait or lag behind share 64 MiB of memory, which is room for about 670,000. Past that, a subscription with more than 1,000 of them looks at no more until some are done.
- A consumer attaches to one partition at a time, at the shard that serves it. The SDK does that for every partition.

## What a consumer of the SDK does

Your program sees a handler that takes a message. Behind it, the SDK does what the protocol leaves to the consumer:

- It attaches to every partition, and shares its room among them: `concurrency` handlers run at once, and as many messages again wait for one of them, so that no handler waits for the network. Where more messages wait than it has room for, a few partitions take turns with the room, so that messages come many at a time.
- A consumer that gets 1,000 messages a second or more looks after a few of the partitions, and leaves the rest to the others, about 8 consumers to a partition. They settle that without talking to each other: each draws a number, and the server tells it how many of the others have a smaller one. If messages wait for a second elsewhere, whoever has little to do helps. Below that rate, every consumer takes messages from everywhere.
- It can gather messages for a handler that [takes many at once](@/docs/guides/batches.md), and finds the one that made such a handler fail.
- It renews the lock of every message it holds, those that wait included, until the message is settled or `auto_touch_max_ms` has passed.
- It sends acks together, and does not hold them back until the node has answered for those before. If an answer is lost, it sends them again, and the node recognizes one it already has.
- When a connection breaks, handlers go on. The consumer attaches again, and settles what they finished.
- When it stops, it takes no more, waits for its handlers up to `shutdown_grace_ms`, and gives back the rest at once.

Every setting is in the [subscriptions reference](@/docs/reference/subscriptions.md). The design, and what it was weighed against, is ADR 0018 in the repository.
