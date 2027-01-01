+++
title = "Subscriptions"
description = "The modes a subscription can have, the settings it takes, what its dead letters carry, and how each settlement is answered."
weight = 5
+++

<!-- Generated from crates/deras-meta by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`. Do not edit by hand. -->

A subscription hands the messages of a stream to its consumers one by one and keeps track of each. [Queues](@/docs/how-it-works/queues.md) explains how that works; this page lists what can be set. [Your first queue](@/docs/get-started/first-queue.md) shows it in use.

A subscription belongs to one stream. Its name follows the rules of stream names and is unique on the stream. Creating one also creates the stream's dead-letter stream, `<stream>.dlq` with one partition, if there is none.

## Mode

The mode is chosen when the subscription is made and never changes.

| Mode | Who gets a message |
|---|---|
| `shared` | Any consumer with room. |
| `key-shared` | Any consumer with room, as long as every earlier message with the same key is done or with the same consumer. |
| `failover` | The consumer that has been attached to the partition longest. The others stand by. |
| `exclusive` | The only consumer. A second one is refused with `subscription_in_use`. |

`failover` and `exclusive` also take a cumulative ack, which acks everything the consumer has up to an offset.

## Start and filter

A new subscription starts at the oldest message, at the next one published, or at a time. Its filter is a list of subject patterns, and messages that match none are passed over. The filter can change later; the new one applies to messages the subscription has not looked at yet.

## Settings

Settings can change at any time, and apply at once.

| Setting | Default | Accepted values | What it does |
|---|---|---|---|
| `dead_letter` | `true` | `true` or `false` | Copy a message that is rejected or out of deliveries to the stream `<stream>.dlq` before it is dropped. With `false` it is only dropped, and counted. |
| `dead_letter_expired` | `false` | `true` or `false` | Copy a message there too when its time to live ends before anyone handled it. |
| `expire_after_ms` | `604800000` | A whole number of milliseconds from 1000 to 31536000000, or -1 to keep it | Delete a consumer group that has had no member for this long, so that it holds no messages for nobody. Only for the mode `group`. |
| `lock_max_ms` | `43200000` | A whole number of milliseconds from 1 to 86400000 | The longest lock a consumer can ask for. |
| `lock_min_ms` | `1000` | A whole number of milliseconds from 1 to 86400000 | The shortest lock a consumer gets, whatever it asks for. |
| `max_consumers` | `-1` | A whole number from 1 to 1000000, or -1 for no limit | How many consumers can be attached to a partition at once, or how many members a consumer group can have. |
| `max_deliveries` | `10` | A whole number from 1 to 1000000, or -1 for no limit | How often a message is delivered before it goes to the dead-letter stream. |
| `max_in_flight` | `2000` | A whole number from 1 to 100000 | How many messages of each partition are out with consumers at once. |
| `max_in_flight_per_consumer` | `1000` | A whole number from 1 to 100000 | How many of them one consumer can have, whatever it asks for. |
| `pause_at_failures` | `-1` | A whole number from 1 to 100, or -1 for no limit | Hand nothing out for a minute once this many of a partition's last 100 deliveries failed, and then try 10 messages before going on. A delivery fails if the message is nacked or rejected, or its lock runs out. |
| `paused` | `false` | `true` or `false` | Hand nothing out for now. What is out can still be settled. |
| `rebalance_timeout_ms` | `60000` | A whole number of milliseconds from 1 to 86400000 | How long a member of a consumer group can take to finish its work on a partition that moves to another. Only for the mode `group`. |
| `retry` | `exponential:1000:300000` | `exponential:<first ms>:<longest ms>`, or `schedule:<ms>,<ms>,…` with 1 to 16 waits, each at most 7776000000 milliseconds | How long a message waits after a failed delivery: twice as long after each, with jitter, or the waits listed, the last of which repeats. |
| `session_timeout_ms` | `30000` | A whole number of milliseconds from 1 to 86400000 | How long a member of a consumer group can be silent before its partitions go to others. Only for the mode `group`. |

A request that gets a setting wrong is refused as a whole, with a message that names the setting and what it takes:

```text
`retry` cannot be `5s`: expected `exponential:<first ms>:<longest ms>`, or `schedule:<ms>,<ms>,…` with 1 to 16 waits, each at most 7776000000 milliseconds
```

The `retry` waits apply when a consumer gives a message back with a nack and names no wait of its own. A message whose lock runs out is ready again at once.

## Headers a producer can set

| Header | What it does |
|---|---|
| `__deras.deliver_at` | Holds the message back until this time, up to 90 days ahead. |
| `__deras.expires_at` | Drops the message at this time if nobody has handled it by then, [with or without a consumer](@/docs/how-it-works/queues.md#a-time-to-live). |

Both are times in milliseconds since the Unix epoch, as 8 bytes, big-endian. They act on subscriptions only: a reader of the stream sees every message at once.

## Dead letters

A dead letter has the key, value, subject and headers of the message it copies, and these headers:

| Header | Value |
|---|---|
| `x-deras-origin-stream` | The stream it was published to |
| `x-deras-origin-partition` | The index of its partition |
| `x-deras-origin-offset` | Its offset there |
| `x-deras-origin-subscription` | The subscription that gave it up |
| `x-deras-origin-deliveries` | How often it was delivered |
| `x-deras-origin-reason` | `rejected`, `max_deliveries` or `expired` |
| `x-deras-origin-reason-text` | What the consumer said when it rejected it, if it said anything |

One of nearly 65 MiB has no room for them in a batch. Its dead letter has these headers alone, and the message itself stays in the stream for as long as the stream keeps it.

If the dead-letter stream does not take a message, the message is kept and tried again, and it never holds back another one:

- If the stream refuses a message by itself, such as one larger than its `max_bytes`, that message waits by itself and is tried again every minute. The others are copied meanwhile.
- If the stream takes nothing for now, because it is full, or missing, or its disk has a problem, all of them are tried again after 1 second, and then after twice as long each time, up to a minute.

`deras subscription describe` shows the error under `Problems`, and the node logs it once. Dead letters that wait take about 100 bytes of memory each, and the messages stay in the stream. Only when all that waits on a shard, for a time or for its copy, takes 64 MiB do its subscriptions stop reading on.

A crash at the wrong moment can write a dead letter twice, never zero times. The stream, partition, offset and subscription together say whether two are the same.
