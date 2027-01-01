+++
title = "SDK options"
description = "Every option of the Rust SDK: what it does, its default, what the presets change, and how to set it."
weight = 6
+++

<!-- Generated from crates/deras by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras`. Do not edit by hand. -->

Every option has a default, so `Client::connect(url)` needs none of them. The [Rust SDK guide](@/docs/guides/rust-sdk.md) shows them in use.

Each of these overrides the one before it:

1. The default.
2. The producer's preset: `producer.preset`, or the one a producer is built with.
3. A TOML file, read with `config_file` or handed over with `config`.
4. The environment variable listed with the option.
5. What the application's code sets with a builder, and the servers in the URL.

A client checks its options when it is built. If any are wrong or contradict each other, it lists every problem with its fix and does not connect. `effective_config()` gives every value in force with where it came from.

```toml
client_id = "billing-1"

[producer]
preset = "high_throughput"
delivery_timeout_ms = 60000

[consumer]
max_in_flight_bytes = 4194304
```

## Client

### `servers`

Addresses to connect to first, as `host:port`; one that answers is enough, and the rest of the cluster is found through it. A URL given to the client replaces them.

| | |
|---|---|
| Accepts | a list of `host:port`; in the environment, separated by commas |
| Default | none |
| Environment | `DERAS_SERVERS` |

### `client_id`

The client's ID in the server's logs. The host name by default.

| | |
|---|---|
| Accepts | text |
| Default | none |
| Environment | `DERAS_CLIENT_ID` |

### `app_name`

The application's name in the server's logs. The name of the running program by default.

| | |
|---|---|
| Accepts | text |
| Default | none |
| Environment | `DERAS_APP_NAME` |

### `connect_timeout_ms`

How long opening one connection may take, in milliseconds.

| | |
|---|---|
| Accepts | a whole number |
| Default | `10000` (10 s) |
| Environment | `DERAS_CONNECT_TIMEOUT_MS` |

### `request_timeout_ms`

How long to wait for one answer, in milliseconds. A request that is retried is given up after this long too.

| | |
|---|---|
| Accepts | a whole number |
| Default | `30000` (30 s) |
| Environment | `DERAS_REQUEST_TIMEOUT_MS` |

### `reconnect_backoff_min_ms`

The shortest delay before a lost connection is opened again, in milliseconds. It doubles with every failure, with jitter.

| | |
|---|---|
| Accepts | a whole number |
| Default | `100` |
| Environment | `DERAS_RECONNECT_BACKOFF_MIN_MS` |

### `reconnect_backoff_max_ms`

The longest delay before a lost connection is opened again, in milliseconds. The client never stops trying.

| | |
|---|---|
| Accepts | a whole number |
| Default | `10000` (10 s) |
| Environment | `DERAS_RECONNECT_BACKOFF_MAX_MS` |

### `metadata_refresh_ms`

How old what the client knows of a stream's partitions may get before it asks again, in milliseconds. It also asks after every error that says a partition moved.

| | |
|---|---|
| Accepts | a whole number |
| Default | `300000` (300 s) |
| Environment | `DERAS_METADATA_REFRESH_MS` |

### `max_in_flight_total_bytes`

Bytes of messages all consumers of the client may hold together.

| | |
|---|---|
| Accepts | a whole number |
| Default | `67108864` (64 MiB) |
| Environment | `DERAS_MAX_IN_FLIGHT_TOTAL_BYTES` |

### `tracing`

Whether each message carries the W3C trace context of the current OpenTelemetry span, if there is one.

| | |
|---|---|
| Accepts | `true` or `false` |
| Default | `true` |
| Environment | `DERAS_TRACING` |

## Producer

### `producer.preset`

The values the other options start from.

| | |
|---|---|
| Accepts | `default`, `low_latency` or `high_throughput` |
| Default | `"default"` |
| Environment | `DERAS_PRODUCER_PRESET` |

### `producer.acks`

When a record counts as written.

| | |
|---|---|
| Accepts | `none` (once it left the client), `leader` (once the partition's leader has it on disk) or `quorum` (once a majority of its replicas do) |
| Default | `"quorum"` |
| Environment | `DERAS_PRODUCER_ACKS` |

### `producer.idempotence`

Whether the server drops the duplicates that retries can cause, and keeps the order of a partition's records across them.

| | |
|---|---|
| Accepts | `true` or `false` |
| Default | `true` |
| Environment | `DERAS_PRODUCER_IDEMPOTENCE` |

### `producer.linger_ms`

How long a batch waits to fill before it is sent, in milliseconds; 0 sends at once. While others of its partition are on their way, records less than half a millisecond apart share one a millisecond in any case.

| | |
|---|---|
| Accepts | a whole number |
| Default | `5` |
| With `low_latency` | `0` |
| With `high_throughput` | `20` |
| Environment | `DERAS_PRODUCER_LINGER_MS` |

### `producer.batch_max_bytes`

The most bytes of records in one batch, before compression. A stream with a smaller `max_message_bytes` lowers it.

| | |
|---|---|
| Accepts | a whole number |
| Default | `1048576` (1 MiB) |
| With `high_throughput` | `4194304` (4 MiB) |
| Environment | `DERAS_PRODUCER_BATCH_MAX_BYTES` |

### `producer.batch_max_records`

The most records in one batch.

| | |
|---|---|
| Accepts | a whole number |
| Default | `10000` |
| With `high_throughput` | `100000` |
| Environment | `DERAS_PRODUCER_BATCH_MAX_RECORDS` |

### `producer.compression`

How batches are compressed.

| | |
|---|---|
| Accepts | `none`, `lz4` or `zstd` |
| Default | `"lz4"` |
| With `low_latency` | `"none"` |
| Environment | `DERAS_PRODUCER_COMPRESSION` |

### `producer.buffer_max_bytes`

Bytes of records the producer holds until they are confirmed.

| | |
|---|---|
| Accepts | a whole number |
| Default | `33554432` (32 MiB) |
| With `high_throughput` | `134217728` (128 MiB) |
| Environment | `DERAS_PRODUCER_BUFFER_MAX_BYTES` |

### `producer.on_buffer_full`

What a publish does when that buffer is full.

| | |
|---|---|
| Accepts | `block` (wait up to `producer.max_block_ms`) or `error` (fail at once) |
| Default | `"block"` |
| Environment | `DERAS_PRODUCER_ON_BUFFER_FULL` |

### `producer.max_block_ms`

How long a publish waits for room in the buffer, in milliseconds.

| | |
|---|---|
| Accepts | a whole number |
| Default | `30000` (30 s) |
| Environment | `DERAS_PRODUCER_MAX_BLOCK_MS` |

### `producer.max_in_flight_batches`

Batches on their way per partition, at most 5 with idempotence.

| | |
|---|---|
| Accepts | a whole number |
| Default | `5` |
| Environment | `DERAS_PRODUCER_MAX_IN_FLIGHT_BATCHES` |

### `producer.delivery_timeout_ms`

How long a record may take to be confirmed, retries included, in milliseconds.

| | |
|---|---|
| Accepts | a whole number |
| Default | `120000` (120 s) |
| Environment | `DERAS_PRODUCER_DELIVERY_TIMEOUT_MS` |

### `producer.retry_backoff_min_ms`

The shortest delay before a failed batch is sent again, in milliseconds. It doubles with every failure, with jitter.

| | |
|---|---|
| Accepts | a whole number |
| Default | `100` |
| Environment | `DERAS_PRODUCER_RETRY_BACKOFF_MIN_MS` |

### `producer.retry_backoff_max_ms`

The longest delay before a failed batch is sent again, in milliseconds.

| | |
|---|---|
| Accepts | a whole number |
| Default | `5000` (5 s) |
| Environment | `DERAS_PRODUCER_RETRY_BACKOFF_MAX_MS` |

### `producer.partitioner`

Which partition a record goes to.

| | |
|---|---|
| Accepts | `key_hash` (one key, one partition; without a key, a batch each in turn) or `round_robin` |
| Default | `"key_hash"` |
| Environment | `DERAS_PRODUCER_PARTITIONER` |

## Consumer

### `consumer.max_in_flight`

Messages the server may send ahead of what the application read.

| | |
|---|---|
| Accepts | a whole number |
| Default | `100000` |
| Environment | `DERAS_CONSUMER_MAX_IN_FLIGHT` |

### `consumer.max_in_flight_bytes`

The same limit in bytes of batches as they travel, compressed.

| | |
|---|---|
| Accepts | a whole number |
| Default | `16777216` (16 MiB) |
| Environment | `DERAS_CONSUMER_MAX_IN_FLIGHT_BYTES` |

### `consumer.commit_interval_ms`

How often a member of a consumer group that runs a handler commits what the handler is done with, in milliseconds. After a crash the records of up to this long are handled again.

| | |
|---|---|
| Accepts | a whole number |
| Default | `1000` (1 s) |
| Environment | `DERAS_CONSUMER_COMMIT_INTERVAL_MS` |

### `consumer.shutdown_grace_ms`

How long the handlers of a member of a consumer group may still run once it stops, in milliseconds. The record of one that does not finish by then is handled again.

| | |
|---|---|
| Accepts | a whole number |
| Default | `30000` (30 s) |
| Environment | `DERAS_CONSUMER_SHUTDOWN_GRACE_MS` |

## Queue consumer

### `queue.concurrency`

Handlers that run at the same time in one consumer.

| | |
|---|---|
| Accepts | a whole number |
| Default | `8` |
| Environment | `DERAS_QUEUE_CONCURRENCY` |

### `queue.max_in_flight`

Messages the consumer holds at once: those being handled and those that wait for a free handler, so that it never waits for the network. Twice `queue.concurrency` if not set, times `queue.batch_messages` if that is.

| | |
|---|---|
| Accepts | a whole number |
| Default | none |
| Environment | `DERAS_QUEUE_MAX_IN_FLIGHT` |

### `queue.max_in_flight_bytes`

The same limit in bytes. The message that passes it still comes.

| | |
|---|---|
| Accepts | a whole number |
| Default | `16777216` (16 MiB) |
| Environment | `DERAS_QUEUE_MAX_IN_FLIGHT_BYTES` |

### `queue.batch_messages`

Messages that a handler of batches gets at most. `consume_batch` needs it, and nothing else uses it but `queue.max_in_flight`.

| | |
|---|---|
| Accepts | a whole number |
| Default | none |
| Environment | `DERAS_QUEUE_BATCH_MESSAGES` |

### `queue.batch_bytes`

The same limit in bytes. A larger message comes by itself.

| | |
|---|---|
| Accepts | a whole number |
| Default | `4194304` (4 MiB) |
| Environment | `DERAS_QUEUE_BATCH_BYTES` |

### `queue.batch_wait_ms`

How long messages wait for more to go with them while one handler of batches is at work and another one is free, in milliseconds. They go at once if there are enough for a batch, or if no handler is at work.

| | |
|---|---|
| Accepts | a whole number |
| Default | `10` |
| Environment | `DERAS_QUEUE_BATCH_WAIT_MS` |

### `queue.lock_ms`

How long a message stays locked for the consumer, in milliseconds. The subscription's `lock_min_ms` and `lock_max_ms` bound it.

| | |
|---|---|
| Accepts | a whole number |
| Default | `30000` (30 s) |
| Environment | `DERAS_QUEUE_LOCK_MS` |

### `queue.auto_touch`

Whether the consumer renews the locks of the messages it holds, so that slow work is not handed out twice.

| | |
|---|---|
| Accepts | `true` or `false` |
| Default | `true` |
| Environment | `DERAS_QUEUE_AUTO_TOUCH` |

### `queue.auto_touch_max_ms`

How long it does so for one message, in milliseconds, counted from when a handler got it. After that the lock runs out, and somebody else gets the message. One that waits this long for a handler goes back to the queue.

| | |
|---|---|
| Accepts | a whole number |
| Default | `900000` (900 s) |
| Environment | `DERAS_QUEUE_AUTO_TOUCH_MAX_MS` |

### `queue.ack`

Who settles a message.

| | |
|---|---|
| Accepts | `auto` (by what the handler returns) or `manual` (the handler settles it) |
| Default | `"auto"` |
| Environment | `DERAS_QUEUE_ACK` |

### `queue.on_decode_error`

What happens to a message whose value is not what the handler takes.

| | |
|---|---|
| Accepts | `reject` (to the dead-letter stream) or `retry` (again after a wait) |
| Default | `"reject"` |
| Environment | `DERAS_QUEUE_ON_DECODE_ERROR` |

### `queue.shutdown_grace_ms`

How long handlers may still run once the consumer stops, in milliseconds. What is not handled by then goes back to the queue.

| | |
|---|---|
| Accepts | a whole number |
| Default | `30000` (30 s) |
| Environment | `DERAS_QUEUE_SHUTDOWN_GRACE_MS` |
