+++
title = "Native protocol"
description = "The wire format of the native protocol: framing, every API and its versions, every message, and every error code."
weight = 3
+++

<!-- Generated from crates/deras-proto/src/api by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-proto protocol_reference`. Do not edit by hand. -->

Clients and nodes talk over TCP in the native protocol. This page is generated from the codecs in `deras-proto`, the only definition of the format, so it always matches the server. [ADR 0007](https://github.com/aprian1337/deras/blob/main/docs/adr/0007-native-protocol-v0.md) explains the choices behind it.

## Connection

Each side first sends an 8-byte preamble: the magic `DRSP`, the framing version, then three zero bytes. This build speaks framing version 0. A connection that does not start with the magic is closed at once, so a client on the wrong port fails fast. The first request must be `Hello`, which tells each side the APIs and versions the other speaks; for each API, a client uses the highest version both support.

## Frames

Every frame starts with a 24-byte header. All integers are little-endian.

| Bytes | Field | Meaning |
|---|---|---|
| 0..4 | `frame_len` | The whole frame in bytes, this header included. At most `max_frame_bytes` from `Hello`, 16 MiB by default. |
| 4 | `kind` | 1 request, 2 response, 3 push, 4 cancel. |
| 5 | `flags` | Bit 0 `no_reply`, requests only. Bit 1 `end`, responses only: the request is finished. Bits 2 to 7 are zero. |
| 6..8 | `header_len` | 24. A later framing version may append fields, which an older reader skips. |
| 8..10 | `api_key` | The API, from the table below. |
| 10..12 | `api_version` | The version of that API. |
| 12..16 | `request_id` | Chosen by the client; responses and pushes carry the ID of their request. |
| 16..20 | `meta_len` | The length of the message after the header, at most 1 MiB. |
| 20..24 | `deadline_ms` | Requests: the time budget in ms from receipt, 0 for the server's maximum. Other kinds: 0. |

The message, `meta`, follows the header. The rest of the frame, `data`, holds record batches exactly as the log stores them, back to back, each delimited by its own `batch_len`. A reader checks the header before it buffers the rest; a header that breaks a rule closes the connection, because the byte stream cannot be resynchronized. A cancel frame is its header alone, with no message and no data: it names the request to stop by its `request_id`.

## Encoding

- `u8`, `u16`, `u32`, `u64`, and `i64` are fixed-width little-endian.
- Lengths and counts are unsigned LEB128 varints, in their shortest form only.
- A `string` is a varint length, then UTF-8. `bytes` are the same without the UTF-8 rule.
- A `uid` is 16 bytes, little-endian.
- An `optional` value is a presence byte, 0 or 1, then the value if present.
- A `list` is a varint count, then each element.
- An enumeration is a `u8` that chooses the variant, then that variant's value if it has one.

The fields of a message come first, in the order listed below. Tagged fields end every message: a varint count, then for each field a varint tag, a varint length, and the value, in increasing tag order. A reader skips tags it does not know, so a field can be added without a new version. In every response, tag 0 is `retry_after_ms` (varint), for throttled errors, and tag 1 is `shard_hint` (`u16`), the shard that owns what the request named. Tags 0 to 15 are kept for fields every response may carry.

## APIs

Every API this build serves and its versions, as `Hello` announces them. Key 1, `Authenticate`, is reserved for authentication.

| Key | API | Versions | Messages |
|---:|---|---|---|
| 0 | [`Hello`](#hello) | 0 | Request, Response |
| 2 | [`Ping`](#ping) | 0 | Request, Response |
| 3 | [`Metadata`](#metadata) | 0 | Request, Response |
| 4 | [`CreateStream`](#createstream) | 0 | Request, Response |
| 5 | [`AlterStream`](#alterstream) | 0 | Request, Response |
| 6 | [`DeleteStream`](#deletestream) | 0 | Request, Response |
| 7 | [`DescribeStream`](#describestream) | 0 | Request, Response |
| 8 | [`Produce`](#produce) | 0 | Request, Response |
| 9 | [`Fetch`](#fetch) | 0 | Request, Response |
| 10 | [`Subscribe`](#subscribe) | 0 | Request, Response, Push |
| 11 | [`Credit`](#credit) | 0 | Request |
| 12 | [`InitProducerId`](#initproducerid) | 0 | Request, Response |

## Messages

Each message lists its fields in wire order. Every response starts with a `status`: an error code, 0 on success, and an optional message that says what happened and what to do. A response to a request the server could not decode, such as one for an API or version it does not serve or one with a field out of range, carries only the `status` and then the tagged fields, because the server cannot build that API's own response. Read the status first: when the code is not 0 and the API's own layout does not fit, the response has this short form.

### Hello

Request `HelloRequest`, version 0. The first request on every connection, after the preamble: who the client is and which API versions it speaks.

| Field | Encoding | Meaning |
|---|---|---|
| `client_software_name` | `string` | The client library, such as `deras-rust`. |
| `client_software_version` | `string` | The client library's version. |
| `client_id` | `string` | The client's ID in logs and quotas; may be empty. |
| `app_name` | `string` | The application, for operators; may be empty. |
| `apis` | list of [`ApiVersions`](#apiversions) | Every API the client speaks and its versions. |

Response `HelloResponse`, version 0. The server's answer to `Hello`: who it is, the APIs it serves, and the limits of the connection.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `server_version` | `string` | The server's version. |
| `cluster_id` | `uid` | The cluster the node belongs to. |
| `node_id` | `u64` | The node that answered. |
| `shard_id` | `u16` | The shard that owns the connection. |
| `apis` | list of [`ApiVersions`](#apiversions) | Every API the server serves and its versions. |
| `max_frame_bytes` | `u32` | The largest frame either side may send, header included. |
| `max_push_bytes` | `u32` | The largest push the server sends. |
| `max_in_flight` | `u32` | How many requests the client may have in flight. |
| `idle_timeout_ms` | `u32` | How long the server keeps a connection with no traffic. |
| `auth_mechanisms` | list of `string` | The authentication mechanisms offered; empty until M5. |

### Ping

Request `PingRequest`, version 0. Keeps an idle connection open and measures the round trip.

| Field | Encoding | Meaning |
|---|---|---|
| `echo` | `u64` | Any value; the response echoes it. |

Response `PingResponse`, version 0. The answer to `Ping`.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `echo` | `u64` | The request's `echo`, unchanged. |

### Metadata

Request `MetadataRequest`, version 0. Asks for the cluster's nodes and the named streams.

| Field | Encoding | Meaning |
|---|---|---|
| `streams` | list of `string` | The streams to describe, by name; empty for every stream. |
| `page_size` | `u32` | The most streams in one response; 0 lets the server choose. |
| `page_token` | optional `bytes` | The previous response's `next_page_token`, to read the next page. |

Response `MetadataResponse`, version 0. The cluster's nodes and the streams asked for.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `nodes` | list of [`NodeInfo`](#nodeinfo) | Every node. |
| `streams` | list of [`StreamMetadata`](#streammetadata) | The streams, one page. |
| `next_page_token` | optional `bytes` | Present when more streams follow; send it as `page_token`. |

### CreateStream

Request `CreateStreamRequest`, version 0. Creates a stream.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | The name, unique in the cluster. |
| `subjects` | list of `string` | The subject patterns it captures; at least one. |
| `partition_count` | `u32` | How many partitions; 0 takes the node's default. |
| `configs` | list of [`ConfigEntry`](#configentry) | Settings that differ from the defaults. |
| `request_token` | `uid` | Makes a retry safe: a second request with the same token gets the first one's answer. |

Response `CreateStreamResponse`, version 0. The stream as created.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `stream` | optional [`StreamDescription`](#streamdescription) | The new stream; `None` on error. |

### AlterStream

Request `AlterStreamRequest`, version 0. Changes a stream's configuration or partition count.

| Field | Encoding | Meaning |
|---|---|---|
| `stream_uid` | `uid` | The stream. |
| `expected_epoch` | `u64` | The epoch from `DescribeStream`; if the stream changed since, the request fails with `invalid_request`. |
| `configs` | list of [`ConfigChange`](#configchange) | The settings to change. |
| `partition_count` | optional `u32` | The new partition count, which can only grow; `None` keeps it. |
| `request_token` | `uid` | Makes a retry safe. |

Response `AlterStreamResponse`, version 0. The stream after the change.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `stream` | optional [`StreamDescription`](#streamdescription) | The changed stream; `None` on error. |

### DeleteStream

Request `DeleteStreamRequest`, version 0. Deletes a stream and its records.

| Field | Encoding | Meaning |
|---|---|---|
| `stream_uid` | `uid` | The stream. |
| `expected_epoch` | `u64` | The epoch from `DescribeStream`, as for `AlterStream`. |
| `request_token` | `uid` | Makes a retry safe. |

Response `DeleteStreamResponse`, version 0. The answer to `DeleteStream`.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |

### DescribeStream

Request `DescribeStreamRequest`, version 0. Asks for one stream.

| Field | Encoding | Meaning |
|---|---|---|
| `stream` | [`StreamRef`](#streamref) | The stream. |

Response `DescribeStreamResponse`, version 0. The stream asked for.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `stream` | optional [`StreamDescription`](#streamdescription) | The stream; `None` on error. |

### Produce

Request `ProduceRequest`, version 0. Appends batches. The batches travel in the frame's `data`.

| Field | Encoding | Meaning |
|---|---|---|
| `acks` | [`Acks`](#acks) | When to answer. |
| `partitions` | list of [`ProducePartition`](#producepartition) | The partitions written, each with its batches in `data`. |

Response `ProduceResponse`, version 0. The result of a produce, one entry per partition.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `partitions` | list of [`ProducePartitionResponse`](#producepartitionresponse) | One entry per partition of the request, in the same order. |

### Fetch

Request `FetchRequest`, version 0. Reads batches from partitions.

| Field | Encoding | Meaning |
|---|---|---|
| `max_bytes` | `u32` | The most bytes of batches in the response. |
| `max_wait_ms` | `u32` | How long to wait for `min_bytes` to arrive. |
| `min_bytes` | `u32` | Answer as soon as this many bytes are ready. |
| `filter` | optional `string` | A subject filter: one or more subject patterns, separated by commas, such as `orders.eu.*,orders.us.>`. Only records matching a pattern are returned. `None` returns every batch. |
| `partitions` | list of [`FetchPartition`](#fetchpartition) | The partitions to read. |

Response `FetchResponse`, version 0. Batches read, in the frame's `data`.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `partitions` | list of [`FetchPartitionResponse`](#fetchpartitionresponse) | One entry per partition of the request, in the same order. |

### Subscribe

Request `SubscribeRequest`, version 0. Starts a subscription to one partition. The server pushes batches as `SubscribePush` frames with this request's ID, and ends the subscription with a response that sets `end`.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `position` | [`Position`](#position) | Where to start. |
| `filter` | optional `string` | A subject filter, as in `Fetch`: subject patterns separated by commas. `None` pushes every batch. |
| `credit` | [`Credits`](#credits) | The first credits. |

Response `SubscribeResponse`, version 0. Accepts or ends a subscription. The first response, without `end`, gives where it starts; the last, with `end`, where it stopped.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `offset` | `u64` | The resolved start, or the offset after the last record pushed. |

Push `SubscribePush`, version 0. Batches pushed to a subscription, in the frame's `data`.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `batch_count` | `u32` | How many batches `data` holds. |
| `high_watermark` | `u64` | The offset after the last committed record. |

### Credit

Request `CreditRequest`, version 0. Grants a subscription more credits. Sent with `no_reply`.

| Field | Encoding | Meaning |
|---|---|---|
| `subscription` | `u32` | The request ID of the `Subscribe`. |
| `credit` | [`Credits`](#credits) | Credits to add. |

### InitProducerId

Request `InitProducerIdRequest`, version 0. Issues a producer ID, or bumps the epoch of one the client holds.

| Field | Encoding | Meaning |
|---|---|---|
| `producer_name` | optional `string` | A stable name, so the same producer gets the same ID back after a restart; `None` for a fresh ID each time. |
| `current` | optional [`ProducerIdentity`](#produceridentity) | The identity the client holds, to bump its epoch. |

Response `InitProducerIdResponse`, version 0. The producer's identity.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `producer` | optional [`ProducerIdentity`](#produceridentity) | The identity to write with; `None` on error. |

## Structures

The structures that messages contain, in the order they first appear.

### ApiVersions

The versions of one API that one side supports.

| Field | Encoding | Meaning |
|---|---|---|
| `key` | `u16` | The API. |
| `min` | `u16` | The oldest version supported. |
| `max` | `u16` | The newest version supported. |

### Status

An error code, then an optional message. Tag 0 carries `retry_after_ms` (varint) and tag 1 `shard_hint` (u16).

| Field | Encoding | Meaning |
|---|---|---|
| `code` | `u16` | 0 on success, or an error code. |
| `message` | optional `string` | What happened and what to do. |

### NodeInfo

One node and where to reach it.

| Field | Encoding | Meaning |
|---|---|---|
| `node_id` | `u64` | The node. |
| `host` | `string` | Host name or address for clients. |
| `port` | `u16` | The port that accepts connections for any shard. |
| `shard_ports` | list of `u16` | One port per shard, in shard order, for connecting straight to a shard; empty if the node has none. |

### StreamMetadata

One stream and its partitions.

| Field | Encoding | Meaning |
|---|---|---|
| `error_code` | `u16` | `NONE`, or why this stream is missing, such as `UNKNOWN_STREAM`. |
| `stream_uid` | `uid` | The stream. |
| `name` | `string` | Its name. |
| `epoch` | `u64` | Bumped on every change to the stream. |
| `subjects` | list of `string` | The subject patterns it captures. |
| `partitions` | list of [`PartitionMetadata`](#partitionmetadata) | Its partitions, in index order. |

### ConfigEntry

One configuration value to set.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | The setting, such as `retention_ms`. |
| `value` | `string` | Its value, as text. |

### StreamDescription

A stream, its configuration, and its partitions.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | Its name. |
| `stream_uid` | `uid` | The stream. |
| `epoch` | `u64` | Bumped on every change to the stream. |
| `subjects` | list of `string` | The subject patterns it captures. |
| `configs` | list of [`ConfigValue`](#configvalue) | Every setting in effect. |
| `partitions` | list of [`PartitionInfo`](#partitioninfo) | Its partitions, in index order. |

### ConfigChange

One configuration change.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | The setting. |
| `value` | optional `string` | The new value, or `None` to fall back to the node's default. |

### ProducePartition

The batches for one partition. They follow the message in the frame's `data`, partition by partition, in the order listed.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `batch_count` | `u32` | How many batches in `data` are for it. |

### ProducePartitionResponse

The result for one partition.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `error_code` | `u16` | `NONE`, or why its batches were not appended. |
| `error_message` | optional `string` | What went wrong, for an error. |
| `base_offset` | `u64` | The offset of the first record appended. |
| `log_append_time` | `i64` | The append time, in milliseconds since the Unix epoch, if the stream uses log append time; -1 otherwise. |
| `log_start_offset` | `u64` | The first offset the partition still keeps. |

### FetchPartition

One partition to read.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `position` | [`Position`](#position) | Where to start. |
| `partition_max_bytes` | `u32` | The most bytes of batches to return for it. |

### FetchPartitionResponse

The result for one partition. Its batches follow the message in the frame's `data`, partition by partition, in the order listed.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `error_code` | `u16` | `NONE`, or why nothing was read. |
| `high_watermark` | `u64` | The offset after the last committed record. |
| `log_start_offset` | `u64` | The first offset the partition still keeps. |
| `batch_count` | `u32` | How many batches in `data` are for it. |
| `next_offset` | `u64` | Where to read on. Past the last batch returned when `filter` left out what follows it, and past the damage with `data_damaged`. |

### Credits

How much more the server may push. A push may overshoot by up to one batch.

| Field | Encoding | Meaning |
|---|---|---|
| `records` | `u32` | Records. |
| `bytes` | `u64` | Bytes of batches. |

### ProducerIdentity

A producer's ID and epoch.

| Field | Encoding | Meaning |
|---|---|---|
| `id` | `u64`, at most 2^63 - 1 | The ID. |
| `epoch` | `u16`, at most 2^15 - 1 | The epoch. |

### PartitionMetadata

One partition and who leads it.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `index` | `u32` | Its index in the stream. |
| `hash_first` | `u64` | The first key hash it owns, in the 64-bit xxh3 space. |
| `hash_last` | `u64` | The last key hash it owns, inclusive. |
| `leader` | `u64` | The node that leads it. |
| `shard` | `u16` | The leader's shard that owns it. |

### ConfigValue

One configuration value in effect.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | The setting. |
| `value` | `string` | Its value, as text. |
| `source` | [`ConfigSource`](#configsource) | Where the value comes from. |

### PartitionInfo

One partition and its offsets.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `index` | `u32` | Its index in the stream. |
| `start_offset` | `u64` | The first offset still kept. |
| `end_offset` | `u64` | The offset the next record gets. |

## Enumerations

### StreamRef

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Uid` | `uid` | By ID. |
| 1 | `Name` | `string` | By name. |

### Acks

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `None` | nothing | Never; the request must set `no_reply`. |
| 1 | `Leader` | nothing | Once the leader has the batches in its log. |
| 2 | `Quorum` | nothing | Once a quorum of replicas has them. |

### Position

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Offset` | `u64` | At this offset. |
| 1 | `Timestamp` | `i64` | At the first record at or after this time, in ms since the Unix epoch. |
| 2 | `Earliest` | nothing | At the first record still kept. |
| 3 | `Latest` | nothing | After the last record. |

### ConfigSource

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Default` | nothing | The built-in default. |
| 1 | `Node` | nothing | The node's configuration file. |
| 2 | `Stream` | nothing | Set on the stream. |

## Error codes

Every response carries a code, and `Produce` and `Metadata` one per partition or stream. The class says what a client does: `retryable` retries after a backoff, `refresh_and_retry` refreshes metadata first, `throttled` waits for `retry_after_ms`, and `fatal` gives up. A code is never renumbered or reused, and a client treats a code it does not know as fatal.

| Code | Name | Class | Meaning |
|---:|---|---|---|
| 0 | `none` | success | Success. |
| 1 | `unknown_server_error` | `fatal` | A bug on the server; the message and the server log have details. |
| 2 | `malformed_frame` | `fatal` | A frame or message could not be decoded; the connection is closed. |
| 3 | `frame_too_large` | `fatal` | `frame_len` or `meta_len` is over the limit; the connection is closed. |
| 4 | `handshake_required` | `fatal` | A request came before `Hello`; the connection is closed. |
| 5 | `unsupported_api` | `fatal` | The server does not know this `api_key`. |
| 6 | `unsupported_version` | `fatal` | The server does not support this `api_version`. |
| 7 | `invalid_request` | `fatal` | A field is missing or out of range; the message names it. |
| 8 | `authentication_required` | `fatal` | Authenticate first (M5). |
| 9 | `authentication_failed` | `fatal` | Wrong or expired credentials (M5). |
| 10 | `not_authorized` | `fatal` | The principal may not do this (M5). |
| 11 | `deadline_exceeded` | `retryable` | The deadline passed before the work finished. |
| 12 | `cancelled` | `fatal` | The client cancelled the request. |
| 13 | `too_many_requests` | `throttled` | More in-flight requests than `max_in_flight`. |
| 14 | `server_busy` | `throttled` | Admission control refused the request before doing any work. |
| 15 | `quota_exceeded` | `throttled` | A namespace or principal quota is used up (M5). |
| 16 | `shutting_down` | `refresh_and_retry` | The node is stopping; reconnect, to another node from M4. |
| 20 | `unknown_stream` | `fatal` | No stream with this name or ID. |
| 21 | `stream_exists` | `fatal` | A stream with this name already exists. |
| 22 | `invalid_config` | `fatal` | A stream option is invalid; the message names the option and the fix. |
| 23 | `unknown_partition` | `refresh_and_retry` | No partition with this `partition_uid` on this node. |
| 24 | `not_leader` | `refresh_and_retry` | This node does not lead the partition (M4). |
| 25 | `wrong_shard` | `refresh_and_retry` | A subscription reached the wrong shard; `shard_hint` names the right one. |
| 26 | `invalid_subject` | `fatal` | A subject or pattern breaks the naming rules. |
| 27 | `subject_not_captured` | `fatal` | No stream in the namespace captures this subject, or the batch went to a stream that does not. |
| 28 | `subject_overlap` | `fatal` | Another stream already captures part of these subjects. |
| 29 | `corrupt_batch` | `retryable` | A CRC did not match; the batch was damaged in transit. |
| 30 | `invalid_batch` | `fatal` | The batch breaks a rule: wrong `partition_uid`, bad offsets, a missing subject, or an unknown reserved header. |
| 31 | `batch_too_large` | `fatal` | Larger than the stream's `max_message_bytes`. |
| 32 | `offset_out_of_range` | `fatal` | The requested offset is before the start or after the end of the log; the response gives both. |
| 33 | `storage_full` | `throttled` | The disk reached its limit; produce is refused until retention frees space. |
| 34 | `storage_error` | `retryable` | The partition hit an I/O error and is recovering. |
| 35 | `not_enough_replicas` | `retryable` | Fewer in-sync replicas than `acks=quorum` needs (M4). |
| 36 | `data_damaged` | `fatal` | The disk damaged the records at this offset and nothing can read them; read on from the `next_offset` of the response. Every other offset is served. |
| 40 | `out_of_order_sequence` | `fatal` | A sequence number gap; the producer must re-initialize. |
| 41 | `producer_fenced` | `fatal` | A newer instance with the same producer name took over. |
| 42 | `unknown_producer` | `fatal` | The producer ID expired or was never issued; call `InitProducerId` again. |
| 43 | `too_many_producers` | `throttled` | The partition, or the node's list of named producers, holds as many producers as it may, none idle long enough to drop; retry later. |
| 60 | `unknown_subscription` | `fatal` | `Credit` or `Cancel` named no live subscription. |
