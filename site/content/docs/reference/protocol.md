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

![A frame is a header, then meta, then data with record batches. The header has 24 bytes: frame_len at 0, kind at 4, flags at 5, header_len at 6, api_key at 8, api_version at 10, request_id at 12, meta_len at 16 and deadline_ms at 20.](@/diagrams/protocol-frame.svg)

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
| 13 | [`CreateSubscription`](#createsubscription) | 0 | Request, Response |
| 14 | [`AlterSubscription`](#altersubscription) | 0 | Request, Response |
| 15 | [`DeleteSubscription`](#deletesubscription) | 0 | Request, Response |
| 16 | [`DescribeSubscription`](#describesubscription) | 0 | Request, Response |
| 17 | [`ListSubscriptions`](#listsubscriptions) | 0 | Request, Response |
| 18 | [`Consume`](#consume) | 0 | Request, Response, Push |
| 19 | [`Settle`](#settle) | 0 | Request, Response |
| 20 | [`PurgeSubscription`](#purgesubscription) | 0 | Request, Response |
| 21 | [`JoinGroup`](#joingroup) | 0 | Request, Response, Push |
| 22 | [`GroupHeartbeat`](#groupheartbeat) | 0 | Request, Response |
| 23 | [`Commit`](#commit) | 0 | Request, Response |
| 24 | [`SeekSubscription`](#seeksubscription) | 0 | Request, Response |
| 25 | [`PurgeStream`](#purgestream) | 0 | Request, Response |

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
| `expect`, tag 0 | [`Expectation`](#expectation) | What has to be the last message there, for a request with one batch for one partition. |

Response `ProduceResponse`, version 0. The result of a produce, one entry per partition.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `partitions` | list of [`ProducePartitionResponse`](#producepartitionresponse) | One entry per partition of the request, in the same order. |
| `last_offset`, tag 16 | `u64` | With `wrong_last_offset`, the offset of the last message. It is left out if there is none. |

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
| `group` | optional [`GroupRead`](#groupread) | The consumer group to read for, by the member that has the partition. It starts at the group's committed offset and takes what the group's filter does, whatever `position` and `filter` say. |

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

### CreateSubscription

Request `CreateSubscriptionRequest`, version 0. Creates a subscription. A stream named after its stream with `.dlq` at the end is created with it for its dead letters, unless there is one or `dead_letter` is `false`.

| Field | Encoding | Meaning |
|---|---|---|
| `stream_uid` | `uid` | The stream. |
| `name` | `string` | The name, unique on the stream. |
| `mode` | [`SubscriptionMode`](#subscriptionmode) | Who may get which message. It never changes. |
| `filter` | optional `string` | A subject filter, as in `Fetch`; messages it leaves out are done for the subscription. |
| `start` | [`SubscriptionStart`](#subscriptionstart) | Where it begins. |
| `configs` | list of [`ConfigEntry`](#configentry) | Settings that differ from the defaults. |
| `request_token` | `uid` | Makes a retry safe: a second request with the same token gets the first one's answer. |

Response `CreateSubscriptionResponse`, version 0. The subscription as created.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `subscription` | optional [`SubscriptionDescription`](#subscriptiondescription) | The new subscription; `None` on error. |

### AlterSubscription

Request `AlterSubscriptionRequest`, version 0. Changes a subscription's configuration or filter.

| Field | Encoding | Meaning |
|---|---|---|
| `stream_uid` | `uid` | The stream. |
| `name` | `string` | The subscription. |
| `expected_epoch` | `u64` | The epoch from `DescribeSubscription`; if the subscription changed since, the request fails with `invalid_request`. |
| `configs` | list of [`ConfigChange`](#configchange) | The settings to change. |
| `filter` | optional `string` | The new filter, empty for none; `None` keeps the old one. It applies to messages the subscription has not looked at yet. |
| `request_token` | `uid` | Makes a retry safe. |

Response `AlterSubscriptionResponse`, version 0. The subscription after the change.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `subscription` | optional [`SubscriptionDescription`](#subscriptiondescription) | The changed subscription; `None` on error. |

### DeleteSubscription

Request `DeleteSubscriptionRequest`, version 0. Deletes a subscription and what it knows of its messages. The stream keeps the messages, and its consumers are detached.

| Field | Encoding | Meaning |
|---|---|---|
| `stream_uid` | `uid` | The stream. |
| `name` | `string` | The subscription. |
| `request_token` | `uid` | Makes a retry safe. |

Response `DeleteSubscriptionResponse`, version 0. The answer to `DeleteSubscription`.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |

### DescribeSubscription

Request `DescribeSubscriptionRequest`, version 0. Asks for one subscription.

| Field | Encoding | Meaning |
|---|---|---|
| `stream` | [`StreamRef`](#streamref) | The stream. |
| `name` | `string` | The subscription. |

Response `DescribeSubscriptionResponse`, version 0. The subscription asked for.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `subscription` | optional [`SubscriptionDescription`](#subscriptiondescription) | The subscription; `None` on error. |
| `troubles`, tag 16 | list of [`SubscriptionTrouble`](#subscriptiontrouble) | The partitions where something is wrong, in index order. It is left out if there are none. |

### ListSubscriptions

Request `ListSubscriptionsRequest`, version 0. Asks for a stream's subscriptions.

| Field | Encoding | Meaning |
|---|---|---|
| `stream` | [`StreamRef`](#streamref) | The stream. |

Response `ListSubscriptionsResponse`, version 0. The stream's subscriptions, the oldest first.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `subscriptions` | list of [`SubscriptionSummary`](#subscriptionsummary) | The subscriptions. |

### Consume

Request `ConsumeRequest`, version 0. Attaches a consumer to one partition of a subscription. The server hands it messages as `ConsumePush` frames with this request's ID, and ends it with a response that sets `end`. A cancel detaches the consumer and gives back what it holds; a connection that breaks leaves that locked, and it can still be settled.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `subscription_uid` | `uid` | The subscription. |
| `capacity` | [`Credits`](#credits) | How much the consumer holds from this partition at once: messages handed to it and not settled. The message that passes `bytes` is still handed out. |
| `lock_ms` | `u32` | How long each message stays locked, between the subscription's `lock_min_ms` and `lock_max_ms`. |
| `member`, tag 0 | `u64` | A number that the consumer drew for all of its partitions. The server orders the consumers of a partition by it, and says with each push which one this is. |

Response `ConsumeResponse`, version 0. Accepts or ends a consumer. The first response, without `end`, attaches it; the last, with `end`, says why it is detached.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |

Push `ConsumePush`, version 0. Messages handed to a consumer, in batches in the frame's `data`. A push without batches only says how many messages are ready.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `batch_count` | `u32` | How many batches `data` holds, with exactly the messages listed. |
| `lock_ms` | `u32` | How long they are locked from here on. |
| `ready` | `u32` | How many more messages were ready and went to nobody. |
| `deliveries` | list of [`Delivery`](#delivery) | The messages, by offset. |
| `place`, tag 0 | [`ConsumerPlace`](#consumerplace) | Where the consumer stands among those of the partition, if it attached with a `member`. All partitions that have the same consumers say the same, so each consumer can tell which partitions the others look after. |

### Settle

Request `SettleRequest`, version 0. Says how the work on messages went, on whichever connection, and changes a consumer's capacity. With `no_reply` nothing says whether a settlement counted.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `subscription_uid` | `uid` | The subscription. |
| `settlements` | list of [`Settlement`](#settlement) | The settlements, applied in order. |
| `capacity` | optional [`ConsumerCapacity`](#consumercapacity) | The new capacity of a consumer of this partition, if it changes. |

Response `SettleResponse`, version 0. Which settlements counted: all but those listed. An ack that counted means that nobody gets the message again.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `lost` | list of [`OffsetRange`](#offsetrange) | Messages that were settled before, or went to somebody else after their lock ran out. The status is `lock_lost` if there are any. |

### PurgeSubscription

Request `PurgeSubscriptionRequest`, version 0. Drops messages of a subscription on one partition, whether they wait or are out with a consumer. They stay in the stream.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `subscription_uid` | `uid` | The subscription. |
| `to` | [`SubscriptionStart`](#subscriptionstart) | The first message it keeps, as for a new subscription. |

Response `PurgeSubscriptionResponse`, version 0. The messages are dropped, and stay so after a crash.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `purged` | `u64` | How many messages were dropped. |

### JoinGroup

Request `JoinGroupRequest`, version 0. Joins a consumer group. The stream's first partition coordinates its groups, so the request goes to the shard of that one. The server pushes the member's partitions as `JoinGroupPush` frames with this request's ID whenever they change, and ends the request with a response that sets `end`.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The stream's first partition. |
| `subscription_uid` | `uid` | The group. |
| `member_id` | `uid` | The member: 16 random bytes that it keeps while it runs. |
| `instance_id` | optional `string` | A name that stays the same when the member is started again. The new one takes the place and the partitions of the old one. |
| `holds` | list of [`OwnedPartition`](#ownedpartition) | The partitions it has from before it lost its connection. |

Response `JoinGroupResponse`, version 0. Takes in a member, or ends its request. The first response, without `end`, is followed by its partitions; the last, with `end`, says why it is out.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `session_timeout_ms` | `u32` | How long the member may be silent before it is out. |

Push `JoinGroupPush`, version 0. The partitions a member has from now on. It gives up the others and says so with a `GroupHeartbeat`.

| Field | Encoding | Meaning |
|---|---|---|
| `assignment` | `u64` | The number of this assignment, which goes up with each change. |
| `partitions` | list of [`OwnedPartition`](#ownedpartition) | The partitions, by index. |

### GroupHeartbeat

Request `GroupHeartbeatRequest`, version 0. Says that a member is there, and what it holds: every third of the session timeout, and at once when it gave up a partition.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The stream's first partition. |
| `subscription_uid` | `uid` | The group. |
| `member_id` | `uid` | The member. |
| `assignment` | `u64` | The newest assignment it saw, or 0. |
| `holds` | list of [`OwnedPartition`](#ownedpartition) | The partitions it has not given up. |
| `leaves` | `bool` | Whether it is about to go. |

Response `GroupHeartbeatResponse`, version 0. The answer to `GroupHeartbeat`.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |

### Commit

Request `CommitRequest`, version 0. Commits how far a consumer group got on one partition.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `subscription_uid` | `uid` | The group. |
| `epoch` | `u64` | The epoch the member has the partition with. |
| `offset` | `u64` | The offset to read next: the one after the last record that is done. |

Response `CommitResponse`, version 0. The offset is committed, and stays so after a crash.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `offset` | `u64` | The offset committed now: a higher one than asked for, if that was committed before. |

### SeekSubscription

Request `SeekSubscriptionRequest`, version 0. Has a consumer group read on from another point of one partition, which no member may be reading.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `subscription_uid` | `uid` | The group. |
| `to` | [`Position`](#position) | Where to go on. |
| `dry_run` | `bool` | Whether to only answer with where that is. |

Response `SeekSubscriptionResponse`, version 0. The group reads on from there.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `before` | `u64` | The offset it would have read next. |
| `offset` | `u64` | The offset it reads next, or would with `dry_run`. |

### PurgeStream

Request `PurgeStreamRequest`, version 0. Removes messages of one partition for good, whether they were read or not. Subscriptions go on after them.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `to` | [`Position`](#position) | Everything before this goes. |
| `filter` | optional `string` | A subject pattern: only messages it matches go. |

Response `PurgeStreamResponse`, version 0. The messages are gone, and stay so after a crash.

| Field | Encoding | Meaning |
|---|---|---|
| `status` | [`Status`](#status) | Success, or the error and its hints. |
| `log_start_offset` | `u64` | The first offset the partition still keeps. |
| `before` | `u64` | The offset before which messages went. |
| `purged` | optional `u64` | How many went, if the partition counts its messages. |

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

### Expectation

What a batch expects of the partition it goes to. If it is not so, nothing is appended, and the partition's error is `wrong_last_offset`.

| Field | Encoding | Meaning |
|---|---|---|
| `of` | [`ExpectOf`](#expectof) | Whose last message counts. |
| `last_offset` | optional `u64` | Its offset, or `None` if there is to be none. |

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

### GroupRead

The consumer group a `Subscribe` reads for.

| Field | Encoding | Meaning |
|---|---|---|
| `subscription_uid` | `uid` | The group. |
| `epoch` | `u64` | The epoch the member has the partition with. |

### ProducerIdentity

A producer's ID and epoch.

| Field | Encoding | Meaning |
|---|---|---|
| `id` | `u64`, at most 2^63 - 1 | The ID. |
| `epoch` | `u16`, at most 2^15 - 1 | The epoch. |

### SubscriptionDescription

A subscription, its configuration, and where it stands.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | Its name. |
| `subscription_uid` | `uid` | The subscription. |
| `stream_uid` | `uid` | Its stream. |
| `epoch` | `u64` | Bumped on every change to the subscription. |
| `mode` | [`SubscriptionMode`](#subscriptionmode) | Who may get which message. |
| `filter` | optional `string` | The subject patterns it takes, separated by commas; `None` for all. |
| `start` | [`SubscriptionStart`](#subscriptionstart) | Where it began. |
| `configs` | list of [`ConfigValue`](#configvalue) | Every setting in effect. |
| `partitions` | list of [`SubscriptionPartition`](#subscriptionpartition) | Where it stands on each partition, in index order. |
| `members` | list of [`GroupMember`](#groupmember) | The members of a consumer group, in the order they joined. |

### SubscriptionTrouble

What keeps a subscription from its messages on one partition.

| Field | Encoding | Meaning |
|---|---|---|
| `index` | `u32` | The partition's index in the stream. |
| `dead_letter_error` | optional `u16` | Why the dead-letter stream does not take all dead letters. |
| `refused` | `u64` | Dead letters that it refused by themselves. Each is tried again every minute, and holds back no other. |
| `rests_until_ms` | `i64` | When messages are handed out again after too many deliveries failed, in ms since the Unix epoch; 0 if they are. |

### SubscriptionSummary

A subscription in a list.

| Field | Encoding | Meaning |
|---|---|---|
| `name` | `string` | Its name. |
| `subscription_uid` | `uid` | The subscription. |
| `epoch` | `u64` | Bumped on every change to the subscription. |
| `mode` | [`SubscriptionMode`](#subscriptionmode) | Who may get which message. |
| `backlog` | `u64` | Messages that are not done, on all partitions. |
| `in_flight` | `u64` | Messages out with consumers. |
| `consumers` | `u32` | Consumers attached, counted once for each partition. |

### Delivery

Messages of one batch that were handed out together.

| Field | Encoding | Meaning |
|---|---|---|
| `base_offset` | `u64` | The first one's offset. |
| `count` | `u32` | How many follow each other from there. |
| `attempt` | `u32` | The number of this attempt on each, which settles them. |
| `deliveries` | `u32` | How many of the attempts count towards `max_deliveries`, this one included. |

### ConsumerPlace

Where a consumer stands among those of a partition that attached with a `member`.

| Field | Encoding | Meaning |
|---|---|---|
| `consumers` | `u32` | How many there are. |
| `place` | `u32` | How many of them have a smaller `member`. |

### Settlement

How the work on messages of one attempt went.

| Field | Encoding | Meaning |
|---|---|---|
| `base_offset` | `u64` | The first one's offset. |
| `count` | `u32` | How many follow each other from there; at least one. |
| `attempt` | `u32` | The attempt they were handed out with. |
| `verdict` | [`Verdict`](#verdict) | How it went. |

### ConsumerCapacity

A consumer's new capacity.

| Field | Encoding | Meaning |
|---|---|---|
| `consumer` | `u32` | The request ID of its `Consume` on this connection. |
| `capacity` | [`Credits`](#credits) | How much it holds at once from here on. |

### OffsetRange

Messages next to each other.

| Field | Encoding | Meaning |
|---|---|---|
| `base_offset` | `u64` | The first one's offset. |
| `count` | `u32` | How many follow each other from there. |

### OwnedPartition

A partition that a member of a consumer group has.

| Field | Encoding | Meaning |
|---|---|---|
| `index` | `u32` | Its index in the stream. |
| `epoch` | `u64` | The epoch the member has it with. Whoever gets it next has a higher one, and then this one counts no more. |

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

### SubscriptionPartition

Where a subscription stands on one partition.

| Field | Encoding | Meaning |
|---|---|---|
| `partition_uid` | `uid` | The partition. |
| `index` | `u32` | Its index in the stream. |
| `oldest_offset` | `u64` | The oldest message that is not done; every one before it is. For a consumer group, its committed offset. |
| `backlog` | `u64` | Messages that are not done, those it has not looked at included. |
| `in_flight` | `u64` | Messages out with consumers. |
| `waiting` | `u64` | Messages that wait for a time: delayed, or after a failed delivery. |
| `dying` | `u64` | Messages on their way to the dead-letter stream. |
| `consumers` | `u32` | Consumers attached. |

### GroupMember

A member of a consumer group.

| Field | Encoding | Meaning |
|---|---|---|
| `member_id` | `uid` | The ID it made up when it started. |
| `instance_id` | optional `string` | What it calls itself through every restart, if it has a name. |
| `partitions` | list of `u32` | The indexes of the partitions it has. |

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

### SubscriptionMode

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Shared` | nothing | Any consumer gets any message. |
| 1 | `KeyShared` | nothing | Messages with the same key go out in order, to one consumer at a time. |
| 2 | `Failover` | nothing | Each partition goes out in order to one consumer; the others stand by. |
| 3 | `Exclusive` | nothing | As `Failover`, but a second consumer is refused. |
| 4 | `Group` | nothing | A consumer group: each partition belongs to one member, and has a committed offset. |

### SubscriptionStart

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Earliest` | nothing | With the oldest message still kept. |
| 1 | `Latest` | nothing | With the next message published. |
| 2 | `Timestamp` | `i64` | With the first message at or after this time, in ms since the Unix epoch. |

### ExpectOf

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Partition` | nothing | The last message of the partition. |
| 1 | `Subject` | nothing | The last one with the subject of the batch, whose records all have the same. The stream needs `subject_index`, or a rule in `subject_limits` for the subject. |

### Verdict

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Ack` | nothing | The work is done. |
| 1 | `AckThrough` | nothing | The work is done, and so is everything before on the partition that is out with the same consumer. Only with the modes `Failover` and `Exclusive`. |
| 2 | `Nack` | optional `u64` | It failed: deliver again after this many ms, or after the subscription's `retry`. |
| 3 | `Release` | nothing | It was not begun: deliver again at once, and do not count this delivery. |
| 4 | `Reject` | optional `string` | It can never succeed: to the dead-letter stream, with this reason, of which the first 256 bytes are kept. |
| 5 | `Touch` | optional `u32` | It goes on: lock it for this many ms from now, or for as long as before. |

### ConfigSource

| Value | Variant | Then | Meaning |
|---:|---|---|---|
| 0 | `Default` | nothing | The built-in default. |
| 1 | `Node` | nothing | The node's configuration file. |
| 2 | `Stream` | nothing | Set on the stream. |
| 3 | `Subscription` | nothing | Set on the subscription. |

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
| 37 | `stream_full` | `throttled` | The stream keeps no more than this, and nothing it holds may make way; retry when messages are done. |
| 38 | `wrong_last_offset` | `fatal` | Another message came since the one the publish expects to be the last; the response gives the offset of the last one. |
| 39 | `too_many_subjects` | `fatal` | The partition knows as many subjects as it can, and the batch has another one. |
| 40 | `out_of_order_sequence` | `fatal` | A sequence number gap; the producer must re-initialize. |
| 41 | `producer_fenced` | `fatal` | A newer instance with the same producer name took over. |
| 42 | `unknown_producer` | `fatal` | The producer ID expired or was never issued; call `InitProducerId` again. |
| 43 | `too_many_producers` | `throttled` | The partition, or the node's list of named producers, holds as many producers as it may, none idle long enough to drop; retry later. |
| 60 | `unknown_subscription` | `fatal` | The stream has no such subscription, or `Credit` or `Cancel` named none that is open. |
| 61 | `subscription_exists` | `fatal` | The stream has a subscription with this name. |
| 62 | `subscription_in_use` | `retryable` | The subscription is exclusive and has its consumer; retry when that one has left. |
| 63 | `too_many_consumers` | `throttled` | The subscription has as many consumers as its `max_consumers` allows; retry later. |
| 64 | `lock_lost` | `fatal` | The message was settled already, or somebody else got it since: this delivery no longer counts. |
| 65 | `member_fenced` | `fatal` | Another member of the consumer group has the partition now, or a newer one with the same instance ID took this member's place. |
| 66 | `unknown_member` | `fatal` | The consumer group does not know the member, or not any more; it has to join again. |
