# 0007. Native protocol v0

- Status: Accepted
- Date: 2026-12-06
- Issue: #76

## Context

The server, the `deras` SDK, and the CLI talk to each other over the native protocol (PLAN 5.9). M1 ships it over TCP. It is v0: it may change until it freezes as v1 at the end of the stability track (PLAN 12), but from 0.0.2 every change needs upgrade notes. This ADR fixes the framing, the handshake, flow control, the error model, and the M1 APIs before the codec (#87) and the server (#88) are written.

Requirements:

- **Zero copy for batches (PLAN 5.4).** The server sends stored batches to consumers without decoding or copying them, using `IORING_OP_SEND_ZC` where the kernel supports it. The format of a batch is fixed by ADR 0006.
- **Shard-aware clients (PLAN 5.2).** Each shard has its own listener and per-shard port. Clients connect straight to the shard that owns a partition.
- **Multiplexing.** One connection carries many requests at once, plus pushed batches for subscriptions.
- **Credit-based consumption (PLAN 5.9, 5.17).** The server pushes only what a consumer has granted, which gives push latency with pull backpressure. In M2 the same credits drive share groups.
- **Errors (PLAN 16.3).** Stable numeric codes with a class (`retryable`, `refresh_and_retry`, `throttled`, `fatal`) that the SDK acts on, shared with the HTTP API's problem details in M3.
- **Evolution (PLAN 16.4).** Versions per API, negotiated at connect time. Unknown fields are skipped, so a newer client works with an older server.
- **Hostile clients (PLAN 5.10).** Every length is checked against a limit before anything is buffered. Handshake, idle, and in-flight limits apply.
- **Hand-written codecs (PLAN 6.1).** Messages are encoded by hand over `bytes`, not through protobuf or gRPC, to avoid allocation and copying on the hot path.

Facts this decision relies on:

- Kafka's protocol (KIP-482) adds optional "tagged fields" to a message: a list of (tag, length, bytes) entries after the fixed fields. A reader skips tags it does not know, so a field can be added without a new API version.
- Pulsar frames every command as a small encoded header followed by the raw payload, so the broker forwards payloads without parsing them.
- AMQP 1.0 link credit, RSocket `REQUEST_N`, and Pulsar flow permits all let a consumer grant the sender a number of messages. Credits counted only in messages let a few large messages exhaust a consumer's memory; credits counted only in bytes make it hard to bound in-flight work for small messages.
- HTTP/2 multiplexes streams on one TCP connection, but a large frame still delays every frame queued behind it. Bounding frame size bounds that delay.

## Decision

All integers in frame headers are **little-endian**, as in the Deras structures of ADR 0006. Batches inside frames keep the ADR 0006 layout unchanged.

### Connection

```
client                                      server
  │── TCP connect (TLS from M5) ──────────────▶│
  │── preamble "DRSP" 0x00 0 0 0 ─────────────▶│
  │◀──────────────── preamble "DRSP" 0x00 0 0 0│
  │── Hello (request) ────────────────────────▶│
  │◀────────────────────────── Hello (response)│
  │══ requests, responses, pushes, any order ══│
```

- The **preamble** is 8 bytes: the magic `DRSP`, the framing version (0), and three zero bytes. Each side sends it first. A server that does not support the client's framing version sends its own preamble and closes the connection, so the client learns what the server speaks. A connection that does not start with the magic is closed at once, so a stray HTTP or TLS client fails fast.
- The first request must be `Hello`. Any other request before it fails with `handshake_required` and closes the connection. The server closes a connection that has not completed `Hello` within the handshake timeout (PLAN 5.10, default 10 s).
- A connection belongs to the shard that accepted it. A client may open more than one connection to a shard.
- From M5, TLS wraps the connection before the preamble, with the ALPN protocol ID `deras/0`. QUIC in M5 carries the same frames on one bidirectional stream per connection, so nothing above the framing changes.

### Frames

```
Frame header (24 bytes, little-endian)
offset  size  field
     0     4  frame_len     whole frame in bytes, this header included
     4     1  kind          1 request, 2 response, 3 push, 4 cancel
     5     1  flags         bit 0 no_reply, bit 1 end; bits 2-7 zero
     6     2  header_len    24
     8     2  api_key
    10     2  api_version
    12     4  request_id
    16     4  meta_len      length of the encoded message that follows
    20     4  deadline_ms   requests: time budget in ms from receipt; other kinds: 0

Then:
  meta   meta_len bytes   the API's request, response, or push message
  data   the rest         raw record batches (ADR 0006), back to back, or empty
```

- **Two sections.** `meta` is the encoded message. `data` holds record batches exactly as they are stored, each delimited by its own `batch_len`. The server reads a produced batch into an aligned buffer and writes it to disk from there. It sends stored batches to consumers straight from the segment cache, after a frame header and a short `meta` built in a separate buffer.
- **Limits.**
  - `meta_len` is at most 1 MiB.
  - `frame_len` is at most `max_frame_bytes`, which the server announces in `Hello` (default 16 MiB, raised automatically to fit the largest `max_message_bytes` of any stream plus 64 KiB).
  - A reader checks `frame_len`, `header_len`, and `meta_len` before it buffers the rest. A violation fails with `malformed_frame` or `frame_too_large` and closes the connection, because the byte stream cannot be resynchronized.
- **`header_len`** lets a later framing version append header fields. A reader skips header bytes past the ones it knows.
- **`request_id`** is chosen by the client and must be unique among its in-flight requests on the connection. Responses and pushes carry the `request_id` of the request they belong to.
- **`deadline_ms`** carries the request's remaining time budget, relative so that clock skew does not matter (PLAN 16.3). The server clamps it to its own maximum (default 5 min) and treats 0 as that maximum. Work whose deadline has passed is dropped and answered with `deadline_exceeded`. For `Subscribe`, the deadline covers only the first response.

### Kinds and multiplexing

- **Request:** client to server. With `no_reply`, the server sends no response, even for an error, and counts the error in its metrics. Only `Produce` with `acks=none` and `Credit` may set `no_reply`. A `no_reply` request is never in flight, so its `request_id` may be 0.
- **Response:** server to client. Responses to different requests come in any order. A response with `end` closes its request; a unary response always has `end`.
- **Push:** server to client, for a subscription. A push carries the `request_id` of its `Subscribe`. The subscription ends with a final response with `end`, carrying the reason: an error, `cancelled`, or the subscription's end position.
- **Cancel:** client to server, with the `request_id` to cancel. The server stops the work and answers with a final response, `cancelled`, unless the request had already finished.
- Frames of one request stay in order. Frames of different requests interleave at frame boundaries. A push frame holds at most `max_push_bytes` (default 1 MiB) or a single batch if that batch is larger, so a small response never waits behind much more than 1 MiB.
- The server announces `max_in_flight` (default 256 requests per connection). A live subscription counts as one in-flight request. Requests past the limit fail with `too_many_requests`.
- `Ping` keeps an idle connection open and measures round trips. The server closes a connection idle for longer than the idle timeout (default 5 min). An active subscription keeps its connection alive even when it has no credits.

### Message encoding

`meta` is encoded by hand-written codecs in `deras-proto`, one per message and version.

- Fixed fields come first, in the order the API version defines.
- `u8`, `u16`, `u32`, `u64`, and `i64` are fixed-width little-endian. Lengths and counts are unsigned LEB128 varints. Strings are a varint length followed by UTF-8 bytes. IDs such as `stream_uid` and `partition_uid` are 16 raw bytes. An optional field is a presence byte (0 or 1) followed by the value.
- **Tagged fields** end every message: a varint count, then for each field a varint tag, a varint length, and the value. Tags appear in increasing order. A reader skips tags it does not know. New optional fields are added as tags without a version bump; a change in meaning, a removed field, or a new required field needs a new `api_version`.
- Every message has a fuzz target and a round-trip property test. The protocol specification for other languages (M5) is generated from the same definitions, so the code and the document cannot drift.

### Handshake (`Hello`)

Request:

- `client_software_name`, `client_software_version` (for example `deras-rust`, `0.0.2`)
- `client_id`, `app_name` (PLAN 5.17)
- `apis`: for each API the client knows, its key and the lowest and highest version it supports

Response:

- `server_version`, `cluster_id`, `node_id`, `shard_id`
- `apis`: the same list from the server's side
- limits: `max_frame_bytes`, `max_push_bytes`, `max_in_flight`, `idle_timeout_ms`
- `auth_mechanisms`: empty in M1

For each request, the client uses the highest version both sides support and writes it in `api_version`. A request for an API or a version the server does not support fails with `unsupported_api` or `unsupported_version`, and the connection stays open.

**Authentication** plugs in at M5 as the `Authenticate` API (key 1): the client picks a mechanism from `auth_mechanisms` and exchanges messages with the server until it succeeds or fails, in the manner of SASL. Once a server requires authentication, only `Hello`, `Authenticate`, and `Ping` are accepted before it succeeds; other requests fail with `authentication_required`. In M1 there is no authentication: `deras dev` binds to localhost (PLAN 5.10), and the M1 docs say a node must not be exposed to an untrusted network.

### Batches on the wire

- **Produce.** The SDK builds each batch in the ADR 0006 layout, with `partition_uid` set to the target partition, and `base_offset`, `term`, and `prev_link` set to 0. The server checks `header_crc` and `body_crc`, checks that `partition_uid` matches the partition named in `meta`, and decodes the records once to validate them: the record count, offset deltas, timestamps, subjects, and reserved headers. It never re-encodes a produced batch. It then writes `base_offset`, `term`, and `prev_link`, and recomputes `header_crc`. The body and `body_crc` are not touched.
- **Consume.** Stored batches are sent unchanged. The client checks both CRCs and `partition_uid`. It does not check the hash chain, because a subject filter may drop batches.
- **Subjects.** Each record carries its subject in the reserved record header `__deras.subject`. The SDK sets it from the subject the application publishes to. This adds the subject to the reserved headers of ADR 0006. It does not set flag bit 0, so a Kafka client sees it as an ordinary header and the gateway does not need to re-encode for it. The server rejects a batch with a record that has no subject, a subject the partition's stream does not capture (`subject_not_captured`), or a `__deras.` header that Deras does not define (`invalid_batch`). The naming rules for subjects and patterns are defined once, in `deras_proto::subject`, and shared by the SDK, the CLI, and the server.
- **Subject filters.** A subscription or fetch with a filter is evaluated on the server. The server decodes each batch and checks its subjects:
  - a batch whose records all match is sent unchanged;
  - a batch with no matching record is skipped;
  - a batch with some matching records is re-encoded with only those records, with a new `body_crc` and `header_crc`.

  Offsets in a re-encoded batch keep their original values, with gaps, as in a compacted Kafka batch. Reads without a filter never decode a batch.

### Flow control for consumption

- A credit is a pair of counters: **records** and **bytes**. A consumer grants both in `Subscribe` and adds to them with `Credit` requests, which carry the subscription's `request_id` and set `no_reply`. Grants add up.
- The server pushes the next batch only while both counters are above zero, and subtracts the batch's `record_count` and size after sending it. Batches are never split, so a counter may go below zero by at most one batch. The consumer must grant enough to bring both counters back above zero before the next push.
- At zero credit the server stops pushing and keeps the subscription open. It holds only the read position, not any buffered data, so a slow consumer costs the server no memory.
- The SDK grants credits as its handlers finish and its buffer drains, bounded by `max_in_flight`, `max_in_flight_bytes`, and the process-wide `max_in_flight_total` (PLAN 5.17). In M2 the server caps credits per subscription and per consumer.
- `Fetch` is the pull alternative: one response per request, at most `max_bytes`, waiting up to `max_wait_ms` for data (long poll). It suits tools and one-off reads; the SDK consumer uses `Subscribe`.

### Shard routing

- `Metadata` returns, for each node, its host, the shared port, and the port of each shard, and for each partition its `partition_uid`, `partition_index`, key-hash range (PLAN 5.20), leader node, shard, and the stream's metadata epoch.
- A client sends a partition's requests on a connection to that partition's shard. Requests name partitions by `partition_uid`, so a request meant for a deleted and re-created stream fails with `unknown_partition` instead of reaching the new stream.
- A unary request (`Produce`, `Fetch`, `InitProducerId`, admin APIs) that lands on the wrong shard is forwarded once over the shard rings (PLAN 5.2) and answered normally. The response carries a `shard_hint` tagged field with the right shard, so the client moves its traffic without a metadata refresh.
- `Subscribe` on the wrong shard fails with `wrong_shard` and the same hint, because forwarding a long-lived push stream would add a copy and a hop to every batch.
- A partition this node does not lead fails with `not_leader` (M4). In M1 every partition is on the one node.

### Error model

Every response `meta` starts with `error_code` (`u16`) and an optional `error_message`. `Produce` and `Metadata` also carry an error per partition or stream. A `throttled` error carries `retry_after_ms` as a tagged field. Messages say what happened and what to do, and never contain secrets or payload data (PLAN 16.3).

The classes, from PLAN 16.3:

- `retryable`: retry the same request after backoff.
- `refresh_and_retry`: refresh metadata, then retry.
- `throttled`: retry after `retry_after_ms`.
- `fatal`: retrying does not help.

Codes are grouped by range: 1-19 connection and request, 20-39 streams, partitions, and batches, 40-59 producers, 60-79 consumption. The numbers are permanent: a code is never renumbered or reused, and the HTTP API in M3 carries the same number in its problem details.

| Code | Name | Class | Meaning |
|---:|---|---|---|
| 0 | `none` | - | Success |
| 1 | `unknown_server_error` | fatal | A bug on the server; the message and the server log have details |
| 2 | `malformed_frame` | fatal | A frame or message could not be decoded; the connection is closed |
| 3 | `frame_too_large` | fatal | `frame_len` or `meta_len` is over the limit; the connection is closed |
| 4 | `handshake_required` | fatal | A request came before `Hello`; the connection is closed |
| 5 | `unsupported_api` | fatal | The server does not know this `api_key` |
| 6 | `unsupported_version` | fatal | The server does not support this `api_version` |
| 7 | `invalid_request` | fatal | A field is missing or out of range; the message names it |
| 8 | `authentication_required` | fatal | Authenticate first (M5) |
| 9 | `authentication_failed` | fatal | Wrong or expired credentials (M5) |
| 10 | `not_authorized` | fatal | The principal may not do this (M5) |
| 11 | `deadline_exceeded` | retryable | The deadline passed before the work finished |
| 12 | `cancelled` | fatal | The client cancelled the request |
| 13 | `too_many_requests` | throttled | More in-flight requests than `max_in_flight` |
| 14 | `server_busy` | throttled | Admission control refused the request before doing any work |
| 15 | `quota_exceeded` | throttled | A namespace or principal quota is used up (M5) |
| 16 | `shutting_down` | refresh_and_retry | The node is stopping; reconnect, to another node from M4 |
| 20 | `unknown_stream` | fatal | No stream with this name or ID |
| 21 | `stream_exists` | fatal | A stream with this name already exists |
| 22 | `invalid_config` | fatal | A stream option is invalid; the message names the option and the fix |
| 23 | `unknown_partition` | refresh_and_retry | No partition with this `partition_uid` on this node |
| 24 | `not_leader` | refresh_and_retry | This node does not lead the partition (M4) |
| 25 | `wrong_shard` | refresh_and_retry | A subscription reached the wrong shard; `shard_hint` names the right one |
| 26 | `invalid_subject` | fatal | A subject or pattern breaks the naming rules |
| 27 | `subject_not_captured` | fatal | No stream in the namespace captures this subject, or the batch went to a stream that does not |
| 28 | `subject_overlap` | fatal | Another stream already captures part of these subjects |
| 29 | `corrupt_batch` | retryable | A CRC did not match; the batch was damaged in transit |
| 30 | `invalid_batch` | fatal | The batch breaks a rule: wrong `partition_uid`, bad offsets, a missing subject, or an unknown reserved header |
| 31 | `batch_too_large` | fatal | Larger than the stream's `max_message_bytes` |
| 32 | `offset_out_of_range` | fatal | The requested offset is before the start or after the end of the log; the response gives both |
| 33 | `storage_full` | throttled | The disk reached its limit; produce is refused until retention frees space (#81) |
| 34 | `storage_error` | retryable | The partition hit an I/O error and is recovering (5.18) |
| 35 | `not_enough_replicas` | retryable | Fewer in-sync replicas than `acks=quorum` needs (M4) |
| 36 | `data_damaged` | fatal | The disk damaged the records at this offset; read on from `next_offset` (ADR 0017) |
| 37 | `stream_full` | throttled | The stream keeps no more than this, and nothing in it may make way (ADR 0020) |
| 38 | `wrong_last_offset` | fatal | Another message came since the one the publish expects to be the last; the response gives the last one (ADR 0020) |
| 39 | `too_many_subjects` | fatal | The partition knows as many subjects as it can (ADR 0020) |
| 40 | `out_of_order_sequence` | fatal | A sequence number gap; the producer must re-initialize |
| 41 | `producer_fenced` | fatal | A newer instance with the same producer name took over |
| 42 | `unknown_producer` | fatal | The producer ID expired or was never issued; call `InitProducerId` again |
| 43 | `too_many_producers` | throttled | The partition, or the node's list of named producers, holds as many producers as it may, none idle long enough to drop; retry later (#86) |
| 60 | `unknown_subscription` | fatal | The stream has no such subscription, or `Credit` or `Cancel` named none that is open |
| 61 | `subscription_exists` | fatal | The stream has a subscription with this name (ADR 0018) |
| 62 | `subscription_in_use` | retryable | The subscription is exclusive and has its consumer (ADR 0018) |
| 63 | `too_many_consumers` | throttled | The subscription has as many consumers as its `max_consumers` allows (ADR 0018) |
| 64 | `lock_lost` | fatal | The message was settled already, or went to somebody else since (ADR 0018) |

The SDK retries only `retryable`, `refresh_and_retry`, and `throttled` errors, and retries writes only when they are idempotent (PLAN 16.3). Codes marked M5 or M4 are reserved now so their numbers are stable.

### M1 APIs

All at version 0. Field lists name the fixed fields; anything optional is a tagged field.

| Key | API | Request | Response |
|---:|---|---|---|
| 0 | `Hello` | see Handshake | see Handshake |
| 1 | `Authenticate` | reserved for M5 | |
| 2 | `Ping` | `echo` | `echo` |
| 3 | `Metadata` | stream names (empty: all), `page_size`, `page_token` | nodes with ports; streams with `stream_uid`, name, epoch, captured subject patterns, and partitions (`partition_uid`, index, hash range, leader, shard); `next_page_token` |
| 4 | `CreateStream` | name, captured subject patterns, partition count, config (retention, `max_message_bytes`, fsync policy, timestamp type), `request_token` | the stream as `DescribeStream` returns it |
| 5 | `AlterStream` | `stream_uid`, expected epoch, changed config, new partition count, `request_token` | the stream after the change |
| 6 | `DeleteStream` | `stream_uid`, expected epoch, `request_token` | `error_code` only |
| 7 | `DescribeStream` | `stream_uid` or name | name, `stream_uid`, epoch, subjects, config with the source of each value, partitions with start and end offsets |
| 8 | `Produce` | `acks` (`none`, `leader`, `quorum`); per partition: `partition_uid`, batch count. Data: the batches, in that order | per partition: `error_code`, `base_offset`, `log_append_time`, `log_start_offset` |
| 9 | `Fetch` | `max_bytes`, `max_wait_ms`, `min_bytes`, `filter`; per partition: `partition_uid`, position (offset, timestamp, `earliest`, or `latest`), `partition_max_bytes` | per partition: `error_code`, `high_watermark`, `log_start_offset`, batch count, `next_offset` (ADR 0017). Data: the batches |
| 10 | `Subscribe` | `partition_uid`, position, `filter`, initial credits (records, bytes) | first response: the resolved start offset. Pushes: `partition_uid`, batch count, `high_watermark`; data: the batches. Final response: the reason it ended |
| 11 | `Credit` | subscription `request_id`, records, bytes | none (`no_reply`) |
| 12 | `InitProducerId` | `producer_name` (optional), current `producer_id` and `producer_epoch` (optional) | `producer_id`, `producer_epoch` |

M2 adds these, also at version 0 (ADR 0018):

| Key | API | Request | Response |
|---:|---|---|---|
| 13 | `CreateSubscription` | `stream_uid`, name, mode, `filter`, start (`earliest`, `latest`, or a timestamp), config, `request_token` | the subscription as `DescribeSubscription` returns it |
| 14 | `AlterSubscription` | `stream_uid`, name, expected epoch, changed config, new `filter`, `request_token` | the subscription after the change |
| 15 | `DeleteSubscription` | `stream_uid`, name, `request_token` | `error_code` only |
| 16 | `DescribeSubscription` | `stream_uid` or stream name, name | name, `subscription_uid`, epoch, mode, filter, start, config with the source of each value, and per partition the oldest message not done, the backlog, and the counts of messages in flight, waiting, and dying, and of consumers |
| 17 | `ListSubscriptions` | `stream_uid` or stream name | per subscription: name, `subscription_uid`, epoch, mode, backlog, in flight, consumers |
| 18 | `Consume` | `partition_uid`, `subscription_uid`, capacity (records, bytes), `lock_ms` | first response: attached. Pushes: batch count, `lock_ms`, how many more are ready, and the ranges handed out, each with its attempt and deliveries; data: the batches, cut to those messages. Final response: the reason it ended |
| 19 | `Settle` | `partition_uid`, `subscription_uid`, settlements (first offset, count, attempt, verdict), a consumer's new capacity | the ranges that did not count, with `lock_lost`; none with `no_reply` |
| 25 | `PurgeStream` | `partition_uid`, offset, time or end before which messages go, `filter` (optional) | the first offset left, the offset before which messages went, and how many went if that is known (ADR 0020) |

`Produce` got a tagged field with what its one batch expects to be the last message, and its answer one with the last offset for `wrong_last_offset` (ADR 0020). Neither takes a byte where it is not used.

- **Admin requests are idempotent.** `CreateStream`, `AlterStream`, and `DeleteStream` take a `request_token` chosen by the client, so a retry after a lost response does not act twice (PLAN 16.4). `AlterStream` and `DeleteStream` take the epoch from `DescribeStream` and fail with `invalid_request` if the stream changed in between.
- **`acks=quorum`** is the default. On one node it means the same as `leader` (#88).
- **Producer IDs.** Producers with a `producer_name` are fenced by epoch: `InitProducerId` with the same name bumps the epoch, and the older instance gets `producer_fenced`. The sequence numbers themselves travel in the batch body (ADR 0006), so `Produce` has no producer fields.
- **Duplicates.** A retried batch whose sequence the partition has already written returns the original offsets with `none`, not an error (#86).

## Alternatives

- **gRPC over HTTP/2.** Ready-made tooling and code generation for every language. Rejected because the Rust gRPC stack (`tonic` over `h2`) runs on tokio, while the data plane runs on compio (ADR 0003); every message is wrapped in a gRPC envelope inside HTTP/2 DATA frames, so a stored batch cannot go to the socket as one unchanged write; and HTTP/2 flow control counts bytes only. PLAN 6.1 already rejects protobuf and gRPC for the hot path.
- **Kafka's protocol as the native protocol.** Every client could talk to Deras from the start. Rejected because it has no server push and no credits, it uses 32-bit leader epochs, and its many legacy API versions are a large surface to fuzz. The Kafka gateway (M6) gives Kafka clients access anyway.
- **Protobuf only for `meta`, raw batches in `data`** (Pulsar's design). Schema files and generated code for other languages. Rejected for now because PLAN 6.1 chose hand-written codecs, the pure-Rust rule (ADR 0004) would need a replacement for the usual `protoc` build step, and tagged fields give the same skip-unknown-fields rule. The generated specification (M5) serves other languages.
- **One connection per partition or per subscription.** No multiplexing logic. Rejected because a client reading thousands of partitions would hold thousands of sockets and handshakes. With shard-aware routing, one connection per shard already avoids cross-thread hops.
- **Credits in messages only, or in bytes only.** Simpler. Rejected because message credits let large messages exhaust a consumer's memory, and byte credits cannot express the M2 rule of "at most N unacknowledged messages" that share groups need.
- **Forwarding subscriptions across shards.** Wrong-shard subscriptions would work without a client change. Rejected because every pushed batch would cross the shard rings, losing zero copy for as long as the subscription lives. The `wrong_shard` error with a hint costs one reconnect.
- **Subject filters in the SDK.** The server would send everything and stay zero-copy. Rejected because PLAN 5.17 puts filters on the server, sending unwanted records wastes bandwidth, and from M5 a filter may hide records the principal is not allowed to read.
- **A checksum on every frame.** Rejected because TCP and, from M5, TLS already protect the connection, and batches carry their own CRCs end to end.

## Consequences

- The codec (#87), the server (#88), the SDK (#90, #91), and the CLI (#92) implement this ADR. The provisional 12-byte big-endian header in `deras-proto::frame` is replaced by the 24-byte header above in #87.
- ADR 0006's reserved headers now include `__deras.subject`, which does not set flag bit 0. ADR 0006 is updated to point here.
- Batches go from disk to socket unchanged for every read without a subject filter. Reads with a filter decode batches, and re-encode those that hold a mix of subjects. If W1 to W3 show filtered reads costing too much CPU, a per-batch subject summary in the segment index is the follow-up to consider.
- Producers decode each batch once on the server, which validation needs anyway. They never pay for a re-encode.
- Error numbers are permanent from 0.0.2. A new error gets a new number; a retired one stays reserved.
- Until v1 freezes, a change to a message's fixed fields needs a new `api_version` and upgrade notes. Adding tagged fields needs neither.
- Signals to revisit: head-of-line delay from large push frames showing in p99 latency (lower `max_push_bytes`), or other-language SDKs struggling with the hand-written encoding (generate codecs from the specification).
