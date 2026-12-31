+++
title = "Streams"
description = "What a stream holds on a node, the settings it takes, how keys find their partition, and what creating, changing and deleting a stream do to the disk."
weight = 4
+++

<!-- Generated from crates/deras-meta by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`. Do not edit by hand. -->

A stream captures messages published to the subjects it names and keeps them in partitions. On a single node, the streams and their settings live in the node's metadata log, `meta/` under the data directory, and change without a restart. In M4 the controller group takes over that log.

## Names

A stream's name is 1 to 255 bytes of ASCII letters, digits, `.`, `_` and `-`, and is neither `.` nor `..`, so it is safe in a path, a URL and a metric label. Names are compared byte for byte: `Orders` and `orders` are two streams. Every stream is in the namespace `default` until namespaces arrive in M5.

Inside the node a stream is known by an id that never changes and is never reused, so a stream created again under an old name is a new stream: a client that still holds the old id gets an error, never the new stream's messages.

## Limits

| Limit | Value |
|---|---|
| Partitions when a request asks for none | 1 |
| Partitions per stream | at most 4096 |
| Streams per node | at most 10000 |
| Subject patterns per stream | at most 64 |

## Settings

A stream that sets nothing has every default. A request to change settings names only the settings it changes; a setting changed to nothing goes back to its default. Every value is checked before anything is written.

| Setting | Default | Accepted values | What it does |
|---|---|---|---|
| `delete_acked` | `false` | `true` or `false` | Remove a segment as soon as every subscription is done with its messages, as a queue does. |
| `fsync` | `per-batch` | `per-batch`, `interval:<ms>` with 1 to 4294967295 milliseconds, or `none` | When a written batch counts as durable: synced before every acknowledgement, at most this often, or never (benchmarks and caches only). |
| `keep_unread` | `true` | `true` or `false` | Keep a segment past the retention limits while a subscription still needs its messages. |
| `max_bytes` | `-1` | A whole number of bytes from 1 to 9223372036854775807, or -1 for no limit | How many bytes of messages each partition keeps. `overflow` says what happens to one more. |
| `max_message_bytes` | `1048576` | A whole number of bytes from 1024 to 68157440 | The largest batch of messages a producer may send to the stream. |
| `max_messages` | `-1` | A whole number from 1 to 9223372036854775807, or -1 for no limit | How many messages each partition keeps. `overflow` says what happens to one more. |
| `overflow` | `auto` | `auto`, `drop-oldest` or `reject-publish` | At `max_messages` or `max_bytes`: remove the oldest messages, or refuse the publish until there is room. `auto` refuses with `delete_acked`, as a queue must not lose messages, and removes otherwise. |
| `retention_bytes` | `-1` | A whole number of bytes from 1 to 9223372036854775807, or -1 for no limit | How much data each partition keeps before its oldest segments are removed. |
| `retention_ms` | `604800000` | A whole number of milliseconds from 1 to 9223372036854775807, or -1 to keep messages forever | How long messages are kept before their segment is removed. |
| `subject_index` | `false` | `true` or `false` | Know the last message of every subject, so that a publish can depend on it. Costs about 100 bytes of memory per subject. |
| `subject_limits` | none | Up to 16 rules separated by `;`, each a subject pattern and one or more of `messages=N`, `bytes=N` and `age=MILLISECONDS` | How much is kept of each subject, such as `device.*.status messages=1`. The first rule whose pattern matches a subject holds for it. |
| `timestamp_type` | `create` | `create` (the producer's time) or `append` (the node's time when it writes) | Which time a message's timestamp records. |

A request that gets a setting wrong is refused as a whole, with a message that names the setting and what it takes:

```text
`retention_ms` cannot be `1d`: expected a whole number of milliseconds from 1 to 9223372036854775807, or -1 to keep messages forever
there is no stream setting `retention_mss`; did you mean `retention_ms`?
byte 6 of the name is 0x20, which names do not allow; use ASCII letters, digits, and . _ -
```

## Keys and partitions

Each partition owns an even share of the 64-bit hash space, and a message with a key goes to the partition whose share holds the key's xxh3 hash. Every message with the same key lands in the same partition, in order, and stays there across restarts. The hash function is recorded in each stream's metadata, so a later version of Deras can add another without moving the keys of streams that exist.

Messages without a key are spread over the partitions in turn. Each partition gets at least 16 KiB of them before the next one does, so that messages which come one by one still share writes.

## Adding partitions

A stream's partition count can grow but not shrink. Growing it gives each partition a smaller share of the hash space, so some keys move to another partition: messages already written stay where they are, and new messages for a moved key go to its new partition. Grow a stream before its keys matter, or where per-key order across the change does not. A request for the count the stream already has changes nothing.

## Changes and crashes

Every change is written to the metadata log and synced before the node touches a partition's files, and each request is answered only once its change is durable:

- **Create and grow** record the new partitions as pending, make their directories, then mark them done. A node that crashes in between takes the change back when it starts, removing the new, empty directories, and the request's retry makes it again.
- **Delete** records the deletion first, then removes the stream's files, then records that they are gone. A node that crashes in between removes what is left when it starts.
- **Retries** are safe: a request that carries a token and is sent again, after a timeout or a crash, gets the first answer and changes nothing more.

Each change carries the stream's epoch, which goes up with every change, so a change based on an old description of the stream is refused instead of undoing a newer one.

## What the node never deletes

A directory under `streams/` that the metadata log does not know is moved to `quarantine/` with everything in it, and the node reports where it went. A node whose metadata log is missing or unreadable while stream directories exist refuses to start rather than guess, and a partition directory that the log knows but the disk lacks stops the start too. Data is never deleted because metadata could not be read.

Partitions are placed on the node's shards evenly, so the shards' partition counts differ by at most one. The node places them itself each time it starts, which lets it start with a different shard count.
