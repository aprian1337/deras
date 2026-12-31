+++
title = "Errors"
description = "Every error code a node answers with, whether the SDK retries it, and what to do when it reaches you."
weight = 7
+++

<!-- Generated from crates/deras-proto/src/api/errors_page.rs. Do not edit. -->

When a node refuses a request it says why in a sentence, and gives the reason a name and a number that never change. The sentence names what is wrong and how to fix it; this page is for looking up the name, and for programs that decide by it.

In the Rust SDK an error of this kind is `Error::Server`, and `error.code()` returns the code to compare with. The commands print the name and the number in brackets after the sentence.

```rust
use deras::{Client, Error, ErrorCode};

async fn create(client: &Client) -> Result<(), Error> {
    match client.admin().create_stream("orders").create().await {
        Err(error) if error.code() == Some(ErrorCode::STREAM_EXISTS) => Ok(()),
        created => created.map(drop),
    }
}
```

The SDK retries what can be retried: it waits longer each time, looks up again where a partition is served, and gives up at the timeout of the request. A code marked as retried reaches a program only after that, so it means that the problem has lasted. All others reach it at once.

## Requests

| Name | Code | Retried | Meaning | What to do |
|---|---:|---|---|---|
| `invalid_request` | 7 | no | A field is missing or out of range; the message names it. | Correct the value that the sentence names. |
| `deadline_exceeded` | 11 | yes | The deadline passed before the work finished. | See whether the node or its disk is overloaded. The work may have been done: a producer of the SDK sends a batch again without writing it twice. |
| `cancelled` | 12 | no | The client cancelled the request. | Nothing. The client gave up on the request itself, as when it closes. |
| `too_many_requests` | 13 | yes | More in-flight requests than `max_in_flight`. | Send fewer requests at once on a connection. The SDK keeps to the limit. |
| `server_busy` | 14 | yes | Admission control refused the request before doing any work. | Slow down, or give the node more cores. It refused before it did any work. |
| `quota_exceeded` | 15 | yes | A namespace or principal quota is used up (M5). | Wait, or raise the quota. Quotas arrive with M5. |
| `shutting_down` | 16 | yes | The node is stopping; reconnect, to another node from M4. | Start the node again. The SDK waits for it to come back. |

## Streams and subjects

| Name | Code | Retried | Meaning | What to do |
|---|---:|---|---|---|
| `unknown_stream` | 20 | no | No stream with this name or ID. | Check the name with `deras stream list`, or create the stream. |
| `stream_exists` | 21 | no | A stream with this name already exists. | Use the one that is there, or choose another name. |
| `invalid_config` | 22 | no | A stream option is invalid; the message names the option and the fix. | Correct the setting. See [streams](@/docs/reference/streams.md#settings) and [subscriptions](@/docs/reference/subscriptions.md#settings). |
| `unknown_partition` | 23 | yes | No partition with this `partition_uid` on this node. | Check the partition's number. The stream may have been deleted and created again. |
| `not_leader` | 24 | yes | This node does not lead the partition (M4). | Wait until a node leads the partition. Clusters arrive with M4. |
| `wrong_shard` | 25 | yes | A subscription reached the wrong shard; `shard_hint` names the right one. | Nothing with the SDK, which connects to the right one. Your own client connects to the port of the shard in `shard_hint`. |
| `invalid_subject` | 26 | no | A subject or pattern breaks the naming rules. | Correct the subject or pattern. See [subjects](@/docs/how-it-works/subjects-and-streams.md). |
| `subject_not_captured` | 27 | no | No stream in the namespace captures this subject, or the batch went to a stream that does not. | Publish with a subject that the stream captures, or add the subject to the stream. |
| `subject_overlap` | 28 | no | Another stream already captures part of these subjects. | Choose subjects that no other stream captures. The sentence names the stream. |

## Messages and storage

| Name | Code | Retried | Meaning | What to do |
|---|---:|---|---|---|
| `corrupt_batch` | 29 | yes | A CRC did not match; the batch was damaged in transit. | Check the network and the memory of both machines. The node wrote nothing. |
| `invalid_batch` | 30 | no | The batch breaks a rule: wrong `partition_uid`, bad offsets, a missing subject, or an unknown reserved header. | Update the client: it builds batches that break the format. |
| `batch_too_large` | 31 | no | Larger than the stream's `max_message_bytes`. | Send smaller messages, or raise the stream's `max_message_bytes`. |
| `offset_out_of_range` | 32 | no | The requested offset is before the start or after the end of the log; the response gives both. | Start from the earliest offset, or from the end. Retention removed what was there, or the stream was created again. |
| `storage_full` | 33 | yes | The disk reached its limit; produce is refused until retention frees space. | Free space on the data disk, or shorten the retention of a stream. Reads go on, and writes resume by themselves. |
| `storage_error` | 34 | yes | The partition hit an I/O error and is recovering. | Look in the node's log and check the disk. The partition is unavailable until it reads and writes again. |
| `not_enough_replicas` | 35 | yes | Fewer in-sync replicas than `acks=quorum` needs (M4). | Bring back the nodes that are down. Replication arrives with M4. |
| `data_damaged` | 36 | no | The disk damaged the records at this offset and nothing can read them; read on from the `next_offset` of the response. Every other offset is served. | Read on from the next offset. Restore the messages from a backup if you need them, and check the disk. |
| `stream_full` | 37 | yes | The stream keeps no more than this, and nothing it holds may make way; retry when messages are done. | Nothing, if it passes: the SDK tries again until its delivery timeout. If it does not, add consumers, raise `max_messages` or `max_bytes`, or let old messages go with `overflow=drop-oldest`. |
| `wrong_last_offset` | 38 | no | Another message came since the one the publish expects to be the last; the response gives the offset of the last one. | Read what came since, decide again, and publish with the new offset. |
| `too_many_subjects` | 39 | no | The partition knows as many subjects as it can, and the batch has another one. | Use fewer subjects, add partitions, or turn off `subject_index` and leave out `subject_limits`. |

## Producers

| Name | Code | Retried | Meaning | What to do |
|---|---:|---|---|---|
| `out_of_order_sequence` | 40 | no | A sequence number gap; the producer must re-initialize. | Build the producer again, and publish what it had not confirmed. |
| `producer_fenced` | 41 | no | A newer instance with the same producer name took over. | Stop this instance: a newer one runs under the same producer name. |
| `unknown_producer` | 42 | no | The producer ID expired or was never issued; call `InitProducerId` again. | Nothing with the SDK, which asks for a new identity. A producer idle for a day is forgotten. |
| `too_many_producers` | 43 | yes | The partition, or the node's list of named producers, holds as many producers as it may, none idle long enough to drop; retry later. | Share producers instead of building one for each message. |

## Subscriptions and queues

| Name | Code | Retried | Meaning | What to do |
|---|---:|---|---|---|
| `unknown_subscription` | 60 | no | The stream has no such subscription, or `Credit` or `Cancel` named none that is open. | Check the name with `deras subscription list`, or create the subscription. |
| `subscription_exists` | 61 | no | The stream has a subscription with this name. | Use the one that is there, or choose another name. |
| `subscription_in_use` | 62 | yes | The subscription is exclusive and has its consumer; retry when that one has left. | Stop the other consumer, or use the mode `failover`, where more can stand by. |
| `too_many_consumers` | 63 | yes | The subscription has as many consumers as its `max_consumers` allows; retry later. | Raise the subscription's `max_consumers`, or run fewer. |
| `lock_lost` | 64 | no | The message was settled already, or somebody else got it since: this delivery no longer counts. | Drop the result if you can: another consumer has the message, or had it. Raise the consumer's `lock` if its handlers take longer than that. |
| `member_fenced` | 65 | no | Another member of the consumer group has the partition now, or a newer one with the same instance ID took this member's place. | Nothing, if the group was moving partitions: the other member reads on from the last commit. Otherwise give each member an instance ID of its own. |
| `unknown_member` | 66 | no | The consumer group does not know the member, or not any more; it has to join again. | Nothing: clients join again by themselves. If it happens often, raise the group's `session_timeout_ms`. |

## Connections

| Name | Code | Retried | Meaning | What to do |
|---|---:|---|---|---|
| `unsupported_api` | 5 | no | The server does not know this `api_key`. | Update the node, or use an older client. |
| `unsupported_version` | 6 | no | The server does not support this `api_version`. | Update whichever is older, the node or the client. |
| `handshake_required` | 4 | no | A request came before `Hello`; the connection is closed. | Send `Hello` first. Only a client of your own can get this. |
| `malformed_frame` | 2 | no | A frame or message could not be decoded; the connection is closed. | Check that the port is the native protocol's, and that nothing between client and node changes the bytes. |
| `frame_too_large` | 3 | no | `frame_len` or `meta_len` is over the limit; the connection is closed. | Send smaller batches. |
| `authentication_required` | 8 | no | Authenticate first (M5). | Give the client credentials. They arrive with M5. |
| `authentication_failed` | 9 | no | Wrong or expired credentials (M5). | Correct the credentials, or get new ones. |
| `not_authorized` | 10 | no | The principal may not do this (M5). | Ask for the permission that the sentence names. |
| `unknown_server_error` | 1 | no | A bug on the server; the message and the server log have details. | Report it, with the lines of the node's log from that time. It is a bug. |
