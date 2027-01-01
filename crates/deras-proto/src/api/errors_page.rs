// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The site's page of error codes: what each means to a program, and what to
//! do about it.

use std::fmt::Write as _;

use crate::error::{ErrorClass, ErrorCode};

const PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../site/content/docs/reference/errors.md"
);

const FRONT: &str = r#"+++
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
"#;

/// The codes a page section has, and what each asks of whoever sees it.
type Section = (&'static str, &'static [(ErrorCode, &'static str)]);

const SECTIONS: &[Section] = &[
    (
        "Requests",
        &[
            (
                ErrorCode::INVALID_REQUEST,
                "Correct the value that the sentence names.",
            ),
            (
                ErrorCode::DEADLINE_EXCEEDED,
                "See whether the node or its disk is overloaded. The work may have been done: a \
                 producer of the SDK sends a batch again without writing it twice.",
            ),
            (
                ErrorCode::CANCELLED,
                "Nothing. The client gave up on the request itself, as when it closes.",
            ),
            (
                ErrorCode::TOO_MANY_REQUESTS,
                "Send fewer requests at once on a connection. The SDK keeps to the limit.",
            ),
            (
                ErrorCode::SERVER_BUSY,
                "Slow down, or give the node more cores. It refused before it did any work.",
            ),
            (
                ErrorCode::QUOTA_EXCEEDED,
                "Wait, or raise the quota. Quotas arrive with M5.",
            ),
            (
                ErrorCode::SHUTTING_DOWN,
                "Start the node again. The SDK waits for it to come back.",
            ),
        ],
    ),
    (
        "Streams and subjects",
        &[
            (
                ErrorCode::UNKNOWN_STREAM,
                "Check the name with `deras stream list`, or create the stream.",
            ),
            (
                ErrorCode::STREAM_EXISTS,
                "Use the one that is there, or choose another name.",
            ),
            (
                ErrorCode::INVALID_CONFIG,
                "Correct the setting. See [streams](@/docs/reference/streams.md#settings) and \
                 [subscriptions](@/docs/reference/subscriptions.md#settings).",
            ),
            (
                ErrorCode::UNKNOWN_PARTITION,
                "Check the partition's number. The stream may have been deleted and created again.",
            ),
            (
                ErrorCode::NOT_LEADER,
                "Wait until a node leads the partition. Clusters arrive with M4.",
            ),
            (
                ErrorCode::WRONG_SHARD,
                "Nothing with the SDK, which connects to the right one. Your own client connects \
                 to the port of the shard in `shard_hint`.",
            ),
            (
                ErrorCode::INVALID_SUBJECT,
                "Correct the subject or pattern. See \
                 [subjects](@/docs/how-it-works/subjects-and-streams.md).",
            ),
            (
                ErrorCode::SUBJECT_NOT_CAPTURED,
                "Publish with a subject that the stream captures, or add the subject to the \
                 stream.",
            ),
            (
                ErrorCode::SUBJECT_OVERLAP,
                "Choose subjects that no other stream captures. The sentence names the stream.",
            ),
        ],
    ),
    (
        "Messages and storage",
        &[
            (
                ErrorCode::CORRUPT_BATCH,
                "Check the network and the memory of both machines. The node wrote nothing.",
            ),
            (
                ErrorCode::INVALID_BATCH,
                "Update the client: it builds batches that break the format.",
            ),
            (
                ErrorCode::BATCH_TOO_LARGE,
                "Send smaller messages, or raise the stream's `max_message_bytes`.",
            ),
            (
                ErrorCode::OFFSET_OUT_OF_RANGE,
                "Start from the earliest offset, or from the end. Retention removed what was \
                 there, or the stream was created again.",
            ),
            (
                ErrorCode::STORAGE_FULL,
                "Free space on the data disk, or shorten the retention of a stream. Reads go on, \
                 and writes resume by themselves.",
            ),
            (
                ErrorCode::STORAGE_ERROR,
                "Look in the node's log and check the disk. The partition is unavailable until \
                 it reads and writes again.",
            ),
            (
                ErrorCode::NOT_ENOUGH_REPLICAS,
                "Bring back the nodes that are down. Replication arrives with M4.",
            ),
            (
                ErrorCode::DATA_DAMAGED,
                "Read on from the next offset. Restore the messages from a backup if you need \
                 them, and check the disk.",
            ),
            (
                ErrorCode::STREAM_FULL,
                "Nothing, if it passes: the SDK tries again until its delivery timeout. If it \
                 does not, add consumers, raise `max_messages` or `max_bytes`, or let old \
                 messages go with `overflow=drop-oldest`.",
            ),
            (
                ErrorCode::WRONG_LAST_OFFSET,
                "Read what came since, decide again, and publish with the new offset.",
            ),
            (
                ErrorCode::TOO_MANY_SUBJECTS,
                "Use fewer subjects, add partitions, or turn off `subject_index` and leave out \
                 `subject_limits`.",
            ),
        ],
    ),
    (
        "Producers",
        &[
            (
                ErrorCode::OUT_OF_ORDER_SEQUENCE,
                "Build the producer again, and publish what it had not confirmed.",
            ),
            (
                ErrorCode::PRODUCER_FENCED,
                "Stop this instance: a newer one runs under the same producer name.",
            ),
            (
                ErrorCode::UNKNOWN_PRODUCER,
                "Nothing with the SDK, which asks for a new identity. A producer idle for a day \
                 is forgotten.",
            ),
            (
                ErrorCode::TOO_MANY_PRODUCERS,
                "Share producers instead of building one for each message.",
            ),
        ],
    ),
    (
        "Subscriptions and queues",
        &[
            (
                ErrorCode::UNKNOWN_SUBSCRIPTION,
                "Check the name with `deras subscription list`, or create the subscription.",
            ),
            (
                ErrorCode::SUBSCRIPTION_EXISTS,
                "Use the one that is there, or choose another name.",
            ),
            (
                ErrorCode::SUBSCRIPTION_IN_USE,
                "Stop the other consumer, or use the mode `failover`, where more can stand by.",
            ),
            (
                ErrorCode::TOO_MANY_CONSUMERS,
                "Raise the subscription's `max_consumers`, or run fewer.",
            ),
            (
                ErrorCode::LOCK_LOST,
                "Drop the result if you can: another consumer has the message, or had it. Raise \
                 the consumer's `lock` if its handlers take longer than that.",
            ),
            (
                ErrorCode::MEMBER_FENCED,
                "Nothing, if the group was moving partitions: the other member reads on from the \
                 last commit. Otherwise give each member an instance ID of its own.",
            ),
            (
                ErrorCode::UNKNOWN_MEMBER,
                "Nothing: clients join again by themselves. If it happens often, raise the \
                 group's `session_timeout_ms`.",
            ),
        ],
    ),
    (
        "Connections",
        &[
            (
                ErrorCode::UNSUPPORTED_API,
                "Update the node, or use an older client.",
            ),
            (
                ErrorCode::UNSUPPORTED_VERSION,
                "Update whichever is older, the node or the client.",
            ),
            (
                ErrorCode::HANDSHAKE_REQUIRED,
                "Send `Hello` first. Only a client of your own can get this.",
            ),
            (
                ErrorCode::MALFORMED_FRAME,
                "Check that the port is the native protocol's, and that nothing between client \
                 and node changes the bytes.",
            ),
            (ErrorCode::FRAME_TOO_LARGE, "Send smaller batches."),
            (
                ErrorCode::AUTHENTICATION_REQUIRED,
                "Give the client credentials. They arrive with M5.",
            ),
            (
                ErrorCode::AUTHENTICATION_FAILED,
                "Correct the credentials, or get new ones.",
            ),
            (
                ErrorCode::NOT_AUTHORIZED,
                "Ask for the permission that the sentence names.",
            ),
            (
                ErrorCode::UNKNOWN_SERVER_ERROR,
                "Report it, with the lines of the node's log from that time. It is a bug.",
            ),
        ],
    ),
];

fn page() -> String {
    let mut out = FRONT.to_owned();
    for (title, codes) in SECTIONS {
        let _ = write!(
            out,
            "\n## {title}\n\n| Name | Code | Retried | Meaning | What to do |\n|---|---:|---|---|---|\n"
        );
        for (code, remedy) in *codes {
            let retried = match code.class() {
                Some(ErrorClass::Fatal) | None => "no",
                Some(_) => "yes",
            };
            let _ = writeln!(
                out,
                "| `{}` | {} | {retried} | {} | {remedy} |",
                code.name().unwrap_or_default(),
                code.get(),
                super::reference::prose(code.meaning().unwrap_or_default()),
            );
        }
    }
    out
}

#[test]
#[cfg_attr(miri, ignore = "reads the site's files")]
fn error_reference_is_current() {
    let page = page();
    if std::env::var_os("DERAS_UPDATE_REFERENCE").is_some() {
        std::fs::write(PATH, &page).unwrap();
    }
    let on_site = std::fs::read_to_string(PATH).unwrap_or_default();
    assert!(
        on_site == page,
        "{PATH} is out of date; regenerate it with \
         `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-proto error_reference`"
    );
}

#[test]
fn every_code_says_what_to_do() {
    let mut listed: Vec<_> = SECTIONS
        .iter()
        .flat_map(|(_, codes)| codes.iter().map(|(code, _)| code.get()))
        .collect();
    listed.sort_unstable();
    let all = ErrorCode::ALL.iter().filter(|code| !code.is_ok());
    assert_eq!(listed, all.map(|code| code.get()).collect::<Vec<_>>());
}
