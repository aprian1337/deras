// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The streams page of the documentation site, made from the code it
//! describes, so the two cannot drift apart.

use std::fmt::Write as _;

use crate::settings::{OfStream, SETTINGS};
use crate::{Explicit, Limits, MAX_NAME_LEN, StreamName};

/// The site's streams reference in Markdown.
/// `site/content/docs/reference/streams.md` is this output; a test fails
/// when it is out of date.
pub(crate) fn page() -> String {
    let limits = Limits::DEFAULT;
    let mut out = String::from(HEAD);
    let _ = write!(
        out,
        "\
## Names

A stream's name is 1 to {MAX_NAME_LEN} bytes of ASCII letters, digits, `.`, `_` and `-`, and is \
neither `.` nor `..`, so it is safe in a path, a URL and a metric label. Names are compared byte \
for byte: `Orders` and `orders` are two streams. Every stream is in the namespace `{namespace}` \
until namespaces arrive in M5.

Inside the node a stream is known by an id that never changes and is never reused, so a stream \
created again under an old name is a new stream: a client that still holds the old id gets an \
error, never the new stream's messages.

## Limits

| Limit | Value |
|---|---|
| Partitions when a request asks for none | {default_partitions} |
| Partitions per stream | at most {max_partitions} |
| Streams per node | at most {max_streams} |
| Subject patterns per stream | at most {max_subjects} |

## Settings

A stream that sets nothing has every default. A request to change settings names only the \
settings it changes; a setting changed to nothing goes back to its default. Every value is \
checked before anything is written.

| Setting | Default | Accepted values | What it does |
|---|---|---|---|
",
        namespace = crate::DEFAULT_NAMESPACE,
        default_partitions = limits.default_partitions,
        max_partitions = limits.max_partitions,
        max_streams = limits.max_streams,
        max_subjects = limits.max_subjects,
    );
    for setting in SETTINGS {
        let _ = writeln!(
            out,
            "| `{}` | `{}` | {} | {} |",
            setting.name,
            setting.default,
            capitalized(setting.expected),
            setting.description
        );
    }
    let _ = write!(
        out,
        "\n\
A request that gets a setting wrong is refused as a whole, with a message that names the setting \
and what it takes:\n\n```text\n{}\n{}\n{}\n```\n",
        refusal(&[("retention_ms", "1d")]),
        refusal(&[("retention_mss", "86400000")]),
        "orders eu"
            .parse::<StreamName>()
            .err()
            .map_or_else(String::new, |e| e.to_string()),
    );
    out.push_str(TAIL);
    out
}

fn refusal(settings: &[(&str, &str)]) -> String {
    Explicit::<OfStream>::parse(settings.iter().copied())
        .err()
        .map_or_else(String::new, |e| e.to_string())
}

fn capitalized(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

const HEAD: &str = "+++
title = \"Streams\"
description = \"What a stream holds on a node, the settings it takes, how keys find their partition, and what creating, changing and deleting a stream do to the disk.\"
weight = 4
+++

<!-- Generated from crates/deras-meta by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`. Do not edit by hand. -->

A stream captures messages published to the subjects it names and keeps them in partitions. On a single node, the streams and their settings live in the node's metadata log, `meta/` under the data directory, and change without a restart. In M4 the controller group takes over that log.

";

const TAIL: &str = "
## Keys and partitions

Each partition owns an even share of the 64-bit hash space, and a message with a key goes to the partition whose share holds the key's xxh3 hash. Every message with the same key lands in the same partition, in order, and stays there across restarts. The hash function is recorded in each stream's metadata, so a later version of Deras can add another without moving the keys of streams that exist.

Messages without a key are spread over the partitions in turn, one batch at a time.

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
";

#[cfg(test)]
mod tests {
    use super::*;

    /// Regenerate with `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`.
    #[test]
    fn site_page_is_current() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../site/content/docs/reference/streams.md"
        );
        let page = page();
        if std::env::var_os("DERAS_UPDATE_REFERENCE").is_some() {
            std::fs::write(path, &page).unwrap();
        }
        let on_site = std::fs::read_to_string(path).unwrap_or_default();
        assert!(
            on_site == page,
            "{path} is out of date; regenerate it with \
             `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`"
        );
    }

    #[test]
    fn lists_every_setting_with_its_default() {
        let page = page();
        for setting in SETTINGS {
            assert!(page.contains(&format!("| `{}` | `{}` |", setting.name, setting.default)));
        }
    }

    #[test]
    fn shows_real_refusals() {
        let page = page();
        assert!(page.contains("`retention_ms` cannot be `1d`: expected"));
        assert!(page.contains("did you mean `retention_ms`?"));
        assert!(page.contains("byte 6 of the stream name is 0x20"));
    }
}
