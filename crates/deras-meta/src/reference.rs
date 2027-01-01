// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The streams and subscriptions pages of the documentation site, made from
//! the code they describe, so the two cannot drift apart.

use std::fmt::Write as _;

use crate::settings::{OfStream, SETTINGS, Setting};
use crate::subscription::{OfSubscription, SUBSCRIPTION_SETTINGS};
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

",
        namespace = crate::DEFAULT_NAMESPACE,
        default_partitions = limits.default_partitions,
        max_partitions = limits.max_partitions,
        max_streams = limits.max_streams,
        max_subjects = limits.max_subjects,
    );
    table(&mut out, SETTINGS);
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

/// The site's subscriptions reference in Markdown.
/// `site/content/docs/reference/subscriptions.md` is this output; a test
/// fails when it is out of date.
pub(crate) fn subscriptions_page() -> String {
    let mut out = String::from(SUBSCRIPTIONS_HEAD);
    table(&mut out, SUBSCRIPTION_SETTINGS);
    let wrong = Explicit::<OfSubscription>::parse([("retry", "5s")]);
    let _ = write!(
        out,
        "\n\
A request that gets a setting wrong is refused as a whole, with a message that names the setting \
and what it takes:\n\n```text\n{}\n```\n",
        wrong.err().map_or_else(String::new, |e| e.to_string())
    );
    out.push_str(SUBSCRIPTIONS_TAIL);
    out
}

fn table(out: &mut String, settings: &[Setting]) {
    out.push_str("| Setting | Default | Accepted values | What it does |\n|---|---|---|---|\n");
    for setting in settings {
        let default = match setting.default {
            "" => "none".to_owned(),
            value => format!("`{value}`"),
        };
        let _ = writeln!(
            out,
            "| `{}` | {default} | {} | {} |",
            setting.name,
            capitalized(setting.expected),
            setting.description
        );
    }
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
";

const SUBSCRIPTIONS_HEAD: &str = "+++
title = \"Subscriptions\"
description = \"The modes a subscription can have, the settings it takes, what its dead letters carry, and how each settlement is answered.\"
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

";

const SUBSCRIPTIONS_TAIL: &str = "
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
";

#[cfg(test)]
mod tests {
    use super::*;

    /// Regenerate with `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`.
    fn is_current(name: &str, page: &str) {
        let path = &format!(
            "{}/../../site/content/docs/reference/{name}.md",
            env!("CARGO_MANIFEST_DIR"),
        );
        if std::env::var_os("DERAS_UPDATE_REFERENCE").is_some() {
            std::fs::write(path, page).unwrap();
        }
        let on_site = std::fs::read_to_string(path).unwrap_or_default();
        assert!(
            on_site == page,
            "{path} is out of date; regenerate it with \
             `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-meta`"
        );
    }

    #[test]
    fn site_pages_are_current() {
        is_current("streams", &page());
        is_current("subscriptions", &subscriptions_page());
    }

    #[test]
    fn lists_every_setting_with_its_default() {
        for (page, settings) in [
            (page(), SETTINGS),
            (subscriptions_page(), SUBSCRIPTION_SETTINGS),
        ] {
            for setting in settings {
                let name = format!("| `{}` | ", setting.name);
                let default = match setting.default {
                    "" => "none |".to_owned(),
                    value => format!("`{value}` |"),
                };
                assert!(page.contains(&(name + &default)), "{}", setting.name);
            }
        }
    }

    #[test]
    fn shows_real_refusals() {
        let page = page();
        assert!(page.contains("`retention_ms` cannot be `1d`: expected"));
        assert!(page.contains("did you mean `retention_ms`?"));
        assert!(page.contains("byte 6 of the name is 0x20"));
        assert!(subscriptions_page().contains("`retry` cannot be `5s`: expected"));
    }
}
