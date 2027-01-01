// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The protocol reference page on the site, generated from the message
//! definitions so the two cannot drift.

use core::fmt::Write as _;

use super::{SUPPORTED, messages};
use crate::error::ErrorCode;
use crate::frame::{self, Kind};
use crate::wire::{EnumShape, Shape, Wire};

const PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../site/content/docs/reference/protocol.md"
);

const FRONT: &str = r#"+++
title = "Native protocol"
description = "The wire format of the native protocol: framing, every API and its versions, every message, and every error code."
weight = 3
+++

<!-- Generated from crates/deras-proto/src/api by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-proto protocol_reference`. Do not edit by hand. -->

Clients and nodes talk over TCP in the native protocol. This page is generated from the codecs in `deras-proto`, the only definition of the format, so it always matches the server. [ADR 0007](https://github.com/aprian1337/deras/blob/main/docs/adr/0007-native-protocol-v0.md) explains the choices behind it.

## Connection

Each side first sends an 8-byte preamble: the magic `DRSP`, the framing version, then three zero bytes. This build speaks framing version {framing_version}. A connection that does not start with the magic is closed at once, so a client on the wrong port fails fast. The first request must be `Hello`, which tells each side the APIs and versions the other speaks; for each API, a client uses the highest version both support.

## Frames

Every frame starts with a 24-byte header. All integers are little-endian.

![A frame is a header, then meta, then data with record batches. The header has 24 bytes: frame_len at 0, kind at 4, flags at 5, header_len at 6, api_key at 8, api_version at 10, request_id at 12, meta_len at 16 and deadline_ms at 20.](@/diagrams/protocol-frame.svg)

| Bytes | Field | Meaning |
|---|---|---|
| 0..4 | `frame_len` | The whole frame in bytes, this header included. At most `max_frame_bytes` from `Hello`, {max_frame} by default. |
| 4 | `kind` | 1 request, 2 response, 3 push, 4 cancel. |
| 5 | `flags` | Bit 0 `no_reply`, requests only. Bit 1 `end`, responses only: the request is finished. Bits 2 to 7 are zero. |
| 6..8 | `header_len` | 24. A later framing version may append fields, which an older reader skips. |
| 8..10 | `api_key` | The API, from the table below. |
| 10..12 | `api_version` | The version of that API. |
| 12..16 | `request_id` | Chosen by the client; responses and pushes carry the ID of their request. |
| 16..20 | `meta_len` | The length of the message after the header, at most {max_meta}. |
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

"#;

/// The page, as it should be on the site.
fn page() -> String {
    let mut out = FRONT
        .replace("{framing_version}", &frame::FRAMING_VERSION.to_string())
        .replace("{max_frame}", &mebibytes(frame::DEFAULT_MAX_FRAME_BYTES))
        .replace("{max_meta}", &mebibytes(frame::MAX_META_LEN));

    apis(&mut out);
    let (structs, mut enums) = messages_section(&mut out);
    structures(&mut out, structs, &mut enums);
    enumerations(&mut out, &enums);
    error_codes(&mut out);
    out
}

fn apis(out: &mut String) {
    out.push_str("## APIs\n\n");
    out.push_str(
        "Every API this build serves and its versions, as `Hello` announces them. Key 1, \
         `Authenticate`, is reserved for authentication.\n\n",
    );
    out.push_str("| Key | API | Versions | Messages |\n|---:|---|---|---|\n");
    for api in SUPPORTED {
        let kinds: Vec<&str> = messages()
            .iter()
            .filter(|(key, _, _)| *key == api.key)
            .map(|(_, kind, _)| kind_name(*kind))
            .collect();
        let name = api.key.name().unwrap_or("unknown");
        let versions = if api.min == api.max {
            api.min.to_string()
        } else {
            format!("{} to {}", api.min, api.max)
        };
        let _ = writeln!(
            out,
            "| {} | [`{name}`](#{}) | {versions} | {} |",
            api.key.get(),
            name.to_lowercase(),
            kinds.join(", ")
        );
    }
}

/// The messages of every API, returning the structures and enumerations
/// they contain.
fn messages_section(out: &mut String) -> (Vec<&'static Shape>, Vec<&'static EnumShape>) {
    out.push_str("\n## Messages\n\n");
    out.push_str(
        "Each message lists its fields in wire order. Every response starts with a `status`: \
         an error code, 0 on success, and an optional message that says what happened and \
         what to do. A response to a request the server could not decode, such as one for an \
         API or version it does not serve or one with a field out of range, carries only the \
         `status` and then the tagged fields, because the server cannot build that API's own \
         response. Read the status first: when the code is not 0 and the API's own layout does \
         not fit, the response has this short form.\n",
    );
    let mut structs: Vec<&'static Shape> = Vec::new();
    let mut enums: Vec<&'static EnumShape> = Vec::new();
    for api in SUPPORTED {
        let name = api.key.name().unwrap_or("unknown");
        let _ = write!(out, "\n### {name}\n");
        for (_, kind, wire) in messages().iter().filter(|(key, _, _)| *key == api.key) {
            let Wire::Struct(shape) = wire else { continue };
            let _ = write!(
                out,
                "\n{} `{}`, version {}. {}\n",
                kind_name(*kind),
                shape.name,
                api.max,
                prose(shape.doc)
            );
            fields(out, shape, &mut structs, &mut enums);
        }
    }
    (structs, enums)
}

/// Every structure, including those nested in other structures.
fn structures(
    out: &mut String,
    mut structs: Vec<&'static Shape>,
    enums: &mut Vec<&'static EnumShape>,
) {
    out.push_str("\n## Structures\n\nThe structures that messages contain, in the order they first appear.\n");
    let mut i = 0;
    while let Some(shape) = structs.get(i).copied() {
        let _ = write!(out, "\n### {}\n\n{}\n", shape.name, prose(shape.doc));
        fields(out, shape, &mut structs, enums);
        i += 1;
    }
}

fn enumerations(out: &mut String, enums: &[&'static EnumShape]) {
    out.push_str("\n## Enumerations\n");
    for shape in enums {
        let _ = write!(
            out,
            "\n### {}\n\n| Value | Variant | Then | Meaning |\n|---:|---|---|---|\n",
            shape.name
        );
        for variant in shape.variants {
            let then = variant.payload.map_or_else(
                || "nothing".to_owned(),
                |wire| encoding(&wire, &mut Vec::new(), &mut Vec::new()),
            );
            let _ = writeln!(
                out,
                "| {} | `{}` | {then} | {} |",
                variant.value,
                variant.name,
                prose(variant.doc)
            );
        }
    }
}

fn error_codes(out: &mut String) {
    out.push_str("\n## Error codes\n\n");
    out.push_str(
        "Every response carries a code, and `Produce` and `Metadata` one per partition or stream. \
         The class says what a client does: `retryable` retries after a backoff, \
         `refresh_and_retry` refreshes metadata first, `throttled` waits for `retry_after_ms`, \
         and `fatal` gives up. A code is never renumbered or reused, and a client treats a code \
         it does not know as fatal.\n\n",
    );
    out.push_str("| Code | Name | Class | Meaning |\n|---:|---|---|---|\n");
    for code in ErrorCode::ALL {
        let class = code.class().map_or("", |class| class.name());
        let _ = writeln!(
            out,
            "| {} | `{}` | {} | {} |",
            code.get(),
            code.name().unwrap_or(""),
            if class.is_empty() {
                "success".to_owned()
            } else {
                format!("`{class}`")
            },
            prose(code.meaning().unwrap_or(""))
        );
    }
}

/// The table of a structure's fields, noting nested structures and
/// enumerations to describe later.
fn fields(
    out: &mut String,
    shape: &'static Shape,
    structs: &mut Vec<&'static Shape>,
    enums: &mut Vec<&'static EnumShape>,
) {
    if shape.fields.is_empty() {
        out.push_str("\nNo fields.\n");
        return;
    }
    out.push_str("\n| Field | Encoding | Meaning |\n|---|---|---|\n");
    for field in shape.fields {
        let _ = writeln!(
            out,
            "| `{}` | {} | {} |",
            field.name,
            encoding(&field.wire, structs, enums),
            prose(field.doc)
        );
    }
    for (tag, field) in shape.tagged {
        let _ = writeln!(
            out,
            "| `{}`, tag {tag} | {} | {} |",
            field.name,
            encoding(&field.wire, structs, enums),
            prose(field.doc)
        );
    }
}

fn encoding(
    wire: &Wire,
    structs: &mut Vec<&'static Shape>,
    enums: &mut Vec<&'static EnumShape>,
) -> String {
    match wire {
        Wire::Fixed(ty) => match ty.split_once(", ") {
            Some((ty, limit)) => format!("`{ty}`, {limit}"),
            None => format!("`{ty}`"),
        },
        Wire::Str => "`string`".to_owned(),
        Wire::Bytes => "`bytes`".to_owned(),
        Wire::Uid => "`uid`".to_owned(),
        Wire::Option(inner) => format!("optional {}", encoding(inner, structs, enums)),
        Wire::List(inner) => format!("list of {}", encoding(inner, structs, enums)),
        Wire::Struct(shape) => {
            if !structs.iter().any(|known| known.name == shape.name) {
                structs.push(shape);
            }
            format!("[`{}`](#{})", shape.name, shape.name.to_lowercase())
        }
        Wire::Enum(shape) => {
            if !enums.iter().any(|known| known.name == shape.name) {
                enums.push(shape);
            }
            format!("[`{}`](#{})", shape.name, shape.name.to_lowercase())
        }
    }
}

const fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Request => "Request",
        Kind::Response => "Response",
        Kind::Push => "Push",
        Kind::Cancel => "Cancel",
    }
}

/// A doc comment as one line of prose.
pub(super) fn prose(doc: &str) -> String {
    doc.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn mebibytes(bytes: u32) -> String {
    format!("{} MiB", bytes / (1024 * 1024))
}

#[test]
#[cfg_attr(miri, ignore = "reads the site's files")]
fn protocol_reference_is_current() {
    let page = page();
    if std::env::var_os("DERAS_UPDATE_REFERENCE").is_some() {
        std::fs::write(PATH, &page).unwrap();
    }
    let on_site = std::fs::read_to_string(PATH).unwrap_or_default();
    assert!(
        on_site == page,
        "{PATH} is out of date; regenerate it with \
         `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-proto protocol_reference`"
    );
}

#[test]
#[cfg_attr(miri, ignore = "builds a page of text, with nothing unsafe below it")]
fn the_reference_documents_every_api_message_and_code() {
    let page = page();
    for api in SUPPORTED {
        let name = api.key.name().unwrap();
        assert!(
            page.contains(&format!("| {} | [`{name}`]", api.key.get())),
            "{name}"
        );
        assert!(page.contains(&format!("\n### {name}\n")), "{name}");
    }
    for (_, _, wire) in messages() {
        let Wire::Struct(shape) = wire else {
            panic!("a message is a structure")
        };
        assert!(
            page.contains(&format!("`{}`, version 0.", shape.name)),
            "{}",
            shape.name
        );
    }
    for code in ErrorCode::ALL {
        assert!(page.contains(&format!("| {} | `{}` |", code.get(), code.name().unwrap())));
    }
    for name in [
        "ApiVersions",
        "Status",
        "StreamDescription",
        "ProducerIdentity",
        "Position",
        "StreamRef",
        "Acks",
    ] {
        assert!(page.contains(&format!("\n### {name}\n")), "{name}");
    }
    assert!(page.contains("| `echo` | `u64` | Any value; the response echoes it. |"));
    assert!(page.contains("| `id` | `u64`, at most 2^63 - 1 | The ID. |"));
    assert!(page.contains("| `filter` | optional `string` |"));
    assert!(page.contains("| `partitions` | list of [`ProducePartition`](#producepartition) |"));
    assert!(page.contains("| 0 | `Offset` | `u64` | At this offset. |"));
    assert!(page.contains("| 2 | `Earliest` | nothing |"));
    assert!(page.contains("framing version 0."));
    assert!(page.contains("16 MiB by default"));
    assert!(page.contains("at most 1 MiB."));
    assert!(page.contains("| 0 | `none` | success | Success. |"));
}
