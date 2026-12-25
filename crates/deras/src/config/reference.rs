// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The options page of the documentation site, made from the table of
//! options, so the two cannot drift apart.

use std::fmt::Write as _;

use super::options::{OPTIONS, Spec, env_name};
use super::resolve::preset_options;
use super::{ByteSize, Config, Preset};

/// The site's reference of the SDK's options in Markdown.
/// `site/content/docs/reference/sdk-options.md` is this output; a test fails
/// when it is out of date.
fn page() -> String {
    let mut out = String::from(HEAD);
    let defaults = Config::defaults();
    let presets = [
        ("low_latency", Preset::LowLatency),
        ("high_throughput", Preset::HighThroughput),
    ]
    .map(|(name, preset)| {
        let options = Config {
            producer: preset_options(preset),
            ..Config::default()
        };
        (name, options)
    });
    for (title, prefix) in [
        ("Client", None),
        ("Producer", Some("producer.")),
        ("Consumer", Some("consumer.")),
        ("Queue consumer", Some("queue.")),
    ] {
        let _ = writeln!(out, "## {title}\n");
        let of_part = |option: &&Spec| match prefix {
            Some(prefix) => option.name.starts_with(prefix),
            None => !option.name.contains('.'),
        };
        for option in OPTIONS.iter().filter(of_part) {
            let doc: String = option.doc.concat();
            let _ = write!(
                out,
                "### `{name}`\n\n{doc}\n\n| | |\n|---|---|\n| Accepts | {accepts} |\n| Default | \
                 {default} |\n",
                name = option.name,
                doc = doc.trim(),
                accepts = accepts(option),
                default = (option.get)(&defaults)
                    .map_or_else(|| "none".to_owned(), |value| readable(option.name, &value)),
            );
            for (preset, options) in &presets {
                if let Some(value) = (option.get)(options) {
                    let value = readable(option.name, &value);
                    let _ = writeln!(out, "| With `{preset}` | {value} |");
                }
            }
            let _ = writeln!(out, "| Environment | `{}` |\n", env_name(option.name));
        }
    }
    out.truncate(out.trim_end().len());
    out.push('\n');
    out
}

/// The values an option takes.
fn accepts(option: &Spec) -> &'static str {
    match option.kind {
        "Vec<String>" => "a list of `host:port`; in the environment, separated by commas",
        "String" => "text",
        "bool" => "`true` or `false`",
        "u64" | "u32" => "a whole number",
        "Preset" => "`default`, `low_latency` or `high_throughput`",
        "Acks" => {
            "`none` (once it left the client), `leader` (once the partition's leader has it on \
             disk) or `quorum` (once a majority of its replicas do)"
        }
        "Compression" => "`none`, `lz4` or `zstd`",
        "OnBufferFull" => "`block` (wait up to `producer.max_block_ms`) or `error` (fail at once)",
        "Partitioner" => {
            "`key_hash` (one key, one partition; without a key, a batch each in turn) or \
             `round_robin`"
        }
        "AckMode" => "`auto` (by what the handler returns) or `manual` (the handler settles it)",
        "OnDecodeError" => "`reject` (to the dead-letter stream) or `retry` (again after a wait)",
        other => panic!("the reference does not say what `{other}` takes"),
    }
}

/// A value with the unit people think in next to it.
fn readable(name: &str, value: &str) -> String {
    let Ok(number) = value.parse::<u64>() else {
        return format!("`{value}`");
    };
    if name.contains("bytes") {
        return format!("`{value}` ({})", ByteSize::bytes(number));
    }
    if name.ends_with("_ms") && number >= 1000 && number.is_multiple_of(1000) {
        return format!("`{value}` ({} s)", number / 1000);
    }
    format!("`{value}`")
}

const HEAD: &str = "+++
title = \"SDK options\"
description = \"Every option of the Rust SDK: what it does, its default, what the presets change, and how to set it.\"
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
client_id = \"billing-1\"

[producer]
preset = \"high_throughput\"
delivery_timeout_ms = 60000

[consumer]
max_in_flight_bytes = 4194304
```

";

/// Regenerate with `DERAS_UPDATE_REFERENCE=1 cargo test -p deras`.
#[test]
fn site_page_is_current() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../site/content/docs/reference/sdk-options.md"
    );
    let page = page();
    if std::env::var_os("DERAS_UPDATE_REFERENCE").is_some() {
        std::fs::write(path, &page).unwrap();
    }
    let on_site = std::fs::read_to_string(path).unwrap_or_default();
    assert!(
        on_site == page,
        "{path} is out of date; regenerate it with \
         `DERAS_UPDATE_REFERENCE=1 cargo test -p deras`"
    );
}

#[test]
fn the_values_it_names_are_taken() {
    for option in OPTIONS {
        let text = accepts(option);
        for value in text.split('`').skip(1).step_by(2) {
            if ["host:port", "producer.max_block_ms"].contains(&value) {
                continue;
            }
            (option.set)(&mut Config::default(), value).unwrap();
        }
    }
}

#[test]
fn the_file_in_it_is_valid() {
    let page = page();
    let (_, rest) = page.split_once("```toml\n").unwrap();
    let (file, _) = rest.split_once("```").unwrap();
    let config = Config::from_toml(file).unwrap();
    assert_eq!(config.consumer.max_in_flight_bytes, Some(4 << 20));
}
