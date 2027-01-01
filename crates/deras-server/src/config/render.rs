// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `config show`, its JSON form, the JSON outcome of `config validate`, and
//! the configuration reference, all written from the option table.

use std::fmt::Write as _;
use std::num::NonZeroUsize;
use std::path::Path;

use deras_term::{Painter, Style, json};

use super::options::{
    CACHE_BYTES, MAX_CONTROL_PLANE_CORES, MAX_DRAIN_TIMEOUT_MS, MAX_SHARDS, OPTIONS, SHARDS,
    SHARED_CORES_UP_TO, Spec, Value,
};
use super::{CacheSize, Config, Loaded, Node, Problem, Shards, Source};

/// The configuration as TOML. With `effective`, every option, each with the
/// source of its value in a comment and the shard count resolved for this
/// machine; without, only the options that something sets. Comments are
/// dimmed when `painter` colors.
pub(crate) fn show(loaded: &Loaded, effective: bool, painter: Painter) -> String {
    let mut out = String::new();
    let head = match (&loaded.file, effective) {
        (Some(path), true) => format!(
            "# Effective configuration, with configuration file {}.",
            path.display()
        ),
        (None, true) => String::from("# Effective configuration, without a configuration file."),
        (Some(path), false) => format!(
            "# Options set by configuration file {}, the environment, or flags.",
            path.display()
        ),
        (None, false) => String::from("# Options set by the environment or flags."),
    };
    let _ = writeln!(out, "{}", painter.paint(Style::Muted, &head));
    let _ = writeln!(
        out,
        "{}",
        painter.paint(
            Style::Muted,
            "# Each comment says where the value came from."
        )
    );
    let mut section = None;
    let mut listed_any = false;
    for row in rows(loaded, effective) {
        if row.spec.section() != section {
            section = row.spec.section();
            if let Some(name) = section {
                let _ = writeln!(out, "\n[{name}]");
            }
        }
        let origin = match &row.note {
            Some(note) => format!("# {note}; {}", row.source),
            None => format!("# {}", row.source),
        };
        let _ = writeln!(
            out,
            "{} = {}  {}",
            row.spec.name(),
            painter.plain(&row.value.to_string()),
            painter.paint(Style::Muted, &origin)
        );
        listed_any = true;
    }
    if !listed_any {
        let _ = writeln!(
            out,
            "{}",
            painter.paint(
                Style::Muted,
                "# Nothing is set, so every option has its default."
            )
        );
    }
    out
}

/// The configuration as one JSON document, `kind` `config`. Fields: `file`
/// (the configuration file or `null`), `effective`, and `options`, each with
/// `key`, `value` (a string or a number), `source`, and `note` (why the value
/// is what it is, or `null`).
pub(crate) fn show_json(loaded: &Loaded, effective: bool) -> String {
    json::document("config", 1, |doc| {
        doc.opt_str(
            "file",
            loaded.file.as_deref().map(Path::to_string_lossy).as_deref(),
        );
        doc.bool("effective", effective);
        let mut options = doc.array("options");
        for row in rows(loaded, effective) {
            let mut option = options.object();
            option.str("key", row.spec.key);
            match &row.value {
                Value::String(text) => option.str("value", text),
                Value::Integer(n) => option.uint("value", *n),
            }
            source_json(&mut option, Some(row.source));
            option.opt_str("note", row.note.as_deref());
        }
    })
}

/// The outcome of checking a configuration as one JSON document, `kind`
/// `config_validation`. Fields: `valid`, `file` (the configuration file or
/// `null`), and `errors` and `warnings`, each a list of problems with
/// `option` (the key or `null`), `source` (or `null`), `message`, and `fix`.
pub(crate) fn validation_json(
    file: Option<&Path>,
    errors: &[Problem],
    warnings: &[Problem],
) -> String {
    json::document("config_validation", 1, |doc| {
        doc.bool("valid", errors.is_empty());
        doc.opt_str("file", file.map(Path::to_string_lossy).as_deref());
        for (key, problems) in [("errors", errors), ("warnings", warnings)] {
            let mut list = doc.array(key);
            for problem in problems {
                let mut item = list.object();
                item.opt_str("option", problem.option.as_deref());
                source_json(&mut item, problem.source.as_ref());
                item.str("message", &problem.what);
                item.str("fix", &problem.fix);
            }
        }
    })
}

/// Writes `source` as an object with a `type`: `default`, `file` (with
/// `path` and `line`), `environment` or `flag` (with `name`), or `null`.
fn source_json(object: &mut json::Object<'_>, source: Option<&Source>) {
    let Some(source) = source else {
        object.null("source");
        return;
    };
    let mut out = object.object("source");
    match source {
        Source::Default => out.str("type", "default"),
        Source::File { path, line } => {
            out.str("type", "file");
            out.str("path", &path.to_string_lossy());
            out.uint("line", u64::try_from(*line).unwrap_or(u64::MAX));
        }
        Source::Env(name) => {
            out.str("type", "environment");
            out.str("name", name);
        }
        Source::Flag(flag) => {
            out.str("type", "flag");
            out.str("name", flag);
        }
    }
}

/// One option as `config show` lists it.
struct Row<'a> {
    spec: &'static Spec,
    value: Value,
    source: &'a Source,
    /// Why the value is what it is, when that is not obvious.
    note: Option<String>,
}

/// The options `config show` lists, in table order: all of them with
/// `effective`, with the shard count resolved; otherwise those not at their
/// default.
fn rows(loaded: &Loaded, effective: bool) -> impl Iterator<Item = Row<'_>> {
    OPTIONS.iter().filter_map(move |spec| {
        let (mut value, source) = (spec.get)(&loaded.config);
        if !effective && *source == Source::Default {
            return None;
        }
        let mut note = None;
        if effective && spec.key == SHARDS {
            value = Value::Integer(u64::try_from(loaded.node.shards).unwrap_or(u64::MAX));
            if loaded.config.shards.value == Shards::Auto {
                note = Some(shards_reason(&loaded.config, loaded.node.cores));
            }
        }
        if effective && spec.key == CACHE_BYTES {
            value = Value::Integer(loaded.node.cache_bytes);
            if loaded.config.cache.value == CacheSize::Auto {
                note = Some(cache_reason(&loaded.node));
            }
        }
        Some(Row {
            spec,
            value,
            source,
            note,
        })
    })
}

/// Why `"auto"` gives the shard count it does on a machine with `cores` CPUs.
pub(crate) fn shards_reason(config: &Config, cores: NonZeroUsize) -> String {
    let count = config.shard_count(cores);
    let cores = cores.get();
    let reserved = config.control_plane_cores.value;
    if cores <= SHARED_CORES_UP_TO {
        format!("auto: {cores} CPUs, shared with the control plane")
    } else if count == MAX_SHARDS {
        format!("auto: {cores} CPUs, {reserved} for the control plane, capped at {MAX_SHARDS}")
    } else if cores <= reserved {
        format!("auto: {cores} CPUs, all {reserved} asked for the control plane, so 1 shard")
    } else {
        format!("auto: {cores} CPUs, {reserved} for the control plane")
    }
}

/// Why `"auto"` gives the caches what it does on this machine.
pub(crate) fn cache_reason(node: &Node) -> String {
    match node.memory {
        Some(memory) if memory / 4 == node.cache_bytes => {
            format!("auto: a quarter of {} MiB of memory", memory >> 20)
        }
        Some(memory) => format!(
            "auto: the least {} shards take, of {} MiB of memory",
            node.shards,
            memory >> 20
        ),
        None => String::from("auto: 128 MiB for each shard"),
    }
}

/// The configuration reference page of the documentation site, in Markdown.
/// `site/content/docs/reference/configuration.md` is this output; a test
/// fails when it is out of date.
pub(crate) fn reference() -> String {
    let mut out = String::from(REFERENCE_HEAD);
    let _ = writeln!(out, "## Example\n\nEvery option at its default:\n\n```toml");
    let mut section = None;
    for spec in &OPTIONS {
        if spec.section() != section {
            section = spec.section();
            if let Some(name) = section {
                let _ = writeln!(out, "\n[{name}]");
            }
        }
        let _ = writeln!(out, "{} = {}", spec.name(), spec.default);
    }
    let _ = writeln!(out, "```");
    for spec in &OPTIONS {
        option(&mut out, spec);
    }
    let _ = writeln!(
        out,
        "\n## Limits\n\nAt most {MAX_SHARDS} shards, {MAX_CONTROL_PLANE_CORES} control-plane \
         cores, and a drain of {MAX_DRAIN_TIMEOUT_MS} ms. Up to {SHARED_CORES_UP_TO} CPUs, \
         shards and the control plane share every core. A configuration file may be at most \
         {} bytes.",
        super::MAX_FILE_BYTES
    );
    out
}

fn option(out: &mut String, spec: &Spec) {
    let _ = writeln!(out, "\n## `{}`\n\n{}\n", spec.key, spec.doc);
    let _ = writeln!(out, "| | |\n|---|---|");
    let _ = writeln!(out, "| Type | {} |", spec.kind.name());
    let _ = writeln!(out, "| Default | `{}` |", spec.default);
    let _ = writeln!(out, "| Accepts | {} |", spec.expected);
    let _ = writeln!(out, "| Environment | `{}` |", spec.env);
    match spec.flag {
        Some(flag) => {
            let _ = writeln!(out, "| Flag | `{flag} {}` |", spec.metavar);
        }
        None => {
            let _ = writeln!(out, "| Flag | none |");
        }
    }
}

const REFERENCE_HEAD: &str = "+++
title = \"Configuration\"
description = \"Every option of the node configuration: what it does, its default, and how to set it.\"
weight = 1
+++

<!-- Generated from crates/deras-server/src/config/options.rs by `cargo run -p deras-server -- config reference`. Do not edit by hand. -->

A node reads its static configuration once, at start. Cluster and stream settings live in the metadata log instead and change without a restart.

## How a value is chosen

Every option has a default, so a node starts with no configuration at all. Each of these overrides the one before it:

1. The TOML file given with `--config PATH` or the `DERAS_CONFIG` environment variable. There is no default path: without either, no file is read.
2. The option's environment variable: `DERAS_` followed by the key in upper case, with `_` in place of `.`. `runtime.shards` is `DERAS_RUNTIME_SHARDS`.
3. The option's command-line flag, for the options that have one.

The node checks the whole configuration before it touches the data directory. If anything is wrong, it lists every problem, each with the option, where the bad value came from, and how to fix it, then exits with status 78 without creating or writing a file. Unknown keys in the file are errors, and so is a quoted key with a dot, such as `\"runtime.shards\"`: TOML reads it as one key, not as `shards` in the table `runtime`. An unknown `DERAS_*` variable only gets a warning, since other tools may share the prefix.

```sh
# Check the file, without starting the node.
deras config validate --config deras.toml
# Print every value and where it came from.
deras config show --effective --config deras.toml
# The same for a script, as one line of JSON.
deras config show --effective --config deras.toml --output json
```

## JSON output

With `--output json`, both commands print one JSON document on one line, following the [command output](@/docs/reference/command-output.md) rules. A `source` is an object whose `type` is `default`, `file` (with `path` and `line`), `environment`, or `flag` (both with `name`), or `null` when a problem has no single source.

`config show` prints a document of kind `config`: `file` (the configuration file, or `null`), `effective`, and `options`, each with `key`, `value` (a string or a number, as in the file), `source`, and `note` (why the value is what it is, such as how `\"auto\"` sized the shards, or `null`).

`config validate` prints a document of kind `config_validation`: `valid`, `file`, and the lists `errors` and `warnings`, each problem with `option` (its key, or `null`), `source`, `message`, and `fix`. An invalid configuration still exits with status 78. `config show` prints the same document, instead of its own, when the configuration is invalid.

```json
{\"kind\":\"config_validation\",\"schema\":1,\"valid\":false,\"file\":\"deras.toml\",\"errors\":[{\"option\":\"runtime.shards\",\"source\":{\"type\":\"file\",\"path\":\"deras.toml\",\"line\":3},\"message\":\"`0` is not accepted\",\"fix\":\"set it to \\\"auto\\\" or a whole number from 1 to 1024\"}],\"warnings\":[]}
```

";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ConfigFile, Inputs, load};

    fn loaded(env: &[(&str, &str)], cores: usize) -> Loaded {
        let env: Vec<_> = env
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect();
        load(&Inputs {
            file: None,
            env: &env,
            flags: &[],
            cores: NonZeroUsize::new(cores).unwrap(),
            memory: Some(16 << 30),
        })
        .unwrap()
    }

    #[test]
    fn effective_lists_every_option_with_its_source() {
        let loaded = loaded(&[("DERAS_RUNTIME_DRIVER", "polling")], 8);
        insta::assert_snapshot!(show(&loaded, true, Painter::PLAIN), @r#"
        # Effective configuration, without a configuration file.
        # Each comment says where the value came from.
        data_dir = "deras-data"  # default

        [listen]
        native = "127.0.0.1:7400"  # default

        [runtime]
        shards = 6  # auto: 8 CPUs, 2 for the control plane; default
        control_plane_cores = 2  # default
        driver = "polling"  # environment variable DERAS_RUNTIME_DRIVER
        drain_timeout_ms = 5000  # default

        [storage]
        disk_reserve_percent = 5  # default
        disk_check_interval_ms = 1000  # default
        cache_bytes = 4294967296  # auto: a quarter of 16384 MiB of memory; default
        scrub_bytes_per_sec = 8388608  # default
        "#);
    }

    #[test]
    fn show_lists_only_what_is_set() {
        let loaded = loaded(&[("DERAS_RUNTIME_SHARDS", "3")], 8);
        insta::assert_snapshot!(show(&loaded, false, Painter::PLAIN), @r#"
        # Options set by the environment or flags.
        # Each comment says where the value came from.

        [runtime]
        shards = 3  # environment variable DERAS_RUNTIME_SHARDS
        "#);
        let set = loaded.config.clone();
        assert_eq!(
            set.shards.value,
            Shards::Count(NonZeroUsize::new(3).unwrap())
        );
    }

    #[test]
    fn a_fixed_shard_count_is_shown_without_a_reason() {
        let loaded = loaded(&[("DERAS_RUNTIME_SHARDS", "3")], 8);
        assert!(
            show(&loaded, true, Painter::PLAIN)
                .contains("shards = 3  # environment variable DERAS_RUNTIME_SHARDS\n")
        );
    }

    #[test]
    fn show_says_when_nothing_is_set() {
        insta::assert_snapshot!(show(&loaded(&[], 8), false, Painter::PLAIN), @"
        # Options set by the environment or flags.
        # Each comment says where the value came from.
        # Nothing is set, so every option has its default.
        ");
    }

    #[test]
    fn show_names_the_file() {
        let mut loaded = loaded(&[], 2);
        loaded.file = Some("/etc/deras/deras.toml".into());
        assert!(show(&loaded, true, Painter::PLAIN).starts_with(
            "# Effective configuration, with configuration file /etc/deras/deras.toml.\n"
        ));
        assert!(show(&loaded, false, Painter::PLAIN).starts_with(
            "# Options set by configuration file /etc/deras/deras.toml, the environment, or flags.\n"
        ));
    }

    #[test]
    fn every_shard_reason() {
        let reason = |env: &[(&str, &str)], cores| {
            let loaded = loaded(env, cores);
            shards_reason(&loaded.config, loaded.node.cores)
        };
        assert_eq!(
            reason(&[], 4),
            "auto: 4 CPUs, shared with the control plane"
        );
        assert_eq!(reason(&[], 5), "auto: 5 CPUs, 2 for the control plane");
        assert_eq!(
            reason(&[], 2000),
            "auto: 2000 CPUs, 2 for the control plane, capped at 1024"
        );
        assert_eq!(
            reason(&[("DERAS_RUNTIME_CONTROL_PLANE_CORES", "6")], 6),
            "auto: 6 CPUs, all 6 asked for the control plane, so 1 shard"
        );
        assert_eq!(
            reason(&[("DERAS_RUNTIME_CONTROL_PLANE_CORES", "8")], 6),
            "auto: 6 CPUs, all 8 asked for the control plane, so 1 shard"
        );
        assert_eq!(
            reason(&[("DERAS_RUNTIME_CONTROL_PLANE_CORES", "4")], 6),
            "auto: 6 CPUs, 4 for the control plane"
        );
    }

    /// The site's configuration reference is generated; regenerate it with
    /// `cargo run -p deras-server -- config reference > site/content/docs/reference/configuration.md`.
    #[test]
    fn auto_explains_the_caches() {
        let node = |memory, cache_bytes| Node {
            memory,
            cache_bytes,
            ..loaded(&[("DERAS_RUNTIME_SHARDS", "2")], 8).node
        };
        assert_eq!(
            cache_reason(&node(Some(8 << 30), 2 << 30)),
            "auto: a quarter of 8192 MiB of memory"
        );
        assert_eq!(
            cache_reason(&node(Some(100 << 20), 32 << 20)),
            "auto: the least 2 shards take, of 100 MiB of memory"
        );
        assert_eq!(
            cache_reason(&node(None, 256 << 20)),
            "auto: 128 MiB for each shard"
        );
    }

    #[test]
    fn site_reference_is_current() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../site/content/docs/reference/configuration.md"
        );
        let on_site = std::fs::read_to_string(path).unwrap_or_default();
        assert!(
            on_site == reference(),
            "{path} is out of date; regenerate it with `cargo run -p deras-server -- config \
             reference > site/content/docs/reference/configuration.md`"
        );
    }

    /// The JSON example in the reference is real output.
    #[test]
    fn reference_json_example_is_current() {
        let file = ConfigFile {
            path: "deras.toml".into(),
            text: String::from("data_dir = \"d\"\n[runtime]\nshards = 0\n"),
        };
        let invalid = load(&Inputs {
            file: Some(&file),
            env: &[],
            flags: &[],
            cores: NonZeroUsize::MIN,
            memory: Some(16 << 30),
        })
        .unwrap_err();
        let doc = validation_json(Some(&file.path), &invalid.problems, &invalid.warnings);
        let example = format!("```json\n{doc}```\n");
        assert!(reference().contains(&example), "{doc}");
    }

    #[test]
    fn reference_documents_every_option() {
        let page = reference();
        for spec in &OPTIONS {
            assert!(page.contains(&format!("\n## `{}`\n\n{}\n", spec.key, spec.doc)));
            assert!(page.contains(&format!("| Environment | `{}` |", spec.env)));
            assert!(page.contains(&format!("| Default | `{}` |", spec.default)));
        }
        assert!(page.contains("| Flag | `--shards N` |"));
        assert!(page.contains("| Flag | none |"));
        assert!(page.contains("\n[runtime]\nshards = \"auto\"\n"));
        assert!(page.contains("At most 1024 shards, 64 control-plane cores"));
    }
}
