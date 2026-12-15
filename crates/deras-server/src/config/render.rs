// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `config show` and the configuration reference, both written from the
//! option table.

use std::fmt::Write as _;
use std::num::NonZeroUsize;

use super::options::{
    MAX_CONTROL_PLANE_CORES, MAX_DRAIN_TIMEOUT_MS, MAX_SHARDS, OPTIONS, SHARDS, SHARED_CORES_UP_TO,
    Spec,
};
use super::{Config, Loaded, Shards, Source};

/// The configuration as TOML. With `effective`, every option, each with the
/// source of its value in a comment and the shard count resolved for this
/// machine; without, only the options that something sets.
pub(crate) fn show(loaded: &Loaded, effective: bool) -> String {
    let mut out = String::new();
    let _ = match (&loaded.file, effective) {
        (Some(path), true) => writeln!(
            out,
            "# Effective configuration, with configuration file {}.",
            path.display()
        ),
        (None, true) => writeln!(
            out,
            "# Effective configuration, without a configuration file."
        ),
        (Some(path), false) => writeln!(
            out,
            "# Options set by configuration file {}, the environment, or flags.",
            path.display()
        ),
        (None, false) => writeln!(out, "# Options set by the environment or flags."),
    };
    let _ = writeln!(out, "# Each comment says where the value came from.");
    let mut section = None;
    let mut listed_any = false;
    for spec in &OPTIONS {
        let (mut value, source) = (spec.get)(&loaded.config);
        if !effective && *source == Source::Default {
            continue;
        }
        let mut origin = source.to_string();
        if effective && spec.key == SHARDS {
            value = loaded.node.shards.to_string();
            if loaded.config.shards.value == Shards::Auto {
                origin = format!(
                    "{}; {origin}",
                    shards_reason(&loaded.config, loaded.node.cores)
                );
            }
        }
        if spec.section() != section {
            section = spec.section();
            if let Some(name) = section {
                let _ = writeln!(out, "\n[{name}]");
            }
        }
        let _ = writeln!(out, "{} = {value}  # {origin}", spec.name());
        listed_any = true;
    }
    if !listed_any {
        let _ = writeln!(out, "# Nothing is set, so every option has its default.");
    }
    out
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

The node checks the whole configuration before it touches the data directory. If anything is wrong, it lists every problem, each with the option, where the bad value came from, and how to fix it, then exits with status 78 without creating or writing a file. Unknown keys in the file are errors. An unknown `DERAS_*` variable only gets a warning, since other tools may share the prefix.

```sh
# Check the file, without starting the node.
deras-server config validate --config deras.toml
# Print every value and where it came from.
deras-server config show --effective --config deras.toml
```

";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Inputs, load};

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
        })
        .unwrap()
    }

    #[test]
    fn effective_lists_every_option_with_its_source() {
        let loaded = loaded(&[("DERAS_RUNTIME_DRIVER", "polling")], 8);
        insta::assert_snapshot!(show(&loaded, true), @r#"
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
        "#);
    }

    #[test]
    fn show_lists_only_what_is_set() {
        let loaded = loaded(&[("DERAS_RUNTIME_SHARDS", "3")], 8);
        insta::assert_snapshot!(show(&loaded, false), @r#"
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
            show(&loaded, true)
                .contains("shards = 3  # environment variable DERAS_RUNTIME_SHARDS\n")
        );
    }

    #[test]
    fn show_says_when_nothing_is_set() {
        insta::assert_snapshot!(show(&loaded(&[], 8), false), @"
        # Options set by the environment or flags.
        # Each comment says where the value came from.
        # Nothing is set, so every option has its default.
        ");
    }

    #[test]
    fn show_names_the_file() {
        let mut loaded = loaded(&[], 2);
        loaded.file = Some("/etc/deras/deras.toml".into());
        assert!(show(&loaded, true).starts_with(
            "# Effective configuration, with configuration file /etc/deras/deras.toml.\n"
        ));
        assert!(show(&loaded, false).starts_with(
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
