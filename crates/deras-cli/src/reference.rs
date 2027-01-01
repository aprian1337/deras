// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The command reference of the documentation site.

use std::fmt::Write as _;

use crate::cli::definition;
use crate::help::{examples, sections, shown, usage};

const HEAD: &str = "+++
title = \"Commands\"
description = \"Every command of deras: what it does, what it takes, and what it prints for scripts.\"
weight = 1
+++

<!-- Generated from crates/deras-cli by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-cli`. Do not edit by hand. -->

`deras` is one program: it runs a node, and it creates, writes, and reads streams on one. `deras COMMAND --help` prints what this page says about a command.

";

const JSON: &str = "## JSON output

With `--output json` a command prints one document per line. All of them follow the rules in [Command output](@/docs/reference/command-output.md).

| `kind` | Printed by | Fields |
|---|---|---|
| `dev_node` | `deras dev`, once the node is ready | `url`; `sample_stream`, or `null` with `--no-sample` |
| `stream` | `deras stream create`, `describe`, `alter` | `name`, `id`, `subjects`; `settings`, each with `name`, `value`, and `source` (`default`, `node`, or `stream`); `partitions`, each with `partition`, `start_offset`, and `end_offset`, the offset the next record gets |
| `stream_list` | `deras stream list` | `streams`, each with `name`, `id`, `partitions`, and `subjects` |
| `stream_purged` | `deras stream purge` | `name`; `partitions`, each with `partition`, `before`, the offset before which records went, `start_offset`, the first one left, and `records`, how many went, if the partition counts them |
| `stream_deleted` | `deras stream delete` | `name` |
| `produced` | `deras produce`, once every record is on disk | `stream`, `records`; `partitions`, each with `partition`, `records`, `first_offset`, and `last_offset` |
| `record` | `deras consume` and `deras tail`, one for each record | `stream`, `partition`, `offset`, `timestamp_ms`, `subject`, `key`, `value`, `headers`, each with `name` and `value` |
| `tune` | `deras tune` | `improve`, the number of checks to improve; `checks`, each with `check`, `status` (`ok`, `improve`, or `unknown`), `found`, `fix`, and `applies`, whether `--apply` can do it |
| `tune_files` | `deras tune --apply` and `--revert` | `action` (`written` or `removed`); `files` |
| `io_profile` | `deras tune --disk` | `path`, `disk`; `read` and `write`, each with `bytes_per_second` and `iops`; `sync_us` |
| `version` | `deras version` | `version` |
| `version_check` | `deras version --check` | `version`, `latest`, `update_available`, `severity` (`feature`, `bugfix`, `data-loss`, or `security`), `supported`, `supported_until`, and `summary` and `notes` of the latest release |
| `upgrade` | `deras upgrade` | `from`, `to`, or `null` when there is no newer release, and `done`, which is `false` with `--dry-run` |

A `key` or `value` that is not UTF-8 text is `null`, and `key_base64` or `value_base64` holds its bytes. Otherwise those are `null`.
";

const CONNECTION: &str = "## Connection options

The commands that talk to a node take these as well. Without them they talk to a node on this machine.

";

/// The site's command reference in Markdown:
/// `site/content/docs/reference/commands.md` is this output; a test fails
/// when it is out of date.
pub(crate) fn page() -> String {
    let mut out = String::from(HEAD);
    let root = definition();
    describe(&mut out, &root, "deras");
    out.push_str(CONNECTION);
    let consume = shown(&root).find(|command| command.get_name() == "consume");
    for section in consume.map_or_default(sections) {
        if section.title == "Connection" {
            let rows = section.rows.into_iter();
            let rows = rows.map(|(name, what)| (format!("`{name}`"), what));
            table(&mut out, "Option", rows);
        }
    }
    out.push_str(JSON);
    out
}

fn describe(out: &mut String, command: &clap::Command, path: &str) {
    if path != "deras" {
        let level = "#".repeat(path.split(' ').count());
        let _ = writeln!(out, "{level} {path}\n");
        if let Some(about) = command.get_about() {
            let _ = writeln!(out, "{}.\n", about.to_string().trim_end_matches('.'));
        }
        if let "deras start" | "deras config" = path {
            let what = match path {
                "deras start" => "`deras start` takes",
                _ => {
                    "`deras config validate` checks it, `deras config show` prints what is set, and `deras config show --effective` every option with where its value came from. They take"
                }
            };
            let _ = writeln!(
                out,
                "{what} every option of the node's configuration as a flag. [Configuration](@/docs/reference/configuration.md) lists them.\n"
            );
            return;
        }
        let _ = writeln!(out, "```text\n{}\n```\n", usage(command, path));
        let examples = examples(path);
        if !examples.is_empty() {
            out.push_str("```sh\n");
            for (example, what) in examples {
                let _ = writeln!(out, "# {what}\n{example}");
            }
            out.push_str("```\n\n");
        }
    }
    for section in sections(command) {
        let first = match section.title.as_str() {
            "Commands" => "Command",
            "Arguments" => "Argument",
            // Said once, at the top.
            "Every command" if path != "deras" => continue,
            "Every command" => "Option of every command",
            // Said once, after the commands.
            "Connection" => {
                out.push_str("It also takes the [connection options](#connection-options).\n\n");
                continue;
            }
            _ => "Option",
        };
        let rows = section.rows.into_iter().map(|(name, what)| {
            let name = if first == "Command" {
                let anchor = format!("{path} {name}").replace(' ', "-");
                format!("[`{path} {name}`](#{anchor})")
            } else {
                format!("`{name}`")
            };
            (name, what)
        });
        table(out, first, rows);
    }
    for sub in shown(command) {
        describe(out, sub, &format!("{path} {}", sub.get_name()));
    }
}

fn table(out: &mut String, first: &str, rows: impl IntoIterator<Item = (String, String)>) {
    let _ = writeln!(out, "| {first} | |\n|---|---|");
    for (name, what) in rows {
        let _ = writeln!(
            out,
            "| {name} | {} |",
            capitalized(&what).replace('|', "\\|")
        );
    }
    out.push('\n');
}

fn capitalized(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regenerate with `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-cli`.
    #[test]
    fn site_page_is_current() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../site/content/docs/reference/commands.md"
        );
        let page = page();
        if std::env::var_os("DERAS_UPDATE_REFERENCE").is_some() {
            std::fs::write(path, &page).unwrap();
        }
        let on_site = std::fs::read_to_string(path).unwrap_or_default();
        assert!(
            on_site == page,
            "{path} is out of date; regenerate it with \
             `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-cli`"
        );
    }
}
