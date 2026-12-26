// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The help text of every command, and what is said about a command line
//! that is wrong. Both read the definitions in [`crate::cli`].

use std::fmt::Write as _;

use clap::error::{ContextKind, ContextValue, ErrorKind};
use clap::{Arg, ArgAction};
use deras_term::{Diagnostic, Exit, Painter, Style, Table};

/// The two or three commands people run most, for the command at `path`.
pub(crate) fn examples(path: &str) -> &'static [(&'static str, &'static str)] {
    match path {
        "deras" => &[
            ("deras dev", "run a node to try things on"),
            ("deras produce sample hello", "write a record"),
            ("deras tail sample", "watch records arrive"),
        ],
        "deras dev" => &[
            ("deras dev", "a node on port 7400"),
            ("deras dev --listen 127.0.0.1:0", "on a free port"),
            ("deras dev --data-dir ./data", "keep the data"),
        ],
        "deras stream" | "deras stream create" => &[
            ("deras stream create orders", "a stream with one partition"),
            (
                "deras stream create orders --partitions 6 --set retention_ms=86400000",
                "six, kept for a day",
            ),
        ],
        "deras stream alter" => &[
            (
                "deras stream alter orders --set retention_ms=3600000",
                "keep an hour",
            ),
            (
                "deras stream alter orders --reset retention_ms",
                "back to the default",
            ),
        ],
        "deras produce" => &[
            ("deras produce orders '{\"id\":7}'", "one record"),
            (
                "deras produce orders --file orders.jsonl",
                "one for each line",
            ),
            (
                "deras produce orders --key-separator : < pairs.txt",
                "with a key for each",
            ),
        ],
        "deras consume" => &[
            ("deras consume orders", "everything there is"),
            (
                "deras consume orders --from 15m --follow",
                "the last 15 minutes, and on",
            ),
            (
                "deras consume orders --filter 'orders.eu.*' -n 10",
                "ten that match",
            ),
            (
                "deras consume orders --group billing",
                "as a member of a consumer group",
            ),
        ],
        "deras tail" => &[
            ("deras tail orders", "the last ten, and on"),
            ("deras tail orders -v", "with offset, time, and key"),
        ],
        "deras tune" => &[
            ("deras tune", "check, and change nothing"),
            ("sudo deras tune --apply", "write the fixes"),
            (
                "sudo -u deras deras tune --disk",
                "measure the data directory's disk",
            ),
        ],
        "deras version" => &[("deras version --check", "is there a newer one?")],
        "deras upgrade" => &[
            ("deras upgrade --dry-run", "what would change"),
            ("deras upgrade", "install the newest release"),
        ],
        _ => queue_examples(path),
    }
}

fn queue_examples(path: &str) -> &'static [(&'static str, &'static str)] {
    match path {
        "deras queue" | "deras queue create" => &[
            ("deras queue create emails", "a queue with one partition"),
            (
                "deras queue create emails --partitions 6 --set max_deliveries=5",
                "six, and five tries for each message",
            ),
        ],
        "deras queue describe" => &[(
            "deras queue describe emails",
            "how many wait, and since when",
        )],
        "deras queue consume" => &[
            ("deras queue consume emails", "every message that is ready"),
            (
                "deras queue consume emails -n 1 -v",
                "one, with its key and time",
            ),
            (
                "deras queue consume emails -n 1 --reject 'no address'",
                "one that can never succeed",
            ),
        ],
        "deras queue purge" => &[
            ("deras queue purge emails", "everything that is not done"),
            ("deras queue purge emails --before 2h", "only what is older"),
        ],
        "deras queue dead-letters" => &[("deras queue dead-letters emails", "the oldest 20")],
        "deras queue redrive" => &[
            ("deras queue redrive emails", "all of them"),
            (
                "deras queue redrive emails -n 1",
                "the oldest, to see how it goes",
            ),
        ],
        "deras subscription" | "deras subscription create" => &[
            (
                "deras subscription create orders billing",
                "every message there is",
            ),
            (
                "deras subscription create orders eu --filter 'orders.eu.>' --from latest",
                "new ones from Europe",
            ),
        ],
        "deras subscription alter" => &[
            (
                "deras subscription alter orders billing --set max_deliveries=5",
                "five tries for each message",
            ),
            (
                "deras subscription alter orders billing --reset retry",
                "back to the default",
            ),
        ],
        _ => group_examples(path),
    }
}

fn group_examples(path: &str) -> &'static [(&'static str, &'static str)] {
    match path {
        "deras group" | "deras group describe" => &[
            ("deras group list orders", "every group, and its lag"),
            (
                "deras group describe orders billing",
                "who has which partition, and how far each is",
            ),
        ],
        "deras group reset" => &[
            (
                "deras group reset orders billing --to 2h --dry-run",
                "where two hours ago is",
            ),
            (
                "deras group reset orders billing --to 1201 --partition 3",
                "past a record that cannot be handled",
            ),
        ],
        _ => &[],
    }
}

/// The help text of `command`, which is called as `path`.
pub(crate) fn render(command: &clap::Command, path: &str, painter: Painter) -> String {
    let mut out = String::new();
    if let Some(about) = command.get_about() {
        let _ = writeln!(out, "{}.\n", about.to_string().trim_end_matches('.'));
    }
    let heading = |out: &mut String, text: &str| {
        let _ = writeln!(out, "{}", painter.paint(Style::Heading, text));
    };

    heading(&mut out, "Usage:");
    let mut forms = Table::new().style(0, Style::Literal);
    forms.row([usage(command, path)]);
    out.push_str(&forms.render(painter, 2));

    let examples = examples(path);
    if !examples.is_empty() {
        out.push('\n');
        heading(&mut out, "Examples:");
        let mut table = Table::new().style(0, Style::Literal);
        for (example, what) in examples {
            table.row([*example, *what]);
        }
        out.push_str(&table.render(painter, 2));
    }

    for section in sections(command) {
        out.push('\n');
        heading(&mut out, &format!("{}:", section.title));
        let mut table = Table::new().style(0, Style::Literal);
        for (name, what) in section.rows {
            table.row([name, what]);
        }
        out.push_str(&table.render(painter, 2));
    }

    if path == "deras" {
        out.push_str("\n`deras COMMAND --help` explains a command.\n\n");
        heading(&mut out, "Exit status:");
        let mut table = Table::new();
        for exit in Exit::ALL {
            table.row([exit.code().to_string(), exit.meaning().to_owned()]);
        }
        out.push_str(&table.render(painter, 2));
    }
    out
}

/// A titled list of commands, arguments or options.
pub(crate) struct Section {
    pub(crate) title: String,
    pub(crate) rows: Vec<(String, String)>,
}

/// What a command takes, in the order the help text lists it.
pub(crate) fn sections(command: &clap::Command) -> Vec<Section> {
    let mut sections = Vec::new();
    let mut add = |title: &str, rows: Vec<(String, String)>| {
        if !rows.is_empty() {
            sections.push(Section {
                title: title.to_owned(),
                rows,
            });
        }
    };
    add(
        "Commands",
        shown(command)
            .map(|sub| {
                let about = sub.get_about().map_or_default(ToString::to_string);
                (sub.get_name().to_owned(), lower(&about))
            })
            .collect(),
    );
    add(
        "Arguments",
        command.get_positionals().map(row).collect::<Vec<_>>(),
    );
    let options = |global: bool, heading: Option<&str>| -> Vec<_> {
        command
            .get_arguments()
            .filter(|arg| !arg.is_positional() && !arg.is_hide_set())
            .filter(|arg| arg.is_global_set() == global && arg.get_help_heading() == heading)
            .map(row)
            .collect()
    };
    add("Options", options(false, None));
    add("Connection", options(false, Some("Connection")));
    add("Every command", options(true, None));
    sections
}

/// The commands under this one that people are told of.
pub(crate) fn shown(command: &clap::Command) -> impl Iterator<Item = &clap::Command> {
    command.get_subcommands().filter(|sub| !sub.is_hide_set())
}

/// `text` with a lower-case first letter, since the help lists phrases. A
/// name such as TOML stays as it is.
fn lower(text: &str) -> String {
    let mut chars = text.chars();
    if chars.clone().nth(1).is_some_and(char::is_uppercase) {
        return text.to_owned();
    }
    chars.next().map_or_else(String::new, |first| {
        first.to_lowercase().collect::<String>() + chars.as_str()
    })
}

fn row(arg: &Arg) -> (String, String) {
    let mut help = lower(&arg.get_help().map_or_default(ToString::to_string));
    let defaults = arg.get_default_values();
    if !defaults.is_empty() && takes_value(arg) && !arg.is_hide_default_value_set() {
        let defaults: Vec<_> = defaults.iter().map(|v| v.to_string_lossy()).collect();
        let _ = write!(help, " (default {})", defaults.join(", "));
    }
    (form(arg), help)
}

fn takes_value(arg: &Arg) -> bool {
    matches!(arg.get_action(), ArgAction::Set | ArgAction::Append)
}

/// How an argument is written: `STREAM`, or `-n, --limit N`.
fn form(arg: &Arg) -> String {
    let value = arg
        .get_value_names()
        .map_or_default(|names| names.join(" "));
    if arg.is_positional() {
        return value;
    }
    let mut form = String::new();
    if let Some(short) = arg.get_short() {
        let _ = write!(form, "-{short}, ");
    }
    if let Some(long) = arg.get_long() {
        let _ = write!(form, "--{long}");
    }
    if takes_value(arg) {
        let _ = write!(form, " {value}");
    }
    form
}

/// The command and what follows it, on one line.
pub(crate) fn usage(command: &clap::Command, path: &str) -> String {
    let mut line = path.to_owned();
    if command.has_subcommands() {
        line.push_str(" COMMAND");
    }
    for arg in command.get_positionals() {
        let name = form(arg);
        if arg.is_required_set() {
            let _ = write!(line, " {name}");
        } else if name == "options" {
            line.push_str(" [options]");
        } else {
            // Every argument that can be left out takes several values.
            let _ = write!(line, " [{name}...]");
        }
    }
    if !line.ends_with("[options]") {
        line.push_str(" [options]");
    }
    line
}

/// The command that `args` ask for, as far as they name one, and how it is
/// called.
pub(crate) fn find<'a>(root: &'a clap::Command, args: &[String]) -> (&'a clap::Command, String) {
    let mut command = root;
    let mut path = root.get_name().to_owned();
    for arg in args.iter().take_while(|arg| *arg != "--") {
        if let Some(next) = shown(command).find(|sub| sub.get_name() == arg) {
            command = next;
            path = format!("{path} {arg}");
        }
    }
    (command, path)
}

/// Says what is wrong with a command line, for the command at `path`.
pub(crate) fn explain(error: &clap::Error, command: &clap::Command, path: &str) -> Diagnostic {
    let text = |kind| match error.get(kind) {
        Some(ContextValue::String(text)) => Some(text.clone()),
        Some(ContextValue::Strings(all)) => all.first().cloned(),
        _ => None,
    };
    let see = format!("run `{path} --help` to see what it takes");
    let arg = text(ContextKind::InvalidArg).map(|arg| bare(&arg));
    let arg = arg.as_deref().unwrap_or("an argument");
    let meant = |known: Option<String>, prefix: &str| {
        known.map_or_else(
            || see.clone(),
            |known| format!("did you mean `{prefix}{known}`?"),
        )
    };
    match error.kind() {
        ErrorKind::UnknownArgument => {
            let what = if arg.starts_with('-') {
                format!("unknown option `{}`", cut(arg))
            } else {
                format!("unexpected argument `{}`", cut(arg))
            };
            Diagnostic::error(what, meant(text(ContextKind::SuggestedArg), ""))
        }
        ErrorKind::InvalidSubcommand => {
            let given = text(ContextKind::InvalidSubcommand).unwrap_or_default();
            Diagnostic::error(
                format!("unknown command `{path} {}`", cut(&given)),
                meant(text(ContextKind::SuggestedSubcommand), &format!("{path} ")),
            )
        }
        ErrorKind::MissingSubcommand | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => {
            let commands: Vec<_> = shown(command)
                .map(|sub| format!("`{path} {}`", sub.get_name()))
                .collect();
            Diagnostic::error(
                format!("`{path}` needs a command"),
                format!("use one of {}", commands.join(", ")),
            )
        }
        ErrorKind::MissingRequiredArgument => {
            // A group, of which one is needed, comes as `a|b`.
            let what = if arg.contains('|') {
                format!("one of {} is missing", arg.replace('|', ", "))
            } else {
                format!("{arg} is missing")
            };
            Diagnostic::error(what, format!("write `{}`", usage(command, path)))
        }
        ErrorKind::InvalidValue | ErrorKind::ValueValidation => {
            let given = text(ContextKind::InvalidValue).unwrap_or_default();
            if given.is_empty() {
                let flag = arg.split(' ').next().unwrap_or(arg);
                return Diagnostic::error(
                    format!("{flag} needs a value"),
                    format!("write `{arg}`"),
                );
            }
            let fix = std::error::Error::source(error).map_or(see, |cause| {
                let cause_text = cause.to_string();
                if cause.is::<std::num::ParseIntError>() {
                    "use a whole number".to_owned()
                } else if cause.is::<std::net::AddrParseError>() {
                    "write it as IP:PORT, such as 127.0.0.1:7400".to_owned()
                } else if let Some((_, most)) = cause_text.split_once(" is not in 0..=") {
                    format!("use a whole number from 0 to {most}")
                } else {
                    cause_text
                }
            });
            Diagnostic::error(format!("{arg}: `{}` is not accepted", cut(&given)), fix)
        }
        ErrorKind::ArgumentConflict => {
            let prior = text(ContextKind::PriorArg).map_or_else(String::new, |arg| bare(&arg));
            if prior == arg || prior.is_empty() {
                Diagnostic::error(format!("{arg} is given more than once"), "give it once")
            } else {
                Diagnostic::error(
                    format!("{arg} and {prior} cannot be used together"),
                    "remove one of them",
                )
            }
        }
        _ => Diagnostic::error("the command line is wrong", see),
    }
}

/// `<STREAM>` or `--partition <N>` as the help text writes them.
fn bare(arg: &str) -> String {
    arg.replace(['<', '>', '[', ']'], "").replace("...", "")
}

/// A person's own input, short enough to quote.
fn cut(text: &str) -> &str {
    text.get(..text.floor_char_boundary(80)).unwrap_or(text)
}
