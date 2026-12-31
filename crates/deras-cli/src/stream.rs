// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras stream`: creates, lists, describes, changes and deletes streams.

use std::fmt::Write as _;
use std::io::{BufRead as _, IsTerminal as _};
use std::time::SystemTime;

use deras::{PurgedPartition, SettingSource, Start, StreamInfo, StreamSummary};
use deras_term::json::{Object, document};
use deras_term::{Painter, Style, Table, write_stderr};

use crate::cli::{Alter, Create, Delete, StreamCommand, StreamPurge};
use crate::connect::{connect, explain};
use crate::out::{Failed, Out, Outcome};
use crate::time::Place;

pub(crate) async fn run(command: StreamCommand, out: Out) -> Outcome {
    match command {
        StreamCommand::Create(args) => create(args, out).await,
        StreamCommand::List(args) => {
            let client = connect(&args.connection).await?;
            let streams = client.admin().list_streams().await;
            let streams = streams.map_err(|e| explain(&e))?;
            if out.is_json() {
                return out.result(&list_json(&streams));
            }
            if streams.is_empty() {
                out.note(|p| {
                    format!(
                        "there are no streams; {} makes one\n",
                        p.paint(Style::Literal, "deras stream create NAME")
                    )
                });
                return Ok(());
            }
            out.result(&list_text(&streams, out.painter()))
        }
        StreamCommand::Describe(args) => {
            let client = connect(&args.connection).await?;
            let stream = client.admin().describe_stream(&args.name).await;
            show(&stream.map_err(|e| explain(&e))?, out)
        }
        StreamCommand::Alter(args) => alter(args, out).await,
        StreamCommand::Purge(args) => purge(args, out).await,
        StreamCommand::Delete(args) => delete(args, out).await,
    }
}

async fn create(args: Create, out: Out) -> Outcome {
    let client = connect(&args.connection).await?;
    let mut stream = client.admin().create_stream(&args.name);
    if !args.subjects.is_empty() {
        stream = stream.subjects(args.subjects);
    }
    if let Some(partitions) = args.partitions {
        stream = stream.partitions(partitions);
    }
    for (name, value) in args.settings {
        stream = stream.setting(name, value);
    }
    let stream = stream.create().await.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&stream_json(&stream));
    }
    out.note(|p| {
        format!(
            "created stream {} with {}\n",
            p.plain(&stream.name),
            count(stream.partitions.len(), "partition")
        )
    });
    Ok(())
}

async fn alter(args: Alter, out: Out) -> Outcome {
    let client = connect(&args.connection).await?;
    let mut stream = client.admin().alter_stream(&args.name);
    if let Some(partitions) = args.partitions {
        stream = stream.partitions(partitions);
    }
    for (name, value) in args.settings {
        stream = stream.setting(name, value);
    }
    for name in args.reset {
        stream = stream.reset(name);
    }
    let stream = stream.apply().await.map_err(|e| explain(&e))?;
    show(&stream, out)
}

async fn delete(args: Delete, out: Out) -> Outcome {
    if !args.yes {
        confirm(&args.name)?;
    }
    let client = connect(&args.connection).await?;
    let deleted = client.admin().delete_stream(&args.name).await;
    deleted.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&document("stream_deleted", 1, |doc| {
            doc.str("name", &args.name);
        }));
    }
    out.note(|p| format!("deleted stream {}\n", p.plain(&args.name)));
    Ok(())
}

async fn purge(args: StreamPurge, out: Out) -> Outcome {
    let name = &args.name;
    if matches!(args.before, Some(Place::Offset(_))) && args.partition.is_none() {
        return Err(Failed::usage(
            "--before is an offset, and each partition has its own",
            "add --partition N, or give a time",
        ));
    }
    if !args.yes {
        ask(
            name,
            &format!("purging stream `{name}` removes records for good"),
            &format!(
                "this removes records of stream {} for good, read or not",
                Painter::PLAIN.plain(name)
            ),
        )?;
    }
    let before = args
        .before
        .map_or(Start::Latest, |at| at.start(SystemTime::now()));
    let client = connect(&args.connection).await?;
    let mut purge = client.admin().purge_stream(name, before);
    if let Some(subject) = args.subject {
        purge = purge.subject(subject);
    }
    if let Some(partition) = args.partition {
        purge = purge.partition(partition);
    }
    let purged = purge.purge().await.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&purged_json(name, &purged));
    }
    out.note(|p| {
        let mut text = format!("purged stream {}\n", p.plain(name));
        for one in &purged {
            let _ = write!(text, "  partition {}: ", one.partition);
            let _ = match one.messages {
                Some(gone) => writeln!(text, "{} removed", count(gone, "record")),
                None => writeln!(text, "removed those before offset {}", one.before),
            };
        }
        text
    });
    Ok(())
}

fn purged_json(name: &str, purged: &[PurgedPartition]) -> String {
    document("stream_purged", 1, |doc| {
        doc.str("name", name);
        let mut partitions = doc.array("partitions");
        for one in purged {
            let mut item = partitions.object();
            item.uint("partition", one.partition.into());
            item.uint("before", one.before.get());
            item.uint("start_offset", one.start.get());
            if let Some(gone) = one.messages {
                item.uint("records", gone);
            }
        }
    })
}

/// Asks the person at the terminal for the stream's name, since a deleted
/// stream cannot be brought back.
fn confirm(name: &str) -> Result<(), Failed> {
    ask(
        name,
        &format!("deleting stream `{name}` removes every record in it"),
        &format!(
            "this deletes stream {} and every record in it, for good",
            Painter::PLAIN.plain(name)
        ),
    )
}

/// Has the person at the terminal type `name` before something is done that
/// cannot be undone: `what` says so where nobody is there, and `warning`
/// where somebody is.
pub(crate) fn ask(name: &str, what: &str, warning: &str) -> Result<(), Failed> {
    let input = std::io::stdin();
    if !input.is_terminal() {
        return Err(Failed::usage(
            format!("{what}, and nobody is there to ask"),
            "add --yes to do it without asking",
        ));
    }
    write_stderr(&format!("{warning}; type its name to go on: "));
    let mut answer = String::new();
    let read = input.lock().read_line(&mut answer);
    if read.is_ok() && answer.trim_end_matches(['\r', '\n']) == name {
        return Ok(());
    }
    Err(Failed::new(
        "that is not its name; nothing was done",
        format!("run the command again and type `{name}`"),
    ))
}

fn show(stream: &StreamInfo, out: Out) -> Outcome {
    if out.is_json() {
        out.result(&stream_json(stream))
    } else {
        out.result(&stream_text(stream, out.painter()))
    }
}

/// `1 partition`, `6 partitions`.
pub(crate) fn count(n: impl TryInto<u64>, what: &str) -> String {
    match n.try_into().unwrap_or(u64::MAX) {
        1 => format!("1 {what}"),
        n => format!("{n} {what}s"),
    }
}

fn list_text(streams: &[StreamSummary], painter: Painter) -> String {
    let mut table = Table::new()
        .header(["stream", "partitions", "subjects"])
        .style(0, Style::Literal);
    for stream in streams {
        table.row([
            stream.name.clone(),
            stream.partitions.to_string(),
            stream.subjects.join(", "),
        ]);
    }
    table.render(painter, 0)
}

fn list_json(streams: &[StreamSummary]) -> String {
    document("stream_list", 1, |doc| {
        let mut list = doc.array("streams");
        for stream in streams {
            let mut item = list.object();
            item.str("name", &stream.name);
            item.str("id", &stream.id);
            item.uint("partitions", stream.partitions.into());
            strings(&mut item, "subjects", &stream.subjects);
        }
    })
}

fn strings(object: &mut Object<'_>, key: &str, values: &[String]) {
    let mut array = object.array(key);
    for value in values {
        array.str(value);
    }
}

pub(crate) const fn source(source: SettingSource) -> &'static str {
    match source {
        SettingSource::Node => "node",
        SettingSource::Stream => "stream",
        SettingSource::Subscription => "subscription",
        _ => "default",
    }
}

fn stream_text(stream: &StreamInfo, painter: Painter) -> String {
    let mut out = String::new();
    let mut facts = Table::new();
    facts.row(["stream", &stream.name]);
    facts.row(["id", &stream.id]);
    facts.row(["subjects", &stream.subjects.join(", ")]);
    out.push_str(&facts.render(painter, 0));

    let _ = writeln!(out, "\n{}", painter.paint(Style::Heading, "Settings:"));
    let mut settings = Table::new().style(2, Style::Muted);
    for setting in &stream.settings {
        let value = if setting.value.is_empty() {
            "none"
        } else {
            &setting.value
        };
        settings.row([&setting.name, value, source(setting.source)]);
    }
    out.push_str(&settings.render(painter, 2));

    let _ = writeln!(out, "\n{}", painter.paint(Style::Heading, "Partitions:"));
    let mut partitions =
        Table::new().header(["partition", "first offset", "next offset", "records"]);
    for partition in &stream.partitions {
        let (start, end) = (partition.start_offset.get(), partition.end_offset.get());
        partitions.row([
            partition.index.to_string(),
            start.to_string(),
            end.to_string(),
            end.saturating_sub(start).to_string(),
        ]);
    }
    out.push_str(&partitions.render(painter, 2));
    out
}

fn stream_json(stream: &StreamInfo) -> String {
    document("stream", 1, |doc| {
        doc.str("name", &stream.name);
        doc.str("id", &stream.id);
        strings(doc, "subjects", &stream.subjects);
        {
            let mut settings = doc.array("settings");
            for setting in &stream.settings {
                let mut item = settings.object();
                item.str("name", &setting.name);
                item.str("value", &setting.value);
                item.str("source", source(setting.source));
            }
        }
        let mut partitions = doc.array("partitions");
        for partition in &stream.partitions {
            let mut item = partitions.object();
            item.uint("partition", partition.index.into());
            item.uint("start_offset", partition.start_offset.get());
            item.uint("end_offset", partition.end_offset.get());
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_setting_says_who_set_it() {
        assert_eq!(source(SettingSource::Node), "node");
        assert_eq!(source(SettingSource::Stream), "stream");
        assert_eq!(source(SettingSource::Default), "default");
    }
}
