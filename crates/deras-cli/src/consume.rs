// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras consume` and `deras tail`: read a stream and print its records.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{IsTerminal as _, Write as _};
use std::time::SystemTime;

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use deras::{Client, Consumer, GroupConsumer, Offset, Positions, Record, Start, Stream};
use deras_proto::subject::{Pattern, Subject};
use deras_term::json::{Object, document};
use deras_term::{Exit, Painter, Style, sanitize};
use tokio::signal::ctrl_c;

use crate::cli::{Consume, Select, Tail};
use crate::connect::{connect, explain};
use crate::out::{Failed, Out, Outcome};
use crate::stream::count;
use crate::time::{rfc3339, unix_ms};

pub(crate) async fn consume(args: Consume, out: Out) -> Outcome {
    if let Some(group) = &args.group {
        return as_member(group, &args, out).await;
    }
    let client = connect(&args.connection).await?;
    let stream = client.stream(&args.select.stream);
    let start = args.from.start(SystemTime::now());
    // The end is found by offset, so a reader that stops there has to see
    // every record up to it, and leaves out what does not match itself.
    let mine = match (&args.select.filter, args.follow) {
        (Some(patterns), false) => Some(filter(patterns)?),
        _ => None,
    };
    let mut consumer = build(&stream, &args.select, |consumer| {
        let consumer = consumer.start(start);
        match &args.select.filter {
            Some(patterns) if args.follow => consumer.filter(patterns),
            _ => consumer,
        }
    })
    .await?;
    let until = if args.follow {
        None
    } else {
        Some(ends(&client, &args.select).await?)
    };
    let mut printer = Printer::new(out, &args.select.stream, args.select.verbose);
    let mut left = args.limit.unwrap_or(u64::MAX);
    while left > 0
        && !until
            .as_ref()
            .is_some_and(|until| reached(&consumer, until))
    {
        let Some(record) = printer.next(&mut consumer).await? else {
            break;
        };
        if let Some(until) = &until
            && until
                .get(&record.partition())
                .is_none_or(|end| record.offset() >= *end)
        {
            // Written after this command started.
            continue;
        }
        if mine
            .as_ref()
            .is_some_and(|mine| !matches(mine, record.subject()))
        {
            continue;
        }
        printer.print(&record)?;
        left -= 1;
    }
    printer.end(args.follow, out)
}

/// Prints what a consumer group gives this member, and commits it.
async fn as_member(group: &str, args: &Consume, out: Out) -> Outcome {
    let client = connect(&args.connection).await?;
    let stream = client.stream(&args.select.stream);
    let told = move |what: &'static str, partitions: &[u32]| {
        let partitions = names(partitions);
        out.note(|p| format!("{what} {}\n", p.plain(&partitions)));
    };
    // It may have its partitions before it is known to have joined, and says
    // so after that.
    let (joined, has_joined) = tokio::sync::watch::channel(false);
    let mut consumer = stream
        .consumer()
        .group(group)
        .start(args.from.start(SystemTime::now()))
        .on_assign(move |partitions| {
            let mut has_joined = has_joined.clone();
            async move {
                let _ = has_joined.wait_for(|joined| *joined).await;
                told("got", &partitions);
            }
        })
        .on_revoke(move |revoked| async move {
            told("gave up", &revoked.partitions());
        });
    if let Some(patterns) = &args.select.filter {
        consumer = consumer.filter(patterns);
    }
    if let Some(instance) = &args.instance {
        consumer = consumer.instance_id(instance);
    }
    let mut consumer = consumer.build().await.map_err(|e| explain(&e))?;
    out.note(|p| {
        format!(
            "joined group {} of {}; {} stops\n",
            p.plain(group),
            p.plain(&args.select.stream),
            p.paint(Style::Literal, "Ctrl-C")
        )
    });
    joined.send_replace(true);
    let mut printer = Printer::new(out, &args.select.stream, args.select.verbose);
    let mut ended = Ok(());
    let mut stop = std::pin::pin!(crate::dev::stopped());
    while printer.printed < args.limit.unwrap_or(u64::MAX) && ended.is_ok() {
        let ready = tokio::select! {
            biased;
            () = &mut stop => break,
            record = consumer.recv() => Some(record),
            () = std::future::ready(()) => None,
        };
        let record = if let Some(record) = ready {
            record
        } else {
            // Committed once it is out, so that a closed pipe loses nothing.
            ended = printer.flush();
            if ended.is_err() {
                break;
            }
            commit(&consumer, out).await;
            tokio::select! {
                record = consumer.recv() => record,
                () = &mut stop => break,
            }
        };
        ended = match record {
            Ok(record) => printer.print(&record),
            Err(error) => Err(explain(&error)),
        };
    }
    if ended.is_ok() {
        ended = printer.flush();
    }
    if ended.is_ok() {
        commit(&consumer, out).await;
    }
    consumer.close().await;
    ended
}

async fn commit(consumer: &GroupConsumer, out: Out) {
    if let Err(error) = consumer.commit().await {
        // Somebody else has the partition by now, or the next one succeeds.
        out.note(|p| format!("not committed: {}\n", p.plain(&error.to_string())));
    }
}

/// Partitions as a person writes them.
fn names(partitions: &[u32]) -> String {
    let names: Vec<_> = partitions.iter().map(ToString::to_string).collect();
    match names.as_slice() {
        [one] => format!("partition {one}"),
        names => format!("partitions {}", names.join(", ")),
    }
}

pub(crate) async fn tail(args: Tail, out: Out) -> Outcome {
    let client = connect(&args.connection).await?;
    let stream = client.stream(&args.select.stream);
    let info = client.admin().describe_stream(&args.select.stream).await;
    let info = info.map_err(|e| explain(&e))?;
    let positions: Positions = info
        .partitions
        .iter()
        .map(|partition| {
            let last = partition.end_offset.get().saturating_sub(args.last);
            let from = last.max(partition.start_offset.get());
            (partition.index, Offset::new(from))
        })
        .collect();
    let mut consumer = build(&stream, &args.select, |consumer| {
        let consumer = consumer.start(Start::Latest).positions(positions);
        match &args.select.filter {
            Some(patterns) => consumer.filter(patterns),
            None => consumer,
        }
    })
    .await?;
    out.note(|p| {
        format!(
            "watching {}; {} stops\n",
            p.plain(&args.select.stream),
            p.paint(Style::Literal, "Ctrl-C")
        )
    });
    let mut printer = Printer::new(out, &args.select.stream, args.select.verbose);
    while let Some(record) = printer.next(&mut consumer).await? {
        printer.print(&record)?;
    }
    printer.end(true, out)
}

async fn build(
    stream: &Stream,
    select: &Select,
    set: impl FnOnce(deras::ConsumerBuilder) -> deras::ConsumerBuilder,
) -> Result<Consumer, Failed> {
    let mut consumer = set(stream.consumer());
    if !select.partitions.is_empty() {
        consumer = consumer.partitions(select.partitions.iter().copied());
    }
    consumer.build().await.map_err(|e| explain(&e))
}

/// Where each partition to read ends now.
async fn ends(client: &Client, select: &Select) -> Result<BTreeMap<u32, Offset>, Failed> {
    let info = client.admin().describe_stream(&select.stream).await;
    let info = info.map_err(|e| explain(&e))?;
    let wanted = |index: u32| select.partitions.is_empty() || select.partitions.contains(&index);
    Ok(info
        .partitions
        .iter()
        .filter(|partition| wanted(partition.index))
        .map(|partition| (partition.index, partition.end_offset))
        .collect())
}

/// Whether every record before `until` was read.
fn reached(consumer: &Consumer, until: &BTreeMap<u32, Offset>) -> bool {
    let positions = consumer.positions();
    until
        .iter()
        .all(|(&partition, end)| positions.get(partition).is_some_and(|at| at >= *end))
}

/// The patterns of `--filter`, read the way the node reads them.
fn filter(patterns: &str) -> Result<Vec<Pattern>, Failed> {
    patterns
        .split(',')
        .map(|pattern| {
            Pattern::new(pattern).map_err(|e| {
                Failed::usage(
                    format!("--filter `{}` is not accepted: {e}", sanitize(pattern)),
                    "write subject patterns such as `orders.eu.*` or `orders.>`, separated by commas",
                )
            })
        })
        .collect()
}

fn matches(patterns: &[Pattern], subject: &str) -> bool {
    Subject::new(subject).is_ok_and(|subject| patterns.iter().any(|p| p.matches(subject)))
}

/// Writes records to stdout.
pub(crate) struct Printer {
    json: bool,
    verbose: bool,
    /// Whether a person reads it: then nothing in a record may control the
    /// terminal.
    to_terminal: bool,
    painter: Painter,
    stream: String,
    pub(crate) printed: u64,
    /// Lines not written yet: they are, before the command waits.
    lines: Vec<u8>,
}

impl Printer {
    pub(crate) fn new(out: Out, stream: &str, verbose: bool) -> Self {
        Self {
            json: out.is_json(),
            verbose,
            to_terminal: std::io::stdout().is_terminal(),
            painter: out.painter(),
            stream: stream.to_owned(),
            printed: 0,
            lines: Vec::new(),
        }
    }

    /// The next record, or `None` when the person stops the command.
    async fn next(&mut self, consumer: &mut Consumer) -> Result<Option<Record>, Failed> {
        tokio::select! {
            biased;
            record = consumer.recv() => return record.map(Some).map_err(|e| explain(&e)),
            () = std::future::ready(()) => {}
        }
        self.flush()?;
        tokio::select! {
            record = consumer.recv() => record.map(Some).map_err(|e| explain(&e)),
            _ = ctrl_c() => Ok(None),
        }
    }

    pub(crate) fn print(&mut self, record: &Record) -> Outcome {
        if self.json {
            let line = document("record", 1, |doc| fields(doc, &self.stream, record));
            self.lines.extend_from_slice(line.as_bytes());
        } else {
            self.line(record);
        }
        self.printed += 1;
        // More is written when there is nothing else to read.
        if self.lines.len() >= 65_536 {
            self.flush()?;
        }
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> Outcome {
        let mut stdout = std::io::stdout().lock();
        let written = stdout.write_all(&self.lines).and_then(|()| stdout.flush());
        self.lines.clear();
        written.map_err(|_| Failed::Silent(Exit::Failure))
    }

    fn line(&mut self, record: &Record) {
        if self.verbose {
            let mut about = format!(
                "{}/{} {} {}",
                record.partition(),
                record.offset(),
                rfc3339(record.timestamp()),
                record.subject()
            );
            if let Some(key) = record.key() {
                let _ = write!(about, " key={}", String::from_utf8_lossy(key));
            }
            let about = format!("{}  ", self.painter.paint(Style::Muted, &about));
            self.lines.extend_from_slice(about.as_bytes());
        }
        if self.to_terminal {
            let value = String::from_utf8_lossy(record.value());
            self.lines.extend_from_slice(sanitize(&value).as_bytes());
        } else {
            self.lines.extend_from_slice(record.value());
        }
        self.lines.push(b'\n');
    }

    fn end(&mut self, follow: bool, out: Out) -> Outcome {
        self.flush()?;
        if !follow {
            out.note(|p| {
                format!(
                    "read {} from {}\n",
                    count(self.printed, "record"),
                    p.plain(&self.stream)
                )
            });
        }
        Ok(())
    }
}

/// Bytes as text if they are, and in Base64 in any case where text would
/// lose them.
fn bytes(object: &mut Object<'_>, key: &str, value: Option<&[u8]>) {
    let text = value.and_then(|value| std::str::from_utf8(value).ok());
    let encoded = value
        .filter(|_| text.is_none())
        .map(|value| BASE64_STANDARD.encode(value));
    object.opt_str(key, text);
    object.opt_str(&format!("{key}_base64"), encoded.as_deref());
}

/// What a document says about a record.
pub(crate) fn fields(doc: &mut Object<'_>, stream: &str, record: &Record) {
    doc.str("stream", stream);
    doc.uint("partition", record.partition().into());
    doc.uint("offset", record.offset().get());
    doc.int("timestamp_ms", unix_ms(record.timestamp()));
    doc.str("subject", record.subject());
    bytes(doc, "key", record.key());
    bytes(doc, "value", record.value_bytes().as_deref());
    let mut headers = doc.array("headers");
    for (name, value) in record.headers() {
        let mut header = headers.object();
        header.str("name", name);
        bytes(&mut header, "value", Some(value));
    }
}
