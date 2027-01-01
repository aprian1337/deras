// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras produce`: writes records from arguments, a file, or standard
//! input.

use std::collections::BTreeMap;
use std::io::IsTerminal as _;
use std::path::Path;

use deras::{Delivery, Error, Message, Offset, Preset, Producer, Receipt};
use deras_term::Style;
use deras_term::json::document;
use tokio::fs::File;
use tokio::io::{AsyncBufRead, AsyncBufReadExt as _, AsyncReadExt as _, BufReader, stdin};
use tokio::sync::mpsc;

use crate::cli::Produce;
use crate::connect::{connect, explain};
use crate::out::{Failed, Out, Outcome};
use crate::stream::count;

/// Records sent and not confirmed yet, at most: the buffer of the producer
/// bounds their bytes.
const UNCONFIRMED: usize = 10_000;
/// The longest line, or the largest input with `--whole`: 128 MiB, more than
/// any stream takes, so the node's own limit is the one people meet.
const LONGEST: u64 = 134_217_728;

pub(crate) async fn run(args: Produce, out: Out) -> Outcome {
    let expects = args.expect_last.or(args.expect_last_of_subject).is_some();
    if expects && args.values.len() != 1 && !args.whole {
        return Err(Failed::usage(
            "only one record can expect an offset, since it is the last one after that",
            "give one VALUE, or --whole to send the input as one record",
        ));
    }
    let client = connect(&args.connection).await?;
    let mut producer = client.stream(&args.stream).producer(Preset::HighThroughput);
    if let Some(subject) = &args.subject {
        producer = producer.subject(subject);
    }
    let producer = producer.build().await.map_err(|e| explain(&e))?;

    let (deliveries, unconfirmed) = mpsc::channel(UNCONFIRMED);
    // The writer ends early when a record fails: what comes after it would
    // hide that it did.
    let (written, tally) = tokio::join!(
        write(&args, &producer, deliveries, out),
        confirm(unconfirmed)
    );
    let closed = client.close().await;
    let (tally, failed) = tally;
    if let Some(error) = failed {
        let Failed::Problem(mut problem, exit) = explain(&error) else {
            return Err(Failed::new(error.to_string(), "try again"));
        };
        problem.what = format!(
            "{} (records written before it: {})",
            problem.what,
            tally.records()
        );
        return Err(Failed::Problem(problem, exit));
    }
    written?;
    closed.map_err(|e| explain(&e))?;
    report(&args.stream, &tally, out)
}

/// Sends every record of the input, and each one's delivery to whoever
/// counts them.
async fn write(
    args: &Produce,
    producer: &Producer,
    deliveries: mpsc::Sender<Delivery>,
    out: Out,
) -> Outcome {
    let send = async |value: Vec<u8>| -> Result<bool, Failed> {
        let delivery = producer.enqueue(message(args, value)?).await;
        let delivery = delivery.map_err(|e| explain(&e))?;
        Ok(deliveries.send(delivery).await.is_ok())
    };
    if !args.values.is_empty() {
        for value in &args.values {
            if !send(value.clone().into_bytes()).await? {
                break;
            }
        }
        return Ok(());
    }
    let mut input: Box<dyn AsyncBufRead + Unpin> = if let Some(path) = &args.file {
        let file = File::open(path).await.map_err(|e| unreadable(path, &e))?;
        Box::new(BufReader::new(file))
    } else {
        if std::io::stdin().is_terminal() {
            out.note(|p| {
                format!(
                    "each line you type is a record; {} ends\n",
                    p.paint(Style::Literal, "Ctrl-D")
                )
            });
        }
        Box::new(BufReader::new(stdin()))
    };
    let source = args.file.as_deref().unwrap_or(Path::new("standard input"));
    loop {
        let mut value = Vec::new();
        let mut part = (&mut input).take(LONGEST);
        let read = if args.whole {
            part.read_to_end(&mut value).await
        } else {
            part.read_until(b'\n', &mut value).await
        };
        let read = read.map_err(|e| unreadable(source, &e))?;
        if read as u64 == LONGEST {
            return Err(Failed::new(
                format!("a record from {} is over {LONGEST} bytes", source.display()),
                "split it: no stream takes a record that large",
            ));
        }
        if read == 0 && !args.whole {
            return Ok(());
        }
        if !args.whole {
            strip_line_end(&mut value);
        }
        if !send(value).await? || args.whole {
            return Ok(());
        }
    }
}

fn unreadable(path: &Path, error: &std::io::Error) -> Failed {
    Failed::new(
        format!("cannot read {}: {error}", path.display()),
        "check the path and its permissions",
    )
}

fn strip_line_end(line: &mut Vec<u8>) {
    if line.last() == Some(&b'\n') {
        line.pop();
        if line.last() == Some(&b'\r') {
            line.pop();
        }
    }
}

/// One record as the options describe it.
fn message(args: &Produce, mut value: Vec<u8>) -> Result<Message, Failed> {
    let mut key = args.key.clone().map(String::into_bytes);
    if let Some(separator) = &args.key_separator {
        let at = value
            .windows(separator.len())
            .position(|part| part == separator.as_bytes());
        let Some(at) = at else {
            return Err(Failed::new(
                format!("`{}` has no `{separator}` to end its key", excerpt(&value)),
                "write each line as a key, the separator, and a value",
            ));
        };
        let rest = value.split_off(at + separator.len());
        value.truncate(at);
        key = Some(std::mem::replace(&mut value, rest));
    }
    let mut message = Message::new(value);
    if let Some(key) = key {
        message = message.key(key);
    }
    for (name, value) in &args.headers {
        message = message.header(name, value.clone());
    }
    if let Some(partition) = args.partition {
        message = message.partition(partition);
    }
    if let Some(last) = args.expect_last {
        message = message.expect_last(last.0.map(Offset::new));
    }
    if let Some(last) = args.expect_last_of_subject {
        message = message.expect_last_of_subject(last.0.map(Offset::new));
    }
    Ok(message)
}

/// The start of a person's own input, to quote back.
fn excerpt(value: &[u8]) -> String {
    let text = String::from_utf8_lossy(value);
    text.get(..text.floor_char_boundary(80))
        .unwrap_or_default()
        .to_owned()
}

/// What was written to each partition.
#[derive(Debug, Default)]
struct Tally(BTreeMap<u32, Written>);

#[derive(Debug)]
struct Written {
    records: u64,
    first_offset: u64,
    last_offset: u64,
}

impl Tally {
    fn add(&mut self, receipt: &Receipt) {
        let offset = receipt.offset().map_or(0, Offset::get);
        self.0
            .entry(receipt.partition())
            .and_modify(|written| {
                written.records += 1;
                written.last_offset = offset;
            })
            .or_insert(Written {
                records: 1,
                first_offset: offset,
                last_offset: offset,
            });
    }

    fn records(&self) -> u64 {
        self.0.values().map(|written| written.records).sum()
    }
}

/// Waits for every delivery in turn, up to the first that fails.
async fn confirm(mut deliveries: mpsc::Receiver<Delivery>) -> (Tally, Option<Error>) {
    let mut tally = Tally::default();
    while let Some(delivery) = deliveries.recv().await {
        match delivery.await {
            Ok(receipt) => tally.add(&receipt),
            Err(error) => return (tally, Some(error)),
        }
    }
    (tally, None)
}

fn report(stream: &str, tally: &Tally, out: Out) -> Outcome {
    if out.is_json() {
        return out.result(&document("produced", 1, |doc| {
            doc.str("stream", stream);
            doc.uint("records", tally.records());
            let mut partitions = doc.array("partitions");
            for (&partition, written) in &tally.0 {
                let mut item = partitions.object();
                item.uint("partition", partition.into());
                item.uint("records", written.records);
                item.uint("first_offset", written.first_offset);
                item.uint("last_offset", written.last_offset);
            }
        }));
    }
    out.note(|p| {
        format!(
            "wrote {} to {}\n",
            count(tally.records(), "record"),
            p.plain(stream)
        )
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_ends_without_its_line_break() {
        for (line, value) in [
            ("a\n", "a"),
            ("a\r\n", "a"),
            ("a\r", "a\r"),
            ("\n", ""),
            ("", ""),
        ] {
            let mut line = line.as_bytes().to_vec();
            strip_line_end(&mut line);
            assert_eq!(line, value.as_bytes());
        }
    }
}
