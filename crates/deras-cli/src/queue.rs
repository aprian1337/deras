// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras queue`: queues, which are streams with a subscription of the same
//! name.

use std::time::Duration;

use deras::{Client, DeadLetter, Queue, QueueConsumer, QueueMessage};
use deras_term::json::document;
use deras_term::{Style, Table};
use tokio::signal::ctrl_c;
use tokio::time::sleep;

use crate::cli::{
    Purge, QueueCommand, QueueConsume, QueueCreate, QueueDead, QueueName, QueueRedrive,
};
use crate::connect::{connect, explain};
use crate::consume::{Printer, fields};
use crate::out::{Failed, Out, Outcome};
use crate::stream::count;
use crate::subscription::{confirm_purge, describe, pause, purge};
use crate::time::rfc3339;

/// How long nothing has to come before the queue is asked whether anything
/// is ready.
const QUIET: Duration = Duration::from_millis(200);

impl QueueName {
    /// Its subscription.
    fn of(&self) -> &str {
        self.subscription.as_deref().unwrap_or(&self.name)
    }

    fn open(&self, client: &Client) -> Queue {
        client.queue(&self.name).subscription(self.of())
    }
}

pub(crate) async fn run(command: QueueCommand, out: Out) -> Outcome {
    match command {
        QueueCommand::Create(args) => create(args, out).await,
        QueueCommand::Describe(queue) => {
            let client = connect(&queue.connection).await?;
            describe(&client, &queue.name, queue.of(), out).await
        }
        QueueCommand::Consume(args) => consume(args, out).await,
        QueueCommand::Purge(args) => drop_all(&args.queue, &args.purge, out).await,
        QueueCommand::Pause(queue) => {
            let client = connect(&queue.connection).await?;
            pause(&client, &queue.name, queue.of(), true, out).await
        }
        QueueCommand::Resume(queue) => {
            let client = connect(&queue.connection).await?;
            pause(&client, &queue.name, queue.of(), false, out).await
        }
        QueueCommand::DeadLetters(args) => dead_letters(&args, out).await,
        QueueCommand::Redrive(args) => redrive(&args, out).await,
    }
}

async fn create(args: QueueCreate, out: Out) -> Outcome {
    let queue = &args.queue;
    let client = connect(&queue.connection).await?;
    let admin = client.admin();
    let stream = admin
        .create_stream(&queue.name)
        .partitions(args.partitions.unwrap_or(1))
        .setting("delete_acked", "true");
    let stream = stream.create().await.map_err(|e| explain(&e))?;
    let mut new = admin
        .create_subscription(&queue.name, queue.of())
        .mode(args.mode);
    for (name, value) in args.settings {
        new = new.setting(name, value);
    }
    if let Err(error) = new.create().await {
        // Half a queue helps nobody.
        let _ = admin.delete_stream(&queue.name).await;
        return Err(explain(&error));
    }
    if out.is_json() {
        return describe(&client, &queue.name, queue.of(), out).await;
    }
    out.note(|p| {
        format!(
            "created queue {} with {}\n",
            p.plain(&queue.name),
            count(stream.partitions.len(), "partition")
        )
    });
    Ok(())
}

async fn drop_all(queue: &QueueName, args: &Purge, out: Out) -> Outcome {
    confirm_purge(queue.of(), args)?;
    let client = connect(&queue.connection).await?;
    purge(&client, &queue.name, queue.of(), args, out).await
}

async fn consume(args: QueueConsume, out: Out) -> Outcome {
    let client = connect(&args.queue.connection).await?;
    let queue = args.queue.open(&client);
    let limit = args.limit.unwrap_or(u64::MAX);
    // No more than it prints, since each counts as a delivery.
    let at_once = u32::try_from(limit.clamp(1, 100)).unwrap_or(100);
    let mut consumer = queue
        .consumer()
        .create(false)
        .concurrency(1)
        .max_in_flight(at_once)
        .build()
        .await
        .map_err(|e| explain(&e))?;
    let mut printer = Printer::new(out, &args.queue.name, args.verbose);
    let mut ended = Ok(());
    while printer.printed < limit {
        match take(&mut consumer, &queue, args.follow).await {
            Ok(Some(message)) => {
                // Acked once it is out, so that a closed pipe loses nothing.
                let out = printer.print(message.record());
                ended = out.and_then(|()| printer.flush());
                if ended.is_err() {
                    message.release();
                    break;
                }
                match &args.reject {
                    Some(reason) => message.reject(reason),
                    None => message.ack(),
                };
            }
            Ok(None) => break,
            Err(failed) => {
                ended = Err(failed);
                break;
            }
        }
    }
    consumer.close().await;
    ended?;
    if !args.follow {
        out.note(|p| {
            format!(
                "took {} from {}\n",
                count(printer.printed, "message"),
                p.plain(&args.queue.name)
            )
        });
    }
    Ok(())
}

/// The next message, or `None` when the person stops the command, or when
/// none is ready and the command does not `follow`.
async fn take(
    consumer: &mut QueueConsumer,
    queue: &Queue,
    follow: bool,
) -> Result<Option<QueueMessage>, Failed> {
    loop {
        tokio::select! {
            message = consumer.recv() => return message.map(Some).map_err(|e| explain(&e)),
            _ = ctrl_c() => return Ok(None),
            () = sleep(QUIET), if !follow => {}
        }
        let now = queue.describe().await.map_err(|e| explain(&e))?;
        let mut partitions = now.partitions.iter();
        let idle = partitions.all(|p| p.ready() == 0 || p.rests_until.is_some());
        if idle || now.setting("paused") == Some("true") {
            return Ok(None);
        }
    }
}

async fn dead_letters(args: &QueueDead, out: Out) -> Outcome {
    let client = connect(&args.queue.connection).await?;
    let letters = args.queue.open(&client).dead_letters();
    let letters = letters.list(args.limit).await.map_err(|e| explain(&e))?;
    if out.is_json() {
        let lines: String = letters.iter().map(json).collect();
        return out.result(&lines);
    }
    if letters.is_empty() {
        out.note(|p| format!("{} gave up on no message\n", p.plain(&args.queue.name)));
        return Ok(());
    }
    let mut table = Table::new().header(["message", "published", "tries", "reason", "value"]);
    for letter in &letters {
        let reason = match &letter.reason_text {
            Some(text) => format!("{}: {text}", letter.reason),
            None => letter.reason.clone(),
        };
        table.row([
            format!("{}/{}", letter.partition, letter.offset),
            rfc3339(letter.record.timestamp()),
            letter.deliveries.to_string(),
            short(&reason),
            short(&String::from_utf8_lossy(letter.record.value())),
        ]);
    }
    out.result(&table.render(out.painter(), 0))?;
    if letters.len() == args.limit {
        out.note(|p| {
            format!(
                "there may be more; {} shows them\n",
                p.paint(Style::Literal, "-n N")
            )
        });
    }
    Ok(())
}

/// The beginning of a text, on one line.
fn short(text: &str) -> String {
    const MOST: usize = 60;
    let line = text.lines().next().unwrap_or_default();
    if line.len() == text.len() && line.chars().count() <= MOST {
        return line.to_owned();
    }
    let cut: String = line.chars().take(MOST).collect();
    format!("{cut}…")
}

fn json(letter: &DeadLetter) -> String {
    document("dead_letter", 1, |doc| {
        fields(doc, &format!("{}.dlq", letter.stream), &letter.record);
        let mut origin = doc.object("origin");
        origin.str("stream", &letter.stream);
        origin.uint("partition", letter.partition.into());
        origin.uint("offset", letter.offset.get());
        origin.str("subscription", &letter.subscription);
        origin.uint("deliveries", letter.deliveries.into());
        origin.str("reason", &letter.reason);
        origin.opt_str("reason_text", letter.reason_text.as_deref());
    })
}

async fn redrive(args: &QueueRedrive, out: Out) -> Outcome {
    let client = connect(&args.queue.connection).await?;
    let letters = args.queue.open(&client).dead_letters();
    let given = letters.redrive_up_to(args.limit.unwrap_or(u64::MAX)).await;
    let given = given.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&document("redriven", 1, |doc| {
            doc.str("stream", &args.queue.name);
            doc.str("subscription", args.queue.of());
            doc.uint("messages", given);
        }));
    }
    out.note(|p| {
        format!(
            "published {} to {} again\n",
            count(given, "message"),
            p.plain(&args.queue.name)
        )
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::short;

    #[test]
    fn a_long_value_is_cut() {
        assert_eq!(short("one line"), "one line");
        assert_eq!(short("one\ntwo"), "one…");
        assert_eq!(short(&"é".repeat(60)), "é".repeat(60));
        assert_eq!(short(&"é".repeat(61)), format!("{}…", "é".repeat(60)));
        assert_eq!(short(""), "");
    }
}
