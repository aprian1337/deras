// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras subscription`: creates, lists, describes, changes, purges and
//! deletes the subscriptions of a stream.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::{Duration, SystemTime};

use deras::{
    Client, ErrorCode, Start, SubscriptionInfo, SubscriptionPartition, SubscriptionSummary,
};
use deras_term::json::document;
use deras_term::{Painter, Style, Table};
use tokio::time::timeout;

use crate::cli::{
    Purge, Subscribe, SubscriptionAlter, SubscriptionCommand, SubscriptionDelete, SubscriptionName,
};
use crate::connect::{connect, explain};
use crate::out::{Failed, Out, Outcome};
use crate::stream::{ask, count, source};
use crate::time::{ago, unix_ms};

/// How long to look for the oldest messages of a subscription.
const LOOK: Duration = Duration::from_secs(5);

pub(crate) async fn run(command: SubscriptionCommand, out: Out) -> Outcome {
    match command {
        SubscriptionCommand::Create(args) => create(args, out).await,
        SubscriptionCommand::List(args) => {
            let client = connect(&args.connection).await?;
            let listed = client.admin().list_subscriptions(&args.name).await;
            list(&args.name, &listed.map_err(|e| explain(&e))?, out)
        }
        SubscriptionCommand::Describe(args) => {
            let client = connect(&args.connection).await?;
            describe(&client, &args.stream, &args.name, out).await
        }
        SubscriptionCommand::Alter(args) => alter(args, out).await,
        SubscriptionCommand::Purge(args) => {
            let SubscriptionName {
                stream,
                name,
                connection,
            } = &args.subscription;
            confirm_purge(name, &args.purge)?;
            let client = connect(connection).await?;
            purge(&client, stream, name, &args.purge, out).await
        }
        SubscriptionCommand::Pause(args) => {
            let client = connect(&args.connection).await?;
            pause(&client, &args.stream, &args.name, true, out).await
        }
        SubscriptionCommand::Resume(args) => {
            let client = connect(&args.connection).await?;
            pause(&client, &args.stream, &args.name, false, out).await
        }
        SubscriptionCommand::Delete(args) => delete(args, out).await,
    }
}

async fn create(args: Subscribe, out: Out) -> Outcome {
    let of = &args.subscription;
    let client = connect(&of.connection).await?;
    let start = args.from.start(SystemTime::now());
    let mut new = client
        .admin()
        .create_subscription(&of.stream, &of.name)
        .mode(args.mode)
        .start(start);
    if let Some(filter) = args.filter {
        new = new.filter(filter);
    }
    for (name, value) in args.settings {
        new = new.setting(name, value);
    }
    let made = new.create().await.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&json(&of.stream, &made, &Seen::default()));
    }
    out.note(|p| {
        format!(
            "created subscription {} of stream {}\n",
            p.plain(&made.name),
            p.plain(&of.stream)
        )
    });
    Ok(())
}

async fn alter(args: SubscriptionAlter, out: Out) -> Outcome {
    let of = &args.subscription;
    let client = connect(&of.connection).await?;
    let mut change = client.admin().alter_subscription(&of.stream, &of.name);
    if let Some(filter) = args.filter {
        change = change.filter(if filter == ">" { String::new() } else { filter });
    }
    for (name, value) in args.settings {
        change = change.setting(name, value);
    }
    for name in args.reset {
        change = change.reset(name);
    }
    change.apply().await.map_err(|e| explain(&e))?;
    describe(&client, &of.stream, &of.name, out).await
}

async fn delete(args: SubscriptionDelete, out: Out) -> Outcome {
    let SubscriptionName {
        stream,
        name,
        connection,
    } = &args.subscription;
    if !args.yes {
        ask(
            name,
            &format!("deleting subscription `{name}` forgets which messages are done"),
            &format!(
                "this deletes subscription {} and forgets which messages are done",
                Painter::PLAIN.plain(name)
            ),
        )?;
    }
    let client = connect(connection).await?;
    let deleted = client.admin().delete_subscription(stream, name).await;
    deleted.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&document("subscription_deleted", 1, |doc| {
            doc.str("stream", stream);
            doc.str("name", name);
        }));
    }
    out.note(|p| format!("deleted subscription {}\n", p.plain(name)));
    Ok(())
}

/// Asks before messages are dropped, unless told not to.
pub(crate) fn confirm_purge(name: &str, purge: &Purge) -> Result<(), Failed> {
    if purge.yes {
        return Ok(());
    }
    ask(
        name,
        &format!("purging `{name}` drops messages that nobody handled"),
        &format!(
            "this drops messages of {} that nobody handled",
            Painter::PLAIN.plain(name)
        ),
    )
}

pub(crate) async fn purge(
    client: &Client,
    stream: &str,
    name: &str,
    args: &Purge,
    out: Out,
) -> Outcome {
    let to = args
        .before
        .map_or(Start::Latest, |at| at.start(SystemTime::now()));
    let purged = client.admin().purge_subscription(stream, name, to).await;
    let purged = purged.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&document("purged", 1, |doc| {
            doc.str("stream", stream);
            doc.str("subscription", name);
            doc.uint("messages", purged);
        }));
    }
    out.note(|p| {
        format!(
            "dropped {} from {}\n",
            count(purged, "message"),
            p.plain(name)
        )
    });
    Ok(())
}

pub(crate) async fn pause(
    client: &Client,
    stream: &str,
    name: &str,
    on: bool,
    out: Out,
) -> Outcome {
    let change = client.admin().alter_subscription(stream, name).paused(on);
    let changed = change.apply().await.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&json(stream, &changed, &Seen::default()));
    }
    let what = if on { "paused" } else { "resumed" };
    out.note(|p| format!("{what} {}\n", p.plain(name)));
    Ok(())
}

/// Shows a subscription and what waits there.
pub(crate) async fn describe(client: &Client, stream: &str, name: &str, out: Out) -> Outcome {
    let found = client.admin().describe_subscription(stream, name).await;
    let found = found.map_err(|e| explain(&e))?;
    let seen = look(client, stream, &found).await;
    if out.is_json() {
        out.result(&json(stream, &found, &seen))
    } else {
        out.result(&text(stream, &found, &seen, out.painter()))
    }
}

/// What the messages themselves say of a subscription.
#[derive(Debug, Default)]
struct Seen {
    /// When the oldest message of each partition was published.
    oldest: BTreeMap<u32, SystemTime>,
}

/// Reads the oldest message of each partition. One that cannot be read in
/// time is left out.
async fn look(client: &Client, stream: &str, found: &SubscriptionInfo) -> Seen {
    let mut seen = Seen::default();
    let waiting: Vec<_> = found
        .partitions
        .iter()
        .filter(|partition| partition.backlog > 0)
        .collect();
    if waiting.is_empty() {
        return seen;
    }
    let consumer = client
        .stream(stream)
        .consumer()
        .partitions(waiting.iter().map(|partition| partition.index))
        .positions(waiting.iter().map(|p| (p.index, p.oldest_offset)).collect())
        .configure(|consumer| consumer.max_in_flight = Some(1))
        .build()
        .await;
    let Ok(mut consumer) = consumer else {
        return seen;
    };
    let look = async {
        while seen.oldest.len() < waiting.len()
            && let Ok(record) = consumer.recv().await
        {
            seen.oldest
                .entry(record.partition())
                .or_insert_with(|| record.timestamp());
        }
    };
    let _ = timeout(LOOK, look).await;
    seen
}

/// Consumers attached: each is to every partition.
fn consumers(found: &SubscriptionInfo) -> u32 {
    let partitions = found.partitions.iter();
    partitions.map(|p| p.consumers).max().unwrap_or(0)
}

fn text(stream: &str, found: &SubscriptionInfo, seen: &Seen, painter: Painter) -> String {
    let mut out = String::new();
    let now = SystemTime::now();
    let age = |at: Option<&SystemTime>| at.map_or_else(|| "-".to_owned(), |at| ago(*at, now));
    let mut facts = Table::new();
    facts.row(["subscription", &found.name]);
    facts.row(["stream", stream]);
    facts.row(["id", &found.id]);
    facts.row(["mode", &found.mode.to_string()]);
    facts.row(["filter", found.filter.as_deref().unwrap_or(">")]);
    facts.row(["consumers", &consumers(found).to_string()]);
    facts.row(["not done", &found.backlog().to_string()]);
    facts.row(["oldest", &age(seen.oldest.values().min())]);
    out.push_str(&facts.render(painter, 0));

    let _ = writeln!(out, "\n{}", painter.paint(Style::Heading, "Settings:"));
    let mut settings = Table::new().style(2, Style::Muted);
    for setting in &found.settings {
        settings.row([&setting.name, &setting.value, source(setting.source)]);
    }
    out.push_str(&settings.render(painter, 2));

    let _ = writeln!(out, "\n{}", painter.paint(Style::Heading, "Partitions:"));
    let mut partitions = Table::new().header([
        "partition",
        "ready",
        "in flight",
        "waiting",
        "dying",
        "oldest offset",
        "oldest",
    ]);
    for partition in &found.partitions {
        partitions.row([
            partition.index.to_string(),
            partition.ready().to_string(),
            partition.in_flight.to_string(),
            partition.waiting.to_string(),
            partition.dying.to_string(),
            partition.oldest_offset.to_string(),
            age(seen.oldest.get(&partition.index)),
        ]);
    }
    out.push_str(&partitions.render(painter, 2));

    let troubles: Vec<_> = found.partitions.iter().flat_map(troubles).collect();
    if !troubles.is_empty() {
        let _ = writeln!(out, "\n{}", painter.paint(Style::Heading, "Problems:"));
        for (index, trouble) in troubles {
            let _ = writeln!(out, "  partition {index}: {trouble}");
        }
    }
    out
}

fn error_name(code: ErrorCode) -> String {
    code.name().map_or_else(|| code.to_string(), str::to_owned)
}

/// What keeps the subscription from its messages on a partition.
fn troubles(partition: &SubscriptionPartition) -> Vec<(u32, String)> {
    let dead_letters = partition.dead_letter_error.map(|code| {
        let whose = if partition.refused == 0 {
            "its dead letters: they are kept and tried again".to_owned()
        } else {
            let count = partition.refused;
            format!("{count} of its dead letters: they are kept and tried again every minute")
        };
        let error = error_name(code);
        format!("the dead-letter stream answers {error} to {whose}")
    });
    let rests = partition.rests_until.map(|until| {
        let left = until.duration_since(SystemTime::now()).unwrap_or_default();
        format!(
            "too many deliveries failed, and nothing is handed out for {} s: see the setting \
             pause_at_failures",
            left.as_millis().div_ceil(1000)
        )
    });
    let all = dead_letters.into_iter().chain(rests);
    all.map(|trouble| (partition.index, trouble)).collect()
}

fn json(stream: &str, found: &SubscriptionInfo, seen: &Seen) -> String {
    let time = |at: Option<&SystemTime>| at.map(|at| unix_ms(*at));
    document("subscription", 1, |doc| {
        doc.str("stream", stream);
        doc.str("name", &found.name);
        doc.str("id", &found.id);
        doc.str("mode", &found.mode.to_string());
        doc.opt_str("filter", found.filter.as_deref());
        doc.uint("consumers", consumers(found).into());
        doc.uint("backlog", found.backlog());
        doc.opt_int("oldest_timestamp_ms", time(seen.oldest.values().min()));
        {
            let mut settings = doc.array("settings");
            for setting in &found.settings {
                let mut item = settings.object();
                item.str("name", &setting.name);
                item.str("value", &setting.value);
                item.str("source", source(setting.source));
            }
        }
        let mut partitions = doc.array("partitions");
        for partition in &found.partitions {
            let mut item = partitions.object();
            item.uint("partition", partition.index.into());
            item.uint("backlog", partition.backlog);
            item.uint("ready", partition.ready());
            item.uint("in_flight", partition.in_flight);
            item.uint("waiting", partition.waiting);
            item.uint("dying", partition.dying);
            let error = partition.dead_letter_error.map(error_name);
            item.opt_str("dead_letter_error", error.as_deref());
            item.uint("dead_letters_refused", partition.refused);
            item.opt_int("rests_until_ms", time(partition.rests_until.as_ref()));
            item.uint("oldest_offset", partition.oldest_offset.get());
            item.opt_int(
                "oldest_timestamp_ms",
                time(seen.oldest.get(&partition.index)),
            );
        }
    })
}

fn list(stream: &str, listed: &[SubscriptionSummary], out: Out) -> Outcome {
    if out.is_json() {
        return out.result(&document("subscription_list", 1, |doc| {
            doc.str("stream", stream);
            let mut list = doc.array("subscriptions");
            for subscription in listed {
                let mut item = list.object();
                item.str("name", &subscription.name);
                item.str("id", &subscription.id);
                item.str("mode", &subscription.mode.to_string());
                item.uint("backlog", subscription.backlog);
                item.uint("in_flight", subscription.in_flight);
            }
        }));
    }
    if listed.is_empty() {
        out.note(|p| {
            format!(
                "stream {} has no subscriptions; {} makes one\n",
                p.plain(stream),
                p.paint(Style::Literal, "deras subscription create STREAM NAME")
            )
        });
        return Ok(());
    }
    let mut table = Table::new()
        .header(["subscription", "mode", "not done", "in flight"])
        .style(0, Style::Literal);
    for subscription in listed {
        table.row([
            subscription.name.clone(),
            subscription.mode.to_string(),
            subscription.backlog.to_string(),
            subscription.in_flight.to_string(),
        ]);
    }
    out.result(&table.render(out.painter(), 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_wrong_on_a_partition_is_told_in_words() {
        let mut partition = SubscriptionPartition::default();
        assert_eq!(troubles(&partition), []);

        partition.index = 3;
        partition.dead_letter_error = Some(ErrorCode::STREAM_FULL);
        let all = "the dead-letter stream answers stream_full to its dead letters: they are kept \
                   and tried again";
        assert_eq!(troubles(&partition), [(3, all.to_owned())]);

        partition.refused = 2;
        partition.rests_until = Some(SystemTime::now() + Duration::from_millis(59_500));
        let found = troubles(&partition);
        assert_eq!(found.len(), 2);
        assert!(
            found[0].1.contains("stream_full to 2 of its dead letters"),
            "{found:?}"
        );
        assert!(
            found[1].1.contains("nothing is handed out for 60 s"),
            "{found:?}"
        );
    }
}
