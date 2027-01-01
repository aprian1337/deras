// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras group`: the consumer groups of a stream, which are subscriptions
//! with the mode `group`.

use std::time::SystemTime;

use deras::{Client, SubscriptionInfo, SubscriptionMode, SubscriptionPartition};
use deras_term::json::document;
use deras_term::{Painter, Style, Table};

use crate::cli::{Describe, GroupCommand, GroupReset, SubscriptionDelete, SubscriptionName};
use crate::connect::{connect, explain};
use crate::out::{Failed, Out, Outcome};
use crate::stream::ask;

pub(crate) async fn run(command: GroupCommand, out: Out) -> Outcome {
    match command {
        GroupCommand::List(args) => list(&args, out).await,
        GroupCommand::Describe(args) => describe(&args, out).await,
        GroupCommand::Reset(args) => reset(args, out).await,
        GroupCommand::Delete(args) => delete(&args, out).await,
    }
}

/// Looks up a group. A subscription of another mode is not one.
async fn find(client: &Client, stream: &str, name: &str) -> Result<SubscriptionInfo, Failed> {
    let found = client.admin().describe_subscription(stream, name).await;
    let found = found.map_err(|e| explain(&e))?;
    if found.mode == SubscriptionMode::Group {
        return Ok(found);
    }
    Err(Failed::new(
        format!(
            "{} is a subscription with the mode {}, not a consumer group",
            Painter::PLAIN.plain(name),
            found.mode
        ),
        "use `deras subscription` for it",
    ))
}

/// The member that has a partition: its instance ID, or the first digits of
/// the ID it made up.
fn owner(group: &SubscriptionInfo, partition: u32) -> Option<String> {
    let mut members = group.members.iter();
    let member = members.find(|member| member.partitions.contains(&partition))?;
    Some(match &member.instance_id {
        Some(instance) => instance.clone(),
        None => short(&member.id),
    })
}

fn short(id: &str) -> String {
    id.chars().take(8).collect()
}

fn end(partition: &SubscriptionPartition) -> u64 {
    let committed = partition.oldest_offset.get();
    committed.saturating_add(partition.backlog)
}

async fn list(args: &Describe, out: Out) -> Outcome {
    let client = connect(&args.connection).await?;
    let admin = client.admin();
    let listed = admin.list_subscriptions(&args.name).await;
    let mut groups = Vec::new();
    for group in listed.map_err(|e| explain(&e))? {
        if group.mode != SubscriptionMode::Group {
            continue;
        }
        let found = admin.describe_subscription(&args.name, &group.name).await;
        groups.push(found.map_err(|e| explain(&e))?);
    }
    if out.is_json() {
        return out.result(&document("group_list", 1, |doc| {
            doc.str("stream", &args.name);
            let mut list = doc.array("groups");
            for group in &groups {
                let mut item = list.object();
                item.str("name", &group.name);
                item.str("id", &group.id);
                item.uint("members", group.members.len() as u64);
                item.uint("lag", group.backlog());
            }
        }));
    }
    if groups.is_empty() {
        out.note(|p| {
            format!(
                "stream {} has no consumer groups; {} joins one\n",
                p.plain(&args.name),
                p.paint(Style::Literal, "deras consume STREAM --group NAME")
            )
        });
        return Ok(());
    }
    let mut table = Table::new()
        .header(["group", "members", "lag"])
        .style(0, Style::Literal);
    for group in &groups {
        table.row([
            group.name.clone(),
            group.members.len().to_string(),
            group.backlog().to_string(),
        ]);
    }
    out.result(&table.render(out.painter(), 0))
}

async fn describe(args: &SubscriptionName, out: Out) -> Outcome {
    let client = connect(&args.connection).await?;
    let group = find(&client, &args.stream, &args.name).await?;
    if out.is_json() {
        out.result(&json(&args.stream, &group))
    } else {
        out.result(&text(&args.stream, &group, out.painter()))
    }
}

fn text(stream: &str, group: &SubscriptionInfo, painter: Painter) -> String {
    let mut out = String::new();
    let mut facts = Table::new();
    facts.row(["group", &group.name]);
    facts.row(["stream", stream]);
    facts.row(["id", &group.id]);
    facts.row(["filter", group.filter.as_deref().unwrap_or(">")]);
    facts.row(["members", &group.members.len().to_string()]);
    facts.row(["lag", &group.backlog().to_string()]);
    out.push_str(&facts.render(painter, 0));

    if !group.members.is_empty() {
        heading(&mut out, painter, "Members:");
        let mut members = Table::new().header(["member", "instance", "partitions"]);
        for member in &group.members {
            let partitions: Vec<_> = member.partitions.iter().map(u32::to_string).collect();
            let none = || "-".to_owned();
            members.row([
                short(&member.id),
                member.instance_id.clone().unwrap_or_else(none),
                if partitions.is_empty() {
                    none()
                } else {
                    partitions.join(", ")
                },
            ]);
        }
        out.push_str(&members.render(painter, 2));
    }

    heading(&mut out, painter, "Partitions:");
    let mut partitions = Table::new().header(["partition", "committed", "end", "lag", "member"]);
    for partition in &group.partitions {
        partitions.row([
            partition.index.to_string(),
            partition.oldest_offset.to_string(),
            end(partition).to_string(),
            partition.backlog.to_string(),
            owner(group, partition.index).unwrap_or_else(|| "-".to_owned()),
        ]);
    }
    out.push_str(&partitions.render(painter, 2));
    out
}

fn heading(out: &mut String, painter: Painter, text: &str) {
    out.push('\n');
    out.push_str(&painter.paint(Style::Heading, text).to_string());
    out.push('\n');
}

fn json(stream: &str, group: &SubscriptionInfo) -> String {
    document("group", 1, |doc| {
        doc.str("stream", stream);
        doc.str("name", &group.name);
        doc.str("id", &group.id);
        doc.opt_str("filter", group.filter.as_deref());
        doc.uint("lag", group.backlog());
        {
            let mut members = doc.array("members");
            for member in &group.members {
                let mut item = members.object();
                item.str("id", &member.id);
                item.opt_str("instance_id", member.instance_id.as_deref());
            }
        }
        let mut partitions = doc.array("partitions");
        for partition in &group.partitions {
            let mut item = partitions.object();
            item.uint("partition", partition.index.into());
            item.uint("committed_offset", partition.oldest_offset.get());
            item.uint("end_offset", end(partition));
            item.uint("lag", partition.backlog);
            let mut members = group.members.iter();
            let owner = members.find(|member| member.partitions.contains(&partition.index));
            item.opt_str("member", owner.map(|member| member.id.as_str()));
        }
    })
}

async fn reset(args: GroupReset, out: Out) -> Outcome {
    let of = &args.subscription;
    let client = connect(&of.connection).await?;
    find(&client, &of.stream, &of.name).await?;
    let to = args.to.start(SystemTime::now());
    let mut seek = client
        .admin()
        .seek_subscription(&of.stream, &of.name, to)
        .dry_run(args.dry_run);
    if !args.partitions.is_empty() {
        seek = seek.partitions(args.partitions);
    }
    let moved = seek.apply().await.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&document("group_reset", 1, |doc| {
            doc.str("stream", &of.stream);
            doc.str("name", &of.name);
            doc.bool("dry_run", args.dry_run);
            let mut partitions = doc.array("partitions");
            for moved in &moved {
                let mut item = partitions.object();
                item.uint("partition", moved.index.into());
                item.uint("from", moved.from.get());
                item.uint("to", moved.to.get());
            }
        }));
    }
    let mut table = Table::new().header(["partition", "from", "to", "records"]);
    for moved in &moved {
        let (from, to) = (moved.from.get(), moved.to.get());
        table.row([
            moved.index.to_string(),
            from.to_string(),
            to.to_string(),
            change(from, to),
        ]);
    }
    out.result(&table.render(out.painter(), 0))?;
    out.note(|p| {
        let name = p.plain(&of.name).to_string();
        if args.dry_run {
            format!(
                "nothing changed; leave out {} to move {name}\n",
                p.paint(Style::Literal, "--dry-run")
            )
        } else {
            format!("{name} goes on from there\n")
        }
    });
    Ok(())
}

/// What a move means for the records in between.
fn change(from: u64, to: u64) -> String {
    match from.cmp(&to) {
        std::cmp::Ordering::Less => format!("{} skipped", to - from),
        std::cmp::Ordering::Equal => "none".to_owned(),
        std::cmp::Ordering::Greater => format!("{} again", from - to),
    }
}

async fn delete(args: &SubscriptionDelete, out: Out) -> Outcome {
    let SubscriptionName {
        stream,
        name,
        connection,
    } = &args.subscription;
    if !args.yes {
        ask(
            name,
            &format!("deleting group `{name}` forgets how far it got"),
            &format!(
                "this deletes consumer group {} and forgets how far it got",
                Painter::PLAIN.plain(name)
            ),
        )?;
    }
    let client = connect(connection).await?;
    find(&client, stream, name).await?;
    let deleted = client.admin().delete_subscription(stream, name).await;
    deleted.map_err(|e| explain(&e))?;
    if out.is_json() {
        return out.result(&document("group_deleted", 1, |doc| {
            doc.str("stream", stream);
            doc.str("name", name);
        }));
    }
    out.note(|p| format!("deleted group {}\n", p.plain(name)));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::change;

    #[test]
    fn a_move_says_what_becomes_of_the_records() {
        assert_eq!(change(3, 10), "7 skipped");
        assert_eq!(change(10, 3), "7 again");
        assert_eq!(change(3, 3), "none");
    }
}
