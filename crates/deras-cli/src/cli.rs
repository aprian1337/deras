// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The commands and their options.
//!
//! The parser, the help text and the reference page on the site all come
//! from these definitions, so none can disagree with another.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use clap::{Args, CommandFactory as _, Parser, Subcommand};
use deras::SubscriptionMode;
use deras_term::{ColorChoice, Format};

use crate::time::Place;

/// Runs a Deras node, and creates, writes and reads its streams.
#[derive(Debug, Parser)]
#[command(
    name = "deras",
    bin_name = "deras",
    disable_help_flag = true,
    disable_help_subcommand = true,
    disable_version_flag = true,
    infer_long_args = false
)]
pub(crate) struct Cli {
    #[command(flatten)]
    pub(crate) global: Global,
    #[command(subcommand)]
    pub(crate) command: Command,
}

/// The whole command line, as help and the reference page read it.
pub(crate) fn definition() -> clap::Command {
    let mut command = Cli::command();
    command.build();
    command
}

/// Options every command takes.
#[derive(Args, Clone, Copy, Debug)]
pub(crate) struct Global {
    /// text, or json for scripts: one document per line
    #[arg(long, global = true, value_name = "FORMAT", default_value = "text", hide_default_value = true, value_parser = format)]
    pub(crate) output: Format,
    /// Print only the result, warnings and errors
    #[arg(short, long, global = true)]
    pub(crate) quiet: bool,
    /// Auto, always, or never (default auto)
    #[arg(long, global = true, value_name = "WHEN", default_value = "auto", hide_default_value = true, value_parser = color)]
    pub(crate) color: ColorChoice,
    /// Print this text
    #[arg(short, long, global = true)]
    pub(crate) help: bool,
}

fn format(text: &str) -> Result<Format, String> {
    Format::parse(text).ok_or_else(|| format!("set it to {}", Format::EXPECTED))
}

fn color(text: &str) -> Result<ColorChoice, String> {
    ColorChoice::parse(text).ok_or_else(|| format!("set it to {}", ColorChoice::EXPECTED))
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Run a node
    Start(Node),
    /// Run a node to try things on; its data is gone when it stops
    Dev(Dev),
    /// Create, list, describe, change, and delete streams
    #[command(subcommand)]
    Stream(StreamCommand),
    /// Create, watch, and work with queues, whose messages are done one by one
    #[command(subcommand)]
    Queue(QueueCommand),
    /// Create, list, describe, change, and delete the subscriptions of a stream
    #[command(subcommand)]
    Subscription(SubscriptionCommand),
    /// List, watch, move, and delete consumer groups, which share a stream's partitions
    #[command(subcommand)]
    Group(GroupCommand),
    /// Write records to a stream
    Produce(Produce),
    /// Read the records of a stream
    Consume(Consume),
    /// Print the records of a stream as they arrive
    Tail(Tail),
    /// Check and print the configuration of a node without starting it
    Config(Node),
    /// Check this machine for what slows a node down, and fix it
    Tune(Tune),
    /// Print the version, and check for a newer one
    Version(Version),
    /// Replace this program with the newest release
    Upgrade(Upgrade),
    /// Print the reference of every command in Markdown
    #[command(hide = true)]
    Reference,
}

/// Commands `deras-server` reads itself: its options are the node's
/// configuration table.
#[derive(Args, Debug)]
pub(crate) struct Node {
    /// Options of the node's configuration
    #[arg(
        value_name = "options",
        trailing_var_arg = true,
        allow_hyphen_values = true
    )]
    #[expect(dead_code, reason = "the node reads the command line itself")]
    pub(crate) args: Vec<String>,
}

/// How to reach the server.
#[derive(Args, Clone, Debug)]
pub(crate) struct Connection {
    /// Address of a node, such as `deras://broker-1:7400` (also `DERAS_SERVERS`; default
    /// `deras://localhost:7400`)
    #[arg(long, value_name = "URL", help_heading = "Connection")]
    pub(crate) server: Option<String>,
    /// TOML file with the client's options, as for the Rust SDK
    #[arg(long, value_name = "PATH", help_heading = "Connection")]
    pub(crate) client_config: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub(crate) struct Dev {
    /// Where the node listens; port 0 picks a free one
    #[arg(long, value_name = "ADDRESS", default_value = "127.0.0.1:7400")]
    pub(crate) listen: SocketAddr,
    /// Keep the data here instead of in a directory that is removed at the end
    #[arg(long, value_name = "PATH")]
    pub(crate) data_dir: Option<PathBuf>,
    /// How many shards the node runs, each with a thread
    #[arg(long, value_name = "N", default_value = "1")]
    pub(crate) shards: NonZeroUsize,
    /// Start without the sample stream
    #[arg(long)]
    pub(crate) no_sample: bool,
    /// Print the node's log too
    #[arg(short, long)]
    pub(crate) verbose: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum StreamCommand {
    /// Create a stream
    Create(Create),
    /// List every stream
    List(List),
    /// Show a stream's subjects, settings, and partitions
    Describe(Describe),
    /// Change a stream's settings, or add partitions
    Alter(Alter),
    /// Remove records of a stream for good, read or not
    Purge(StreamPurge),
    /// Delete a stream and every record in it
    Delete(Delete),
}

#[derive(Args, Debug)]
pub(crate) struct Create {
    /// Name of the new stream
    #[arg(value_name = "STREAM")]
    pub(crate) name: String,
    /// Subject patterns the stream captures, separated by commas (default: its name, and every
    /// subject below it)
    #[arg(long, value_name = "PATTERNS", value_delimiter = ',')]
    pub(crate) subjects: Vec<String>,
    /// How many partitions it has (default 1)
    #[arg(long, value_name = "N")]
    pub(crate) partitions: Option<u32>,
    /// A setting, such as `retention_ms=86400000`; can be given more than once
    #[arg(long = "set", value_name = "NAME=VALUE", value_parser = pair)]
    pub(crate) settings: Vec<(String, String)>,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct List {
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct Describe {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) name: String,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
#[group(id = "change", required = true, multiple = true, args = ["partitions", "settings", "reset"])]
pub(crate) struct Alter {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) name: String,
    /// How many partitions it has from now on; never fewer than before
    #[arg(long, value_name = "N")]
    pub(crate) partitions: Option<u32>,
    /// A setting to change, such as `retention_ms=86400000`; can be given more than once
    #[arg(long = "set", value_name = "NAME=VALUE", value_parser = pair)]
    pub(crate) settings: Vec<(String, String)>,
    /// A setting to put back to the node's default; can be given more than once
    #[arg(long, value_name = "NAME")]
    pub(crate) reset: Vec<String>,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct StreamPurge {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) name: String,
    /// Only records before this: a time such as `2026-01-31T09:00:00Z`, how long ago, such as 2h,
    /// or, with `--partition`, an offset (default: all there are)
    #[arg(long, value_name = "WHERE", value_parser = before)]
    pub(crate) before: Option<Place>,
    /// Only records whose subject matches this pattern, such as `orders.eu.>`
    #[arg(long, value_name = "PATTERN")]
    pub(crate) subject: Option<String>,
    /// Only this partition
    #[arg(long, value_name = "N")]
    pub(crate) partition: Option<u32>,
    /// Purge without asking; needed when nobody is at the terminal
    #[arg(long)]
    pub(crate) yes: bool,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct Delete {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) name: String,
    /// Delete without asking; needed when nobody is at the terminal
    #[arg(long)]
    pub(crate) yes: bool,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Debug, Subcommand)]
pub(crate) enum QueueCommand {
    /// Create a queue: a stream, and the subscription that hands out its messages
    Create(QueueCreate),
    /// Show how many messages wait, since when, and the queue's settings
    Describe(QueueName),
    /// Take messages, print them, and ack each
    Consume(QueueConsume),
    /// Drop the messages that are not done yet
    Purge(QueuePurge),
    /// Hand out no more messages for now
    Pause(QueueName),
    /// Hand out messages again
    Resume(QueueName),
    /// Print the messages the queue gave up on, and why
    DeadLetters(QueueDead),
    /// Publish the messages the queue gave up on again
    Redrive(QueueRedrive),
}

/// Which queue.
#[derive(Args, Debug)]
pub(crate) struct QueueName {
    /// Name of the queue
    #[arg(value_name = "QUEUE")]
    pub(crate) name: String,
    /// Its subscription (default: the one with the queue's name)
    #[arg(long, value_name = "NAME")]
    pub(crate) subscription: Option<String>,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct QueueCreate {
    #[command(flatten)]
    pub(crate) queue: QueueName,
    /// How many partitions it has (default 1)
    #[arg(long, value_name = "N")]
    pub(crate) partitions: Option<u32>,
    /// Who may get which message: shared, key-shared, failover, or exclusive
    #[arg(long, value_name = "MODE", default_value = "shared", value_parser = mode)]
    pub(crate) mode: SubscriptionMode,
    /// A setting of its subscription, such as `max_deliveries=5`; can be given more than once
    #[arg(long = "set", value_name = "NAME=VALUE", value_parser = pair)]
    pub(crate) settings: Vec<(String, String)>,
}

#[derive(Args, Debug)]
pub(crate) struct QueueConsume {
    #[command(flatten)]
    pub(crate) queue: QueueName,
    /// Wait for new messages instead of stopping when none is ready
    #[arg(short, long)]
    pub(crate) follow: bool,
    /// Stop after this many messages
    #[arg(short = 'n', long, value_name = "N")]
    pub(crate) limit: Option<u64>,
    /// Send them to the dead letters with this reason instead
    #[arg(long, value_name = "REASON")]
    pub(crate) reject: Option<String>,
    /// Print partition, offset, time, subject, and key before each value
    #[arg(short, long)]
    pub(crate) verbose: bool,
}

#[derive(Args, Debug)]
pub(crate) struct QueuePurge {
    #[command(flatten)]
    pub(crate) queue: QueueName,
    #[command(flatten)]
    pub(crate) purge: Purge,
}

/// What a purge drops.
#[derive(Args, Debug)]
pub(crate) struct Purge {
    /// Only messages published before this time, such as `2026-01-31T09:00:00Z`, or this long ago,
    /// such as 2h
    #[arg(long, value_name = "WHEN", value_parser = when)]
    pub(crate) before: Option<Place>,
    /// Purge without asking; needed when nobody is at the terminal
    #[arg(long)]
    pub(crate) yes: bool,
}

#[derive(Args, Debug)]
pub(crate) struct QueueDead {
    #[command(flatten)]
    pub(crate) queue: QueueName,
    /// Print at most this many, the oldest first
    #[arg(short = 'n', long, value_name = "N", default_value = "20")]
    pub(crate) limit: usize,
}

#[derive(Args, Debug)]
pub(crate) struct QueueRedrive {
    #[command(flatten)]
    pub(crate) queue: QueueName,
    /// Publish at most this many, the oldest first
    #[arg(short = 'n', long, value_name = "N")]
    pub(crate) limit: Option<u64>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum SubscriptionCommand {
    /// Create a subscription, which keeps track of each message of the stream
    Create(Subscribe),
    /// List the subscriptions of a stream
    List(Describe),
    /// Show how many messages wait, since when, and its settings
    Describe(SubscriptionName),
    /// Change its settings or its filter
    Alter(SubscriptionAlter),
    /// Drop the messages that are not done yet; the stream keeps them
    Purge(SubscriptionPurge),
    /// Hand out no more messages for now
    Pause(SubscriptionName),
    /// Hand out messages again
    Resume(SubscriptionName),
    /// Delete a subscription and what it knows of its messages; the stream keeps them
    Delete(SubscriptionDelete),
}

/// Which subscription.
#[derive(Args, Debug)]
pub(crate) struct SubscriptionName {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) stream: String,
    /// Name of the subscription
    #[arg(value_name = "NAME")]
    pub(crate) name: String,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct Subscribe {
    #[command(flatten)]
    pub(crate) subscription: SubscriptionName,
    /// Who may get which message: shared, key-shared, failover, or exclusive; or group, for a
    /// consumer group
    #[arg(long, value_name = "MODE", default_value = "shared", value_parser = any_mode)]
    pub(crate) mode: SubscriptionMode,
    /// Take only messages whose subject matches, such as `orders.eu.*`; separate patterns with
    /// commas
    #[arg(long, value_name = "PATTERNS")]
    pub(crate) filter: Option<String>,
    /// Where it starts: earliest, latest, a time such as `2026-01-31T09:00:00Z`, or how long ago,
    /// such as 15m
    #[arg(long, value_name = "WHERE", default_value = "earliest")]
    pub(crate) from: Place,
    /// A setting, such as `max_deliveries=5`; can be given more than once
    #[arg(long = "set", value_name = "NAME=VALUE", value_parser = pair)]
    pub(crate) settings: Vec<(String, String)>,
}

#[derive(Args, Debug)]
#[group(id = "change", required = true, multiple = true, args = ["filter", "settings", "reset"])]
pub(crate) struct SubscriptionAlter {
    #[command(flatten)]
    pub(crate) subscription: SubscriptionName,
    /// Take only messages whose subject matches from now on; `>` takes all
    #[arg(long, value_name = "PATTERNS")]
    pub(crate) filter: Option<String>,
    /// A setting to change, such as `max_deliveries=5`; can be given more than once
    #[arg(long = "set", value_name = "NAME=VALUE", value_parser = pair)]
    pub(crate) settings: Vec<(String, String)>,
    /// A setting to put back to its default; can be given more than once
    #[arg(long, value_name = "NAME")]
    pub(crate) reset: Vec<String>,
}

#[derive(Args, Debug)]
pub(crate) struct SubscriptionPurge {
    #[command(flatten)]
    pub(crate) subscription: SubscriptionName,
    #[command(flatten)]
    pub(crate) purge: Purge,
}

#[derive(Args, Debug)]
pub(crate) struct SubscriptionDelete {
    #[command(flatten)]
    pub(crate) subscription: SubscriptionName,
    /// Delete without asking; needed when nobody is at the terminal
    #[arg(long)]
    pub(crate) yes: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum GroupCommand {
    /// List the consumer groups of a stream, and how far behind each is
    List(Describe),
    /// Show a group's members, and how far it is on each partition
    Describe(SubscriptionName),
    /// Have a group go on from another place; its members have to be stopped
    Reset(GroupReset),
    /// Delete a group and how far it got; the stream keeps the records
    Delete(SubscriptionDelete),
}

#[derive(Args, Debug)]
pub(crate) struct GroupReset {
    #[command(flatten)]
    pub(crate) subscription: SubscriptionName,
    /// Where it goes on: earliest, latest, an offset, a time such as `2026-01-31T09:00:00Z`, or
    /// how long ago, such as 15m
    #[arg(long, value_name = "WHERE")]
    pub(crate) to: Place,
    /// Only on this partition; can be given more than once
    #[arg(long = "partition", value_name = "N")]
    pub(crate) partitions: Vec<u32>,
    /// Say where it would go on, and change nothing
    #[arg(long)]
    pub(crate) dry_run: bool,
}

#[derive(Args, Debug)]
pub(crate) struct Produce {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) stream: String,
    /// The records to write, one for each argument (default: one for each line of standard input)
    #[arg(value_name = "VALUE")]
    pub(crate) values: Vec<String>,
    /// Read the records from this file instead
    #[arg(long, value_name = "PATH", conflicts_with = "values")]
    pub(crate) file: Option<PathBuf>,
    /// Write the whole input as one record, line breaks and all
    #[arg(long, conflicts_with = "values")]
    pub(crate) whole: bool,
    /// Key of the records; records with one key stay in order
    #[arg(long, value_name = "KEY")]
    pub(crate) key: Option<String>,
    /// Take each record's key from the start of its line, up to this text
    #[arg(long, value_name = "TEXT", conflicts_with_all = ["key", "whole"], value_parser = separator)]
    pub(crate) key_separator: Option<String>,
    /// Subject of the records (default: the stream's name)
    #[arg(long, value_name = "SUBJECT")]
    pub(crate) subject: Option<String>,
    /// A header of the records; can be given more than once
    #[arg(long = "header", value_name = "NAME=VALUE", value_parser = pair)]
    pub(crate) headers: Vec<(String, String)>,
    /// Write to this partition, whatever the key
    #[arg(long, value_name = "N")]
    pub(crate) partition: Option<u32>,
    /// Write the one record only if the last one in its partition has this offset; `none` if there
    /// is to be none
    #[arg(long, value_name = "OFFSET", value_parser = last, conflicts_with = "expect_last_of_subject")]
    pub(crate) expect_last: Option<Last>,
    /// The same, for the last record with its subject; the stream needs `subject_index`
    #[arg(long, value_name = "OFFSET", value_parser = last)]
    pub(crate) expect_last_of_subject: Option<Last>,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

/// The offset a record expects the last one to have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Last(pub(crate) Option<u64>);

/// What to read and how to print it, for `consume` and `tail`.
#[derive(Args, Debug)]
pub(crate) struct Select {
    /// Name of the stream
    #[arg(value_name = "STREAM")]
    pub(crate) stream: String,
    /// Only records whose subject matches, such as `orders.eu.*`; separate patterns with commas
    #[arg(long, value_name = "PATTERNS")]
    pub(crate) filter: Option<String>,
    /// Only this partition; can be given more than once
    #[arg(long = "partition", value_name = "N")]
    pub(crate) partitions: Vec<u32>,
    /// Print partition, offset, time, subject, and key before each value
    #[arg(short, long)]
    pub(crate) verbose: bool,
}

#[derive(Args, Debug)]
pub(crate) struct Consume {
    #[command(flatten)]
    pub(crate) select: Select,
    /// Where to start: earliest, latest, an offset, a time such as `2026-01-31T09:00:00Z`, or how
    /// long ago, such as 15m
    #[arg(long, value_name = "WHERE", default_value = "earliest")]
    pub(crate) from: Place,
    /// Wait for new records after the last one instead of stopping there
    #[arg(short, long)]
    pub(crate) follow: bool,
    /// Read as a member of this consumer group, which shares the partitions among its members and
    /// goes on where it stopped; waits for new records, and `--from` counts for a new group
    #[arg(long, value_name = "NAME", conflicts_with = "partitions")]
    pub(crate) group: Option<String>,
    /// Name of this member, which keeps its partitions through a restart
    #[arg(long, value_name = "NAME", requires = "group")]
    pub(crate) instance: Option<String>,
    /// Stop after this many records
    #[arg(short = 'n', long, value_name = "N")]
    pub(crate) limit: Option<u64>,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct Tail {
    #[command(flatten)]
    pub(crate) select: Select,
    /// Print this many records of each partition that are there already
    #[arg(short = 'n', long, value_name = "N", default_value = "10")]
    pub(crate) last: u64,
    #[command(flatten)]
    pub(crate) connection: Connection,
}

#[derive(Args, Debug)]
pub(crate) struct Tune {
    /// Write the fixes to files under /etc that survive a restart (needs root)
    #[arg(long, conflicts_with_all = ["revert", "disk"])]
    pub(crate) apply: bool,
    /// Remove the files --apply wrote (needs root)
    #[arg(long, conflicts_with = "disk")]
    pub(crate) revert: bool,
    /// Measure the disk of the data directory for about a minute and write what it can do to
    /// io-profile.toml there
    #[arg(long)]
    pub(crate) disk: bool,
    /// The node's data directory
    #[arg(long, value_name = "PATH", default_value = "/var/lib/deras")]
    pub(crate) data_dir: PathBuf,
    /// The user the node runs as
    #[arg(long, value_name = "NAME", default_value = "deras")]
    pub(crate) user: String,
    /// Check or change the system mounted here instead of the running one
    #[arg(
        long,
        value_name = "PATH",
        default_value = "/",
        hide_default_value = true
    )]
    pub(crate) root: PathBuf,
}

#[derive(Args, Debug)]
pub(crate) struct Version {
    /// Ask for the newest release now, and whether this one is still supported
    #[arg(long)]
    pub(crate) check: bool,
}

#[derive(Args, Debug)]
pub(crate) struct Upgrade {
    /// Say what would be done, and change nothing
    #[arg(long)]
    pub(crate) dry_run: bool,
}

fn pair(text: &str) -> Result<(String, String), String> {
    match text.split_once('=') {
        Some((name, value)) if !name.is_empty() => Ok((name.to_owned(), value.to_owned())),
        _ => Err("write it as NAME=VALUE".to_owned()),
    }
}

/// How a subscription hands out messages.
fn any_mode(text: &str) -> Result<SubscriptionMode, String> {
    match text {
        "group" => Ok(SubscriptionMode::Group),
        other => mode(other),
    }
}

fn mode(text: &str) -> Result<SubscriptionMode, String> {
    [
        SubscriptionMode::Shared,
        SubscriptionMode::KeyShared,
        SubscriptionMode::Failover,
        SubscriptionMode::Exclusive,
    ]
    .into_iter()
    .find(|mode| mode.to_string() == text)
    .ok_or_else(|| "use shared, key-shared, failover, or exclusive".to_owned())
}

/// A time, and no other place.
fn when(text: &str) -> Result<Place, String> {
    match text.parse() {
        Ok(place @ (Place::Time(_) | Place::Ago(_))) => Ok(place),
        _ => Err("use a time such as 2026-01-31T09:00:00Z, or how long ago, such as 2h".to_owned()),
    }
}

fn before(text: &str) -> Result<Place, String> {
    match text.parse() {
        Ok(place @ (Place::Time(_) | Place::Ago(_) | Place::Offset(_))) => Ok(place),
        _ => Err(
            "use a time such as 2026-01-31T09:00:00Z, how long ago, such as 2h, or an offset \
             such as 1200"
                .to_owned(),
        ),
    }
}

fn last(text: &str) -> Result<Last, String> {
    if text == "none" {
        return Ok(Last(None));
    }
    let offset = text.parse().map(Some).map(Last);
    offset.map_err(|_| "use an offset such as 1200, or none".to_owned())
}

fn separator(text: &str) -> Result<String, String> {
    if text.is_empty() {
        return Err("give at least one character, such as `:`".to_owned());
    }
    Ok(text.to_owned())
}

#[cfg(test)]
mod tests {
    use super::{Last, any_mode, before, last, mode, pair, when};
    use crate::time::Place;

    #[test]
    fn a_purge_ends_at_a_time_or_an_offset() {
        assert_eq!(before("12"), Ok(Place::Offset(12)));
        assert!(before("2h").is_ok());
        for wrong in ["earliest", "latest", "x"] {
            assert!(before(wrong).unwrap_err().contains("an offset"), "{wrong}");
            assert!(when(wrong).is_err());
        }
        assert!(when("12").is_err());
    }

    #[test]
    fn a_record_expects_an_offset_or_none() {
        assert_eq!(last("none"), Ok(Last(None)));
        assert_eq!(last("7"), Ok(Last(Some(7))));
        assert!(last("-1").is_err());
    }

    #[test]
    fn a_mode_is_one_of_four() {
        for name in ["shared", "key-shared", "failover", "exclusive"] {
            assert_eq!(mode(name).unwrap().to_string(), name);
            assert_eq!(any_mode(name).unwrap().to_string(), name);
        }
        assert_eq!(any_mode("group").unwrap().to_string(), "group");
        assert!(
            mode("group").is_err(),
            "a queue has messages, not partitions"
        );
        assert!(mode("Shared").is_err());
    }

    #[test]
    fn a_purge_goes_up_to_a_time() {
        assert!(when("2h").is_ok() && when("2026-01-31T09:00:00Z").is_ok());
        assert!(when("latest").is_err() && when("12").is_err() && when("x").is_err());
    }

    #[test]
    fn a_header_has_a_name() {
        let split = |name: &str, value: &str| Ok((name.to_owned(), value.to_owned()));
        assert_eq!(pair("a=b=c"), split("a", "b=c"));
        assert_eq!(pair("a="), split("a", ""));
        assert!(pair("=b").is_err() && pair("a").is_err());
    }
}
