+++
title = "Commands"
description = "Every command of deras: what it does, what it takes, and what it prints for scripts."
weight = 1
+++

<!-- Generated from crates/deras-cli by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-cli`. Do not edit by hand. -->

`deras` is one program: it runs a node, and it creates, writes, and reads streams on one. `deras COMMAND --help` prints what this page says about a command.

| Command | |
|---|---|
| [`deras start`](#deras-start) | Run a node |
| [`deras dev`](#deras-dev) | Run a node to try things on; its data is gone when it stops |
| [`deras stream`](#deras-stream) | Create, list, describe, change, and delete streams |
| [`deras queue`](#deras-queue) | Create, watch, and work with queues, whose messages are done one by one |
| [`deras subscription`](#deras-subscription) | Create, list, describe, change, and delete the subscriptions of a stream |
| [`deras group`](#deras-group) | List, watch, move, and delete consumer groups, which share a stream's partitions |
| [`deras produce`](#deras-produce) | Write records to a stream |
| [`deras consume`](#deras-consume) | Read the records of a stream |
| [`deras tail`](#deras-tail) | Print the records of a stream as they arrive |
| [`deras config`](#deras-config) | Check and print the configuration of a node without starting it |
| [`deras tune`](#deras-tune) | Check this machine for what slows a node down, and fix it |
| [`deras version`](#deras-version) | Print the version, and check for a newer one |
| [`deras upgrade`](#deras-upgrade) | Replace this program with the newest release |

| Option of every command | |
|---|---|
| `--output FORMAT` | Text, or json for scripts: one document per line |
| `-q, --quiet` | Print only the result, warnings and errors |
| `--color WHEN` | Auto, always, or never (default auto) |
| `-h, --help` | Print this text |

## deras start

Run a node.

`deras start` takes every option of the node's configuration as a flag. [Configuration](@/docs/reference/configuration.md) lists them.

## deras dev

Run a node to try things on; its data is gone when it stops.

```text
deras dev [options]
```

```sh
# a node on port 7400
deras dev
# on a free port
deras dev --listen 127.0.0.1:0
# keep the data
deras dev --data-dir ./data
```

| Option | |
|---|---|
| `--listen ADDRESS` | Where the node listens; port 0 picks a free one (default 127.0.0.1:7400) |
| `--data-dir PATH` | Keep the data here instead of in a directory that is removed at the end |
| `--shards N` | How many shards the node runs, each with a thread (default 1) |
| `--no-sample` | Start without the sample stream |
| `-v, --verbose` | Print the node's log too |

## deras stream

Create, list, describe, change, and delete streams.

```text
deras stream COMMAND [options]
```

```sh
# a stream with one partition
deras stream create orders
# six, kept for a day
deras stream create orders --partitions 6 --set retention_ms=86400000
```

| Command | |
|---|---|
| [`deras stream create`](#deras-stream-create) | Create a stream |
| [`deras stream list`](#deras-stream-list) | List every stream |
| [`deras stream describe`](#deras-stream-describe) | Show a stream's subjects, settings, and partitions |
| [`deras stream alter`](#deras-stream-alter) | Change a stream's settings, or add partitions |
| [`deras stream purge`](#deras-stream-purge) | Remove records of a stream for good, read or not |
| [`deras stream delete`](#deras-stream-delete) | Delete a stream and every record in it |

### deras stream create

Create a stream.

```text
deras stream create STREAM [options]
```

```sh
# a stream with one partition
deras stream create orders
# six, kept for a day
deras stream create orders --partitions 6 --set retention_ms=86400000
```

| Argument | |
|---|---|
| `STREAM` | Name of the new stream |

| Option | |
|---|---|
| `--subjects PATTERNS` | Subject patterns the stream captures, separated by commas (default: its name, and every subject below it) |
| `--partitions N` | How many partitions it has (default 1) |
| `--set NAME=VALUE` | A setting, such as `retention_ms=86400000`; can be given more than once |

It also takes the [connection options](#connection-options).

### deras stream list

List every stream.

```text
deras stream list [options]
```

It also takes the [connection options](#connection-options).

### deras stream describe

Show a stream's subjects, settings, and partitions.

```text
deras stream describe STREAM [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

It also takes the [connection options](#connection-options).

### deras stream alter

Change a stream's settings, or add partitions.

```text
deras stream alter STREAM [options]
```

```sh
# keep an hour
deras stream alter orders --set retention_ms=3600000
# back to the default
deras stream alter orders --reset retention_ms
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

| Option | |
|---|---|
| `--partitions N` | How many partitions it has from now on; never fewer than before |
| `--set NAME=VALUE` | A setting to change, such as `retention_ms=86400000`; can be given more than once |
| `--reset NAME` | A setting to put back to the node's default; can be given more than once |

It also takes the [connection options](#connection-options).

### deras stream purge

Remove records of a stream for good, read or not.

```text
deras stream purge STREAM [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

| Option | |
|---|---|
| `--before WHERE` | Only records before this: a time such as `2026-01-31T09:00:00Z`, how long ago, such as 2h, or, with `--partition`, an offset (default: all there are) |
| `--subject PATTERN` | Only records whose subject matches this pattern, such as `orders.eu.>` |
| `--partition N` | Only this partition |
| `--yes` | Purge without asking; needed when nobody is at the terminal |

It also takes the [connection options](#connection-options).

### deras stream delete

Delete a stream and every record in it.

```text
deras stream delete STREAM [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

| Option | |
|---|---|
| `--yes` | Delete without asking; needed when nobody is at the terminal |

It also takes the [connection options](#connection-options).

## deras queue

Create, watch, and work with queues, whose messages are done one by one.

```text
deras queue COMMAND [options]
```

```sh
# a queue with one partition
deras queue create emails
# six, and five tries for each message
deras queue create emails --partitions 6 --set max_deliveries=5
```

| Command | |
|---|---|
| [`deras queue create`](#deras-queue-create) | Create a queue: a stream, and the subscription that hands out its messages |
| [`deras queue describe`](#deras-queue-describe) | Show how many messages wait, since when, and the queue's settings |
| [`deras queue consume`](#deras-queue-consume) | Take messages, print them, and ack each |
| [`deras queue purge`](#deras-queue-purge) | Drop the messages that are not done yet |
| [`deras queue pause`](#deras-queue-pause) | Hand out no more messages for now |
| [`deras queue resume`](#deras-queue-resume) | Hand out messages again |
| [`deras queue dead-letters`](#deras-queue-dead-letters) | Print the messages the queue gave up on, and why |
| [`deras queue redrive`](#deras-queue-redrive) | Publish the messages the queue gave up on again |

### deras queue create

Create a queue: a stream, and the subscription that hands out its messages.

```text
deras queue create QUEUE [options]
```

```sh
# a queue with one partition
deras queue create emails
# six, and five tries for each message
deras queue create emails --partitions 6 --set max_deliveries=5
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |
| `--partitions N` | How many partitions it has (default 1) |
| `--mode MODE` | Who may get which message: shared, key-shared, failover, or exclusive (default shared) |
| `--set NAME=VALUE` | A setting of its subscription, such as `max_deliveries=5`; can be given more than once |

It also takes the [connection options](#connection-options).

### deras queue describe

Show how many messages wait, since when, and the queue's settings.

```text
deras queue describe QUEUE [options]
```

```sh
# how many wait, and since when
deras queue describe emails
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |

It also takes the [connection options](#connection-options).

### deras queue consume

Take messages, print them, and ack each.

```text
deras queue consume QUEUE [options]
```

```sh
# every message that is ready
deras queue consume emails
# one, with its key and time
deras queue consume emails -n 1 -v
# one that can never succeed
deras queue consume emails -n 1 --reject 'no address'
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |
| `-f, --follow` | Wait for new messages instead of stopping when none is ready |
| `-n, --limit N` | Stop after this many messages |
| `--reject REASON` | Send them to the dead letters with this reason instead |
| `-v, --verbose` | Print partition, offset, time, subject, and key before each value |

It also takes the [connection options](#connection-options).

### deras queue purge

Drop the messages that are not done yet.

```text
deras queue purge QUEUE [options]
```

```sh
# everything that is not done
deras queue purge emails
# only what is older
deras queue purge emails --before 2h
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |
| `--before WHEN` | Only messages published before this time, such as `2026-01-31T09:00:00Z`, or this long ago, such as 2h |
| `--yes` | Purge without asking; needed when nobody is at the terminal |

It also takes the [connection options](#connection-options).

### deras queue pause

Hand out no more messages for now.

```text
deras queue pause QUEUE [options]
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |

It also takes the [connection options](#connection-options).

### deras queue resume

Hand out messages again.

```text
deras queue resume QUEUE [options]
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |

It also takes the [connection options](#connection-options).

### deras queue dead-letters

Print the messages the queue gave up on, and why.

```text
deras queue dead-letters QUEUE [options]
```

```sh
# the oldest 20
deras queue dead-letters emails
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |
| `-n, --limit N` | Print at most this many, the oldest first (default 20) |

It also takes the [connection options](#connection-options).

### deras queue redrive

Publish the messages the queue gave up on again.

```text
deras queue redrive QUEUE [options]
```

```sh
# all of them
deras queue redrive emails
# the oldest, to see how it goes
deras queue redrive emails -n 1
```

| Argument | |
|---|---|
| `QUEUE` | Name of the queue |

| Option | |
|---|---|
| `--subscription NAME` | Its subscription (default: the one with the queue's name) |
| `-n, --limit N` | Publish at most this many, the oldest first |

It also takes the [connection options](#connection-options).

## deras subscription

Create, list, describe, change, and delete the subscriptions of a stream.

```text
deras subscription COMMAND [options]
```

```sh
# every message there is
deras subscription create orders billing
# new ones from Europe
deras subscription create orders eu --filter 'orders.eu.>' --from latest
```

| Command | |
|---|---|
| [`deras subscription create`](#deras-subscription-create) | Create a subscription, which keeps track of each message of the stream |
| [`deras subscription list`](#deras-subscription-list) | List the subscriptions of a stream |
| [`deras subscription describe`](#deras-subscription-describe) | Show how many messages wait, since when, and its settings |
| [`deras subscription alter`](#deras-subscription-alter) | Change its settings or its filter |
| [`deras subscription purge`](#deras-subscription-purge) | Drop the messages that are not done yet; the stream keeps them |
| [`deras subscription pause`](#deras-subscription-pause) | Hand out no more messages for now |
| [`deras subscription resume`](#deras-subscription-resume) | Hand out messages again |
| [`deras subscription delete`](#deras-subscription-delete) | Delete a subscription and what it knows of its messages; the stream keeps them |

### deras subscription create

Create a subscription, which keeps track of each message of the stream.

```text
deras subscription create STREAM NAME [options]
```

```sh
# every message there is
deras subscription create orders billing
# new ones from Europe
deras subscription create orders eu --filter 'orders.eu.>' --from latest
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

| Option | |
|---|---|
| `--mode MODE` | Who may get which message: shared, key-shared, failover, or exclusive; or group, for a consumer group (default shared) |
| `--filter PATTERNS` | Take only messages whose subject matches, such as `orders.eu.*`; separate patterns with commas |
| `--from WHERE` | Where it starts: earliest, latest, a time such as `2026-01-31T09:00:00Z`, or how long ago, such as 15m (default earliest) |
| `--set NAME=VALUE` | A setting, such as `max_deliveries=5`; can be given more than once |

It also takes the [connection options](#connection-options).

### deras subscription list

List the subscriptions of a stream.

```text
deras subscription list STREAM [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

It also takes the [connection options](#connection-options).

### deras subscription describe

Show how many messages wait, since when, and its settings.

```text
deras subscription describe STREAM NAME [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

It also takes the [connection options](#connection-options).

### deras subscription alter

Change its settings or its filter.

```text
deras subscription alter STREAM NAME [options]
```

```sh
# five tries for each message
deras subscription alter orders billing --set max_deliveries=5
# back to the default
deras subscription alter orders billing --reset retry
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

| Option | |
|---|---|
| `--filter PATTERNS` | Take only messages whose subject matches from now on; `>` takes all |
| `--set NAME=VALUE` | A setting to change, such as `max_deliveries=5`; can be given more than once |
| `--reset NAME` | A setting to put back to its default; can be given more than once |

It also takes the [connection options](#connection-options).

### deras subscription purge

Drop the messages that are not done yet; the stream keeps them.

```text
deras subscription purge STREAM NAME [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

| Option | |
|---|---|
| `--before WHEN` | Only messages published before this time, such as `2026-01-31T09:00:00Z`, or this long ago, such as 2h |
| `--yes` | Purge without asking; needed when nobody is at the terminal |

It also takes the [connection options](#connection-options).

### deras subscription pause

Hand out no more messages for now.

```text
deras subscription pause STREAM NAME [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

It also takes the [connection options](#connection-options).

### deras subscription resume

Hand out messages again.

```text
deras subscription resume STREAM NAME [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

It also takes the [connection options](#connection-options).

### deras subscription delete

Delete a subscription and what it knows of its messages; the stream keeps them.

```text
deras subscription delete STREAM NAME [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

| Option | |
|---|---|
| `--yes` | Delete without asking; needed when nobody is at the terminal |

It also takes the [connection options](#connection-options).

## deras group

List, watch, move, and delete consumer groups, which share a stream's partitions.

```text
deras group COMMAND [options]
```

```sh
# every group, and its lag
deras group list orders
# who has which partition, and how far each is
deras group describe orders billing
```

| Command | |
|---|---|
| [`deras group list`](#deras-group-list) | List the consumer groups of a stream, and how far behind each is |
| [`deras group describe`](#deras-group-describe) | Show a group's members, and how far it is on each partition |
| [`deras group reset`](#deras-group-reset) | Have a group go on from another place; its members have to be stopped |
| [`deras group delete`](#deras-group-delete) | Delete a group and how far it got; the stream keeps the records |

### deras group list

List the consumer groups of a stream, and how far behind each is.

```text
deras group list STREAM [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

It also takes the [connection options](#connection-options).

### deras group describe

Show a group's members, and how far it is on each partition.

```text
deras group describe STREAM NAME [options]
```

```sh
# every group, and its lag
deras group list orders
# who has which partition, and how far each is
deras group describe orders billing
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

It also takes the [connection options](#connection-options).

### deras group reset

Have a group go on from another place; its members have to be stopped.

```text
deras group reset STREAM NAME [options]
```

```sh
# where two hours ago is
deras group reset orders billing --to 2h --dry-run
# past a record that cannot be handled
deras group reset orders billing --to 1201 --partition 3
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

| Option | |
|---|---|
| `--to WHERE` | Where it goes on: earliest, latest, an offset, a time such as `2026-01-31T09:00:00Z`, or how long ago, such as 15m |
| `--partition N` | Only on this partition; can be given more than once |
| `--dry-run` | Say where it would go on, and change nothing |

It also takes the [connection options](#connection-options).

### deras group delete

Delete a group and how far it got; the stream keeps the records.

```text
deras group delete STREAM NAME [options]
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `NAME` | Name of the subscription |

| Option | |
|---|---|
| `--yes` | Delete without asking; needed when nobody is at the terminal |

It also takes the [connection options](#connection-options).

## deras produce

Write records to a stream.

```text
deras produce STREAM [VALUE...] [options]
```

```sh
# one record
deras produce orders '{"id":7}'
# one for each line
deras produce orders --file orders.jsonl
# with a key for each
deras produce orders --key-separator : < pairs.txt
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |
| `VALUE` | The records to write, one for each argument (default: one for each line of standard input) |

| Option | |
|---|---|
| `--file PATH` | Read the records from this file instead |
| `--whole` | Write the whole input as one record, line breaks and all |
| `--key KEY` | Key of the records; records with one key stay in order |
| `--key-separator TEXT` | Take each record's key from the start of its line, up to this text |
| `--subject SUBJECT` | Subject of the records (default: the stream's name) |
| `--header NAME=VALUE` | A header of the records; can be given more than once |
| `--partition N` | Write to this partition, whatever the key |
| `--expect-last OFFSET` | Write the one record only if the last one in its partition has this offset; `none` if there is to be none |
| `--expect-last-of-subject OFFSET` | The same, for the last record with its subject; the stream needs `subject_index` |

It also takes the [connection options](#connection-options).

## deras consume

Read the records of a stream.

```text
deras consume STREAM [options]
```

```sh
# everything there is
deras consume orders
# the last 15 minutes, and on
deras consume orders --from 15m --follow
# ten that match
deras consume orders --filter 'orders.eu.*' -n 10
# as a member of a consumer group
deras consume orders --group billing
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

| Option | |
|---|---|
| `--filter PATTERNS` | Only records whose subject matches, such as `orders.eu.*`; separate patterns with commas |
| `--partition N` | Only this partition; can be given more than once |
| `-v, --verbose` | Print partition, offset, time, subject, and key before each value |
| `--from WHERE` | Where to start: earliest, latest, an offset, a time such as `2026-01-31T09:00:00Z`, or how long ago, such as 15m (default earliest) |
| `-f, --follow` | Wait for new records after the last one instead of stopping there |
| `--group NAME` | Read as a member of this consumer group, which shares the partitions among its members and goes on where it stopped; waits for new records, and `--from` counts for a new group |
| `--instance NAME` | Name of this member, which keeps its partitions through a restart |
| `-n, --limit N` | Stop after this many records |

It also takes the [connection options](#connection-options).

## deras tail

Print the records of a stream as they arrive.

```text
deras tail STREAM [options]
```

```sh
# the last ten, and on
deras tail orders
# with offset, time, and key
deras tail orders -v
```

| Argument | |
|---|---|
| `STREAM` | Name of the stream |

| Option | |
|---|---|
| `--filter PATTERNS` | Only records whose subject matches, such as `orders.eu.*`; separate patterns with commas |
| `--partition N` | Only this partition; can be given more than once |
| `-v, --verbose` | Print partition, offset, time, subject, and key before each value |
| `-n, --last N` | Print this many records of each partition that are there already (default 10) |

It also takes the [connection options](#connection-options).

## deras config

Check and print the configuration of a node without starting it.

`deras config validate` checks it, `deras config show` prints what is set, and `deras config show --effective` every option with where its value came from. They take every option of the node's configuration as a flag. [Configuration](@/docs/reference/configuration.md) lists them.

## deras tune

Check this machine for what slows a node down, and fix it.

```text
deras tune [options]
```

```sh
# check, and change nothing
deras tune
# write the fixes
sudo deras tune --apply
# measure the data directory's disk
sudo -u deras deras tune --disk
```

| Option | |
|---|---|
| `--apply` | Write the fixes to files under /etc that survive a restart (needs root) |
| `--revert` | Remove the files --apply wrote (needs root) |
| `--disk` | Measure the disk of the data directory for about a minute and write what it can do to io-profile.toml there |
| `--data-dir PATH` | The node's data directory (default /var/lib/deras) |
| `--user NAME` | The user the node runs as (default deras) |
| `--root PATH` | Check or change the system mounted here instead of the running one |

## deras version

Print the version, and check for a newer one.

```text
deras version [options]
```

```sh
# is there a newer one?
deras version --check
```

| Option | |
|---|---|
| `--check` | Ask for the newest release now, and whether this one is still supported |

## deras upgrade

Replace this program with the newest release.

```text
deras upgrade [options]
```

```sh
# what would change
deras upgrade --dry-run
# install the newest release
deras upgrade
```

| Option | |
|---|---|
| `--dry-run` | Say what would be done, and change nothing |

## Connection options

The commands that talk to a node take these as well. Without them they talk to a node on this machine.

| Option | |
|---|---|
| `--server URL` | Address of a node, such as `deras://broker-1:7400` (also `DERAS_SERVERS`; default `deras://localhost:7400`) |
| `--client-config PATH` | TOML file with the client's options, as for the Rust SDK |

## JSON output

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
