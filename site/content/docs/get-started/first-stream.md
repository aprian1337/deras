+++
title = "Your first stream"
description = "Partitions, keys and offsets by example, and how to read again from any offset or time."
weight = 3
+++

This tutorial follows a few payments through a stream to show what decides where a message goes, in which order it is read, and how to read it again. It needs a running node; `deras dev` from the [Quickstart](@/docs/get-started/quickstart.md) is enough.

## Create it

```sh
deras stream create payments --partitions 3 --subjects 'payments.>' --set retention_ms=604800000
```

```text
created stream payments with 3 partitions
```

The three partitions are three independent logs. The stream captures every message whose subject starts with `payments.`, and keeps each for a week. Each option can be left out: the stream then has one partition and captures its own name and every subject below it.

```sh
deras stream describe payments
```

```text
stream    payments
id        993b45f83d09a1bf7dcd1c0dce6afa6d
subjects  payments.>

Settings:
  delete_acked       false      default
  fsync              per-batch  default
  keep_unread        true       default
  max_bytes          -1         default
  max_message_bytes  1048576    default
  max_messages       -1         default
  overflow           auto       default
  retention_bytes    -1         default
  retention_ms       604800000  stream
  subject_index      false      default
  subject_limits     none       default
  timestamp_type     create     default

Partitions:
  partition  first offset  next offset  records
  0          0             0            0
  1          0             0            0
  2          0             0            0
```

## Write with keys

Put the payments of three customers in a file, with the customer in front of each, and write them:

```sh
cat > payments.txt <<'END'
ana:{"amount":10}
bo:{"amount":25}
ana:{"amount":7}
cy:{"amount":3}
bo:{"amount":12}
ana:{"amount":40}
END
deras produce payments --file payments.txt --key-separator : --subject payments.card
```

```text
wrote 6 records to payments
```

## See where they went

```sh
deras consume payments -v
```

```text
1/0 2026-12-25T09:18:24.200Z payments.card key=ana  {"amount":10}
1/1 2026-12-25T09:18:24.200Z payments.card key=ana  {"amount":7}
1/2 2026-12-25T09:18:24.200Z payments.card key=cy  {"amount":3}
1/3 2026-12-25T09:18:24.200Z payments.card key=ana  {"amount":40}
0/0 2026-12-25T09:18:24.200Z payments.card key=bo  {"amount":25}
0/1 2026-12-25T09:18:24.200Z payments.card key=bo  {"amount":12}
read 6 records from payments
```

Two things to notice:

- **A key stays in one partition.** All of `ana`'s payments are in the same one, in the order they were written. The partition comes from a hash of the key, so it is the same tomorrow, and for every program that writes.
- **Offsets count within a partition.** Each partition starts at 0 on its own. Order holds within a partition, not between two of them. [Partitions and ordering](@/docs/how-it-works/partitions-and-ordering.md) explains why, and how to choose a key.

## Read it again

A stream does not empty when it is read. Any reader can start anywhere. From an offset, in one partition:

```sh
deras consume payments --partition 0 --from 1
```

```text
{"amount":12}
read 1 record from payments
```

From a time, here everything of the last 15 minutes:

```sh
deras consume payments --from 15m
```

```text
{"amount":25}
{"amount":12}
{"amount":10}
{"amount":7}
{"amount":3}
{"amount":40}
read 6 records from payments
```

This is how a program repairs its own results: fix the bug, start from before it, and process the messages again.

## Read a part of it

Subjects are channels within a stream. Write one more payment under another subject, then read only that kind:

```sh
deras produce payments '{"amount":99}' --key ana --subject payments.wire
deras consume payments --filter payments.wire
```

```text
wrote 1 record to payments
{"amount":99}
read 1 record from payments
```

The node applies the filter, so what does not match is never sent. [Subjects and streams](@/docs/how-it-works/subjects-and-streams.md) has the patterns.

## Let the node remember where you are

So far each command started where it was told. A program that works through a stream wants to go on where it stopped. That is what a consumer group is for: the node keeps its place.

```sh
deras consume payments --group billing -n 7
```

```text
joined group billing of payments; Ctrl-C stops
got partitions 0, 1, 2
{"amount":10}
{"amount":7}
{"amount":3}
{"amount":40}
{"amount":99}
{"amount":25}
{"amount":12}
gave up partitions 0, 1, 2
```

It printed all seven payments and stopped, since `-n 7` was all it should read. Write one more, and read again as the same group:

```sh
deras produce payments '{"amount":5}' --key bo --subject payments.card
deras consume payments --group billing -n 1
```

```text
wrote 1 record to payments
joined group billing of payments; Ctrl-C stops
got partitions 0, 1, 2
{"amount":5}
gave up partitions 0, 1, 2
```

Only the new one came. Another group, with another name, would start at the beginning and get all eight.

## Share the work

A group can have several members, and each partition goes to one of them. Start two in the background, each with a name:

```sh
deras -q consume payments --group billing --instance one > one.txt &
one=$!
sleep 1
deras -q consume payments --group billing --instance two > two.txt &
two=$!
sleep 2
deras produce payments --file payments.txt --key-separator : --subject payments.card
sleep 1
deras group describe payments billing
kill $one $two
wait
```

```text
wrote 6 records to payments
group    billing
stream   payments
id       add0143ae246bb573c55761de98ee50f
filter   >
members  2
lag      0

Members:
  member    instance  partitions
  72d0da2a  one       0, 1
  372b96a6  two       2

Partitions:
  partition  committed  end  lag  member
  0          5          5    0    one
  1          9          9    0    one
  2          0          0    0    two
```

The first had all three partitions until the second came, and gave one up. When a member stops, the others take its partitions and go on from what it committed. So a stream is read as fast as you need by starting more members, up to one for each partition, and every customer's payments still come in order. [Consumer groups](@/docs/how-it-works/consumer-groups.md) explains how partitions move.

## Change it, and clean up

Settings change while the stream is in use:

```sh
deras stream alter payments --set retention_ms=86400000
```

```text
stream    payments
id        993b45f83d09a1bf7dcd1c0dce6afa6d
subjects  payments.>

Settings:
  delete_acked       false      default
  fsync              per-batch  default
  keep_unread        true       default
  max_bytes          -1         default
  max_message_bytes  1048576    default
  max_messages       -1         default
  overflow           auto       default
  retention_bytes    -1         default
  retention_ms       86400000   stream
  subject_index      false      default
  subject_limits     none       default
  timestamp_type     create     default

Partitions:
  partition  first offset  next offset  records
  0          0             5            5
  1          0             9            9
  2          0             0            0
```

Partitions can be added the same way with `--partitions`, but never removed, and adding them moves some keys. Choose a count with room to grow.

Deleting a stream removes every message in it:

```sh
deras stream delete payments --yes
```

```text
deleted stream payments
```

Next: [write and read from a Rust program](@/docs/get-started/rust-program.md).
