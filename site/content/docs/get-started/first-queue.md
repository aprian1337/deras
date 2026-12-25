+++
title = "Your first queue"
description = "Hand out work message by message: ack, reject, dead letters, and trying them again, from the command line."
weight = 4
+++

This tutorial puts a few emails to send in a queue and works them off by hand, to show what a queue does with each message. It needs a running node; `deras dev` from the [Quickstart](@/docs/get-started/quickstart.md) is enough.

## Create it

```sh
deras queue create emails --set max_deliveries=3
```

```text
created queue emails with 1 partition
```

A queue is a stream and a subscription. The stream keeps the messages, and the subscription knows which of them are done. `max_deliveries=3` gives each message three tries before the queue gives up on it.

## Put work in

```sh
cat > emails.txt <<'END'
{"to":"ana@example.com"}
{"to":"bo@example.com"}
{"to":""}
END
deras produce emails --file emails.txt
```

```text
wrote 3 records to emails
```

Publishing to a queue is publishing to its stream. Look at what waits:

```sh
deras queue describe emails | tail -n 3
```

```text
Partitions:
  partition  ready  in flight  waiting  dying  oldest offset  oldest
  0          3      0          0        0      0              0s ago
```

The whole output has the queue's settings above that. `ready` is how much work there is, and `oldest` how long the first of it has waited, which are the two numbers to watch.

## Take it out

```sh
deras queue consume emails --limit 2
```

```text
{"to":"ana@example.com"}
{"to":"bo@example.com"}
took 2 messages from emails
```

The command acks each message once it is printed. An ack means that the message is done: nobody gets it again, even if the node loses power right after. Run the command in several terminals with `--follow`, and each new message goes to one of them.

## Reject what cannot work

The third email has no address. Trying again will not give it one, so reject it, with a reason:

```sh
deras queue consume emails --limit 1 --reject 'no address'
```

```text
{"to":""}
took 1 message from emails
```

It is not lost. The queue put it aside with the reason, as it does with a message whose tries are used up:

```sh
deras queue dead-letters emails
```

```text
message  published                 tries  reason                value
0/2      2026-12-25T16:03:56.771Z  1      rejected: no address  {"to":""}
```

`message` is the partition and the offset where it was in the queue.

## Try it again

Once what was wrong is fixed, publish the dead letters again:

```sh
deras queue redrive emails
```

```text
published 1 message to emails again
```

It is a new message with all of its tries:

```sh
deras queue consume emails -v
```

```text
0/3 2026-12-25T16:03:57.192Z emails  {"to":""}
took 1 message from emails
```

## Drop what is left

To throw away work that nobody needs any more, purge the queue. The option `--before 1h` would keep what came in the last hour.

```sh
deras produce emails '{"to":"cy@example.com"}'
deras queue purge emails --yes
```

```text
wrote 1 record to emails
dropped 1 message from emails
```

The settings of a queue are those of its subscription, and change while it is in use. Here a message that fails waits 5 seconds, then a minute, then an hour:

```sh
deras subscription alter emails emails --set retry=schedule:5000,60000,3600000 | grep retry
```

```text
  retry                       schedule:5000,60000,3600000  subscription
```

## Clean up

```sh
deras stream delete emails --yes
deras stream delete emails.dlq --yes
```

```text
deleted stream emails
deleted stream emails.dlq
```

## Where to go next

- [Your first worker](@/docs/get-started/first-worker.md): a program that works a queue off, tries again what fails, and stops in order.
- [Queues](@/docs/how-it-works/queues.md): what an ack promises, and what happens to a message whose consumer is gone.
- [Subscriptions](@/docs/how-it-works/subscriptions.md): several queues on one stream, filters, and keeping messages in order.
