+++
title = "Handle dead letters"
description = "See which messages a queue gave up on and why, repair the cause, and publish them again or drop them."
weight = 4
+++

A queue gives up on a message when a consumer rejects it, or when it was delivered `max_deliveries` times without an ack. It then copies the message, with the reason, to a stream named after the queue's stream: `<stream>.dlq`. The copy is on disk before the queue drops the message, so nothing disappears.

![The way of a dead letter. The queue invoices hands a message to a consumer. Rejected or out of tries, it goes to the stream invoices.dlq with the reason. You look at it there, repair the program, and redrive it to the queue, where it has all of its tries again.](@/diagrams/dead-letters.svg)

This guide uses a queue with one bad message in it:

```sh
deras queue create invoices
deras produce invoices '{"id":1,"total":"12,50"}'
deras queue consume invoices --limit 1 --reject 'the total is not a number' --quiet
```

```text
created queue invoices with 1 partition
wrote 1 record to invoices
{"id":1,"total":"12,50"}
```

## See them

```sh
deras queue dead-letters invoices
```

```text
message  published                 tries  reason                               value
0/0      2026-12-25T16:03:56.771Z  1      rejected: the total is not a number  {"id":1,"total":"12,50"}
```

The reason is `rejected`, with what the consumer said, or `max-deliveries` for a message whose tries ran out. The [subscriptions reference](@/docs/reference/subscriptions.md) lists the others and every header a dead letter carries, for programs that read the stream themselves.

Watch the number of dead letters. A few a day are usually bad input. Many at once mean that something is broken, and it is better to [pause the queue](@/docs/guides/retries.md#when-everything-fails) than to let the rest fail too.

## Try them again

Once the program is repaired, publish them again:

```sh
deras queue redrive invoices --limit 1
```

```text
published 1 message to invoices again
```

Begin with `--limit 1` and see how the first one does. Without it, all of them go. Each is published to the stream again with its key, subject and headers, and starts with all of its tries. The queue remembers how far it got, so running the command twice does not publish anything twice.

A redriven message comes after everything published since. If the queue keeps the order of keys, a message can now follow a later one of its key.

## From a program

The same from Rust, with a decision for each:

```rust
use deras::{Client, Error, Message};

async fn repair(client: &Client) -> Result<(), Error> {
    let invoices = client.queue("invoices");
    let dead = invoices.dead_letters();
    for letter in dead.list(100).await? {
        eprintln!("{}: {:?}", letter.reason, letter.reason_text);
        let text = String::from_utf8_lossy(letter.record.value());
        if text.contains("12,50") {
            // As it was, with a value that works.
            let repaired = text.replace("12,50", "12.50");
            invoices.publish(Message::new(repaired)).await?;
        }
    }
    dead.dismiss().await // Every one was dealt with, so list them no more.
}
```

`redrive` publishes them unchanged, as the command does. `dismiss` says that all there are now have been dealt with; they stay in the stream until its retention removes them.

## Keep them, or do without

The dead-letter stream keeps what it has for good unless it is told otherwise. Give it a retention time like any stream:

```sh
deras stream alter invoices.dlq --set retention_ms=2592000000 | grep retention_ms
```

```text
  retention_ms       2592000000  stream
```

If a message that fails is worth nothing, turn dead letters off, and the queue drops it instead:

```sh
deras subscription alter invoices invoices --set dead_letter=false | grep 'dead_letter '
```

```text
  dead_letter                 false                    subscription
```

## When they do not arrive

The queue keeps a message until its copy is on disk. If the dead-letter stream does not take one, `deras queue describe invoices` ends with the reason:

```text
Problems:
  partition 0: the dead-letter stream answers batch_too_large to 1 of its dead letters: they are kept and tried again every minute
```

A message that the stream refuses by itself waits alone, and the others go on. If the stream takes nothing, for example because it is full and refuses messages, all dead letters wait. Either way nothing is lost: change the [limits](@/docs/reference/streams.md) of `invoices.dlq`, and they arrive within a minute.

## Clean up

```sh
deras stream delete invoices --yes
deras stream delete invoices.dlq --yes
```

```text
deleted stream invoices
deleted stream invoices.dlq
```
