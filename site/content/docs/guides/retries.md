+++
title = "Retry failed messages"
description = "Choose how long a queue waits before it tries a message again, how often it tries, and what to do when everything fails at once."
weight = 2
+++

A handler that returns an error, or panics, gives its message back to the queue, which tries it again after a wait. Nothing has to be set up for that. This guide is for choosing the waits, telling a problem that passes from one that stays, and keeping a second try harmless.

## Choose the waits

By default a message waits one second after its first failure, then twice as long after each, up to five minutes, with some jitter so that messages that failed together do not come back together. After ten deliveries the queue gives up and puts it with the [dead letters](@/docs/guides/dead-letters.md).

![The waits between ten tries on one time line. They double from one second to 256 seconds, and after the tenth try the message is a dead letter. Jitter takes up to half off each wait, so the ten tries take between 4 and 9 minutes.](@/diagrams/retries-waits.svg)

These are settings of the queue's subscription, so they hold for all of its consumers. A consumer that creates the queue can bring them:

```rust
use std::time::Duration;

use deras::{Client, Error, Retry};

async fn work(client: &Client) -> Result<(), Error> {
    let first = Duration::from_millis(200);
    let longest = Duration::from_secs(60);
    client
        .queue("payments")
        .consumer()
        .retry(&Retry::exponential(first, longest))
        .max_deliveries(8)
        .consume(|payment: String| async move { charge(&payment).await })
        .await
}

async fn charge(_payment: &str) -> Result<(), std::io::Error> {
    Ok(())
}
```

A queue that is there already keeps its settings. Change them with a command, while the consumers run:

```sh
deras queue create payments
deras subscription alter payments payments --set retry=exponential:200:60000 --set max_deliveries=8 | grep -e retry -e max_deliveries
```

```text
created queue payments with 1 partition
  max_deliveries              8                      subscription
  retry                       exponential:200:60000  subscription
```

`schedule:` takes a list of waits in milliseconds instead, the last of which repeats. That suits work with a deadline, such as tries after 5 seconds, a minute and an hour:

```sh
deras subscription alter payments payments --set retry=schedule:5000,60000,3600000 | grep retry
```

```text
  retry                       schedule:5000,60000,3600000  subscription
```

The [subscription settings](@/docs/reference/subscriptions.md#settings) have the exact forms.

## Say what kind of failure it is

An error says "try again later". Often the handler knows more, and an `Outcome` can say it:

```rust
use std::time::Duration;

use deras::{Outcome, QueueMessage};

enum Reply {
    Done,
    TooManyRequests { retry_after: Duration },
    CardExpired,
}

async fn handle(message: QueueMessage) -> Result<Outcome, std::io::Error> {
    // An error of the network is tried again after the queue's own wait.
    Ok(match charge(message.value()).await? {
        Reply::Done => Outcome::Ack,
        // The other side said when.
        Reply::TooManyRequests { retry_after } => Outcome::NackAfter(retry_after),
        // It will be expired tomorrow as well.
        Reply::CardExpired => Outcome::Reject("the card has expired".into()),
    })
}

async fn charge(_body: &[u8]) -> Result<Reply, std::io::Error> {
    Ok(Reply::Done)
}
```

A message that is not what the handler takes, such as JSON with a field missing, never reaches it. It goes to the dead letters at once, since the next try would read the same bytes. Set [`queue.on_decode_error`](@/docs/reference/sdk-options.md#queueon_decode_error) to `retry` if a new version of the program may read it.

## When everything fails

If the database is down, every message fails, and each failure uses up one of its tries. Pause the queue until it is back:

```sh
deras queue pause payments
deras queue resume payments
```

```text
paused payments
resumed payments
```

The queue can do that by itself. Tell it how many of the last 100 deliveries may fail:

```sh
deras subscription alter payments payments --set pause_at_failures=50 | grep pause_at_failures
```

```text
  pause_at_failures           50                       subscription
```

Once 50 of the last 100 deliveries of a partition failed, it hands nothing out for a minute. Then it tries 10 messages. If fewer than half of them fail, it goes on, and otherwise it waits for another minute. `deras queue describe payments` says while it does. It is off unless you turn it on, for a queue whose messages often fail for reasons of their own would stop for no good reason. A nack, a reject and a lock that runs out all count as failures, and a release does not.

![The brake of a queue. When 50 of the last 100 deliveries failed, it pauses for a minute and then tries 10 messages. If fewer than half of them fail it goes on as usual, and otherwise it pauses again.](@/diagrams/retries-pause.svg)

The consumers stay connected and get nothing meanwhile. Publishing goes on, and messages wait without losing a try. A handler can also return `Outcome::Release`, which gives a message back at once as if it had never been delivered. That is for work it did not begin, and not for failures: the message comes straight back.

## Make a second try harmless

A message can be handled twice, because a consumer may finish the work and die before its ack arrives. No queue can rule that out. What makes it harmless is an ID that is the same each time, which the other side can recognize. A message has one: its partition and its offset never change.

```rust
use deras::QueueMessage;

fn request_id(message: &QueueMessage) -> String {
    let record = message.record();
    format!("payments-{}-{}", record.partition(), record.offset())
}
```

Send it as the idempotency key of a payment, or store it in the transaction that does the work, with a unique index. A dead letter that is published again is a new message with a new offset, so put an ID of your own into messages that must not repeat even then.

## Work that takes long

A message is locked for its consumer for 30 seconds. While the handler runs, the SDK renews the lock, for up to 15 minutes. After that it counts as stuck: the message goes to another consumer, and the ack of the first no longer counts if it was handed out again. Raise [`queue.auto_touch_max_ms`](@/docs/reference/sdk-options.md#queueauto_touch_max_ms) for work that takes longer.

## Test it

A test can move the clock of an embedded node instead of waiting:

```rust
use std::time::Duration;

use deras::Message;
use deras_embedded::Broker;

#[tokio::test]
async fn it_gives_up_after_two_tries() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::start().await?;
    let client = broker.client().await?;
    let jobs = client.queue("jobs");
    let mut consumer = jobs.consumer().max_deliveries(2).build().await?;
    jobs.publish(Message::new("one")).await?;

    for delivery in 1..=2 {
        let message = consumer.recv().await?;
        assert_eq!(message.deliveries(), delivery);
        message.nack().await?;
        broker.advance(Duration::from_secs(5 * 60)).await;
    }
    assert_eq!(jobs.describe().await?.ready(), 0);
    Ok(())
}
```

## Clean up

```sh
deras stream delete payments --yes
```

```text
deleted stream payments
```
