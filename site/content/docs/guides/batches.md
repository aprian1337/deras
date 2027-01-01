+++
title = "Handle many messages at once"
description = "Give a handler up to hundreds of messages in one call, such as for a bulk insert, without one bad message spoiling the others."
weight = 3
+++

Some work costs about as much for 500 messages as for one: an insert into a database, a call to an API that takes a list, a file that is written once. `consume_batch` gives such a handler many messages in one call. The goal is to make that work much cheaper without handling a message again that went well.

## Insert in bulk

Say how many messages a batch may have, and take a `Vec`:

```rust
use deras::{Client, Error};
use serde::Deserialize;

#[derive(Deserialize)]
struct Reading {
    sensor: u32,
    celsius: f32,
}

async fn work(client: &Client, database: Database) -> Result<(), Error> {
    client
        .queue("readings")
        .consumer()
        .batch(500)
        .consume_batch(move |readings: Vec<Reading>| {
            let database = database.clone();
            async move { database.insert(&readings).await }
        })
        .await
}

#[derive(Clone)]
struct Database;

impl Database {
    /// One transaction: every row is stored, or none.
    async fn insert(&self, _rows: &[Reading]) -> Result<(), std::io::Error> {
        Ok(())
    }
}
```

With `Ok(())` all of them are acked. That is all there is to do for a handler that does everything or nothing.

## How large a batch gets

You do not have to choose between large batches and low latency:

- A handler with nothing to do gets what is there at once, even if it is one message.
- While it works, messages gather. The next batch has all of them, up to [`queue.batch_messages`](@/docs/reference/sdk-options.md#queuebatch_messages) and [`queue.batch_bytes`](@/docs/reference/sdk-options.md#queuebatch_bytes).
- Another handler begins beside it, up to `queue.concurrency`, once there are enough messages for a full batch, or one has waited for [`queue.batch_wait_ms`](@/docs/reference/sdk-options.md#queuebatch_wait_ms), 10 ms by default.

So batches are small on a quiet queue and grow with the load. On a machine with 4 CPUs that also ran PostgreSQL, inserts of up to 500 rows stored 237,000 a second, and inserts of one row 9,400. Fewer handlers make larger batches: with `concurrency(1)`, all that comes during one insert is in the next one. Raise the wait if your database prefers fewer, larger transactions.

The consumer holds enough messages for two full batches for each handler. If many consumers share a queue and handlers are slow, lower [`queue.max_in_flight`](@/docs/reference/sdk-options.md#queuemax_in_flight), so that messages do not wait behind one of them.

## When one message is bad

A handler that returns an error does not say which message caused it. The consumer finds out: it gives the handler one of them by itself and then the others in halves, at once, until one fails by itself. Only that message counts as failed. It comes again after the queue's [wait](@/docs/guides/retries.md#choose-the-waits), and goes to the [dead letters](@/docs/guides/dead-letters.md) after `max_deliveries` tries. The others are done. For one bad message among 500 that takes at most 20 calls. Here it is the seventh of nine:

![A handler fails on a batch of nine messages. The first message by itself goes well. Of the others in halves, 2 to 5 go well and 6 to 9 fail. Of those, 6 and 7 fail and 8 and 9 go well. By themselves, 6 goes well and 7 fails, so only 7 is to blame.](@/diagrams/batches-search.svg)

If two messages in a row fail by themselves before any goes well, the cause is most likely not a message. The search ends, and all of them wait for their next try.

**A handler that returns an error should have done nothing.** If it stored 200 rows before it failed, and did not roll them back, the search stores some of them again, up to ten times in a batch of 500. Use a transaction, or say what you know.

## Say what you know

A handler that knows which messages failed returns `Outcomes`. Every message is acked but those it names, by their place in the batch:

```rust
use deras::{Outcome, Outcomes};

async fn handle(rows: Vec<String>) -> Result<Outcomes, std::io::Error> {
    let mut outcomes = Outcomes::default();
    for (row, problem) in insert_each(&rows).await? {
        outcomes.set(row, match problem {
            Problem::Locked => Outcome::Nack,
            Problem::Invalid => Outcome::Reject("a value is out of range".into()),
        });
    }
    Ok(outcomes)
}

enum Problem {
    Locked,
    Invalid,
}

/// Stores the rows it can, and returns the others by their index.
async fn insert_each(_rows: &[String]) -> Result<Vec<(usize, Problem)>, std::io::Error> {
    Ok(Vec::new())
}
```

One that knows that it is none of them says so for all, and nothing is searched for:

```rust
use std::time::Duration;

use deras::{Outcome, Outcomes};

fn while_the_database_restarts() -> Outcomes {
    Outcomes::all(Outcome::NackAfter(Duration::from_secs(5)))
}
```

Take `Vec<QueueMessage>` to see keys, headers and attempts. Messages that are not what the handler takes never reach it, as [without batches](@/docs/guides/retries.md#say-what-kind-of-failure-it-is).

## What stays the same

- **Nothing is lost.** A message is acked after the handler is done with it, and comes again if the program dies before that. So a batch can be handled twice, and [an ID](@/docs/guides/retries.md#make-a-second-try-harmless) makes that harmless.
- **The last chance is its own.** A message on its last delivery comes in a batch by itself, so none becomes a dead letter because of another one. With `max_deliveries=1` that is every message.
- **Order.** With the mode `key-shared`, the messages of a key are in order within a batch, and no other handler has any of that key meanwhile. If one fails, the later ones of its key come again after it, even if the handler had done them. `failover` and `exclusive` do the same for a whole partition.
- **Locks.** They are renewed while the handler works, for up to [`queue.auto_touch_max_ms`](@/docs/reference/sdk-options.md#queueauto_touch_max_ms). A search counts from its first call.

`QueueMetrics` counts `batches` and how many were `searched`. If the second grows, your handler fails without saying why: the log has its error.
