+++
title = "Your first worker"
description = "A program that takes emails from a queue, tries again what fails, puts aside what cannot work, and stops in order. Then a test for it."
weight = 5
needs_release = true
+++

You will write a program that works off a queue: it takes emails, sends several at a time, and says of each what became of it. The queue does the rest, such as trying again later. You need [Rust](https://rustup.rs) and a running node; `deras dev` from the [Quickstart](@/docs/get-started/quickstart.md) will do.

## Set up

```sh
cargo new --lib mailer
cd mailer
cargo add deras
cargo add serde --features derive
cargo add tokio --features full
```

## The email, and what to do with it

`src/lib.rs` has the email as it waits in the queue, and the handler, a plain function that takes one:

```rust title="src/lib.rs"
//! What the mailer's programs share.

use std::collections::HashSet;
use std::io;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use deras::Outcome;
use serde::{Deserialize, Serialize};

/// An email to send, as it waits in the queue.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Email {
    /// The address.
    pub to: String,
    /// The first line.
    pub subject: String,
}

/// Sends an email and says what became of it.
///
/// # Errors
///
/// What the mail server answered. The queue then tries the email again later.
pub async fn handle(email: Email) -> io::Result<Outcome> {
    if !email.to.contains('@') {
        println!("no address for {:?}", email.subject);
        return Ok(Outcome::Reject("no address".into()));
    }
    send(&email).await?;
    println!("sent {:?} to {}", email.subject, email.to);
    Ok(Outcome::Ack)
}

/// A mail server to practice on. Like some real ones, that of `slow.example`
/// asks a sender it does not know to come back later.
async fn send(email: &Email) -> io::Result<()> {
    static KNOWN: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let new = KNOWN
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(email.to.clone());
    if new && email.to.ends_with("@slow.example") {
        println!("{} has to wait", email.to);
        return Err(io::Error::other("come back later"));
    }
    Ok(())
}

/// The node to use: `DERAS_SERVERS` if it is set, or the one on this machine.
#[must_use]
pub fn servers() -> String {
    std::env::var("DERAS_SERVERS").unwrap_or_else(|_| "deras://localhost:7400".into())
}
```

What the handler returns decides what happens to the message:

- **`Ok` with `Outcome::Ack`:** it is done, and nobody gets it again. A handler that returns nothing, or `Ok(())`, says the same.
- **`Outcome::Reject`:** it can never succeed. The queue puts it with the dead letters, with the reason.
- **An error:** it failed. The queue tries it again after a second, then after two, and so on, up to ten times in all. So does a handler that panics.

## Fill the queue

```rust title="src/bin/welcome.rs"
//! Puts three emails in the queue.

use deras::Client;
use mailer::Email;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect(&mailer::servers()).await?;
    let emails = client.queue("emails");
    emails.create().await?; // Does nothing if it is there.
    for to in ["ana@example.com", "bo@slow.example", ""] {
        let subject = "Welcome".to_owned();
        let to = to.to_owned();
        emails.publish(&Email { to, subject }).await?;
    }
    println!("3 emails are in the queue");
    client.close().await?;
    Ok(())
}
```

```sh
cargo run --bin welcome
```

```text
3 emails are in the queue
```

## Work it off

```rust title="src/bin/work.rs"
//! Sends the emails of the queue until it is stopped with Ctrl-C.

use std::time::Duration;

use deras::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect(&mailer::servers()).await?;
    client
        .queue("emails")
        .consumer()
        .concurrency(8) // Emails sent at a time.
        .lock(Duration::from_secs(30))
        .stop_on(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .consume(mailer::handle)
        .await?;
    println!("stopped");
    client.close().await?;
    Ok(())
}
```

Start it, watch what it does for a few seconds, and press Ctrl-C:

```sh
cargo run --bin work
```

```text
no address for "Welcome"
sent "Welcome" to ana@example.com
bo@slow.example has to wait
sent "Welcome" to bo@slow.example
stopped
```

The second email failed, waited its turn, and was sent. The third is now a dead letter: `deras queue dead-letters emails` shows it with its reason, and `deras queue redrive emails` tries it again.

Start the program in a second terminal, or on ten machines, and they share the work. While a handler runs, the SDK renews the lock on its message, so an email may take longer than the 30 seconds of the `lock`. If the program dies, its emails go to another one when their locks run out.

On Ctrl-C the program takes no new emails, finishes those it is sending, and gives back the ones it had not begun. Nothing waits for a lock then.

> An email can be sent twice: when the program dies after it sent the email and before it said so. No queue can rule that out, so make the work safe to repeat, for example by giving the mail server an ID that stays the same between tries. [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) says when it happens.

## Test it

`deras-embedded` runs a node inside the test. A test need not wait for a second try, because it can move the node's clock:

```sh
cargo add --dev deras-embedded --git https://github.com/aprian1337/deras
```

```rust title="tests/mailer.rs"
//! The mailer, against a node in this process.

use std::time::Duration;

use deras_embedded::Broker;
use mailer::Email;

#[tokio::test]
async fn an_email_that_has_to_wait_is_sent_later() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::start().await?;
    let emails = broker.queue("emails").await?;
    for to in ["cy@slow.example", "nobody"] {
        let (to, subject) = (to.to_owned(), "Welcome".to_owned());
        emails.publish(&Email { to, subject }).await?;
    }

    let consumer = emails.consumer().build().await?;
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(mailer::handle));
    while handle.metrics().nacked + handle.metrics().rejected < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(emails.describe().await?.waiting(), 1);

    // No need to wait for the second try: the time moves on instead.
    broker.advance(Duration::from_secs(5)).await;
    while handle.metrics().acked < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(emails.describe().await?.backlog(), 0);

    handle.stop();
    work.await??;
    Ok(())
}
```

## Where to go next

- [Retry failed messages](@/docs/guides/retries.md): other waits, giving up, and telling a passing problem from a lasting one.
- [Handle dead letters](@/docs/guides/dead-letters.md): find out why, repair, and try again.
- [SDK options](@/docs/reference/sdk-options.md#queue-consumer): what else a consumer of a queue can be told.

The complete programs are in [`examples/mailer`](https://github.com/aprian1337/deras/tree/main/examples/mailer).
