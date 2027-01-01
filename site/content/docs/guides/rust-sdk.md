+++
title = "Use the Rust SDK"
description = "Publish and read messages from Rust, choose where to start, tune it, and test against a real node without running one."
weight = 1
+++

The `deras` crate is the official client. It runs on [tokio](https://tokio.rs), finds the shard that owns each partition by itself, and retries what can be retried. What reaches your code as an error is something your code has to decide on.

> The SDK is released with 0.0.2. Until then, depend on the repository: `deras = { git = "https://github.com/aprian1337/deras" }`.

## Publish

```rust
use deras::{Client, Error};
use serde::Serialize;

#[derive(Serialize)]
struct Order {
    id: u64,
    total_cents: u64,
}

async fn publish() -> Result<(), Error> {
    let client = Client::connect("deras://localhost:7400").await?;
    client.admin().create_stream("orders").partitions(4).create().await?;

    let receipt = client
        .stream("orders")
        .publish(&Order { id: 7, total_cents: 1250 })
        .await?;
    println!("partition {}, offset {:?}", receipt.partition(), receipt.offset());

    client.close().await
}
```

`publish` returns once the record is on disk. A reference to any `serde` type is sent as JSON; a `Message` sends bytes of your own, with a key, a subject or headers:

```rust
use deras::{Client, Error, Message};

async fn publish(client: &Client, body: Vec<u8>) -> Result<(), Error> {
    let message = Message::new(body)
        .key("customer-42")
        .subject("orders.eu")
        .header("content-type", "application/protobuf");
    client.stream("orders").publish(message).await?;
    Ok(())
}
```

Records with the same key go to the same partition and keep their order.

## Publish many

Waiting for each record sends each in a batch of its own. A producer fills batches instead. `enqueue` waits for room in its buffer and returns a delivery to await later:

```rust
use deras::{Client, Compression, Error, Message, Preset};

async fn load(client: &Client, lines: Vec<String>) -> Result<(), Error> {
    let producer = client
        .stream("events")
        .producer(Preset::HighThroughput)
        .compression(Compression::Zstd)
        .build()
        .await?;

    let mut deliveries = Vec::new();
    for line in lines {
        deliveries.push(producer.enqueue(Message::new(line)).await?);
    }
    for delivery in deliveries {
        delivery.await?; // This record is on disk, or this says why not.
    }
    producer.close().await
}
```

`send` does not wait for anything. A record it loses is reported to the producer's `on_error` callback, by the next `flush`, and in `metrics()`.

A producer sends a batch again when its connection breaks, for up to two minutes, and the node recognizes a batch it already has. [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) explains how, and what it does not cover.

## Read

```rust
use deras::{Client, Error, Start};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct Order {
    id: u64,
    total_cents: u64,
}

async fn read(client: &Client) -> Result<(), Error> {
    let mut orders = client
        .stream("orders")
        .consumer()
        .start(Start::Earliest)
        .filter("orders.eu")
        .build()
        .await?;
    loop {
        let record = orders.recv().await?;
        let order: Order = record.json()?;
        println!("{order:?} at offset {}", record.offset());
    }
}
```

A consumer reads every partition of the stream, in order within each. It can start at the earliest record, after the latest one, at an offset, or at a time. The filter is applied on the server, so what does not match is never sent.

Your code sets the pace. The node sends no more than the consumer has room for, 16 MiB unless you change it, so a slow handler holds the node back instead of filling memory. All consumers of one client share 64 MiB.

## Share a stream between processes

A consumer group shares the partitions of a stream among all processes that join it, and the node remembers how far it got:

```rust
use deras::{Client, Error, Start};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct Order {
    id: u64,
}

async fn bill(order: Order) -> Result<(), std::io::Error> {
    println!("order {}", order.id);
    Ok(())
}

async fn work(client: &Client) -> Result<(), Error> {
    client
        .stream("orders")
        .consumer()
        .group("billing")
        .start(Start::Earliest) // Where the group begins when it is new.
        .stop_on(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .consume(bill)
        .await
}
```

The records of a partition are handled one after the other, and the partitions side by side. A record is committed after its handler returned. When it returns an error, it is called again with the same record after a wait, and the partition waits with it.

`on_assign` and `on_revoke` run before the first and after the last record of a partition, to load and store what your program keeps for it. `instance_id` gives a process a name, so that a restart does not move its partitions to others and back.

With a loop of your own, call `recv`, and `commit` once the work is stored:

```rust
use deras::{Client, Error};

async fn in_hundreds(client: &Client) -> Result<(), Error> {
    let mut orders = client.stream("orders").consumer().group("report").build().await?;
    loop {
        let mut hundred = Vec::new();
        while hundred.len() < 100 {
            hundred.push(orders.recv().await?);
        }
        // Store the hundred here.
        orders.commit().await?;
    }
}
```

When a partition moves in the middle of a hundred, what was not committed goes to the member that gets it, so store results in a way that a second time does no harm. An `on_revoke` hook that stores what is there and calls `commit` on what it is given avoids that.

## Keep the position yourself

An application that stores its results in a database can store its position with them. Store it with the results of the records it covers, in the same database transaction, and a restart neither skips nor repeats a record:

```rust
use deras::{Client, Error, Positions, Start};

async fn resume(client: &Client, saved: Option<Positions>) -> Result<Positions, Error> {
    let mut consumer = client
        .stream("orders")
        .consumer()
        .positions(saved.unwrap_or_default())
        .start(Start::Earliest) // For partitions that have no saved position.
        .build()
        .await?;
    for _ in 0..100 {
        let record = consumer.recv().await?;
        // Work with the record here.
        drop(record);
    }
    Ok(consumer.positions()) // Positions reads and writes with serde.
}
```

A consumer that loses its connection goes on by itself, from the record after the last one it gave you.

## Change the options

Every option has a default, a name that is the same in a file, the environment and the code, and an entry in the [reference](@/docs/reference/sdk-options.md):

```rust
use std::time::Duration;

use deras::{ByteSize, Client, Error};

async fn connect() -> Result<Client, Error> {
    let client = Client::builder("deras://broker-1:7400,broker-2:7400")
        .app_name("billing")
        .config_file("deras.toml") // DERAS_* variables override it.
        .max_in_flight_total(ByteSize::mib(256))
        .configure_producer(|producer| producer.linger_ms = Some(20))
        .request_timeout(Duration::from_secs(10))
        .connect()
        .await?;
    print!("{}", client.effective_config()); // Every value, and where it came from.
    Ok(client)
}
```

Options that contradict each other fail here, with a message that says how to fix them.

If the application has an OpenTelemetry tracer installed, every message carries the W3C trace context of the span it was published in.

## Test against a real node

`deras-embedded` runs a whole node inside your test. It starts in milliseconds, on a port of its own, and keeps its streams in memory:

```rust
use deras::{Message, Start};
use deras_embedded::Broker;

#[tokio::test]
async fn an_order_is_published() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::start().await?;
    let orders = broker.stream("orders").await?;

    orders.publish(Message::new("first")).await?;

    let mut consumer = orders.consumer().start(Start::Earliest).build().await?;
    assert_eq!(consumer.recv().await?.value(), b"first");
    Ok(())
}
```

`Broker::builder().temp_dir()` keeps them on disk, and `restart` starts the node again on the same data, to test how your code takes that. Tests can run in parallel: no two brokers share a port or a directory.

To test against the container image, use `deras-testcontainers` with [Testcontainers](https://rust.testcontainers.org).
