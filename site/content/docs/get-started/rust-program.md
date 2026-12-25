+++
title = "Your first Rust program"
description = "Two small programs: one places orders, one ships them and carries on where it stopped after a restart. Then a test for both."
weight = 6
needs_release = true
+++

You will write two programs that never call each other. One places orders in a stream. The other ships them, and carries on where it was when you stop it and start it again. You need [Rust](https://rustup.rs) and a running node: `deras dev` from the [Quickstart](@/docs/get-started/quickstart.md) will do.

## Set up

```sh
cargo new --lib shop
cd shop
cargo add deras
cargo add serde --features derive
cargo add serde_json
cargo add tokio --features full
```

## The order

Both programs have to agree on what an order is, so it goes into `src/lib.rs`. JSON is only a choice: a message's value is bytes, and any format works.

```rust title="src/lib.rs"
//! What the shop's programs share.

use serde::{Deserialize, Serialize};

/// An order of one item, as it is stored in the stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Order {
    /// Its number.
    pub id: u64,
    /// Who ordered.
    pub customer: String,
    /// What to ship.
    pub item: String,
}

/// The node to use: `DERAS_SERVERS` if it is set, or the one on this machine.
#[must_use]
pub fn servers() -> String {
    std::env::var("DERAS_SERVERS").unwrap_or_else(|_| "deras://localhost:7400".into())
}
```

## Place orders

`src/bin/place.rs` creates the stream if it is not there yet, and writes three orders:

```rust title="src/bin/place.rs"
//! Places three orders.

use deras::{Client, ErrorCode, Message};
use shop::Order;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect(&shop::servers()).await?;
    let created = client
        .admin()
        .create_stream("orders")
        .partitions(3)
        .create()
        .await;
    match created {
        Err(error) if error.code() == Some(ErrorCode::STREAM_EXISTS) => {}
        created => {
            created?;
        }
    }

    let orders = client.stream("orders");
    for (id, customer, item) in [(1, "ana", "lamp"), (2, "bo", "chair"), (3, "ana", "desk")] {
        let order = Order {
            id,
            customer: customer.into(),
            item: item.into(),
        };
        // The key keeps the orders of one customer in order.
        let message = Message::new(serde_json::to_vec(&order)?).key(customer);
        let receipt = orders.publish(message).await?;
        println!("placed order {id} in partition {}", receipt.partition());
    }
    client.close().await?;
    Ok(())
}
```

```sh
cargo run --bin place
```

```text
placed order 1 in partition 1
placed order 2 in partition 0
placed order 3 in partition 1
```

Each `publish` returns once its order is on disk. If the connection breaks in between, the SDK sends the order again and the node writes it once.

## Ship them

`src/bin/ship.rs` reads the orders and keeps its place in a file. A real program keeps it in the database it writes its results to, in the same transaction.

```rust title="src/bin/ship.rs"
//! Ships the orders that were not shipped yet.

use std::fs;
use std::time::Duration;

use deras::{Client, Positions, Start};
use shop::Order;
use tokio::time::timeout;

const PLACE: &str = "shipped.json";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let saved: Positions = match fs::read(PLACE) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(_) => Positions::default(),
    };

    let client = Client::connect(&shop::servers()).await?;
    let mut orders = client
        .stream("orders")
        .consumer()
        .positions(saved)
        .start(Start::Earliest) // For partitions without a saved position.
        .build()
        .await?;

    // Stop once no order arrives for two seconds; a service would loop forever.
    while let Ok(record) = timeout(Duration::from_secs(2), orders.recv()).await {
        let order: Order = record?.json()?;
        println!("shipping a {} to {}", order.item, order.customer);
        fs::write(PLACE, serde_json::to_vec(&orders.positions())?)?;
    }
    println!("nothing left to ship");
    client.close().await?;
    Ok(())
}
```

```sh
cargo run --bin ship
```

```text
shipping a chair to bo
shipping a lamp to ana
shipping a desk to ana
nothing left to ship
```

Run it again, and it only says that nothing is left. Place more orders, and it ships those and no others: the position it saved is that of the next order to read. Delete `shipped.json` and it ships everything again, because reading took nothing out of the stream.

If the program dies between shipping an order and saving its place, that order is shipped again after a restart. That is what *at least once* means, and why the place belongs in the same transaction as the work. [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) says more.

## Test it

You do not need a node to test this. `deras-embedded` runs one inside the test, in memory and on a port of its own:

```sh
cargo add --dev deras-embedded --git https://github.com/aprian1337/deras
```

```rust title="tests/shop.rs"
//! The shop, against a node in this process.

use deras::{Message, Start};
use deras_embedded::Broker;
use shop::Order;

#[tokio::test]
async fn an_order_reads_back_as_it_was_placed() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::start().await?;
    let orders = broker.stream("orders").await?;
    let lamp = Order {
        id: 1,
        customer: "ana".into(),
        item: "lamp".into(),
    };
    orders
        .publish(Message::new(serde_json::to_vec(&lamp)?).key("ana"))
        .await?;

    let mut consumer = orders.consumer().start(Start::Earliest).build().await?;
    let read: Order = consumer.recv().await?.json()?;
    assert_eq!(read, lamp);
    Ok(())
}
```

## Where to go next

[Use the Rust SDK](@/docs/guides/rust-sdk.md) covers what these programs left out: producers that fill batches, filters, options, and what to do with each error. The complete programs are in [`examples/shop`](https://github.com/aprian1337/deras/tree/main/examples/shop).
