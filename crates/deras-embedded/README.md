<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# deras-embedded

A whole [Deras](https://github.com/aprian1337/deras) node inside your program: the same listeners,
protocol and storage as `deras-server`, without a process to manage. It is made for tests.

```rust
use deras::{Message, Start};
use deras_embedded::Broker;

#[tokio::test]
async fn orders_are_published() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::start().await?;
    let orders = broker.stream("orders").await?;

    orders.publish(Message::new("first")).await?;

    let mut consumer = orders.consumer().start(Start::Earliest).build().await?;
    assert_eq!(consumer.recv().await?.value(), b"first");
    Ok(())
}
```

Each broker listens on a free port and keeps its streams in memory, so tests can run side by side.
`Broker::builder()` keeps them in a directory instead, for a test that stops the broker and starts it
again.

The crate holds the node, which is not on crates.io, so depend on it by its repository:

```toml
[dev-dependencies]
deras-embedded = { git = "https://github.com/aprian1337/deras" }
```

License: Apache-2.0
