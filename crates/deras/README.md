<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# deras

Rust SDK for [Deras](https://github.com/aprian1337/deras), a native Rust message broker where streams
and queues share one log.

```rust
use deras::{Client, Start};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Order {
    id: u64,
    total_cents: u64,
}

let client = Client::connect("deras://localhost:7400").await?;
client.admin().create_stream("orders").create().await?;

// Returns once the order is on disk.
client.stream("orders").publish(&Order { id: 7, total_cents: 1250 }).await?;

let mut orders = client.stream("orders").consumer().start(Start::Earliest).build().await?;
let order: Order = orders.recv().await?.json()?;
```

- **Producers** batch, compress and send again without writing a record twice. A record that could not
  be written always reaches you as an error.
- **Consumers** start from an offset, a time, or either end of the stream, filter by subject on the
  server, and hold no more than the budget you give them.
- **Queues** hand each message to one consumer. A handler that returns acks it, one that fails gets it
  again after a wait, and what never works is kept with the reason.
- **Options** come from presets, a TOML file, `DERAS_*` environment variables or code, and
  `client.effective_config()` shows each one with where it came from.

The SDK runs on tokio. Deras is in early development, and until 1.0 the API may change with every
release.

License: Apache-2.0
