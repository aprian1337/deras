<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# deras-testcontainers

Runs the [Deras](https://github.com/aprian1337/deras) container image in a test, with
[Testcontainers for Rust](https://rust.testcontainers.org). The container is gone when the test ends.

```rust,no_run
use deras::{Client, Message};
use deras_testcontainers::{Deras, url};
use testcontainers::runners::AsyncRunner;

#[tokio::test]
async fn orders_are_published() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Deras.start().await?;
    let client = Client::connect(&url(&broker).await?).await?;

    client.admin().create_stream("orders").create().await?;
    client.stream("orders").publish(Message::new("first")).await?;
    Ok(())
}
```

A Rust test that does not need the image itself starts faster with `deras-embedded`, which runs the
same node inside the test.

License: Apache-2.0
