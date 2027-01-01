// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Publishes to a node in a container and reads it back.
//!
//! It needs Docker and an image, so it runs where `DERAS_TEST_IMAGE` names
//! one, such as `ghcr.io/aprian1337/deras:latest`:
//!
//! ```sh
//! DERAS_TEST_IMAGE=deras:dev cargo nextest run -p deras-testcontainers --run-ignored all
//! ```

#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use deras::{Client, Message, Start};
use deras_testcontainers::{Deras, url};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;

#[tokio::test]
#[ignore = "needs Docker, and an image named by DERAS_TEST_IMAGE"]
async fn a_node_in_a_container_takes_and_gives_records() {
    let image = std::env::var("DERAS_TEST_IMAGE").unwrap();
    let (name, tag) = image.rsplit_once(':').unwrap();
    for shards in ["1", "2"] {
        let broker = Deras
            .with_name(name)
            .with_tag(tag)
            .with_env_var("DERAS_RUNTIME_SHARDS", shards)
            .start()
            .await
            .unwrap();
        // With two shards, only the shared port is mapped, and every
        // partition has to be reached through it.
        let client = Client::connect(&url(&broker).await.unwrap()).await.unwrap();
        let orders = client.admin().create_stream("orders").partitions(4);
        orders.create().await.unwrap();
        let orders = client.stream("orders");
        for partition in 0..4 {
            let message = Message::new("hello").partition(partition);
            orders.publish(message).await.unwrap();
        }
        let consumer = orders.consumer().start(Start::Earliest);
        let mut consumer = consumer.build().await.unwrap();
        for _ in 0..4 {
            assert_eq!(consumer.recv().await.unwrap().value(), b"hello");
        }
        client.close().await.unwrap();
    }
}
