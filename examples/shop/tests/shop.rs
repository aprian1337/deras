// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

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
