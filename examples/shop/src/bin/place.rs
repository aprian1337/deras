// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0
#![allow(clippy::print_stdout, reason = "it talks to whoever runs it")]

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
