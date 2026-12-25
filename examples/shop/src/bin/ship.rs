// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0
#![allow(clippy::print_stdout, reason = "it talks to whoever runs it")]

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
