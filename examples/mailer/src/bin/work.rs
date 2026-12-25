// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0
#![allow(clippy::print_stdout, reason = "it talks to whoever runs it")]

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
