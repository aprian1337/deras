// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0
#![allow(clippy::print_stdout, reason = "it talks to whoever runs it")]

//! Puts three emails in the queue.

use deras::Client;
use mailer::Email;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect(&mailer::servers()).await?;
    let emails = client.queue("emails");
    emails.create().await?; // Does nothing if it is there.
    for to in ["ana@example.com", "bo@slow.example", ""] {
        let subject = "Welcome".to_owned();
        let to = to.to_owned();
        emails.publish(&Email { to, subject }).await?;
    }
    println!("3 emails are in the queue");
    client.close().await?;
    Ok(())
}
