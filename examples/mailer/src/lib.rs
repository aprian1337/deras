// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0
#![allow(clippy::print_stdout, reason = "it talks to whoever runs it")]

//! What the mailer's programs share.

use std::collections::HashSet;
use std::io;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use deras::Outcome;
use serde::{Deserialize, Serialize};

/// An email to send, as it waits in the queue.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Email {
    /// The address.
    pub to: String,
    /// The first line.
    pub subject: String,
}

/// Sends an email and says what became of it.
///
/// # Errors
///
/// What the mail server answered. The queue then tries the email again later.
pub async fn handle(email: Email) -> io::Result<Outcome> {
    if !email.to.contains('@') {
        println!("no address for {:?}", email.subject);
        return Ok(Outcome::Reject("no address".into()));
    }
    send(&email).await?;
    println!("sent {:?} to {}", email.subject, email.to);
    Ok(Outcome::Ack)
}

/// A mail server to practice on. Like some real ones, that of `slow.example`
/// asks a sender it does not know to come back later.
async fn send(email: &Email) -> io::Result<()> {
    static KNOWN: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let new = KNOWN
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(email.to.clone());
    if new && email.to.ends_with("@slow.example") {
        println!("{} has to wait", email.to);
        return Err(io::Error::other("come back later"));
    }
    Ok(())
}

/// The node to use: `DERAS_SERVERS` if it is set, or the one on this machine.
#[must_use]
pub fn servers() -> String {
    std::env::var("DERAS_SERVERS").unwrap_or_else(|_| "deras://localhost:7400".into())
}
