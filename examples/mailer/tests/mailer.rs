// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The mailer, against a node in this process.

use std::time::Duration;

use deras_embedded::Broker;
use mailer::Email;

#[tokio::test]
async fn an_email_that_has_to_wait_is_sent_later() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::start().await?;
    let emails = broker.queue("emails").await?;
    for to in ["cy@slow.example", "nobody"] {
        let (to, subject) = (to.to_owned(), "Welcome".to_owned());
        emails.publish(&Email { to, subject }).await?;
    }

    let consumer = emails.consumer().build().await?;
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(mailer::handle));
    while handle.metrics().nacked + handle.metrics().rejected < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(emails.describe().await?.waiting(), 1);

    // No need to wait for the second try: the time moves on instead.
    broker.advance(Duration::from_secs(5)).await;
    while handle.metrics().acked < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(emails.describe().await?.backlog(), 0);

    handle.stop();
    work.await??;
    Ok(())
}
