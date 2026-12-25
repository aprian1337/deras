// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! An embedded broker, used as a test would.

#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::time::{Duration, Instant};

use deras::{Message, Start};
use deras_embedded::Broker;

/// Issue #184: a test starts a broker, produces and consumes in under a
/// second.
#[tokio::test]
async fn a_test_starts_a_broker_produces_and_consumes_in_under_a_second() {
    let started = Instant::now();
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let receipt = orders.publish(Message::new("first")).await.unwrap();
    assert_eq!(receipt.offset().unwrap().get(), 0);
    let mut consumer = orders
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    assert_eq!(consumer.recv().await.unwrap().value(), b"first");
    broker.stop().await.unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "{took:?}");
}
