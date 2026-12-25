// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! An embedded broker, used as a test would.

#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deras::{ErrorCode, Message, Start};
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

/// The kernel closes the listeners of a broker that stopped a moment later.
fn wait_until_gone(address: SocketAddr) {
    let give_up = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(address).is_ok() {
        assert!(Instant::now() < give_up, "{address} is still open");
        std::thread::sleep(Duration::from_millis(1));
    }
}

async fn end_offset(broker: &Broker) -> u64 {
    let admin = broker.client().await.unwrap().admin();
    let stream = admin.describe_stream("orders").await.unwrap();
    stream.partitions[0].end_offset.get()
}

#[tokio::test]
async fn a_stream_that_is_there_is_used_and_a_wrong_name_is_refused() {
    let broker = Broker::start().await.unwrap();
    assert_eq!(broker.url(), format!("deras://{}", broker.address()));
    for sent in 0..2 {
        let orders = broker.stream("orders").await.unwrap();
        let receipt = orders.publish(Message::new("a")).await.unwrap();
        assert_eq!(receipt.offset().unwrap().get(), sent);
    }
    let error = broker.stream("not a name").await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::INVALID_REQUEST), "{error}");
}

#[tokio::test]
async fn a_restart_keeps_the_address_and_what_is_in_a_directory() {
    let mut broker = Broker::builder()
        .temp_dir()
        .shards(2)
        .start()
        .await
        .unwrap();
    let address = broker.address();
    let settings = format!("{broker:?}");
    assert!(
        settings.contains("shards: 2") && settings.contains("Temporary("),
        "{settings}"
    );
    let orders = broker.stream("orders").await.unwrap();
    orders.publish(Message::new("kept")).await.unwrap();
    broker.restart().await.unwrap();
    assert_eq!(broker.address(), address);
    assert_eq!(end_offset(&broker).await, 1);
    broker.stop().await.unwrap();
    wait_until_gone(address);

    let mut broker = Broker::builder().listen(address).start().await.unwrap();
    assert_eq!(broker.address(), address);
    broker.stream("orders").await.unwrap();
    broker.restart().await.unwrap();
    let admin = broker.client().await.unwrap().admin();
    let error = admin.describe_stream("orders").await.unwrap_err();
    assert_eq!(
        error.code(),
        Some(ErrorCode::UNKNOWN_STREAM),
        "memory is gone"
    );
}

#[tokio::test]
async fn a_directory_outlives_the_brokers_that_use_it() {
    let directory = tempfile::tempdir().unwrap();
    let start = || Broker::builder().data_dir(directory.path()).start();
    let broker = start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    orders.publish(Message::new("kept")).await.unwrap();
    let address = broker.address();
    drop(broker);
    wait_until_gone(address);
    let broker = start().await.unwrap();
    assert_eq!(end_offset(&broker).await, 1);
}

#[tokio::test]
async fn it_logs_where_it_is_told_and_says_why_it_does_not_start() {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&lines);
    let broker = Broker::builder()
        .log(move |line| log.lock().unwrap().push(line.to_owned()))
        .start()
        .await
        .unwrap();
    let taken: SocketAddr = broker.address();
    assert!(!lines.lock().unwrap().is_empty());
    let error = Broker::builder().listen(taken).start().await.unwrap_err();
    assert!(
        error.to_string().contains(&taken.port().to_string()),
        "{error}"
    );
}
