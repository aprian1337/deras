// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! An embedded broker, used as a test would.

#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deras::{ErrorCode, Message, Queue, QueueConsumer, Start};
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

const HOUR: Duration = Duration::from_secs(3600);

/// How many messages of `queue` are ready, in flight and waiting.
async fn counts(queue: &Queue) -> (u64, u64, u64) {
    let now = queue.describe().await.unwrap();
    (now.ready(), now.in_flight(), now.waiting())
}

/// Waits until the node has looked at the messages and the counts are right.
async fn until(queue: &Queue, expected: (u64, u64, u64)) {
    for _ in 0..200 {
        if counts(queue).await == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(counts(queue).await, expected);
}

/// That nothing comes to `consumer` now.
async fn nothing(consumer: &mut QueueConsumer) {
    let wait = tokio::time::timeout(Duration::from_millis(50), consumer.recv());
    assert!(wait.await.is_err());
}

#[tokio::test]
async fn a_test_moves_the_time_of_a_queue() {
    let broker = Broker::start().await.unwrap();
    let jobs = broker.queue("jobs").await.unwrap();
    assert!(broker.now().elapsed().unwrap() < HOUR);
    for message in [
        Message::new("late").delay(2 * HOUR),
        Message::new("stale").ttl(HOUR),
        Message::new("now"),
    ] {
        jobs.publish(message).await.unwrap();
    }
    until(&jobs, (2, 0, 1)).await;
    broker.advance(HOUR).await;
    until(&jobs, (1, 0, 1)).await; // Nobody had to ask for the stale one.
    let mut consumer = jobs.consumer().build().await.unwrap();
    let first = consumer.recv().await.unwrap();
    assert_eq!((first.value(), first.deliveries()), (&b"now"[..], 1));
    assert_eq!(counts(&jobs).await, (0, 1, 1));
    nothing(&mut consumer).await;

    // Its lock runs out while it is at work on it. The connection stays, and
    // it gets the message again, so its answer still counts.
    broker.advance(Duration::from_secs(60)).await;
    nothing(&mut consumer).await;
    first.nack_after(10 * HOUR).await.unwrap();
    assert_eq!(counts(&jobs).await, (0, 0, 2));
    broker.advance(HOUR).await;
    let late = consumer.recv().await.unwrap();
    assert_eq!(late.value(), b"late");
    late.ack().await.unwrap();
    broker.advance(10 * HOUR).await;
    let last = consumer.recv().await.unwrap();
    assert_eq!((last.value(), last.deliveries()), (&b"now"[..], 3));
    last.ack().await.unwrap();
    assert_eq!(counts(&jobs).await, (0, 0, 0));

    // What is delayed after that goes by the broker's time.
    let ahead = broker.now().duration_since(std::time::SystemTime::now());
    assert!(ahead.unwrap() > 11 * HOUR);
    let message = Message::new("next").deliver_at(broker.now() + HOUR);
    jobs.publish(message).await.unwrap();
    nothing(&mut consumer).await;
    assert_eq!(counts(&jobs).await, (0, 0, 1));
    broker.advance(HOUR).await;
    let next = consumer.recv().await.unwrap();
    assert_eq!(next.value(), b"next");
    next.reject("wrong").await.unwrap();
    let dead = jobs.dead_letters();
    let started = Instant::now();
    let listed = loop {
        let listed = dead.list(10).await.unwrap();
        // One that expired is dropped, not kept.
        if !listed.is_empty() {
            break listed;
        }
        assert!(started.elapsed() < Duration::from_secs(20));
    };
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].reason, "rejected");
}

#[tokio::test]
async fn the_time_goes_on_after_a_restart_on_every_shard() {
    let mut broker = Broker::builder()
        .temp_dir()
        .shards(2)
        .start()
        .await
        .unwrap();
    let client = broker.client().await.unwrap();
    let stream = client.admin().create_stream("jobs").partitions(4);
    stream.create().await.unwrap();
    let jobs = broker.queue("jobs").await.unwrap();
    for partition in 0..4 {
        let message = Message::new("late").partition(partition).delay(3 * HOUR);
        jobs.publish(message).await.unwrap();
    }
    let mut consumer = jobs.consumer().build().await.unwrap();
    nothing(&mut consumer).await;
    assert_eq!(counts(&jobs).await, (0, 0, 4));
    broker.advance(HOUR).await;
    broker.restart().await.unwrap();
    broker.advance(HOUR).await;
    nothing(&mut consumer).await;
    assert_eq!(counts(&jobs).await, (0, 0, 4));
    broker.advance(HOUR).await;
    for _ in 0..4 {
        consumer.recv().await.unwrap().ack().await.unwrap();
    }
    assert_eq!(counts(&jobs).await, (0, 0, 0));
}

#[tokio::test]
async fn a_fetch_waits_as_long_as_before_once_the_time_moved() {
    let broker = Broker::start().await.unwrap();
    let stream = broker.stream("orders").await.unwrap();
    broker.advance(24 * HOUR).await;
    let mut consumer = stream
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let wait = tokio::time::timeout(Duration::from_millis(100), consumer.recv());
    assert!(wait.await.is_err());
    stream.publish(Message::new("first")).await.unwrap();
    assert_eq!(consumer.recv().await.unwrap().value(), b"first");
}
