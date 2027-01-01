// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The consumer against a real server of the same commit.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

mod support;

use std::time::{Duration, Instant, SystemTime};

use deras::{
    ByteSize, Client, Error, ErrorCode, Message, Offset, Positions, Preset, Start, Stream,
};
use deras_embedded::Broker;
use support::{Network, eventually, quick, quiet, take, values};

/// Publishes the numbers of `range`, each stamped with that many seconds
/// since the epoch.
async fn numbers(stream: &Stream, range: std::ops::Range<u64>) {
    let producer = stream.producer(Preset::LowLatency).build().await.unwrap();
    for n in range {
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(n);
        producer
            .publish(Message::new(n.to_string()).timestamp(at))
            .await
            .unwrap();
    }
}

/// Issue #184: a consumer starts from an offset, a time, the earliest or the
/// latest record.
#[tokio::test]
async fn a_consumer_starts_where_it_is_told() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    numbers(&orders, 0..10).await;
    let from = async |start| orders.consumer().start(start).build().await.unwrap();

    let mut earliest = from(Start::Earliest).await;
    let mut offset = from(Start::Offset(Offset::new(7))).await;
    let at = SystemTime::UNIX_EPOCH + Duration::from_millis(4500);
    let mut timestamp = from(Start::Timestamp(at)).await;
    let mut latest = from(Start::Latest).await;
    let mut end = from(Start::Offset(Offset::new(10))).await;
    assert_eq!(latest.positions().get(0), Some(Offset::new(10)));
    quiet(&mut latest).await;

    numbers(&orders, 10..11).await;
    let all: Vec<String> = (0..11).map(|n: u32| n.to_string()).collect();
    assert_eq!(values(&mut earliest, 11).await, all);
    assert_eq!(values(&mut offset, 4).await, all[7..]);
    assert_eq!(values(&mut timestamp, 6).await, all[5..]);
    assert_eq!(values(&mut latest, 1).await, ["10"]);
    assert_eq!(values(&mut end, 1).await, ["10"]);
    // The default is the end.
    let mut default = orders.consumer().build().await.unwrap();
    quiet(&mut default).await;
}

/// A start in the middle of a batch, which the server sends whole.
#[tokio::test]
async fn a_start_inside_a_batch_skips_what_is_before_it() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let producer = orders
        .producer(Preset::HighThroughput)
        .build()
        .await
        .unwrap();
    for n in 0..100 {
        producer.send(Message::new(n.to_string())).unwrap();
    }
    producer.flush().await.unwrap();
    assert_eq!(producer.metrics().batches_confirmed, 1);
    let start = Start::Offset(Offset::new(98));
    let mut consumer = orders.consumer().start(start).build().await.unwrap();
    let records = take(&mut consumer, 2).await;
    assert_eq!(records[0].offset(), Offset::new(98));
    assert_eq!(records[1].value(), b"99");
}

#[tokio::test]
async fn a_start_outside_the_partition_says_what_it_holds() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    numbers(&orders, 0..3).await;
    let start = Start::Offset(Offset::new(4));
    let error = orders.consumer().start(start).build().await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "offset 4 of partition 0 of stream orders is outside what it holds, 0 to 3; start from \
         one of these, or from Start::Earliest"
    );
    let client = broker.client().await.unwrap();
    let error = client.stream("none").consumer().build().await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::UNKNOWN_STREAM));
    let error = orders.consumer().partitions([5]).build().await.unwrap_err();
    assert!(
        matches!(error, Error::UnknownPartition { count: 1, .. }),
        "{error}"
    );
    let error = orders.consumer().partitions([]).build().await.unwrap_err();
    assert!(matches!(error, Error::Config(_)), "{error}");
    let error = orders.consumer().filter("a..b").build().await.unwrap_err();
    assert!(matches!(error, Error::InvalidSubject { .. }), "{error}");
}

/// Issue #184: the application keeps its position, and goes on from it.
#[tokio::test]
async fn an_application_goes_on_from_the_positions_it_saved() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let create = client.admin().create_stream("orders").partitions(2);
    create.create().await.unwrap();
    let orders = client.stream("orders");
    let publish = async |partition: u32, n: u32| {
        let message = Message::new(format!("{partition}/{n}")).partition(partition);
        orders.publish(message).await.unwrap();
    };
    for n in 0..5 {
        publish(0, n).await;
        publish(1, n).await;
    }
    let mut first = orders
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let mut done = first.positions();
    let mut seen: Vec<String> = Vec::new();
    for record in take(&mut first, 6).await {
        done.passed(&record);
        seen.push(String::from_utf8(record.value().to_vec()).unwrap());
    }
    assert_eq!(done, first.positions());
    drop(first);

    let saved = serde_json::to_string(&done).unwrap();
    let restored: Positions = serde_json::from_str(&saved).unwrap();
    let mut second = orders.consumer().positions(restored).build().await.unwrap();
    seen.extend(values(&mut second, 4).await);
    quiet(&mut second).await;
    seen.sort_unstable();
    let mut all: Vec<String> = (0..2)
        .flat_map(|p| (0..5).map(move |n| format!("{p}/{n}")))
        .collect();
    all.sort_unstable();
    assert_eq!(seen, all, "none missed and none repeated");
}

#[tokio::test]
async fn a_filter_leaves_out_other_subjects() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let producer = orders
        .producer(Preset::HighThroughput)
        .build()
        .await
        .unwrap();
    for (n, subject) in ["orders.eu.new", "orders.us.new", "orders", "orders.eu.a.b"]
        .into_iter()
        .cycle()
        .take(40)
        .enumerate()
    {
        let message = Message::new(n.to_string()).subject(subject);
        producer.send(message).unwrap();
    }
    producer.flush().await.unwrap();
    let mut consumer = orders
        .consumer()
        .start(Start::Earliest)
        .filter("orders.eu.*,orders.us.>")
        .build()
        .await
        .unwrap();
    let wanted: Vec<String> = (0..40)
        .filter(|n| n % 4 < 2)
        .map(|n| n.to_string())
        .collect();
    assert_eq!(values(&mut consumer, 20).await, wanted);
    quiet(&mut consumer).await;
    assert_eq!(consumer.metrics().missing, 0);
}

/// Issue #184: a slow consumer does not grow memory without bound: the
/// server stops sending once the budget is used up, and goes on as the
/// application reads.
#[tokio::test]
async fn a_slow_consumer_holds_no_more_than_its_budget() {
    const RECORDS: usize = 3000;
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let producer = orders
        .producer(Preset::Default)
        .batch_max_bytes(ByteSize::kib(16))
        .build()
        .await
        .unwrap();
    // 3 MiB that do not compress.
    for _ in 0..RECORDS {
        let value: Vec<u8> = (0..1024).map(|_| fastrand::u8(..)).collect();
        drop(producer.enqueue(Message::new(value)).await.unwrap());
    }
    producer.flush().await.unwrap();

    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let budget = 256 * 1024;
    let mut consumer = client
        .stream("orders")
        .consumer()
        .start(Start::Earliest)
        .max_in_flight_bytes(ByteSize::bytes(budget))
        .build()
        .await
        .unwrap();
    // A push may overshoot by one batch.
    let bound = budget + 17 * 1024;
    for round in 0..20 {
        eventually("the server sends ahead", || {
            consumer.metrics().buffered_bytes >= budget / 2
        })
        .await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let held = consumer.metrics().buffered_bytes;
        assert!(held <= bound, "round {round}: {held}");
        // A push may still be on its way through the client.
        eventually("what the consumer holds is all that was sent", || {
            network.received_bytes() <= consumer.metrics().bytes + 64 * 1024
        })
        .await;
        let held = consumer.metrics().buffered_bytes;
        assert!(held <= bound, "round {round}: {held}");
        take(&mut consumer, 100).await;
    }
    let read = u64::try_from(take(&mut consumer, RECORDS - 2000).await.len()).unwrap();
    assert_eq!(consumer.metrics().records, 2000 + read);
    assert_eq!(consumer.metrics().lag, 0);

    // The same in records.
    let mut consumer = client
        .stream("orders")
        .consumer()
        .start(Start::Earliest)
        .max_in_flight(50)
        .build()
        .await
        .unwrap();
    eventually("the server sends ahead", || {
        consumer.metrics().buffered_bytes > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    // Batches of about 15 records.
    let held = consumer.metrics().buffered_bytes;
    assert!(held <= 70 * 1100, "{held}");
    take(&mut consumer, RECORDS).await;
}

#[tokio::test]
async fn consumers_of_a_client_share_its_budget() {
    let broker = Broker::start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = Client::builder(&broker.url())
        .environment(false)
        .max_in_flight_total(ByteSize::mib(1))
        .connect()
        .await
        .unwrap();
    let build = || {
        client
            .stream("orders")
            .consumer()
            .max_in_flight_bytes(ByteSize::mib(1))
    };
    let first = build().build().await.unwrap();
    assert_eq!(first.metrics().max_in_flight_bytes, 1024 * 1024);
    let second = build().build().await.unwrap();
    assert_eq!(first.metrics().max_in_flight_bytes, 512 * 1024);
    drop(second);
    eventually("the first has the whole budget again", || {
        first.metrics().max_in_flight_bytes == 1024 * 1024
    })
    .await;
}

/// Issue #184: a consumer goes on at the right offset after its connection
/// is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_goes_on_after_it_reconnects() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let mut consumer = client.stream("orders").consumer().build().await.unwrap();
    let publishing = tokio::spawn({
        let orders = orders.clone();
        async move { numbers(&orders, 0..2000).await }
    });
    let mut seen = Vec::new();
    for _ in 0..20 {
        seen.extend(take(&mut consumer, 100).await);
        network.cut();
    }
    publishing.await.unwrap();
    let offsets: Vec<u64> = seen.iter().map(|record| record.offset().get()).collect();
    assert_eq!(offsets, (0..2000).collect::<Vec<_>>());
    quiet(&mut consumer).await;
    assert!(consumer.metrics().resubscribed > 0);
}

#[tokio::test]
async fn a_consumer_goes_on_after_the_node_restarts() {
    let mut broker = Broker::builder()
        .temp_dir()
        .shards(2)
        .start()
        .await
        .unwrap();
    let client = quick(broker.address()).await;
    let create = client.admin().create_stream("orders").partitions(4);
    create.create().await.unwrap();
    let orders = client.stream("orders");
    let mut consumer = orders.consumer().build().await.unwrap();
    for round in 0..3_u32 {
        for partition in 0..4 {
            let message = Message::json(&round).unwrap().partition(partition);
            orders.publish(message).await.unwrap();
        }
        let mut seen: Vec<(u32, u32)> = take(&mut consumer, 4)
            .await
            .iter()
            .map(|record| (record.partition(), record.json().unwrap()))
            .collect();
        seen.sort_unstable();
        assert_eq!(seen, [(0, round), (1, round), (2, round), (3, round)]);
        broker.restart().await.unwrap();
    }
    quiet(&mut consumer).await;
}

/// The partitions of a node with several shards are read through its shared
/// port alone, as behind a container's port mapping.
#[cfg(target_os = "linux")] // Elsewhere, one shard takes the shared port.
#[tokio::test(flavor = "multi_thread")]
async fn every_shard_is_reached_through_one_port() {
    let broker = Broker::builder()
        .temp_dir()
        .shards(3)
        .start()
        .await
        .unwrap();
    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let create = client.admin().create_stream("orders").partitions(6);
    create.create().await.unwrap();
    let orders = client.stream("orders");
    let mut consumer = orders.consumer().build().await.unwrap();
    for partition in 0..6 {
        let message = Message::json(&partition).unwrap().partition(partition);
        orders.publish(message).await.unwrap();
    }
    let mut seen: Vec<u32> = take(&mut consumer, 6)
        .await
        .iter()
        .map(|record| record.json().unwrap())
        .collect();
    seen.sort_unstable();
    assert_eq!(seen, [0, 1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn partitions_added_later_are_read_from_their_start() {
    let broker = Broker::start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = Client::builder(&broker.url())
        .environment(false)
        .metadata_refresh(Duration::from_millis(100))
        .connect()
        .await
        .unwrap();
    let orders = client.stream("orders");
    let mut all = orders.consumer().build().await.unwrap();
    let mut one = orders.consumer().partitions([0]).build().await.unwrap();
    client
        .admin()
        .alter_stream("orders")
        .partitions(3)
        .apply()
        .await
        .unwrap();
    for partition in [2, 1, 0] {
        let message = Message::json(&partition).unwrap().partition(partition);
        orders.publish(message).await.unwrap();
    }
    let mut seen: Vec<u32> = take(&mut all, 3)
        .await
        .iter()
        .map(deras::Record::partition)
        .collect();
    seen.sort_unstable();
    assert_eq!(seen, [0, 1, 2]);
    assert_eq!(all.positions().iter().count(), 3);
    // Looking again adds none of them twice.
    tokio::time::sleep(Duration::from_millis(250)).await;
    quiet(&mut all).await;
    assert_eq!(values(&mut one, 1).await, ["0"]);
    quiet(&mut one).await;
}

#[tokio::test]
async fn a_deleted_stream_ends_its_consumer_with_the_reason() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let client = quick(broker.address()).await;
    let mut consumer = client.stream("orders").consumer().build().await.unwrap();
    broker
        .client()
        .await
        .unwrap()
        .admin()
        .delete_stream(orders.name())
        .await
        .unwrap();
    for _ in 0..2 {
        let error = consumer.recv().await.unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::UNKNOWN_STREAM), "{error}");
    }
}

#[tokio::test]
async fn closing_the_client_ends_its_consumers() {
    use std::future::poll_fn;
    use std::pin::Pin;

    use futures_core::Stream as _;

    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    orders.publish(Message::new("a")).await.unwrap();
    let client = broker.client().await.unwrap();
    let mut consumer = client
        .stream("orders")
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let mut next = async || poll_fn(|cx| Pin::new(&mut consumer).poll_next(cx)).await;
    assert_eq!(next().await.unwrap().unwrap().value(), b"a");
    client.close().await.unwrap();
    assert!(next().await.is_none());
    assert!(next().await.is_none());
    assert!(matches!(consumer.recv().await, Err(Error::Closed)));
}

/// A consumer that is gone leaves no subscription behind.
#[tokio::test]
async fn a_dropped_consumer_stops_what_the_server_sends() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let consumer = client.stream("orders").consumer().build().await.unwrap();
    drop(consumer);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let before = network.received_bytes();
    numbers(&orders, 0..50).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(network.received_bytes(), before);
    client
        .stream("orders")
        .publish(Message::new("x"))
        .await
        .unwrap();
}

/// Building a consumer takes no longer than a request may.
#[tokio::test]
async fn a_consumer_is_not_built_without_a_node() {
    let broker = Broker::start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = Client::builder(&broker.url())
        .environment(false)
        .request_timeout(Duration::from_millis(500))
        .reconnect_backoff(Duration::from_hours(9), Duration::from_hours(9))
        .connect()
        .await
        .unwrap();
    let orders = client.stream("orders");
    drop(orders.consumer().build().await.unwrap());
    broker.stop().await.unwrap();
    let started = Instant::now();
    let error = orders.consumer().build().await.unwrap_err();
    assert!(error.is_retryable(), "{error}");
    assert!(started.elapsed() < Duration::from_secs(20));
}

/// A consumer that is built while the node starts again waits for it.
#[tokio::test]
async fn a_consumer_is_built_once_the_node_is_back() {
    let mut broker = Broker::builder().temp_dir().start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = quick(broker.address()).await;
    let orders = client.stream("orders");
    numbers(&orders, 0..1).await;
    let (restarted, consumer) = tokio::join!(
        broker.restart(),
        orders.consumer().start(Start::Earliest).build()
    );
    restarted.unwrap();
    assert_eq!(values(&mut consumer.unwrap(), 1).await, ["0"]);
}
