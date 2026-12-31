// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The producer against a real server of the same commit.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use deras::{
    Acks, ByteSize, Client, Compression, Error, ErrorCode, Message, OnBufferFull, Partitioner,
    Preset, Start,
};
use deras_embedded::Broker;
use serde::{Deserialize, Serialize};
use support::{Network, eventually, quick, quiet, take, values};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Order {
    id: u64,
    item: String,
}

#[tokio::test]
async fn a_value_is_published_as_json_with_its_key_subject_and_headers() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let order = Order {
        id: 7,
        item: "cup".into(),
    };
    let receipt = orders.publish(&order).await.unwrap();
    assert_eq!(
        (receipt.partition(), receipt.offset().unwrap().get()),
        (0, 0)
    );
    assert_eq!(receipt.append_time(), None);
    let made = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let message = Message::json(&order)
        .unwrap()
        .key("k")
        .subject("orders.eu")
        .header("source", "web")
        .timestamp(made);
    orders.publish(message).await.unwrap();

    let mut consumer = orders
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let records = take(&mut consumer, 2).await;
    assert_eq!(records[0].json::<Order>().unwrap(), order);
    assert_eq!(records[0].subject(), "orders");
    assert_eq!(records[0].key(), None);
    assert!(records[0].timestamp().elapsed().unwrap() < Duration::from_mins(1));
    assert_eq!(records[1].subject(), "orders.eu");
    assert_eq!(records[1].key(), Some(&b"k"[..]));
    assert_eq!(records[1].header("source"), Some(&b"web"[..]));
    assert_eq!(records[1].timestamp(), made);
}

/// Every codec, and records in the order they were sent, one partition per
/// key.
#[tokio::test]
async fn many_records_travel_in_batches_and_keep_the_order_of_their_keys() {
    let broker = Broker::builder()
        .temp_dir()
        .shards(2)
        .start()
        .await
        .unwrap();
    let client = broker.client().await.unwrap();
    client
        .admin()
        .create_stream("orders")
        .partitions(4)
        .create()
        .await
        .unwrap();
    for codec in [Compression::None, Compression::Lz4, Compression::Zstd] {
        let mut consumer = client.stream("orders").consumer().build().await.unwrap();
        let producer = client
            .stream("orders")
            .producer(Preset::Default)
            .compression(codec)
            .build()
            .await
            .unwrap();
        for n in 0..5000 {
            let message = Message::new(format!("{n}")).key(format!("key-{}", n % 17));
            producer.send(message).unwrap();
        }
        producer.flush().await.unwrap();
        let metrics = producer.metrics();
        assert_eq!(metrics.records_confirmed, 5000);
        assert!(metrics.batches_confirmed < 500, "{metrics:?}");
        assert_eq!((metrics.records_failed, metrics.buffered_bytes), (0, 0));

        let mut of_key: HashMap<Vec<u8>, (u32, Vec<u64>)> = HashMap::new();
        for record in take(&mut consumer, 5000).await {
            let n: u64 = record.json().unwrap();
            let entry = of_key
                .entry(record.key().unwrap().to_vec())
                .or_insert((record.partition(), Vec::new()));
            assert_eq!(entry.0, record.partition(), "a key keeps its partition");
            entry.1.push(n);
        }
        assert_eq!(of_key.len(), 17);
        assert!(of_key.values().all(|(_, numbers)| numbers.is_sorted()));
        let used: std::collections::BTreeSet<_> = of_key.values().map(|(p, _)| *p).collect();
        assert!(used.len() > 1, "17 keys go to more than one partition");
    }
}

/// How often each partition was written to.
async fn spread(client: &Client, stream: &str) -> Vec<u64> {
    let described = client.admin().describe_stream(stream).await.unwrap();
    described
        .partitions
        .iter()
        .map(|partition| partition.end_offset.get())
        .collect()
}

#[tokio::test]
async fn records_without_a_key_are_spread_and_an_explicit_partition_is_kept() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    for name in ["sticky", "robin", "chosen"] {
        let create = client.admin().create_stream(name).partitions(3);
        create.create().await.unwrap();
    }
    let sticky = client.stream("sticky");
    for _ in 0..6 {
        sticky.publish(Message::new("x")).await.unwrap();
    }
    let mut few = spread(&client, "sticky").await;
    few.sort_unstable();
    assert_eq!(few, [0, 0, 6], "too little to move on for");
    for _ in 0..6 {
        let large = Message::new(vec![b'x'; 16 * 1024]);
        sticky.publish(large).await.unwrap();
    }
    let mut more = spread(&client, "sticky").await;
    more.sort_unstable();
    assert_eq!(more, [2, 2, 8]);

    let robin = client
        .stream("robin")
        .producer(Preset::Default)
        .partitioner(Partitioner::RoundRobin)
        .build()
        .await
        .unwrap();
    for _ in 0..30 {
        robin.send(Message::new("x").key("same")).unwrap();
    }
    robin.flush().await.unwrap();
    assert_eq!(spread(&client, "robin").await, [10, 10, 10]);

    let chosen = client.stream("chosen");
    for _ in 0..3 {
        let receipt = chosen
            .publish(Message::new("x").key("k").partition(2))
            .await
            .unwrap();
        assert_eq!(receipt.partition(), 2);
    }
    assert_eq!(spread(&client, "chosen").await, [0, 0, 3]);
    let error = chosen
        .publish(Message::new("x").partition(3))
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "stream chosen has no partition 3; it has 3"
    );
}

#[tokio::test]
async fn a_message_that_cannot_be_sent_is_refused_with_the_reason() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let refused = async |message: Message| orders.publish(message).await.unwrap_err();
    let error = refused(Message::new("x").subject("payments")).await;
    assert_eq!(
        error.to_string(),
        "stream orders does not capture subject payments; it captures orders, orders.>"
    );
    let error = refused(Message::new("x").subject("orders..eu")).await;
    assert!(matches!(error, Error::InvalidSubject { .. }), "{error}");
    let error = refused(Message::new("x").header("__deras.id", "1")).await;
    assert!(error.to_string().contains("rename it"), "{error}");
    let error = refused(Message::new(vec![0; 2 * 1024 * 1024])).await;
    let Error::MessageTooLarge { len, max } = error else {
        panic!("{error}");
    };
    assert!(len > 2 * 1024 * 1024 && max == 1024 * 1024, "{len} {max}");
    // Each was refused before it was sent, and the next one goes through.
    assert_eq!(
        orders
            .publish(Message::default())
            .await
            .unwrap()
            .offset()
            .unwrap()
            .get(),
        0
    );

    let client = broker.client().await.unwrap();
    let error = client.stream("none").publish(Message::new("x")).await;
    assert_eq!(error.unwrap_err().code(), Some(ErrorCode::UNKNOWN_STREAM));
    let build = client
        .stream("orders")
        .producer(Preset::Default)
        .subject("payments")
        .build();
    assert!(matches!(build.await, Err(Error::NotCaptured { .. })));

    // A producer's own subject is checked when it is built, and the stream's
    // name, which it may not capture, only when a message uses it.
    let builder = client.stream("orders").producer(Preset::Default);
    let builder = builder.subject("orders.eu");
    assert_eq!(
        format!("{builder:?}"),
        "ProducerBuilder { stream: \"orders\", subject: Some(\"orders.eu\"), .. }"
    );
    let europe = builder.build().await.unwrap();
    assert!(europe.publish(Message::new("x")).await.is_ok());
    let create = client.admin().create_stream("log").subjects(["lines.>"]);
    create.create().await.unwrap();
    let log = client.stream("log").producer(Preset::Default);
    let log = log.build().await.unwrap();
    let error = log.publish(Message::new("x")).await.unwrap_err();
    assert!(matches!(error, Error::NotCaptured { .. }), "{error}");
    let line = Message::new("x").subject("lines.a");
    assert_eq!(log.publish(line).await.unwrap().partition(), 0);
}

/// A stream may take more than a request can hold; then the request's limit
/// counts.
#[tokio::test]
async fn a_message_has_to_fit_a_request() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let create = client.admin().create_stream("huge");
    let create = create.setting("max_message_bytes", "68157440");
    create.create().await.unwrap();
    let huge = client.stream("huge").producer(Preset::Default);
    let huge = huge.buffer_max_bytes(ByteSize::mib(64));
    let huge = huge.build().await.unwrap();
    let error = huge.publish(Message::new(vec![0; 17 * 1024 * 1024]));
    let Error::MessageTooLarge { max, .. } = error.await.unwrap_err() else {
        panic!("it was refused for another reason");
    };
    assert_eq!(max, 16 * 1024 * 1024 - 1024);
}

#[tokio::test]
async fn a_message_as_large_as_the_stream_allows_goes_through() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    client
        .admin()
        .create_stream("big")
        .setting("max_message_bytes", "8388608")
        .create()
        .await
        .unwrap();
    // Larger than `batch_max_bytes`: it travels alone.
    let value: Vec<u8> = (0..8_000_000).map(|_| fastrand::u8(..)).collect();
    client
        .stream("big")
        .publish(Message::new(value.clone()))
        .await
        .unwrap();
    let mut consumer = client
        .stream("big")
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    assert!(take(&mut consumer, 1).await[0].value() == value);
}

#[tokio::test]
async fn a_full_buffer_holds_the_caller_back_or_refuses() {
    let broker = Broker::start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = broker.client().await.unwrap();
    let producer = |action| {
        client
            .stream("orders")
            .producer(Preset::Default)
            .buffer_max_bytes(ByteSize::kib(4))
            .batch_max_bytes(ByteSize::kib(4))
            .on_buffer_full(action)
            .linger(Duration::from_millis(50))
            .max_block(Duration::from_millis(500))
            .build()
    };
    let message = || Message::new(vec![1; 1500]);

    let refusing = producer(OnBufferFull::Error).await.unwrap();
    let first = refusing.enqueue(message()).await.unwrap();
    let second = refusing.enqueue(message()).await.unwrap();
    let error = refusing.enqueue(message()).await.unwrap_err();
    assert!(
        matches!(error, Error::BufferFull { max_bytes: 4096 }),
        "{error}"
    );
    assert!(refusing.send(message()).is_err());
    assert!(refusing.metrics().buffered_bytes > 3000);
    first.await.unwrap();
    second.await.unwrap();
    refusing.enqueue(message()).await.unwrap().await.unwrap();

    // Waiting is no error as long as the server keeps up.
    let waiting = producer(OnBufferFull::Block).await.unwrap();
    for _ in 0..20 {
        drop(waiting.enqueue(message()).await.unwrap());
    }
    waiting.flush().await.unwrap();
    assert!(waiting.metrics().blocked > Duration::ZERO);
    assert_eq!(waiting.metrics().records_confirmed, 20);

    // It ends with an error once the server is gone.
    broker.stop().await.unwrap();
    let error = loop {
        match waiting.enqueue(message()).await {
            Ok(delivery) => drop(delivery),
            Err(error) => break error,
        }
    };
    assert!(matches!(error, Error::BufferFull { .. }), "{error}");
}

#[tokio::test]
async fn a_record_that_cannot_be_delivered_fails_and_is_reported() {
    let broker = Broker::start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = quick(broker.address()).await;
    let lost = Arc::new(Mutex::new(Vec::new()));
    let heard = Arc::clone(&lost);
    let producer = client
        .stream("orders")
        .producer(Preset::LowLatency)
        .delivery_timeout(Duration::from_millis(300))
        .on_error(move |records| heard.lock().unwrap().push(records.clone()))
        .build()
        .await
        .unwrap();
    producer.publish(Message::new("0")).await.unwrap();
    broker.stop().await.unwrap();

    let error = producer.publish(Message::new("1")).await.unwrap_err();
    let Error::DeliveryTimeout { after, last } = &error else {
        panic!("{error}");
    };
    assert_eq!(*after, Duration::from_millis(300));
    assert!(last.is_some(), "it says what the last attempt met");
    assert!(error.is_retryable());
    assert!(lost.lock().unwrap().is_empty(), "its caller heard");

    producer.send(Message::new("2")).unwrap();
    producer.send(Message::new("3")).unwrap();
    let error = producer.flush().await.unwrap_err();
    assert!(matches!(error, Error::DeliveryTimeout { .. }), "{error}");
    let count: u32 = lost
        .lock()
        .unwrap()
        .iter()
        .map(|records| records.count)
        .sum();
    assert_eq!(count, 2);
    assert_eq!(producer.metrics().records_failed, 3);
    // The next flush has nothing to say.
    producer.flush().await.unwrap();
}

/// Issue #184: retries with idempotence write no record twice. Every
/// connection ends after a random number of bytes, so requests and answers
/// are lost in the middle.
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_network_loses_and_repeats_nothing() {
    let broker = Broker::start().await.unwrap();
    let direct = broker.client().await.unwrap();
    let create = direct.admin().create_stream("orders").partitions(3);
    create.create().await.unwrap();
    let network = Network::unreliable(broker.address(), 60_000).await;
    // Connecting may fail too, before there is anything to retry.
    let client = loop {
        let connecting = Client::builder(&format!("deras://{}", network.address()))
            .environment(false)
            .reconnect_backoff(Duration::from_millis(1), Duration::from_millis(10))
            .configure_producer(|producer| {
                producer.retry_backoff_min_ms = Some(1);
                producer.retry_backoff_max_ms = Some(10);
                producer.linger_ms = Some(1);
                producer.batch_max_bytes = Some(4096);
            })
            .connect();
        if let Ok(client) = connecting.await {
            break client;
        }
    };
    let producer = client
        .stream("orders")
        .producer(Preset::Default)
        .build()
        .await
        .unwrap();
    let mut sent = BTreeMap::new();
    for n in 0..20_000_u32 {
        let message = Message::json(&n).unwrap().key(format!("{}", n % 50));
        let delivery = producer.enqueue(message).await.unwrap();
        sent.insert(n, delivery);
    }
    let mut stored = BTreeMap::new();
    for (n, delivery) in sent {
        let receipt = delivery.await.unwrap();
        let place = (receipt.partition(), receipt.offset().unwrap());
        assert_eq!(stored.insert(place, n), None, "one place holds one record");
    }
    assert!(producer.metrics().retries > 0, "{:?}", producer.metrics());

    let mut consumer = direct
        .stream("orders")
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let mut of_key: HashMap<Vec<u8>, u32> = HashMap::new();
    for record in take(&mut consumer, 20_000).await {
        let n: u32 = record.json().unwrap();
        let place = (record.partition(), record.offset());
        assert_eq!(
            stored.remove(&place),
            Some(n),
            "each is where its receipt says"
        );
        let last = of_key.insert(record.key().unwrap().to_vec(), n);
        assert!(last.is_none_or(|last| last < n), "a key keeps its order");
    }
    assert!(stored.is_empty());
    quiet(&mut consumer).await;
}

#[tokio::test]
async fn a_producer_goes_on_after_the_node_restarts() {
    let mut broker = Broker::builder()
        .temp_dir()
        .shards(2)
        .start()
        .await
        .unwrap();
    let client = quick(broker.address()).await;
    let create = client.admin().create_stream("orders").partitions(4);
    create.create().await.unwrap();
    let producer = client
        .stream("orders")
        .producer(Preset::Default)
        .build()
        .await
        .unwrap();
    let writer = producer.clone();
    let writing = tokio::spawn(async move {
        for n in 0..300_u32 {
            let message = Message::json(&n).unwrap().key(format!("{n}"));
            writer.publish(message).await.unwrap();
        }
    });
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        broker.restart().await.unwrap();
    }
    writing.await.unwrap();
    let mut consumer = client
        .stream("orders")
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let mut seen: Vec<u32> = take(&mut consumer, 300)
        .await
        .iter()
        .map(|record| record.json().unwrap())
        .collect();
    seen.sort_unstable();
    assert_eq!(seen, (0..300).collect::<Vec<_>>());
    quiet(&mut consumer).await;
}

/// A stream that grows, and one that is deleted and created again under the
/// same name, are followed without a new producer.
#[tokio::test]
async fn a_producer_follows_changes_to_its_stream() {
    let broker = Broker::start().await.unwrap();
    let client = quick(broker.address()).await;
    let admin = client.admin();
    admin
        .create_stream("orders")
        .partitions(1)
        .create()
        .await
        .unwrap();
    let producer = client
        .stream("orders")
        .producer(Preset::LowLatency)
        .build()
        .await
        .unwrap();
    producer.publish(Message::new("old")).await.unwrap();

    let other = broker.client().await.unwrap().admin();
    other
        .alter_stream("orders")
        .partitions(2)
        .apply()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let to_new = Message::new("x").partition(1);
    assert_eq!(producer.publish(to_new).await.unwrap().partition(), 1);

    other.delete_stream("orders").await.unwrap();
    let error = producer.publish(Message::new("x")).await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::UNKNOWN_STREAM), "{error}");
    other
        .create_stream("orders")
        .partitions(1)
        .create()
        .await
        .unwrap();
    // The first may still learn it the hard way.
    let mut receipt = producer.publish(Message::new("new")).await;
    if receipt.is_err() {
        receipt = producer.publish(Message::new("new")).await;
    }
    assert_eq!(receipt.unwrap().offset().unwrap().get(), 0);
}

#[tokio::test]
async fn without_acks_records_still_arrive_and_have_no_offset() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let mut consumer = orders.consumer().build().await.unwrap();
    let producer = orders
        .producer(Preset::Default)
        .acks(Acks::None)
        .idempotence(false)
        .build()
        .await
        .unwrap();
    let receipt = producer.publish(Message::new("a")).await.unwrap();
    assert_eq!(receipt.offset(), None);
    producer.publish(Message::new("b")).await.unwrap();
    assert_eq!(values(&mut consumer, 2).await, ["a", "b"]);
}

/// Without idempotence a batch that may have been written is given up, but
/// one that never left is sent again like any other.
#[tokio::test]
async fn without_idempotence_what_was_never_sent_is_retried() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::builder().data_dir(data.path()).start();
    let broker = broker.await.unwrap();
    let address = broker.address();
    broker.stream("orders").await.unwrap();
    let client = quick(address).await;
    let producer = client
        .stream("orders")
        .producer(Preset::Default)
        .idempotence(false)
        .build()
        .await
        .unwrap();
    broker.stop().await.unwrap();
    // Until the client has seen that its connections ended.
    tokio::time::sleep(Duration::from_millis(200)).await;
    producer.send(Message::new("a")).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(producer.metrics().records_failed, 0);
    let again = Broker::builder().data_dir(data.path()).listen(address);
    let _broker = again.start().await.unwrap();
    producer.flush().await.unwrap();
    assert_eq!(producer.metrics().records_confirmed, 1);
}

#[tokio::test]
async fn closing_the_client_sends_what_is_buffered() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let client = broker.client().await.unwrap();
    let producer = client
        .stream("orders")
        .producer(Preset::Default)
        .linger(Duration::from_secs(30))
        .build()
        .await
        .unwrap();
    for n in 0..100 {
        producer.send(Message::new(format!("{n}"))).unwrap();
    }
    assert_eq!(producer.metrics().records_confirmed, 0);
    client.close().await.unwrap();
    assert_eq!(producer.metrics().records_confirmed, 100);
    assert!(matches!(
        producer.send(Message::new("x")),
        Err(Error::Closed)
    ));
    let late = client.stream("orders").publish(Message::new("x")).await;
    assert!(matches!(late, Err(Error::Closed)), "{late:?}");

    // Dropping the last handle sends the rest too, in the background.
    let producer = orders
        .producer(Preset::Default)
        .linger(Duration::from_secs(30))
        .build()
        .await
        .unwrap();
    producer.send(Message::new("100")).unwrap();
    drop(producer);
    let mut consumer = orders
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    assert_eq!(values(&mut consumer, 101).await.last().unwrap(), "100");
}

#[tokio::test]
async fn a_producer_can_be_used_from_threads_outside_the_runtime() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let producer = orders.producer(Preset::Default).build().await.unwrap();
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let producer = producer.clone();
            std::thread::spawn(move || {
                for _ in 0..100 {
                    producer.send(Message::new("x")).unwrap();
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let metrics = || producer.metrics();
    eventually("every record is confirmed", || {
        metrics().records_confirmed == 400
    })
    .await;
}
