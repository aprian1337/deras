// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Limits of a stream, purges, and publishes that expect something of what
//! is there, against a real server of the same commit.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

mod support;

use std::time::Duration;

use deras::{Client, Error, ErrorCode, Message, Offset, Preset, Producer, Start};
use deras_embedded::Broker;
use support::{Network, quick, take, try_quick};

async fn made(client: &Client, partitions: u32, settings: &[(&str, &str)]) -> Producer {
    let mut create = client.admin().create_stream("orders");
    create = create.partitions(partitions).subjects(["orders.>"]);
    for (name, value) in settings {
        create = create.setting(*name, *value);
    }
    create.create().await.unwrap();
    producer(client).await
}

async fn producer(client: &Client) -> Producer {
    let builder = client.stream("orders").producer(Preset::Default);
    builder.subject("orders.a").build().await.unwrap()
}

#[expect(clippy::unnecessary_wraps, reason = "as a receipt gives it")]
fn at(offset: u64) -> Option<Offset> {
    Some(Offset::new(offset))
}

/// The offset of what was written, or that of the last message if the
/// publish expected another.
fn went(result: Result<deras::Receipt, Error>) -> Result<Option<Offset>, Option<Offset>> {
    match result {
        Ok(receipt) => Ok(receipt.offset()),
        Err(Error::WrongLastOffset { last, .. }) => Err(last),
        Err(error) => panic!("{error}"),
    }
}

#[tokio::test]
async fn a_publish_goes_through_only_after_the_message_it_expects() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let orders = made(&client, 1, &[("subject_index", "true")]).await;
    let first = || Message::new("a").expect_last(None);
    assert_eq!(went(orders.publish(first()).await), Ok(at(0)));
    assert_eq!(went(orders.publish(first()).await), Err(at(0)));

    let b = |last| {
        let message = Message::new("b").subject("orders.b");
        message.expect_last_of_subject(last)
    };
    assert_eq!(went(orders.publish(b(at(0))).await), Err(None));
    assert_eq!(went(orders.publish(b(None)).await), Ok(at(1)));
    assert_eq!(went(orders.publish(b(at(1))).await), Ok(at(2)));
    let error = orders.publish(b(at(1))).await.unwrap_err();
    assert!(!error.is_retryable());
    assert_eq!(
        error.to_string(),
        "the message was not written to partition 0 of stream orders: the last message is at \
         offset 2, not where it expects it"
    );

    // Between others, and one after the other without waiting, each in a
    // batch of its own.
    let mut on_their_way = Vec::new();
    for n in 3..40 {
        let message = Message::new("c");
        let message = match n % 3 {
            0 => message.expect_last(at(n - 1)),
            1 => message.expect_last(at(n)),
            _ => message,
        };
        on_their_way.push((n, orders.enqueue(message).await.unwrap()));
    }
    let mut next = 3;
    for (n, delivery) in on_their_way {
        if n % 3 == 2 || n == 3 {
            assert_eq!(went(delivery.await), Ok(at(next)), "{n}");
            next += 1;
        } else {
            assert_eq!(went(delivery.await), Err(at(next - 1)), "{n}");
        }
    }
}

#[tokio::test]
async fn an_expectation_that_nobody_can_check_is_refused_at_once() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let orders = made(&client, 2, &[]).await;
    let message = || Message::new("a").expect_last(None);
    let invalid = |result| match result {
        Err(Error::InvalidMessage(why)) => why,
        other => panic!("{other:?}"),
    };
    let why = invalid(orders.publish(message()).await);
    assert!(why.contains("each partition has its own"), "{why}");
    let by_key = orders.publish(message().key("k")).await.unwrap();
    let other = message().partition(1 - by_key.partition());
    orders.publish(other).await.unwrap();
    let round = client.stream("orders").producer(Preset::Default);
    let round = round.partitioner(deras::Partitioner::RoundRobin);
    let round = round.subject("orders.a").build().await.unwrap();
    invalid(round.publish(message().key("k")).await);
    let blind = client.stream("orders").producer(Preset::Default);
    let blind = blind.acks(deras::Acks::None).idempotence(false);
    let blind = blind.subject("orders.a").build().await.unwrap();
    let why = invalid(blind.publish(message().partition(0)).await);
    assert!(why.contains("producer.acks"), "{why}");

    // The server says what the stream lacks.
    let message = message().partition(0).expect_last_of_subject(None);
    let error = orders.publish(message).await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::INVALID_REQUEST));
    assert!(error.to_string().contains("subject_index"), "{error}");
}

/// Publishers that go by what they read, over a network that fails: of those
/// that expect the same message, one writes, and none is told that another
/// did when it did itself.
#[tokio::test(flavor = "multi_thread")]
async fn of_publishers_that_race_one_wins_each_round() {
    const ROUNDS: u64 = 150;
    let broker = Broker::start().await.unwrap();
    let direct = broker.client().await.unwrap();
    made(&direct, 1, &[]).await;
    let network = Network::unreliable(broker.address(), 20_000).await;
    let mut racers = Vec::new();
    for _ in 0..4 {
        let client = loop {
            if let Ok(client) = try_quick(network.address()).await {
                break client;
            }
        };
        racers.push(tokio::spawn(async move {
            let orders = producer(&client).await;
            let (mut last, mut wins) = (None, Vec::new());
            while last.is_none_or(|last: Offset| last.get() + 1 < ROUNDS) {
                let message = Message::new("mine").expect_last(last);
                last = match went(orders.publish(message).await) {
                    Ok(mine) => {
                        wins.push(mine.unwrap().get());
                        mine
                    }
                    Err(theirs) => theirs,
                };
            }
            wins
        }));
    }
    let mut wins = Vec::new();
    for racer in racers {
        wins.extend(racer.await.unwrap());
    }
    wins.sort_unstable();
    assert_eq!(wins, (0..ROUNDS).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_full_stream_slows_its_publishers_down_until_there_is_room() {
    let broker = Broker::start().await.unwrap();
    let client = quick(broker.address()).await;
    let limits = [("max_messages", "3"), ("overflow", "reject-publish")];
    let orders = made(&client, 1, &limits).await;
    for _ in 0..3 {
        orders.publish("kept").await.unwrap();
    }
    let hasty = client.stream("orders").producer(Preset::Default);
    let hasty = hasty.delivery_timeout(Duration::from_millis(300));
    let hasty = hasty.subject("orders.a").build().await.unwrap();
    let error = hasty.publish("too many").await.unwrap_err();
    let Error::DeliveryTimeout {
        last: Some(why), ..
    } = &error
    else {
        panic!("{error}");
    };
    assert_eq!(why.code(), Some(ErrorCode::STREAM_FULL), "{error}");

    let waits = orders.enqueue("waits").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let purge = client.admin().purge_stream("orders", Start::Latest);
    let purged = purge.purge().await.unwrap();
    assert_eq!(purged.len(), 1);
    assert_eq!(
        (purged[0].before, purged[0].start),
        (Offset::new(3), Offset::new(3))
    );
    assert_eq!(purged[0].messages, Some(3));
    assert_eq!(waits.await.unwrap().offset(), at(3));
    assert!(orders.metrics().throttled > 0);
    // With one partition, an offset needs no more words.
    let to = Start::Offset(Offset::new(4));
    let purged = client.admin().purge_stream("orders", to).purge().await;
    assert_eq!(purged.unwrap()[0].start, Offset::new(4));
}

#[tokio::test]
async fn a_stream_keeps_the_newest_of_each_subject() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let rules = [("subject_limits", "orders.*.status messages=1")];
    let orders = made(&client, 1, &rules).await;
    for n in 0..4 {
        for subject in ["orders.1.status", "orders.1.log", "orders.2.status"] {
            let message = Message::new(n.to_string()).subject(subject);
            orders.publish(message).await.unwrap();
        }
    }
    let read = client.stream("orders").consumer().start(Start::Earliest);
    let mut read = read.build().await.unwrap();
    let left: Vec<_> = take(&mut read, 6).await;
    let left = left.iter().map(|record| {
        let value = String::from_utf8_lossy(record.value());
        (record.subject(), value)
    });
    let left: Vec<_> = left.collect();
    let left: Vec<_> = left.iter().map(|(subject, n)| (*subject, &**n)).collect();
    assert_eq!(
        left,
        [
            ("orders.1.log", "0"),
            ("orders.1.log", "1"),
            ("orders.1.log", "2"),
            ("orders.1.status", "3"),
            ("orders.1.log", "3"),
            ("orders.2.status", "3"),
        ]
    );
}

#[tokio::test]
async fn a_purge_takes_what_it_names_and_nothing_else() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let orders = made(&client, 2, &[]).await;
    for partition in [0, 0, 1, 1] {
        for subject in ["orders.a", "orders.b"] {
            let message = Message::new("x").partition(partition).subject(subject);
            orders.publish(message).await.unwrap();
        }
    }
    let admin = client.admin();
    let to = Start::Offset(Offset::new(3));
    let purge = admin.purge_stream("orders", to).purge().await;
    assert!(matches!(purge, Err(Error::Config(_))), "{purge:?}");
    let purge = admin.purge_stream("orders", to).partition(2).purge().await;
    let unknown = matches!(purge, Err(Error::UnknownPartition { count: 2, .. }));
    assert!(unknown, "{purge:?}");
    let purge = admin.purge_stream("orders", to).subject("a..b");
    let purge = purge.purge().await;
    assert!(
        matches!(purge, Err(Error::InvalidSubject { .. })),
        "{purge:?}"
    );

    let purge = admin.purge_stream("orders", to).partition(1);
    let purged = purge.subject("*.a").purge().await.unwrap();
    assert_eq!((purged[0].partition, purged[0].before), (1, Offset::new(3)));
    assert_eq!(purged[0].messages, None);
    let read = client.stream("orders").consumer().start(Start::Earliest);
    let mut read = read.build().await.unwrap();
    let mut left: Vec<_> = take(&mut read, 6).await;
    left.sort_by_key(|record| (record.partition(), record.offset()));
    let left = left
        .iter()
        .map(|record| (record.partition(), record.offset().get()));
    let left: Vec<_> = left.collect();
    assert_eq!(left, [(0, 0), (0, 1), (0, 2), (0, 3), (1, 1), (1, 3)]);
    let purged = admin.purge_stream("orders", Start::Latest).purge().await;
    let starts: Vec<_> = purged.unwrap().iter().map(|one| one.start.get()).collect();
    assert_eq!(starts, [4, 4]);
}
