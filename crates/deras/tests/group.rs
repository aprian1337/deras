// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumer groups against a real server of the same commit.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deras::{
    Client, Error, ErrorCode, GroupConsumer, GroupConsumerBuilder, Message, Offset, Preset, Record,
    Start, Stream, SubscriptionMode,
};
use deras_embedded::Broker;
use futures_core::Stream as _;
use support::{Network, eventually, quick, try_quick};
use tokio::time::{sleep, timeout};

const PATIENCE: Duration = Duration::from_secs(20);
const MS: Duration = Duration::from_millis(1);

/// A broker with the stream `orders` of this many partitions, and a client.
async fn orders(partitions: u32) -> (Broker, Client, Stream) {
    orders_on(Broker::start().await.unwrap(), partitions).await
}

/// As [`orders`], with a broker that can be restarted.
async fn durable_orders(partitions: u32) -> (Broker, Client, Stream) {
    let broker = Broker::builder().temp_dir().start().await.unwrap();
    orders_on(broker, partitions).await
}

async fn orders_on(broker: Broker, partitions: u32) -> (Broker, Client, Stream) {
    let client = quick(broker.address()).await;
    let admin = client.admin();
    let stream = admin.create_stream("orders").partitions(partitions);
    stream.create().await.unwrap();
    let stream = client.stream("orders");
    (broker, client, stream)
}

fn billing(stream: &Stream) -> GroupConsumerBuilder {
    let group = stream.consumer().group("billing").start(Start::Earliest);
    group.commit_interval(20 * MS)
}

/// Publishes the numbers of `range`, each to the partition of its key.
async fn numbers(stream: &Stream, range: std::ops::Range<u32>, keys: u32) {
    let producer = stream.producer(Preset::HighThroughput);
    let producer = producer.build().await.unwrap();
    for n in range {
        let message = Message::new(n.to_string()).key((n % keys).to_string());
        producer.send(message).unwrap();
    }
    producer.flush().await.unwrap();
}

async fn next(consumer: &mut GroupConsumer) -> Record {
    timeout(PATIENCE, consumer.recv()).await.unwrap().unwrap()
}

async fn take(consumer: &mut GroupConsumer, count: usize) -> Vec<u32> {
    let mut taken = Vec::new();
    while taken.len() < count {
        taken.push(next(consumer).await.json().unwrap());
    }
    taken
}

async fn quiet(consumer: &mut GroupConsumer) {
    let more = timeout(100 * MS, consumer.recv()).await;
    assert!(more.is_err(), "{more:?}");
}

async fn lag(client: &Client) -> u64 {
    let admin = client.admin();
    let group = admin.describe_subscription("orders", "billing").await;
    group.unwrap().backlog()
}

/// Waits until the group has committed all there is.
async fn caught_up(client: &Client) {
    let committed = async {
        while lag(client).await > 0 {
            sleep(10 * MS).await;
        }
    };
    timeout(PATIENCE, committed).await.unwrap();
}

/// What handlers saw: for each partition the offsets, in order, and who.
type Log = Arc<Mutex<BTreeMap<u32, Vec<(u64, &'static str)>>>>;

fn logging(
    log: &Log,
    who: &'static str,
) -> impl Fn(Record) -> std::future::Ready<()> + Send + Sync + 'static {
    let log = Arc::clone(log);
    move |record| {
        let mut log = log.lock().unwrap();
        let seen = log.entry(record.partition()).or_default();
        seen.push((record.offset().get(), who));
        std::future::ready(())
    }
}

fn count(log: &Log) -> usize {
    log.lock().unwrap().values().map(Vec::len).sum()
}

#[tokio::test]
async fn members_share_the_partitions_and_take_over_from_each_other() {
    let (_broker, client, stream) = orders(6).await;
    numbers(&stream, 0..600, 60).await;
    let log = Log::default();
    let first = billing(&stream).build().await.unwrap();
    let first_stops = first.stop_handle();
    let first = tokio::spawn(first.consume(logging(&log, "first")));
    eventually("the first handles all", || count(&log) == 600).await;

    let second = billing(&stream).build().await.unwrap();
    let second_id = second.member_id();
    let second_stops = second.stop_handle();
    let second = tokio::spawn(second.consume(logging(&log, "second")));
    let shared = async {
        loop {
            let admin = client.admin();
            let group = admin.describe_subscription("orders", "billing").await;
            let group = group.unwrap();
            let counts: Vec<_> = group.members.iter().map(|m| m.partitions.len()).collect();
            if counts == [3, 3] {
                return group;
            }
            sleep(10 * MS).await;
        }
    };
    let group = timeout(PATIENCE, shared).await.unwrap();
    assert_eq!(group.mode, SubscriptionMode::Group);
    assert_eq!(group.members[1].id, second_id);
    let theirs: BTreeSet<_> = group.members[1].partitions.iter().copied().collect();
    numbers(&stream, 600..1200, 60).await;
    eventually("both handle all", || count(&log) >= 1200).await;

    first_stops.stop();
    first.await.unwrap().unwrap();
    numbers(&stream, 1200..1800, 60).await;
    eventually("the second handles all", || count(&log) >= 1800).await;
    second_stops.stop();
    second.await.unwrap().unwrap();
    assert_eq!(lag(&client).await, 0);

    // Every record once, in the order of its partition.
    for (partition, seen) in &*log.lock().unwrap() {
        let offsets: Vec<_> = seen.iter().map(|(offset, _)| *offset).collect();
        let expected: Vec<_> = (0..offsets.len() as u64).collect();
        assert_eq!(offsets, expected, "partition {partition}");
        let last = seen.last().unwrap().1;
        assert_eq!(last, "second", "partition {partition}");
        let by_second = seen.iter().filter(|(_, who)| *who == "second").count();
        let more = theirs.contains(partition);
        assert_eq!(by_second > seen.len() / 2, more, "partition {partition}");
    }
}

#[tokio::test]
async fn a_group_goes_on_where_it_committed() {
    let (mut broker, client, stream) = durable_orders(1).await;
    numbers(&stream, 0..10, 1).await;
    let mut consumer = billing(&stream).build().await.unwrap();
    assert!(format!("{consumer:?}").contains("billing"));
    assert_eq!(take(&mut consumer, 4).await, [0, 1, 2, 3]);
    consumer.commit().await.unwrap();
    assert_eq!(lag(&client).await, 6);
    assert_eq!(consumer.partitions(), [0]);
    let record = next(&mut consumer).await;
    assert_eq!(take(&mut consumer, 2).await, [5, 6]);
    consumer.commit_through(&record).await.unwrap();
    assert_eq!(consumer.positions().get(0), Some(Offset::new(7)));
    assert_eq!(consumer.metrics().records, 7);
    assert_eq!(consumer.metrics().lag, 3);
    consumer.close().await;
    assert_eq!(lag(&client).await, 5);

    broker.restart().await.unwrap();
    let mut consumer = billing(&stream).build().await.unwrap();
    assert_eq!(take(&mut consumer, 5).await, [5, 6, 7, 8, 9]);
    quiet(&mut consumer).await;
    // Dropping it leaves too, without a commit.
    drop(consumer);
    let mut consumer = billing(&stream).build().await.unwrap();
    assert_eq!(take(&mut consumer, 1).await, [5]);
}

/// The coordinator and the partitions are on other shards than the one that
/// answers a connection through the shared port.
#[cfg(target_os = "linux")] // Elsewhere, one shard takes the shared port.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_works_across_shards_through_one_port() {
    let broker = Broker::builder().temp_dir().shards(3).start().await;
    let broker = broker.unwrap();
    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let create = client.admin().create_stream("orders").partitions(6);
    create.create().await.unwrap();
    let stream = client.stream("orders");
    let mut consumer = billing(&stream).build().await.unwrap();
    for round in 0..10 {
        numbers(&stream, 0..60, 60).await;
        let mut taken = take(&mut consumer, 60).await;
        taken.sort_unstable();
        assert_eq!(taken, Vec::from_iter(0..60), "round {round}");
        consumer.commit().await.unwrap();
        assert_eq!(lag(&client).await, 0);
    }
}

#[tokio::test]
async fn a_new_group_begins_with_what_comes_next() {
    let (_broker, client, stream) = orders(2).await;
    numbers(&stream, 0..10, 5).await;
    let mut consumer = stream.consumer().group("billing").build().await.unwrap();
    numbers(&stream, 10..20, 5).await;
    let mut taken = take(&mut consumer, 10).await;
    taken.sort_unstable();
    assert_eq!(taken, (10..20).collect::<Vec<_>>());
    assert_eq!(consumer.subscription().name, "billing");
    consumer.commit().await.unwrap();
    assert_eq!(lag(&client).await, 0);
}

#[tokio::test]
async fn a_record_whose_handler_fails_holds_up_its_partition() {
    let (_broker, client, stream) = orders(2).await;
    numbers(&stream, 0..40, 10).await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let consumer = billing(&stream).build().await.unwrap();
    let stop = consumer.stop_handle();
    let work = {
        let log = Arc::clone(&log);
        consumer.consume(move |record: Record| {
            let mut log = log.lock().unwrap();
            let at = (record.partition(), record.offset().get());
            let tries = log.iter().filter(|other| **other == at).count();
            log.push(at);
            let fails = at.1 == 3 && tries < 2;
            async move {
                assert!(!(fails && tries == 1), "the second try panics");
                if fails { Err("not now") } else { Ok(()) }
            }
        })
    };
    let work = tokio::spawn(work);
    caught_up(&client).await;
    stop.stop();
    work.await.unwrap().unwrap();
    let log = log.lock().unwrap();
    for partition in 0..2 {
        let offsets = log.iter().filter(|at| at.0 == partition).map(|at| at.1);
        let offsets: Vec<_> = offsets.collect();
        assert_eq!(offsets[..7], [0, 1, 2, 3, 3, 3, 4], "partition {partition}");
        assert!(offsets.is_sorted());
    }
}

#[tokio::test]
async fn a_value_the_handler_cannot_take_ends_the_consumer_before_it() {
    let (_broker, client, stream) = orders(1).await;
    numbers(&stream, 0..3, 1).await;
    stream.publish(Message::new("no number")).await.unwrap();
    let work = billing(&stream).consume(async |_: u32| {});
    let error = timeout(PATIENCE, work).await.unwrap().unwrap_err();
    assert!(matches!(error, Error::Deserialize { .. }), "{error}");
    assert_eq!(lag(&client).await, 1, "what came before is committed");
}

#[tokio::test]
async fn hooks_run_around_the_records_of_a_partition() {
    let (_broker, client, stream) = orders(2).await;
    numbers(&stream, 0..20, 10).await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let said = Arc::clone(&log);
    let say = move |what: String| {
        let log = Arc::clone(&said);
        async move {
            sleep(20 * MS).await;
            log.lock().unwrap().push(what);
        }
    };
    let (assigned, revoked) = (say.clone(), say.clone());
    let consumer = billing(&stream)
        .on_assign(move |partitions| assigned(format!("got {partitions:?}")))
        .on_revoke(move |gone| {
            assert!(format!("{gone:?}").contains("lost: []"));
            revoked(format!("gave up {:?}", gone.partitions()))
        })
        .build()
        .await
        .unwrap();
    let stop = consumer.stop_handle();
    let handled = Arc::clone(&log);
    let work = tokio::spawn(consumer.consume(move |record: Record| {
        let handled = Arc::clone(&handled);
        async move {
            let what = format!("{}/{}", record.partition(), record.offset());
            handled.lock().unwrap().push(what);
        }
    }));
    caught_up(&client).await;
    // The other one gets a partition once the hook is done with it.
    let mut other = billing(&stream).build().await.unwrap();
    let got = async {
        while other.partitions().is_empty() {
            quiet(&mut other).await;
        }
    };
    timeout(PATIENCE, got).await.unwrap();
    let theirs = other.partitions();
    {
        let log = log.lock().unwrap();
        assert_eq!(log[0], "got [0, 1]");
        assert_eq!(*log.last().unwrap(), format!("gave up {theirs:?}"));
        assert_eq!(log.len(), 22);
    }
    stop.stop();
    work.await.unwrap().unwrap();
    let mine = [1 - theirs[0]];
    let last = log.lock().unwrap().last().cloned();
    assert_eq!(last, Some(format!("gave up {mine:?}")));
}

#[tokio::test]
async fn an_application_that_collects_records_commits_when_it_gives_them_up() {
    let (_broker, client, stream) = orders(1).await;
    numbers(&stream, 0..10, 1).await;
    let consumer = billing(&stream).on_revoke(async |gone| gone.commit().await.unwrap());
    let mut consumer = consumer.build().await.unwrap();
    assert_eq!(take(&mut consumer, 7).await.len(), 7);
    assert_eq!(lag(&client).await, 10);
    consumer.close().await;
    assert_eq!(lag(&client).await, 3);
}

#[tokio::test]
async fn a_member_that_comes_back_under_its_name_takes_its_place() {
    let (_broker, client, stream) = orders(4).await;
    let named = |name: &str| billing(&stream).instance_id(name);
    let mut first = named("a").build().await.unwrap();
    let mut other = named("b").build().await.unwrap();
    let split = async {
        while other.partitions().len() != 2 || first.partitions().len() != 2 {
            tokio::join!(quiet(&mut first), quiet(&mut other));
        }
    };
    timeout(PATIENCE, split).await.unwrap();
    let (had, others) = (first.partitions(), other.partitions());

    // The first is still there, and is told that it was replaced.
    let mut again = named("a").build().await.unwrap();
    let error = timeout(PATIENCE, first.recv()).await.unwrap().unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::MEMBER_FENCED), "{error}");
    let got = async {
        while again.partitions() != had {
            quiet(&mut again).await;
        }
    };
    timeout(PATIENCE, got).await.unwrap();
    assert_eq!(other.partitions(), others, "nobody else is told");

    // One that leaves in order keeps its place until its session ends.
    again.close().await;
    let admin = client.admin();
    let group = admin.describe_subscription("orders", "billing").await;
    let members: Vec<_> = group.unwrap().members;
    assert_eq!(members[1].instance_id.as_deref(), Some("a"));
    assert_eq!(members[1].partitions, had);
    quiet(&mut other).await;
    assert_eq!(other.partitions(), others);
}

/// The member hears nothing for a while, and so it does not give up what it
/// is asked to.
#[tokio::test]
async fn a_member_that_was_cut_off_learns_what_it_lost() {
    let (broker, _client, stream) = orders(2).await;
    let network = Network::new(broker.address()).await;
    let far = quick(network.address()).await;
    let quick_group = |stream: &Stream| {
        let group = billing(stream).setting("rebalance_timeout_ms", "300");
        group.start(Start::Earliest)
    };
    let lost = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&lost);
    let cut_off = quick_group(&far.stream("orders")).on_revoke(move |gone| {
        let log = Arc::clone(&log);
        async move {
            let error = gone.commit().await.unwrap_err();
            assert_eq!(error.code(), Some(ErrorCode::MEMBER_FENCED), "{error}");
            log.lock().unwrap().extend(gone.lost());
        }
    });
    let mut cut_off = cut_off.build().await.unwrap();
    numbers(&stream, 0..20, 10).await;
    take(&mut cut_off, 20).await;
    network.silence(true);
    let mut other = quick_group(&stream).build().await.unwrap();
    let record = next(&mut other).await;
    network.silence(false);
    let told = async {
        while lost.lock().unwrap().is_empty() {
            let more = timeout(10 * MS, cut_off.recv()).await;
            assert!(!matches!(more, Ok(Err(_))), "it goes on: {more:?}");
        }
    };
    timeout(PATIENCE, told).await.unwrap();
    assert_eq!(*lost.lock().unwrap(), [record.partition()]);
    assert_eq!(other.partitions(), [record.partition()]);
}

#[tokio::test]
async fn a_member_that_lost_its_connection_keeps_what_it_has() {
    let (broker, _client, stream) = orders(3).await;
    let network = Network::new(broker.address()).await;
    let far = quick(network.address()).await;
    let moves = Arc::new(Mutex::new(Vec::new()));
    let (got, gave) = (Arc::clone(&moves), Arc::clone(&moves));
    let consumer = billing(&far.stream("orders"))
        .on_assign(move |partitions| {
            got.lock().unwrap().push(partitions);
            std::future::ready(())
        })
        .on_revoke(move |gone| {
            gave.lock().unwrap().push(gone.partitions());
            std::future::ready(())
        });
    let mut consumer = consumer.build().await.unwrap();
    for round in 0..3 {
        numbers(&stream, 0..6, 6).await;
        take(&mut consumer, 6).await;
        network.cut();
        assert_eq!(*moves.lock().unwrap(), [[0, 1, 2]], "round {round}");
    }
    consumer.commit().await.unwrap();
}

#[tokio::test]
async fn members_say_that_they_are_there_in_time() {
    let (_broker, client, stream) = orders(2).await;
    let revoked = Arc::new(Mutex::new(Vec::new()));
    let member = || {
        let log = Arc::clone(&revoked);
        let group = billing(&stream).setting("session_timeout_ms", "600");
        group.on_revoke(move |gone| {
            log.lock().unwrap().extend(gone.partitions());
            std::future::ready(())
        })
    };
    let mut one = member().build().await.unwrap();
    let mut two = member().build().await.unwrap();
    while two.partitions().is_empty() {
        tokio::join!(quiet(&mut one), quiet(&mut two));
    }
    let moved = revoked.lock().unwrap().len();
    for _ in 0..15 {
        tokio::join!(quiet(&mut one), quiet(&mut two));
        let admin = client.admin();
        let group = admin.describe_subscription("orders", "billing").await;
        assert_eq!(group.unwrap().members.len(), 2);
    }
    assert_eq!(revoked.lock().unwrap().len(), moved, "nothing moves");
}

#[tokio::test]
async fn a_join_that_cannot_work_fails_at_once() {
    let (_broker, _client, stream) = orders(1).await;
    let asked = Instant::now();
    let long = billing(&stream).instance_id("x".repeat(256)).build().await;
    assert_eq!(long.unwrap_err().code(), Some(ErrorCode::INVALID_REQUEST));
    assert!(asked.elapsed() < 5000 * MS);
}

#[tokio::test]
async fn a_member_is_a_stream_that_ends() {
    let (_broker, client, stream) = orders(1).await;
    numbers(&stream, 0..2, 1).await;
    let mut consumer = billing(&stream).build().await.unwrap();
    let next = async |consumer: &mut GroupConsumer| {
        let next = std::future::poll_fn(|cx| Pin::new(&mut *consumer).poll_next(cx));
        timeout(PATIENCE, next).await.unwrap()
    };
    for offset in 0..2 {
        let record = next(&mut consumer).await.unwrap().unwrap();
        assert_eq!(record.offset(), Offset::new(offset));
    }
    let admin = client.admin();
    let deleted = admin.delete_subscription("orders", "billing").await;
    deleted.unwrap();
    assert!(next(&mut consumer).await.unwrap().is_err());
    assert!(next(&mut consumer).await.is_none());
    let mut consumer = billing(&stream).build().await.unwrap();
    consumer.stop_handle().stop();
    assert!(next(&mut consumer).await.is_none());
}

#[tokio::test]
async fn a_group_is_moved_while_nobody_reads() {
    let (_broker, client, stream) = orders(2).await;
    numbers(&stream, 0..20, 10).await;
    let mut consumer = billing(&stream).build().await.unwrap();
    take(&mut consumer, 20).await;
    consumer.commit().await.unwrap();
    let admin = client.admin();
    let seek = |to| admin.seek_subscription("orders", "billing", to);
    let asked = Instant::now();
    let refused = seek(Start::Earliest).apply().await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::SUBSCRIPTION_IN_USE));
    assert!(
        asked.elapsed() < 5000 * MS,
        "it waited for the member to go"
    );
    consumer.close().await;

    let ends = admin.describe_stream("orders").await.unwrap().partitions;
    let ends: Vec<_> = ends.iter().map(|p| p.end_offset).collect();
    let dry = seek(Start::Earliest).dry_run(true).apply().await.unwrap();
    let from: Vec<_> = dry.iter().map(|moved| moved.from).collect();
    assert_eq!(from, ends);
    assert!(dry.iter().all(|moved| moved.to == Offset::ZERO));
    assert_eq!(lag(&client).await, 0, "nothing moved");
    let one = Start::Offset(Offset::new(3));
    let moved = seek(one).partitions([1]).apply().await.unwrap();
    assert_eq!(
        (moved.len(), moved[0].index, moved[0].to),
        (1, 1, Offset::new(3))
    );
    assert_eq!(lag(&client).await, ends[1].get() - 3);
    let beyond = Start::Offset(Offset::new(1000));
    let refused = seek(beyond).apply().await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::OFFSET_OUT_OF_RANGE));

    let mut consumer = billing(&stream).build().await.unwrap();
    let record = next(&mut consumer).await;
    assert_eq!((record.partition(), record.offset()), (1, Offset::new(3)));
}

#[tokio::test]
async fn a_group_passes_over_what_its_filter_leaves_out() {
    let (_broker, client, stream) = orders(1).await;
    let mut consumer = billing(&stream).filter("orders.eu").build().await.unwrap();
    for subject in [
        "orders.eu",
        "orders.us",
        "orders.eu",
        "orders.us",
        "orders.us",
    ] {
        let message = Message::new("1").subject(subject);
        stream.publish(message).await.unwrap();
    }
    for offset in [0, 2] {
        assert_eq!(next(&mut consumer).await.offset(), Offset::new(offset));
    }
    consumer.commit().await.unwrap();
    // What comes after the last one that matches holds nothing up.
    quiet(&mut consumer).await;
    caught_up(&client).await;
}

#[tokio::test]
async fn a_subscription_of_another_mode_is_not_a_group() {
    let (_broker, client, stream) = orders(1).await;
    let admin = client.admin();
    let shared = admin.create_subscription("orders", "billing").create();
    shared.await.unwrap();
    let error = billing(&stream).build().await.unwrap_err().to_string();
    assert!(error.contains("with the mode shared"), "{error}");
    let missing = stream.consumer().group("none").create(false).build().await;
    let code = missing.unwrap_err().code();
    assert_eq!(code, Some(ErrorCode::UNKNOWN_SUBSCRIPTION));
    let placed = stream.consumer().partitions([0]).group("placed").build();
    let error = placed.await.unwrap_err().to_string();
    assert!(error.contains("leave out `partitions`"), "{error}");
}

#[tokio::test]
async fn a_group_that_is_deleted_ends_its_members() {
    let (_broker, client, stream) = orders(2).await;
    let mut consumer = billing(&stream).build().await.unwrap();
    quiet(&mut consumer).await;
    let admin = client.admin();
    admin
        .delete_subscription("orders", "billing")
        .await
        .unwrap();
    let error = timeout(PATIENCE, consumer.recv()).await.unwrap();
    let code = error.unwrap_err().code();
    assert_eq!(code, Some(ErrorCode::UNKNOWN_SUBSCRIPTION));
}

#[tokio::test]
async fn closing_the_client_commits_what_was_handled() {
    let (broker, client, stream) = orders(3).await;
    numbers(&stream, 0..30, 10).await;
    let log = Log::default();
    let consumer = billing(&stream).commit_interval(Duration::from_secs(600));
    let consumer = consumer.build().await.unwrap();
    let mut idle = stream.consumer().group("idle").build().await.unwrap();
    let work = tokio::spawn(consumer.consume(logging(&log, "one")));
    eventually("all are handled", || count(&log) == 30).await;
    timeout(PATIENCE, client.close()).await.unwrap().unwrap();
    work.await.unwrap().unwrap();
    assert!(matches!(idle.recv().await, Err(Error::Closed)));
    let refused = billing(&stream).build().await;
    assert!(matches!(refused, Err(Error::Closed)));
    let client = quick(broker.address()).await;
    assert_eq!(lag(&client).await, 0);
}

/// A handler that is at work when its member stops may finish; one that
/// takes too long is ended, and its record comes again.
#[tokio::test]
async fn handlers_get_a_grace_period() {
    let (_broker, client, stream) = orders(1).await;
    numbers(&stream, 0..2, 1).await;
    let mut left = 2;
    for (work, grace, done) in [(50, 10_000, 1), (10_000, 50, 0)] {
        left -= done;
        let consumer = billing(&stream).shutdown_grace(grace * MS);
        let consumer = consumer.build().await.unwrap();
        let stop = consumer.stop_handle();
        let work = consumer.consume(move |_: u32| {
            stop.stop();
            sleep(work * MS)
        });
        timeout(PATIENCE, work).await.unwrap().unwrap();
        assert_eq!(lag(&client).await, left);
    }
}

/// Connections break all the time, and the server is restarted. Every
/// record is handled, and those of a partition in order.
#[tokio::test]
async fn nothing_is_left_out_through_an_unreliable_network() {
    let (mut broker, client, stream) = durable_orders(4).await;
    numbers(&stream, 0..4000, 100).await;
    let network = Network::unreliable(broker.address(), 60_000).await;
    let log = Log::default();
    let mut members = Vec::new();
    for who in ["a", "b", "c"] {
        let client = loop {
            if let Ok(client) = try_quick(network.address()).await {
                break client;
            }
        };
        let stream = client.stream("orders");
        let consumer = billing(&stream).build().await.unwrap();
        let stop = consumer.stop_handle();
        let work = tokio::spawn(consumer.consume(logging(&log, who)));
        members.push((client, stop, work));
    }
    eventually("some are handled", || count(&log) > 500).await;
    broker.restart().await.unwrap();
    let everything = || {
        let log = log.lock().unwrap();
        let distinct = log.values().map(|seen| {
            let offsets: BTreeSet<_> = seen.iter().map(|(offset, _)| *offset).collect();
            offsets.len()
        });
        distinct.sum::<usize>() == 4000
    };
    eventually("all are handled", everything).await;
    for (_, stop, work) in members {
        stop.stop();
        timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    }
    for (partition, seen) in &*log.lock().unwrap() {
        // One goes back only to the last commit, and never leaves one out.
        let mut next = 0;
        for (offset, who) in seen {
            assert!(
                *offset <= next,
                "partition {partition}: {who} skipped {next}"
            );
            next = offset + 1;
        }
    }
    assert_eq!(lag(&client).await, 0);
}
