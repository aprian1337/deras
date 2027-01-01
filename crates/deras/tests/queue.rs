// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Queues against a real server of the same commit.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deras::{
    AckMode, Client, Error, ErrorCode, Message, OnDecodeError, Outcome, Preset, Queue,
    QueueConsumer, QueueMessage, Retry, Start, SubscriptionMode, SubscriptionPartition,
};
use deras_embedded::Broker;
use support::{Network, eventually, quick, try_quick};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

const PATIENCE: Duration = Duration::from_secs(20);
const MS: Duration = Duration::from_millis(1);

/// A broker with the queue `jobs` of this many partitions, and a client.
async fn jobs(partitions: u32) -> (Broker, Client, Queue) {
    let broker = Broker::start().await.unwrap();
    let client = quick(broker.address()).await;
    let queue = queue_of(&client, partitions).await;
    (broker, client, queue)
}

async fn queue_of(client: &Client, partitions: u32) -> Queue {
    let admin = client.admin();
    let stream = admin.create_stream("jobs").partitions(partitions);
    stream.create().await.unwrap();
    let queue = client.queue("jobs");
    queue.create().await.unwrap();
    queue
}

/// Publishes the numbers of `range`, each to the partition of its key.
async fn numbers(queue: &Queue, range: std::ops::Range<u32>, keys: u32) {
    let producer = queue.stream().producer(Preset::HighThroughput);
    let producer = producer.build().await.unwrap();
    for n in range {
        let message = Message::new(n.to_string()).key((n % keys).to_string());
        producer.send(message).unwrap();
    }
    producer.flush().await.unwrap();
}

async fn next(consumer: &mut QueueConsumer) -> QueueMessage {
    timeout(PATIENCE, consumer.recv()).await.unwrap().unwrap()
}

async fn quiet(consumer: &mut QueueConsumer) {
    let more = timeout(100 * MS, consumer.recv()).await;
    assert!(more.is_err(), "{more:?}");
}

fn text(message: &QueueMessage) -> String {
    String::from_utf8(message.value().to_vec()).unwrap()
}

async fn backlog(queue: &Queue) -> u64 {
    queue.describe().await.unwrap().backlog()
}

#[tokio::test]
async fn messages_are_settled_one_by_one() {
    let (_broker, client, queue) = jobs(1).await;
    numbers(&queue, 0..5, 1).await;
    let mut consumer = queue.consumer().build().await.unwrap();
    let mut messages = Vec::new();
    for n in 0..5 {
        let message = next(&mut consumer).await;
        assert_eq!((text(&message), message.attempt()), (n.to_string(), 1));
        messages.push(message);
    }
    let mut messages = messages.into_iter();
    let mut following = || messages.next().unwrap();
    following().ack().await.unwrap();
    following().nack_after(50 * MS).await.unwrap();
    following().release().await.unwrap();
    following().reject("no such customer").await.unwrap();
    let last = following();
    last.touch().await.unwrap();

    let again = next(&mut consumer).await;
    assert_eq!(
        (text(&again), again.attempt(), again.deliveries()),
        ("2".into(), 2, 1)
    );
    again.ack().await.unwrap();
    let again = next(&mut consumer).await;
    assert_eq!(
        (text(&again), again.attempt(), again.deliveries()),
        ("1".into(), 2, 2)
    );
    assert!(format!("{again:?}").contains("attempt: 2"), "{again:?}");
    again.ack().await.unwrap();
    last.ack().await.unwrap();
    quiet(&mut consumer).await;
    assert_eq!(backlog(&queue).await, 0);
    let metrics = consumer.metrics();
    assert_eq!((metrics.received, metrics.acked, metrics.nacked), (7, 4, 1));
    assert_eq!(
        (metrics.released, metrics.rejected, metrics.lost),
        (1, 1, 0)
    );
    assert_eq!(metrics.in_flight, 0);

    let dead = client.stream("jobs.dlq").consumer().start(Start::Earliest);
    let dead = support::take(&mut dead.build().await.unwrap(), 1).await;
    assert_eq!(dead[0].value(), b"3");
    assert_eq!(
        dead[0].header("x-deras-origin-reason-text"),
        Some(&b"no such customer"[..])
    );
}

#[tokio::test]
async fn a_handler_gets_every_message_and_its_word_counts() {
    let (_broker, _client, queue) = jobs(3).await;
    numbers(&queue, 0..300, 50).await;
    let seen = Arc::new(Mutex::new(BTreeMap::<u32, u32>::new()));
    let (running, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let consumer = queue.consumer().concurrency(16).build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = {
        let (seen, most) = (Arc::clone(&seen), Arc::clone(&most));
        consumer.consume(move |n: u32| {
            let (seen, running, most) =
                (Arc::clone(&seen), Arc::clone(&running), Arc::clone(&most));
            async move {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                sleep(MS).await;
                running.fetch_sub(1, Ordering::SeqCst);
                let tries = {
                    let mut seen = seen.lock().unwrap();
                    let tries = seen.entry(n).or_default();
                    *tries += 1;
                    *tries
                };
                match n % 10 {
                    3 if tries == 1 => Ok(Outcome::NackAfter(MS)),
                    4 if tries == 1 => Ok(Outcome::Release),
                    5 => Ok(Outcome::Reject("five".into())),
                    6 if tries == 1 => panic!("a handler that panics"),
                    7 if tries == 1 => Err("it failed"),
                    _ => Ok(Outcome::Ack),
                }
            }
        })
    };
    let work = tokio::spawn(work);
    eventually("all are done", || {
        let metrics = handle.metrics();
        metrics.acked == 270 && metrics.rejected == 30 && metrics.in_flight == 0
    })
    .await;
    handle.stop();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    assert_eq!(backlog(&queue).await, 0);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 300);
    for (n, &tries) in seen.iter() {
        let expected = if [3, 4, 6, 7].contains(&(n % 10)) {
            2
        } else {
            1
        };
        assert_eq!(tries, expected, "{n}");
    }
    assert!((9..=16).contains(&most.load(Ordering::SeqCst)), "{most:?}");
}

/// The work of a handler, noted as it goes: message, attempt.
type Log = Arc<Mutex<Vec<(u32, u32)>>>;

fn logging(log: &Log) -> impl Fn(QueueMessage) -> (Log, u32, u32) + Send + Sync + 'static {
    let log = Arc::clone(log);
    move |message| {
        let n = message.json().unwrap();
        let attempt = message.attempt();
        log.lock().unwrap().push((n, attempt));
        (Arc::clone(&log), n, attempt)
    }
}

#[tokio::test]
async fn messages_of_a_key_are_handled_in_order_even_if_some_fail() {
    let (_broker, client, queue) = jobs(2).await;
    let admin = client.admin();
    admin
        .create_subscription("jobs", "ordered")
        .mode(SubscriptionMode::KeyShared)
        .retry(&Retry::schedule([5 * MS]))
        .create()
        .await
        .unwrap();
    let queue = queue.subscription("ordered");
    numbers(&queue, 0..400, 10).await;
    let log = Log::default();
    let mut workers = Vec::new();
    for _ in 0..2 {
        let consumer = queue.consumer().concurrency(8).build().await.unwrap();
        let handle = consumer.stop_handle();
        let note = logging(&log);
        let work = consumer.consume(move |message| {
            let (_, n, attempt) = note(message);
            async move {
                sleep(MS / 2).await;
                if n % 7 == 0 && attempt == 1 {
                    return Err("the first try fails");
                }
                Ok(())
            }
        });
        workers.push((handle, tokio::spawn(work)));
    }
    let done = || workers.iter().map(|(h, _)| h.metrics().acked).sum::<u64>();
    eventually("all are acked", || done() == 400).await;
    for (handle, work) in workers {
        handle.stop();
        timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    }
    // Per key: every message begins only after the one before it was done.
    let log = log.lock().unwrap();
    for key in 0..10 {
        let mut last = None;
        let mut done = BTreeSet::new();
        for &(n, attempt) in log.iter().filter(|(n, _)| n % 10 == key) {
            assert!(last.is_none_or(|last| n >= last), "{n} after {last:?}");
            last = Some(n);
            if n % 7 != 0 || attempt > 1 {
                assert!(done.insert(n), "{n} twice");
            }
        }
        assert_eq!(done.len(), 40);
    }
}

#[tokio::test]
async fn one_consumer_has_the_partition_and_the_next_takes_over() {
    let (_broker, client, queue) = jobs(1).await;
    for (name, mode) in [
        ("line", SubscriptionMode::Failover),
        ("alone", SubscriptionMode::Exclusive),
    ] {
        let created = client.admin().create_subscription("jobs", name).mode(mode);
        assert_eq!(created.create().await.unwrap().mode, mode);
    }
    numbers(&queue, 0..10, 1).await;
    let line = queue.clone().subscription("line");
    let mut first = line.consumer().max_in_flight(8).build().await.unwrap();
    let mut second = line.consumer().build().await.unwrap();
    let mut got = Vec::new();
    for _ in 0..8 {
        got.push(next(&mut first).await);
    }
    quiet(&mut second).await;
    // One word settles all up to there.
    let fifth = got.remove(4);
    fifth.ack_through().await.unwrap();
    let lost = got.remove(0).ack().await.unwrap_err();
    assert!(
        matches!(lost, Error::LockLost { unsure: false, .. }),
        "{lost}"
    );
    // One that fails takes the later ones along.
    let sixth = got.remove(3);
    assert_eq!(text(&sixth), "5");
    sixth.nack_after(Duration::ZERO).await.unwrap();
    assert!(got.pop().unwrap().ack().await.is_err());
    let again = next(&mut first).await;
    assert_eq!((text(&again), again.deliveries()), ("5".into(), 2));
    drop((got, again));
    first.close().await;
    let took = next(&mut second).await;
    assert_eq!(text(&took), "5");

    let alone = queue.clone().subscription("alone");
    let _only = alone.consumer().build().await.unwrap();
    let refused = alone.consumer().build().await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::SUBSCRIPTION_IN_USE));
    // Where several may work on a partition, "before" means nothing.
    let mut shared = queue.consumer().build().await.unwrap();
    let refused = next(&mut shared).await.ack_through().await.unwrap_err();
    assert!(refused.to_string().contains("failover"), "{refused}");
}

/// The queue `jobs` with locks that may be shorter than a second.
async fn short_locks(client: &Client) -> Queue {
    client
        .admin()
        .create_subscription("jobs", "short")
        .setting("lock_min_ms", "50")
        .retry(&Retry::schedule([MS]))
        .create()
        .await
        .unwrap();
    client.queue("jobs").subscription("short")
}

#[tokio::test]
async fn slow_work_keeps_its_lock_up_to_a_limit() {
    let (_broker, client, _) = jobs(1).await;
    let queue = short_locks(&client).await;
    numbers(&queue, 0..4, 1).await;
    let mut slow = queue.consumer().lock(200 * MS).build().await.unwrap();
    let mut messages = Vec::new();
    for _ in 0..3 {
        messages.push(next(&mut slow).await);
    }
    // The fourth waits in the consumer, and is kept as well.
    let mut other = queue.consumer().build().await.unwrap();
    let more = timeout(700 * MS, other.recv()).await;
    assert!(more.is_err(), "{more:?}");
    messages.push(next(&mut slow).await);
    for message in messages {
        assert_eq!(message.attempt(), 1);
        message.ack().await.unwrap();
    }

    // One whose handler hangs goes to somebody else after a while.
    numbers(&queue, 4..5, 1).await;
    drop((slow, other));
    let hangs = queue.consumer().lock(100 * MS).auto_touch_max(300 * MS);
    let mut hangs = hangs.build().await.unwrap();
    let begun = Instant::now();
    let stuck = next(&mut hangs).await;
    let mut other = queue.consumer().build().await.unwrap();
    let took = tokio::select! {
        took = next(&mut other) => took,
        took = next(&mut hangs) => took,
    };
    assert!(begun.elapsed() > 300 * MS, "{:?}", begun.elapsed());
    assert_eq!(
        (text(&took), took.attempt()),
        ("4".into(), stuck.attempt() + 1)
    );
    let lost = stuck.ack().await.unwrap_err();
    assert!(!lost.is_retryable());
    assert!(
        lost.to_string()
            .contains("was not this consumer's any more"),
        "{lost}"
    );
    took.ack().await.unwrap();
    assert_eq!(hangs.metrics().lost, 1);
}

#[tokio::test]
async fn a_lock_that_nobody_renews_runs_out() {
    let (_broker, client, _) = jobs(1).await;
    let queue = short_locks(&client).await;
    numbers(&queue, 0..1, 1).await;
    let consumer = queue.consumer().lock(100 * MS).auto_touch(false);
    let mut consumer = consumer.build().await.unwrap();
    let mut other = queue.consumer().build().await.unwrap();
    let first = next(&mut consumer).await;
    first.touch_for(400 * MS).await.unwrap();
    let begun = Instant::now();
    let second = tokio::select! {
        second = next(&mut other) => second,
        second = next(&mut consumer) => second,
    };
    assert!(begun.elapsed() > 300 * MS, "{:?}", begun.elapsed());
    assert_eq!(second.attempt(), 2);
    second.ack().await.unwrap();
}

#[tokio::test]
async fn a_consumer_that_stops_finishes_its_work_and_gives_back_the_rest() {
    let (_broker, _client, queue) = jobs(2).await;
    numbers(&queue, 0..40, 40).await;
    let log = Log::default();
    let note = logging(&log);
    let consumer = queue.consumer().concurrency(4).max_in_flight(20);
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(move |message| {
        note(message);
        sleep(300 * MS)
    }));
    eventually("four are at work", || handle.metrics().in_flight == 20).await;
    let begun = Instant::now();
    handle.stop();
    // What was not begun is there for others at once.
    let mut other = queue.consumer().max_in_flight(40).build().await.unwrap();
    for _ in 0..36 {
        let message = next(&mut other).await;
        assert_eq!(message.deliveries(), 1);
        message.ack();
    }
    assert!(begun.elapsed() < 250 * MS, "{:?}", begun.elapsed());
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    assert_eq!(log.lock().unwrap().len(), 4);
    assert_eq!(handle.metrics().acked, 4);
    other.close().await;
    assert_eq!(backlog(&queue).await, 0);
}

#[tokio::test]
async fn a_handler_that_outlasts_the_grace_period_is_ended() {
    let (broker, client, queue) = jobs(1).await;
    numbers(&queue, 0..1, 1).await;
    let consumer = queue.consumer().shutdown_grace(100 * MS);
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(|_: u32| std::future::pending::<()>()));
    eventually("it is at work", || handle.metrics().running == 1).await;
    // Closing the client stops its consumers in order.
    timeout(PATIENCE, client.close()).await.unwrap().unwrap();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    let client = quick(broker.address()).await;
    let mut other = client.queue("jobs").consumer().build().await.unwrap();
    let again = next(&mut other).await;
    assert_eq!(again.deliveries(), 2, "it was begun, so it counts");
}

#[tokio::test]
async fn a_consumer_that_is_dropped_gives_everything_back() {
    let (_broker, _client, queue) = jobs(1).await;
    numbers(&queue, 0..10, 1).await;
    let mut consumer = queue
        .consumer()
        .shutdown_grace(Duration::ZERO)
        .build()
        .await
        .unwrap();
    let kept = next(&mut consumer).await;
    drop(consumer);
    let mut other = queue.consumer().build().await.unwrap();
    let mut got = BTreeSet::new();
    for _ in 0..10 {
        let message = next(&mut other).await;
        assert_eq!(message.deliveries(), 1, "none of them was begun, or failed");
        got.insert(text(&message));
        message.ack();
    }
    assert_eq!(got.len(), 10);
    assert!(kept.ack().await.is_err());
}

#[tokio::test]
async fn room_goes_to_the_partition_that_has_the_messages() {
    let (_broker, _client, queue) = jobs(8).await;
    // One key, so one partition.
    numbers(&queue, 0..64, 1).await;
    let (running, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let consumer = queue.consumer().concurrency(8).max_in_flight(8);
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let seen = Arc::clone(&most);
    let work = tokio::spawn(consumer.consume(move |_: u32| {
        let (running, most) = (Arc::clone(&running), Arc::clone(&seen));
        async move {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            most.fetch_max(now, Ordering::SeqCst);
            sleep(20 * MS).await;
            running.fetch_sub(1, Ordering::SeqCst);
        }
    }));
    eventually("all are acked", || handle.metrics().acked == 64).await;
    assert_eq!(most.load(Ordering::SeqCst), 8);
    handle.stop();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn a_consumer_with_less_room_than_partitions_serves_them_all() {
    let (_broker, client, queue) = jobs(4).await;
    let mut consumer = queue.consumer().concurrency(1).max_in_flight(1);
    consumer = consumer.configure(|queue| queue.shutdown_grace_ms = Some(0));
    let mut consumer = consumer.build().await.unwrap();
    for partition in 0..4 {
        for n in 0..5 {
            let message = Message::new(n.to_string()).partition(partition);
            client.stream("jobs").publish(message).await.unwrap();
        }
    }
    let mut per_partition = BTreeMap::<u32, u32>::new();
    for _ in 0..20 {
        let message = next(&mut consumer).await;
        assert_eq!(consumer.metrics().in_flight, 1);
        *per_partition
            .entry(message.record().partition())
            .or_default() += 1;
        message.ack().await.unwrap();
    }
    assert_eq!(per_partition, (0..4).map(|p| (p, 5)).collect());
}

/// Issue #199: a handler that crashes, hangs, returns an error or cannot
/// decode loses nothing, through a network that loses answers and
/// connections.
/// Consumers hear of messages that others take meanwhile, and must not wait
/// for those while the messages of other partitions wait for them.
#[tokio::test]
async fn many_consumers_with_little_room_leave_no_partition_behind() {
    const CONSUMERS: u32 = 8;
    const MESSAGES: u32 = 4_000;
    let (_broker, client, queue) = jobs(16).await;
    let mut consumers = JoinSet::new();
    let left = Arc::new(Semaphore::new(0));
    for _ in 0..CONSUMERS {
        let consumer = queue.consumer().max_in_flight(8).build().await;
        let (mut consumer, left) = (consumer.unwrap(), Arc::clone(&left));
        consumers.spawn(async move {
            loop {
                let message = consumer.recv().await.unwrap();
                drop(message.ack());
                left.add_permits(1);
            }
        });
    }
    numbers(&queue, 0..MESSAGES, 64).await;
    let all = timeout(Duration::from_secs(20), left.acquire_many(MESSAGES));
    let done = all.await.is_ok();
    assert!(done, "{} of {MESSAGES}", left.available_permits());
    drop(client);
}

#[tokio::test]
async fn nothing_is_lost_through_an_unreliable_network() {
    let broker = Broker::start().await.unwrap();
    let steady = quick(broker.address()).await;
    queue_of(&steady, 2).await;
    let queue = short_locks(&steady).await;
    numbers(&queue, 0..500, 500).await;
    let publish = Message::new("not a number").key("x");
    steady.stream("jobs").publish(publish).await.unwrap();
    let network = Network::unreliable(broker.address(), 10_000).await;
    let client = loop {
        if let Ok(client) = try_quick(network.address()).await {
            break client;
        }
    };
    let queue = client.queue("jobs").subscription("short");
    let done = Arc::new(Mutex::new(BTreeMap::<u32, u32>::new()));
    let acked = Arc::clone(&done);
    let consumer = queue
        .consumer()
        .concurrency(16)
        .lock(Duration::from_secs(1));
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(move |n: u32| {
        let done = Arc::clone(&acked);
        async move {
            sleep(MS).await;
            match fastrand::u8(..20) {
                0 => panic!("a crash"),
                1 => return Err("an error"),
                _ => {}
            }
            *done.lock().unwrap().entry(n).or_default() += 1;
            Ok(())
        }
    }));
    let queue = steady.queue("jobs").subscription("short");
    let all = async {
        while backlog(&queue).await > 0 {
            sleep(20 * MS).await;
        }
    };
    timeout(3 * PATIENCE, all).await.unwrap();
    handle.stop();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    let done = done.lock().unwrap();
    assert_eq!(done.len(), 500, "{:?}", handle.metrics());
    let metrics = handle.metrics();
    assert!(metrics.reattached > 0, "{metrics:?}");
    // What was done is not done again, unless this machine is so slow that a
    // lock runs out before the consumer is back.
    let repeated: u32 = done.values().map(|&count| count - 1).sum();
    assert!(repeated <= 5, "{repeated} repeated; {metrics:?}");
}

#[tokio::test]
async fn a_connection_that_breaks_gives_nothing_back() {
    let broker = Broker::start().await.unwrap();
    let steady = quick(broker.address()).await;
    let queue = queue_of(&steady, 1).await;
    numbers(&queue, 0..8, 1).await;
    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let mut consumer = client.queue("jobs").consumer().build().await.unwrap();
    let mut held = Vec::new();
    for _ in 0..8 {
        held.push(next(&mut consumer).await);
    }
    network.cut();
    let mut other = queue.consumer().build().await.unwrap();
    assert!(timeout(200 * MS, other.recv()).await.is_err());
    for message in held {
        assert_eq!(message.deliveries(), 1);
        message.ack().await.unwrap();
    }
    assert_eq!(backlog(&queue).await, 0);
}

#[tokio::test]
async fn a_restart_of_the_server_repeats_no_work_that_goes_on() {
    let mut broker = Broker::builder().temp_dir().start().await.unwrap();
    let client = quick(broker.address()).await;
    let queue = queue_of(&client, 1).await;
    numbers(&queue, 0..20, 1).await;
    let log = Log::default();
    let note = logging(&log);
    let consumer = queue.consumer().concurrency(4).max_in_flight(10);
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(move |message| {
        note(message);
        sleep(700 * MS)
    }));
    eventually("four are at work", || handle.metrics().running == 4).await;
    broker.restart().await.unwrap();
    eventually("all are acked", || handle.metrics().acked == 20).await;
    handle.stop();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    let mut numbers: Vec<_> = log.lock().unwrap().iter().map(|(n, _)| *n).collect();
    numbers.sort_unstable();
    assert_eq!(numbers, (0..20).collect::<Vec<_>>(), "each once");
    assert_eq!(backlog(&queue).await, 0);
}

#[tokio::test]
async fn a_value_the_handler_cannot_take_is_kept_with_the_reason() {
    let (_broker, client, queue) = jobs(1).await;
    let publish = async |value: &str| {
        let message = Message::new(value.to_owned());
        client.stream("jobs").publish(message).await.unwrap();
    };
    publish("seven").await;
    let consumer = queue.consumer().build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(|_: u32| async {}));
    eventually("it is rejected", || handle.metrics().rejected == 1).await;
    handle.stop();
    work.await.unwrap().unwrap();
    let dead = client.stream("jobs.dlq").consumer().start(Start::Earliest);
    let dead = support::take(&mut dead.build().await.unwrap(), 1).await;
    let reason = dead[0].header("x-deras-origin-reason-text").unwrap();
    let reason = std::str::from_utf8(reason).unwrap();
    assert!(reason.contains("expected value"), "{reason}");

    publish("eight").await;
    let consumer = queue.consumer().on_decode_error(OnDecodeError::Retry);
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(|_: u32| async {}));
    eventually("it failed", || handle.metrics().nacked == 1).await;
    assert_eq!(handle.metrics().undecodable, 1);
    handle.stop();
    work.await.unwrap().unwrap();
    assert_eq!(queue.describe().await.unwrap().waiting(), 1);
}

#[tokio::test]
async fn a_handler_can_settle_by_itself() {
    let (_broker, _client, queue) = jobs(1).await;
    numbers(&queue, 0..3, 1).await;
    let consumer = queue.consumer().ack(AckMode::Manual).build().await.unwrap();
    let refused = consumer.consume(|_: u32| async {}).await.unwrap_err();
    assert!(refused.to_string().contains("`queue.ack`"), "{refused}");
    let consumer = queue.consumer().ack(AckMode::Manual).build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(|message: QueueMessage| async move {
        match (text(&message).as_str(), message.deliveries()) {
            // Without a word it failed.
            ("1", 1) => drop(message),
            ("0" | "1", _) => drop(message.ack()),
            _ => message.reject("no").await.unwrap(),
        }
    }));
    eventually("all are done", || {
        let metrics = handle.metrics();
        (metrics.acked, metrics.nacked, metrics.rejected) == (2, 1, 1)
    })
    .await;
    // A handler that is meant to be supervised can as well, and has the
    // last word.
    handle.stop();
    work.await.unwrap().unwrap();
    numbers(&queue, 3..4, 1).await;
    let consumer = queue.consumer().build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(|message: QueueMessage| async move {
        drop(message.release());
    }));
    eventually("it was released", || handle.metrics().released > 2).await;
    assert_eq!(handle.metrics().acked, 0);
    handle.stop();
    work.await.unwrap().unwrap();
}

#[tokio::test]
async fn delayed_messages_wait_and_expired_ones_do_not_come() {
    let (_broker, client, queue) = jobs(1).await;
    let mut consumer = queue.consumer().build().await.unwrap();
    let begun = Instant::now();
    let stream = client.stream("jobs");
    stream
        .publish(Message::new("later").delay(400 * MS))
        .await
        .unwrap();
    stream
        .publish(Message::new("gone").delay(200 * MS).ttl(100 * MS))
        .await
        .unwrap();
    stream
        .publish(Message::new("now").ttl(PATIENCE))
        .await
        .unwrap();
    let message = next(&mut consumer).await;
    assert_eq!(text(&message), "now");
    message.ack().await.unwrap();
    assert_eq!(queue.describe().await.unwrap().waiting(), 2);
    let message = next(&mut consumer).await;
    assert_eq!(text(&message), "later");
    assert!(begun.elapsed() >= 390 * MS, "{:?}", begun.elapsed());
    message.ack().await.unwrap();
    assert_eq!(backlog(&queue).await, 0);
}

#[tokio::test]
async fn a_consumer_follows_its_subscription() {
    let broker = Broker::start().await.unwrap();
    let client = Client::builder(&broker.url())
        .environment(false)
        .metadata_refresh(100 * MS)
        .connect()
        .await
        .unwrap();
    let queue = queue_of(&client, 1).await;
    let admin = client.admin();
    let mut consumer = queue.consumer().max_deliveries(3).build().await.unwrap();
    // It was there already, and keeps what it has.
    assert_eq!(
        consumer.subscription().setting("max_deliveries"),
        Some("10")
    );
    let pause = |on| admin.alter_subscription("jobs", "jobs").paused(on).apply();
    assert_eq!(pause(true).await.unwrap().setting("paused"), Some("true"));
    numbers(&queue, 0..1, 1).await;
    quiet(&mut consumer).await;
    pause(false).await.unwrap();
    next(&mut consumer).await.ack().await.unwrap();
    // A partition that is added is served too.
    admin
        .alter_stream("jobs")
        .partitions(2)
        .apply()
        .await
        .unwrap();
    let message = Message::new("9").partition(1);
    client.stream("jobs").publish(message).await.unwrap();
    let message = next(&mut consumer).await;
    assert_eq!(message.record().partition(), 1);
    message.ack().await.unwrap();

    admin.delete_subscription("jobs", "jobs").await.unwrap();
    let ended = timeout(PATIENCE, consumer.consume(|_: u32| async {}))
        .await
        .unwrap();
    assert_eq!(
        ended.unwrap_err().code(),
        Some(ErrorCode::UNKNOWN_SUBSCRIPTION)
    );
    let refused = queue.consumer().create(false).build().await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::UNKNOWN_SUBSCRIPTION));
    let created = queue.consumer().max_deliveries(3).build().await.unwrap();
    assert_eq!(created.subscription().setting("max_deliveries"), Some("3"));
}

#[tokio::test]
async fn a_queue_is_purged() {
    let (_broker, client, queue) = jobs(3).await;
    numbers(&queue, 0..30, 30).await;
    let mut consumer = queue
        .consumer()
        .concurrency(6)
        .max_in_flight(6)
        .build()
        .await
        .unwrap();
    let held = next(&mut consumer).await;
    assert_eq!(queue.purge(Start::Earliest).await.unwrap(), 0);
    assert_eq!(queue.purge(Start::Latest).await.unwrap(), 30);
    assert_eq!(backlog(&queue).await, 0);
    assert!(matches!(held.ack().await, Err(Error::LockLost { .. })));
    numbers(&queue, 30..31, 1).await;
    // Those that it had taken are not known to be gone.
    let last = loop {
        let message = next(&mut consumer).await;
        if text(&message) == "30" {
            break message;
        }
        assert!(message.ack().await.is_err());
    };
    last.ack().await.unwrap();
    let refused = queue
        .purge(Start::Offset(deras::Offset::ZERO))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("offset"), "{refused}");
    let refused = client.queue("jobs").subscription("other");
    let refused = refused.purge(Start::Latest).await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::UNKNOWN_SUBSCRIPTION));
}

#[tokio::test]
async fn dead_letters_are_listed_and_given_back() {
    let (_broker, client, queue) = jobs(2).await;
    let other = queue.clone().subscription("other");
    other.create().await.unwrap();
    assert!(queue.dead_letters().list(5).await.unwrap().is_empty());
    assert_eq!(queue.dead_letters().redrive().await.unwrap(), 0);
    // One that keeps none has none, and one that is not there is an error.
    let bare = client.queue("bare");
    let none = bare.consumer().dead_letter(false);
    none.build().await.unwrap().close().await;
    assert!(bare.dead_letters().list(5).await.unwrap().is_empty());
    let missing = client.queue("missing").dead_letters().list(5).await;
    let missing = missing.unwrap_err();
    assert_eq!(missing.code(), Some(ErrorCode::UNKNOWN_STREAM));
    // Why it cannot be made, and not that it is missing.
    let misnamed = client.queue("not a name").create().await.unwrap_err();
    assert_eq!(misnamed.code(), Some(ErrorCode::INVALID_REQUEST));
    let reject = async |queue: &Queue, count: u32| {
        let mut consumer = queue.consumer().build().await.unwrap();
        for _ in 0..count {
            let message = next(&mut consumer).await;
            let why = format!("no {}", text(&message));
            message.reject(why).await.unwrap();
        }
        consumer.close().await;
    };
    for n in 0..5_u32 {
        let message = Message::json(&n)
            .unwrap()
            .key(n.to_string())
            .header("a", "b");
        client.stream("jobs").publish(message).await.unwrap();
    }
    reject(&queue, 5).await;
    reject(&other, 5).await;
    let dead = client.admin();
    timeout(PATIENCE, async {
        while dead.describe_stream("jobs.dlq").await.unwrap().partitions[0]
            .end_offset
            .get()
            < 10
        {
            sleep(5 * MS).await;
        }
    })
    .await
    .unwrap();

    let letters = queue.dead_letters().list(100).await.unwrap();
    assert_eq!(letters.len(), 5);
    let first = &letters[0];
    assert_eq!(
        (first.stream.as_str(), first.subscription.as_str()),
        ("jobs", "jobs")
    );
    assert_eq!((first.deliveries, first.reason.as_str()), (1, "rejected"));
    let value = first.record.json::<u32>().unwrap();
    assert_eq!(first.reason_text, Some(format!("no {value}")));
    assert_eq!(queue.dead_letters().list(2).await.unwrap().len(), 2);

    // Two first, and then the rest.
    assert_eq!(queue.dead_letters().redrive_up_to(2).await.unwrap(), 2);
    assert_eq!(queue.dead_letters().list(100).await.unwrap().len(), 3);
    assert_eq!(queue.dead_letters().redrive().await.unwrap(), 3);
    assert!(queue.dead_letters().list(100).await.unwrap().is_empty());
    assert_eq!(other.dead_letters().list(100).await.unwrap().len(), 5);
    let mut consumer = queue.consumer().build().await.unwrap();
    let mut back = BTreeSet::new();
    for _ in 0..5 {
        let message = next(&mut consumer).await;
        let headers: Vec<_> = message.record().headers().collect();
        assert_eq!(headers, [("a", &b"b"[..])], "as it was published");
        assert_eq!(message.record().key(), Some(text(&message).as_bytes()));
        back.insert(text(&message));
        message.ack().await.unwrap();
    }
    assert_eq!(back.len(), 5);

    other.dead_letters().dismiss().await.unwrap();
    assert!(other.dead_letters().list(100).await.unwrap().is_empty());
    let nobody = queue.subscription("nobody").dead_letters();
    assert!(nobody.list(1).await.unwrap().is_empty());
    let none = client
        .queue("none")
        .dead_letters()
        .list(1)
        .await
        .unwrap_err();
    assert_eq!(none.code(), Some(ErrorCode::UNKNOWN_STREAM));
}

#[tokio::test]
async fn a_consumer_creates_its_queue() {
    let broker = Broker::start().await.unwrap();
    let client = quick(broker.address()).await;
    let queue = client.queue("jobs");
    let refused = queue.consumer().create(false).build().await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::UNKNOWN_STREAM));
    // Two at once, and one of them creates it.
    let build = || queue.consumer().max_deliveries(3).build();
    let (first, second) = tokio::join!(build(), build());
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!(first.subscription().id, second.subscription().id);
    assert_eq!(first.subscription().setting("max_deliveries"), Some("3"));
    let stream = client.admin().describe_stream("jobs").await.unwrap();
    let setting = |s: &&deras::Setting| s.name == "delete_acked";
    assert_eq!(stream.settings.iter().find(setting).unwrap().value, "true");
}

#[tokio::test]
async fn a_client_that_closes_ends_consumers_that_are_starting() {
    let broker = Broker::start().await.unwrap();
    for after in 0..30 {
        let client = quick(broker.address()).await;
        let queue = client.queue("jobs");
        let work = tokio::spawn(async move { queue.consume(|_: u32| async {}).await });
        tokio::time::sleep(Duration::from_micros(after * 100)).await;
        timeout(PATIENCE, client.close()).await.unwrap().unwrap();
        let ended = timeout(PATIENCE, work).await.unwrap().unwrap();
        assert!(matches!(ended, Ok(()) | Err(Error::Closed)), "{ended:?}");
    }
}

/// Room that is on its way from one partition to another when the connection
/// breaks is not lost.
#[tokio::test]
async fn room_survives_connections_that_break() {
    let broker = Broker::start().await.unwrap();
    let steady = quick(broker.address()).await;
    queue_of(&steady, 4).await;
    let queue = short_locks(&steady).await;
    numbers(&queue, 0..300, 300).await;
    let network = Network::new(broker.address()).await;
    let client = quick(network.address()).await;
    let consumer = client.queue("jobs").subscription("short").consumer();
    let consumer = consumer.concurrency(1).max_in_flight(2).lock(100 * MS);
    let consumer = consumer.build().await.unwrap();
    let handle = consumer.stop_handle();
    let work = tokio::spawn(consumer.consume(|_: u32| async {}));
    let left = async || backlog(&queue).await;
    // Where the room is when it gets quiet differs from time to time.
    while let before @ 1.. = left().await {
        for _ in 0..10 {
            sleep(5 * MS).await;
            network.cut();
        }
        let progress = async {
            while before.saturating_sub(left().await) < 20.min(before) {
                sleep(5 * MS).await;
            }
        };
        timeout(PATIENCE, progress).await.unwrap();
    }
    handle.stop();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
}

/// The application may still settle what it has once the consumer stops, and
/// a consumer that cannot have the queue says so at once.
#[tokio::test]
async fn a_consumer_that_stops_waits_for_what_is_out() {
    let (_broker, client, queue) = jobs(1).await;
    let alone = client.admin().create_subscription("jobs", "alone");
    let alone = alone.mode(SubscriptionMode::Exclusive);
    alone.create().await.unwrap();
    numbers(&queue, 0..1, 1).await;
    let alone = queue.clone().subscription("alone");
    let mut consumer = alone.consumer().build().await.unwrap();
    let message = next(&mut consumer).await;
    let refused = timeout(Duration::from_secs(1), alone.consumer().build()).await;
    let refused = refused.expect("it says so at once").unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::SUBSCRIPTION_IN_USE));
    let closing = tokio::spawn(consumer.close());
    sleep(100 * MS).await;
    message.ack().await.unwrap();
    timeout(PATIENCE, closing).await.unwrap().unwrap();
    assert_eq!(backlog(&alone).await, 0);
}

/// A consumer whose connection breaks while it starts tries again.
#[tokio::test]
async fn a_consumer_starts_through_connections_that_break() {
    let broker = Broker::start().await.unwrap();
    let steady = quick(broker.address()).await;
    queue_of(&steady, 4).await;
    let network = Arc::new(Network::new(broker.address()).await);
    let client = quick(network.address()).await;
    let breaking = Arc::clone(&network);
    let breaks = tokio::spawn(async move {
        loop {
            sleep(4 * MS).await;
            breaking.cut();
        }
    });
    for _ in 0..30 {
        let consumer = client.queue("jobs").consumer().build();
        drop(timeout(PATIENCE, consumer).await.unwrap().unwrap());
    }
    breaks.abort();
}

/// What a handler settled itself is not settled again when it returns.
#[tokio::test]
async fn a_message_is_settled_once() {
    let (_broker, _client, queue) = jobs(1).await;
    numbers(&queue, 0..5, 5).await;
    let consumer = queue.consumer().build().await.unwrap();
    let handle = consumer.stop_handle();
    let handler = async |message: QueueMessage| message.ack().await;
    let work = tokio::spawn(consumer.consume(handler));
    let empty = async {
        while backlog(&queue).await > 0 {
            sleep(5 * MS).await;
        }
    };
    timeout(PATIENCE, empty).await.unwrap();
    handle.stop();
    timeout(PATIENCE, work).await.unwrap().unwrap().unwrap();
    let metrics = handle.metrics();
    assert_eq!((metrics.acked, metrics.lost), (5, 0));
}

/// Rejects everything that the queue has, `count` messages.
async fn reject_all(queue: &Queue, count: u32) {
    let mut consumer = queue.consumer().build().await.unwrap();
    for _ in 0..count {
        next(&mut consumer).await.reject("no").await.unwrap();
    }
    consumer.close().await;
}

/// The queue's only partition, once `is` says that it is as it should be.
async fn standing(queue: &Queue, is: impl Fn(&SubscriptionPartition) -> bool) {
    let found = timeout(PATIENCE, async {
        loop {
            let found = queue.describe().await.unwrap().partitions[0];
            if is(&found) {
                return;
            }
            sleep(5 * MS).await;
        }
    });
    let left = found.await;
    let now = queue.describe().await.unwrap();
    assert!(left.is_ok(), "{:?}", now.partitions);
}

#[tokio::test]
async fn a_dead_letter_stream_with_limits_takes_what_it_can() {
    let (_broker, client, queue) = jobs(1).await;
    let limit = client.admin().alter_stream("jobs.dlq");
    limit.setting("max_messages", "3").apply().await.unwrap();
    numbers(&queue, 0..20, 1).await;
    reject_all(&queue, 20).await;
    standing(&queue, |now| now.backlog == 0).await;
    let last = client.admin().describe_stream("jobs.dlq").await.unwrap();
    assert_eq!(last.partitions[0].end_offset.get(), 20, "each got there");
}

#[tokio::test]
async fn one_dead_letter_that_is_refused_is_kept_and_told() {
    let (_broker, client, queue) = jobs(1).await;
    let limit = client.admin().alter_stream("jobs.dlq");
    limit.setting("max_bytes", "10000").apply().await.unwrap();
    let large = "x".repeat(20_000);
    client
        .stream("jobs")
        .publish(Message::new(large))
        .await
        .unwrap();
    numbers(&queue, 0..5, 1).await;
    reject_all(&queue, 6).await;
    standing(&queue, |now| now.dying == 1 && now.refused == 1).await;
    let found = queue.describe().await.unwrap();
    let partition = &found.partitions[0];
    assert_eq!(partition.oldest_offset.get(), 0);
    assert_eq!(
        partition.dead_letter_error,
        Some(ErrorCode::BATCH_TOO_LARGE)
    );
    let shown = serde_json::to_string(partition).unwrap();
    assert!(
        shown.contains(r#""dead_letter_error":"batch_too_large","refused":1,"rests_until":null"#),
        "{shown}"
    );
}

#[tokio::test]
async fn a_queue_rests_when_deliveries_fail() {
    let (_broker, client, queue) = jobs(1).await;
    let change = client.admin().alter_subscription("jobs", "jobs");
    let change = change.setting("pause_at_failures", "50");
    change.apply().await.unwrap();
    numbers(&queue, 0..150, 1).await;
    reject_all(&queue, 100).await;
    standing(&queue, |now| now.rests_until.is_some()).await;
    let mut consumer = queue.consumer().build().await.unwrap();
    quiet(&mut consumer).await;
    // Whoever changes the setting has looked at it.
    let change = client.admin().alter_subscription("jobs", "jobs");
    change.reset("pause_at_failures").apply().await.unwrap();
    next(&mut consumer).await.ack().await.unwrap();
    standing(&queue, |now| now.rests_until.is_none()).await;
}
