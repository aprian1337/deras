// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Handlers of many messages at a time, against a real server of the same
//! commit.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use deras::{
    AckMode, Client, Error, FromMessage, IntoOutcomes, Message, Outcome, Outcomes, Preset, Queue,
    QueueConsumerBuilder, QueueMessage, QueueMetrics, Retry, Start, StopHandle, SubscriptionMode,
};
use deras_embedded::Broker;
use support::{Network, eventually, quick, try_quick};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const PATIENCE: Duration = Duration::from_secs(20);
const MS: Duration = Duration::from_millis(1);

/// A broker with the queue `jobs` of this many partitions, whose failed
/// messages come again after 5 ms, and a client.
async fn jobs(partitions: u32, mode: SubscriptionMode) -> (Broker, Client, Queue) {
    let broker = Broker::start().await.unwrap();
    let client = quick(broker.address()).await;
    let admin = client.admin();
    let stream = admin.create_stream("jobs").partitions(partitions);
    stream.create().await.unwrap();
    admin
        .create_subscription("jobs", "jobs")
        .mode(mode)
        .retry(&Retry::schedule([5 * MS]))
        .create()
        .await
        .unwrap();
    let queue = client.queue("jobs");
    (broker, client, queue)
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

async fn backlog(queue: &Queue) -> u64 {
    queue.describe().await.unwrap().backlog()
}

/// A consumer at work.
struct Worker {
    handle: StopHandle,
    work: JoinHandle<Result<(), Error>>,
}

impl Worker {
    async fn start<T, F, Fut>(builder: QueueConsumerBuilder, handler: F) -> Self
    where
        T: FromMessage + Send + 'static,
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcomes> + Send + 'static,
    {
        let consumer = builder.build().await.unwrap();
        Self {
            handle: consumer.stop_handle(),
            work: tokio::spawn(consumer.consume_batch(handler)),
        }
    }

    fn metrics(&self) -> QueueMetrics {
        self.handle.metrics()
    }

    async fn stop(self) -> QueueMetrics {
        self.handle.stop();
        timeout(PATIENCE, self.work)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.handle.metrics()
    }
}

/// The batches that handlers got.
type Log = Arc<Mutex<Vec<Vec<u32>>>>;

fn text(message: &QueueMessage) -> u32 {
    std::str::from_utf8(message.value())
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn messages_gather_behind_the_work_that_is_under_way() {
    let (_broker, _client, queue) = jobs(3, SubscriptionMode::Shared).await;
    let (log, gate) = (Log::default(), Arc::new(Semaphore::new(0)));
    let handler = {
        let (log, gate) = (Arc::clone(&log), Arc::clone(&gate));
        move |batch: Vec<u32>| {
            log.lock().unwrap().push(batch);
            let gate = Arc::clone(&gate);
            async move { gate.acquire().await.unwrap().forget() }
        }
    };
    let builder = queue.consumer().batch(40).concurrency(2);
    let worker = Worker::start(builder.batch_wait(60 * 60_000 * MS), handler).await;
    numbers(&queue, 0..1, 1).await;
    let batches = || log.lock().unwrap().iter().map(Vec::len).collect::<Vec<_>>();
    eventually("the first one does not wait", || batches() == [1]).await;
    numbers(&queue, 1..40, 9).await;
    eventually("they come", || worker.metrics().received == 40).await;
    sleep(50 * MS).await;
    assert_eq!(batches(), [1], "a free handler waits for a full batch");
    numbers(&queue, 40..141, 9).await;
    eventually("there is one", || batches() == [1, 40]).await;
    gate.add_permits(1);
    eventually("as many as it may have", || batches() == [1, 40, 40]).await;
    gate.add_permits(1000);
    eventually("the rest", || worker.metrics().acked == 141).await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.nacked, metrics.searched), (0, 0), "{metrics:?}");
    assert_eq!(metrics.batches, batches().len() as u64);
    let all: BTreeSet<_> = log.lock().unwrap().iter().flatten().copied().collect();
    assert_eq!(all.len(), 141);
    assert_eq!(backlog(&queue).await, 0);
}

#[tokio::test]
async fn a_free_handler_waits_for_a_moment_only() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    let gate = Arc::new(Semaphore::new(0));
    let handler = {
        let gate = Arc::clone(&gate);
        move |_: Vec<u32>| {
            let gate = Arc::clone(&gate);
            async move { gate.acquire().await.unwrap().forget() }
        }
    };
    let builder = queue.consumer().batch(1000).batch_wait(5 * MS);
    let worker = Worker::start(builder, handler).await;
    numbers(&queue, 0..1, 1).await;
    eventually("one is at work", || worker.metrics().running == 1).await;
    numbers(&queue, 1..3, 1).await;
    eventually("another one begins", || worker.metrics().running == 2).await;
    gate.add_permits(1000);
    worker.stop().await;
}

#[tokio::test]
async fn a_handler_says_what_became_of_each() {
    let (_broker, client, queue) = jobs(2, SubscriptionMode::Shared).await;
    numbers(&queue, 0..100, 10).await;
    let seen = Arc::new(Mutex::new(BTreeMap::<u32, u32>::new()));
    let handler = {
        let seen = Arc::clone(&seen);
        move |batch: Vec<QueueMessage>| {
            let mut outcomes = Outcomes::default();
            for (place, message) in batch.iter().enumerate() {
                let n = text(message);
                *seen.lock().unwrap().entry(n).or_default() += 1;
                match (n % 10, message.attempt()) {
                    (3, _) => outcomes.set(place, Outcome::Reject("no such row".into())),
                    (5, 1) => outcomes.set(place, Outcome::NackAfter(MS)),
                    _ => {}
                }
            }
            async move { Ok::<_, Error>(outcomes) }
        }
    };
    let worker = Worker::start(queue.consumer().batch(30), handler).await;
    eventually("all are settled", || {
        let metrics = worker.metrics();
        metrics.acked + metrics.rejected == 100
    })
    .await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.rejected, metrics.nacked), (10, 10), "{metrics:?}");
    assert_eq!(metrics.searched, 0);
    for (n, times) in &*seen.lock().unwrap() {
        assert_eq!(*times, 1 + u32::from(n % 10 == 5), "{n}");
    }
    let dead = client.stream("jobs.dlq").consumer().start(Start::Earliest);
    let dead = support::take(&mut dead.build().await.unwrap(), 10).await;
    assert!(dead.iter().all(|record| record.value().ends_with(b"3")));
}

#[tokio::test]
async fn one_word_can_be_for_all_of_them() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    numbers(&queue, 0..30, 1).await;
    let handler = |batch: Vec<QueueMessage>| async move {
        // It knows that no message did it.
        match batch[0].attempt() {
            1 => Outcome::Nack,
            _ => Outcome::Ack,
        }
    };
    let worker = Worker::start(queue.consumer().batch(30), handler).await;
    eventually("all are acked", || worker.metrics().acked == 30).await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.nacked, metrics.searched), (30, 0), "{metrics:?}");
}

/// A table whose insert is done or not, and refuses some numbers.
#[derive(Clone, Default)]
struct Table {
    rows: Arc<Mutex<BTreeMap<u32, u32>>>,
    calls: Log,
    is_down: Arc<AtomicBool>,
}

impl Table {
    fn insert(&self, batch: &[u32], is_bad: impl Fn(u32) -> bool) -> Result<(), &'static str> {
        self.calls.lock().unwrap().push(batch.to_vec());
        if self.is_down.load(Ordering::Relaxed) {
            return Err("no connection");
        }
        if batch.iter().any(|&n| is_bad(n)) {
            return Err("a value is out of range");
        }
        let mut rows = self.rows.lock().unwrap();
        for &n in batch {
            *rows.entry(n).or_default() += 1;
        }
        Ok(())
    }
}

#[tokio::test]
async fn one_bad_message_costs_the_others_nothing() {
    let (_broker, client, queue) = jobs(4, SubscriptionMode::Shared).await;
    let table = Table::default();
    numbers(&queue, 0..1000, 1000).await;
    let handler = {
        let table = table.clone();
        move |batch: Vec<u32>| {
            let done = table.insert(&batch, |n| n == 77 || n == 500);
            assert!(batch != [500], "a crash");
            async move { done }
        }
    };
    let worker = Worker::start(queue.consumer().batch(250).concurrency(1), handler).await;
    let dead = client.stream("jobs.dlq").consumer().start(Start::Earliest);
    let mut dead = dead.build().await.unwrap();
    let dead: BTreeSet<_> = support::take(&mut dead, 2)
        .await
        .iter()
        .map(|record| record.value().to_vec())
        .collect();
    assert_eq!(dead, BTreeSet::from([b"77".to_vec(), b"500".to_vec()]));
    let metrics = worker.stop().await;
    assert_eq!(metrics.acked, 998, "{metrics:?}");
    let rows = table.rows.lock().unwrap();
    assert_eq!(rows.len(), 998);
    assert!(rows.values().all(|&times| times == 1), "done once");
    assert!(metrics.searched > 0, "{metrics:?}");
}

#[tokio::test]
async fn while_nothing_works_there_are_few_tries() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    let table = Table::default();
    table.is_down.store(true, Ordering::Relaxed);
    let retry = Retry::schedule([Duration::from_millis(500)]);
    let slow = queue.subscription("slow");
    let builder = slow.consumer().retry(&retry).batch(200).concurrency(1);
    let handler = {
        let table = table.clone();
        move |batch: Vec<u32>| {
            let done = table.insert(&batch, |_| false);
            async move { done }
        }
    };
    let worker = Worker::start(builder, handler).await;
    numbers(&slow, 0..1, 1).await;
    eventually("it is tried", || worker.metrics().nacked == 1).await;
    assert_eq!(worker.metrics().searched, 0, "it can only be that one");
    numbers(&slow, 1..201, 1).await;
    eventually("all failed", || worker.metrics().nacked >= 201).await;
    let calls: Vec<_> = table.calls.lock().unwrap().iter().map(Vec::len).collect();
    assert!(calls.len() <= 20, "{calls:?}");
    table.is_down.store(false, Ordering::Relaxed);
    eventually("they come again", || worker.metrics().acked == 201).await;
    worker.stop().await;
    assert_eq!(table.rows.lock().unwrap().len(), 201);
}

#[tokio::test]
async fn nobody_is_given_up_because_of_another_one() {
    let (_broker, client, queue) = jobs(1, SubscriptionMode::Shared).await;
    let few = queue.clone().subscription("few");
    let table = Table::default();
    let handler = {
        let table = table.clone();
        move |batch: Vec<u32>| {
            // Whoever is with a bad one fails, and so do half of the others.
            let odd = batch.len() > 1 && batch.iter().any(|n| n % 2 == 1);
            let done = table.insert(&batch, |n| odd || n == 4);
            async move { done }
        }
    };
    let builder = few.consumer().max_deliveries(2).batch(50);
    let worker = Worker::start(builder.retry(&Retry::schedule([MS])), handler).await;
    numbers(&queue, 0..50, 1).await;
    eventually("all the others are done", || worker.metrics().acked == 49).await;
    let dead = client.stream("jobs.dlq").consumer().start(Start::Earliest);
    let mut dead = dead.build().await.unwrap();
    assert_eq!(support::take(&mut dead, 1).await[0].value(), b"4");
    worker.stop().await;
}

async fn in_order(mode: SubscriptionMode, keys: u32) {
    let (_broker, _client, queue) = jobs(2, mode).await;
    numbers(&queue, 0..600, keys).await;
    let table = Table::default();
    let tries = Arc::new(Mutex::new(BTreeMap::<u32, u32>::new()));
    let (order, busy) = (Log::default(), Arc::new(Mutex::new(BTreeSet::new())));
    let handler = {
        let (table, order) = (table.clone(), Arc::clone(&order));
        move |batch: Vec<u32>| {
            let of: BTreeSet<_> = batch.iter().map(|n| n % keys).collect();
            {
                let mut busy = busy.lock().unwrap();
                assert!(busy.is_disjoint(&of), "two handlers have a key");
                busy.extend(&of);
            }
            // Each of these fails by itself twice.
            let done = table.insert(&batch, |n| {
                let mut tries = tries.lock().unwrap();
                let count = tries.entry(n).or_default();
                *count += u32::from(batch.len() == 1);
                n % 41 == 0 && *count <= 2
            });
            if done.is_ok() {
                order.lock().unwrap().push(batch);
            }
            let busy = Arc::clone(&busy);
            async move {
                sleep(MS).await;
                busy.lock().unwrap().retain(|key| !of.contains(key));
                done
            }
        }
    };
    let worker = Worker::start(queue.consumer().batch(64).concurrency(4), handler).await;
    eventually("all are acked", || worker.metrics().acked == 600).await;
    worker.stop().await;
    let order = order.lock().unwrap();
    for key in 0..keys {
        let done: Vec<_> = order
            .iter()
            .flatten()
            .filter(|&n| n % keys == key)
            .collect();
        assert!(done.is_sorted(), "{key}: {done:?}");
    }
    assert!(table.rows.lock().unwrap().values().all(|&times| times == 1));
}

#[tokio::test]
async fn messages_of_a_key_stay_in_order() {
    in_order(SubscriptionMode::KeyShared, 20).await;
}

#[tokio::test]
async fn messages_of_a_partition_stay_in_order() {
    // With one key, they are all on one.
    in_order(SubscriptionMode::Failover, 1).await;
}

#[tokio::test]
async fn what_the_handler_cannot_take_is_kept_apart() {
    let (_broker, client, queue) = jobs(1, SubscriptionMode::Shared).await;
    for text in ["1", "two", "3"] {
        queue.publish(Message::new(text)).await.unwrap();
    }
    let log = Log::default();
    let handler = {
        let log = Arc::clone(&log);
        move |batch: Vec<u32>| {
            log.lock().unwrap().push(batch.clone());
            async move {
                // It is the second one of those that it has.
                let mut outcomes = Outcomes::default();
                if let Some(at) = batch.iter().position(|&n| n == 3) {
                    outcomes.set(at, Outcome::Reject("three".into()));
                }
                outcomes
            }
        }
    };
    let worker = Worker::start(queue.consumer().batch(10), handler).await;
    let dead = client.stream("jobs.dlq").consumer().start(Start::Earliest);
    let mut dead = dead.build().await.unwrap();
    let dead: BTreeSet<_> = support::take(&mut dead, 2)
        .await
        .iter()
        .map(|record| record.value().to_vec())
        .collect();
    assert_eq!(dead, BTreeSet::from([b"two".to_vec(), b"3".to_vec()]));
    let metrics = worker.stop().await;
    assert_eq!((metrics.acked, metrics.undecodable), (1, 1), "{metrics:?}");
    let seen: Vec<_> = log.lock().unwrap().concat();
    assert_eq!(seen, [1, 3]);
}

#[tokio::test]
async fn a_word_on_a_message_it_did_not_have_counts_for_none() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    numbers(&queue, 0..2, 1).await;
    let handler = |batch: Vec<QueueMessage>| async move {
        let mut outcomes = Outcomes::default();
        if batch.iter().all(|message| message.attempt() == 1) {
            outcomes.set(batch.len(), Outcome::Release);
        }
        outcomes
    };
    let worker = Worker::start(queue.consumer().batch(10), handler).await;
    eventually("both are acked", || worker.metrics().acked == 2).await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.nacked, metrics.released), (2, 0), "{metrics:?}");
    assert!(metrics.searched <= 1, "once for a batch: {metrics:?}");
}

#[tokio::test]
async fn a_handler_can_settle_messages_by_itself() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    numbers(&queue, 0..10, 1).await;
    // What it settled before it failed stays that way, and it does not get
    // that again.
    let seen = Log::default();
    let handler = {
        let seen = Arc::clone(&seen);
        move |batch: Vec<QueueMessage>| {
            seen.lock().unwrap().push(batch.iter().map(text).collect());
            async move {
                let again = batch[0].attempt() > 1;
                for message in batch {
                    if again || text(&message).is_multiple_of(2) {
                        message.ack().await.unwrap();
                    }
                }
                if again {
                    Ok(())
                } else {
                    Err("the odd ones are left")
                }
            }
        }
    };
    let worker = Worker::start(queue.consumer().batch(10), handler).await;
    eventually("all are acked", || worker.metrics().acked == 10).await;
    assert_eq!(worker.stop().await.nacked, 5);
    let seen = seen.lock().unwrap().concat();
    let even = seen.iter().filter(|n| n.is_multiple_of(2));
    assert_eq!(even.count(), 5, "{seen:?}");

    // Nothing is settled for it if it asks for that.
    numbers(&queue, 0..10, 1).await;
    let handler = |batch: Vec<QueueMessage>| async move {
        for message in batch {
            if text(&message) < 9 || message.attempt() > 1 {
                message.ack().await.unwrap();
            }
        }
        Err::<(), _>("that says nothing")
    };
    let builder = queue.consumer().batch(10).ack(AckMode::Manual);
    let worker = Worker::start(builder, handler).await;
    eventually("all are acked", || worker.metrics().acked == 10).await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.nacked, metrics.searched), (1, 0), "{metrics:?}");

    // That holds for messages that others settle later, unless it panics.
    numbers(&queue, 0..10, 1).await;
    let handler = |batch: Vec<QueueMessage>| {
        let first = batch[0].attempt() == 1;
        tokio::spawn(async move {
            sleep(50 * MS).await;
            for message in batch {
                let _ = message.ack().await;
            }
        });
        async move {
            assert!(!first, "a crash");
            Err::<(), _>("that says nothing")
        }
    };
    let builder = queue.consumer().batch(10).ack(AckMode::Manual);
    let worker = Worker::start(builder, handler).await;
    eventually("all are acked", || worker.metrics().acked == 10).await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.nacked, metrics.searched), (10, 0), "{metrics:?}");

    let consumer = queue.consumer().batch(10).ack(AckMode::Manual);
    let refused = consumer.consume_batch(|_: Vec<u32>| async {}).await;
    assert!(refused.unwrap_err().to_string().contains("queue.ack"));
}

#[tokio::test]
async fn a_consumer_has_to_say_how_large_batches_are() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    let refused = queue.consumer().consume_batch(|_: Vec<u32>| async {}).await;
    let error = refused.unwrap_err().to_string();
    assert!(
        error.contains("`queue.batch_messages` is not set"),
        "{error}"
    );
}

#[tokio::test]
async fn a_consumer_that_stops_finishes_its_batches_and_gives_back_the_rest() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    numbers(&queue, 0..30, 1).await;
    let gate = Arc::new(Semaphore::new(0));
    let handler = {
        let gate = Arc::clone(&gate);
        move |batch: Vec<u32>| {
            let gate = Arc::clone(&gate);
            async move {
                gate.acquire().await.unwrap().forget();
                // The search for it goes on while the consumer stops.
                if batch.contains(&3) {
                    Err("three")
                } else {
                    Ok(())
                }
            }
        }
    };
    let builder = || queue.consumer().batch(10).concurrency(1);
    let worker = Worker::start(builder(), handler.clone()).await;
    eventually("one is at work", || worker.metrics().in_flight == 20).await;
    worker.handle.stop();
    gate.add_permits(1000);
    let metrics = worker.stop().await;
    assert_eq!((metrics.acked, metrics.nacked), (9, 1), "{metrics:?}");
    assert_eq!(metrics.in_flight, 0);

    // One that takes too long is ended.
    gate.forget_permits(1000);
    let ended = builder().shutdown_grace(50 * MS);
    let worker = Worker::start(ended, handler).await;
    eventually("one is at work", || worker.metrics().running == 1).await;
    let metrics = worker.stop().await;
    assert_eq!((metrics.acked, metrics.running), (0, 0), "{metrics:?}");
    assert!(metrics.nacked > 0, "{metrics:?}");
    assert_eq!(backlog(&queue).await, 21);
}

#[tokio::test]
async fn what_a_handler_had_no_time_for_comes_again_at_once() {
    let (_broker, _client, queue) = jobs(1, SubscriptionMode::Shared).await;
    let slow = queue.subscription("slow");
    let builder = || {
        let builder = slow.consumer().batch(10).shutdown_grace(MS);
        builder.retry(&Retry::schedule([Duration::from_mins(60)]))
    };
    let worker = Worker::start(builder(), |_: Vec<u32>| std::future::pending::<()>()).await;
    numbers(&slow, 0..1, 1).await;
    eventually("it is at work", || worker.metrics().running == 1).await;
    assert_eq!(worker.stop().await.nacked, 1);
    let worker = Worker::start(builder(), |_: Vec<u32>| async {}).await;
    eventually("another one has it", || worker.metrics().acked == 1).await;
    worker.stop().await;
}

#[tokio::test]
async fn nothing_is_lost_through_an_unreliable_network() {
    let (broker, steady, queue) = jobs(2, SubscriptionMode::Shared).await;
    // What a broken connection swallowed comes again once its lock is over.
    let admin = steady.admin();
    let short = admin.create_subscription("jobs", "short");
    let short = short.setting("lock_min_ms", "50");
    short.retry(&Retry::schedule([MS])).create().await.unwrap();
    let queue = queue.subscription("short");
    numbers(&queue, 0..2000, 500).await;
    let network = Network::unreliable(broker.address(), 20_000).await;
    let client = loop {
        if let Ok(client) = try_quick(network.address()).await {
            break client;
        }
    };
    let done = Arc::new(Mutex::new(BTreeMap::<u32, u32>::new()));
    let handler = {
        let done = Arc::clone(&done);
        move |batch: Vec<u32>| {
            let done = Arc::clone(&done);
            async move {
                sleep(MS).await;
                match fastrand::u8(..20) {
                    0 => panic!("a crash"),
                    1 | 2 => return Err("an error"),
                    _ => {}
                }
                let mut done = done.lock().unwrap();
                for n in batch {
                    *done.entry(n).or_default() += 1;
                }
                Ok(())
            }
        }
    };
    let through = client.queue("jobs").subscription("short");
    let builder = through.consumer().batch(50).concurrency(4);
    let builder = builder.lock(Duration::from_millis(500));
    let worker = Worker::start(builder, handler).await;
    let all = async {
        while backlog(&queue).await > 0 {
            sleep(20 * MS).await;
        }
    };
    timeout(3 * PATIENCE, all).await.unwrap();
    let metrics = worker.stop().await;
    let done = done.lock().unwrap();
    assert_eq!(done.len(), 2000, "{metrics:?}");
    assert!(
        metrics.searched > 0 && metrics.reattached > 0,
        "{metrics:?}"
    );
    let repeated: u32 = done.values().map(|&count| count - 1).sum();
    assert!(repeated <= 50, "{repeated} repeated; {metrics:?}");
}
