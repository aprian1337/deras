// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use deras_proto::Offset;
use deras_proto::api::{Message as _, PingRequest, ProducePartitionResponse, Sequence, Status};
use deras_proto::batch;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::*;
use crate::conn::Conn;

/// A lane without the task that empties it, and the producer's buffer.
fn lane() -> (Lane, Arc<Semaphore>) {
    let lane = idle();
    (lane, Arc::new(Semaphore::new(9)))
}

fn idle() -> Lane {
    Lane {
        index: 7,
        partition: PartitionUid::new(1),
        stream: StreamUid::new(2),
        pile: Mutex::default(),
        changed: Notify::new(),
    }
}

/// Adds a message of ten bytes to `lane`, and says how many batches are
/// full, how many records wait in the one being filled, and whether the
/// task is told.
async fn append((lane, buffer): &(Lane, Arc<Semaphore>), limit: BatchLimit) -> (usize, u32, bool) {
    let reports = Arc::new(Reports {
        on_error: None,
        unseen: Mutex::default(),
        metrics: Metrics::default(),
    });
    let room = Arc::clone(buffer).try_acquire_owned().unwrap();
    let message = Message::new("ten bytes!");
    let headers = Outbound::new("s", &[], &message);
    let _delivery = lane
        .append(&message, headers, 5, room, limit, &reports)
        .unwrap();
    let told = timeout(Duration::ZERO, lane.changed.notified()).await;
    let pile = lock(&lane.pile);
    let filling = pile.open.as_ref();
    let filling = filling.map_or(0, |open| open.builder.record_count());
    (pile.sealed.len(), filling, told.is_ok())
}

#[tokio::test]
async fn a_batch_is_sealed_when_it_is_full() {
    let limit = |bytes, records| BatchLimit { bytes, records };
    let len = |records: usize| {
        let mut builder = BatchBuilder::new();
        let message = Message::new("ten bytes!");
        let record = NewRecord {
            timestamp_ms: 5,
            key: None,
            value: message.value.as_deref(),
        };
        for _ in 0..records {
            builder
                .push(&record, Outbound::new("s", &[], &message))
                .unwrap();
        }
        builder.batch_len()
    };
    // As many records as the bytes hold exactly are one batch.
    let first = lane();
    assert_eq!(append(&first, limit(len(3), 9)).await, (0, 1, true));
    assert_eq!(append(&first, limit(len(3), 9)).await, (0, 2, false));
    assert_eq!(append(&first, limit(len(3), 9)).await, (1, 0, true));
    // A byte less, and the third starts another.
    let second = lane();
    let less = limit(len(3) - 1, 9);
    assert_eq!(append(&second, less).await, (0, 1, true));
    assert_eq!(append(&second, less).await, (0, 2, false));
    assert_eq!(append(&second, less).await, (1, 1, true));
    // So does a batch with as many records as fit in one.
    let third = lane();
    let few = limit(usize::MAX, 2);
    assert_eq!(append(&third, few).await, (0, 1, true));
    assert_eq!(append(&third, few).await, (1, 0, true));
    assert!(format!("{:?}", third.0).contains("index: 7"));
}

const MS: Duration = Duration::from_millis(1);

/// The task of a lane, which the test steps itself, at times it says. The
/// producer sends two batches at a time, 10 ms after their first record,
/// and gives up after 1000 ms.
async fn task() -> (Task, Instant, deras_embedded::Broker) {
    let broker = deras_embedded::Broker::start().await.unwrap();
    broker.stream("orders").await.unwrap();
    let client = crate::Client::connect(&broker.url()).await.unwrap();
    let producer = client
        .stream("orders")
        .producer(crate::Preset::Default)
        .linger(10 * MS)
        .delivery_timeout(1000 * MS)
        .idempotence(false)
        .max_in_flight_batches(2)
        .build()
        .await
        .unwrap();
    let context = Arc::clone(&producer.inner.context);
    let task = Task::new(Arc::new(idle()), "orders".into(), context);
    (task, Instant::now(), broker)
}

fn seal(task: &Task) {
    lock(&task.lane.pile).seal();
}

/// Starts a batch with one record at `since`.
fn publish(task: &Task, since: Instant) -> Delivery {
    let room = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
    let limit = BatchLimit {
        bytes: usize::MAX,
        records: 9,
    };
    let message = Message::new("x");
    let headers = Outbound::new("orders", &[], &message);
    let reports = &task.context.reports;
    let delivery = task
        .lane
        .append(&message, headers, 5, room, limit, reports)
        .unwrap();
    lock(&task.lane.pile).open.as_mut().unwrap().since = since;
    delivery
}

fn failed(task: &Task) -> u64 {
    task.context.reports.metrics.snapshot(0).records_failed
}

#[tokio::test]
async fn the_task_wakes_when_there_is_something_to_do() {
    let (mut task, now, _broker) = task().await;
    let wake = |task: &Task| task.next_wake(&lock(&task.lane.pile));
    assert_eq!(wake(&task), None);
    let mut deliveries = vec![publish(&task, now)];
    assert_eq!(wake(&task), Some(now + 10 * MS), "it lingers");
    task.fill(now + 9 * MS);
    assert!(task.window.is_empty());
    task.fill(now + 10 * MS);
    assert_eq!(wake(&task), Some(now + 1000 * MS), "it was not confirmed");
    // A full one does not linger, and there is room for one more.
    for _ in 0..2 {
        deliveries.push(publish(&task, now - 50 * MS));
        seal(&task);
        task.fill(now - 50 * MS);
    }
    assert!(!task.window.has_room());
    deliveries.push(publish(&task, now - 60 * MS));
    let late = Some(now + 950 * MS);
    assert_eq!(wake(&task), late, "what has no room can be too late");
    task.not_before = Some(now + 70 * MS);
    assert_eq!(wake(&task), Some(now + 70 * MS), "it backs off");
    task.work = Some(Box::pin(std::future::pending()));
    assert_eq!(wake(&task), late, "work is under way");
}

#[tokio::test]
async fn a_batch_is_given_up_when_its_time_is_over() {
    let (mut task, now, _broker) = task().await;
    let mut deliveries = Vec::new();
    for since in [now, now + 50 * MS, now + 100 * MS] {
        deliveries.push(publish(&task, since));
        seal(&task);
        task.fill(now);
    }
    for (at, given_up) in [
        (999, 0),
        (1000, 1),
        (1049, 1),
        (1050, 2),
        (1099, 2),
        (1100, 3),
    ] {
        task.expire(now + at * MS);
        assert_eq!(failed(&task), given_up, "after {at} ms");
    }
    for delivery in deliveries {
        let error = delivery.await.unwrap_err();
        assert!(matches!(error, Error::DeliveryTimeout { .. }), "{error}");
    }
}

#[tokio::test]
async fn an_answer_that_is_late_is_not_waited_for() {
    let (mut task, now, _broker) = task().await;
    let address = task.context.cluster.settings.servers[0].clone();
    let conn = Conn::open(&address, &task.context.cluster.settings).await;
    let conn = conn.unwrap();
    let mut deliveries = Vec::new();
    for deadline in [now + 5000 * MS, now + 30 * MS] {
        deliveries.push(publish(&task, now));
        seal(&task);
        task.fill(now);
        let id = task.window.send_next().unwrap().0;
        let ping = PingRequest::new(1);
        task.answers.push(Awaited {
            id,
            generation: 0,
            answer: conn.send(&ping, Bytes::new(), 5000 * MS).await.unwrap(),
            deadline,
        });
    }
    let left = |task: &Task| (task.answers.len(), failed(task));
    task.expire(now + 29 * MS);
    assert_eq!(left(&task), (2, 0));
    // It may have been written, so it is not sent again.
    task.expire(now + 30 * MS);
    assert_eq!(left(&task), (1, 1));
    // The other batch is given up, and its answer with it.
    task.expire(now + 1000 * MS);
    assert_eq!(left(&task), (0, 2));
}

#[tokio::test]
async fn work_starts_when_there_is_some_and_its_wait_is_over() {
    let (mut task, now, _broker) = task().await;
    task.start_work(now);
    assert!(task.work.is_none(), "nothing to send");
    let _delivery = publish(&task, now);
    seal(&task);
    task.fill(now);
    task.not_before = Some(now + 30 * MS);
    task.start_work(now + 29 * MS);
    assert!(task.work.is_none() && task.not_before.is_some());
    task.start_work(now + 30 * MS);
    assert!(task.work.take().is_some() && task.not_before.is_none());
    let retries = |task: &Task| task.context.reports.metrics.snapshot(0).retries;
    assert_eq!(retries(&task), 0);
    let id = task.window.iter().next().unwrap().0;
    assert!(task.window.refuse(id, Refused::Retry).is_some());

    // The client sends only so many again.
    let later = Instant::now() + 60_000 * MS;
    let budget = &task.context.cluster.budget;
    while budget.spend().is_ok() {}
    task.start_work(later);
    assert!(task.work.is_none() && task.not_before > Some(later));
    assert_eq!(retries(&task), 0);
    task.context.cluster.budget.earn();
    task.not_before = None;
    task.start_work(now + 30 * MS);
    assert!(task.work.is_some());
    assert_eq!(retries(&task), 1);
    assert_eq!(task.window.get_mut(id).unwrap().attempts, 2);

    // An identity is asked for as soon as a batch is started.
    task.work = None;
    task.window = Window::new(2, true);
    task.start_work(now);
    assert!(task.work.is_none());
    let _delivery = publish(&task, now);
    task.start_work(now);
    assert!(task.work.take().is_some());
    seal(&task);
    task.fill(now);
    task.start_work(now);
    assert!(task.work.is_some(), "in the window it counts too");
}

#[tokio::test]
async fn batches_that_fail_together_wait_once() {
    let (mut task, _, _broker) = task().await;
    let least = Some(3_600_000 * MS);
    task.back_off(least);
    let wait = task.not_before;
    assert!(wait.is_some());
    task.back_off(least);
    assert_eq!(task.not_before, wait);
    let over = Instant::now();
    task.not_before = Some(over);
    task.back_off(least);
    assert!(task.not_before.unwrap() > over, "that one is over");
}

/// An identity no batch was numbered with may be the one the producer's
/// partitions share, unless there is one already.
#[tokio::test]
async fn an_identity_that_could_not_be_had_is_asked_for_again() {
    let (mut task, now, _broker) = task().await;
    let gone = || Done::Identity(Err(Error::Closed));
    let lost = || {
        Done::Identity(Err(Error::ConnectionLost {
            address: "n".into(),
            reason: "gone".into(),
        }))
    };
    let _delivery = publish(&task, now);
    task.finish(lost());
    assert!(task.fresh && task.not_before.is_some());
    seal(&task);
    task.fill(now);
    task.finish(lost());
    assert!(!task.fresh, "a batch was numbered with another");
    let _delivery = publish(&task, now);
    task.finish(gone());
    assert_eq!(failed(&task), 2, "that cannot get better");
    assert!(task.window.is_empty());

    let identity = new_identity(&task.context.cluster).await.unwrap();
    task.context.identity.set(identity).unwrap();
    task.finish(lost());
    assert!(!task.fresh, "the shared one is there");
}

/// Without its number the server would write a batch that is sent again
/// twice.
#[tokio::test]
async fn a_batch_carries_the_number_it_is_sent_with() {
    let (mut task, now, _broker) = task().await;
    task.window = Window::new(2, true);
    let mut identity = new_identity(&task.context.cluster).await.unwrap();
    task.finish(Done::Identity(Ok(identity)));
    let _delivery = publish(&task, now);
    seal(&task);
    task.fill(now);
    let id = task.window.iter().next().unwrap().0;
    let number = |task: &mut Task| {
        let bytes = &task.window.get_mut(id).unwrap().bytes;
        batch::producer_of(bytes).unwrap()
    };
    for _ in 0..2 {
        for _ in 0..2 {
            task.start_work(now);
            assert!(task.work.take().is_some());
            let batch = number(&mut task).unwrap();
            assert_eq!((batch.producer, batch.first), (identity, Sequence::ZERO));
            assert!(task.window.refuse(id, Refused::Retry).is_some());
        }
        assert!(task.window.refuse(id, Refused::UnknownProducer).is_some());
        identity = new_identity(&task.context.cluster).await.unwrap();
        task.finish(Done::Identity(Ok(identity)));
    }
}

#[tokio::test]
async fn a_batch_refused_for_the_one_before_it_does_not_wait() {
    let (mut task, now, _broker) = task().await;
    for _ in 0..2 {
        drop(publish(&task, now));
        seal(&task);
    }
    task.fill(now);
    let [first, second] = [(); 2].map(|()| task.window.send_next().unwrap().0);
    let refused = |code| Failure::refused(Refusal::new(code, None, None));
    task.failed(second, 0, refused(ErrorCode::OUT_OF_ORDER_SEQUENCE));
    assert_eq!(task.not_before, None);
    task.failed(first, 0, refused(ErrorCode::STORAGE_FULL));
    assert!(task.not_before.is_some());
    assert_eq!(failed(&task), 0);
}

/// What a refusal says about the next attempt.
#[tokio::test]
async fn a_failure_says_what_to_do_next() {
    let refused = |code| Failure::refused(Refusal::new(code, None, Some(7)));
    for (code, next, ambiguous, stale) in [
        (ErrorCode::OUT_OF_ORDER_SEQUENCE, Refused::Gap, false, false),
        (
            ErrorCode::UNKNOWN_PRODUCER,
            Refused::UnknownProducer,
            false,
            false,
        ),
        (ErrorCode::DEADLINE_EXCEEDED, Refused::Retry, true, false),
        (ErrorCode::NOT_LEADER, Refused::Retry, false, true),
        (ErrorCode::STORAGE_FULL, Refused::Retry, false, false),
        (ErrorCode::FRAME_TOO_LARGE, Refused::Never, false, false),
        (ErrorCode::new(999), Refused::Never, false, false),
    ] {
        let failure = refused(code);
        assert_eq!(failure.refused, next, "{code}");
        assert_eq!(
            (failure.ambiguous, failure.stale),
            (ambiguous, stale),
            "{code}"
        );
        assert_eq!(failure.after, Some(7 * MS));
    }
    let gone = Failure::no_answer(Error::Closed);
    assert_eq!((gone.refused, gone.ambiguous), (Refused::Retry, true));
    let wrong = Failure::no_answer(Error::InvalidMessage("x".into()));
    assert_eq!(wrong.refused, Refused::Never);

    let (mut task, now, _broker) = task().await;
    let throttled = |task: &Task| task.context.reports.metrics.snapshot(0).throttled;
    let plain = |code| Failure::refused(Refusal::new(code, None, None));
    for (failure, count, stale) in [
        (plain(ErrorCode::STORAGE_FULL), 1, 0),
        (refused(ErrorCode::NOT_LEADER), 2, 5),
        (plain(ErrorCode::STORAGE_ERROR), 2, 5),
        // Without sequences, one that may have been written is not sent
        // again.
        (plain(ErrorCode::DEADLINE_EXCEEDED), 2, 5),
    ] {
        if task.window.is_empty() {
            drop(publish(&task, now));
            seal(&task);
            task.fill(now);
        }
        let id = task.window.send_next().unwrap().0;
        task.failed(id, 5, failure);
        assert_eq!((throttled(&task), task.stale), (count, stale));
    }
    assert!(task.window.is_empty());
    assert_eq!(failed(&task), 1);
}

#[test]
fn the_answer_to_a_produce_is_read() {
    let answer = |code, message, time| {
        let partitions = [ProducePartitionResponse::new(
            PartitionUid::new(1),
            code,
            message,
            Offset::new(40),
            time,
            Offset::ZERO,
        )];
        let mut meta = Vec::new();
        ProduceResponse::new(Status::OK, List::new(&partitions)).encode(&mut meta);
        stored(&meta).unwrap()
    };
    for (time, append_time_ms) in [(-1, None), (0, Some(0)), (9, Some(9))] {
        let stored = Stored {
            base_offset: Some(Offset::new(40)),
            append_time_ms,
        };
        assert_eq!(answer(ErrorCode::NONE, None, time).unwrap(), stored);
    }
    let refusal = answer(ErrorCode::STORAGE_FULL, Some("full"), -1).unwrap_err();
    assert_eq!(refusal.0.code, ErrorCode::STORAGE_FULL);
    let mut meta = Vec::new();
    ProduceResponse::new(Status::OK, List::new(&[])).encode(&mut meta);
    assert!(stored(&meta).unwrap_err().contains("names no partition"));
}

#[test]
fn a_batch_begins_with_a_little_more_than_others_had() {
    assert_eq!(room_for(1000, 4096), 1250);
    assert_eq!(room_for(4000, 4096), 4096);
}

#[test]
fn records_that_come_at_a_rate_share_a_batch() {
    let start = Instant::now();
    let at = |micros| start + Duration::from_micros(micros);
    let none = Duration::ZERO;
    assert_eq!(
        leaves(at(100), none, None),
        at(100),
        "nothing is on its way"
    );
    assert_eq!(leaves(at(100), none, Some(start)), at(1000));
    assert_eq!(leaves(at(499), none, Some(start)), at(1000));
    assert_eq!(leaves(at(500), none, Some(start)), at(500), "it is alone");
    let linger = Duration::from_millis(5);
    assert_eq!(leaves(at(100), linger, Some(start)), at(5100));
}
