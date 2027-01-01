// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::path::Path;
use std::slice;
use std::sync::Arc;
use std::time::Duration;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, Instant, OpenMode};
use deras_meta::{Explicit, StreamSettings, TimestampType};
use deras_proto::api::{Acks, Position};
use deras_proto::batch::{self, Decoded, Limits};
use deras_proto::error::ErrorCode;
use deras_proto::subject::Pattern;
use deras_proto::{Offset, PartitionUid, StreamUid};
use deras_storage::{LogConfig, Partition, PartitionConfig, TailCache};

use super::*;
use crate::engine::sample::{self, From};

mod keep;

const P: PartitionUid = PartitionUid::new(0x88);
const WALL: i64 = 1_700_000_000_000;

fn stream(settings: StreamSettings) -> Arc<StreamView> {
    Arc::new(StreamView {
        uid: StreamUid::new(1),
        name: "orders".into(),
        epoch: 1,
        subjects: vec![Pattern::new("orders.>").unwrap()],
        explicit: Explicit::default(),
        settings,
        limits: Arc::default(),
        partitions: Vec::new(),
        subscriptions: Vec::new(),
        dead_letters: Vec::new(),
    })
}

fn at(ms: u64) -> Instant {
    Instant::from_nanos(ms * 1_000_000)
}

/// A shard serving partition `P` of an `orders.>` stream on a fresh disk.
fn shard_with(
    config: DataConfig,
    settings: StreamSettings,
    log: LogConfig,
) -> Partitions<MemFs, u32> {
    shard_on(&MemFs::new(), config, settings, log)
}

/// The same, on `fs`.
fn shard_on(
    fs: &MemFs,
    config: DataConfig,
    settings: StreamSettings,
    log: LogConfig,
) -> Partitions<MemFs, u32> {
    let mut shard = Partitions::new(fs.clone(), config).unwrap();
    open_another(&mut shard, fs, (P, "p"), stream(settings), log);
    shard
}

/// Has `shard` serve one more partition, new and in a directory of its own.
fn open_another(
    shard: &mut Partitions<MemFs, u32>,
    fs: &MemFs,
    (uid, dir): (PartitionUid, &str),
    stream: Arc<StreamView>,
    log: LogConfig,
) {
    let dir = Path::new(dir);
    block_on(async {
        fs.create_dir(dir).await.unwrap();
        let mut cache = TailCache::new(0);
        let partition = Partition::create(
            fs.clone(),
            dir,
            uid,
            PartitionConfig::new(log, ProducerConfig::DEFAULT),
            WALL,
            &mut cache,
        )
        .await
        .unwrap();
        partition.close(at(0), &mut cache).await.unwrap();
        let open = OpenPartition {
            uid,
            dir: dir.into(),
            log,
            stream,
            offsets: Arc::new(Offsets::new()),
        };
        shard.open(open, WALL, at(0)).await.unwrap();
    });
}

fn shard(config: DataConfig, settings: StreamSettings) -> Partitions<MemFs, u32> {
    shard_with(config, settings, LogConfig::DEFAULT)
}

fn default_shard() -> Partitions<MemFs, u32> {
    shard(DataConfig::small(), StreamSettings::default())
}

fn produce(batches: &[Vec<u8>]) -> DataOp {
    DataOp::Produce(ProduceOp {
        claim: Claim::none(),
        partition: P,
        acks: Acks::Quorum,
        batches: batches.concat(),
        count: u32::try_from(batches.len()).unwrap(),
        expect: None,
    })
}

fn read(position: Position) -> DataOp {
    DataOp::Read(ReadOp {
        partition: P,
        position,
        max_bytes: 1 << 20,
        filter: None,
        out: Vec::new(),
    })
}

fn watch(offset: u64, until: u64, id: u64) -> DataOp {
    DataOp::Watch {
        partition: P,
        offset: Offset::new(offset),
        until: at(until),
        id,
    }
}

fn orders(n: usize) -> Vec<u8> {
    let subjects = vec!["orders.eu.created"; n];
    sample::batch(P, &subjects, b"value", WALL, None).unwrap()
}

fn step(shard: &mut Partitions<MemFs, u32>, ms: u64) -> Vec<(u32, Done)> {
    block_on(shard.step(at(ms), WALL + i64::try_from(ms).unwrap()));
    shard.take_done().collect()
}

fn produced(done: &Done) -> &ProduceDone {
    let Done::Produced(done) = done else {
        panic!("expected a produce answer, got {done:?}");
    };
    done
}

fn code(done: &Done) -> Option<ErrorCode> {
    produced(done).failure.as_ref().map(|f| f.code)
}

fn read_done(done: &Done) -> &ReadDone {
    let Done::Read(done) = done else {
        panic!("expected a read answer, got {done:?}");
    };
    done
}

#[test]
fn produces_in_one_step_share_one_commit_and_are_answered_with_their_offsets() {
    let mut shard = default_shard();
    shard.submit(produce(&[orders(2)]), 1).unwrap();
    shard.submit(produce(&[orders(3), orders(1)]), 2).unwrap();
    assert!(shard.has_work(at(0)));
    let before = shard.served[&P].partition.log().stats();
    let done = step(&mut shard, 1);
    let after = shard.served[&P].partition.log().stats();
    assert_eq!(after.fsyncs - before.fsyncs, 1, "one sync answers both");
    assert_eq!(done.len(), 2);
    assert_eq!(done[0].0, 1);
    assert_eq!(produced(&done[0].1).base_offset, Offset::new(0));
    assert_eq!(produced(&done[1].1).base_offset, Offset::new(2));
    assert!(produced(&done[1].1).failure.is_none());
    assert_eq!(produced(&done[1].1).log_append_time, -1);
    assert_eq!(shard.committed(P), Some(Offset::new(6)));
    let offsets = &shard.served[&P].offsets;
    assert_eq!(
        (offsets.start(), offsets.end()),
        (Offset::ZERO, Offset::new(6))
    );
    assert!(!shard.has_work(at(1)));
    assert_eq!(shard.len(), 1);
    assert!(shard.serves(P));
}

/// More partitions than are committed side by side.
#[test]
fn a_step_commits_every_partition_it_wrote_to() {
    let fs = MemFs::new();
    let log = small_log();
    let settings = StreamSettings::default();
    let mut shard = shard_on(&fs, DataConfig::small(), settings, log);
    let mut uids = vec![P];
    for n in 1..40 {
        let uid = PartitionUid::new(P.get() + n);
        let dir = format!("p{n}");
        open_another(&mut shard, &fs, (uid, &dir), stream(settings), log);
        uids.push(uid);
    }
    for (reply, uid) in (0..).zip(&uids) {
        let batch = sample::batch(*uid, &["orders.eu.created"], b"value", WALL, None).unwrap();
        let DataOp::Produce(op) = produce(&[batch]) else {
            unreachable!()
        };
        let op = ProduceOp {
            partition: *uid,
            ..op
        };
        shard.submit(DataOp::Produce(op), reply).unwrap();
    }
    let done = step(&mut shard, 1);
    assert_eq!(done.len(), uids.len(), "each is answered in the same step");
    assert!(done.iter().all(|(_, d)| produced(d).failure.is_none()));
    for uid in uids {
        assert_eq!(shard.committed(uid), Some(Offset::new(1)));
    }
}

#[test]
fn a_read_returns_committed_batches_from_each_position() {
    let mut shard = default_shard();
    shard.submit(produce(&[orders(2), orders(2)]), 1).unwrap();
    step(&mut shard, 1);
    for (position, next, count) in [
        (Position::Earliest, Offset::new(4), 2),
        (Position::Offset(Offset::new(2)), Offset::new(4), 1),
        (Position::Latest, Offset::new(4), 0),
        (Position::Timestamp(WALL), Offset::new(4), 2),
        (Position::Timestamp(WALL + 1), Offset::new(4), 0),
    ] {
        shard.submit(read(position), 9).unwrap();
        let done = step(&mut shard, 2);
        let answer = read_done(&done[0].1);
        assert!(
            answer.failure.is_none(),
            "{position:?}: {:?}",
            answer.failure
        );
        assert_eq!(answer.batch_count, count, "{position:?}");
        assert_eq!(answer.next_offset, next, "{position:?}");
        assert_eq!(answer.high_watermark, Offset::new(4));
        let mut rest = &answer.data[..];
        for _ in 0..count {
            let Ok(Decoded::Batch(_, len)) = batch::decode(rest, P, &Limits::DEFAULT) else {
                panic!("a stored batch decodes");
            };
            rest = &rest[len..];
        }
        assert!(rest.is_empty(), "the data holds whole batches only");
    }
    shard
        .submit(read(Position::Offset(Offset::new(9))), 9)
        .unwrap();
    let done = step(&mut shard, 3);
    let answer = read_done(&done[0].1);
    assert_eq!(
        answer.failure.as_ref().map(|f| f.code),
        Some(ErrorCode::OFFSET_OUT_OF_RANGE)
    );
    assert_eq!(answer.high_watermark, Offset::new(4));
}

fn without_subject() -> Vec<u8> {
    let mut out = Vec::new();
    let info = batch::BatchInfo {
        base_offset: Offset::ZERO,
        term: deras_proto::Term::ZERO,
        prev_link: batch::Link::new(0),
        partition_uid: P,
        attributes: batch::Attributes::default(),
        last_offset_delta: 0,
        base_timestamp: WALL,
        max_timestamp: WALL,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };
    let record = batch::Record {
        attributes: 0,
        timestamp_delta: 0,
        offset_delta: 0,
        key: None,
        value: Some(b"v"),
        headers: &[],
    };
    batch::BatchEncoder::new()
        .encode(&info, &[record], &mut out)
        .unwrap();
    out
}

#[test]
fn a_batch_the_stream_cannot_take_is_refused_and_nothing_is_written() {
    let mut shard = default_shard();
    let other = sample::batch(P, &["audit.login"], b"v", WALL, None).unwrap();
    let mut damaged = orders(1);
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    let wrong = sample::batch(PartitionUid::new(7), &["orders.x"], b"v", WALL, None).unwrap();
    let cases = [
        (vec![orders(1), other], ErrorCode::SUBJECT_NOT_CAPTURED),
        (vec![without_subject()], ErrorCode::INVALID_BATCH),
        (vec![damaged], ErrorCode::CORRUPT_BATCH),
        (vec![wrong], ErrorCode::INVALID_BATCH),
        (vec![orders(1)[..50].to_vec()], ErrorCode::INVALID_BATCH),
        (vec![], ErrorCode::INVALID_REQUEST),
    ];
    for (batches, expected) in cases {
        shard.submit(produce(&batches), 1).unwrap();
        let done = step(&mut shard, 1);
        assert_eq!(code(&done[0].1), Some(expected), "{expected}");
    }
    // A count that does not match the data.
    let DataOp::Produce(mut op) = produce(&[orders(1)]) else {
        unreachable!()
    };
    op.count = 2;
    shard.submit(DataOp::Produce(op), 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(code(&done[0].1), Some(ErrorCode::INVALID_REQUEST));
    assert_eq!(
        shard.committed(P),
        Some(Offset::ZERO),
        "nothing was appended"
    );
}

#[test]
fn a_batch_over_the_streams_limit_is_too_large() {
    let mut settings = StreamSettings::default();
    settings.max_message_bytes = core::num::NonZeroU32::new(200).unwrap();
    let mut shard = shard(DataConfig::small(), settings);
    shard.submit(produce(&[orders(20)]), 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(code(&done[0].1), Some(ErrorCode::BATCH_TOO_LARGE));
}

#[test]
fn a_retried_batch_is_answered_with_its_first_offsets() {
    let mut shard = default_shard();
    let from = From {
        id: 5,
        epoch: 0,
        sequence: 0,
    };
    let first = sample::batch(P, &["orders.a", "orders.b"], b"v", WALL, Some(from)).unwrap();
    // The retry arrives in the same step as the first send.
    shard.submit(produce(&[orders(1)]), 0).unwrap();
    shard
        .submit(produce(core::slice::from_ref(&first)), 1)
        .unwrap();
    shard
        .submit(produce(core::slice::from_ref(&first)), 2)
        .unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(done.len(), 3);
    assert_eq!(produced(&done[1].1).base_offset, Offset::new(1));
    assert_eq!(
        produced(&done[2].1).base_offset,
        Offset::new(1),
        "the retry"
    );
    assert_eq!(shard.committed(P), Some(Offset::new(3)), "written once");
    // Much later, a retry is answered at once.
    shard.submit(produce(&[first]), 3).unwrap();
    let done = step(&mut shard, 2);
    assert_eq!(produced(&done[0].1).base_offset, Offset::new(1));
    // A gap in the sequence is refused.
    let gap = From {
        sequence: 7,
        ..from
    };
    let gap = sample::batch(P, &["orders.c"], b"v", WALL, Some(gap)).unwrap();
    shard.submit(produce(&[gap]), 4).unwrap();
    let done = step(&mut shard, 3);
    assert_eq!(code(&done[0].1), Some(ErrorCode::OUT_OF_ORDER_SEQUENCE));
}

#[test]
fn log_append_time_stamps_each_batch_with_the_nodes_time() {
    let mut settings = StreamSettings::default();
    settings.timestamp_type = TimestampType::Append;
    let mut shard = shard(DataConfig::small(), settings);
    shard.submit(produce(&[orders(2)]), 1).unwrap();
    let done = step(&mut shard, 7);
    assert_eq!(produced(&done[0].1).log_append_time, WALL + 7);
    shard.submit(read(Position::Earliest), 2).unwrap();
    let done = step(&mut shard, 8);
    let data = &read_done(&done[0].1).data;
    let Ok(Decoded::Batch(view, _)) = batch::decode(data, P, &Limits::DEFAULT) else {
        panic!("the stamped batch still decodes");
    };
    assert!(view.attributes().is_log_append_time());
    assert_eq!(view.max_timestamp(), WALL + 7);
}

#[test]
fn a_watch_fires_when_data_comes_and_expires_when_none_does() {
    let mut shard = default_shard();
    shard.submit(watch(0, 500, 1), 10).unwrap();
    shard.submit(watch(5, 200, 2), 11).unwrap();
    shard.submit(watch(5, 300, 3), 12).unwrap();
    assert!(step(&mut shard, 1).is_empty(), "nothing to say yet");
    assert_eq!(shard.next_deadline(), Some(at(200)));
    shard
        .submit(
            DataOp::Unwatch {
                partition: P,
                id: 3,
            },
            0,
        )
        .unwrap();
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    let done = step(&mut shard, 2);
    assert!(done.contains(&(10, Done::Watched { fired: true })));
    // A cancelled watch answers at once, as if it timed out.
    assert!(done.contains(&(12, Done::Watched { fired: false })));
    assert!(!done.iter().any(|(r, _)| *r == 11));
    assert!(!shard.has_work(at(199)));
    assert!(shard.has_work(at(200)));
    let done = step(&mut shard, 200);
    assert_eq!(done, [(11, Done::Watched { fired: false })]);
    // The cancelled watch answered once only.
    assert!(
        step(&mut shard, 400).is_empty(),
        "the cancelled watch is quiet"
    );
    assert_eq!(shard.next_request_deadline(), None);
    // A watch on data that is already there answers at once.
    shard.submit(watch(0, 900, 4), 13).unwrap();
    assert_eq!(step(&mut shard, 401), [(13, Done::Watched { fired: true })]);
}

#[test]
fn a_full_partition_answers_new_watches_at_once() {
    let config = DataConfig {
        max_watches: 1,
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    shard.submit(watch(0, 500, 1), 1).unwrap();
    shard.submit(watch(0, 500, 2), 2).unwrap();
    assert_eq!(step(&mut shard, 1), [(2, Done::Watched { fired: false })]);
}

fn subscribe(id: u64, position: Position, records: u32, bytes: u64) -> DataOp {
    DataOp::Subscribe(SubscribeOp {
        partition: P,
        id: SubscriptionId(id),
        position,
        filter: None,
        records,
        bytes,
        group: None,
    })
}

#[test]
fn a_subscription_is_pushed_to_while_its_credits_last() {
    let mut shard = default_shard();
    shard.submit(produce(&[orders(2), orders(2)]), 1).unwrap();
    step(&mut shard, 1);
    let id = SubscriptionId(1);
    shard
        .submit(subscribe(1, Position::Earliest, 1, 1 << 20), 7)
        .unwrap();
    let done = step(&mut shard, 2);
    assert_eq!(done[0], (7, Done::Subscribed(Ok(Offset::ZERO))));
    let Done::Pushed(push) = &done[1].1 else {
        panic!("a push follows");
    };
    assert_eq!(
        push.batch_count, 1,
        "a push holds what the record credit covers, and always one whole batch"
    );
    assert_eq!(push.high_watermark, Offset::new(4));
    assert_eq!(push.partition, P);
    assert_eq!(done.len(), 2, "no credit is left");
    assert!(step(&mut shard, 3).is_empty(), "the record credit is spent");
    shard
        .submit(
            DataOp::Credit {
                partition: P,
                id,
                records: 100,
                bytes: 1 << 20,
            },
            0,
        )
        .unwrap();
    let done = step(&mut shard, 4);
    assert!(
        matches!(&done[..], [(7, Done::Pushed(push))] if push.batch_count == 1),
        "the second batch, once credited: {done:?}"
    );
    assert!(step(&mut shard, 4).is_empty(), "nothing new to push");
    // New data is pushed as it commits.
    shard.submit(produce(&[orders(1)]), 2).unwrap();
    let done = step(&mut shard, 5);
    assert!(
        done.iter()
            .any(|(r, d)| *r == 7 && matches!(d, Done::Pushed(_)))
    );
    shard
        .submit(DataOp::Unsubscribe { partition: P, id }, 0)
        .unwrap();
    shard.submit(produce(&[orders(1)]), 3).unwrap();
    let done = step(&mut shard, 6);
    assert!(!done.iter().any(|(r, _)| *r == 7), "nothing after the end");
}

#[test]
fn credits_in_bytes_hold_back_pushes() {
    let mut shard = default_shard();
    shard.submit(produce(&[orders(1), orders(1)]), 1).unwrap();
    step(&mut shard, 1);
    // Room for less than one batch: one batch still goes, then none.
    shard
        .submit(subscribe(1, Position::Earliest, 100, 10), 7)
        .unwrap();
    let done = step(&mut shard, 2);
    let Done::Pushed(push) = &done[1].1 else {
        panic!("a push follows");
    };
    assert_eq!(push.batch_count, 1, "a batch is never split");
    assert!(step(&mut shard, 3).is_empty(), "the byte credit is spent");
}

#[test]
fn a_subscription_outside_the_log_is_refused() {
    let mut shard = default_shard();
    shard
        .submit(subscribe(1, Position::Offset(Offset::new(3)), 1, 1), 7)
        .unwrap();
    let done = step(&mut shard, 1);
    let Done::Subscribed(Err(failure)) = &done[0].1 else {
        panic!("refused");
    };
    assert_eq!(failure.code, ErrorCode::OFFSET_OUT_OF_RANGE);
}

#[test]
fn a_filtered_read_keeps_only_matching_records() {
    let mut shard = default_shard();
    let mixed = sample::batch(P, &["orders.eu.a", "orders.us.b"], b"v", WALL, None).unwrap();
    let us = sample::batch(P, &["orders.us.c"], b"v", WALL, None).unwrap();
    shard.submit(produce(&[mixed, us, orders(1)]), 1).unwrap();
    step(&mut shard, 1);
    let filter = Arc::new(deras_core::subject::SubjectFilter::parse("orders.eu.>").unwrap());
    shard
        .submit(
            DataOp::Read(ReadOp {
                partition: P,
                position: Position::Earliest,
                max_bytes: 1 << 20,
                filter: Some(filter),
                out: Vec::new(),
            }),
            1,
        )
        .unwrap();
    let done = step(&mut shard, 2);
    let answer = read_done(&done[0].1);
    assert_eq!(answer.batch_count, 2, "the us batch is skipped");
    assert_eq!(records_in(&answer.data), 2);
    assert_eq!(answer.next_offset, Offset::new(4));
}

#[test]
fn a_full_queue_refuses_new_work_but_never_what_ends_work() {
    let config = DataConfig {
        max_jobs: 1,
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    shard.submit(read(Position::Earliest), 1).unwrap();
    assert!(shard.submit(read(Position::Earliest), 2).is_err());
    shard
        .submit(
            DataOp::Unsubscribe {
                partition: P,
                id: SubscriptionId(9),
            },
            3,
        )
        .unwrap();
    let busy = busy();
    assert_eq!(busy.code, ErrorCode::SERVER_BUSY);
    assert!(busy.retry_after_ms.is_some());
}

#[test]
fn a_partition_with_too_many_waiting_produces_refuses_more() {
    let config = DataConfig {
        max_pending: 0,
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(code(&done[0].1), Some(ErrorCode::SERVER_BUSY));
}

#[test]
fn closing_a_partition_answers_everything_waiting_on_it() {
    let mut shard = default_shard();
    shard.submit(watch(0, 1000, 1), 1).unwrap();
    shard
        .submit(subscribe(1, Position::Latest, 10, 1000), 2)
        .unwrap();
    step(&mut shard, 1);
    let failure = Failure::new(ErrorCode::UNKNOWN_PARTITION, "deleted");
    assert!(block_on(shard.close(P, &failure, at(2))));
    let done: Vec<_> = shard.take_done().collect();
    assert!(done.contains(&(1, Done::Watched { fired: true })));
    assert!(done.contains(&(2, Done::Ended(failure.clone()))));
    assert!(!block_on(shard.close(P, &failure, at(3))));
    assert!(!shard.serves(P));
    assert!(shard.is_empty());
    assert_eq!(shard.committed(P), None);
    shard.submit(produce(&[orders(1)]), 3).unwrap();
    shard.submit(read(Position::Earliest), 4).unwrap();
    shard
        .submit(subscribe(2, Position::Earliest, 1, 1), 5)
        .unwrap();
    shard.submit(watch(0, 9, 3), 6).unwrap();
    let done = step(&mut shard, 4);
    assert_eq!(code(&done[0].1), Some(ErrorCode::UNKNOWN_PARTITION));
    assert_eq!(
        read_done(&done[1].1).failure.as_ref().map(|f| f.code),
        Some(ErrorCode::UNKNOWN_PARTITION)
    );
    assert!(
        matches!(&done[2].1, Done::Subscribed(Err(f)) if f.code == ErrorCode::UNKNOWN_PARTITION)
    );
    assert_eq!(done[3], (6, Done::Watched { fired: true }));
}

#[test]
fn an_interval_policy_syncs_when_due_without_new_work() {
    let mut log = LogConfig::DEFAULT;
    log.fsync = deras_storage::FsyncPolicy::Interval {
        interval_ms: core::num::NonZeroU32::new(50).unwrap(),
    };
    let mut shard = shard_with(DataConfig::small(), StreamSettings::default(), log);
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(done.len(), 1, "answered once the file system has it");
    let due = shard.next_deadline().expect("a sync is due");
    assert!(due > at(1) && due <= at(1).saturating_add(Duration::from_millis(50)));
    assert!(shard.has_work(due));
    let fsyncs = shard.served[&P].partition.log().stats().fsyncs;
    step(&mut shard, 60);
    assert_eq!(shard.served[&P].partition.log().stats().fsyncs, fsyncs + 1);
    assert_eq!(shard.next_request_deadline(), None);
}

#[test]
fn records_are_counted_from_each_batch_body() {
    let data = [orders(3), orders(2)].concat();
    assert_eq!(records_in(&data), 5);
    assert_eq!(records_in(&[]), 0);
    assert_eq!(records_in(&data[..20]), 0, "a cut batch counts nothing");
}

#[test]
fn a_produce_answer_hands_its_buffer_back() {
    let mut shard = default_shard();
    let batch = orders(1);
    let mut op = produce(core::slice::from_ref(&batch));
    let DataOp::Produce(produce) = &mut op else {
        unreachable!("produce builds a produce");
    };
    let at = produce.batches.as_ptr();
    shard.submit(op, 1).unwrap();
    let done = step(&mut shard, 1);
    let produced = produced(&done[0].1);
    assert!(produced.batches.is_empty(), "the buffer comes back empty");
    assert_eq!(produced.batches.as_ptr(), at, "the same allocation");
    assert!(produced.batches.capacity() >= batch.len());
}

#[test]
fn the_defaults_are_as_documented() {
    let d = DataConfig::DEFAULT;
    assert_eq!(d.max_push_bytes, 1 << 20);
    assert_eq!(d.memory_bytes() >> 20, 303);
    assert_eq!(d.tail_cache_bytes, 64 << 20);
    let small = DataConfig::small();
    assert_eq!(small.tail_cache_bytes, 64 << 10);
    assert_eq!(small.segment_cache.capacity_bytes, 1 << 20);
    assert_eq!(small.max_jobs, d.max_jobs);
}

#[test]
fn the_shard_counts_the_partitions_it_serves() {
    let shard = default_shard();
    assert_eq!(shard.len(), 1);
    assert!(!shard.is_empty());
    let empty = Partitions::<MemFs, u32>::new(MemFs::new(), DataConfig::small()).unwrap();
    assert!(empty.is_empty());
    assert_eq!(empty.len(), 0);
}

fn from(sequence: i32) -> From {
    From {
        id: 5,
        epoch: 0,
        sequence,
    }
}

#[test]
fn retries_waiting_for_a_commit_count_against_the_limit() {
    let config = DataConfig {
        max_pending: 2,
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    let first = sample::batch(P, &["orders.a"], b"v", WALL, Some(from(0))).unwrap();
    shard
        .submit(produce(core::slice::from_ref(&first)), 1)
        .unwrap();
    shard.submit(produce(&[first]), 2).unwrap();
    shard.submit(produce(&[orders(1)]), 3).unwrap();
    let done = step(&mut shard, 1);
    let codes: Vec<_> = done.iter().map(|(r, d)| (*r, code(d))).collect();
    assert_eq!(
        codes,
        [(3, Some(ErrorCode::SERVER_BUSY)), (1, None), (2, None)],
        "the first send and its retry fill the two places"
    );
}

#[test]
fn a_retry_of_a_write_not_yet_committed_waits_for_its_commit() {
    let fs = MemFs::new();
    let mut shard = shard_on(
        &fs,
        DataConfig::small(),
        StreamSettings::default(),
        LogConfig::DEFAULT,
    );
    let first = sample::batch(P, &["orders.a"], b"v", WALL, Some(from(0))).unwrap();
    shard
        .submit(produce(core::slice::from_ref(&first)), 1)
        .unwrap();
    shard.submit(produce(&[first]), 2).unwrap();
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    let done = step(&mut shard, 1);
    assert_eq!(done.len(), 2);
    for (_, answer) in &done {
        assert_eq!(code(answer), Some(ErrorCode::STORAGE_ERROR), "{done:?}");
    }
    // Rule 7: the partition serves nothing more.
    shard.submit(produce(&[orders(1)]), 3).unwrap();
    let done = step(&mut shard, 2);
    assert_eq!(code(&done[0].1), Some(ErrorCode::STORAGE_ERROR));
}

#[test]
fn produces_are_answered_in_offset_order() {
    let mut shard = default_shard();
    for reply in 1..=5 {
        shard.submit(produce(&[orders(1)]), reply).unwrap();
    }
    let done = step(&mut shard, 1);
    let order: Vec<(u32, Offset)> = done
        .iter()
        .map(|(r, d)| (*r, produced(d).base_offset))
        .collect();
    assert_eq!(
        order,
        (1..=5)
            .map(|r| (r, Offset::new(u64::from(r) - 1)))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_read_or_subscription_past_the_end_is_out_of_range_and_one_inside_is_not() {
    let mut shard = default_shard();
    shard.submit(produce(&[orders(3)]), 1).unwrap();
    step(&mut shard, 1);
    shard
        .submit(read(Position::Offset(Offset::new(9))), 2)
        .unwrap();
    let done = step(&mut shard, 2);
    assert_eq!(
        read_done(&done[0].1).failure.as_ref().map(|f| f.code),
        Some(ErrorCode::OFFSET_OUT_OF_RANGE)
    );
    shard
        .submit(
            subscribe(1, Position::Offset(Offset::new(1)), 10, 1 << 20),
            3,
        )
        .unwrap();
    let done = step(&mut shard, 3);
    assert_eq!(done[0], (3, Done::Subscribed(Ok(Offset::new(1)))));
}

#[test]
fn a_step_without_work_for_a_partition_does_not_sync_it() {
    let mut shard = default_shard();
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    step(&mut shard, 1);
    let fsyncs = shard.served[&P].partition.log().stats().fsyncs;
    shard.submit(read(Position::Earliest), 2).unwrap();
    step(&mut shard, 2);
    assert_eq!(shard.served[&P].partition.log().stats().fsyncs, fsyncs);
    assert!(!shard.served[&P].wants_commit(at(2)));
}

#[test]
fn a_sync_with_nothing_new_wakes_no_watch_at_the_end() {
    let mut log = LogConfig::DEFAULT;
    log.fsync = deras_storage::FsyncPolicy::Interval {
        interval_ms: core::num::NonZeroU32::new(50).unwrap(),
    };
    let mut shard = shard_with(DataConfig::small(), StreamSettings::default(), log);
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    step(&mut shard, 1);
    shard.submit(watch(1, 1000, 1), 2).unwrap();
    assert!(step(&mut shard, 10).is_empty(), "waiting at the end");
    // The sync falls due with nothing appended since.
    assert!(step(&mut shard, 60).is_empty(), "no new record, no wake");
    shard.submit(produce(&[orders(1)]), 3).unwrap();
    let done = step(&mut shard, 70);
    assert!(
        done.contains(&(2, Done::Watched { fired: true })),
        "{done:?}"
    );
}

#[test]
fn a_push_stops_at_the_byte_credit_and_a_subscriber_out_of_credit_gets_none() {
    let mut shard = default_shard();
    let one = orders(1);
    let len = u64::try_from(one.len()).unwrap();
    shard
        .submit(
            produce(&[one.clone(), one.clone(), one.clone(), one.clone()]),
            1,
        )
        .unwrap();
    step(&mut shard, 1);
    // Exactly one batch's worth of bytes, and one and a half.
    shard
        .submit(subscribe(1, Position::Earliest, 100, len), 7)
        .unwrap();
    shard
        .submit(subscribe(2, Position::Earliest, 100, len + len / 2), 8)
        .unwrap();
    let mut pushed = [0_u32; 2];
    for ms in 2..8 {
        for (reply, done) in step(&mut shard, ms) {
            if let Done::Pushed(push) = done {
                pushed[usize::try_from(reply - 7).unwrap()] += push.batch_count;
            }
        }
    }
    assert_eq!(
        pushed,
        [1, 2],
        "a push goes past no byte credit but by one batch"
    );
    // A new record wakes the pushes; neither subscriber has credit left.
    shard.submit(produce(&[one]), 2).unwrap();
    let done = step(&mut shard, 9);
    assert!(
        !done.iter().any(|(_, d)| matches!(d, Done::Pushed(_))),
        "{done:?}"
    );
}

#[test]
fn a_backlog_is_pushed_two_pushes_at_a_time() {
    let one = sample::batch(P, &["orders.eu"], &[b'v'; 15_000], WALL, None).unwrap();
    let config = DataConfig {
        max_push_bytes: u32::try_from(one.len()).unwrap(),
        tail_cache_bytes: 1 << 20,
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    shard.submit(produce(&vec![one; 5]), 1).unwrap();
    step(&mut shard, 1);
    shard
        .submit(subscribe(1, Position::Earliest, 100, 1 << 20), 7)
        .unwrap();
    // Two wait to be sent at most, so that no reader keeps the shard busy;
    // they are sent before the next step.
    for (ms, expected) in [(2, 2), (3, 2), (4, 1)] {
        let done = step(&mut shard, ms);
        assert_eq!(push_sizes(&done).len(), expected, "in step {ms}");
        drop(done);
        assert_eq!(shard.has_work(at(ms)), ms < 4, "after step {ms}");
    }
}

#[test]
fn a_watch_expires_at_its_own_time_whatever_its_id() {
    let mut shard = default_shard();
    // An earlier watch keeps the cancelled one's expiry queued.
    shard.submit(watch(0, 50, 9), 3).unwrap();
    shard.submit(watch(0, 100, 1), 1).unwrap();
    shard
        .submit(
            DataOp::Unwatch {
                partition: P,
                id: 1,
            },
            0,
        )
        .unwrap();
    // The same id waits again, until later.
    shard.submit(watch(0, 200, 1), 2).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(
        done,
        [(1, Done::Watched { fired: false })],
        "the unwatched one"
    );
    assert_eq!(
        step(&mut shard, 100),
        [(3, Done::Watched { fired: false })],
        "the second waits on"
    );
    assert_eq!(step(&mut shard, 200), [(2, Done::Watched { fired: false })]);
}

#[test]
fn the_next_deadline_names_a_watch_still_waiting() {
    let mut shard = default_shard();
    shard.submit(watch(0, 300, 1), 1).unwrap();
    shard.submit(watch(0, 400, 2), 2).unwrap();
    // Waits past the record about to come, with the first one's id.
    shard.submit(watch(5, 500, 1), 3).unwrap();
    step(&mut shard, 1);
    shard.submit(produce(&[orders(1)]), 4).unwrap();
    let done = step(&mut shard, 2);
    assert!(done.contains(&(1, Done::Watched { fired: true })));
    assert!(done.contains(&(2, Done::Watched { fired: true })));
    assert_eq!(shard.next_deadline(), Some(at(500)));
}

#[test]
fn a_failed_produce_reports_no_append_time() {
    let mut shard = default_shard();
    shard
        .submit(
            DataOp::Produce(ProduceOp {
                claim: Claim::none(),
                partition: PartitionUid::new(404),
                acks: Acks::Quorum,
                batches: orders(1),
                count: 1,
                expect: None,
            }),
            1,
        )
        .unwrap();
    let done = step(&mut shard, 1);
    let answer = produced(&done[0].1);
    assert_eq!(
        answer.failure.as_ref().map(|f| f.code),
        Some(ErrorCode::UNKNOWN_PARTITION)
    );
    assert_eq!(answer.log_append_time, -1);
}

#[test]
fn a_batch_with_queue_fields_is_taken_when_its_flag_says_so() {
    let mut shard = default_shard();
    let at = batch::reserved::timestamp_value(WALL + 60_000);
    let headers = [
        batch::Header {
            key: batch::reserved::SUBJECT,
            value: Some(b"orders.eu.created"),
        },
        batch::Header {
            key: batch::reserved::DELIVER_AT,
            value: Some(&at),
        },
    ];
    let records = [batch::Record {
        attributes: 0,
        timestamp_delta: 0,
        offset_delta: 0,
        key: None,
        value: Some(b"v"),
        headers: &headers,
    }];
    let info = batch::BatchInfo {
        base_offset: Offset::ZERO,
        term: deras_proto::Term::ZERO,
        prev_link: batch::Link::new(0),
        partition_uid: P,
        attributes: batch::Attributes::default(),
        last_offset_delta: 0,
        base_timestamp: WALL,
        max_timestamp: WALL,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };
    let mut wire = Vec::new();
    batch::BatchEncoder::new()
        .encode(&info, &records, &mut wire)
        .unwrap();
    shard.submit(produce(&[wire]), 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(code(&done[0].1), None, "{done:?}");
}

/// A log small enough that a disk of a few kilobytes fills.
fn small_log() -> LogConfig {
    let mut log = LogConfig::DEFAULT;
    log.segment.index_interval_bytes = 300;
    log.segment.block_bytes = 512;
    log.segment.write_buffer_bytes = 1024;
    log.segment.preallocate_bytes = 2048;
    log.segment.max_segment_bytes = 8 * 1024;
    log.segment.limits.max_batch_len = 4096;
    log
}

/// The value of the first record of the batch at `offset`.
fn value_at(shard: &mut Partitions<MemFs, u32>, offset: Offset) -> Vec<u8> {
    shard.submit(read(Position::Offset(offset)), 99).unwrap();
    let done = settle(shard, 1_000);
    let data = &read_done(&done[0].1).data;
    let Ok(Decoded::Batch(view, _)) = batch::decode(data, P, &Limits::DEFAULT) else {
        panic!("no batch at {offset}");
    };
    assert_eq!(view.base_offset(), offset);
    let mut scratch = Vec::new();
    let mut records = view.records(&mut scratch, &Limits::DEFAULT).unwrap();
    records.next().unwrap().unwrap().value.unwrap().to_vec()
}

#[test]
fn a_full_disk_fails_only_the_produces_it_discarded() {
    let mut discards = 0;
    // No reserve: the file system's own refusals are what this checks.
    let mut config = DataConfig::small();
    config.space.reserve_percent = 0;
    for extra in (0..6_000).step_by(97) {
        let fs = MemFs::new();
        let mut shard = shard_on(&fs, config, StreamSettings::default(), small_log());
        fs.set_capacity(Some(fs.used_bytes() + extra));
        // Each produce that succeeded, with the value it wrote.
        let mut written: Vec<(Offset, Vec<u8>)> = Vec::new();
        let mut full = false;
        let mut round = 0_u32;
        while round < 40 && !full {
            round += 1;
            let producer = From {
                id: i64::from(round) + 10,
                epoch: 0,
                sequence: 0,
            };
            let mine = format!("idempotent {round}").into_bytes();
            let plain = format!("plain {round}").into_bytes();
            let sent =
                sample::batch(P, &["orders.a", "orders.b"], &mine, WALL, Some(producer)).unwrap();
            let other = sample::batch(P, &["orders.c"], &plain, WALL, None).unwrap();
            shard
                .submit(produce(core::slice::from_ref(&sent)), 1)
                .unwrap();
            shard.submit(produce(&[sent]), 2).unwrap();
            // Enough in one step, now and then, to fill the write buffer
            // before the commit.
            let plains = 1 + round % 25;
            for _ in 0..plains {
                shard
                    .submit(produce(core::slice::from_ref(&other)), 3)
                    .unwrap();
            }
            let done = step(&mut shard, u64::from(round));
            assert_eq!(
                done.len(),
                2 + plains as usize,
                "every produce is answered: {done:?}"
            );
            for (reply, answer) in &done {
                let answer = produced(answer);
                match &answer.failure {
                    None => {
                        let value = if *reply == 3 { &plain } else { &mine };
                        written.push((answer.base_offset, value.clone()));
                    }
                    Some(failure) => {
                        assert_eq!(failure.code, ErrorCode::STORAGE_FULL, "{failure:?}");
                        assert!(failure.retry_after_ms.is_some());
                        full = true;
                    }
                }
            }
        }
        if !full {
            continue;
        }
        discards += 1;
        // Space comes back, and so do writes, at the offsets the discarded
        // batches had.
        fs.set_capacity(None);
        shard.submit(produce(&[orders(1)]), 4).unwrap();
        let done = step(&mut shard, 100);
        assert_eq!(done.len(), 1, "{done:?}");
        assert_eq!(code(&done[0].1), None, "{done:?}");
        for (offset, value) in written {
            assert_eq!(
                value_at(&mut shard, offset),
                value,
                "at {offset}, {extra} bytes free"
            );
        }
    }
    assert!(discards > 10, "only {discards} runs filled the disk");
}

#[test]
fn a_failed_sync_leaves_no_work_behind() {
    let fs = MemFs::new();
    let mut log = LogConfig::DEFAULT;
    log.fsync = deras_storage::FsyncPolicy::Interval {
        interval_ms: core::num::NonZeroU32::new(50).unwrap(),
    };
    let mut shard = shard_on(&fs, DataConfig::small(), StreamSettings::default(), log);
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    step(&mut shard, 1);
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    step(&mut shard, 60);
    // Rule 7: the partition is done, and nothing is left to retry.
    assert!(!shard.has_work(at(1_000)));
    assert_eq!(shard.next_request_deadline(), None);
    shard.submit(produce(&[orders(1)]), 2).unwrap();
    let done = step(&mut shard, 1_000);
    assert_eq!(code(&done[0].1), Some(ErrorCode::STORAGE_ERROR));
}

/// A disk under its reserve refuses produces with `storage_full` and goes on
/// serving reads; writes resume once retention or the operator frees space.
#[test]
fn a_disk_under_its_reserve_refuses_produces_and_serves_reads() {
    let fs = MemFs::new();
    let mut config = DataConfig::small();
    config.space.check_interval = Duration::from_millis(100);
    let mut shard =
        shard_on(&fs, config, StreamSettings::default(), small_log()).watch_disk(Path::new("p"));
    // Room for this produce, which also takes the guard's first reading.
    fs.set_capacity(Some(1_000_000));
    shard.submit(produce(&[orders(2)]), 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(code(&done[0].1), None, "{done:?}");
    assert_eq!(shard.take_space_events().count(), 0);
    assert!(!shard.space().gauges().full);

    // 2% free of the disk, under the 5% reserve: the next reading stops writes.
    let used = fs.used_bytes();
    fs.set_capacity(Some(used + used / 49));
    shard.submit(produce(&[orders(1)]), 2).unwrap();
    let done = step(&mut shard, 200);
    let failure = produced(&done[0].1).failure.as_ref().expect("refused");
    assert_eq!(failure.code, ErrorCode::STORAGE_FULL);
    assert_eq!(failure.retry_after_ms, Some(1_000));
    assert!(
        failure.message.starts_with("the disk holding p is full")
            && failure
                .message
                .contains("under the 5% reserve; writes resume once"),
        "{}",
        failure.message
    );
    let events: Vec<String> = shard.take_space_events().map(|e| e.to_string()).collect();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        events[0].starts_with("the disk holding p is full")
            && events[0].ends_with("writes are refused and reads go on"),
        "{events:?}"
    );
    let gauges = shard.space().gauges();
    assert!(gauges.full);
    assert_eq!(gauges.total_bytes, used + used / 49);
    assert_eq!(gauges.reserve_bytes, gauges.total_bytes * 5 / 100);
    let stats = shard.space().stats();
    assert_eq!((stats.times_full, stats.refused_writes), (1, 1));
    assert!(stats.refused_bytes > 0);

    // Reads go on.
    shard
        .submit(read(Position::Offset(Offset::ZERO)), 3)
        .unwrap();
    let done = step(&mut shard, 300);
    let read = read_done(&done[0].1);
    assert_eq!(read.failure, None);
    assert_eq!(read.batch_count, 1);

    // A second refusal logs nothing new.
    shard.submit(produce(&[orders(1)]), 4).unwrap();
    let done = step(&mut shard, 400);
    assert_eq!(code(&done[0].1), Some(ErrorCode::STORAGE_FULL));
    assert_eq!(shard.take_space_events().count(), 0);

    // Space comes back: the next produce reads it and is written.
    fs.set_capacity(Some(used * 2));
    shard.submit(produce(&[orders(1)]), 5).unwrap();
    let done = step(&mut shard, 500);
    assert_eq!(code(&done[0].1), None, "{done:?}");
    let events: Vec<String> = shard.take_space_events().map(|e| e.to_string()).collect();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        events[0].starts_with("the disk holding p has")
            && events[0].ends_with("free again; writes resume"),
        "{events:?}"
    );
    assert!(!shard.space().gauges().full);
    assert_eq!(shard.space().stats().times_full, 1);
}

/// When the file system refuses a write before the reserve is reached, the
/// guard stops admitting writes until a reading shows room again.
#[test]
fn a_refused_write_stops_writes_until_space_returns() {
    let fs = MemFs::new();
    let mut config = DataConfig::small();
    config.space.reserve_percent = 0;
    let mut shard = shard_on(&fs, config, StreamSettings::default(), small_log());
    let mut refused = None;
    for round in 1..200 {
        fs.set_capacity(Some(fs.used_bytes() + 600));
        shard.submit(produce(&[orders(4)]), round).unwrap();
        let done = step(&mut shard, round.into());
        if code(&done[0].1) == Some(ErrorCode::STORAGE_FULL) {
            refused = Some(round);
            break;
        }
    }
    assert!(refused.is_some(), "the disk never filled");
    let events: Vec<String> = shard.take_space_events().map(|e| e.to_string()).collect();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(events[0].contains("no space left"), "{events:?}");
    assert!(shard.space().stats().no_space_errors >= 1);
    fs.set_capacity(None);
    shard.submit(produce(&[orders(1)]), 900).unwrap();
    let done = step(&mut shard, 900);
    assert_eq!(code(&done[0].1), None, "{done:?}");
    assert_eq!(shard.take_space_events().count(), 1, "writes resumed");
}

/// A disk whose free space cannot be read is said once, and writes go on.
#[test]
fn an_unreadable_disk_is_reported_once_and_writes_go_on() {
    let mut shard = default_shard().watch_disk(Path::new("missing"));
    for round in 1..=3 {
        shard.submit(produce(&[orders(1)]), round).unwrap();
        let done = step(&mut shard, u64::from(round) * 2_000);
        assert_eq!(code(&done[0].1), None, "{done:?}");
        let error = shard.take_space_error();
        if round == 1 {
            let error = error.expect("reported");
            assert!(
                error.starts_with("cannot read the free space of the disk holding missing"),
                "{error}"
            );
        } else {
            assert_eq!(error, None, "reported once");
        }
    }
}

/// A batch of about 1.2 KiB, as producers send them.
fn kilobyte_batch() -> Vec<u8> {
    let value = [b'v'; 128];
    let subjects = vec!["orders.eu.created"; 8];
    sample::batch(P, &subjects, &value, WALL, None).unwrap()
}

fn partition_bytes(shard: &Partitions<MemFs, u32>) -> u64 {
    shard.served[&P].partition.log().size_bytes()
}

/// With a size limit, a producing partition stays at or just above it: the
/// shard removes its oldest segment each time the rest still holds the limit.
#[test]
fn retention_keeps_a_producing_partition_near_its_size_limit() {
    const LIMIT: u64 = 32 * 1024;
    let mut settings = StreamSettings::default();
    settings.retention_bytes = core::num::NonZeroU64::new(LIMIT);
    let log = small_log();
    let segment = u64::from(log.segment.max_segment_bytes);
    let mut shard = shard_with(DataConfig::small(), settings, log);
    let batch = kilobyte_batch();
    let mut peak = 0;
    for round in 1..=400_u64 {
        shard
            .submit(produce(core::slice::from_ref(&batch)), 1)
            .unwrap();
        let done = step(&mut shard, round * 10);
        assert_eq!(code(&done[0].1), None, "{done:?}");
        let size = partition_bytes(&shard);
        peak = peak.max(size);
        // The newest segment fills while the oldest waits its turn.
        assert!(size < LIMIT + 2 * segment, "round {round}: {size} bytes");
    }
    assert!(peak >= LIMIT, "the limit was never reached: {peak}");
    let removed = shard.removed();
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert_eq!(removed[0].reason, RetentionReason::Size);
    assert!(removed[0].segments >= 30, "{removed:?}");
    // Each removed segment held at least one of the batches.
    assert!(removed[0].bytes >= removed[0].segments * batch.len() as u64);
    // Readers learn where the partition starts now.
    let start = shard.served[&P].start();
    assert!(start > Offset::ZERO);
    shard
        .submit(read(Position::Offset(Offset::ZERO)), 2)
        .unwrap();
    let done = step(&mut shard, 5_000);
    let read = read_done(&done[0].1);
    assert_eq!(
        read.failure.as_ref().map(|f| f.code),
        Some(ErrorCode::OFFSET_OUT_OF_RANGE)
    );
    assert_eq!(read.log_start_offset, start);
}

/// Retention by time removes segments whose newest record is older than
/// the limit, and a change to the stream's limits applies from the next step.
#[test]
fn retention_by_time_follows_the_streams_newest_settings() {
    let log = small_log();
    let mut shard = shard_with(DataConfig::small(), StreamSettings::default(), log);
    let batch = kilobyte_batch();
    for round in 1..=40_u64 {
        shard
            .submit(produce(core::slice::from_ref(&batch)), 1)
            .unwrap();
        step(&mut shard, round);
    }
    let segments = shard.served[&P].partition.log().segment_count();
    assert!(segments > 3, "{segments} segments");
    // The default keeps a week: an hour later nothing is due.
    for ms in [3_600_000, 3_601_000, 3_602_000] {
        step(&mut shard, ms);
    }
    assert!(shard.removed().is_empty(), "{:?}", shard.removed());
    // The stream now keeps a minute.
    let mut settings = StreamSettings::default();
    settings.retention_ms = core::num::NonZeroU64::new(60_000);
    let changed = stream(settings);
    shard.update_streams(|_| Some(&changed), at(0));
    for i in 0..200 {
        step(&mut shard, 3_603_000 + i * 10);
    }
    let removed = shard.removed();
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert_eq!(removed[0].reason, RetentionReason::Time);
    assert_eq!(removed[0].segments, segments as u64 - 1);
    let end = shard.committed(P).unwrap();
    // The newest one goes as well, once nobody wrote to it for a minute.
    for i in 1..=3 {
        step(&mut shard, 3_605_000 + i * 60_000);
    }
    assert_eq!(shard.removed()[0].segments, segments as u64);
    let log = shard.served[&P].partition.log();
    assert_eq!(log.segment_count(), 1);
    assert_eq!((log.start_offset(), log.size_bytes()), (end, 0));
    assert_eq!(shard.offsets(P), Some((end, end)));
}

/// A stream that keeps little starts segments sooner, from when its
/// partition opens and from when its settings change.
#[test]
fn segments_roll_as_often_as_the_streams_retention_needs() {
    let mut settings = StreamSettings::default();
    settings.retention_ms = core::num::NonZeroU64::new(8 * 60_000);
    let mut shard = shard_with(DataConfig::small(), settings, LogConfig::DEFAULT);
    let segments_after = |shard: &mut Partitions<MemFs, u32>, ms| {
        shard.submit(produce(&[orders(1)]), 1).unwrap();
        step(shard, ms);
        shard.served[&P].partition.log().segment_count()
    };
    assert_eq!(segments_after(&mut shard, 1), 1);
    assert_eq!(segments_after(&mut shard, 60_001), 2, "an eighth of it");
    settings.retention_ms = core::num::NonZeroU64::new(80 * 60_000);
    let changed = stream(settings);
    shard.update_streams(|_| Some(&changed), at(0));
    assert_eq!(segments_after(&mut shard, 120_002), 2);
    assert_eq!(segments_after(&mut shard, 660_002), 3);
}

/// One budget per shard: removing a backlog of segments spends it at its
/// rate, however many are due.
#[test]
fn retention_spends_the_shards_disk_budget_at_its_rate() {
    let mut config = DataConfig::small();
    // Four operations a second, a segment's removal each.
    config.retention_budget = deras_storage::IoBudget::new(
        core::num::NonZeroU32::new(4).unwrap(),
        core::num::NonZeroU32::new(4).unwrap(),
    );
    let mut shard = shard_with(config, StreamSettings::default(), small_log());
    let batch = kilobyte_batch();
    for round in 1..=60_u64 {
        shard
            .submit(produce(core::slice::from_ref(&batch)), 1)
            .unwrap();
        step(&mut shard, round);
    }
    let mut settings = StreamSettings::default();
    settings.retention_bytes = core::num::NonZeroU64::new(1);
    let changed = stream(settings);
    shard.update_streams(|_| Some(&changed), at(0));
    // Ten seconds, stepped every 10 ms: about ten removals and no more.
    for i in 1..=1_000_u64 {
        step(&mut shard, 1_000 + i * 10);
    }
    let removed = shard.removed()[0].segments;
    assert!((9..=12).contains(&removed), "{removed} segments in 10 s");
}

#[test]
fn removals_are_counted_per_stream_and_reason() {
    let mut run = RetentionRun {
        budget: IoBudget::DEFAULT,
        next_at: Instant::ZERO,
        turn: None,
        idle: 0,
        removed: Vec::new(),
        dropped: Vec::new(),
        idle_at: Instant::ZERO,
        errors: 0,
    };
    let (a, b) = (StreamUid::new(1), StreamUid::new(2));
    run.count(a, RetentionReason::Size, 10);
    run.count(a, RetentionReason::Time, 20);
    run.count(b, RetentionReason::Size, 30);
    run.count(a, RetentionReason::Size, 5);
    let found: Vec<(StreamUid, RetentionReason, u64, u64)> = run
        .removed
        .iter()
        .map(|r| (r.stream, r.reason, r.segments, r.bytes))
        .collect();
    assert_eq!(
        found,
        [
            (a, RetentionReason::Size, 2, 15),
            (a, RetentionReason::Time, 1, 20),
            (b, RetentionReason::Size, 1, 30),
        ]
    );
}

/// A shard of `small_log` partitions that has written 40 batches, so its
/// partition has several sealed segments, on `fs`.
fn shard_with_segments(fs: &MemFs, settings: StreamSettings) -> Partitions<MemFs, u32> {
    let mut shard = shard_on(fs, DataConfig::small(), settings, small_log());
    let batch = kilobyte_batch();
    for round in 1..=40_u64 {
        shard
            .submit(produce(core::slice::from_ref(&batch)), 1)
            .unwrap();
        step(&mut shard, round);
    }
    assert!(shard.served[&P].partition.log().segment_count() > 3);
    shard
}

fn keep_a_minute() -> Arc<StreamView> {
    let mut settings = StreamSettings::default();
    settings.retention_ms = core::num::NonZeroU64::new(60_000);
    stream(settings)
}

/// A pass over the shard's partitions that finds nothing due makes
/// retention wait its interval before it looks again.
#[test]
fn retention_waits_its_interval_after_a_pass_with_nothing_due() {
    let mut shard = shard_with_segments(&MemFs::new(), StreamSettings::default());
    // A week's limit: nothing is due an hour later.
    step(&mut shard, 3_600_000);
    let changed = keep_a_minute();
    shard.update_streams(|_| Some(&changed), at(0));
    step(&mut shard, 3_600_500);
    assert!(shard.removed().is_empty(), "{:?}", shard.removed());
    step(&mut shard, 3_601_000);
    assert_eq!(shard.removed()[0].segments, 1);
}

/// Retention keeps the shard awake only while it can remove something: a
/// partition with a limit and a sealed segment.
#[test]
fn the_next_deadline_counts_retention_only_where_it_can_remove() {
    let mut idle = default_shard();
    step(&mut idle, 10);
    assert_eq!(idle.next_deadline(), None, "nothing in it to remove");
    idle.submit(produce(&[orders(1)]), 1).unwrap();
    step(&mut idle, 20);
    assert_eq!(
        idle.next_deadline(),
        Some(at(60_010)),
        "the only segment goes once nobody writes to it: it is looked at each minute"
    );

    let mut shard = shard_with_segments(&MemFs::new(), StreamSettings::default());
    step(&mut shard, 3_600_000);
    assert_eq!(shard.next_deadline(), Some(at(3_601_000)));
    assert_eq!(
        shard.next_request_deadline(),
        None,
        "no request is owed anything"
    );

    let mut unlimited = StreamSettings::default();
    unlimited.retention_ms = None;
    unlimited.retention_bytes = None;
    let unlimited = stream(unlimited);
    shard.update_streams(|_| Some(&unlimited), at(0));
    assert_eq!(shard.next_deadline(), None, "no limit: nothing to remove");
    let follows = shard.served[&P].keeper.is_some();
    assert!(!follows, "no limits for subjects: nothing to follow");
}

/// What was purged leaves the disk, also where a stream keeps everything.
#[test]
fn a_purge_removes_segments_without_a_limit() {
    let mut unlimited = StreamSettings::default();
    unlimited.retention_ms = None;
    unlimited.retention_bytes = None;
    let mut shard = shard_with_segments(&MemFs::new(), unlimited);
    let end = shard.committed(P).unwrap();
    let purge = EraseOp {
        partition: P,
        to: Position::Offset(end),
        pattern: None,
    };
    shard.submit(DataOp::Erase(purge), 1).unwrap();
    // As fast as the disk budget lets it.
    for i in 0..200 {
        step(&mut shard, 50 + i * 10);
    }
    assert_eq!(shard.offsets(P), Some((end, end)));
    let served = &shard.served[&P];
    let log = served.partition.log();
    assert_eq!((log.segment_count(), log.size_bytes()), (1, 0));
    assert!(served.keeper.is_none(), "it hides nothing any more");
}

/// Free space is read when the check interval says so, not on every
/// produce, and never for a produce to a partition the shard does not serve.
#[test]
fn free_space_is_read_once_per_interval() {
    let mut shard = default_shard().watch_disk(Path::new("p"));
    let DataOp::Produce(mut elsewhere) = produce(&[orders(1)]) else {
        unreachable!("a produce")
    };
    elsewhere.partition = PartitionUid::new(99);
    shard.submit(DataOp::Produce(elsewhere), 9).unwrap();
    step(&mut shard, 5);
    assert_eq!(shard.space().stats().measurements, 0);
    for (round, ms) in [(1, 10), (2, 20), (3, 30)] {
        shard.submit(produce(&[orders(1)]), round).unwrap();
        step(&mut shard, ms);
    }
    assert_eq!(shard.space().stats().measurements, 1);
    shard.submit(produce(&[orders(1)]), 4).unwrap();
    step(&mut shard, 2_000);
    assert_eq!(shard.space().stats().measurements, 2);
}

/// A retention step that fails and leaves the log usable is counted, and
/// the next step removes the segment.
#[test]
fn a_failed_retention_step_is_counted_and_retention_goes_on() {
    let fs = MemFs::new();
    let mut shard = shard_with_segments(&fs, StreamSettings::default());
    let changed = keep_a_minute();
    shard.update_streams(|_| Some(&changed), at(0));
    fs.faults()
        .fail_next_remove(std::io::ErrorKind::PermissionDenied);
    step(&mut shard, 3_600_000);
    assert_eq!(shard.retention_errors(), 1);
    assert_eq!(shard.removed(), &[]);
    assert!(shard.served[&P].failed.is_none(), "the partition goes on");
    step(&mut shard, 3_601_000);
    assert_eq!(shard.removed()[0].segments, 1);
    assert_eq!(shard.retention_errors(), 1);
}

/// A partition that failed is left alone: retention neither touches its
/// log nor replaces the reason it failed.
#[test]
fn retention_leaves_a_failed_partition_alone() {
    let fs = MemFs::new();
    let mut shard = shard_with_segments(&fs, StreamSettings::default());
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    shard.submit(produce(&[kilobyte_batch()]), 2).unwrap();
    step(&mut shard, 50);
    let failed = shard.served[&P].failed.clone();
    assert!(failed.is_some(), "the failed sync is fatal");
    let segments = shard.served[&P].partition.log().segment_count();
    let changed = keep_a_minute();
    shard.update_streams(|_| Some(&changed), at(0));
    for ms in [3_600_000, 3_601_000, 3_602_000] {
        step(&mut shard, ms);
    }
    assert_eq!(shard.removed(), &[]);
    assert_eq!(shard.served[&P].failed, failed);
    assert_eq!(shard.served[&P].partition.log().segment_count(), segments);
    assert_eq!(shard.retention_errors(), 0);
}

/// A shard whose reads of old batches lack their blocks: the caches of
/// batches just written and of segments are empty when a test reads.
fn cold_shard(fs: &MemFs, segment_cache: SegmentCacheConfig) -> Partitions<MemFs, u32> {
    let config = DataConfig {
        tail_cache_bytes: 0,
        segment_cache,
        ..DataConfig::small()
    };
    shard_on(fs, config, StreamSettings::default(), LogConfig::DEFAULT)
}

fn one_cold_read() -> SegmentCacheConfig {
    let config = DataConfig::small().segment_cache;
    let cache = SegmentCache::new(config).unwrap();
    assert_eq!(cache.cold_reads(), 1);
    config
}

/// Steps until the shard has nothing to do, and returns the answers, none
/// of them sent.
fn settle(shard: &mut Partitions<MemFs, u32>, ms: u64) -> Vec<(u32, Done)> {
    settle_with(shard, ms, |_| {})
}

/// The same, with each answer sent at once.
fn settle_sending(shard: &mut Partitions<MemFs, u32>, ms: u64) -> Vec<(u32, Done)> {
    settle_with(shard, ms, |done| match done {
        Done::Read(ReadDone { claim, .. }) | Done::Pushed(PushDone { claim, .. }) => {
            *claim = Claim::none();
        }
        _ => {}
    })
}

fn settle_with(
    shard: &mut Partitions<MemFs, u32>,
    ms: u64,
    mut each: impl FnMut(&mut Done),
) -> Vec<(u32, Done)> {
    let mut all = Vec::new();
    for _ in 0..1000 {
        if !shard.has_work(at(ms)) {
            return all;
        }
        let mut done = step(shard, ms);
        for (_, done) in &mut done {
            each(done);
        }
        all.extend(done);
    }
    panic!("the shard still has work after 1000 steps");
}

fn pushed(done: &[(u32, Done)], reply: u32) -> Vec<u8> {
    done.iter()
        .filter(|(to, _)| *to == reply)
        .filter_map(|(_, done)| match done {
            Done::Pushed(push) => Some(push.data.as_slice()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .concat()
}

/// Appends `count` batches of 32 KiB, one step each.
fn backlog(shard: &mut Partitions<MemFs, u32>, count: usize) {
    let value = vec![b'v'; 32 * 1024];
    let one = sample::batch(P, &["orders.eu"], &value, WALL, None).unwrap();
    for _ in 0..count {
        shard.submit(produce(slice::from_ref(&one)), 0).unwrap();
        let done = step(shard, 1);
        assert!(produced(&done[0].1).failure.is_none());
    }
}

fn offsets(batches: &[u8]) -> Vec<u64> {
    let mut rest = batches;
    let mut offsets = Vec::new();
    while !rest.is_empty() {
        let Ok(Decoded::Batch(view, used)) = batch::decode(rest, P, &Limits::DEFAULT) else {
            panic!("whole batches are pushed");
        };
        offsets.push(view.base_offset().get());
        rest = &rest[used..];
    }
    offsets
}

#[test]
fn a_reader_has_two_pushes_on_their_way() {
    let push = 2 * SMALL_READ;
    assert_eq!(room_for(0, false, push), Some(push));
    assert_eq!(room_for(2 * push - 1, false, push), Some(push));
    assert_eq!(room_for(2 * push, false, push), None);
    // While all readers together have too much, one small push.
    assert_eq!(room_for(0, true, push), Some(SMALL_READ));
    assert_eq!(room_for(0, true, 10), Some(10));
    assert_eq!(room_for(1, true, push), None);
}

#[test]
fn a_reader_far_behind_holds_up_neither_writes_nor_other_readers() {
    let fs = MemFs::new();
    let mut shard = cold_shard(&fs, one_cold_read());
    backlog(&mut shard, 40);
    fs.faults().hold_direct_reads(true);
    shard
        .submit(subscribe(1, Position::Earliest, 1000, 1 << 30), 7)
        .unwrap();
    shard.submit(read(Position::Earliest), 8).unwrap();
    let done = step(&mut shard, 2);
    let subscribed = |(_, done): &(u32, Done)| matches!(done, Done::Subscribed(_));
    assert!(done.iter().all(subscribed), "both wait: {done:?}");
    assert!(shard.reads_files());
    assert!(!shard.has_work(at(2)), "nothing to do until the read ends");

    // A write is committed and answered while the reads wait.
    shard.submit(produce(&[orders(1)]), 9).unwrap();
    let done = step(&mut shard, 3);
    assert_eq!(done.len(), 1, "{done:?}");
    assert_eq!(produced(&done[0].1).base_offset, Offset::new(40));

    fs.faults().hold_direct_reads(false);
    block_on(shard.resumable());
    let done = settle_sending(&mut shard, 4);
    let expected: Vec<u64> = (0..41).collect();
    assert_eq!(offsets(&pushed(&done, 7)), expected, "all, once, in order");
    let read = done
        .iter()
        .find_map(|(to, done)| (*to == 8).then(|| read_done(done)))
        .unwrap();
    assert!(read.failure.is_none(), "{:?}", read.failure);
    let count = usize::try_from(read.batch_count).unwrap();
    assert!(count >= 1);
    assert_eq!(offsets(&read.data), expected[..count]);
    assert!(!shard.reads_files());
}

/// With room for one read of a file at a time, the other partition has its
/// turn once that one ends.
#[test]
fn partitions_take_turns_at_reading_their_files() {
    let fs = MemFs::new();
    let mut shard = cold_shard(&fs, one_cold_read());
    let settings = StreamSettings::default();
    open_another(
        &mut shard,
        &fs,
        (Q, "q"),
        stream(settings),
        LogConfig::DEFAULT,
    );
    let on = |uid, op| match op {
        DataOp::Produce(op) => DataOp::Produce(ProduceOp {
            partition: uid,
            ..op
        }),
        DataOp::Read(op) => DataOp::Read(ReadOp {
            partition: uid,
            ..op
        }),
        op => op,
    };
    for uid in [P, Q] {
        let batch = sample::batch(uid, &["orders.eu"], b"value", WALL, None).unwrap();
        shard.submit(on(uid, produce(&[batch])), 0).unwrap();
    }
    assert_eq!(step(&mut shard, 1).len(), 2);
    fs.faults().hold_direct_reads(true);
    for (uid, reply) in [(P, 1), (Q, 2), (Q, 3)] {
        shard
            .submit(on(uid, read(Position::Earliest)), reply)
            .unwrap();
    }
    assert_eq!(step(&mut shard, 2).len(), 0);
    assert_eq!(shard.file_reads(), 1, "one at a time");
    assert!(!shard.has_work(at(2)), "nobody has a turn yet");
    // The read that ends was for a partition that is gone by then.
    let gone = Failure::unknown(P);
    assert!(block_on(shard.close(P, &gone, at(3))));
    let failed = step(&mut shard, 3);
    assert!(read_done(&failed[0].1).failure.is_some());
    fs.faults().hold_direct_reads(false);
    block_on(shard.resumable());
    assert!(shard.has_work(at(3)), "it is the other's turn");
    let mut answered = Vec::new();
    while shard.has_work(at(3)) || shard.reads_files() {
        if shard.reads_files() {
            block_on(shard.resumable());
        }
        for (reply, done) in settle(&mut shard, 3) {
            assert_eq!(read_done(&done).batch_count, 1);
            answered.push(reply);
        }
    }
    assert_eq!(answered, [2, 3]);
    assert_eq!(shard.file_reads(), 2);
}

#[test]
fn a_batch_the_cache_cannot_hold_is_still_read() {
    let fs = MemFs::new();
    let mut config = one_cold_read();
    config.capacity_bytes = 2 * config.block_bytes;
    let mut shard = cold_shard(&fs, config);
    let value = vec![b'v'; 4 * config.capacity_bytes];
    let large = sample::batch(P, &["orders.eu"], &value, WALL, None).unwrap();
    shard.submit(produce(&[large, orders(1)]), 1).unwrap();
    assert!(produced(&step(&mut shard, 1)[0].1).failure.is_none());
    shard.submit(read(Position::Earliest), 2).unwrap();
    shard
        .submit(subscribe(1, Position::Earliest, 1000, 1 << 30), 7)
        .unwrap();
    let done = settle_sending(&mut shard, 2);
    assert_eq!(offsets(&pushed(&done, 7)), [0, 1]);
    let answer = done.iter().find(|(to, _)| *to == 2).unwrap();
    assert_eq!(offsets(&read_done(&answer.1).data)[0], 0);

    let before = shard.file_reads();
    shard.submit(read(Position::Earliest), 3).unwrap();
    assert_eq!(settle_sending(&mut shard, 3).len(), 1);
    assert_eq!(shard.file_reads() - before, u64::from(COLD_TRIES));
}

#[test]
fn a_file_that_cannot_be_read_fails_its_readers() {
    let fs = MemFs::new();
    let mut shard = cold_shard(&fs, one_cold_read());
    backlog(&mut shard, 4);
    // The file loses its batches: every read of it comes back short.
    block_on(async {
        let names = fs.list(Path::new("p")).await.unwrap();
        let log = names.iter().find(|n| n.to_string_lossy().ends_with(".log"));
        let path = Path::new("p").join(log.unwrap());
        let file = fs.open(&path, OpenMode::Existing).await.unwrap();
        file.set_len(4096).await.unwrap();
    });
    shard.submit(read(Position::Earliest), 2).unwrap();
    shard
        .submit(subscribe(1, Position::Earliest, 1000, 1 << 30), 7)
        .unwrap();
    let done = settle(&mut shard, 2);
    let failed = |(_, done): &(u32, Done)| match done {
        Done::Read(read) => read.failure.is_some(),
        done => matches!(done, Done::Ended(_)),
    };
    assert_eq!(done.iter().filter(|done| failed(done)).count(), 2);
    assert!(shard.served[&P].subscriptions.is_empty(), "it has ended");
}

#[test]
fn closing_a_partition_answers_reads_waiting_for_the_disk() {
    let fs = MemFs::new();
    let mut shard = cold_shard(&fs, one_cold_read());
    backlog(&mut shard, 4);
    fs.faults().hold_direct_reads(true);
    shard.submit(read(Position::Earliest), 2).unwrap();
    assert_eq!(step(&mut shard, 2).len(), 0);
    let gone = Failure::unknown(P);
    assert_eq!(shard.parked, 1);
    assert!(block_on(shard.close(P, &gone, at(3))));
    assert_eq!(shard.parked, 0);
    assert!(shard.has_work(at(3)));
    let done = step(&mut shard, 3);
    assert_eq!(done.len(), 1);
    assert!(read_done(&done[0].1).failure.is_some());
    fs.faults().hold_direct_reads(false);
    block_on(shard.resumable());
    assert!(!shard.has_work(at(4)), "the read's end wakes nobody");
}

#[test]
fn reads_waiting_for_the_disk_count_against_the_queue() {
    let fs = MemFs::new();
    let config = DataConfig {
        max_jobs: 2,
        tail_cache_bytes: 0,
        ..DataConfig::small()
    };
    let mut shard = shard_on(&fs, config, StreamSettings::default(), LogConfig::DEFAULT);
    backlog(&mut shard, 2);
    fs.faults().hold_direct_reads(true);
    for reply in 1..=2 {
        shard.submit(read(Position::Earliest), reply).unwrap();
    }
    assert_eq!(step(&mut shard, 2).len(), 0);
    assert!(shard.submit(read(Position::Earliest), 3).is_err());
    fs.faults().hold_direct_reads(false);
    block_on(shard.resumable());
    assert_eq!(settle(&mut shard, 3).len(), 2);
    shard.submit(read(Position::Earliest), 3).unwrap();
}

/// Pushes among `done`, as their sizes.
fn push_sizes(done: &[(u32, Done)]) -> Vec<usize> {
    done.iter()
        .filter_map(|(_, done)| match done {
            Done::Pushed(push) => Some(push.data.len()),
            _ => None,
        })
        .collect()
}

#[test]
fn a_reader_that_takes_nothing_is_pushed_no_more_than_two_pushes() {
    let one = sample::batch(P, &["orders.eu"], &[b'v'; 15_000], WALL, None).unwrap();
    let config = DataConfig {
        max_push_bytes: u32::try_from(one.len()).unwrap(),
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    shard.submit(produce(&vec![one; 5]), 1).unwrap();
    step(&mut shard, 1);
    shard
        .submit(subscribe(1, Position::Earliest, 1000, 1 << 30), 7)
        .unwrap();
    let mut held = settle(&mut shard, 2);
    assert_eq!(push_sizes(&held).len(), 2, "the rest waits for these");
    shard.let_go();
    assert!(shard.held_back, "nothing was sent");
    // Each push sent lets another one go.
    for left in [2, 1, 0] {
        let first = held
            .iter()
            .position(|(_, done)| matches!(done, Done::Pushed(_)))
            .unwrap();
        held.remove(first);
        assert!(shard.has_work(at(3)));
        block_on(shard.resumable());
        let more = settle(&mut shard, 3);
        assert_eq!(push_sizes(&more).len(), 1, "{left} left");
        held.extend(more);
    }
    held.clear();
    let done = settle(&mut shard, 4);
    assert_eq!(push_sizes(&done), [0; 0]);
    assert_eq!(shard.unsent.used(), 0);
}

/// The pages on subscriptions and on memory give these.
#[test]
fn the_budgets_are_as_documented() {
    let config = DataConfig::DEFAULT;
    let budgets = [
        config.max_unwritten_bytes,
        config.max_unsent_bytes,
        config.max_waiting_bytes,
    ];
    assert_eq!(budgets.map(|bytes| bytes >> 20), [32, 32, 64]);
}

#[test]
fn readers_get_little_at_a_time_while_too_much_is_unsent() {
    let one = sample::batch(P, &["orders.eu"], &vec![b'v'; 30_000], WALL, None).unwrap();
    let config = DataConfig {
        max_unsent_bytes: 200_000,
        tail_cache_bytes: 1 << 20,
        ..DataConfig::small()
    };
    let mut shard = shard(config, StreamSettings::default());
    shard.submit(produce(&vec![one.clone(); 10]), 1).unwrap();
    step(&mut shard, 1);
    // The first reader takes all there is, and keeps it.
    shard.submit(read(Position::Earliest), 2).unwrap();
    let large = settle(&mut shard, 2);
    assert_eq!(read_done(&large[0].1).batch_count, 10);
    assert!(shard.unsent.is_spent());

    shard.submit(read(Position::Earliest), 3).unwrap();
    for id in [1, 2] {
        shard
            .submit(subscribe(id, Position::Earliest, 1000, 1 << 30), 7)
            .unwrap();
    }
    let small = settle(&mut shard, 3);
    let read = small.iter().find(|(to, _)| *to == 3).unwrap();
    assert_eq!(read_done(&read.1).data.len(), 2 * one.len());
    assert_eq!(push_sizes(&small), [2 * one.len(); 2], "one push each");

    // Once the large answer is sent, the others get what they asked for.
    drop((large, small));
    let rest = settle_sending(&mut shard, 4);
    let rest = push_sizes(&rest);
    assert_eq!(rest[0], 8 * one.len(), "all that was left for the first");
    assert_eq!(rest.iter().sum::<usize>(), 16 * one.len());
}

#[test]
fn a_produce_is_counted_until_its_answer_is_taken() {
    let unwritten = Budget::new(1);
    let mut shard = default_shard();
    let mut op = produce(&[orders(1)]);
    if let DataOp::Produce(produce) = &mut op {
        produce.claim = unwritten.claim(100);
    }
    shard.submit(op, 1).unwrap();
    let done = step(&mut shard, 1);
    assert_eq!(unwritten.used(), 100);
    drop(done);
    assert_eq!(unwritten.used(), 0);
}

/// Flips a bit in the middle of the batch that holds `offset`, which `shard`
/// wrote alone in one segment with the batches before it, each `len` bytes.
fn damage_batch(fs: &MemFs, index: u64, len: usize) {
    let log = Path::new("p").join("00000000000000000000.log");
    let middle = 4096 + index * len as u64 + len as u64 / 2;
    assert!(fs.faults().flip_bit(&log, middle, 1));
}

/// A shard over partition `P`, with ten batches of one record on its disk
/// and none in its caches, and how long each batch is.
fn ten_batches_on_disk(config: DataConfig) -> (MemFs, Partitions<MemFs, u32>, usize) {
    let fs = MemFs::new();
    // It keeps messages for ever, so nothing but the scrubber is ever due.
    let mut settings = StreamSettings::default();
    settings.retention_ms = None;
    let mut shard = shard_on(&fs, config, settings, LogConfig::DEFAULT);
    let batch = orders(1);
    for _ in 0..10 {
        shard
            .submit(produce(core::slice::from_ref(&batch)), 1)
            .unwrap();
        step(&mut shard, 1);
    }
    assert_eq!(block_on(shard.stop(&stopping(), at(1), WALL)), 0);
    assert!(shard.is_empty());
    let mut shard = Partitions::new(fs.clone(), config).unwrap();
    let open = OpenPartition {
        uid: P,
        dir: "p".into(),
        log: LogConfig::DEFAULT,
        stream: stream(settings),
        offsets: Arc::new(Offsets::new()),
    };
    block_on(shard.open(open, WALL, at(0))).unwrap();
    (fs, shard, batch.len())
}

fn stopping() -> Failure {
    Failure::new(ErrorCode::SHUTTING_DOWN, "stopping")
}

#[test]
fn damaged_records_are_refused_reported_once_and_served_around() {
    let (fs, mut shard, len) = ten_batches_on_disk(DataConfig::small());
    assert_eq!(shard.take_notices().count(), 0, "a clean stop has no news");
    assert_eq!(shard.health(), StorageHealth::default());
    damage_batch(&fs, 4, len);
    for _ in 0..2 {
        shard
            .submit(read(Position::Offset(Offset::new(4))), 1)
            .unwrap();
        let done = settle(&mut shard, 1);
        let answer = read_done(&done[0].1);
        let failure = answer.failure.as_ref().unwrap();
        assert_eq!(failure.code, ErrorCode::DATA_DAMAGED, "{failure:?}");
        assert!(
            failure.message.ends_with("read on from offset 5") && answer.next_offset.get() == 5,
            "{failure:?}"
        );
        assert_eq!(answer.data, [0_u8; 0]);
    }
    let notices: Vec<_> = shard.take_notices().collect();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].is_warning());
    let text = notices[0].to_string();
    assert!(text.starts_with("stream orders, partition "), "{text}");
    assert!(
        text.contains("offsets 4 up to 5 are damaged on disk"),
        "{text}"
    );
    assert_eq!(shard.health().damaged_ranges, 1);
    for offset in (0..10).filter(|&offset| offset != 4) {
        assert_eq!(value_at(&mut shard, Offset::new(offset)), b"value");
    }
}

#[test]
fn a_subscription_reads_on_after_damage_and_the_log_says_so() {
    let (fs, mut shard, len) = ten_batches_on_disk(DataConfig::small());
    damage_batch(&fs, 4, len);
    shard
        .submit(
            DataOp::Subscribe(SubscribeOp {
                partition: P,
                id: SubscriptionId(1),
                position: Position::Earliest,
                filter: None,
                records: 100,
                bytes: 1 << 20,
                group: None,
            }),
            1,
        )
        .unwrap();
    let mut batches = 0;
    for ms in 1..20 {
        for (_, done) in settle(&mut shard, ms) {
            if let Done::Pushed(push) = done {
                batches += push.batch_count;
            }
        }
    }
    assert_eq!(batches, 9);
    assert_eq!(shard.take_notices().count(), 1);
}

#[test]
fn a_crash_that_tore_a_write_is_said_at_the_next_start() {
    let (fs, shard, len) = ten_batches_on_disk(DataConfig::small());
    drop(shard);
    // Nothing follows the point of the clean stop, so what is there now was
    // being written when the machine stopped.
    let log = Path::new("p").join("00000000000000000000.log");
    block_on(async {
        let file = fs.open(&log, OpenMode::Existing).await.unwrap();
        let end = 4096 + 10 * len as u64;
        file.write_at(vec![7; 100], end).await.0.unwrap();
        file.sync_data().await.unwrap();
    });
    let mut shard = Partitions::<_, u32>::new(fs, DataConfig::small()).unwrap();
    let open = OpenPartition {
        uid: P,
        dir: "p".into(),
        log: LogConfig::DEFAULT,
        stream: stream(StreamSettings::default()),
        offsets: Arc::new(Offsets::new()),
    };
    block_on(shard.open(open, WALL, at(0))).unwrap();
    let notices: Vec<_> = shard.take_notices().collect();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(!notices[0].is_warning(), "nothing was lost");
    let text = notices[0].to_string();
    assert!(
        text.contains("recovery cut an incomplete write of 100 bytes after offset 10"),
        "{text}"
    );
    assert_eq!(shard.health().torn_bytes, 100);
}

/// Steps `shard` at each of its deadlines until `until`, in milliseconds.
fn run_until(shard: &mut Partitions<MemFs, u32>, until: u64) {
    while let Some(next) = shard.next_deadline().filter(|&next| next <= at(until)) {
        block_on(shard.step(next, WALL));
    }
}

#[test]
fn the_scrubber_finds_damage_nobody_read_within_its_budget() {
    let mut config = DataConfig::small();
    config.scrub_bytes_per_sec = 1000;
    let (fs, mut shard, len) = ten_batches_on_disk(config);
    // A second partition, so that a pass has more than one turn.
    let q = PartitionUid::new(P.get() + 1);
    let other = Arc::clone(&shard.served[&P].stream);
    open_another(&mut shard, &fs, (q, "q"), other, LogConfig::DEFAULT);
    damage_batch(&fs, 4, len);
    // It starts a minute after the shard does.
    run_until(&mut shard, 59_999);
    assert_eq!(shard.health(), StorageHealth::default());
    run_until(&mut shard, 60_000);
    let total = 10 * len as u64;
    assert_eq!(shard.health().scrubbed_bytes, total);
    assert_eq!(shard.health().damaged_ranges, 1);
    assert_eq!(shard.take_notices().count(), 1);
    // What it read it pays for in time, before the other partition's turn.
    assert_eq!(shard.health().scrub_passes, 0);
    let paid = 60_000 + total;
    assert_eq!(shard.next_deadline(), Some(at(paid)));
    run_until(&mut shard, paid);
    assert_eq!(shard.health().scrub_passes, 1);
    // The next pass begins a day after this one, and says nothing new.
    let day = 24 * 60 * 60 * 1000;
    assert_eq!(shard.next_deadline(), Some(at(60_000 + day)));
    run_until(&mut shard, 60_000 + day);
    assert_eq!(shard.health().scrubbed_bytes, 2 * total);
    assert_eq!(shard.take_notices().count(), 0);
}

#[test]
fn the_scrubber_waits_for_requests_but_not_for_ever() {
    let mut config = DataConfig::small();
    config.scrub_bytes_per_sec = 1000;
    // Reads of blocks from the files, which `hold_direct_reads` keeps under
    // way, make the disk busy.
    config.tail_cache_bytes = 0;
    let (fs, mut shard, _) = ten_batches_on_disk(config);
    fs.faults().hold_direct_reads(true);
    shard.submit(read(Position::Earliest), 1).unwrap();
    assert_eq!(step(&mut shard, 1), []);
    assert!(shard.reads_files());
    run_until(&mut shard, 64_999);
    assert_eq!(shard.health().scrubbed_bytes, 0);
    run_until(&mut shard, 65_100);
    assert!(shard.health().scrubbed_bytes > 0, "it is late enough");
}

#[test]
fn the_scrubber_stops_while_the_disk_is_full_or_it_is_off() {
    let mut config = DataConfig::small();
    config.scrub_bytes_per_sec = 1 << 20;
    let (_, mut shard, _) = ten_batches_on_disk(config);
    shard.space.no_space();
    run_until(&mut shard, 90_000);
    assert_eq!(shard.health().scrubbed_bytes, 0);

    config.scrub_bytes_per_sec = 0;
    let (_, shard, _) = ten_batches_on_disk(config);
    assert_eq!(shard.next_deadline(), None, "it is off");
}

#[test]
fn a_partition_the_scrubber_cannot_read_is_said_and_passed() {
    let mut config = DataConfig::small();
    config.scrub_bytes_per_sec = 1 << 30;
    let (fs, mut shard, _) = ten_batches_on_disk(config);
    fs.faults().fail_next_read(std::io::ErrorKind::Other);
    run_until(&mut shard, 61_000);
    assert_eq!(shard.health().scrub_errors, 1);
    assert_eq!(shard.health().scrub_passes, 1);
    let notices: Vec<_> = shard.take_notices().collect();
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0]
            .to_string()
            .contains("the scrubber cannot read it"),
        "{}",
        notices[0]
    );
}

#[test]
fn stopping_does_the_queued_work_and_ends_what_waits() {
    let mut shard = default_shard();
    shard.submit(watch(0, 60_000, 7), 1).unwrap();
    step(&mut shard, 1);
    shard.submit(watch(9, 60_000, 8), 2).unwrap();
    shard.submit(produce(&[orders(1)]), 3).unwrap();
    assert_eq!(block_on(shard.stop(&stopping(), at(2), WALL)), 0);
    let done: Vec<_> = shard.take_done().collect();
    let answered: Vec<_> = done.iter().map(|(reply, _)| *reply).collect();
    assert_eq!(answered, [3, 1, 2], "{done:?}");
    assert_eq!(code(&done[0].1), None, "{done:?}");
    // What comes later finds no partition.
    shard.submit(read(Position::Earliest), 4).unwrap();
    let done = step(&mut shard, 3);
    let failure = read_done(&done[0].1).failure.as_ref().unwrap();
    assert_eq!(failure.code, ErrorCode::UNKNOWN_PARTITION);
    assert_eq!(shard.next_deadline(), None);
}

#[test]
fn a_partition_that_cannot_be_closed_is_counted() {
    let fs = MemFs::new();
    let settings = StreamSettings::default();
    let mut shard = shard_on(&fs, DataConfig::small(), settings, LogConfig::DEFAULT);
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    shard.submit(produce(&[orders(1)]), 1).unwrap();
    assert_eq!(block_on(shard.stop(&stopping(), at(1), WALL)), 1);
}

/// Whoever asked for something hears that nobody took it.
#[test]
fn what_is_refused_before_it_runs_is_answered() {
    let failure = || Failure::new(ErrorCode::STORAGE_FULL, "the shard is busy");
    let bury = DataOp::bury(P, orders(1), Claim::none());
    let Some(Done::Produced(done)) = bury.refused(failure()) else {
        panic!("no answer");
    };
    assert_eq!(done.failure, Some(failure()));
}

/// A partition is quiet once nobody wrote to it for an hour, or for as long
/// as its stream keeps messages, if that is less.
#[test]
fn a_partition_gets_quiet_and_a_message_wakes_it() {
    let mut seen = Seen::default();
    let start = Instant::ZERO.saturating_add(Duration::from_secs(9));
    let mut look = |end, keep_ms, after| {
        let now = start.saturating_add(after);
        seen.look(Offset::new(end), NonZeroU64::new(keep_ms), now);
        seen.quiet.map(Offset::get)
    };
    let ms = Duration::from_millis;
    assert_eq!(look(5, 0, ms(0)), None);
    assert_eq!(look(5, 0, QUIET_AFTER.saturating_sub(ms(1))), None);
    assert_eq!(look(5, 0, QUIET_AFTER), Some(5));
    let day = 24 * 3_600_000;
    assert_eq!(look(5, day, QUIET_AFTER), Some(5));
    assert_eq!(look(6, 10, QUIET_AFTER), None);
    assert_eq!(look(6, 10, QUIET_AFTER + ms(9)), None);
    assert_eq!(look(6, 10, QUIET_AFTER + ms(10)), Some(6));
    assert_eq!(look(6, day, QUIET_AFTER + ms(10)), None);
}

const NONE: [u32; 0] = [];

/// One turn, whose commits may still be under way after it.
fn turn(shard: &mut Partitions<MemFs, u32>, ms: u64) -> Vec<u32> {
    block_on(shard.turn(at(ms), WALL));
    shard.take_done().map(|(reply, _)| reply).collect()
}

fn write_to(partition: PartitionUid) -> DataOp {
    let batch = sample::batch(partition, &["orders.eu.created"], b"value", WALL, None);
    DataOp::Produce(ProduceOp {
        claim: Claim::none(),
        partition,
        acks: Acks::Quorum,
        batches: batch.unwrap(),
        count: 1,
        expect: None,
    })
}

const Q: PartitionUid = PartitionUid::new(0x99);

/// A shard with partitions `P` and `Q`, on a disk whose syncs take `polls`.
fn slow_shard(polls: u32) -> (MemFs, Partitions<MemFs, u32>) {
    let fs = MemFs::new();
    let settings = StreamSettings::default();
    let log = LogConfig::DEFAULT;
    let mut shard = shard_on(&fs, DataConfig::small(), settings, log);
    open_another(&mut shard, &fs, (Q, "q"), stream(settings), log);
    fs.faults().slow_syncs(polls);
    (fs, shard)
}

#[test]
fn a_partition_that_commits_holds_up_no_other() {
    let (fs, mut shard) = slow_shard(1000);
    shard.submit(write_to(P), 1).unwrap();
    assert_eq!(turn(&mut shard, 0), NONE, "the commit is under way");
    assert!(shard.reads_files());
    assert!(!shard.has_work(at(0)), "nothing to do until it ends");
    assert_eq!((shard.len(), shard.serves(P)), (2, true));
    assert_eq!(shard.offsets(P), Some((Offset::ZERO, Offset::ZERO)));

    // The other partition goes on, and what comes for the first waits.
    fs.faults().slow_syncs(0);
    shard.submit(read(Position::Earliest), 2).unwrap();
    shard.submit(write_to(P), 3).unwrap();
    shard.submit(write_to(Q), 4).unwrap();
    turn(&mut shard, 0);
    assert_eq!(turn(&mut shard, 0), [4]);
    assert_eq!(shard.waits(), 2);

    // Then the first is back: its answer, and what waited, in order.
    block_on(shard.step(at(0), WALL));
    let done: Vec<_> = shard.take_done().collect();
    let replies: Vec<_> = done.iter().map(|&(reply, _)| reply).collect();
    assert_eq!(replies, [1, 2, 3]);
    assert_eq!(
        read_done(&done[1].1).batch_count,
        1,
        "the first write is there"
    );
    assert_eq!(shard.committed(P), Some(Offset::new(2)));
    assert!(!shard.reads_files());
}

#[test]
fn work_that_waits_for_a_commit_counts_against_the_queue() {
    let (_, mut shard) = slow_shard(1000);
    let most = DataConfig::small().max_jobs;
    shard.submit(write_to(P), 0).unwrap();
    turn(&mut shard, 0);
    for _ in 0..most {
        shard.submit(write_to(P), 1).unwrap();
    }
    turn(&mut shard, 0);
    assert!(shard.submit(write_to(P), 2).is_err(), "all wait");
    block_on(shard.resumable());
    assert!(shard.has_work(at(0)), "it is back");
    assert!(
        shard.submit(write_to(P), 2).is_err(),
        "they are not done yet"
    );
    block_on(shard.step(at(0), WALL));
    assert_eq!(shard.take_done().count(), most + 1);
    shard.submit(write_to(P), 3).unwrap();
}

#[test]
fn a_partition_closes_once_its_commit_is_over() {
    let (_, mut shard) = slow_shard(3);
    shard.submit(write_to(P), 1).unwrap();
    assert_eq!(turn(&mut shard, 0), NONE);
    let gone = Failure::unknown(P);
    assert!(block_on(shard.close(P, &gone, at(0))));
    let done: Vec<_> = shard.take_done().collect();
    assert_eq!(code(&done[0].1), None, "what was written is answered so");
    assert!(!shard.serves(P));
    assert!(shard.serves(Q));
}

#[test]
fn a_watch_that_ends_during_a_commit_is_answered_after_it() {
    let (_, mut shard) = slow_shard(1000);
    shard.submit(watch(5, 3, 1), 1).unwrap();
    shard.submit(write_to(P), 2).unwrap();
    assert_eq!(turn(&mut shard, 0), NONE);
    assert_eq!(turn(&mut shard, 4), NONE, "the partition is away");
    assert!(!shard.has_work(at(4)));
    block_on(shard.step(at(4), WALL));
    let mut replies: Vec<_> = shard.take_done().map(|(reply, _)| reply).collect();
    replies.sort_unstable();
    assert_eq!(replies, [1, 2]);
}

#[test]
fn a_failed_sync_fails_only_the_partition_that_was_away() {
    let (fs, mut shard) = slow_shard(2);
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    shard.submit(write_to(P), 1).unwrap();
    assert_eq!(turn(&mut shard, 0), NONE);
    shard.submit(write_to(P), 2).unwrap();
    shard.submit(write_to(Q), 3).unwrap();
    block_on(shard.step(at(0), WALL));
    let failed: Vec<_> = shard
        .take_done()
        .map(|(reply, done)| (reply, code(&done).is_some()))
        .collect();
    let of = |reply| failed.iter().find(|&&(r, _)| r == reply).unwrap().1;
    assert_eq!((of(1), of(2), of(3)), (true, true, false));
}

#[test]
fn the_scrubber_waits_for_a_partition_that_is_away() {
    let fs = MemFs::new();
    let mut config = DataConfig::small();
    config.scrub_bytes_per_sec = 1;
    let mut shard = shard_on(&fs, config, StreamSettings::default(), LogConfig::DEFAULT);
    let other = stream(StreamSettings::default());
    open_another(&mut shard, &fs, (Q, "q"), other, LogConfig::DEFAULT);
    step(&mut shard, 0);
    assert!(shard.next_deadline().is_some(), "the scrubber has a turn");
    fs.faults().slow_syncs(1000);
    shard.submit(write_to(P), 1).unwrap();
    assert_eq!(turn(&mut shard, 0), NONE);
    assert_eq!(shard.next_deadline(), None);
    block_on(shard.step(at(0), WALL));
    assert!(shard.next_deadline().is_some());
}

#[test]
fn a_reader_held_back_goes_on_if_its_pushes_are_sent_during_a_commit() {
    let one = sample::batch(P, &["orders.eu"], &[b'v'; 15_000], WALL, None).unwrap();
    let config = DataConfig {
        max_push_bytes: u32::try_from(one.len()).unwrap(),
        ..DataConfig::small()
    };
    let fs = MemFs::new();
    let mut shard = shard_on(&fs, config, StreamSettings::default(), LogConfig::DEFAULT);
    shard.submit(produce(&vec![one; 5]), 1).unwrap();
    step(&mut shard, 1);
    shard
        .submit(subscribe(1, Position::Earliest, 1000, 1 << 30), 7)
        .unwrap();
    let held = settle(&mut shard, 2);
    assert_eq!(push_sizes(&held).len(), 2);

    fs.faults().slow_syncs(1000);
    shard.submit(write_to(P), 2).unwrap();
    assert_eq!(turn(&mut shard, 2), NONE);
    drop(held);
    assert!(shard.has_work(at(2)), "something was sent");
    assert_eq!(turn(&mut shard, 2), NONE);
    assert!(!shard.held_back);
    block_on(shard.resumable());
    let done = settle_sending(&mut shard, 2);
    assert_eq!(push_sizes(&done).len(), 4, "three more, and the new one");
}

#[test]
fn a_read_whose_blocks_come_during_a_commit_is_made_after_it() {
    let fs = MemFs::new();
    let mut shard = cold_shard(&fs, one_cold_read());
    backlog(&mut shard, 40);
    fs.faults().hold_direct_reads(true);
    shard.submit(read(Position::Earliest), 8).unwrap();
    assert!(step(&mut shard, 2).is_empty(), "it waits for its blocks");

    fs.faults().slow_syncs(1000);
    shard.submit(write_to(P), 9).unwrap();
    assert_eq!(turn(&mut shard, 2), NONE);
    fs.faults().hold_direct_reads(false);
    assert_eq!(turn(&mut shard, 2), NONE, "the partition is away");
    assert_eq!(shard.missed, [P]);
    block_on(shard.resumable());
    let done = settle_sending(&mut shard, 2);
    let read = done.iter().find(|(reply, _)| *reply == 8).unwrap();
    assert!(read_done(&read.1).batch_count >= 1);
    assert_eq!(shard.missed, []);
}

#[test]
fn a_look_at_what_is_under_way_does_not_wait_for_it() {
    let (_, mut shard) = slow_shard(3);
    shard.submit(write_to(P), 1).unwrap();
    assert_eq!(turn(&mut shard, 0), NONE);
    assert!(!block_on(shard.try_resume()));
    assert!(!block_on(shard.try_resume()));
    assert!(block_on(shard.try_resume()));
    assert_eq!(turn(&mut shard, 0), [1]);
}
