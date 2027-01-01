// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A shard with one partition whose stream has subscriptions, and consumers
//! that take what they get apart.

use std::collections::BTreeSet;
use std::num::{NonZeroU32, NonZeroU64};

use deras_core::members::Timeouts;
use deras_core::share::Retry;
use deras_core::share::journal::Reason;
use deras_io::mem::{MemFs, block_on};
use deras_meta::{Explicit, StreamSettings};
use deras_proto::StreamUid;
use deras_proto::api::{Acks, ConsumerPlace, Delivery};
use deras_proto::batch::{self, BatchBuilder, BatchEncoder, Decoded, Header, NewRecord, Seal};
use deras_proto::subject::Pattern;
use deras_storage::{LogConfig, Partition, PartitionConfig, SegmentCache, SegmentCacheConfig};

use super::*;
use crate::engine::budget::Claim;
use crate::engine::data::{DataConfig, DataOp, EraseOp, OpenPartition, Partitions, ProduceOp};
use crate::engine::view::{Offsets, PartitionView, Standings};
use share::GroupConfig;
use share::Settlement;

mod team;

const P: PartitionUid = PartitionUid::new(0x88);
const DLQ: PartitionUid = PartitionUid::new(0x99);
const SUB: SubscriptionUid = SubscriptionUid::new(5);
const OTHER: SubscriptionUid = SubscriptionUid::new(6);
const WALL: i64 = 1_700_000_000_000;
const MAX_BATCH: u32 = 2 << 20;

/// A new file costs memory for all that it allocates ahead.
fn log_config() -> LogConfig {
    let mut config = LogConfig::DEFAULT;
    config.segment.preallocate_bytes = 64 << 10;
    config.segment.limits.max_batch_len = MAX_BATCH;
    config
}

fn at(ms: u64) -> Instant {
    Instant::from_nanos(ms * 1_000_000)
}

fn subscription(uid: SubscriptionUid, config: GroupConfig) -> SubscriptionView {
    SubscriptionView {
        uid,
        name: format!("work-{}", uid.get()),
        epoch: 1,
        filter: None,
        start: Start::Earliest,
        explicit: Explicit::default(),
        config,
        timeouts: Timeouts::DEFAULT,
        standings: vec![Arc::new(Standings::default())],
        members: Arc::default(),
    }
}

fn shared() -> SubscriptionView {
    subscription(SUB, GroupConfig::DEFAULT)
}

fn with(change: impl FnOnce(&mut GroupConfig)) -> SubscriptionView {
    let mut config = GroupConfig::DEFAULT;
    change(&mut config);
    subscription(SUB, config)
}

fn stream(settings: StreamSettings, subscriptions: Vec<SubscriptionView>) -> Arc<StreamView> {
    let partition = PartitionView {
        uid: P,
        index: 0,
        hash_first: 0,
        hash_last: u64::MAX,
        shard: deras_proto::ShardId::new(0),
        offsets: Arc::new(Offsets::new()),
    };
    Arc::new(StreamView {
        uid: StreamUid::new(1),
        name: "orders".into(),
        epoch: 1,
        subjects: vec![Pattern::new("orders.>").unwrap()],
        explicit: Explicit::default(),
        settings,
        limits: Arc::default(),
        partitions: vec![partition],
        subscriptions: subscriptions.into_iter().map(Arc::new).collect(),
        dead_letters: vec![DLQ],
    })
}

/// A message as a consumer got it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Got {
    offset: u64,
    attempt: u32,
    deliveries: u32,
    value: String,
}

/// The node, its disk, and what its clients got.
struct World {
    fs: MemFs,
    shard: Partitions<MemFs, u32>,
    stream: Arc<StreamView>,
    now: u64,
    /// Of the messages published.
    subject: &'static str,
    /// What consumers that attach are ordered by.
    number: Option<u64>,
    config: DataConfig,
    done: Vec<(u32, Done)>,
}

impl World {
    fn new(subscriptions: Vec<SubscriptionView>) -> Self {
        Self::on(
            DataConfig::small(),
            StreamSettings::default(),
            subscriptions,
        )
    }

    fn on(
        config: DataConfig,
        settings: StreamSettings,
        subscriptions: Vec<SubscriptionView>,
    ) -> Self {
        let fs = MemFs::new();
        block_on(async {
            let mut tail = TailCache::new(0);
            fs.create_dir(Path::new("p")).await.unwrap();
            let config = PartitionConfig::new(log_config(), config.producers);
            let created = Partition::create(fs.clone(), "p", P, config, WALL, &mut tail).await;
            created.unwrap().close(at(0), &mut tail).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
        });
        let shard = Partitions::new(fs.clone(), config).unwrap();
        let mut world = Self {
            fs,
            shard,
            stream: stream(settings, subscriptions),
            now: 0,
            subject: "orders.eu",
            number: None,
            config,
            done: Vec::new(),
        };
        world.open();
        world
    }

    fn open(&mut self) {
        let open = OpenPartition {
            uid: P,
            dir: "p".into(),
            log: log_config(),
            stream: Arc::clone(&self.stream),
            offsets: Arc::new(Offsets::new()),
        };
        block_on(self.shard.open(open, self.wall(), at(self.now))).unwrap();
    }

    fn wall(&self) -> i64 {
        WALL + i64::try_from(self.now).unwrap()
    }

    /// The node dies and starts again on what the disk has.
    fn crash(&mut self) {
        self.fs.crash();
        self.shard = Partitions::new(self.fs.clone(), self.config).unwrap();
        self.done.clear();
        self.open();
    }

    fn submit(&mut self, op: DataOp, reply: u32) {
        self.shard.submit(op, reply).unwrap();
        self.run();
    }

    /// Steps until nothing is left to do now.
    fn run(&mut self) {
        for _ in 0..1000 {
            if !self.shard.has_work(at(self.now)) {
                if !self.shard.reads_files() {
                    return;
                }
                block_on(self.shard.resumable());
            }
            block_on(self.shard.step(at(self.now), self.wall()));
            self.done.extend(self.shard.take_done());
        }
        panic!("the shard never rests: {:?}", self.done);
    }

    /// Time passes, with every deadline met.
    fn wait(&mut self, ms: u64) {
        let until = self.now + ms;
        while let Some(next) = self.shard.next_request_deadline() {
            let next = next.as_nanos().div_ceil(1_000_000);
            if next > until {
                break;
            }
            self.now = self.now.max(next);
            self.run();
        }
        self.now = until;
        self.run();
    }

    fn publish(&mut self, values: &[&str]) {
        self.publish_as(values, None, &[]);
    }

    fn publish_as(&mut self, values: &[&str], key: Option<&str>, more: &[Header<'_>]) {
        assert_eq!(self.try_publish(values, key, more), None);
    }

    /// One batch with a message for each value.
    fn try_publish(
        &mut self,
        values: &[&str],
        key: Option<&str>,
        more: &[Header<'_>],
    ) -> Option<Failure> {
        let mut builder = BatchBuilder::new();
        for value in values {
            let headers = [Header {
                key: batch::reserved::SUBJECT,
                value: Some(self.subject.as_bytes()),
            }];
            let record = NewRecord {
                timestamp_ms: self.wall(),
                key: key.map(str::as_bytes),
                value: Some(value.as_bytes()),
            };
            let headers: Vec<_> = headers.iter().chain(more).copied().collect();
            builder.push(&record, headers.iter().copied()).unwrap();
        }
        let seal = Seal {
            partition_uid: P,
            compression: batch::Compression::None,
            producer: None,
        };
        let batches = builder.finish(&seal, &mut BatchEncoder::new()).unwrap();
        self.submit(
            DataOp::Produce(ProduceOp {
                partition: P,
                acks: Acks::Quorum,
                batches,
                claim: Claim::none(),
                count: 1,
                expect: None,
            }),
            99,
        );
        let answer = |(_, done): &(u32, Done)| matches!(done, Done::Produced(_));
        let at = self.done.iter().position(answer).unwrap();
        match self.done.remove(at).1 {
            Done::Produced(done) => done.failure,
            _ => unreachable!("it was just looked for"),
        }
    }

    /// Attaches a consumer that locks for ten seconds.
    fn consume(&mut self, id: u32, records: u32) -> Result<(), ErrorCode> {
        self.consume_of(SUB, id, records)
    }

    fn consume_of(
        &mut self,
        subscription: SubscriptionUid,
        id: u32,
        records: u32,
    ) -> Result<(), ErrorCode> {
        let op = self.attachment(subscription, id, records);
        self.submit(DataOp::Consume(op), id);
        let answer = self
            .done
            .iter()
            .position(|(reply, done)| *reply == id && matches!(done, Done::Consuming(_)));
        let Done::Consuming(result) = self.done.remove(answer.unwrap()).1 else {
            unreachable!("it was just looked for");
        };
        result.map_err(|failure| failure.code)
    }

    fn attachment(&self, subscription: SubscriptionUid, id: u32, records: u32) -> ConsumeOp {
        ConsumeOp {
            partition: P,
            subscription,
            id: SubscriptionId(id.into()),
            records,
            bytes: 1 << 30,
            lock: Duration::from_secs(10),
            number: self.number,
        }
    }

    /// What a consumer got since it last looked.
    fn got(&mut self, id: u32) -> Vec<Got> {
        let mut got = Vec::new();
        for (_, done) in self.done.extract_if(.., |(reply, done)| {
            *reply == id && matches!(done, Done::Handed(_))
        }) {
            let Done::Handed(handed) = done else {
                unreachable!("only those are taken");
            };
            got.extend(open_push(&handed));
        }
        got
    }

    /// The offsets of what a consumer got.
    fn offsets(&mut self, id: u32) -> Vec<u64> {
        self.got(id).iter().map(|got| got.offset).collect()
    }

    fn settle(&mut self, offset: u64, count: u64, attempt: u32, how: How) -> Vec<Range> {
        let done = self.try_settle(offset, count, attempt, how);
        assert_eq!(done.failure, None);
        done.lost
    }

    fn settlement(offset: u64, count: u64, attempt: u32, how: How) -> DataOp {
        let settlement = Settlement {
            range: Range {
                base: offset,
                last: offset + count - 1,
            },
            attempt,
            how,
        };
        let op = SettleOp {
            partition: P,
            subscription: SUB,
            settlements: vec![settlement],
            capacity: None,
            answered: true,
        };
        DataOp::Settle(op)
    }

    fn try_settle(&mut self, offset: u64, count: u64, attempt: u32, how: How) -> SettleDone {
        let op = Self::settlement(offset, count, attempt, how);
        self.submit(op, 77);
        let at = self
            .done
            .iter()
            .position(|(reply, _)| *reply == 77)
            .unwrap();
        let Done::Settled(done) = self.done.remove(at).1 else {
            panic!("a settlement is answered as one");
        };
        done
    }

    fn purge(&mut self, to: Start) -> Result<u64, ErrorCode> {
        let op = PurgeOp {
            partition: P,
            subscription: SUB,
            to,
        };
        self.submit(DataOp::Purge(op), 0);
        let answered = |(_, done): &(u32, Done)| matches!(done, Done::Settled(_));
        let at = self.done.iter().position(answered).unwrap();
        let Done::Settled(answer) = self.done.remove(at).1 else {
            unreachable!("it was just looked for");
        };
        match answer.failure {
            Some(failure) => Err(failure.code),
            None => Ok(answer.purged),
        }
    }

    fn leave(&mut self, id: u32, releases: bool) {
        let op = DataOp::Leave {
            partition: P,
            id: SubscriptionId(id.into()),
            releases,
        };
        self.submit(op, 0);
    }

    fn standing(&self) -> Standing {
        self.stream.subscriptions[0].standings[0].get()
    }

    fn follow(&mut self, subscriptions: Vec<SubscriptionView>) -> Result<(), Failure> {
        self.stream = stream(self.stream.settings, subscriptions);
        let (now, wall) = (at(self.now), self.wall());
        let result = block_on(self.shard.share(P, &self.stream, now, wall));
        self.done.extend(self.shard.take_done());
        self.run();
        result
    }

    fn ended(&mut self, id: u32) -> Option<ErrorCode> {
        let at = self
            .done
            .iter()
            .position(|(reply, done)| *reply == id && matches!(done, Done::Ended(_)))?;
        match self.done.remove(at).1 {
            Done::Ended(failure) => Some(failure.code),
            _ => None,
        }
    }
}

/// Reads a push, and checks that its batches hold what it lists.
fn open_push(handed: &HandedDone) -> Vec<Got> {
    assert_eq!(handed.partition, P);
    let mut listed = handed.deliveries.iter().flat_map(|delivery: &Delivery| {
        let base = delivery.base_offset.get();
        (base..base + u64::from(delivery.count)).map(|at| (at, *delivery))
    });
    let mut got = Vec::new();
    let mut rest = &handed.data[..];
    let mut batches = 0;
    let mut scratch = Vec::new();
    while !rest.is_empty() {
        let Decoded::Batch(view, len) = batch::decode(rest, P, &Limits::DEFAULT).unwrap() else {
            panic!("a push holds whole batches");
        };
        for record in view.records(&mut scratch, &Limits::DEFAULT).unwrap() {
            let record = record.unwrap();
            let offset = view.base_offset().get() + u64::try_from(record.offset_delta).unwrap();
            let (at, delivery) = listed.next().unwrap();
            assert_eq!(at, offset, "the list says what the batches hold");
            got.push(Got {
                offset,
                attempt: delivery.attempt,
                deliveries: delivery.deliveries,
                value: String::from_utf8(record.value.unwrap().to_vec()).unwrap(),
            });
        }
        batches += 1;
        rest = &rest[len..];
    }
    assert_eq!(listed.next(), None);
    assert_eq!(handed.batch_count, batches);
    got
}

fn one(offset: u64, attempt: u32, value: &str) -> Got {
    Got {
        offset,
        attempt,
        deliveries: attempt,
        value: value.into(),
    }
}

#[test]
fn messages_go_out_once_and_are_done_with_their_ack() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b"]);
    world.consume(1, 100).unwrap();
    assert_eq!(world.got(1), [one(0, 1, "a"), one(1, 1, "b")]);
    world.publish(&["c"]);
    assert_eq!(world.got(1), [one(2, 1, "c")], "as it comes");
    assert_eq!(world.settle(0, 2, 1, How::Ack), []);
    let left = world.settle(1, 2, 1, How::Ack);
    assert_eq!(left, [Range::one(1)], "an ack counts once");
    let standing = world.standing();
    assert_eq!((standing.oldest, standing.backlog), (3, 0));
    assert_eq!((standing.in_flight, standing.consumers), (0, 1));
    world.wait(60_000);
    assert_eq!(world.got(1), []);
}

#[test]
fn a_consumer_gets_as_much_as_it_holds() {
    let mut world = World::new(vec![shared()]);
    world.consume(1, 3).unwrap();
    world.publish(&["a", "b", "c", "d", "e"]);
    assert_eq!(world.offsets(1), [0, 1, 2]);
    assert_eq!(world.standing().backlog, 5);
    world.settle(1, 1, 1, How::Ack);
    assert_eq!(world.offsets(1), [3]);
    // With more room, the rest.
    let op = SettleOp {
        partition: P,
        subscription: SUB,
        settlements: Vec::new(),
        capacity: Some((SubscriptionId(1), 10, 1 << 30)),
        answered: false,
    };
    world.submit(DataOp::Settle(op), 5);
    assert_eq!(world.offsets(1), [4]);
    assert!(world.done.iter().all(|(reply, _)| *reply != 5), "silent");
}

#[test]
fn consumers_share_the_messages_and_hear_that_more_wait() {
    let mut world = World::new(vec![shared()]);
    world.consume(1, 2).unwrap();
    world.consume(2, 2).unwrap();
    world.publish(&["a", "b", "c", "d", "e"]);
    let ready: Vec<_> = world
        .done
        .iter()
        .filter_map(|(_, done)| match done {
            Done::Handed(handed) => Some(handed.ready),
            _ => None,
        })
        .collect();
    assert_eq!(ready, [1, 1], "one message waits");
    let mut all = world.offsets(1);
    assert_eq!(all.len(), 2);
    all.extend(world.offsets(2));
    all.sort_unstable();
    assert_eq!(all, [0, 1, 2, 3]);
    // One that has nothing yet is told as well, once.
    world.consume(3, 0).unwrap();
    let notices = |world: &mut World| {
        let handed = world.done.extract_if(.., |(reply, _)| *reply == 3);
        handed.count()
    };
    assert_eq!(notices(&mut world), 1);
    world.wait(1000);
    assert_eq!(notices(&mut world), 0);
    world.publish(&["f"]);
    assert!(
        world.done.is_empty(),
        "nor are the others: {:?}",
        world.done
    );
    // Unless its room changed: it may have thought that none wait.
    let op = SettleOp {
        partition: P,
        subscription: SUB,
        settlements: Vec::new(),
        capacity: Some((SubscriptionId(3), 0, 1 << 30)),
        answered: false,
    };
    world.submit(DataOp::Settle(op), 5);
    assert_eq!(notices(&mut world), 1);
    // And once more when all of them are taken.
    world.consume(4, 10).unwrap();
    let ready = |done: &[(u32, Done)]| {
        let full = done.iter().filter(|(reply, _)| *reply < 4);
        let handed = full.filter_map(|(_, done)| match done {
            Done::Handed(handed) => Some((handed.batch_count, handed.ready)),
            _ => None,
        });
        handed.collect::<Vec<_>>()
    };
    assert_eq!(ready(&world.done), [(0, 0); 3]);
    world.done.clear();
    world.wait(1000);
    assert_eq!(ready(&world.done), []);
}

#[test]
fn consumers_with_a_number_hear_where_they_stand() {
    /// What the latest push to each of the consumers said.
    fn places(world: &mut World) -> [Option<ConsumerPlace>; 4] {
        let done = core::mem::take(&mut world.done);
        [1, 2, 3, 4].map(|id| {
            let pushed = done.iter().rev().find(|(reply, _)| *reply == id);
            match pushed {
                Some((_, Done::Handed(handed))) => handed.place,
                _ => None,
            }
        })
    }
    let of = |consumers, place| Some(ConsumerPlace::new(consumers, place));
    for mode in [Mode::Shared, Mode::Failover] {
        let mut world = World::new(vec![with(|config| config.mode = mode)]);
        for (id, number) in [(1, Some(30)), (2, None), (3, Some(10)), (4, Some(20))] {
            world.number = number;
            world.consume(id, 1).unwrap();
        }
        world.publish(&["a", "b", "c", "d", "e", "f", "g"]);
        if mode == Mode::Failover {
            assert_eq!(places(&mut world), [None; 4], "one has all of them");
            continue;
        }
        assert_eq!(places(&mut world), [of(3, 2), None, of(3, 0), of(3, 1)]);
        world.leave(3, false);
        for offset in 0..4 {
            world.settle(offset, 1, 1, How::Ack);
        }
        assert_eq!(places(&mut world), [of(2, 1), None, None, of(2, 0)]);
    }
}

#[test]
fn a_lock_that_runs_out_gives_the_message_to_another() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), [one(0, 1, "a")]);
    world.consume(2, 10).unwrap();
    world.wait(9_999);
    assert_eq!(world.got(2), []);
    assert_eq!(world.settle(0, 1, 1, How::Touch(None)), []);
    world.wait(9_999);
    assert_eq!(world.got(2), [], "it asked for more time");
    world.leave(1, false);
    world.wait(1);
    assert_eq!(world.got(2), [one(0, 2, "a")]);
    assert_eq!(world.settle(0, 1, 1, How::Ack), [Range::one(0)]);
    assert_eq!(world.settle(0, 1, 2, How::Ack), []);
}

#[test]
fn a_consumer_that_leaves_in_order_gives_back_what_it_holds() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    world.leave(1, true);
    world.consume(2, 10).unwrap();
    let got = world.got(2);
    assert_eq!((got[0].attempt, got[0].deliveries), (2, 1), "uncounted");
}

/// Messages that a purge took go to nobody, also when a consumer has them
/// already and they only wait for their turn to be sent.
#[test]
fn messages_that_a_purge_took_go_to_nobody() {
    let all = |world: &mut World, id| {
        let mut offsets = Vec::new();
        while let Some(next) = Some(world.offsets(id)).filter(|next| !next.is_empty()) {
            offsets.extend(next);
            world.run();
        }
        offsets
    };
    let cases = [(4, vec![4, 5, 6]), (5, vec![5, 6])];
    for ((below, rest), at_once) in cases
        .iter()
        .zip([true; 2])
        .chain(cases.iter().zip([false; 2]))
    {
        let (below, attempt) = (*below, if at_once { 2 } else { 1 });
        let mut config = DataConfig::small();
        // Less than a batch: each push brings one.
        config.max_push_bytes = 1;
        let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
        world.publish(&["a"]);
        world.publish(&["b"]);
        world.subject = "orders.us";
        world.publish(&["c", "d"]);
        world.publish(&["e", "f", "g"]);
        if at_once {
            // From one that gives them back; otherwise batch by batch.
            world.consume(1, 10).unwrap();
            assert_eq!(all(&mut world, 1).len(), 7);
            world.leave(1, true);
        }
        // Two pushes are on their way, and the others wait until they are
        // sent.
        world.consume(2, 10).unwrap();
        let erase = EraseOp {
            partition: P,
            to: Position::Offset(Offset::new(below)),
            pattern: Some(Pattern::new("orders.us").unwrap()),
        };
        world.submit(DataOp::Erase(erase), 5);
        let offsets = all(&mut world, 2);
        assert_eq!(offsets, [&[0, 1], &rest[..]].concat(), "below {below}");
        let left = rest.len() as u64;
        assert_eq!(world.standing().backlog, 2 + left);
        assert_eq!(world.settle(rest[0], left, attempt, How::Ack), []);
        assert_eq!(world.settle(0, 2, attempt, How::Ack), []);
        assert_eq!(world.standing().backlog, 0);
    }
}

#[test]
fn what_never_left_is_given_back_when_the_connection_breaks() {
    let mut config = DataConfig::small();
    config.max_push_bytes = 1;
    let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
    for value in ["a", "b", "c", "d"] {
        world.publish(&[value]);
    }
    world.consume(1, 10).unwrap();
    // Two pushes are on their way, and the others wait until they are sent.
    let held: Vec<_> = world
        .done
        .extract_if(.., |(reply, _)| *reply == 1)
        .collect();
    assert_eq!(held.len(), 1, "{held:?}");
    world.leave(1, false);
    world.consume(2, 10).unwrap();
    drop(held);
    world.run();
    let mut offsets = Vec::new();
    while let Some(next) = Some(world.offsets(2)).filter(|next| !next.is_empty()) {
        offsets.extend(next);
        world.run();
    }
    assert_eq!(offsets, [1, 2, 3]);
}

#[test]
fn a_restart_keeps_what_was_settled_and_counts_what_was_out() {
    let mut world = World::new(vec![with(|config| config.max_deliveries = 2)]);
    world.publish(&["a", "b", "c", "d"]);
    world.consume(1, 3).unwrap();
    assert_eq!(world.offsets(1), [0, 1, 2]);
    world.settle(1, 1, 1, How::Ack);
    assert_eq!(world.offsets(1), [3]);
    world.crash();
    let standing = world.standing();
    assert_eq!((standing.oldest, standing.backlog), (0, 3));
    world.consume(1, 10).unwrap();
    let again = [one(0, 2, "a"), one(2, 2, "c"), one(3, 2, "d")];
    assert_eq!(world.got(1), again);
    world.settle(3, 1, 2, How::Ack);
    world.crash();
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), [], "they are out of deliveries");
    let burials: Vec<_> = world.shard.take_burials().collect();
    assert_eq!(burials.len(), 1);
    assert_eq!(burials[0].offsets, [0, 2]);
}

/// Everything the consumer gets of a burial's batch: its value and what the
/// node says of where it comes from.
fn open_burial(burial: &Burial) -> Vec<(String, Vec<(String, String)>)> {
    assert_eq!((burial.from, burial.to), (P, DLQ));
    let Decoded::Batch(view, _) = batch::decode(&burial.batch, DLQ, &Limits::DEFAULT).unwrap()
    else {
        panic!("a burial is one batch");
    };
    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    view.records(&mut Vec::new(), &Limits::DEFAULT)
        .unwrap()
        .map(|record| {
            let record = record.unwrap();
            let headers = record.headers.clone();
            let headers = headers.map(|h| (text(h.key), text(h.value.unwrap())));
            (text(record.value.unwrap_or_default()), headers.collect())
        })
        .collect()
}

#[test]
fn dying_messages_are_copied_until_the_copy_is_written() {
    let mut world = World::new(vec![shared()]);
    let more = [Header {
        key: b"trace",
        value: Some(b"7"),
    }];
    world.publish_as(&["a", "b"], Some("k"), &more);
    world.consume(1, 10).unwrap();
    world.got(1);
    world.settle(1, 1, 1, How::Reject(Some("no such customer".into())));
    let burial = world.shard.take_burials().next().unwrap();
    let copies = open_burial(&burial);
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].0, "b");
    let header = |key: &str| {
        let found = copies[0].1.iter().find(|(name, _)| name == key);
        found.map(|(_, value)| value.as_str())
    };
    assert_eq!(header("trace"), Some("7"));
    assert_eq!(header("__deras.subject"), Some("orders.eu"));
    for (name, value) in [
        ("stream", "orders"),
        ("partition", "0"),
        ("offset", "1"),
        ("subscription", "work-5"),
        ("deliveries", "1"),
        ("reason", "rejected"),
        ("reason-text", "no such customer"),
    ] {
        assert_eq!(header(&format!("x-deras-origin-{name}")), Some(value));
    }
    assert_eq!(world.standing().dying, 1);

    // The copy fails, and is made again, later each time.
    let mut burial = burial;
    for wait in [1000, 2000, 4000] {
        world.submit(burial.done(Some(Failure::busy("busy"))), 0);
        world.wait(wait - 1);
        assert_eq!(world.shard.take_burials().count(), 0);
        world.wait(1);
        burial = world.shard.take_burials().next().unwrap();
        assert_eq!(burial.offsets, [1]);
    }
    world.submit(burial.done(None), 0);
    assert_eq!(world.standing().dying, 0);
    assert_eq!(world.settle(0, 1, 1, How::Ack), []);
    assert_eq!(world.standing().oldest, 2);
    world.crash();
    world.run();
    assert_eq!(world.shard.take_burials().count(), 0);
    let counts = world.shard.shared().next().unwrap();
    assert_eq!((counts.subscription, counts.partition), (SUB, P));
}

#[test]
fn without_a_dead_letter_stream_dying_messages_wait_for_one() {
    let mut world = World::new(vec![shared()]);
    let mut view = Arc::into_inner(stream(StreamSettings::default(), vec![shared()])).unwrap();
    view.dead_letters.clear();
    let view = Arc::new(view);
    world
        .shard
        .update_streams(|_| Some(&view), Instant::from_nanos(world.now * 1_000_000));
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 1, 1, How::Reject(None));
    world.wait(30_000);
    assert_eq!(world.shard.take_burials().count(), 0);
    let mut view = Arc::into_inner(stream(StreamSettings::default(), vec![shared()])).unwrap();
    let subscription = Arc::get_mut(&mut view.subscriptions[0]).unwrap();
    subscription.epoch = 2;
    let view = Arc::new(view);
    world
        .shard
        .update_streams(|_| Some(&view), Instant::from_nanos(world.now * 1_000_000));
    world.run();
    assert_eq!(world.shard.take_burials().count(), 1, "at once");
}

#[test]
fn a_dying_message_that_retention_removes_leaves_nothing_to_do() {
    let mut settings = StreamSettings::default();
    settings.retention_bytes = NonZeroU64::new(1);
    settings.keep_unread = false;
    let mut world = World::on(DataConfig::small(), settings, vec![shared()]);
    let mut view = Arc::into_inner(stream(settings, vec![shared()])).unwrap();
    view.dead_letters.clear();
    let view = Arc::new(view);
    world
        .shard
        .update_streams(|_| Some(&view), Instant::from_nanos(world.now * 1_000_000));
    let large = "z".repeat((1 << 20) - 1000);
    world.publish(&[&large]);
    world.consume(1, 1).unwrap();
    // It waits for a dead-letter stream, and tries again in a while.
    world.settle(0, 1, 1, How::Reject(None));
    for _ in 0..70 {
        world.publish(&[&large]);
    }
    for _ in 0..40 {
        world.now += 1000;
        world.run();
    }
    assert!(world.shard.start_of(P).unwrap().get() > 0);
}

#[test]
fn a_message_that_failed_comes_back_after_its_wait() {
    let schedule = [Duration::from_secs(2), Duration::from_secs(5)];
    let mut world = World::new(vec![with(|config| {
        config.retry = Retry::Schedule(schedule.into());
    })]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    for (attempt, wait) in [(1, 2000), (2, 5000)] {
        assert_eq!(world.got(1), [one(0, attempt, "a")]);
        world.settle(0, 1, attempt, How::Nack(None));
        let standing = world.standing();
        assert_eq!((standing.waiting, standing.backlog), (1, 1));
        world.wait(wait - 1);
        assert_eq!(world.got(1), []);
        world.wait(1);
    }
    assert_eq!(world.got(1), [one(0, 3, "a")]);
    world.settle(0, 1, 3, How::Nack(Some(Duration::ZERO)));
    assert_eq!(world.got(1), [one(0, 4, "a")]);
}

#[test]
fn delayed_and_expiring_messages_keep_their_times_through_a_restart() {
    let mut world = World::new(vec![with(|config| config.dead_letter = false)]);
    let later = batch::reserved::timestamp_value(WALL + 5000);
    let deliver = Header {
        key: batch::reserved::DELIVER_AT,
        value: Some(&later),
    };
    let expire = Header {
        key: batch::reserved::EXPIRES_AT,
        value: Some(&later),
    };
    world.publish_as(&["late"], None, &[deliver]);
    world.publish_as(&["short"], None, &[expire]);
    world.publish(&["plain"]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [1, 2]);
    world.settle(1, 1, 1, How::Release);
    assert_eq!(world.offsets(1), [1], "given back");
    world.crash();
    world.wait(4999);
    assert_eq!(world.standing().waiting, 1);
    world.wait(1);
    world.consume(1, 10).unwrap();
    let mut offsets = world.offsets(1);
    offsets.sort_unstable();
    assert_eq!(offsets, [0, 2], "one is due and one expired");
}

/// Publishes one batch whose messages live until `at`.
fn publish_until(world: &mut World, values: &[&str], at: i64) {
    let ends = batch::reserved::timestamp_value(at);
    let header = Header {
        key: batch::reserved::EXPIRES_AT,
        value: Some(&ends),
    };
    world.publish_as(values, None, &[header]);
}

#[test]
fn a_time_to_live_ends_though_nobody_takes_messages() {
    let mut world = World::new(vec![shared()]);
    publish_until(&mut world, &["a", "b"], WALL + 5000);
    world.publish(&["stays"]);
    publish_until(&mut world, &["c"], WALL + 3000);
    world.wait(2999);
    assert_eq!(world.standing().backlog, 4);
    world.wait(1);
    assert_eq!(
        world.standing().backlog,
        3,
        "behind others that live longer"
    );
    // It holds through a restart, for those that were looked at and those
    // that were not.
    world.crash();
    world.wait(1999);
    assert_eq!(world.standing().backlog, 3);
    world.wait(1);
    let standing = world.standing();
    assert_eq!((standing.backlog, standing.oldest), (1, 2));
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [2]);
}

#[test]
fn a_time_to_live_ends_while_the_subscription_is_paused() {
    let mut world = World::new(vec![with(|config| config.paused = true)]);
    publish_until(&mut world, &["a"], WALL + 1000);
    world.consume(1, 10).unwrap();
    world.wait(1000);
    assert_eq!(world.standing().backlog, 0);
}

#[test]
fn messages_that_nobody_takes_go_to_the_dead_letters_when_they_expire() {
    let mut world = World::new(vec![with(|config| config.dead_letter_expired = true)]);
    publish_until(&mut world, &["a", "b"], WALL + 1000);
    world.wait(999);
    assert_eq!(world.shard.take_burials().count(), 0);
    world.wait(1);
    let mut burials: Vec<_> = world.shard.take_burials().collect();
    assert_eq!(burials.len(), 1);
    let burial = burials.remove(0);
    assert_eq!(burial.offsets, [0, 1]);
    world.submit(burial.done(None), 0);
    let standing = world.standing();
    assert_eq!((standing.dying, standing.backlog), (0, 0));
}

#[test]
fn many_messages_that_expire_together_all_go() {
    // Far more than the group looks ahead, and more than go in one step.
    let mut world = World::new(vec![with(|config| config.max_in_flight = 500)]);
    for _ in 0..50 {
        publish_until(&mut world, &["x"; 200], WALL + 1000);
    }
    world.crash();
    world.wait(1000);
    let standing = world.standing();
    assert_eq!((standing.backlog, standing.oldest), (0, 10_000));
}

#[test]
fn a_queue_without_times_to_live_is_not_read_before_somebody_takes_messages() {
    let looked = |world: &World| world.shard.looked_at_for_tests(P).unwrap();
    let mut world = World::new(vec![shared()]);
    for _ in 0..10 {
        world.publish(&["plain"; 100]);
    }
    world.wait(1000);
    assert_eq!(looked(&world), 0);
    world.crash();
    world.wait(1000);
    assert_eq!(looked(&world), 0);
    // With one in reach it is, as far as the group looks ahead.
    publish_until(&mut world, &["short"], WALL + 60_000);
    assert_eq!(looked(&world), 1001);
}

#[test]
fn a_group_looks_ahead_only_as_far_as_it_has_room() {
    let few = || with(|config| config.max_in_flight = 10);
    // Both where it has to read each message and where it does not.
    for first in [WALL + 60_000, 0] {
        let mut world = World::new(vec![few()]);
        if first == 0 {
            world.publish(&["x"; 400]);
        } else {
            publish_until(&mut world, &["x"; 400], first);
        }
        publish_until(&mut world, &["last"], WALL + 60_000);
        world.wait(1);
        assert_eq!(world.shard.looked_at_for_tests(P), Some(84), "{first}");
    }
}

#[test]
fn a_filter_hides_no_time_to_live_behind_what_it_leaves_out() {
    let mut view = with(|config| config.max_in_flight = 10);
    view.filter = Some(Arc::new(SubjectFilter::parse("orders.us").unwrap()));
    let mut world = World::new(Vec::new());
    for _ in 0..10 {
        world.publish(&["x"; 100]);
    }
    world.subject = "orders.us";
    publish_until(&mut world, &["short"], WALL + 1000);
    world.crash();
    world.follow(vec![view]).unwrap();
    world.wait(1000);
    assert_eq!(world.standing().backlog, 0);
}

#[test]
fn messages_that_wait_take_no_more_memory_than_the_shard_has_for_them() {
    let world = |max_waiting_bytes| {
        let config = DataConfig {
            max_waiting_bytes,
            ..DataConfig::small()
        };
        let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
        let later = batch::reserved::timestamp_value(WALL + 5000);
        let deliver = Header {
            key: batch::reserved::DELIVER_AT,
            value: Some(&later),
        };
        for _ in 0..25 {
            world.publish_as(&["late"; 100], None, &[deliver]);
        }
        world.consume(1, 5000).unwrap();
        world
    };
    assert_eq!(world(2500 * STRAY_BYTES + 1).standing().waiting, 2500);
    assert_eq!(world(1500 * STRAY_BYTES).standing().waiting, 1500);
    // What it may have whatever others do.
    let mut world = world(1);
    assert_eq!(world.standing().waiting, 1000);
    // Once they are due it looks on.
    world.wait(5000);
    let mut got = 0;
    while got < 2500 {
        let offsets = world.offsets(1);
        assert!(!offsets.is_empty(), "{got}");
        for &offset in &offsets {
            world.settle(offset, 1, 1, How::Ack);
        }
        got += offsets.len();
    }
    assert_eq!(world.standing().backlog, 0);
}

#[test]
fn a_message_that_expires_as_it_comes_due_does_not_stop_the_rest() {
    let mut world = World::new(vec![with(|config| config.mode = Mode::Failover)]);
    let soon = batch::reserved::timestamp_value(WALL + 50);
    let expire = Header {
        key: batch::reserved::EXPIRES_AT,
        value: Some(&soon),
    };
    world.publish_as(&["short"], None, &[expire]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [0]);
    world.settle(0, 1, 1, How::Nack(Some(Duration::from_millis(100))));
    world.publish(&["next"]);
    assert_eq!(world.offsets(1), [0; 0], "it waits for the one before");
    world.wait(100);
    assert_eq!(world.offsets(1), [1]);
}

#[test]
fn messages_of_a_key_go_out_in_order_to_one_consumer() {
    let mut world = World::new(vec![with(|config| config.mode = Mode::KeyShared)]);
    world.consume(1, 1).unwrap();
    world.consume(2, 1).unwrap();
    world.publish_as(&["a1", "a2"], Some("a"), &[]);
    world.publish_as(&["b1"], Some("b"), &[]);
    let first = world.got(1);
    let second = world.got(2);
    assert_eq!((first.len(), second.len()), (1, 1));
    let values: BTreeSet<_> = first.iter().chain(&second).map(|got| &got.value).collect();
    assert_eq!(values.into_iter().collect::<Vec<_>>(), ["a1", "b1"]);
    world.settle(2, 1, 1, How::Ack);
    let (one, two) = (world.got(1), world.got(2));
    assert!(one.is_empty() && two.is_empty(), "a2 waits for a1");
    world.settle(0, 1, 1, How::Ack);
    let next: Vec<_> = [world.got(1), world.got(2)].concat();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].value, "a2");
}

#[test]
fn one_consumer_is_active_and_acks_all_before_a_message() {
    let mut world = World::new(vec![with(|config| config.mode = Mode::Failover)]);
    world.consume(1, 10).unwrap();
    world.consume(2, 10).unwrap();
    world.publish(&["a", "b", "c"]);
    assert_eq!(world.offsets(1), [0, 1, 2]);
    assert!(
        world.done.is_empty(),
        "the other stands by: {:?}",
        world.done
    );
    world.settle(1, 1, 1, How::AckThrough);
    world.leave(1, true);
    assert_eq!(world.offsets(2), [2]);

    let mut world = World::new(vec![with(|config| config.mode = Mode::Exclusive)]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.consume(2, 10), Err(ErrorCode::SUBSCRIPTION_IN_USE));

    let mut world = World::new(vec![with(|config| config.max_consumers = 1)]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.consume(2, 10), Err(ErrorCode::TOO_MANY_CONSUMERS));
    world.publish(&["a"]);
    let refused = world.try_settle(0, 1, 1, How::AckThrough).failure;
    assert_eq!(refused.unwrap().code, ErrorCode::INVALID_REQUEST);
}

#[test]
fn a_filter_leaves_messages_out() {
    let mut view = shared();
    view.filter = Some(Arc::new(SubjectFilter::parse("orders.us").unwrap()));
    let mut world = World::new(vec![view, subscription(OTHER, GroupConfig::DEFAULT)]);
    world.publish(&["a", "b"]);
    world.consume(1, 10).unwrap();
    world.consume_of(OTHER, 2, 10).unwrap();
    assert_eq!(world.got(1), []);
    assert_eq!(world.offsets(2), [0, 1]);
    assert_eq!(world.standing().backlog, 0);
}

#[test]
fn groups_follow_the_subscriptions_of_the_stream() {
    let mut world = World::new(Vec::new());
    world.publish(&["a"]);
    assert_eq!(world.consume(1, 10), Err(ErrorCode::UNKNOWN_SUBSCRIPTION));
    let settled = world.try_settle(0, 1, 1, How::Ack).failure;
    assert_eq!(settled.unwrap().code, ErrorCode::UNKNOWN_SUBSCRIPTION);
    let mut late = subscription(OTHER, GroupConfig::DEFAULT);
    late.start = Start::Latest;
    let mut timed = subscription(SubscriptionUid::new(7), GroupConfig::DEFAULT);
    timed.start = Start::Timestamp(WALL + 1000);
    world.follow(vec![shared(), late]).unwrap();
    world.now = 1000;
    world.publish(&["b"]);
    world.now = 2000;
    world.publish(&["c"]);
    let mut late = subscription(OTHER, GroupConfig::DEFAULT);
    late.start = Start::Latest;
    world.follow(vec![shared(), late, timed]).unwrap();
    // Each begins where it began, through a restart too.
    for round in 0..2 {
        for (uid, id, first) in [(SUB, 1, 0), (OTHER, 2, 1), (SubscriptionUid::new(7), 3, 1)] {
            world.consume_of(uid, id, 10).unwrap();
            assert_eq!(world.offsets(id), (first..3).collect::<Vec<_>>(), "{round}");
        }
        world.crash();
    }
    world.consume(1, 10).unwrap();
    world
        .follow(vec![subscription(OTHER, GroupConfig::DEFAULT)])
        .unwrap();
    assert_eq!(world.ended(1), Some(ErrorCode::UNKNOWN_SUBSCRIPTION));
    let (mut tail, segments) = (TailCache::new(0), SegmentCacheConfig::DEFAULT);
    let mut segments = SegmentCache::new(segments).unwrap();
    let journal = &mut world.shard.shares_of(P).unwrap().journal;
    let images = block_on(journal.replay((&mut tail, &mut segments)));
    let mut images = images.unwrap();
    assert!(images.remove(SUB).is_none(), "the journal knows as well");
    assert!(images.remove(OTHER).is_some());
    world.crash();
    // The same name again would be another subscription; the same one starts
    // over, which shows that nothing of it is left.
    world.follow(vec![shared()]).unwrap();
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1)[0], one(0, 1, "a"));
}

#[test]
fn new_settings_apply_at_once() {
    let mut world = World::new(vec![with(|config| config.paused = true)]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), []);
    let mut resumed = shared();
    resumed.epoch = 2;
    world.stream = stream(StreamSettings::default(), vec![resumed]);
    let view = Arc::clone(&world.stream);
    world
        .shard
        .update_streams(|_| Some(&view), Instant::from_nanos(world.now * 1_000_000));
    world.run();
    assert_eq!(world.offsets(1), [0]);
}

#[test]
fn the_journal_keeps_to_a_snapshot_and_what_came_after() {
    let mut world = World::new(vec![shared()]);
    world.consume(1, 1000).unwrap();
    let values = vec!["x"; 100];
    // Each reason is kept until the copy is made, so the journal grows.
    let reason: Box<str> = "y".repeat(256).into();
    let mut most = 0;
    for round in 0..600_u64 {
        world.publish(&values);
        world.got(1);
        let base = round * 100;
        for offset in base..base + 60 {
            let attempt = 1;
            let how = How::Reject(Some(reason.clone()));
            world.settle(offset, 1, attempt, how);
        }
        world.settle(base + 60, 40, 1, How::Ack);
        while let Some(burial) = { world.shard.take_burials().next() } {
            world.submit(burial.done(None), 0);
        }
        let shares = world.shard.shares_of(P).unwrap();
        most = most.max(shares.journal.size_bytes());
    }
    let shares = world.shard.shares_of(P).unwrap();
    assert!(shares.journal.rolls() > 0, "{most}");
    assert!(most < (8 << 20) + (1 << 20), "it stays small: {most}");
    let before = world.standing();
    assert_eq!(before.oldest, 60_000);
    world.crash();
    assert_eq!(world.standing().oldest, 60_000);
}

#[test]
fn retention_waits_for_the_groups_and_can_follow_their_acks() {
    for (keep_unread, delete_acked) in [(true, false), (false, false), (true, true)] {
        let mut settings = StreamSettings::default();
        settings.retention_ms = None;
        settings.retention_bytes = if delete_acked {
            None
        } else {
            NonZeroU64::new(1)
        };
        settings.keep_unread = keep_unread;
        settings.delete_acked = delete_acked;
        let mut world = World::on(DataConfig::small(), settings, vec![shared()]);
        let large = "z".repeat((1 << 20) - 1000);
        for _ in 0..70 {
            world.publish(&[&large]);
        }
        let look = |world: &mut World| {
            for _ in 0..40 {
                world.now += 1000;
                block_on(world.shard.step(at(world.now), world.wall()));
                world.done.extend(world.shard.take_done());
            }
            let route = world.shard.start_of(P);
            route.unwrap().get()
        };
        let start = look(&mut world);
        assert_eq!(start > 0, !keep_unread, "{start}");
        world.consume(1, 100).unwrap();
        let mut offsets = BTreeSet::new();
        for _ in 0..100 {
            let got = world.got(1);
            for got in &got {
                offsets.insert(got.offset);
                world.settle(got.offset, 1, got.attempt, How::Ack);
            }
            if got.is_empty() {
                break;
            }
        }
        assert_eq!(offsets.first(), Some(&start));
        assert_eq!(offsets.len() as u64, 70 - start);
        assert!(look(&mut world) > 0, "nobody needs them any more");
        let removed = world.shard.shared().next().unwrap().counts.dropped;
        let index = Reason::ALL.iter().position(|r| *r == Reason::Removed);
        assert_eq!(removed[index.unwrap()], start);
    }
}

#[test]
fn a_purge_drops_the_messages_before_a_point_for_good() {
    let mut world = World::new(vec![shared()]);
    for now in 0..6 {
        world.now = now * 1000;
        world.publish(&["x"]);
    }
    world.consume(1, 2).unwrap();
    assert_eq!(world.offsets(1), [0, 1]);
    assert_eq!(world.purge(Start::Earliest), Ok(0));
    assert_eq!(world.purge(Start::Timestamp(WALL + 3000)), Ok(3));
    // What was out is nobody's any more, and leaves room for others.
    assert_eq!(
        world.settle(0, 2, 1, How::Ack),
        [Range { base: 0, last: 1 }]
    );
    assert_eq!(world.offsets(1), [3, 4]);
    assert_eq!(world.purge(Start::Latest), Ok(3));
    assert_eq!((world.standing().oldest, world.standing().backlog), (6, 0));
    let dropped = world.shard.shared().next().unwrap().counts.dropped;
    assert_eq!(dropped, [0, 0, 0, 0, 6]);
    world.crash();
    world.publish(&["y"]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [6]);
}

#[test]
fn a_purge_that_is_not_written_down_did_not_happen() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b"]);
    let faults = world.fs.faults();
    faults.fail_next_write(std::io::ErrorKind::StorageFull);
    assert_eq!(world.purge(Start::Latest), Err(ErrorCode::STORAGE_FULL));
    assert_eq!(world.purge(Start::Latest), Err(ErrorCode::STORAGE_FULL));
    world.wait(2000);
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [0, 1]);
    assert_eq!(world.purge(Start::Latest), Ok(2));
    world.follow(Vec::new()).unwrap();
    let gone = world.purge(Start::Latest);
    assert_eq!(gone, Err(ErrorCode::UNKNOWN_SUBSCRIPTION));
}

#[test]
fn a_full_disk_refuses_settlements_and_forgets_nothing() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b"]);
    world.consume(1, 1).unwrap();
    world.fs.set_capacity(Some(world.fs.used_bytes()));
    // What fits in the space the file has already is still taken.
    let mut delivered = 0;
    let failure = (0..10_000).find_map(|_| {
        let got = world.got(1);
        delivered += 1;
        world
            .try_settle(got[0].offset, 1, got[0].attempt, How::Release)
            .failure
    });
    assert_eq!(failure.unwrap().code, ErrorCode::STORAGE_FULL);
    assert_eq!(world.got(1), [], "it was not written down");
    let failure = world.try_settle(0, 1, 1, How::Ack).failure.unwrap();
    assert_eq!(failure.code, ErrorCode::STORAGE_FULL, "the groups rest");
    world.wait(5000);
    assert_eq!(world.got(1), []);
    world.consume(2, 0).unwrap();
    world.leave(2, true);
    world.fs.set_capacity(None);
    world.consume(2, 0).unwrap();
    let failure = world.try_settle(0, 1, 1, How::Ack).failure.unwrap();
    assert_eq!(failure.code, ErrorCode::STORAGE_FULL, "until their time");
    world.leave(2, true);
    world.wait(1000);
    let got = world.got(1);
    assert_eq!((got.len(), got[0].offset), (1, 0));
    world.settle(0, 1, got[0].attempt, How::Ack);
    assert_eq!(world.offsets(1), [1]);
    let counts = world.shard.shared().next().unwrap().counts;
    assert_eq!((counts.delivered, counts.acked), (delivered + 2, 1));
    world.crash();
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [1]);
}

#[test]
fn a_consumer_held_back_goes_on_if_its_push_is_sent_during_a_commit() {
    let mut config = DataConfig::small();
    config.max_push_bytes = 1;
    let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
    for value in ["a", "b", "c", "d"] {
        world.publish(&[value]);
    }
    world.consume(1, 10).unwrap();
    let reader = DataOp::Subscribe(SubscribeOp {
        partition: P,
        id: SubscriptionId(5),
        position: Position::Earliest,
        filter: None,
        records: 100,
        bytes: 1 << 20,
        group: None,
    });
    world.submit(reader, 5);
    let held = core::mem::take(&mut world.done);
    let pushes = |to, done: &[(u32, Done)]| {
        let is_push = |done: &Done| matches!(done, Done::Pushed(_) | Done::Handed(_));
        done.iter()
            .filter(|(reply, done)| *reply == to && is_push(done))
            .count()
    };
    assert_eq!(
        (pushes(1, &held), pushes(5, &held)),
        (1, 1),
        "the rest waits for these"
    );

    // Only the journal is written, and not the log that both read.
    world.fs.faults().slow_syncs(1000);
    let settle = World::settlement(0, 1, 1, How::Ack);
    world.shard.submit(settle, 9).unwrap();
    block_on(world.shard.turn(at(world.now), world.wall()));
    drop(held);
    block_on(world.shard.turn(at(world.now), world.wall()));
    assert_eq!(world.shard.take_done().count(), 0, "the partition is away");
    world.run();
    assert_eq!((pushes(1, &world.done), pushes(5, &world.done)), (1, 1));
}

#[test]
fn nothing_leaves_while_it_waits_for_its_turn_to_be_written() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [0]);
    world.shard.limit_commits(0);
    let settle = World::settlement(0, 1, 1, How::Ack);
    world.shard.submit(settle, 9).unwrap();
    block_on(world.shard.turn(at(world.now), world.wall()));
    assert_eq!(world.shard.take_done().count(), 0);
    world.shard.limit_commits(1);
    block_on(world.shard.step(at(world.now), world.wall()));
    let done: Vec<_> = world.shard.take_done().collect();
    assert!(matches!(done[..], [(9, Done::Settled(_))]), "{done:?}");
}

#[test]
fn what_was_about_to_leave_when_the_disk_filled_up_leaves_once() {
    let mut config = DataConfig::small();
    config.max_push_bytes = 1;
    let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
    for value in ["a", "b", "c", "d"] {
        world.publish(&[value]);
    }
    world.consume(1, 10).unwrap();
    let held: Vec<_> = world
        .done
        .extract_if(.., |(reply, _)| *reply == 1)
        .collect();
    assert_eq!(held.len(), 1, "the others wait until it is sent");
    let faults = world.fs.faults();
    faults.fail_next_write(std::io::ErrorKind::StorageFull);
    // It is handed out again in the step that fails, and once more later.
    assert!(world.try_settle(0, 1, 1, How::Release).failure.is_some());
    assert_eq!(world.got(1), [], "the groups rest");
    world.wait(2000);
    drop(held);
    world.run();
    let mut offsets = Vec::new();
    while let Some(next) = Some(world.offsets(1)).filter(|next| !next.is_empty()) {
        offsets.extend(next);
        world.run();
    }
    assert_eq!(offsets, [0, 1, 2, 3]);
}

#[test]
fn what_was_handed_out_and_not_written_down_leaves_once() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b"]);
    let faults = world.fs.faults();
    faults.fail_next_write(std::io::ErrorKind::StorageFull);
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), []);
    world.wait(10_000);
    let pushes: Vec<_> = world
        .done
        .iter()
        .filter_map(|(_, done)| match done {
            Done::Handed(handed) => Some((handed.batch_count, handed.deliveries.len())),
            _ => None,
        })
        .collect();
    assert_eq!(pushes, [(1, 1)], "one push, with one run of deliveries");
    assert_eq!(world.got(1), [one(0, 1, "a"), one(1, 1, "b")]);
}

#[test]
fn what_going_back_drops_is_counted_once() {
    let mut world = World::new(vec![with(|config| {
        config.max_deliveries = 1;
        config.dead_letter = false;
    })]);
    world.publish(&["a"]);
    world.consume(1, 1).unwrap();
    let full = |world: &World| {
        let faults = world.fs.faults();
        faults.fail_next_write(std::io::ErrorKind::StorageFull);
    };
    // Its only delivery is written and its ack is not, so the group goes
    // back and drops it. The snapshot after that finds no room either.
    full(&world);
    let refused = world.try_settle(0, 1, 1, How::Ack).failure.unwrap();
    assert_eq!(refused.code, ErrorCode::STORAGE_FULL);
    full(&world);
    world.wait(10_000);
    let counts = world.shard.shared().next().unwrap().counts;
    let index = Reason::ALL.iter().position(|r| *r == Reason::MaxDeliveries);
    assert_eq!((counts.dropped[index.unwrap()], counts.acked), (1, 0));
}

#[test]
fn a_journal_with_no_room_is_made_once_there_is_some() {
    let mut world = World::new(Vec::new());
    world.publish(&["a", "b"]);
    world.fs.set_capacity(Some(world.fs.used_bytes()));
    let refused = world.follow(vec![shared()]).unwrap_err();
    assert_eq!(refused.code, ErrorCode::STORAGE_FULL, "{refused:?}");
    assert!(refused.retry_after_ms.is_some());
    let standing = world.standing();
    assert_eq!((standing.oldest, standing.backlog), (0, 2), "all may wait");
    assert_eq!(world.consume(1, 10), Err(ErrorCode::STORAGE_FULL));
    world.fs.set_capacity(None);
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [0, 1]);
}

#[test]
fn without_a_journal_all_that_the_log_has_may_wait() {
    let mut settings = StreamSettings::default();
    settings.retention_bytes = NonZeroU64::new(1);
    let mut world = World::on(DataConfig::small(), settings, Vec::new());
    let large = "z".repeat((1 << 20) - 1000);
    for _ in 0..40 {
        world.publish(&[&large]);
    }
    world.wait(60_000);
    let start = world.shard.start_of(P).unwrap().get();
    assert!(start > 0, "old messages went");
    world.fs.set_capacity(Some(world.fs.used_bytes()));
    world.follow(vec![shared()]).unwrap_err();
    let standing = world.standing();
    assert_eq!((standing.oldest, standing.backlog), (start, 40 - start));
}

#[test]
fn a_crash_while_a_journal_is_made_leaves_none() {
    let mut finished = false;
    for halt in 0..200 {
        for survives in [false, true] {
            let mut world = World::new(Vec::new());
            world.publish(&["a"]);
            world.fs.faults().halt_after(halt);
            let made = world.follow(vec![shared()]).is_ok();
            finished |= made;
            world.fs.crash_with(512, || survives);
            world.shard = Partitions::new(world.fs.clone(), world.config).unwrap();
            world.open();
            world.done.clear();
            world.consume(1, 10).unwrap();
            assert_eq!(world.offsets(1), [0], "after {halt} changes");
        }
        if finished {
            return;
        }
    }
    panic!("the journal was never made");
}

#[test]
fn a_journal_that_lost_its_files_is_not_started_over() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    block_on(async {
        let dir = Path::new("p/share");
        for name in world.fs.list(dir).await.unwrap() {
            world.fs.remove(&dir.join(name)).await.unwrap();
        }
        world.fs.sync_dir(dir).await.unwrap();
    });
    world.crash();
    assert_eq!(world.consume(1, 10), Err(ErrorCode::STORAGE_ERROR));
}

#[test]
fn a_journal_that_cannot_be_written_ends_the_consumers_alone() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    world.got(1);
    world.fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    let failure = world.try_settle(0, 1, 1, How::Ack).failure.unwrap();
    assert_eq!(failure.code, ErrorCode::STORAGE_ERROR);
    assert_eq!(world.ended(1), Some(ErrorCode::STORAGE_ERROR));
    assert_eq!(world.shard.take_notices().count(), 1);
    assert_eq!(world.consume(1, 10), Err(ErrorCode::STORAGE_ERROR));
    world.publish(&["b"]);
    world.crash();
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), [one(0, 2, "a"), one(1, 1, "b")]);
}

#[test]
fn a_journal_that_does_not_read_is_left_alone_and_the_partition_served() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 1, 1, How::Ack);
    let names = block_on(world.fs.list(Path::new("p/share"))).unwrap();
    let log = names
        .iter()
        .find(|name| name.to_string_lossy().ends_with(".log"));
    let log = Path::new("p/share").join(log.unwrap());
    // Inside the first batch, which is the snapshot all others follow.
    let flip = |world: &World| assert!(world.fs.faults().flip_bit(&log, 4096 + 100, 3));
    flip(&world);
    world.crash();
    let notices: Vec<_> = world.shard.take_notices().collect();
    assert!(
        notices
            .iter()
            .any(|notice| notice.to_string().contains("subscriptions are not served")),
        "{notices:?}"
    );
    assert_eq!(world.consume(1, 10), Err(ErrorCode::STORAGE_ERROR));
    let settled = world.try_settle(0, 1, 1, How::Ack).failure;
    assert_eq!(settled.unwrap().code, ErrorCode::STORAGE_ERROR);
    world.publish(&["b"]);
    flip(&world);
    world.crash();
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), [one(1, 1, "b")], "it knows of the ack");
}

/// A partition with three batches of one message each that are read from
/// the disk every time.
fn three_on_disk() -> World {
    let mut config = DataConfig::small();
    config.tail_cache_bytes = 0;
    config.segment_cache.capacity_bytes = 0;
    let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
    for value in ["a", "b", "c"] {
        world.publish(&[value]);
    }
    world
}

/// Damages the first batch of the partition.
fn damage_first(world: &World) {
    let names = block_on(world.fs.list(Path::new("p"))).unwrap();
    let log = names
        .iter()
        .find(|name| name.to_string_lossy().ends_with(".log"));
    let log = Path::new("p").join(log.unwrap());
    assert!(world.fs.faults().flip_bit(&log, 4096 + 100, 0));
}

fn dropped(world: &World) -> u64 {
    let counts = world.shard.shared().next().unwrap().counts;
    counts.dropped.iter().sum()
}

#[test]
fn messages_the_disk_damaged_are_passed_over() {
    let mut world = three_on_disk();
    damage_first(&world);
    world.consume(1, 10).unwrap();
    assert_eq!(world.got(1), [one(1, 1, "b"), one(2, 1, "c")]);
    assert_eq!(dropped(&world), 1);
    assert_eq!(world.shard.take_notices().count(), 1, "the damage is told");
}

#[test]
fn messages_damaged_while_they_were_out_hold_up_no_others() {
    let mut world = three_on_disk();
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [0, 1, 2]);
    damage_first(&world);
    world.shard.forget_reads(P);
    // The group knows them all, so only the delivery finds out.
    world.leave(1, true);
    world.consume(2, 10).unwrap();
    assert_eq!(world.offsets(2), [1, 2], "at once");
    assert_eq!(dropped(&world), 1);
    assert_eq!(world.shard.take_notices().count(), 1, "the damage is told");
}

#[test]
fn what_cannot_be_read_is_passed_even_if_it_holds_no_offset() {
    assert_eq!(past(5, Offset::new(9)), 9);
    assert_eq!(past(5, Offset::new(5)), 6);
    assert!(has_all(3, 5, 3) && has_all(0, 0, 1));
    assert!(!has_all(3, 5, 2) && !has_all(3, 5, 4));
}

#[test]
fn counts_add_up_one_by_one() {
    let mut counts = Counts::default();
    (counts.delivered, counts.redelivered) = (1, 7);
    (counts.acked, counts.locks_lost) = (3, 4);
    counts.dropped[1] = 5;
    let mut sum = counts;
    add_counts(&mut sum, &counts);
    let expected = (2, 14, 6, 8);
    let got = (sum.delivered, sum.redelivered, sum.acked, sum.locks_lost);
    assert_eq!((got, sum.dropped[1]), (expected, 10));
}

#[test]
fn groups_at_rest_ask_for_nothing() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 1, 1, How::Ack);
    let now = at(world.now);
    let shares = world.shard.shares_of(P).unwrap();
    assert!(!shares.is_due(now) && !shares.wants_commit(now) && !shares.is_unfinished());
}

#[test]
fn a_push_that_has_all_leaves_nothing_to_do() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    let op = world.attachment(SUB, 1, 10);
    world.shard.submit(DataOp::Consume(op), 1).unwrap();
    let mut steps = 0;
    while world.got(1).is_empty() {
        block_on(world.shard.step(at(0), WALL));
        world.done.extend(world.shard.take_done());
        steps += 1;
    }
    assert!(!world.shard.has_work(at(0)), "after {steps} steps");
}

/// However small the batches are, a partition that fell behind catches up.
#[test]
fn a_step_takes_as_many_batches_as_the_consumers_have_room_for() {
    let mut world = World::new(vec![shared()]);
    for _ in 0..50 {
        world.publish(&["a"]);
    }
    let op = world.attachment(SUB, 1, 40);
    world.shard.submit(DataOp::Consume(op), 1).unwrap();
    let mut got = Vec::new();
    while got.is_empty() {
        block_on(world.shard.step(at(0), WALL));
        world.done.extend(world.shard.take_done());
        got = world.offsets(1);
    }
    assert_eq!(got, (0..40).collect::<Vec<_>>());
}

#[test]
fn runs_of_several_batches_keep_their_order() {
    let mut world = World::new(vec![shared()]);
    for pair in [["a", "b"], ["c", "d"], ["e", "f"]] {
        world.publish(&pair);
    }
    world.consume(1, 10).unwrap();
    assert_eq!(world.offsets(1), [0, 1, 2, 3, 4, 5]);
    // One of the last batch was handed out once more than the others.
    world.settle(4, 1, 1, How::Release);
    assert_eq!(
        world.got(1),
        [Got {
            deliveries: 1,
            ..one(4, 2, "e")
        }]
    );
    world.leave(1, true);
    world.consume(2, 10).unwrap();
    let got = world.got(2);
    let of: Vec<_> = got.iter().map(|got| (got.offset, got.attempt)).collect();
    assert_eq!(of, [(0, 2), (1, 2), (2, 2), (3, 2), (4, 3), (5, 2)]);
}

#[test]
fn a_batch_that_ends_one_message_before_a_run_leaves_that_to_the_next() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b"]);
    world.publish(&["c"]);
    world.consume(1, 3).unwrap();
    assert_eq!(world.offsets(1), [0, 1, 2]);
}

#[test]
fn a_consumer_gets_about_as_many_bytes_as_it_holds() {
    let mut world = World::new(vec![shared()]);
    let value = "x".repeat(1000);
    world.publish(&[&*value; 4]);
    let op = ConsumeOp {
        partition: P,
        subscription: SUB,
        id: SubscriptionId(1),
        records: 10,
        bytes: 1500,
        lock: Duration::from_secs(10),
        number: None,
    };
    world.submit(DataOp::Consume(op), 1);
    assert_eq!(world.offsets(1), [0, 1], "the one that passes it too");
}

#[test]
fn a_group_looks_only_as_far_as_its_consumers_can_use() {
    // With and without the need to read each message.
    for mode in [Mode::Shared, Mode::KeyShared] {
        let mut world = World::new(vec![with(|config| config.mode = mode)]);
        world.publish(&["x"; 400]);
        world.consume(1, 1).unwrap();
        assert_eq!(world.offsets(1), [0]);
        let shares = world.shard.shares_of(P).unwrap();
        let looked_at = shares.groups[&SUB].group.end();
        assert!((2..=300).contains(&looked_at), "{mode:?}: {looked_at}");
    }
}

/// One consumer can have thousands of messages.
fn roomy() -> SubscriptionView {
    with(|config| {
        config.max_in_flight = 5000;
        config.max_in_flight_per_consumer = 5000;
    })
}

#[test]
fn a_batch_of_dead_letters_has_a_limit() {
    let mut world = World::new(vec![roomy()]);
    world.publish(&["x"; 1001]);
    world.consume(1, 5000).unwrap();
    world.settle(0, 1001, 1, How::Reject(None));
    let burial = world.shard.take_burials().next().unwrap();
    assert_eq!(burial.offsets, (0..1000).collect::<Vec<_>>());
    assert_eq!(open_burial(&burial).len(), 1000);
    world.submit(burial.done(None), 0);
    let burial = world.shard.take_burials().next().unwrap();
    assert_eq!(burial.offsets, [1000]);
    world.submit(burial.done(None), 0);

    let large = "z".repeat(400_000);
    for _ in 0..4 {
        world.publish(&[&large]);
    }
    world.settle(1001, 4, 1, How::Reject(None));
    let burial = world.shard.take_burials().next().unwrap();
    assert_eq!(
        burial.offsets,
        [1001, 1002, 1003],
        "the one that passes it too"
    );
}

/// As large as the log takes them.
fn large_messages() -> StreamSettings {
    let mut settings = StreamSettings::default();
    settings.max_message_bytes = NonZeroU32::new(MAX_BATCH).unwrap();
    settings
}

/// Issue #218: a batch that no partition takes was tried again forever.
#[test]
fn dead_letters_fit_the_largest_batch() {
    let mut world = World::on(DataConfig::small(), large_messages(), vec![shared()]);
    let max = MAX_BATCH as usize;
    let values = [max / 2 - 1000, max / 2 + 1000, 1].map(|len| "z".repeat(len));
    for value in &values {
        world.publish(&[value]);
    }
    world.consume(1, 10).unwrap();
    world.settle(0, 3, 1, How::Reject(None));
    for (offset, value) in (0..).zip(&values) {
        let burial = world.shard.take_burials().next().unwrap();
        assert_eq!(burial.offsets, [offset]);
        assert!(burial.batch.len() <= max);
        assert_eq!(open_burial(&burial)[0].0, *value);
        // The next batch does not wait.
        world.submit(burial.done(None), 0);
    }
    assert_eq!(world.standing().dying, 0);
}

/// The next burial, and nothing after it.
fn burial(world: &mut World) -> Burial {
    let mut burials: Vec<_> = world.shard.take_burials().collect();
    assert_eq!(burials.len(), 1);
    burials.remove(0)
}

fn notices(world: &mut World) -> Vec<Finding> {
    world
        .shard
        .take_notices()
        .map(|notice| notice.what)
        .collect()
}

#[test]
fn a_dead_letter_that_is_refused_holds_back_no_other() {
    let refused = || {
        Some(Failure::new(
            ErrorCode::TOO_MANY_SUBJECTS,
            "one subject too many",
        ))
    };
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b", "c"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 3, 1, How::Reject(None));
    let first = burial(&mut world);
    assert_eq!(first.offsets, [0, 1, 2]);
    assert_eq!(notices(&mut world), []);
    world.submit(first.done(refused()), 0);

    // Each goes alone at once, to find the one at fault.
    let first = burial(&mut world);
    assert_eq!(first.offsets, [0]);
    world.submit(first.done(None), 0);
    let second = burial(&mut world);
    assert_eq!(second.offsets, [1]);
    world.submit(second.done(refused()), 0);
    let third = burial(&mut world);
    assert_eq!(third.offsets, [2]);
    world.submit(third.done(None), 0);
    let standing = world.standing();
    assert_eq!((standing.dying, standing.refused), (1, 1));
    assert_eq!(
        standing.dead_letter_error,
        Some(ErrorCode::TOO_MANY_SUBJECTS)
    );
    let said = Finding::Undelivered {
        subscription: "work-5".into(),
        why: "one subject too many".into(),
        only: Some(1),
    };
    assert_eq!(notices(&mut world), [said]);

    // The others go on, and it is tried again every minute.
    world.publish(&["d", "e"]);
    for offset in [3, 4] {
        world.settle(offset, 1, 1, How::Reject(None));
        let next = burial(&mut world);
        assert_eq!(next.offsets, [offset]);
        world.submit(next.done(None), 0);
    }
    world.wait(59_999);
    assert_eq!(world.shard.take_burials().count(), 0);
    world.wait(1);
    let again = burial(&mut world);
    assert_eq!(again.offsets, [1]);
    let error = world.standing().dead_letter_error;
    assert_eq!(
        error,
        Some(ErrorCode::TOO_MANY_SUBJECTS),
        "until it is there"
    );
    world.submit(again.done(None), 0);
    let standing = world.standing();
    assert_eq!((standing.dying, standing.refused), (0, 0));
    assert_eq!(standing.dead_letter_error, None);
    let taken = Finding::Delivered("work-5".into());
    assert_eq!(notices(&mut world), [taken]);
}

#[test]
fn dead_letters_that_were_refused_take_turns_with_the_others() {
    let refused = || Some(Failure::new(ErrorCode::BATCH_TOO_LARGE, "too large"));
    let mut world = World::new(vec![roomy()]);
    world.publish(&vec!["x"; 3000]);
    world.consume(1, 5000).unwrap();
    world.settle(0, 3000, 1, How::Reject(None));
    let mut came = Vec::new();
    for _ in 0..6 {
        let burial = burial(&mut world);
        came.push((burial.offsets[0], burial.offsets.len()));
        let failure = (burial.offsets[0] < 1000).then(refused).flatten();
        world.submit(burial.done(failure), 0);
    }
    assert_eq!(
        came,
        [
            (0, 1000),
            (0, 1),
            (1000, 1000),
            (1, 1),
            (2000, 1000),
            (2, 1)
        ]
    );
}

#[test]
fn a_dead_letter_that_retention_took_is_forgotten() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 1, 1, How::Reject(None));
    let first = burial(&mut world);
    let failure = Failure::new(ErrorCode::BATCH_TOO_LARGE, "too large");
    world.submit(first.done(Some(failure)), 0);
    let shares = world.shard.shares_of(P).unwrap();
    shares.groups.get_mut(&SUB).unwrap().group.remove_below(1);
    world.wait(60_000);
    assert_eq!(world.shard.take_burials().count(), 0);
    let standing = world.standing();
    assert_eq!((standing.dying, standing.refused), (0, 0));
    assert_eq!(standing.dead_letter_error, None);
}

#[test]
fn a_group_that_goes_back_tries_its_dead_letters_at_once() {
    let refused = || Some(Failure::new(ErrorCode::BATCH_TOO_LARGE, "too large"));
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 1, 1, How::Reject(None));
    let first = burial(&mut world);
    world.submit(first.done(refused()), 0);
    assert_eq!(notices(&mut world).len(), 1);
    let full = std::io::ErrorKind::StorageFull;
    world.fs.faults().fail_next_write(full);
    let failure = world.try_settle(1, 1, 1, How::Ack).failure.unwrap();
    assert_eq!(failure.code, ErrorCode::STORAGE_FULL);

    // The group rests for a second, and has every message as it was written.
    world.wait(1000);
    assert_eq!(world.standing().refused, 0);
    let again = burial(&mut world);
    assert_eq!(again.offsets, [0]);
    world.submit(again.done(refused()), 0);
    assert_eq!(notices(&mut world), [], "it was said before");
    world.wait(60_000);
    let again = burial(&mut world);
    world.submit(again.done(None), 0);
    assert_eq!(world.standing().dying, 0);
    let taken = Finding::Delivered("work-5".into());
    assert_eq!(notices(&mut world), [taken]);
}

#[test]
fn a_dead_letter_that_cannot_be_read_holds_back_no_other() {
    // Everything is read from the disk.
    let mut config = DataConfig::small();
    config.tail_cache_bytes = 0;
    config.segment_cache.capacity_bytes = 0;
    let mut world = World::on(config, StreamSettings::default(), vec![shared()]);
    world.publish(&["a", "b"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 2, 1, How::Reject(None));
    world.crash();
    let other = std::io::ErrorKind::Other;
    world.fs.faults().fail_next_read(other);
    world.run();
    let next = burial(&mut world);
    assert_eq!(next.offsets, [1]);
    world.submit(next.done(None), 0);
    let standing = world.standing();
    assert_eq!((standing.dying, standing.refused), (1, 1));
    assert_eq!(standing.dead_letter_error, Some(ErrorCode::STORAGE_ERROR));

    // It fails once more, and is tried again after that.
    world.shard.forget_reads(P);
    world.fs.faults().fail_next_read(other);
    world.wait(60_000);
    assert_eq!(world.shard.take_burials().count(), 0);
    assert_eq!(world.standing().refused, 1);
    assert_eq!(
        world.standing().dead_letter_error,
        Some(ErrorCode::STORAGE_ERROR)
    );
    world.wait(60_000);
    let again = burial(&mut world);
    assert_eq!(again.offsets, [0]);
    world.submit(again.done(None), 0);
    assert_eq!(world.standing().dead_letter_error, None);
}

#[test]
fn dead_letters_are_found_wherever_they_are_in_their_batches() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a", "b", "c", "d", "e"]);
    world.publish(&["f", "g"]);
    world.consume(1, 10).unwrap();
    // One at the end of a batch, and one between two that are well.
    for offset in [1, 4, 5, 6, 3] {
        world.settle(offset, 1, 1, How::Reject(None));
    }
    let first = burial(&mut world);
    assert_eq!(first.offsets, [1], "the first one did not wait");
    world.submit(first.done(None), 0);
    let rest = burial(&mut world);
    assert_eq!(rest.offsets, [3, 4, 5, 6]);
    let copies = open_burial(&rest);
    let values: Vec<_> = copies.iter().map(|(value, _)| value.as_str()).collect();
    assert_eq!(values, ["d", "e", "f", "g"]);
    let origin = |at: usize| {
        let mut headers = copies[at].1.iter();
        let found = headers.find(|(name, _)| name == "x-deras-origin-offset");
        found.map(|(_, offset)| offset.as_str())
    };
    assert_eq!([origin(0), origin(1), origin(3)], ["3", "4", "6"].map(Some));
}

#[test]
fn a_shard_has_only_so_many_dead_letters_in_memory() {
    let uids = || (1..=20).map(SubscriptionUid::new);
    let subscriptions = uids().map(|uid| subscription(uid, GroupConfig::DEFAULT));
    let mut world = World::new(subscriptions.collect());
    world.publish(&["a"]);
    for (id, subscription) in (1..).zip(uids()) {
        world.consume_of(subscription, id, 1).unwrap();
        let settlement = Settlement {
            range: Range::one(0),
            attempt: 1,
            how: How::Reject(None),
        };
        let op = SettleOp {
            partition: P,
            subscription,
            settlements: vec![settlement],
            capacity: None,
            answered: false,
        };
        world.submit(DataOp::Settle(op), 0);
    }
    let burials: Vec<_> = world.shard.take_burials().collect();
    assert_eq!(burials.len(), 16);
    for burial in burials {
        world.submit(burial.done(None), 0);
    }
    world.wait(10);
    assert_eq!(world.shard.take_burials().count(), 4);
}

#[test]
fn a_subscription_rests_when_its_deliveries_fail() {
    let config = with(|config| {
        config.pause_at_failures = 100;
        config.max_deliveries = 0;
    });
    let mut world = World::new(vec![config]);
    world.publish(&["x"; 200]);
    world.consume(1, 100).unwrap();
    world.got(1);
    world.settle(0, 100, 1, How::Nack(Some(Duration::ZERO)));
    assert_eq!(world.got(1), []);
    let until = world.wall() + 60_000;
    assert_eq!(world.standing().rests_until_ms, until);
    assert_eq!(notices(&mut world), [Finding::Rests("work-5".into())]);
    world.wait(59_999);
    assert_eq!(world.got(1), []);
    world.wait(1);
    assert_eq!(world.got(1).len(), 10);
    assert_eq!(world.standing().rests_until_ms, 0);
    assert_eq!(notices(&mut world), [Finding::Tries("work-5".into())]);
}

#[test]
fn a_message_as_large_as_a_batch_leaves_its_origin() {
    let mut world = World::on(DataConfig::small(), large_messages(), vec![shared()]);
    let large = "z".repeat(MAX_BATCH as usize - 200);
    world.publish_as(&[&large], Some("k"), &[]);
    world.publish(&["small"]);
    world.consume(1, 10).unwrap();
    world.settle(0, 2, 1, How::Reject(None));
    let burial = world.shard.take_burials().next().unwrap();
    assert_eq!(burial.offsets, [0, 1]);
    let copies = open_burial(&burial);
    assert_eq!(copies[0].0, "");
    let named = copies[0].1.iter().map(|(name, _)| name.as_str());
    assert_eq!(
        named.collect::<Vec<_>>(),
        [
            "x-deras-origin-stream",
            "x-deras-origin-partition",
            "x-deras-origin-offset",
            "x-deras-origin-subscription",
            "x-deras-origin-deliveries",
            "x-deras-origin-reason",
        ]
    );
    assert_eq!(copies[1].0, "small");
}

#[test]
fn a_journal_whose_sync_finds_the_disk_full_is_not_written_again() {
    let mut world = World::new(vec![shared()]);
    world.publish(&["a"]);
    world.consume(1, 10).unwrap();
    let full = std::io::ErrorKind::StorageFull;
    world.fs.faults().fail_next_sync(full);
    let failure = world.try_settle(0, 1, 1, How::Ack).failure.unwrap();
    assert_eq!(failure.code, ErrorCode::STORAGE_ERROR);
    assert_eq!(world.ended(1), Some(ErrorCode::STORAGE_ERROR), "at once");
}

#[test]
fn following_the_same_subscriptions_writes_nothing() {
    let mut world = World::new(vec![shared()]);
    let shares = world.shard.shares_of(P).unwrap();
    let before = shares.journal.size_bytes();
    world.follow(vec![shared()]).unwrap();
    let shares = world.shard.shares_of(P).unwrap();
    assert_eq!(shares.journal.size_bytes(), before);
}
