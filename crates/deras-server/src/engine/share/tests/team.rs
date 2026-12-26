// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumer groups on the one partition of a stream, which coordinates them
//! too.

use deras_core::members::{MemberId, Owned};
use deras_core::share::Mode;
use deras_core::subject::SubjectFilter;
use deras_proto::Offset;

use super::*;
use crate::engine::data::SubscribeOp;

const ONE: MemberId = MemberId(1);
const TWO: MemberId = MemberId(2);

fn group() -> SubscriptionView {
    group_with(|_| {})
}

fn group_with(change: impl FnOnce(&mut SubscriptionView)) -> SubscriptionView {
    let mut view = with(|config| config.mode = Mode::Group);
    change(&mut view);
    view
}

/// The first partition, with this epoch.
fn owned(epoch: u64) -> Vec<Owned> {
    let partition = 0;
    vec![Owned { partition, epoch }]
}

impl World {
    /// Takes the first answer to `id` that `pick` takes.
    fn answer<T>(&mut self, id: u32, pick: impl Fn(&Done) -> Option<T>) -> Option<T> {
        let mut answers = self.done.iter().enumerate();
        let (at, answer) = answers.find_map(|(at, (reply, done))| {
            let answer = pick(done).filter(|_| *reply == id)?;
            Some((at, answer))
        })?;
        self.done.remove(at);
        Some(answer)
    }

    /// The member `member` joins with a request that goes by the same number.
    fn join(&mut self, member: MemberId) -> Result<Duration, ErrorCode> {
        self.join_as(member, u32::try_from(member.0).unwrap(), None, &[])
    }

    fn join_as(
        &mut self,
        member: MemberId,
        id: u32,
        instance: Option<&str>,
        holds: &[Owned],
    ) -> Result<Duration, ErrorCode> {
        let op = JoinOp {
            partition: P,
            subscription: SUB,
            id: SubscriptionId(id.into()),
            member,
            instance: instance.map(Into::into),
            holds: holds.to_vec(),
        };
        self.submit(DataOp::Join(op), id);
        let answer = self.answer(id, |done| match done {
            Done::Joined(joined) => Some(joined.clone()),
            _ => None,
        });
        answer.unwrap().map_err(|failure| failure.code)
    }

    /// The newest assignment that a request was told of since the last call.
    fn assigned(&mut self, id: u32) -> Option<Assignment> {
        let assignment = |done: &Done| match done {
            Done::Assigned(assignment) => Some(assignment.clone()),
            _ => None,
        };
        std::iter::from_fn(|| self.answer(id, assignment)).last()
    }

    fn beat(
        &mut self,
        member: MemberId,
        seen: u64,
        holds: &[Owned],
        leaves: bool,
    ) -> Result<(), ErrorCode> {
        let op = HeartbeatOp {
            partition: P,
            subscription: SUB,
            member,
            seen,
            holds: holds.to_vec(),
            leaves,
        };
        self.submit(DataOp::Heartbeat(op), 70);
        let answer = self.answer(70, |done| match done {
            Done::Heard(heard) => Some(heard.clone()),
            _ => None,
        });
        answer.unwrap().map_err(|failure| failure.code)
    }

    fn part(&mut self, id: u32) {
        let id = SubscriptionId(id.into());
        self.submit(DataOp::Part { partition: P, id }, 0);
    }

    /// Reads the partition with `epoch`, and returns where that starts.
    fn read(&mut self, id: u32, epoch: u64) -> Result<u64, ErrorCode> {
        let op = SubscribeOp {
            partition: P,
            id: SubscriptionId(id.into()),
            position: Position::Earliest,
            filter: None,
            records: 1000,
            bytes: 1 << 20,
            group: Some((SUB, epoch)),
        };
        self.submit(DataOp::Subscribe(op), id);
        let answer = self.answer(id, |done| match done {
            Done::Subscribed(from) => Some(from.clone()),
            _ => None,
        });
        let from = answer.unwrap().map_err(|failure| failure.code)?;
        Ok(from.get())
    }

    fn stop_reading(&mut self, id: u32) {
        let id = SubscriptionId(id.into());
        self.submit(DataOp::Unsubscribe { partition: P, id }, 0);
    }

    /// How many pushes a reader got since the last call.
    fn pushes(&mut self, id: u32) -> usize {
        let push = |done: &Done| matches!(done, Done::Pushed(_)).then_some(());
        std::iter::from_fn(|| self.answer(id, push)).count()
    }

    fn commit(&mut self, epoch: u64, offset: u64) -> Result<u64, ErrorCode> {
        let op = CommitOp {
            partition: P,
            subscription: SUB,
            epoch,
            offset,
        };
        self.submit(DataOp::Commit(op), 71);
        let answer = self.answer(71, |done| match done {
            Done::Committed(committed) => Some(committed.clone()),
            _ => None,
        });
        answer.unwrap().map_err(|failure| failure.code)
    }

    fn seek(&mut self, to: Position, dry_run: bool) -> Result<Sought, ErrorCode> {
        let op = SeekOp {
            partition: P,
            subscription: SUB,
            to,
            dry_run,
        };
        self.submit(DataOp::Seek(op), 72);
        let answer = self.answer(72, |done| match done {
            Done::Sought(sought) => Some(sought.clone()),
            _ => None,
        });
        answer.unwrap().map_err(|failure| failure.code)
    }

    /// The members as every shard sees them, and how many partitions each
    /// has.
    fn members(&self) -> Vec<(MemberId, usize)> {
        let members = self.stream.subscriptions[0].members.get();
        let members = members.iter();
        members
            .map(|member| (member.id, member.partitions.len()))
            .collect()
    }

    fn expired(&mut self) -> usize {
        self.shard.take_expired().count()
    }
}

#[test]
fn a_partition_goes_from_member_to_member() {
    let mut world = World::new(vec![group()]);
    assert_eq!(world.join(ONE), Ok(Duration::from_secs(30)));
    let first = world.assigned(1).unwrap();
    assert_eq!(first.owned, owned(1));
    assert_eq!(world.members(), [(ONE, 1)]);

    // The second gets nothing: there is one partition, and it is taken.
    world.join(TWO).unwrap();
    assert_eq!(world.assigned(2).unwrap().owned, []);
    assert_eq!(world.assigned(1), None);
    assert_eq!(world.members(), [(ONE, 1), (TWO, 0)]);

    world.beat(ONE, first.version, &[], true).unwrap();
    assert_eq!(world.ended(1), Some(ErrorCode::UNKNOWN_MEMBER));
    assert_eq!(world.assigned(2).unwrap().owned, owned(2));
    assert_eq!(world.members(), [(TWO, 1)]);
    let gone = world.beat(ONE, first.version, &[], false);
    assert_eq!(gone, Err(ErrorCode::UNKNOWN_MEMBER));
}

#[test]
fn a_member_that_goes_without_a_partition_is_not_shown_any_more() {
    let mut world = World::new(vec![group()]);
    world.join(ONE).unwrap();
    world.join(TWO).unwrap();
    let version = world.assigned(2).unwrap().version;
    world.beat(TWO, version, &[], true).unwrap();
    assert_eq!(world.members(), [(ONE, 1)]);
    // Nothing changed for the one that stays but that.
    world.assigned(1).unwrap();
    assert_eq!(world.assigned(1), None);
}

#[test]
fn a_member_whose_connection_ends_has_a_moment_to_come_back() {
    let mut world = World::new(vec![group()]);
    world.join(ONE).unwrap();
    let assigned = world.assigned(1).unwrap();
    world.part(1);
    world.wait(9_999);
    assert_eq!(world.members(), [(ONE, 1)]);
    world.join_as(ONE, 3, None, &assigned.owned).unwrap();
    assert_eq!(world.assigned(3).unwrap().owned, assigned.owned);

    world.part(3);
    world.wait(10_000);
    assert_eq!(world.members(), []);
    // Parting from what is over changes nothing.
    world.part(3);
    assert_eq!(world.members(), []);
}

#[test]
fn a_request_makes_way_for_the_next_of_its_member() {
    let mut world = World::new(vec![group()]);
    world.join(ONE).unwrap();
    world.join_as(ONE, 3, None, &owned(1)).unwrap();
    assert_eq!(world.ended(1), Some(ErrorCode::MEMBER_FENCED));
    // That the first ends does not cut the member off.
    world.part(1);
    world.wait(20_000);
    assert_eq!(world.members(), [(ONE, 1)]);
}

#[test]
fn an_instance_takes_the_place_of_the_one_before() {
    let mut world = World::new(vec![group()]);
    world.join_as(ONE, 1, Some("a"), &[]).unwrap();
    world.join_as(TWO, 2, Some("a"), &[]).unwrap();
    assert_eq!(world.ended(1), Some(ErrorCode::MEMBER_FENCED));
    assert_eq!(world.assigned(2).unwrap().owned, owned(2));
    let members = world.stream.subscriptions[0].members.get();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].id, TWO);
    assert_eq!(members[0].instance.as_deref(), Some("a"));
    assert_eq!(members[0].partitions, [0]);
}

#[test]
fn a_group_takes_as_many_members_as_it_may() {
    let mut world = World::new(vec![group_with(|view| view.config.max_consumers = 1)]);
    world.join(ONE).unwrap();
    assert_eq!(world.join(TWO), Err(ErrorCode::TOO_MANY_CONSUMERS));
    world
        .follow(vec![group_with(|view| view.config.max_consumers = 0)])
        .unwrap();
    world.join(TWO).unwrap();
}

#[test]
fn a_group_goes_on_after_a_crash_where_it_committed() {
    let mut world = World::new(vec![group()]);
    world.publish(&["a", "b", "c"]);
    world.join(ONE).unwrap();
    assert_eq!(world.read(11, 1), Ok(0));
    assert_eq!(world.pushes(11), 1);
    assert_eq!(world.commit(1, 2), Ok(2));
    let standing = world.standing();
    assert_eq!((standing.oldest, standing.backlog), (2, 1));
    assert_eq!(standing.consumers, 1);

    world.crash();
    let standing = world.standing();
    assert_eq!((standing.oldest, standing.backlog), (2, 1));
    // Who was there keeps what it had; a stranger has to wait for that.
    world.join(TWO).unwrap();
    assert_eq!(world.assigned(2).unwrap().owned, []);
    world.join_as(ONE, 1, None, &owned(1)).unwrap();
    assert_eq!(world.assigned(1).unwrap().owned, owned(1));
    assert_eq!(world.read(12, 1), Ok(2));

    // One that does not come back loses it, and the epochs go on above any
    // that may have been given out.
    world.crash();
    world.join(TWO).unwrap();
    world.wait(10_000);
    let assigned = world.assigned(2).unwrap();
    assert!(assigned.owned[0].epoch >= 1000, "{assigned:?}");
    assert_eq!(world.read(13, assigned.owned[0].epoch), Ok(2));
    assert_eq!(world.commit(1, 3), Err(ErrorCode::MEMBER_FENCED));
    assert_eq!(world.read(14, 1), Err(ErrorCode::MEMBER_FENCED));
}

#[test]
fn the_newest_owner_ends_the_reading_of_the_one_before() {
    let mut world = World::new(vec![group()]);
    world.publish(&["a", "b"]);
    assert_eq!(world.read(11, 5), Ok(0));
    assert_eq!(world.commit(5, 1), Ok(1));
    assert_eq!(world.read(12, 6), Ok(1));
    assert_eq!(world.ended(11), Some(ErrorCode::MEMBER_FENCED));
    assert_eq!(world.commit(5, 2), Err(ErrorCode::MEMBER_FENCED));
    assert_eq!(world.commit(6, 3), Err(ErrorCode::OFFSET_OUT_OF_RANGE));
    assert_eq!(world.commit(6, 2), Ok(2));
    // The one before ends its request late, which is not the end of this.
    world.stop_reading(11);
    assert_eq!(world.standing().consumers, 1);
    world.stop_reading(12);
    assert_eq!(world.standing().consumers, 0);
}

#[test]
fn a_reader_that_goes_before_it_starts_does_not_start() {
    let mut world = World::new(vec![group(), {
        let mut other = group();
        other.uid = OTHER;
        other
    }]);
    let read = |id, group| {
        DataOp::Subscribe(SubscribeOp {
            partition: P,
            id: SubscriptionId(id),
            position: Position::Earliest,
            filter: None,
            records: 1,
            bytes: 1,
            group: Some((group, 1)),
        })
    };
    // All of one step.
    world.shard.submit(read(11, SUB), 11).unwrap();
    world.shard.submit(read(12, OTHER), 12).unwrap();
    let id = SubscriptionId(11);
    let stop = DataOp::Unsubscribe { partition: P, id };
    world.shard.submit(stop, 0).unwrap();
    world.run();
    let started = |world: &World, id| {
        let mut done = world.done.iter();
        done.any(|(reply, done)| *reply == id && matches!(done, Done::Subscribed(Ok(_))))
    };
    assert!(!started(&world, 11));
    assert!(started(&world, 12));
    assert_eq!(world.standing().consumers, 0);
}

#[test]
fn a_heartbeat_with_no_news_writes_nothing() {
    let mut world = World::new(vec![group()]);
    world.join(ONE).unwrap();
    let assigned = world.assigned(1).unwrap();
    assert_eq!(world.read(11, 1), Ok(0));
    let faults = world.fs.faults();
    faults.fail_next_write(std::io::ErrorKind::StorageFull);
    let (version, owned) = (assigned.version, assigned.owned);
    world.beat(ONE, version, &owned, false).unwrap();
    world.wait(5000);
    // So the write that fails is that of the next epoch.
    assert_eq!(world.read(12, 2), Err(ErrorCode::STORAGE_FULL));
}

#[test]
fn a_group_that_nobody_reads_can_be_moved() {
    let mut world = World::new(vec![group()]);
    world.publish(&["a", "b", "c"]);
    assert_eq!(world.read(11, 5), Ok(0));
    for dry_run in [true, false] {
        let sought = world.seek(Position::Latest, dry_run);
        assert_eq!(sought, Err(ErrorCode::SUBSCRIPTION_IN_USE));
    }
    world.stop_reading(11);
    let sought = Sought { before: 0, to: 3 };
    assert_eq!(world.seek(Position::Latest, true), Ok(sought));
    assert_eq!(world.standing().backlog, 3);
    assert_eq!(world.seek(Position::Latest, false), Ok(sought));
    assert_eq!(world.standing().backlog, 0);
    let to = Position::Offset(Offset::new(1));
    let sought = Sought { before: 3, to: 1 };
    assert_eq!(world.seek(to, false), Ok(sought));
    world.crash();
    assert_eq!(world.standing().backlog, 2);
    assert_eq!(world.read(12, 6), Ok(1));
}

#[test]
fn what_a_filter_leaves_out_does_not_hold_the_group_up() {
    let mut view = group();
    let none = SubjectFilter::new(vec![Pattern::new("orders.us").unwrap()]).unwrap();
    view.filter = Some(Arc::new(none));
    let mut world = World::new(vec![view]);
    world.publish(&["a", "b"]);
    assert_eq!(world.standing().backlog, 2, "nobody looked");
    assert_eq!(world.read(11, 5), Ok(0));
    assert_eq!(world.pushes(11), 0);
    assert_eq!(world.standing().backlog, 0);
    world.publish(&["c"]);
    assert_eq!(world.standing().backlog, 0);
    // It is written down too.
    world.crash();
    assert_eq!(world.standing().backlog, 0);

    // What matches does, until it is committed.
    world.subject = "orders.us";
    world.publish(&["d"]);
    world.subject = "orders.eu";
    world.publish(&["e", "f"]);
    assert_eq!(world.read(12, 6), Ok(3));
    assert_eq!(world.pushes(12), 1);
    assert_eq!(world.standing().backlog, 3);
    assert_eq!(world.commit(6, 4), Ok(4));
    assert_eq!(world.standing().backlog, 0);
}

#[test]
fn an_idle_group_is_to_be_deleted_in_time() {
    let day = Duration::from_hours(24);
    let expires = || vec![group_with(|view| view.timeouts.expire_after = Some(day))];
    let mut world = World::new(expires());
    let day = 24 * 60 * 60 * 1000;
    world.wait(day / 2);
    // With a member it is not idle, and the time starts over.
    world.join(ONE).unwrap();
    let version = world.assigned(1).unwrap().version;
    world.wait(20_000);
    world.beat(ONE, version, &[], true).unwrap();
    world.wait(day / 2);
    assert_eq!(world.expired(), 0);
    // A restart does not start it over.
    world.crash();
    world.wait(day / 2 - 1);
    assert_eq!(world.expired(), 0);
    world.wait(1);
    let asked: Vec<_> = world.shard.take_expired().collect();
    let [group] = &asked[..] else {
        panic!("{asked:?}");
    };
    assert_eq!((group.partition, group.subscription), (P, SUB));
    assert_eq!(group.epoch, 1);
    // It asks again if nobody deletes it.
    world.wait(59_999);
    assert_eq!(world.expired(), 0);
    world.wait(1);
    assert_eq!(world.expired(), 1);
    // Unless it may stay after all.
    world
        .follow(vec![group_with(|view| view.timeouts.expire_after = None)])
        .unwrap();
    world.wait(day);
    assert_eq!(world.expired(), 0);
}

#[test]
fn a_full_disk_takes_no_commit() {
    let mut world = World::new(vec![group()]);
    world.publish(&["a", "b", "c"]);
    assert_eq!(world.read(11, 5), Ok(0));
    assert_eq!(world.commit(5, 1), Ok(1));
    let faults = world.fs.faults();
    faults.fail_next_write(std::io::ErrorKind::StorageFull);
    assert_eq!(world.commit(5, 2), Err(ErrorCode::STORAGE_FULL));
    assert_eq!(world.commit(5, 2), Err(ErrorCode::STORAGE_FULL));
    assert_eq!(world.standing().oldest, 1);
    world.wait(2000);
    assert_eq!(world.commit(5, 2), Ok(2));
}

#[test]
fn no_member_hears_of_an_epoch_that_is_not_written_down() {
    let mut world = World::new(vec![group()]);
    // Each takes the place of the one before, with the next epoch.
    for n in 1..=1001 {
        world.join_as(MemberId(n), 1, Some("a"), &[]).unwrap();
        world
            .done
            .retain(|(_, done)| !matches!(done, Done::Ended(_)));
        let epoch = u64::try_from(n).unwrap();
        assert_eq!(world.assigned(1).unwrap().owned, owned(epoch));
    }
    // As many are set aside at a time.
    let faults = world.fs.faults();
    faults.fail_next_write(std::io::ErrorKind::StorageFull);
    world.join_as(MemberId(1002), 1, Some("a"), &[]).unwrap();
    assert_eq!(world.assigned(1), None);
    world.wait(2000);
    assert_eq!(world.assigned(1).unwrap().owned, owned(1002));
    // None of them is used again after a crash.
    world.crash();
    world.join(TWO).unwrap();
    world.wait(10_000);
    assert_eq!(world.assigned(2).unwrap().owned, owned(2003));
}

#[test]
fn each_kind_of_subscription_refuses_the_requests_of_the_other() {
    let mut world = World::new(vec![group()]);
    world.publish(&["a"]);
    assert_eq!(world.consume(1, 10), Err(ErrorCode::INVALID_REQUEST));
    assert_eq!(world.purge(Start::Latest), Err(ErrorCode::INVALID_REQUEST));
    let mut world = World::new(vec![shared()]);
    let wrong = ErrorCode::INVALID_REQUEST;
    assert_eq!(world.join(ONE), Err(wrong));
    assert_eq!(world.beat(ONE, 0, &[], false), Err(wrong));
    assert_eq!(world.read(11, 1), Err(wrong));
    assert_eq!(world.commit(1, 0), Err(wrong));
    assert_eq!(world.seek(Position::Latest, false), Err(wrong));
    let mut world = World::new(vec![]);
    let unknown = ErrorCode::UNKNOWN_SUBSCRIPTION;
    assert_eq!(world.join(ONE), Err(unknown));
    assert_eq!(world.beat(ONE, 0, &[], false), Err(unknown));
    assert_eq!(world.read(11, 1), Err(unknown));
    assert_eq!(world.commit(1, 0), Err(unknown));
    assert_eq!(world.seek(Position::Latest, false), Err(unknown));
}

#[test]
fn a_partition_that_fails_ends_everyone_and_rests() {
    let mut world = World::new(vec![group(), subscription(OTHER, GroupConfig::DEFAULT)]);
    world.join(ONE).unwrap();
    assert_eq!(world.read(11, 1), Ok(0));
    world.consume_of(OTHER, 12, 10).unwrap();
    let faults = world.fs.faults();
    faults.fail_next_sync(std::io::ErrorKind::Other);
    let failure = world.try_publish(&["a"], None, &[]).unwrap();
    assert_eq!(failure.code, ErrorCode::STORAGE_ERROR);
    for id in [1, 11, 12] {
        assert_eq!(world.ended(id), Some(ErrorCode::STORAGE_ERROR), "{id}");
    }
    // What they still send changes nothing, and gives the shard no work.
    world.part(1);
    world.stop_reading(11);
    assert_eq!(world.commit(1, 0), Err(ErrorCode::STORAGE_ERROR));
    assert_eq!(world.join(TWO), Err(ErrorCode::STORAGE_ERROR));
    assert!(!world.shard.has_work(at(world.now)));
}
