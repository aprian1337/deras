// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The share groups of one partition: what each step does for them (ADR
//! 0018).
//!
//! A step first changes the groups in memory: consumers come, settle and
//! leave, locks run out, the log is read on, and messages are handed out.
//! [`advance`](Shares::advance) then appends those changes to the
//! [`Journal`], which is written beside the partition's own log. Only
//! [`finish`](Shares::finish), after that, lets anything out: the answers to
//! settlements, and the messages.

mod bury;
mod deliver;
mod journal;
mod stretch;
mod team;

use core::time::Duration;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use deras_core::cut::Cut;
use deras_core::share::journal::{Change, Image, Images, Range, Writer};
use deras_core::share::{self, AttachError, Consumer, Counts, Group, Handed, How, Mode};
use deras_core::subject::{FilterBuffers, SubjectFilter};
use deras_io::{Fs, Instant, is_no_space};
use deras_meta::Start;
use deras_proto::api::Position;
use deras_proto::batch::{Limits, RecordView, reserved::Reserved};
use deras_proto::error::ErrorCode;
use deras_proto::route::HashVersion;
use deras_proto::subject::Subject;
use deras_proto::{Offset, PartitionUid, SubscriptionUid};
use deras_storage::{Damage, PartitionLog, StorageError, TailCache};

use self::bury::Burials;
use self::deliver::Seat;
use self::journal::{Journal, JournalFailure, image_of};
use self::stretch::Found;
pub(super) use self::stretch::{KEPT_BYTES, Reads, Stretches};
pub(super) use self::team::Starting;
use self::team::Team;
pub use self::team::{Assignment, CommitOp, Expired, HeartbeatOp, JoinOp};
use super::budget::{Budget, Claim};
use super::data::{DataOp, Done, Failure, SubscribeOp, SubscriptionId};
use super::error::{DISK_FULL_RETRY_MS, storage_failure};
use super::health::Finding;
use super::pool::Pool;
use super::view::{Standing, StreamView, SubscriptionView};

pub use self::deliver::HandedDone;

/// Bytes of the log that one group looks at in a step.
const LOOK_BYTES: usize = 1 << 20;

/// What a stray takes in memory.
const STRAY_BYTES: usize = 100;

/// Strays a group may have whatever others do.
const OWN_STRAYS: usize = 1000;

/// How long the groups of a partition rest after the disk had no room for
/// their journal.
const FULL_WAIT: Duration = Duration::from_secs(1);

/// Attaches a consumer to one partition of a subscription.
#[derive(Clone, Copy, Debug)]
pub struct ConsumeOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The subscription.
    pub subscription: SubscriptionUid,
    /// The consumer's ID, chosen by the driver.
    pub id: SubscriptionId,
    /// Messages it holds at once.
    pub records: u32,
    /// Bytes it holds at once.
    pub bytes: u64,
    /// How long it wants each message locked.
    pub lock: Duration,
    /// What the consumers of the partition are ordered by, which this one
    /// chose for all of its partitions.
    pub number: Option<u64>,
}

/// Says how the work on messages went.
#[derive(Clone, Debug)]
pub struct SettleOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The subscription.
    pub subscription: SubscriptionUid,
    /// The settlements, in order.
    pub settlements: Vec<share::Settlement>,
    /// The new capacity of a consumer: messages and bytes.
    pub capacity: Option<(SubscriptionId, u32, u64)>,
    /// Whether it is answered.
    pub answered: bool,
}

/// Drops the messages of a group before a point of the log.
#[derive(Clone, Copy, Debug)]
pub struct PurgeOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The subscription.
    pub subscription: SubscriptionUid,
    /// The first message it keeps.
    pub to: Start,
}

/// Has a consumer group read on from another point.
#[derive(Clone, Copy, Debug)]
pub struct SeekOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The group.
    pub subscription: SubscriptionUid,
    /// Where it goes on.
    pub to: Position,
    /// Whether to only say where that is.
    pub dry_run: bool,
}

/// How far a consumer group moved on a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sought {
    /// The offset it would have read next.
    pub before: u64,
    /// The offset it reads next.
    pub to: u64,
}

/// Which settlements counted, or what a purge came to.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SettleDone {
    /// `None` when the settlements are written, or why nothing was settled.
    pub failure: Option<Failure>,
    /// Those that did not count.
    pub lost: Vec<Range>,
    /// Messages that a purge dropped.
    pub purged: u64,
}

impl SettleDone {
    /// Nothing was done, because of `failure`.
    pub(crate) fn failed(failure: Failure) -> Self {
        Self {
            failure: Some(failure),
            ..Self::default()
        }
    }
}

/// A copy of dying messages, on its way to the dead-letter stream.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Burial {
    /// The partition they are of.
    pub from: PartitionUid,
    /// The subscription that gives them up.
    pub subscription: SubscriptionUid,
    /// Their offsets.
    pub offsets: Vec<u64>,
    /// The partition of the dead-letter stream that takes the copy.
    pub to: PartitionUid,
    /// The copy: one batch.
    pub batch: Vec<u8>,
}

impl Burial {
    /// What the partition the messages are of is told once the copy is
    /// written, or why it is not.
    #[must_use]
    pub fn done(self, refused: Option<Failure>) -> DataOp {
        DataOp::Buried {
            partition: self.from,
            subscription: self.subscription,
            offsets: self.offsets,
            refused,
        }
    }
}

/// What of the shard the groups of a partition work with.
pub(super) struct Shard<'a, R> {
    pub(super) reads: Reads<'a>,
    /// Of the journals, which are never read from it.
    pub(super) no_tail: &'a mut TailCache,
    pub(super) stretches: &'a mut Stretches,
    pub(super) scratch: &'a mut Vec<u8>,
    pub(super) buffers: &'a mut FilterBuffers,
    pub(super) pool: &'a Pool,
    pub(super) unsent: &'a Budget,
    pub(super) waiting: &'a Budget,
    pub(super) max_push: usize,
    pub(super) done: &'a mut Vec<(R, Done)>,
    pub(super) burials: &'a mut Vec<Burial>,
    pub(super) under_way: &'a mut usize,
    pub(super) findings: &'a mut Vec<Finding>,
    pub(super) expired: &'a mut Vec<Expired>,
    pub(super) now: Instant,
    pub(super) wall_ms: i64,
}

/// One group with its consumers.
#[derive(Debug)]
struct Member<R> {
    view: Arc<SubscriptionView>,
    group: Group,
    seats: Vec<Seat<R>>,
    /// The strays the shard's budget counts, and its claim on them, if there
    /// are any. Boxed, since most groups have none.
    waiting: Option<Box<(usize, Claim)>>,
    /// Reads for the group that waited for the disk.
    tries: u8,
    /// Below, the group knows every message, or no batch has queue fields.
    scouted: u64,
    burials: Burials,
    /// Whether it was said that it rests.
    said_rest: bool,
    /// What became of its messages before the group was last read back.
    counted: Counts,
    /// What the group had counted when the journal was last written.
    written: Counts,
}

/// An answer that waits for the journal.
enum Reply {
    Settled(SettleDone),
    Committed(u64),
    Sought(Sought),
}

impl Reply {
    /// The answer, unless `failure` came in the way.
    fn done(self, failure: Option<&Failure>) -> Done {
        match (self, failure) {
            (Self::Settled(done), None) => Done::Settled(done),
            (Self::Settled(_), Some(failure)) => Done::Settled(SettleDone::failed(failure.clone())),
            (Self::Committed(offset), None) => Done::Committed(Ok(offset)),
            (Self::Committed(_), Some(failure)) => Done::Committed(Err(failure.clone())),
            (Self::Sought(sought), None) => Done::Sought(Ok(sought)),
            (Self::Sought(_), Some(failure)) => Done::Sought(Err(failure.clone())),
        }
    }
}

/// The share groups of one partition.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says what the next step still has to do, and any may go together"
)]
pub(super) struct Shares<S: Fs, R> {
    journal: Journal<S>,
    partition: PartitionUid,
    /// Boxed, since the map allocates room for eleven at a time.
    groups: BTreeMap<SubscriptionUid, Box<Member<R>>>,
    /// The consumer groups.
    teams: BTreeMap<SubscriptionUid, Box<Team<R>>>,
    /// Members that read once the journal has their epoch.
    starting: Vec<Starting<R>>,
    /// Answers that go once the journal has what they say.
    replies: Vec<(R, Reply)>,
    handed: Vec<Handed>,
    value: Vec<u8>,
    /// Something changed that the next step has to look at.
    pub(super) active: bool,
    /// Messages wait to be pushed.
    pub(super) deliver: bool,
    /// They wait until what was pushed before is sent.
    pub(super) held_back: bool,
    /// The step under way did something that has to be finished.
    unfinished: bool,
    /// The groups are not as the journal has them: the next record has to
    /// be a snapshot.
    needs_snapshot: bool,
    /// The groups rest until then.
    rests_until: Option<Instant>,
    /// When there is something to do next.
    next_at: Option<Instant>,
    written: Option<Result<(), StorageError>>,
    /// Why the groups are not served.
    failed: Option<Failure>,
    /// What the disk damaged, to be reported.
    pub(super) damaged: bool,
}

/// Where the partition stands: its log and its place in the stream.
pub(super) struct Home<'a, S: Fs + Clone> {
    pub(super) log: &'a mut PartitionLog<S>,
    pub(super) stream: &'a StreamView,
    /// What is there of the log, if not all of it.
    pub(super) cut: Option<&'a Cut>,
    /// Which of its messages may have a time to live.
    pub(super) fielded: Fielded,
}

/// Where a partition has batches with queue fields, such as a time to live.
/// A group that nobody takes messages from looks ahead only for those, so a
/// queue that uses none reads nothing for it.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Fielded {
    /// Of the batches below, which were there when the partition was opened,
    /// nobody knows before they are read.
    unknown_below: u64,
    /// The last message of the newest such batch since.
    newest: Option<u64>,
}

impl Fielded {
    /// Of a partition that ends at `end`.
    pub(super) const fn new(end: u64) -> Self {
        Self {
            unknown_below: end,
            newest: None,
        }
    }

    /// A batch with queue fields was written, up to `last`.
    pub(super) const fn note(&mut self, last: u64) {
        self.newest = Some(last);
    }

    /// Whether there is one at `offset` or later, as far as is known.
    fn is_from(&self, offset: u64) -> bool {
        self.newest.is_some_and(|newest| newest >= offset)
    }
}

impl<S: Fs + Clone, R> Shares<S, R> {
    /// How far the first share group looked at the log.
    #[cfg(test)]
    pub(super) fn looked_at_for_tests(&self) -> Option<u64> {
        self.groups.values().next().map(|member| member.group.end())
    }

    /// When there is something to do though nobody asks.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        if self.failed.is_some() {
            return None;
        }
        [self.next_at, self.journal.sync_due()]
            .into_iter()
            .flatten()
            .min()
    }

    /// Whether there is something to do now.
    pub(super) const fn has_work(&self) -> bool {
        // Groups that failed have nothing to do ever again.
        self.failed.is_none() && (self.active || self.deliver)
    }

    /// Whether the next step has to look at the groups.
    pub(super) fn is_due(&self, now: Instant) -> bool {
        self.failed.is_none() && (self.active || self.next_at.is_some_and(|at| at <= now))
    }

    /// Whether the journal has something to write.
    pub(super) fn wants_commit(&self, now: Instant) -> bool {
        self.failed.is_none() && self.written.is_none() && self.journal.wants_commit(now)
    }

    /// Writes the journal, beside the partition's log.
    pub(super) async fn commit(&mut self, now: Instant) {
        self.written = Some(self.journal.commit(now).await);
    }

    /// The oldest message that a group is not done with, or `None` with no
    /// group.
    pub(super) fn oldest(&self) -> Option<u64> {
        let groups = self.groups.values().map(|member| member.group.oldest());
        let teams = self.teams.values().map(|team| team.oldest());
        groups.chain(teams).min()
    }
}

impl<S: Fs + Clone, R: Clone> Shares<S, R> {
    /// Opens the groups of a partition: those of `stream`'s subscriptions,
    /// each as the journal has it, or new.
    pub(super) async fn open(
        fs: &S,
        dir: &Path,
        home: Home<'_, S>,
        shard: &mut Shard<'_, R>,
    ) -> Result<Self, Failure> {
        let partition = home.log.partition();
        let reads = &mut shard.reads;
        let caches = (&mut *shard.no_tail, &mut *reads.segments);
        let like = home.log.config();
        let opened = Journal::open(fs, dir, partition, like, shard.wall_ms, caches).await;
        let (journal, mut images) = opened.map_err(|e| unusable(&e))?;
        let mut shares = Self {
            journal,
            partition,
            groups: BTreeMap::new(),
            teams: BTreeMap::new(),
            starting: Vec::new(),
            replies: Vec::new(),
            handed: Vec::new(),
            value: Vec::new(),
            active: true,
            deliver: false,
            held_back: false,
            unfinished: false,
            needs_snapshot: true,
            rests_until: None,
            next_at: None,
            written: None,
            failed: None,
            damaged: false,
        };
        let end = home.log.committed_offset();
        for view in &home.stream.subscriptions {
            if let Some(image) = image_of(&mut images, view.uid, end) {
                if view.config.mode == Mode::Group {
                    shares.enlist(view, Ok(&image), home.stream, shard.now);
                    continue;
                }
                let seed = shares.seed(view.uid, shard.now);
                let config = view.config.clone();
                let group = Group::restore(config, image, seed, shard.now, shard.wall_ms);
                shares
                    .groups
                    .insert(view.uid, Box::new(Member::new(view, group)));
            }
        }
        shares.sync(home, shard).await?;
        Ok(shares)
    }

    /// Takes the stream's subscriptions as they are now: creates the groups
    /// that are missing and deletes those of subscriptions that are gone,
    /// durably before it returns.
    pub(super) async fn sync(
        &mut self,
        home: Home<'_, S>,
        shard: &mut Shard<'_, R>,
    ) -> Result<(), Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        self.update(home.stream, shard.now);
        let gone: Vec<_> = self
            .groups
            .keys()
            .chain(self.teams.keys())
            .copied()
            .filter(|&uid| home.stream.subscription(uid).is_none())
            .collect();
        let mut new = Vec::new();
        for view in &home.stream.subscriptions {
            if !self.has(view.uid) {
                let start = begin(home.log, view.start).await?;
                new.push((view, start));
            }
        }
        if gone.is_empty() && new.is_empty() && !self.needs_snapshot {
            return Ok(());
        }
        self.value.clear();
        let mut writer = Writer::new(&mut self.value);
        if self.needs_snapshot {
            writer.snapshot();
        }
        if !self.needs_snapshot {
            for &uid in &gone {
                writer.group(uid);
                writer.change(&Change::Delete);
            }
        }
        let (all, stays) = (self.needs_snapshot, |uid: &SubscriptionUid| {
            !gone.contains(uid)
        });
        write_groups(&mut writer, all, &mut self.groups, stays);
        write_teams(&mut writer, all, &mut self.teams, stays);
        for (view, start) in &new {
            writer.group(view.uid);
            writer.change(&Change::Create { start: *start });
        }
        let written = self.write_now(shard).await;
        if let Err(error) = written {
            // Nothing was taken on: the groups are as before.
            return Err(self.lost_write(&error, shard).await);
        }
        let deleted = |view: &SubscriptionView| {
            Failure::new(
                ErrorCode::UNKNOWN_SUBSCRIPTION,
                format!("subscription {} was deleted", view.name),
            )
        };
        for uid in gone {
            if let Some(member) = self.groups.remove(&uid) {
                let failure = deleted(&member.view);
                member.end(&failure, shard.done);
            }
            if let Some(mut team) = self.teams.remove(&uid) {
                let failure = deleted(&team.view);
                team.end(&failure, shard.done);
            }
        }
        for (view, start) in new {
            if view.config.mode == Mode::Group {
                self.enlist(view, Err(start), home.stream, shard.now);
                continue;
            }
            let seed = self.seed(view.uid, shard.now);
            let group = Group::new(view.config.clone(), start, seed);
            self.groups
                .insert(view.uid, Box::new(Member::new(view, group)));
        }
        self.publish(home.stream, home.log, shard.now, shard.wall_ms);
        self.active = true;
        Ok(())
    }

    /// Adds a consumer group, as the journal has it or beginning at an
    /// offset.
    fn enlist(
        &mut self,
        view: &Arc<SubscriptionView>,
        from: Result<&Image, u64>,
        stream: &StreamView,
        now: Instant,
    ) {
        let is_first = stream.index_of(self.partition) == Some(0);
        let team = Team::new(view, from, stream, is_first, now);
        self.teams.insert(view.uid, Box::new(team));
    }

    /// Writes [`value`](Self::value), and a snapshot after it if one is due,
    /// and waits until the journal has it.
    async fn write_now(&mut self, shard: &mut Shard<'_, R>) -> Result<(), StorageError> {
        if self.needs_snapshot {
            self.journal
                .append_snapshot(&self.value, shard.wall_ms, shard.no_tail)
                .await?;
            self.needs_snapshot = false;
        } else {
            // A new segment gets its snapshot from the next step, once the
            // groups are as this record says.
            let rolled = self
                .journal
                .append(&self.value, shard.wall_ms, shard.no_tail);
            self.needs_snapshot = rolled.await?;
        }
        self.journal.commit(shard.now).await
    }

    /// Takes the newest settings and filters of the groups it has.
    pub(super) fn update(&mut self, stream: &StreamView, now: Instant) {
        for (uid, member) in &mut self.groups {
            let Some(view) = stream.subscription(*uid) else {
                continue;
            };
            if view.epoch != member.view.epoch {
                member.group.set_config(view.config.clone());
                member.burials.hurry();
            }
            // The gauges may be others too.
            member.view = Arc::clone(view);
        }
        for (uid, team) in &mut self.teams {
            if let Some(view) = stream.subscription(*uid) {
                team.update(view, stream, now);
            }
        }
        self.active = true;
    }

    /// Different for each group, and the same for the same run of a
    /// simulation.
    fn seed(&self, subscription: SubscriptionUid, now: Instant) -> u64 {
        let mut bytes = [0; 40];
        bytes[..16].copy_from_slice(&subscription.to_le_bytes());
        bytes[16..32].copy_from_slice(&self.partition.to_le_bytes());
        bytes[32..].copy_from_slice(&now.as_nanos().to_le_bytes());
        HashVersion::CURRENT.hash(&bytes)
    }

    // ---- what clients ask for ----

    /// Whether the partition has a group for `subscription`.
    pub(super) fn has(&self, subscription: SubscriptionUid) -> bool {
        self.groups.contains_key(&subscription) || self.teams.contains_key(&subscription)
    }

    /// Attaches a consumer, which gets messages from the next step on.
    pub(super) fn consume(&mut self, op: &ConsumeOp, reply: R, done: &mut Vec<(R, Done)>) {
        let result = self.attach(op, &reply);
        done.push((reply, Done::Consuming(result)));
    }

    fn attach(&mut self, op: &ConsumeOp, reply: &R) -> Result<(), Failure> {
        let member = self.member(op.subscription)?;
        let consumer = Consumer {
            id: op.id.0,
            records: op.records,
            bytes: op.bytes,
            lock: op.lock,
        };
        member.group.attach(consumer).map_err(|error| {
            let code = match error {
                AttachError::InUse => ErrorCode::SUBSCRIPTION_IN_USE,
                _ => ErrorCode::TOO_MANY_CONSUMERS,
            };
            let failure = Failure::new(code, format!("subscription {}: {error}", member.view.name));
            failure.retry_after(1000)
        })?;
        // Where one consumer gets all of a partition, there is none to look
        // after it with.
        let shared = !member.group.config().mode.has_one_active();
        let number = op.number.filter(|_| shared);
        let seat = Seat::new(op.id, number, reply.clone());
        member.seats.push(seat);
        deliver::order(&mut member.seats);
        self.active = true;
        Ok(())
    }

    /// Settles messages; the answer waits for the journal.
    pub(super) fn settle(
        &mut self,
        op: &SettleOp,
        reply: R,
        (now, wall_ms): (Instant, i64),
        done: &mut Vec<(R, Done)>,
    ) {
        let settled = self.settle_all(op, now, wall_ms);
        if !op.answered {
            return;
        }
        match settled {
            Ok(lost) => {
                let answer = SettleDone {
                    lost,
                    ..SettleDone::default()
                };
                self.replies.push((reply, Reply::Settled(answer)));
            }
            Err(failure) => done.push((reply, Done::Settled(SettleDone::failed(failure)))),
        }
    }

    fn settle_all(
        &mut self,
        op: &SettleOp,
        now: Instant,
        wall_ms: i64,
    ) -> Result<Vec<Range>, Failure> {
        self.takes_changes()?;
        let member = self.member(op.subscription)?;
        let group = &mut member.group;
        let through = |s: &share::Settlement| s.how == How::AckThrough;
        if !group.config().mode.has_one_active() && op.settlements.iter().any(through) {
            return Err(Failure::new(
                ErrorCode::INVALID_REQUEST,
                format!(
                    "subscription {} is {}: only failover and exclusive ones take an ack for \
                     everything before a message; ack each",
                    member.view.name,
                    group.config().mode.as_str()
                ),
            ));
        }
        let mut lost = Vec::new();
        for settlement in &op.settlements {
            group.settle(settlement, now, wall_ms, &mut lost);
        }
        if let Some((consumer, records, bytes)) = op.capacity {
            group.set_capacity(consumer.0, records, bytes);
            // It moves its room between partitions by what waits in each, and
            // has not heard of this one for as long as it had room here.
            let seat = member.seats.iter_mut().find(|seat| seat.id == consumer);
            seat.into_iter().for_each(Seat::tell_again);
        }
        self.active = true;
        Ok(lost)
    }

    /// Whether there is room to write down what changes.
    fn takes_changes(&self) -> Result<(), Failure> {
        if self.rests_until.is_none() {
            return Ok(());
        }
        Err(Failure::new(
            ErrorCode::STORAGE_FULL,
            "the disk has no room to write down what was settled; retry once it has",
        )
        .retry_after(u32::try_from(FULL_WAIT.as_millis()).unwrap_or(u32::MAX)))
    }

    /// Drops the messages of a group before a point of `log`; the answer
    /// waits for the journal.
    pub(super) async fn purge(
        &mut self,
        op: &PurgeOp,
        log: &mut PartitionLog<S>,
        reply: &R,
    ) -> Result<(), Failure> {
        self.takes_changes()?;
        self.member(op.subscription)?;
        let to = begin(log, op.to).await?;
        let purged = self.member(op.subscription)?.group.purge_below(to);
        self.active = true;
        let answer = SettleDone {
            purged,
            ..SettleDone::default()
        };
        self.replies.push((reply.clone(), Reply::Settled(answer)));
        Ok(())
    }

    // ---- consumer groups ----

    /// A member comes to read the partition. It starts once the journal
    /// says so, and whoever read before it has to stop now.
    pub(super) fn own(
        &mut self,
        subscription: SubscriptionUid,
        epoch: u64,
        starting: Starting<R>,
    ) -> Result<(), (Failure, R)> {
        let owned = self
            .takes_changes()
            .and_then(|()| self.team(subscription)?.own(epoch));
        if let Err(failure) = owned {
            return Err((failure, starting.reply));
        }
        self.starting.push(starting);
        self.active = true;
        Ok(())
    }

    /// The members that may read now, each from its offset, or why not.
    pub(super) fn start(
        &mut self,
        log_start: u64,
    ) -> impl Iterator<Item = (Starting<R>, Result<u64, Failure>)> {
        let starting = core::mem::take(&mut self.starting);
        starting.into_iter().map(move |starting| {
            let begun = starting.op.group.map_or(Ok(0), |(uid, epoch)| {
                self.team(uid)?.begin(epoch, starting.op.id)
            });
            (starting, begun.map(|from| from.max(log_start)))
        })
    }

    /// The owner of the partition commits an offset; the answer waits for
    /// the journal.
    pub(super) fn commit_offset(
        &mut self,
        op: &CommitOp,
        end: u64,
        reply: R,
        done: &mut Vec<(R, Done)>,
    ) {
        let committed = self
            .takes_changes()
            .and_then(|()| self.team(op.subscription)?.commit(op, end));
        match committed {
            Ok(offset) => {
                self.replies.push((reply, Reply::Committed(offset)));
                self.active = true;
            }
            Err(failure) => done.push((reply, Done::Committed(Err(failure)))),
        }
    }

    /// Has a group read on from `to`, an offset the log has or ends with. The
    /// answer waits for the journal.
    pub(super) fn seek(
        &mut self,
        op: &SeekOp,
        to: u64,
        reply: R,
        done: &mut Vec<(R, Done)>,
    ) -> Result<(), (Failure, R)> {
        let sought = self.takes_changes().and_then(|()| {
            let team = self.team(op.subscription)?;
            let before = team.oldest();
            if op.dry_run {
                team.may_seek()?;
            } else {
                team.seek(to)?;
            }
            Ok(Sought { before, to })
        });
        match sought {
            Err(failure) => return Err((failure, reply)),
            Ok(sought) if op.dry_run => done.push((reply, Done::Sought(Ok(sought)))),
            Ok(sought) => {
                self.active = true;
                self.replies.push((reply, Reply::Sought(sought)));
            }
        }
        Ok(())
    }

    /// Notes that a group is done with what it was not sent.
    pub(super) fn pass(&mut self, subscription: SubscriptionUid, sent: u64, next: u64) {
        if let Some(team) = self.teams.get_mut(&subscription) {
            self.active |= team.pass(sent, next);
        }
    }

    /// A member joins; its assignments follow the answer.
    pub(super) fn join(&mut self, op: &JoinOp, reply: R, now: Instant, done: &mut Vec<(R, Done)>) {
        let joined = match self.team(op.subscription) {
            Ok(team) => team.join(op, reply.clone(), now, done),
            Err(failure) => Err(failure),
        };
        self.active |= joined.is_ok();
        done.push((reply, Done::Joined(joined)));
    }

    /// A member says that it is there.
    pub(super) fn heard(&mut self, op: &HeartbeatOp, now: Instant) -> Result<(), Failure> {
        self.team(op.subscription)?.heard(op, now)?;
        self.active = true;
        Ok(())
    }

    /// A member's request, for its assignments or to read, is over.
    pub(super) fn part(&mut self, id: SubscriptionId, now: Instant) {
        self.starting.retain(|starting| starting.op.id != id);
        for team in self.teams.values_mut() {
            self.active |= team.part(id, now);
        }
    }

    fn team(&mut self, subscription: SubscriptionUid) -> Result<&mut Team<R>, Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        if let Some(member) = self.groups.get(&subscription) {
            return Err(Failure::new(
                ErrorCode::INVALID_REQUEST,
                format!(
                    "subscription {} is {} and no consumer group: consume its messages and settle \
                     them",
                    member.view.name,
                    member.view.config.mode.as_str()
                ),
            ));
        }
        self.teams
            .get_mut(&subscription)
            .map(|team| &mut **team)
            .ok_or_else(|| unknown(subscription))
    }

    fn member(&mut self, subscription: SubscriptionUid) -> Result<&mut Member<R>, Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        if let Some(team) = self.teams.get(&subscription) {
            return Err(Failure::new(
                ErrorCode::INVALID_REQUEST,
                format!(
                    "subscription {} is a consumer group: join it, read its partitions, and \
                     commit offsets",
                    team.view.name
                ),
            ));
        }
        self.groups
            .get_mut(&subscription)
            .map(|member| &mut **member)
            .ok_or_else(|| unknown(subscription))
    }

    /// Detaches a consumer. What it holds goes to others at once if it
    /// `releases` it, and otherwise when its locks run out.
    pub(super) fn leave(&mut self, id: SubscriptionId, releases: bool, now: Instant, wall_ms: i64) {
        for member in self.groups.values_mut() {
            if let Some(at) = member.seats.iter().position(|seat| seat.id == id) {
                let seat = member.seats.remove(at);
                deliver::order(&mut member.seats);
                if !releases {
                    // It never got these, so it cannot be at work on them.
                    seat.give_back(&mut member.group, now, wall_ms);
                }
                member.group.detach(id.0, releases);
                self.active = true;
            }
        }
    }

    /// The copy of dying messages was written to the dead-letter stream, or
    /// not.
    pub(super) fn buried(
        &mut self,
        subscription: SubscriptionUid,
        offsets: &[u64],
        refused: Option<Failure>,
        now: Instant,
    ) {
        let Some(member) = self.groups.get_mut(&subscription) else {
            return;
        };
        member
            .burials
            .done(&mut member.group, offsets, refused, now);
        self.active = true;
    }

    // ---- a step ----

    /// Moves every group on, and appends what changed to the journal.
    pub(super) async fn advance(&mut self, mut home: Home<'_, S>, shard: &mut Shard<'_, R>) {
        self.active = false;
        self.unfinished = true;
        if self.rests_until.is_some_and(|at| at > shard.now) {
            return;
        }
        self.rests_until = None;
        let mut changed = self.needs_snapshot;
        for member in self.groups.values_mut() {
            member.group.tick(shard.now, shard.wall_ms);
            member.group.remove_below(home.log.start_offset().get());
            let looked = member.look(&mut home, shard).await;
            self.active |= looked.more;
            self.damaged |= looked.damaged;
            if let Some(failure) = looked.failure {
                member.end_seats(&failure, shard.done);
            }
            self.handed.clear();
            member
                .group
                .fill(shard.now, shard.wall_ms, &mut self.handed);
            // What was handed out, or ran out of time instead, may leave
            // room to look on.
            self.active |= member.group.has_changes()
                && member
                    .group
                    .wants()
                    .is_some_and(|at| at < home.log.committed_offset().get());
            for handed in self.handed.drain(..) {
                member.assign(&handed, shard.now);
            }
            member.claim(shard.waiting);
            changed |= member.group.has_changes();
        }
        for team in self.teams.values_mut() {
            team.tick(shard.now, shard.wall_ms);
            changed |= team.has_changes();
        }
        if changed {
            self.written = self.append(shard).await.err().map(Err);
        }
    }

    async fn append(&mut self, shard: &mut Shard<'_, R>) -> Result<(), StorageError> {
        if !self.needs_snapshot {
            self.value.clear();
            let mut writer = Writer::new(&mut self.value);
            write_groups(&mut writer, false, &mut self.groups, |_| true);
            write_teams(&mut writer, false, &mut self.teams, |_| true);
            let appended = self
                .journal
                .append(&self.value, shard.wall_ms, shard.no_tail);
            self.needs_snapshot = appended.await?;
        }
        if self.needs_snapshot {
            self.value.clear();
            let mut writer = Writer::new(&mut self.value);
            writer.snapshot();
            write_groups(&mut writer, true, &mut self.groups, |_| true);
            write_teams(&mut writer, true, &mut self.teams, |_| true);
            self.journal
                .append_snapshot(&self.value, shard.wall_ms, shard.no_tail)
                .await?;
            self.needs_snapshot = false;
        }
        Ok(())
    }

    /// Whether the step has to be [`finish`](Self::finish)ed.
    pub(super) fn is_unfinished(&self) -> bool {
        self.unfinished || self.deliver || self.written.is_some()
    }

    /// Lets out what the journal has now.
    pub(super) async fn finish(&mut self, mut home: Home<'_, S>, shard: &mut Shard<'_, R>) {
        self.unfinished = false;
        self.deliver = false;
        if let Some(Err(error)) = self.written.take() {
            self.lost_write(&error, shard).await;
        }
        for (reply, answer) in self.replies.drain(..) {
            shard.done.push((reply, answer.done(None)));
        }
        if self.failed.is_some() {
            return;
        }
        let end = home.log.committed_offset().get();
        for member in self.groups.values_mut() {
            // Going back can count something itself, which is not written
            // before the next snapshot.
            if !self.needs_snapshot {
                debug_assert!(!member.group.has_changes(), "all is written");
                member.written = *member.group.counts();
            }
            let delivered = member.deliver(&mut home, end, shard).await;
            self.deliver |= delivered.more;
            self.held_back |= delivered.held_back;
            self.active |= delivered.lost;
            self.damaged |= delivered.damaged;
            if let Some(failure) = delivered.failure {
                member.end_seats(&failure, shard.done);
                self.active = true;
            }
            let buried = member.bury(&mut home, shard).await;
            self.active |= buried;
            member.report(shard.findings);
        }
        for (&subscription, team) in &mut self.teams {
            if team.tell(shard.now, shard.done) {
                shard.expired.push(Expired {
                    partition: self.partition,
                    subscription,
                    epoch: team.view.epoch,
                });
            }
        }
        // One that fails is tried again, and if the journal takes nothing
        // more, the next write says so.
        let _ = self.journal.tidy(shard.now, shard.wall_ms).await;
        self.publish(home.stream, home.log, shard.now, shard.wall_ms);
        self.next_at = self
            .groups
            .values()
            .flat_map(|member| {
                let burial = member.burials.next_at(&member.group);
                let deadline = member.group.next_deadline(shard.now, shard.wall_ms);
                [deadline, burial]
            })
            .chain(self.teams.values().map(|team| team.next_deadline()))
            .flatten()
            .chain(self.rests_until)
            .min();
        if let Some(until) = self.rests_until {
            self.next_at = Some(until);
        }
    }

    /// Deals with a write that failed: what was about to leave does not.
    /// On a full disk the groups go back to what the journal has.
    async fn lost_write(&mut self, error: &StorageError, shard: &mut Shard<'_, R>) -> Failure {
        let failure = storage_failure(error);
        if !matches!(error, StorageError::DiskFull { .. }) {
            self.fail(&failure, shard.done);
            return failure;
        }
        for (reply, answer) in self.replies.drain(..) {
            shard.done.push((reply, answer.done(Some(&failure))));
        }
        self.refuse_starting(&failure, shard.done);
        let caches = (&mut *shard.no_tail, &mut *shard.reads.segments);
        match self.journal.replay(caches).await {
            Ok(images) => self.go_back(images, shard),
            Err(error) => self.fail(&unusable(&error), shard.done),
        }
        failure
    }

    fn refuse_starting(&mut self, failure: &Failure, done: &mut Vec<(R, Done)>) {
        for starting in self.starting.drain(..) {
            done.push((starting.reply, Done::Subscribed(Err(failure.clone()))));
        }
    }

    /// Takes every group back to what the journal has of it.
    fn go_back(&mut self, mut images: Images, shard: &Shard<'_, R>) {
        for (uid, team) in &mut self.teams {
            if let Some(image) = images.get(*uid) {
                team.go_back(image);
            }
        }
        let uids: Vec<_> = self.groups.keys().copied().collect();
        for uid in uids {
            let seed = self.seed(uid, shard.now);
            let Some(member) = self.groups.get_mut(&uid) else {
                continue;
            };
            let Some(image) = images.remove(uid) else {
                // It was never written, so nobody was told of it.
                continue;
            };
            let config = member.view.config.clone();
            let group = Group::restore(config, image, seed, shard.now, shard.wall_ms);
            let before = core::mem::replace(&mut member.group, group);
            // What was not written did not happen.
            let written = core::mem::take(&mut member.written);
            add_counts(&mut member.counted, &written);
            member.burials.reset();
            for seat in &mut member.seats {
                seat.empty();
                if let Some(consumer) = before.consumer(seat.id.0) {
                    // It was attached, so there is a place for it.
                    let _ = member.group.attach(consumer);
                }
            }
        }
        self.needs_snapshot = true;
        self.rests_until = Some(shard.now.saturating_add(FULL_WAIT));
    }

    /// Stops serving the groups: every consumer learns why.
    pub(super) fn fail(&mut self, failure: &Failure, done: &mut Vec<(R, Done)>) {
        self.failed.get_or_insert_with(|| failure.clone());
        for (reply, answer) in self.replies.drain(..) {
            done.push((reply, answer.done(Some(failure))));
        }
        self.refuse_starting(failure, done);
        for member in self.groups.values_mut() {
            member.end_seats(failure, done);
        }
        for team in self.teams.values_mut() {
            team.end(failure, done);
        }
    }

    /// Why the groups are not served.
    pub(super) const fn failure(&self) -> Option<&Failure> {
        self.failed.as_ref()
    }

    /// What became of each group's messages since the partition was opened.
    pub(super) fn counts(&self) -> impl Iterator<Item = (&SubscriptionView, Counts)> {
        self.groups.values().map(|member| {
            let mut counts = member.counted;
            add_counts(&mut counts, member.group.counts());
            (&*member.view, counts)
        })
    }

    fn publish(&self, stream: &StreamView, log: &PartitionLog<S>, now: Instant, wall_ms: i64) {
        let Some(index) = stream.index_of(self.partition) else {
            return;
        };
        let (start, end) = (log.start_offset().get(), log.committed_offset().get());
        for member in self.groups.values() {
            let stats = member.group.stats();
            let known = stats.available + stats.in_flight + stats.waiting + stats.dying;
            if let Some(standings) = member.view.standings.get(index) {
                let rests = member.group.rests_until();
                let rests_until_ms = rests.map_or(0, |until| {
                    let left = until.saturating_duration_since(now).as_millis();
                    wall_ms.saturating_add(i64::try_from(left).unwrap_or(i64::MAX))
                });
                standings.set(Standing {
                    oldest: member.group.oldest(),
                    backlog: known + end.saturating_sub(member.group.end()),
                    in_flight: stats.in_flight,
                    waiting: stats.waiting,
                    dying: stats.dying,
                    consumers: member.group.consumers() as u64,
                    refused: member.burials.refused(),
                    dead_letter_error: member.burials.error(),
                    rests_until_ms,
                });
            }
        }
        for team in self.teams.values() {
            if let Some(standings) = team.view.standings.get(index) {
                standings.set(team.standing(start, end));
            }
        }
    }

    /// Syncs and closes the journal.
    pub(super) fn close(
        self,
        no_tail: &mut TailCache,
    ) -> impl Future<Output = Result<(), StorageError>> + use<S, R> {
        self.journal.close(no_tail)
    }
}

/// What looking at the log came to.
#[derive(Default)]
struct Looked {
    /// There is more, for the next step.
    more: bool,
    damaged: bool,
    /// The log cannot be read.
    failure: Option<Failure>,
}

impl<R: Clone> Member<R> {
    fn new(view: &Arc<SubscriptionView>, group: Group) -> Self {
        Self {
            view: Arc::clone(view),
            group,
            seats: Vec::new(),
            waiting: None,
            tries: 0,
            scouted: 0,
            burials: Burials::new(),
            said_rest: false,
            counted: Counts::default(),
            written: Counts::default(),
        }
    }

    fn end(mut self, failure: &Failure, done: &mut Vec<(R, Done)>) {
        self.end_seats(failure, done);
    }

    fn end_seats(&mut self, failure: &Failure, done: &mut Vec<(R, Done)>) {
        for seat in self.seats.drain(..) {
            self.group.detach(seat.id.0, false);
            done.push((seat.reply, Done::Ended(failure.clone())));
        }
    }

    /// What the operator should know of it, once for each change.
    fn report(&mut self, findings: &mut Vec<Finding>) {
        let name = &self.view.name;
        findings.extend(self.burials.finding(name));
        let rests = self.group.rests_until().is_some();
        if rests != self.said_rest {
            self.said_rest = rests;
            let name = name.as_str().into();
            findings.push(if rests {
                Finding::Rests(name)
            } else {
                Finding::Tries(name)
            });
        }
    }

    /// Reads the log on for as long as the group can use more messages.
    async fn look<S: Fs + Clone>(
        &mut self,
        home: &mut Home<'_, S>,
        shard: &mut Shard<'_, R>,
    ) -> Looked {
        let mut looked = Looked::default();
        let wanted = self.group.wants().is_some();
        // Messages end in time though nobody takes any.
        let watches = self.watches(home, shard, &mut looked).await;
        if !wanted && !watches {
            return looked;
        }
        // One batch may be a part of what its consumers have room for. If the
        // step went on with that, a partition that fell behind would get one
        // small batch further with each step, however many wait.
        let appetite = self.group.appetite();
        let takes =
            |group: &Group| group.takes_more(appetite) && wanted || watches && group.watches() > 0;
        let mut left = LOOK_BYTES;
        while takes(&self.group) {
            let from = self.group.end();
            // The locks and waits of its own strays bring the group back.
            if self.group.strays() >= OWN_STRAYS && shard.waiting.is_spent() {
                break;
            }
            if from >= home.log.committed_offset().get() {
                break;
            }
            if left == 0 {
                looked.more = true;
                break;
            }
            let found = shard.stretches.find(
                home,
                from,
                &mut shard.reads,
                (&mut *shard.scratch, &mut *shard.buffers),
                &mut self.tries,
            );
            match found.await {
                Found::Here(at) => {
                    left = left.saturating_sub(shard.stretches.batch(at).2.len());
                    self.load(at, &takes, shard);
                    self.claim(shard.waiting);
                }
                // They are gone, and count for nobody.
                Found::Nothing(next) => self.group.skip_to(next),
                Found::Damaged(damage) => {
                    self.lose(from, &damage);
                    looked.damaged = true;
                }
                Found::Unfit(failure) => {
                    looked.failure = Some(failure);
                    break;
                }
                Found::Failed(error) => {
                    looked.failure = Some(storage_failure(&error));
                    break;
                }
                // The blocks that come wake the partition.
                Found::Later | Found::Gone => break,
            }
        }
        looked
    }

    /// Whether the group is to know the messages ahead of those that its
    /// consumers have room for, because the time to live of one may end.
    async fn watches<S: Fs + Clone>(
        &mut self,
        home: &mut Home<'_, S>,
        shard: &mut Shard<'_, R>,
        looked: &mut Looked,
    ) -> bool {
        let (end, room) = (self.group.end(), self.group.watches() as u64);
        if room == 0 {
            return false;
        }
        if home.fielded.is_from(end) {
            return true;
        }
        if end >= home.fielded.unknown_below {
            return false;
        }
        // What was there before the partition was opened is looked at once,
        // about as far as the group would know it.
        let reach = self.group.settled_ahead() + room * self.view.filter.as_ref().map_or(1, |_| 16);
        let until = home.fielded.unknown_below.min(end.saturating_add(reach));
        let mut left = LOOK_BYTES;
        loop {
            let from = end.max(self.scouted);
            if from >= until {
                return false;
            }
            if left == 0 {
                looked.more = true;
                return false;
            }
            let found = shard.stretches.find(
                home,
                from,
                &mut shard.reads,
                (&mut *shard.scratch, &mut *shard.buffers),
                &mut self.tries,
            );
            self.scouted = match found.await {
                Found::Here(at) => {
                    let (_, last, bytes) = shard.stretches.batch(at);
                    left = left.saturating_sub(bytes.len());
                    let fields = shard
                        .stretches
                        .view(at)
                        .is_some_and(|v| v.has_queue_fields());
                    if fields {
                        return true;
                    }
                    last.saturating_add(1)
                }
                Found::Nothing(next) => next,
                Found::Damaged(damage) => past(from, damage.resume),
                // The blocks that come wake the partition, and who takes
                // messages hears of a failure.
                Found::Later | Found::Gone | Found::Unfit(_) | Found::Failed(_) => return false,
            };
        }
    }

    /// Counts what the group keeps in memory now.
    fn claim(&mut self, budget: &Budget) {
        let strays = self.group.strays();
        if strays == 0 {
            self.waiting = None;
            return;
        }
        let waiting = self.waiting.get_or_insert_default();
        if strays != waiting.0 {
            **waiting = (strays, budget.claim(strays * STRAY_BYTES));
        }
    }

    /// Passes over what the disk damaged, from `from` on.
    fn lose(&mut self, from: u64, damage: &Damage) {
        let last = past(from, damage.resume) - 1;
        self.group.remove(Range { base: from, last });
    }

    /// Tells the group of the messages of a batch, for as long as it `takes`
    /// more.
    fn load(&mut self, at: usize, takes: &impl Fn(&Group) -> bool, shard: &mut Shard<'_, R>) {
        let (base, last, bytes) = shard.stretches.batch(at);
        let group = &mut self.group;
        let from = group.end().max(base);
        let rest = Range { base: from, last };
        let Some(view) = shard.stretches.view(at) else {
            group.remove(rest);
            return;
        };
        if view.attributes().is_control() {
            group.skip_to(last.saturating_add(1));
            return;
        }
        let (now, wall_ms) = (shard.now, shard.wall_ms);
        let count = u64::from(view.record_count().unsigned_abs());
        let size = u32::try_from(bytes.len() as u64 / count.max(1)).unwrap_or(u32::MAX);
        let filter = self.view.filter.as_deref();
        let keyed = group.config().mode == Mode::KeyShared;
        if filter.is_none() && !keyed && !view.has_queue_fields() && has_all(base, last, count) {
            // Every offset is a message like the others: no need to read
            // them.
            let meta = share::Meta {
                size,
                ..share::Meta::default()
            };
            for offset in from..=last {
                group.load(offset, Some(&meta), now, wall_ms);
                if !takes(group) {
                    return;
                }
            }
            return;
        }
        let Ok(records) = view.records(shard.scratch, &Limits::DEFAULT) else {
            group.remove(rest);
            return;
        };
        for record in records {
            let Ok(record) = record else {
                group.remove(Range {
                    base: group.end(),
                    last,
                });
                return;
            };
            let offset = base.saturating_add_signed(record.offset_delta.into());
            if offset < from {
                continue;
            }
            let meta = meta_of(&record, size, keyed, filter);
            group.load(offset, meta.as_ref(), now, wall_ms);
            if !takes(group) {
                return;
            }
        }
        group.skip_to(last.saturating_add(1));
    }
}

/// Whether `count` records are one for each offset from `base` to `last`.
const fn has_all(base: u64, last: u64, count: u64) -> bool {
    last - base + 1 == count
}

/// Where to go on after `from` could not be read: at `resume`, and past
/// `from` in any case.
fn past(from: u64, resume: Offset) -> u64 {
    resume.get().max(from + 1)
}

/// What a group has to know of a record, or `None` if it is not for it.
fn meta_of(
    record: &RecordView<'_>,
    size: u32,
    keyed: bool,
    filter: Option<&SubjectFilter>,
) -> Option<share::Meta> {
    // A record is checked when it is produced, so this is of one that the
    // node never took in.
    let fields = Reserved::parse(record.headers.clone()).unwrap_or_default();
    if let Some(filter) = filter {
        let subject = fields.subject.and_then(|name| Subject::new(name).ok())?;
        if !filter.matches(subject) {
            return None;
        }
    }
    Some(share::Meta {
        size,
        key: record
            .key
            .filter(|_| keyed)
            .map(|key| HashVersion::CURRENT.hash(key)),
        deliver_at_ms: fields.deliver_at_ms.unwrap_or(0),
        expires_at_ms: fields.expires_at_ms.unwrap_or(0),
    })
}

/// Writes what the journal lacks of the share groups that `stays` is true
/// for, or `all` of them.
fn write_groups<R>(
    writer: &mut Writer<'_>,
    all: bool,
    groups: &mut BTreeMap<SubscriptionUid, Box<Member<R>>>,
    stays: impl Fn(&SubscriptionUid) -> bool,
) {
    for (&uid, member) in groups.iter_mut().filter(|(uid, _)| stays(uid)) {
        if all {
            writer.group(uid);
            member.group.snapshot(writer);
        } else if member.group.has_changes() {
            writer.group(uid);
            member.group.write_changes(writer);
        }
    }
}

/// As [`write_groups`], for the consumer groups.
fn write_teams<R: Clone>(
    writer: &mut Writer<'_>,
    all: bool,
    teams: &mut BTreeMap<SubscriptionUid, Box<Team<R>>>,
    stays: impl Fn(&SubscriptionUid) -> bool,
) {
    for (&uid, team) in teams.iter_mut().filter(|(uid, _)| stays(uid)) {
        if all {
            writer.group(uid);
            team.snapshot(writer);
        } else if team.has_changes() {
            writer.group(uid);
            team.write_changes(writer);
        }
    }
}

/// The offset where a group that begins at `start` begins.
async fn begin<S: Fs + Clone>(log: &mut PartitionLog<S>, start: Start) -> Result<u64, Failure> {
    let offset = match start {
        Start::Earliest => log.start_offset(),
        Start::Latest => log.committed_offset(),
        Start::Timestamp(ms) => log
            .offset_for_time(ms)
            .await
            .map_err(|e| storage_failure(&e))?
            .unwrap_or_else(|| log.committed_offset()),
    };
    Ok(offset.get())
}

fn add_counts(to: &mut Counts, from: &Counts) {
    to.delivered += from.delivered;
    to.redelivered += from.redelivered;
    to.acked += from.acked;
    to.locks_lost += from.locks_lost;
    for (to, from) in to.dropped.iter_mut().zip(from.dropped) {
        *to += from;
    }
}

pub(super) fn unknown(subscription: SubscriptionUid) -> Failure {
    Failure::new(
        ErrorCode::UNKNOWN_SUBSCRIPTION,
        format!("no subscription {subscription} on this partition; it may have been deleted"),
    )
}

fn unusable(error: &JournalFailure) -> Failure {
    let full = match error {
        JournalFailure::Storage(StorageError::DiskFull { .. }) => true,
        JournalFailure::Storage(StorageError::Io { source, .. }) => is_no_space(source),
        _ => false,
    };
    if full {
        let failure = Failure::new(
            ErrorCode::STORAGE_FULL,
            format!(
                "the partition's subscriptions are not served until the disk has room: {error}"
            ),
        );
        return failure.retry_after(DISK_FULL_RETRY_MS);
    }
    Failure::new(
        ErrorCode::STORAGE_ERROR,
        format!(
            "the partition's subscriptions are not served, and what they know is left as it is: \
             {error}"
        ),
    )
}

#[cfg(test)]
mod tests;
