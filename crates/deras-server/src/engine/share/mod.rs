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

mod deliver;
mod journal;
mod stretch;

use core::time::Duration;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use deras_core::share::journal::{Change, Images, Range, Writer};
use deras_core::share::{self, AttachError, Consumer, Counts, Group, Handed, How, Mode};
use deras_core::subject::{FilterBuffers, SubjectFilter};
use deras_io::{Fs, Instant, is_no_space};
use deras_meta::Start;
use deras_proto::batch::{Limits, RecordView, reserved::Reserved};
use deras_proto::error::ErrorCode;
use deras_proto::route::HashVersion;
use deras_proto::subject::Subject;
use deras_proto::{Offset, PartitionUid, SubscriptionUid};
use deras_storage::{Damage, PartitionLog, StorageError, TailCache};

use self::deliver::Seat;
use self::journal::{Journal, JournalFailure, image_of};
use self::stretch::Found;
pub(super) use self::stretch::{Reads, Stretch};
use super::budget::{Budget, Claim};
use super::data::{DataOp, Done, Failure, SubscriptionId};
use super::error::{DISK_FULL_RETRY_MS, storage_failure};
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

/// How long dead letters wait for another try, at first and at most.
const BURIAL_WAITS: (Duration, Duration) = (Duration::from_secs(1), Duration::from_mins(1));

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
    /// written, or not.
    #[must_use]
    pub fn done(self, written: bool) -> DataOp {
        DataOp::Buried {
            partition: self.from,
            subscription: self.subscription,
            offsets: self.offsets,
            written,
        }
    }
}

/// What of the shard the groups of a partition work with.
pub(super) struct Shard<'a, R> {
    pub(super) reads: Reads<'a>,
    /// Of the journals, which are never read from it.
    pub(super) no_tail: &'a mut TailCache,
    pub(super) stretch: &'a mut Stretch,
    pub(super) scratch: &'a mut Vec<u8>,
    pub(super) buffers: &'a mut FilterBuffers,
    pub(super) pool: &'a Pool,
    pub(super) unsent: &'a Budget,
    pub(super) waiting: &'a Budget,
    pub(super) max_push: usize,
    pub(super) done: &'a mut Vec<(R, Done)>,
    pub(super) burials: &'a mut Vec<Burial>,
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
    /// Dying messages whose copy is under way.
    burying: usize,
    /// When dead letters are tried again, and how long to wait after that.
    bury_at: Option<Instant>,
    bury_wait: Duration,
    /// What became of its messages before the group was last read back.
    counted: Counts,
    /// What the group had counted when the journal was last written.
    written: Counts,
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
    /// Settlements to answer once the journal has them.
    replies: Vec<(R, SettleDone)>,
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
}

impl<S: Fs + Clone, R> Shares<S, R> {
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
        self.groups
            .values()
            .map(|member| member.group.oldest())
            .min()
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
        self.update(home.stream);
        let gone: Vec<_> = self
            .groups
            .keys()
            .copied()
            .filter(|&uid| home.stream.subscription(uid).is_none())
            .collect();
        let mut new = Vec::new();
        for view in &home.stream.subscriptions {
            if !self.groups.contains_key(&view.uid) {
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
        for (&uid, member) in &mut self.groups {
            if gone.contains(&uid) {
                if !self.needs_snapshot {
                    writer.group(uid);
                    writer.change(&Change::Delete);
                }
            } else if self.needs_snapshot {
                writer.group(uid);
                member.group.snapshot(&mut writer);
            } else if member.group.has_changes() {
                writer.group(uid);
                member.group.write_changes(&mut writer);
            }
        }
        for (view, start) in &new {
            writer.group(view.uid);
            writer.change(&Change::Create { start: *start });
        }
        let written = self.write_now(shard).await;
        if let Err(error) = written {
            // Nothing was taken on: the groups are as before.
            return Err(self.lost_write(&error, shard).await);
        }
        for uid in gone {
            if let Some(member) = self.groups.remove(&uid) {
                let failure = Failure::new(
                    ErrorCode::UNKNOWN_SUBSCRIPTION,
                    format!("subscription {} was deleted", member.view.name),
                );
                member.end(&failure, shard.done);
            }
        }
        for (view, start) in new {
            let seed = self.seed(view.uid, shard.now);
            let group = Group::new(view.config.clone(), start, seed);
            self.groups
                .insert(view.uid, Box::new(Member::new(view, group)));
        }
        self.publish(home.stream, home.log);
        self.active = true;
        Ok(())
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
    pub(super) fn update(&mut self, stream: &StreamView) {
        for (uid, member) in &mut self.groups {
            let Some(view) = stream.subscription(*uid) else {
                continue;
            };
            if view.epoch != member.view.epoch {
                member.group.set_config(view.config.clone());
                member.bury_at = None;
            }
            // The gauges may be others too.
            member.view = Arc::clone(view);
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
        self.groups.contains_key(&subscription)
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
        member.seats.push(Seat::new(op.id, reply.clone()));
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
                self.replies.push((reply, answer));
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
        self.replies.push((reply.clone(), answer));
        Ok(())
    }

    fn member(&mut self, subscription: SubscriptionUid) -> Result<&mut Member<R>, Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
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
        written: bool,
        now: Instant,
    ) {
        let Some(member) = self.groups.get_mut(&subscription) else {
            return;
        };
        member.burying = member.burying.saturating_sub(offsets.len());
        for &offset in offsets {
            if written {
                member.group.buried(offset);
            } else {
                member.group.bury_again(offset);
            }
        }
        if written {
            member.bury_wait = BURIAL_WAITS.0;
        } else {
            member.rest_burials(now);
        }
        self.active = true;
    }

    // ---- a step ----

    /// Moves every group on, and appends what changed to the journal.
    pub(super) async fn advance(&mut self, home: Home<'_, S>, shard: &mut Shard<'_, R>) {
        self.active = false;
        self.unfinished = true;
        if self.rests_until.is_some_and(|at| at > shard.now) {
            return;
        }
        self.rests_until = None;
        shard.stretch.clear();
        let mut changed = self.needs_snapshot;
        for member in self.groups.values_mut() {
            member.group.tick(shard.now);
            member.group.remove_below(home.log.start_offset().get());
            let looked = member.look(home.log, shard).await;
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
        if changed {
            self.written = self.append(shard).await.err().map(Err);
        }
    }

    async fn append(&mut self, shard: &mut Shard<'_, R>) -> Result<(), StorageError> {
        if !self.needs_snapshot {
            self.value.clear();
            let mut writer = Writer::new(&mut self.value);
            for (&uid, member) in &mut self.groups {
                if member.group.has_changes() {
                    writer.group(uid);
                    member.group.write_changes(&mut writer);
                }
            }
            let appended = self
                .journal
                .append(&self.value, shard.wall_ms, shard.no_tail);
            self.needs_snapshot = appended.await?;
        }
        if self.needs_snapshot {
            self.value.clear();
            let mut writer = Writer::new(&mut self.value);
            writer.snapshot();
            for (&uid, member) in &mut self.groups {
                writer.group(uid);
                member.group.snapshot(&mut writer);
            }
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
    pub(super) async fn finish(&mut self, home: Home<'_, S>, shard: &mut Shard<'_, R>) {
        self.unfinished = false;
        self.deliver = false;
        if let Some(Err(error)) = self.written.take() {
            self.lost_write(&error, shard).await;
        }
        for (reply, answer) in self.replies.drain(..) {
            shard.done.push((reply, Done::Settled(answer)));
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
            let delivered = member.deliver(home.log, end, shard).await;
            self.deliver |= delivered.more;
            self.held_back |= delivered.held_back;
            self.active |= delivered.lost;
            self.damaged |= delivered.damaged;
            if let Some(failure) = delivered.failure {
                member.end_seats(&failure, shard.done);
                self.active = true;
            }
            let buried = member.bury(home.log, home.stream, shard).await;
            self.active |= buried;
        }
        // One that fails is tried again, and if the journal takes nothing
        // more, the next write says so.
        let _ = self.journal.tidy(shard.now, shard.wall_ms).await;
        self.publish(home.stream, home.log);
        self.next_at = self
            .groups
            .values()
            .flat_map(|member| {
                // Without dying messages there is nothing to try again.
                let bury_at = member.bury_at.filter(|_| member.group.has_burials());
                [member.group.next_deadline(), bury_at]
            })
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
        for (_, answer) in &mut self.replies {
            *answer = SettleDone::failed(failure.clone());
        }
        let caches = (&mut *shard.no_tail, &mut *shard.reads.segments);
        match self.journal.replay(caches).await {
            Ok(images) => self.go_back(images, shard),
            Err(error) => self.fail(&unusable(&error), shard.done),
        }
        failure
    }

    /// Takes every group back to what the journal has of it.
    fn go_back(&mut self, mut images: Images, shard: &Shard<'_, R>) {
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
            member.burying = 0;
            member.bury_at = None;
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
        for (reply, _) in self.replies.drain(..) {
            let answer = SettleDone::failed(failure.clone());
            done.push((reply, Done::Settled(answer)));
        }
        for member in self.groups.values_mut() {
            member.end_seats(failure, done);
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

    fn publish(&self, stream: &StreamView, log: &PartitionLog<S>) {
        let Some(index) = stream.index_of(self.partition) else {
            return;
        };
        let end = log.committed_offset().get();
        for member in self.groups.values() {
            let stats = member.group.stats();
            let known = stats.available + stats.in_flight + stats.waiting + stats.dying;
            if let Some(standings) = member.view.standings.get(index) {
                standings.set(Standing {
                    oldest: member.group.oldest(),
                    backlog: known + end.saturating_sub(member.group.end()),
                    in_flight: stats.in_flight,
                    waiting: stats.waiting,
                    dying: stats.dying,
                    consumers: member.group.consumers() as u64,
                });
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
            burying: 0,
            bury_at: None,
            bury_wait: BURIAL_WAITS.0,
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

    fn rest_burials(&mut self, now: Instant) {
        self.bury_at = Some(now.saturating_add(self.bury_wait));
        self.bury_wait = (self.bury_wait * 2).min(BURIAL_WAITS.1);
    }

    /// Reads the log on for as long as the group can use more messages.
    async fn look<S: Fs + Clone>(
        &mut self,
        log: &mut PartitionLog<S>,
        shard: &mut Shard<'_, R>,
    ) -> Looked {
        let mut looked = Looked::default();
        let mut left = LOOK_BYTES;
        while let Some(from) = self.group.wants() {
            // The locks and waits of its own strays bring the group back.
            if self.group.strays() >= OWN_STRAYS && shard.waiting.is_spent() {
                break;
            }
            if from >= log.committed_offset().get() {
                break;
            }
            if left == 0 {
                looked.more = true;
                break;
            }
            let found = shard
                .stretch
                .find(log, from, &mut shard.reads, &mut self.tries);
            match found.await {
                Found::Here(at) => {
                    left = left.saturating_sub(shard.stretch.batch(at).2.len());
                    self.load(at, log.partition(), shard);
                    self.claim(shard.waiting);
                }
                Found::Damaged(damage) => {
                    self.lose(from, &damage);
                    looked.damaged = true;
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

    /// Tells the group of the messages of a batch, until it knows enough.
    fn load(&mut self, at: usize, partition: PartitionUid, shard: &mut Shard<'_, R>) {
        let (base, last, bytes) = shard.stretch.batch(at);
        let group = &mut self.group;
        let from = group.end().max(base);
        let rest = Range { base: from, last };
        let Some(view) = shard.stretch.view(at, partition) else {
            group.remove(rest);
            return;
        };
        if view.attributes().is_control() {
            group.skip_to(last.saturating_add(1));
            return;
        }
        let (now, wall_ms) = (shard.now, shard.wall_ms);
        let appetite = group.appetite();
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
                if !group.takes_more(appetite) {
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
            if !group.takes_more(appetite) {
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
