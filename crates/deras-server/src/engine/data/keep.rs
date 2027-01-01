// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What each partition keeps: the limits of its stream, purges, and publishes
//! that expect something of what is there (ADR 0020).
//!
//! A partition has a [`Keeper`] only if its stream asks for one of these, or
//! a purge took something its segments still hold. The keeper's cut is told
//! of batches once they are committed, from the log, so what a full disk or a
//! crash discarded never counted.

use std::collections::{HashMap, HashSet};

use deras_core::cut::{Cut, Full, Limits as CutLimits, MAX_SUBJECTS, Removed as Gone};
use deras_core::subject::{FilterBuffers, SubjectFilter};
use deras_io::{Fs, Instant};
use deras_proto::batch::{self, BatchView, Decoded, Limits, reserved::Reserved};
use deras_proto::error::ErrorCode;
use deras_proto::subject::{Pattern, Subject};
use deras_proto::{Offset, PartitionUid, StreamUid};
use deras_storage::{
    Appended, Retention, SegmentCache, StorageError, TailCache, read_cut, write_cut,
};

use super::{COLD_TRIES, Done, Failure, Partitions, Position, ProduceOp, RetentionRun, Served};
use super::{read_log, retention_of};
use crate::engine::error::storage_failure;
use crate::engine::health::Finding;

/// Bytes of the log read at a time to tell the cut of it.
const READ_BYTES: usize = 1 << 20;

/// Bytes of the log read in a step while the cut is behind, because the
/// stream has new limits.
const BEHIND_BYTES: usize = 8 << 20;

/// Bytes of batches after which the cut is written again, so that opening a
/// partition reads no more than that. A large cut is written less often.
const WRITE_AFTER: u64 = 64 << 20;

/// Subjects looked at in one sweep, and when the next one is due: at once,
/// almost, until every subject was looked at, and then after a while.
const SWEEP_SUBJECTS: usize = 4096;
/// How many subjects a partition knows at most: tests come up to it.
const MOST_SUBJECTS: usize = if cfg!(test) { 4 } else { MAX_SUBJECTS };
const SWEEP_PAUSE: core::time::Duration = core::time::Duration::from_millis(10);
const SWEEP_EVERY: core::time::Duration = core::time::Duration::from_secs(1);

/// What a publish expects to be the last message, of the partition or of its
/// own subject.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expect {
    /// Whether the last message of the batch's subject counts, and not that
    /// of the partition.
    pub of_subject: bool,
    /// Its offset, or `None` if there is to be none.
    pub last: Option<Offset>,
}

/// Remove what a stream's partition holds below an offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseOp {
    /// The partition.
    pub partition: PartitionUid,
    /// Everything before this goes.
    pub to: Position,
    /// Only messages whose subject matches, if given.
    pub pattern: Option<Pattern>,
}

/// What an [`EraseOp`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Erased {
    /// The partition's first offset now.
    pub start: Offset,
    /// Everything before this went.
    pub below: Offset,
    /// How many messages went, if that is known without reading them.
    pub messages: Option<u64>,
}

/// Messages that went from one stream's partitions on a shard since it
/// started, by reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Dropped {
    /// The stream.
    pub stream: StreamUid,
    /// How many, by reason.
    pub messages: Gone,
}

/// Appended in this step and not committed yet, so the cut knows nothing of
/// it.
#[derive(Debug, Default)]
struct Pending {
    messages: u64,
    bytes: u64,
    /// The last offset of each subject, if the cut knows subjects.
    last: HashMap<Box<str>, u64>,
    /// A full disk discarded some of it, and it is not known which.
    is_unsure: bool,
}

impl Pending {
    fn clear(&mut self) {
        (self.messages, self.bytes, self.is_unsure) = (0, 0, false);
        self.last.clear();
    }
}

/// Why a produce is refused.
#[derive(Debug)]
pub(super) struct Refused {
    pub(super) failure: Failure,
    /// The offset after the last message, if the produce expected another one.
    pub(super) end: Offset,
}

impl From<Failure> for Refused {
    fn from(failure: Failure) -> Self {
        let end = Offset::ZERO;
        Self { failure, end }
    }
}

/// Whether old messages make way for each batch the cut is told of.
#[derive(Clone, Copy, Debug)]
enum MakingWay {
    /// Not yet: only once it knows of all of them.
    Later,
    /// Yes, but for those from this offset on.
    Down { to: Option<u64> },
}

/// Follows what a partition keeps.
#[derive(Debug)]
pub(super) struct Keeper {
    cut: Cut,
    pending: Pending,
    /// The stream's limits are others than those of the cut.
    refit: bool,
    /// The cut is being told of the log again, a little in each step.
    catches_up: bool,
    /// Bytes of batches told since the cut was written.
    told: u64,
    /// The size of the cut when it was written.
    size: u64,
    /// The cut is not on the disk as it is, and has to be.
    unwritten: bool,
    /// When subjects are looked at next.
    sweep_at: Option<Instant>,
    /// What was counted of [`Cut::removed`].
    counted: Gone,
}

impl Keeper {
    fn new(cut: Cut) -> Self {
        Self {
            cut,
            pending: Pending::default(),
            refit: false,
            catches_up: false,
            told: 0,
            size: 0,
            unwritten: false,
            sweep_at: None,
            counted: Gone::default(),
        }
    }

    /// What is there of the partition.
    pub(super) const fn cut(&self) -> &Cut {
        &self.cut
    }

    /// Whether batches wait to be told of that were committed before.
    fn is_behind(&self, committed: Offset) -> bool {
        self.cut.next() < committed.get()
    }
}

/// Which records of a partition a reader gets.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::engine) struct Keep<'a> {
    pub(in crate::engine) filter: Option<&'a SubjectFilter>,
    pub(in crate::engine) cut: Option<&'a Cut>,
}

impl<'a> Keep<'a> {
    pub(super) fn new(filter: Option<&'a SubjectFilter>, keeper: Option<&'a Keeper>) -> Self {
        let cut = keeper.map(|keeper| &keeper.cut);
        Self { filter, cut }
    }

    /// Whether the reader gets every record from `offset` on.
    pub(in crate::engine) fn has_all_from(&self, offset: Offset) -> bool {
        self.filter.is_none() && self.cut.is_none_or(|cut| cut.is_whole_from(offset.get()))
    }

    fn has(&self, subject: Subject<'_>, offset: Offset) -> bool {
        self.filter.is_none_or(|filter| filter.matches(subject))
            && self.cut.is_none_or(|cut| cut.has(subject, offset.get()))
    }

    /// Appends the batches of `stored` to `out`, cut to the records that the
    /// reader gets. Returns how many batches are left, and the offset after
    /// the last of them.
    pub(in crate::engine) fn sift(
        &self,
        stored: &[u8],
        partition: PartitionUid,
        scratch: &mut Vec<u8>,
        buffers: &mut FilterBuffers,
        out: &mut Vec<u8>,
    ) -> Result<(u32, Offset), Failure> {
        let limits = Limits::DEFAULT;
        let (mut count, mut end) = (0, Offset::ZERO);
        let mut rest = stored;
        while !rest.is_empty() {
            let Ok(Decoded::Batch(view, len)) = batch::decode(rest, partition, &limits) else {
                return Err(Failure::new(
                    ErrorCode::STORAGE_ERROR,
                    "a stored batch could not be read back to look at its subjects",
                ));
            };
            let has = |subject: Subject<'_>, offset| self.has(subject, offset);
            let is_left = if self.has_all_from(view.base_offset()) {
                out.extend_from_slice(&rest[..len]);
                true
            } else {
                match deras_core::subject::sift(&view, has, scratch, &limits, buffers, out) {
                    Ok(deras_core::subject::Filtered::Unchanged) => {
                        out.extend_from_slice(&rest[..len]);
                        true
                    }
                    Ok(deras_core::subject::Filtered::Reencoded { .. }) => true,
                    Ok(_) => false,
                    Err(e) => {
                        return Err(Failure::new(
                            ErrorCode::STORAGE_ERROR,
                            format!("a stored batch could not be filtered: {e}"),
                        ));
                    }
                }
            };
            if is_left {
                count += 1;
                end = after(&view);
            }
            rest = &rest[len..];
        }
        Ok((count, end))
    }
}

/// The subject of each record of `batch`, with its place in the batch.
fn each_subject(
    batch: &[u8],
    partition: PartitionUid,
    scratch: &mut Vec<u8>,
    mut then: impl FnMut(Subject<'_>, u64),
) {
    let Ok(Decoded::Batch(view, _)) = batch::decode(batch, partition, &Limits::DEFAULT) else {
        return;
    };
    let Ok(records) = view.records(scratch, &Limits::DEFAULT) else {
        return;
    };
    for record in records.flatten() {
        let fields = Reserved::parse(record.headers).unwrap_or_default();
        if let Some(Ok(subject)) = fields.subject.map(Subject::new) {
            then(subject, u64::try_from(record.offset_delta).unwrap_or(0));
        }
    }
}

/// How long a producer waits before it tries a full stream again.
const FULL_RETRY_MS: u32 = 100;

fn full(full: &Full) -> Failure {
    match full {
        Full::TooLarge { .. } => Failure::new(ErrorCode::BATCH_TOO_LARGE, full.to_string()),
        _ => Failure::new(
            ErrorCode::STREAM_FULL,
            format!("{full}; there is room again once messages are done or removed"),
        )
        .retry_after(FULL_RETRY_MS),
    }
}

/// The offset after the last one of a batch.
fn after(view: &BatchView<'_>) -> Offset {
    let last = u64::try_from(view.last_offset_delta()).unwrap_or(0);
    Offset::new(view.base_offset().get() + last + 1)
}

/// The caches and buffers that reading the log for a cut goes through.
pub(super) struct Reading<'a, S: Fs> {
    pub(super) fs: &'a S,
    pub(super) tail: &'a mut TailCache,
    pub(super) segments: &'a mut SegmentCache,
    pub(super) data: &'a mut Vec<u8>,
    pub(super) scratch: &'a mut Vec<u8>,
}

impl<S: Fs + Clone, R> Served<S, R> {
    /// The oldest message that must not make way for a new one.
    fn held(&self) -> Option<u64> {
        retention_of(self).held_from.map(Offset::get)
    }

    /// Reads what the partition kept before it was opened, and hides the
    /// rest. A file that is of no use is reported, and what it hid is there
    /// again.
    pub(super) async fn restore(&mut self, fs: &S) -> Result<Option<Finding>, StorageError> {
        let log = self.partition.log();
        let (start, end) = (log.start_offset().get(), log.next_offset().get());
        let read = read_cut(fs, log.dir(), log.partition()).await?;
        let decoded = read.map(|read| {
            let body = read.map_err(|error| error.to_string())?;
            let cut = Cut::decode(&body).map_err(|error| error.to_string())?;
            Ok((cut, body.len() as u64))
        });
        let decoded: Option<Result<_, String>> = decoded;
        let (cut, size, finding) = match decoded {
            Some(Ok((cut, size))) => (cut, size, None),
            // Limits write it first of all, so there were none until now.
            None => return Ok(None),
            Some(Err(why)) => {
                let cut = Cut::new((*self.stream.limits).clone(), start);
                (cut, 0, Some(Finding::Uncut(why.into())))
            }
        };
        let mut keeper = Keeper::new(cut);
        keeper.size = size;
        keeper.unwritten = finding.is_some();
        keeper.cut.log_ends_at(end);
        keeper.cut.log_starts_at(start);
        self.partition
            .log_mut()
            .cut_to(Offset::new(keeper.cut.start()));
        self.keeper = Some(Box::new(keeper));
        Ok(finding)
    }

    /// Follows the newest limits of the stream from the next step on.
    pub(super) fn refit(&mut self) {
        let limits = &*self.stream.limits;
        match &mut self.keeper {
            Some(keeper) => keeper.refit = keeper.cut.limits() != limits,
            None if limits.is_none() => {}
            None => {
                let start = self.partition.log().start_offset().get();
                let mut keeper = Keeper::new(Cut::new(CutLimits::default(), start));
                keeper.refit = true;
                self.keeper = Some(Box::new(keeper));
            }
        }
    }

    /// Whether a step has to look after what the partition keeps, though
    /// nothing was written.
    pub(super) fn needs_keeping(&self) -> bool {
        self.failed.is_none()
            && self
                .keeper
                .as_ref()
                .is_some_and(|keeper| keeper.refit || keeper.is_behind(self.committed()))
    }

    /// When that is the case next.
    pub(super) fn sweep_at(&self) -> Option<Instant> {
        let keeper = self.keeper.as_ref()?;
        keeper.sweep_at.filter(|_| self.failed.is_none())
    }

    /// Tells the cut what was committed, lets go what is over the limits, and
    /// hides it. While `is_opening`, whatever takes long is done at once, so
    /// that nothing is there again that was gone before.
    pub(super) async fn keep(
        &mut self,
        reading: &mut Reading<'_, S>,
        is_opening: bool,
        now: Instant,
        wall_ms: i64,
    ) -> Result<(), StorageError> {
        let retention = retention_of(self);
        let held = retention.held_from.map(Offset::get);
        let Some(keeper) = &mut self.keeper else {
            return Ok(());
        };
        keeper.pending.clear();
        let log = self.partition.log_mut();
        keeper.cut.log_starts_at(log.start_offset().get());
        if keeper.refit && !is_opening {
            keeper.refit = false;
            keeper.catches_up = true;
            keeper.unwritten = true;
            keeper.cut.follow((*self.stream.limits).clone());
        }
        let committed = log.committed_offset();
        let mut read = 0;
        let before = keeper.cut.start();
        // The file is written whenever such a cut moves its start, so the
        // batches after it moved nothing. What they would do now is seen
        // once the old messages among them are gone.
        let making_way = if is_opening && keeper.cut.limits().drops_by_time() {
            MakingWay::Later
        } else {
            MakingWay::Down { to: held }
        };
        keeper.cut.skip_to(committed.get());
        while keeper.is_behind(committed) && !(keeper.catches_up && read >= BEHIND_BYTES) {
            read += keeper.tell(log, making_way, reading).await?;
        }
        keeper.catches_up &= keeper.is_behind(committed);
        if let Some(done) = retention.done_below {
            keeper.cut.release(done.get());
        }
        keeper.sweep(is_opening, now, wall_ms);
        keeper.cut.trim(held);
        // What makes way next to messages of a certain age depends on when
        // those were looked at, which only the file remembers.
        keeper.unwritten |= keeper.cut.start() > before && keeper.cut.limits().drops_by_time();
        log.cut_to(Offset::new(keeper.cut.start()));
        keeper.told += read as u64;
        if keeper.unwritten || keeper.told >= WRITE_AFTER.max(4 * keeper.size) {
            let (dir, uid) = (log.dir().to_owned(), log.partition());
            keeper.write(reading.fs, &dir, uid).await?;
        }
        if !is_opening && keeper.cut.is_nothing(log.start_offset().get()) {
            // What it hid is gone from the disk as well.
            self.keeper = None;
        }
        Ok(())
    }
}

impl<S: Fs + Clone, R> Served<S, R> {
    /// Whether a produce fits what the partition keeps, and finds there what
    /// it expects. A batch that was written before is let through, since the
    /// append answers it from what it remembers.
    pub(super) fn admit(
        &self,
        op: &ProduceOp,
        bounds: &[(usize, usize)],
        scratch: &mut Vec<u8>,
        now: Instant,
    ) -> Result<(), Refused> {
        if op.expect.is_none() && self.keeper.is_none() {
            return Ok(());
        }
        let is_new =
            |&(start, end): &(usize, usize)| self.partition.is_new(&op.batches[start..end], now);
        let Some(first) = bounds.iter().position(is_new) else {
            return Ok(());
        };
        let batches = bounds[first..]
            .iter()
            .map(|&(start, end)| &op.batches[start..end]);
        if let Some(expect) = op.expect.as_deref() {
            if bounds.len() != 1 {
                return Err(Failure::new(
                    ErrorCode::INVALID_REQUEST,
                    "a produce that expects an offset has one batch for the partition",
                )
                .into());
            }
            self.check_expected(expect, &op.batches, scratch)?;
        }
        let Some(keeper) = &self.keeper else {
            return Ok(());
        };
        let count = |batch: &[u8]| u64::from(super::records_in(batch));
        let new = batches.clone().fold((0, 0), |(messages, bytes), batch| {
            (messages + count(batch), bytes + batch.len() as u64)
        });
        let pending = (keeper.pending.messages, keeper.pending.bytes);
        keeper
            .cut
            .admit(new, pending, self.held())
            .map_err(|why| full(&why))?;
        keeper.takes_subjects(batches, new.0, self.partition.log().partition(), scratch)
    }

    /// Whether the last message is the one that `batch` expects.
    fn check_expected(
        &self,
        expect: &Expect,
        batch: &[u8],
        scratch: &mut Vec<u8>,
    ) -> Result<(), Refused> {
        let log = self.partition.log();
        let (last, of) = if expect.of_subject {
            let mut subject: Option<Box<str>> = None;
            let mut is_one = true;
            each_subject(batch, log.partition(), scratch, |name, _| {
                let known = subject.get_or_insert_with(|| name.as_str().into());
                is_one &= **known == *name.as_str();
            });
            let Some(name) = subject.filter(|_| is_one) else {
                return Err(Failure::new(
                    ErrorCode::INVALID_REQUEST,
                    "a produce that expects the last offset of its subject has messages of one \
                     subject only",
                )
                .into());
            };
            (self.last_of(&name)?, format!("subject {name}"))
        } else {
            let last = log.next_offset().get().checked_sub(1);
            let last = last.filter(|&last| last >= log.start_offset().get());
            (last, "the partition".to_owned())
        };
        let last = last.map(Offset::new);
        if last == expect.last {
            return Ok(());
        }
        let say = |last: Option<Offset>| {
            last.map_or_else(|| "no message".to_owned(), |last| format!("offset {last}"))
        };
        let message = format!(
            "the last message of {of} is at {}, and the produce expects {}",
            say(last),
            say(expect.last)
        );
        let failure = Failure::new(ErrorCode::WRONG_LAST_OFFSET, message);
        let end = last.and_then(Offset::next).unwrap_or(Offset::ZERO);
        Err(Refused { failure, end })
    }

    /// The offset of the last message of a subject.
    fn last_of(&self, name: &str) -> Result<Option<u64>, Failure> {
        let subject = Subject::new(name)
            .map_err(|e| Failure::new(ErrorCode::INVALID_SUBJECT, e.to_string()))?;
        let limits = &self.stream.limits;
        if !limits.index && limits.rules.position(subject).is_none() {
            return Err(Failure::new(
                ErrorCode::INVALID_REQUEST,
                format!(
                    "stream {} does not know the last message of subject {name}: set its \
                     `subject_index` to true",
                    self.stream.name
                ),
            ));
        }
        let keeper = self.keeper.as_ref();
        let keeper = keeper.filter(|keeper| !keeper.refit && !keeper.catches_up);
        let Some(keeper) = keeper.filter(|keeper| !keeper.pending.is_unsure) else {
            return Err(Failure::busy(
                "the partition is still reading the last message of each subject",
            ));
        };
        let pending = keeper.pending.last.get(name).copied();
        Ok(pending.or_else(|| keeper.cut.last(subject)))
    }
}

impl<S: Fs + Clone, R: Clone> Served<S, R> {
    /// Removes messages of the partition for good.
    async fn erase(&mut self, op: EraseOp, fs: &S) -> Result<Erased, Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        let below = self.point(op.to).await?;
        let log = self.partition.log_mut();
        let (start, committed) = (log.start_offset(), log.committed_offset());
        let (dir, uid) = (log.dir().to_owned(), log.partition());
        let was_kept = self.keeper.is_some();
        let keeper = self.keeper.get_or_insert_with(|| {
            Box::new(Keeper::new(Cut::new(CutLimits::default(), start.get())))
        });
        keeper.cut.skip_to(committed.get());
        if keeper.refit || keeper.is_behind(committed) {
            return Err(Failure::busy(
                "the partition is still reading what its new limits need to know",
            ));
        }
        let mut cut = keeper.cut.clone();
        let counted = cut.purge(below.get(), op.pattern.as_ref());
        let counted = match counted {
            Ok(counted) => counted,
            Err(why) => {
                return Err(Failure::new(ErrorCode::INVALID_REQUEST, why.to_string()));
            }
        };
        // With a pattern, only messages under a rule are known one by one.
        let knows = op.pattern.is_none() && keeper.cut.counts_each();
        let before = core::mem::replace(&mut keeper.cut, cut);
        if let Err(error) = keeper.write(fs, &dir, uid).await {
            keeper.cut = before;
            keeper.unwritten = false;
            if !was_kept {
                self.keeper = None;
            }
            return Err(storage_failure(&error));
        }
        let log = self.partition.log_mut();
        log.cut_to(Offset::new(keeper.cut.start()));
        Ok(Erased {
            start: log.start_offset(),
            below,
            messages: knows.then_some(counted),
        })
    }
}

impl<S: Fs + Clone + 'static, R: Clone + 'static> Partitions<S, R> {
    pub(super) async fn erase(&mut self, op: EraseOp, reply: R) {
        let partition = op.partition;
        let erased = if let Some(served) = self.served.get_mut(&partition) {
            let before = served.start();
            let erased = served.erase(op, &self.fs).await;
            self.stretches.forget(partition);
            self.keeps |= served.keeper.is_some();
            if erased.is_ok() {
                self.retention.look_behind(served, before);
            }
            erased
        } else {
            Err(Failure::unknown(partition))
        };
        self.done.push((reply, Done::Erased(erased)));
    }

    /// Has every partition that keeps less than its log follow what was
    /// written.
    pub(super) async fn keep(&mut self, now: Instant, wall_ms: i64) {
        for (&uid, served) in &mut self.served {
            if served.wants_commit(now) {
                // It has its turn once it is written.
                continue;
            }
            if served.keeper.is_none() || served.failed.is_some() {
                continue;
            }
            // It may hold what goes now, or went with a purge in this step.
            self.stretches.forget(uid);
            let before = served.start();
            let mut reading = Reading {
                fs: &self.fs,
                tail: &mut self.tail,
                segments: &mut self.segments,
                data: &mut self.unfiltered,
                scratch: &mut self.scratch,
            };
            if let Err(error) = served.keep(&mut reading, false, now, wall_ms).await {
                if served.partition.log().is_poisoned() {
                    served.failed = Some(storage_failure(&error));
                    self.failures.push(uid);
                    continue;
                }
                self.retention.errors += 1;
            }
            self.retention.look_behind(served, before);
            self.retention.count_dropped(served);
        }
    }

    /// Messages that limits and purges removed, by stream.
    #[must_use]
    pub fn dropped(&self) -> &[Dropped] {
        &self.retention.dropped
    }
}

impl RetentionRun {
    /// Has everybody see that a partition starts later than `before`, if it
    /// does, and looks at once for segments that can go.
    fn look_behind<S: Fs + Clone, R>(&mut self, served: &mut Served<S, R>, before: Offset) {
        if served.start() == before {
            return;
        }
        served.publish();
        if let Some(shares) = &mut served.shares {
            shares.active = true;
        }
        if served
            .partition
            .log()
            .is_due(&Retention::new(None, None), 0)
        {
            served.seen.due = true;
            self.next_at = Instant::ZERO;
        }
    }

    fn count_dropped<S: Fs + Clone, R>(&mut self, served: &mut Served<S, R>) {
        let Some(keeper) = &mut served.keeper else {
            return;
        };
        let now = keeper.cut.removed();
        let before = core::mem::replace(&mut keeper.counted, now);
        if now == before {
            return;
        }
        let stream = served.stream.uid;
        let at = self.dropped.iter().position(|entry| entry.stream == stream);
        let at = at.unwrap_or_else(|| {
            let messages = Gone::default();
            self.dropped.push(Dropped { stream, messages });
            self.dropped.len() - 1
        });
        self.dropped[at].messages.add(now, before);
    }
}

impl Keeper {
    /// Counts a batch that was appended and is not committed yet.
    pub(super) fn note(
        &mut self,
        batch: &[u8],
        partition: PartitionUid,
        appended: &Appended,
        scratch: &mut Vec<u8>,
    ) {
        let (base, last) = (appended.base_offset.get(), appended.last_offset.get());
        self.pending.messages += last - base + 1;
        self.pending.bytes += batch.len() as u64;
        if !self.cut.limits().reads_subjects() {
            return;
        }
        each_subject(batch, partition, scratch, |subject, delta| {
            if let Some(last) = self.pending.last.get_mut(subject.as_str()) {
                *last = base + delta;
            } else {
                let name = subject.as_str().into();
                self.pending.last.insert(name, base + delta);
            }
        });
    }

    /// Notes that some of what was appended in this step is not there.
    pub(super) const fn discarded(&mut self) {
        self.pending.is_unsure = true;
    }

    /// Whether there is room for the subjects of `batches`, which have this
    /// many `messages`.
    fn takes_subjects<'a>(
        &self,
        batches: impl Iterator<Item = &'a [u8]>,
        messages: u64,
        partition: PartitionUid,
        scratch: &mut Vec<u8>,
    ) -> Result<(), Refused> {
        let pending = &self.pending.last;
        let most = self.cut.subjects() + pending.len();
        let most = most.saturating_add(usize::try_from(messages).unwrap_or(usize::MAX));
        if !self.cut.limits().reads_subjects() || most <= MOST_SUBJECTS {
            return Ok(());
        }
        let mut new: HashSet<Box<str>> = HashSet::new();
        for batch in batches {
            each_subject(batch, partition, scratch, |subject, _| {
                let subject = subject.as_str();
                if !pending.contains_key(subject) && !self.cut.knows(subject) {
                    new.insert(subject.into());
                }
            });
        }
        let came = pending.keys().filter(|subject| !self.cut.knows(subject));
        if new.is_empty() || self.cut.subjects() + came.count() + new.len() <= MOST_SUBJECTS {
            return Ok(());
        }
        Err(Failure::new(
            ErrorCode::TOO_MANY_SUBJECTS,
            format!(
                "the partition knows {MOST_SUBJECTS} subjects, which is all it can, and the batch \
                 has another one: use fewer subjects, or turn off `subject_index` and leave out \
                 `subject_limits`"
            ),
        )
        .into())
    }

    /// Tells the cut of the next batches of `log`. Returns how many bytes
    /// they have.
    async fn tell<S: Fs + Clone>(
        &mut self,
        log: &mut deras_storage::PartitionLog<S>,
        making_way: MakingWay,
        reading: &mut Reading<'_, S>,
    ) -> Result<usize, StorageError> {
        let from = Offset::new(self.cut.next());
        reading.data.clear();
        let caches = (&mut *reading.tail, &mut *reading.segments);
        let read = read_log(log, from, READ_BYTES, reading.data, caches, COLD_TRIES).await;
        let end = match read {
            Ok(Ok(read)) => read.next_offset,
            // Nobody can read what is there.
            Err(StorageError::Damaged(damage)) => damage.resume,
            // The last try never waits for blocks.
            Ok(Err(_)) => return Ok(0),
            Err(error) => return Err(error),
        };
        let mut rest = reading.data.as_slice();
        while let Ok(Decoded::Batch(view, len)) =
            batch::decode(rest, log.partition(), &Limits::DEFAULT)
        {
            self.tell_batch(&view, len, from.get(), reading.scratch);
            // After each batch, however many were committed at once: after a
            // crash the same batches have to make the same way.
            if let MakingWay::Down { to } = making_way {
                self.cut.trim(to);
            }
            rest = &rest[len..];
        }
        self.cut.pass_over(end.get());
        Ok(reading.data.len())
    }

    /// Tells the cut of the records of one batch at `from` or above: it can
    /// start in the middle of one.
    fn tell_batch(&mut self, view: &BatchView<'_>, len: usize, from: u64, scratch: &mut Vec<u8>) {
        let (base, end) = (view.base_offset().get(), after(view).get());
        let (all, first) = (end - base, base.max(from));
        let messages = end.saturating_sub(first);
        if messages == 0 {
            return;
        }
        let bytes = (len as u64).saturating_mul(messages) / all;
        self.cut.append(first, messages, bytes);
        if !self.cut.limits().reads_subjects() || view.attributes().is_control() {
            return;
        }
        let each = len as u64 / u64::from(view.record_count().unsigned_abs()).max(1);
        let each = u32::try_from(each).unwrap_or(u32::MAX);
        let Ok(records) = view.records(scratch, &Limits::DEFAULT) else {
            return;
        };
        for record in records.flatten() {
            let fields = Reserved::parse(record.headers).unwrap_or_default();
            if let Some(Ok(subject)) = fields.subject.map(Subject::new) {
                let offset = base.saturating_add_signed(record.offset_delta.into());
                if offset < first {
                    continue;
                }
                let timestamp_ms = view.base_timestamp().saturating_add(record.timestamp_delta);
                self.cut.record(subject, offset, timestamp_ms, each);
            }
        }
    }

    /// Looks for messages that are too old by their rule, if that is due.
    fn sweep(&mut self, is_opening: bool, now: Instant, wall_ms: i64) {
        if !self.cut.needs_sweeps() {
            self.sweep_at = None;
            return;
        }
        if is_opening {
            while !self.cut.sweep(wall_ms, SWEEP_SUBJECTS) {}
        } else if self.sweep_at.is_some_and(|at| at > now) {
            return;
        } else if self.sweep_at.is_some() && !self.cut.sweep(wall_ms, SWEEP_SUBJECTS) {
            self.sweep_at = Some(now.saturating_add(SWEEP_PAUSE));
            return;
        }
        self.sweep_at = Some(now.saturating_add(SWEEP_EVERY));
    }

    async fn write<S: Fs>(
        &mut self,
        fs: &S,
        dir: &std::path::Path,
        partition: PartitionUid,
    ) -> Result<(), StorageError> {
        self.unwritten = true;
        let mut body = Vec::new();
        self.cut.encode(&mut body);
        write_cut(fs, dir, partition, &body).await?;
        (self.unwritten, self.told, self.size) = (false, 0, body.len() as u64);
        Ok(())
    }
}
