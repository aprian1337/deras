// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The partitions one shard owns, and the work queued for them.
//!
//! A driver [`submit`](Partitions::submit)s operations, each with a reply
//! token of its own choosing, and calls [`step`](Partitions::step) while
//! there is work. A step handles every queued operation in order, then
//! commits each partition it appended to once, which is the group commit:
//! one sync answers every produce of the step (PLAN 5.4). Answers come out
//! of [`take_done`](Partitions::take_done) with the token they were
//! submitted with.
//!
//! Nothing waits inside a step but the file system, and for a read whose
//! blocks are in no cache not even that: the blocks are read beside the
//! steps, and the read is made again when they are there. A fetch that finds no
//! data parks a watch that the next commit past its offset fires; a
//! subscription is pushed to while its credits last. Watches expire at the
//! time their driver gave, which [`next_deadline`](Partitions::next_deadline)
//! reports so that the driver can wake.
//!
//! Every queue here is bounded (AGENTS.md rule 5): operations past
//! [`DataConfig::max_jobs`], produces past [`DataConfig::max_pending`] per
//! partition, and watches or subscriptions past their limits are refused
//! with a throttled error, before any work is done.

use core::cell::{Cell, RefCell};
use core::cmp::Reverse;
use core::future::poll_fn;
use core::num::NonZeroU64;
use core::ops::Bound;
use core::task::Poll;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures_util::future::join;

use deras_core::share::Counts;
use deras_core::subject::{FilterBuffers, SubjectFilter};
use deras_io::{Fs, Instant};
use deras_meta::TimestampType;
use deras_proto::api::{Acks, Position};
use deras_proto::batch::{self, Decoded, Limits, reserved::Reserved};
use deras_proto::error::ErrorCode;
use deras_proto::frame::Batches;
use deras_proto::subject::Subject;
use deras_proto::{Offset, PartitionUid, Term};
use deras_proto::{StreamUid, SubscriptionUid};
use deras_storage::{
    ColdRead, Damage, IoBudget, LogConfig, LogRead, Partition, PartitionConfig, PartitionLog,
    Produced, ProducerConfig, Retained, Retention, RetentionReason, SegmentCache,
    SegmentCacheConfig, SpaceConfig, SpaceEvent, SpaceGuard, StorageError, TailCache,
};

use super::budget::{Budget, Claim, Share};
use super::cold::ColdReads;
use super::commits::{self, Commits};
use super::error::{partition_failure, storage_failure};
use super::health::{Finding, Notice, STEP_BYTES, ScrubRun, StorageHealth, recovery_notices};
use super::pool::{Pool, SHARD_POOL_BYTES};
use super::share::{
    Assignment, Burial, CommitOp, ConsumeOp, Expired, Fielded, HandedDone, HeartbeatOp, Home,
    JoinOp, KEPT_BYTES, PurgeOp, Reads, SeekOp, SettleDone, SettleOp, Shard, Shares, Sought,
    Starting, Stretches,
};
use super::view::{Offsets, Standing, StreamView};

/// How long a client waits before it retries work a full queue refused.
const BUSY_RETRY_MS: u32 = 10;

/// How long nobody writes to a partition before its active segment can go: as
/// long as its stream keeps messages, but no longer than this. A message whose
/// own time is long past stays at least so long.
const QUIET_AFTER: core::time::Duration = core::time::Duration::from_hours(1);

/// How long a shard waits before it looks for due segments again, once a
/// look found none on any of its partitions.
const RETENTION_INTERVAL: core::time::Duration = core::time::Duration::from_secs(1);

/// How often it looks at partitions that have a single segment, which only
/// goes once nobody writes to them any more.
const IDLE_INTERVAL: core::time::Duration = core::time::Duration::from_mins(1);

/// The most pushes that one step makes to a subscription.
const PUSHES: usize = 4;

/// What a read brings at most while more than
/// [`DataConfig::max_unsent_bytes`] is on its way to readers.
const SMALL_READ: usize = 64 * 1024;

/// How often a read is tried again for blocks that were read for it, before
/// it waits for the file: its batch may not fit in the cache, or the file
/// cannot be read, which the read then reports.
pub(super) const COLD_TRIES: u8 = 8;

/// Where the record count sits in a stored batch: after the 64-byte header
/// and 36 bytes of the body's fixed fields (ADR 0006).
const RECORD_COUNT_AT: usize = batch::HEADER_LEN + 36;

/// Bounds and caches of one shard's partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DataConfig {
    /// Operations queued at once; more are refused with `server_busy`.
    pub max_jobs: usize,
    /// Produces waiting for a commit, per partition.
    pub max_pending: usize,
    /// Fetches waiting for data, per partition.
    pub max_watches: usize,
    /// Live subscriptions, per partition.
    pub max_subscriptions: usize,
    /// The most bytes one push carries, unless one batch is larger.
    pub max_push_bytes: u32,
    /// Bytes of batches taken in that may wait to be written, for the
    /// partitions of any shard. Past them, the shard's connections read no
    /// more requests until some were.
    pub max_unwritten_bytes: usize,
    /// Bytes of batches read that may be on their way to their readers.
    /// Past them, pushes wait and reads are cut short, each reader still
    /// getting 64 KiB or one batch at a time.
    pub max_unsent_bytes: usize,
    /// Bytes that messages which lag behind their subscription may take:
    /// those that wait for a time, and those out for long while the rest
    /// went on. Past them, a subscription with 1,000 of its own looks at no
    /// more until some are done.
    pub max_waiting_bytes: usize,
    /// Bytes of the shard's cache of the newest batches.
    pub tail_cache_bytes: usize,
    /// The shard's cache of older segment blocks.
    pub segment_cache: SegmentCacheConfig,
    /// Bounds on each partition's producer state.
    pub producers: ProducerConfig,
    /// The free space kept on the data disk, and how often it is read.
    pub space: SpaceConfig,
    /// The disk operations retention may spend, shared by every partition
    /// of the shard so that one busy partition cannot take them all.
    pub retention_budget: IoBudget,
    /// Bytes a second the scrubber may read to check the data at rest; 0
    /// turns it off.
    pub scrub_bytes_per_sec: u64,
    /// The term written into every batch until replication arrives (M4).
    pub term: Term,
}

impl DataConfig {
    /// The defaults.
    pub const DEFAULT: Self = Self {
        max_jobs: 8192,
        max_pending: 4096,
        max_watches: 1024,
        max_subscriptions: 1024,
        max_push_bytes: 1024 * 1024,
        max_unwritten_bytes: 32 * 1024 * 1024,
        max_unsent_bytes: 32 * 1024 * 1024,
        max_waiting_bytes: 64 * 1024 * 1024,
        tail_cache_bytes: 64 * 1024 * 1024,
        segment_cache: SegmentCacheConfig::DEFAULT,
        producers: ProducerConfig::DEFAULT,
        space: SpaceConfig::DEFAULT,
        retention_budget: IoBudget::DEFAULT,
        scrub_bytes_per_sec: 8 * 1024 * 1024,
        term: Term::new(1),
    };
}

impl DataConfig {
    /// The most memory a shard's caches and buffers take, besides what each
    /// connection has of its own and the bookkeeping: the caches, the blocks
    /// read beside the steps, the requests and answers under way with their
    /// copies in the buffers they are written from, the free buffers, and what
    /// the queues read.
    #[must_use]
    pub const fn memory_bytes(&self) -> usize {
        let segments = self.segment_cache;
        // A tenth of the cache may be on its way into it, and one more read
        // waits for the file.
        let landing = segments.capacity_bytes / 10 + segments.read_bytes;
        // A buffer is at most twice as large as what it holds.
        let writes = self.max_unwritten_bytes + 2 * self.max_unwritten_bytes;
        self.tail_cache_bytes
            + segments.capacity_bytes
            + landing
            + writes
            + self.max_unsent_bytes
            + SHARD_POOL_BYTES
            + KEPT_BYTES
    }

    /// The same with caches of `bytes` in all. Most of it holds the newest
    /// batches, which every consumer that keeps up reads.
    #[must_use]
    pub const fn with_cache(mut self, bytes: usize) -> Self {
        self.segment_cache.capacity_bytes = bytes / 4;
        self.tail_cache_bytes = bytes - bytes / 4;
        self
    }

    /// Small caches, for tests and the simulator, where a node lives for
    /// a moment and many run at once.
    #[must_use]
    pub const fn small() -> Self {
        let mut segment_cache = SegmentCacheConfig::DEFAULT;
        segment_cache.capacity_bytes = 1024 * 1024;
        // Room for one read of blocks beside the steps.
        segment_cache.read_bytes = 64 * 1024;
        Self {
            tail_cache_bytes: 64 * 1024,
            segment_cache,
            // It would start after a minute, which few of them live.
            scrub_bytes_per_sec: 0,
            ..Self::DEFAULT
        }
    }
}

impl Default for DataConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A request's failure on one partition: the code and what to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// The protocol error.
    pub code: ErrorCode,
    /// What happened and what to do; never payload data.
    pub message: Box<str>,
    /// For a throttled error, how long to wait before a retry.
    pub retry_after_ms: Option<u32>,
}

impl Failure {
    /// A failure with this code and message.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<Box<str>>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: None,
        }
    }

    /// This failure, with a retry hint.
    #[must_use]
    pub fn retry_after(mut self, ms: u32) -> Self {
        self.retry_after_ms = Some(ms);
        self
    }

    pub(crate) fn unknown(partition: PartitionUid) -> Self {
        Self::new(
            ErrorCode::UNKNOWN_PARTITION,
            format!("no partition {partition} on this node; refresh the metadata and retry"),
        )
    }

    /// A throttled refusal: `what` is full, and the client retries soon.
    #[must_use]
    pub fn busy(what: &str) -> Self {
        Self::new(
            ErrorCode::SERVER_BUSY,
            format!("{what}; retry after a moment"),
        )
        .retry_after(BUSY_RETRY_MS)
    }
}

/// The answer an operation gets when a shard's queue is full.
#[must_use]
pub fn busy() -> Failure {
    Failure::busy("the shard has as much work queued as it takes")
}

/// Appends a produce request's batches for one partition.
#[derive(Debug)]
pub struct ProduceOp {
    /// The partition.
    pub partition: PartitionUid,
    /// When the producer is answered.
    pub acks: Acks,
    /// The batches, back to back, as the producer sent them. The buffer
    /// comes back with the answer.
    pub batches: Vec<u8>,
    /// The memory `batches` takes, counted until it is given back.
    pub claim: Claim,
    /// How many batches the request says `batches` holds.
    pub count: u32,
    /// What has to be the last message for the one batch to be appended.
    pub expect: Option<Box<Expect>>,
}

/// Reads committed batches from one partition.
#[derive(Debug)]
pub struct ReadOp {
    /// The partition.
    pub partition: PartitionUid,
    /// Where to start.
    pub position: Position,
    /// The most bytes to return, unless the first batch is larger.
    pub max_bytes: u32,
    /// Only batches with a matching record, each cut to those records.
    pub filter: Option<Arc<SubjectFilter>>,
    /// The buffer the batches go to.
    pub out: Vec<u8>,
}

/// A subscription's ID, unique on its shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(pub u64);

/// Starts pushing one partition's batches.
#[derive(Debug)]
pub struct SubscribeOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The subscription's ID, chosen by the driver.
    pub id: SubscriptionId,
    /// Where to start.
    pub position: Position,
    /// Only batches with a matching record.
    pub filter: Option<Arc<SubjectFilter>>,
    /// Records the consumer grants at the start.
    pub records: u32,
    /// Bytes the consumer grants at the start.
    pub bytes: u64,
    /// The consumer group that the consumer reads for, and the epoch it has
    /// the partition with. The group says where it starts and what it
    /// takes.
    pub group: Option<(SubscriptionUid, u64)>,
}

/// Work for a shard's partitions.
#[derive(Debug)]
#[non_exhaustive]
pub enum DataOp {
    /// Append batches.
    Produce(ProduceOp),
    /// Read batches.
    Read(ReadOp),
    /// Answer once the partition commits past `offset`, or at `until`.
    Watch {
        /// The partition.
        partition: PartitionUid,
        /// The offset the fetch reads from next.
        offset: Offset,
        /// When to give up and answer that nothing came.
        until: Instant,
        /// The watch's ID, to cancel it by.
        id: u64,
    },
    /// Forget a watch, if it has not fired. Never answered.
    Unwatch {
        /// The partition.
        partition: PartitionUid,
        /// The watch.
        id: u64,
    },
    /// Start a subscription.
    Subscribe(SubscribeOp),
    /// Add credits to a subscription. Never answered.
    Credit {
        /// The partition.
        partition: PartitionUid,
        /// The subscription.
        id: SubscriptionId,
        /// Records granted.
        records: u32,
        /// Bytes granted.
        bytes: u64,
    },
    /// End a subscription. Never answered.
    Unsubscribe {
        /// The partition.
        partition: PartitionUid,
        /// The subscription.
        id: SubscriptionId,
    },
    /// Attach a consumer to a share group.
    Consume(ConsumeOp),
    /// Settle messages of a share group.
    Settle(SettleOp),
    /// Drop messages of a share group. Answered as a settlement is.
    Purge(PurgeOp),
    /// Detach a consumer from its share group. Never answered.
    Leave {
        /// The partition.
        partition: PartitionUid,
        /// The consumer.
        id: SubscriptionId,
        /// Whether what it holds goes to others at once, and not only when
        /// its locks run out.
        releases: bool,
    },
    /// Have a member join a consumer group. Its assignments follow the
    /// answer.
    Join(JoinOp),
    /// Take a member's word that it is there.
    Heartbeat(HeartbeatOp),
    /// End a member's [`Join`](Self::Join). Never answered.
    Part {
        /// The partition.
        partition: PartitionUid,
        /// Whom the assignments went to.
        id: SubscriptionId,
    },
    /// Commit an offset of a consumer group.
    Commit(CommitOp),
    /// Have a consumer group read on from another point. Answered as a
    /// commit is.
    Seek(SeekOp),
    /// Remove messages of the partition for good, whoever still needs them.
    Erase(EraseOp),
    /// Append a [`Burial`] to the dead-letter stream, which takes what no
    /// producer may send it. Answered as a produce.
    Bury(ProduceOp),
    /// Say what became of a [`Burial`]. Never answered.
    Buried {
        /// The partition the messages are of.
        partition: PartitionUid,
        /// The subscription that gave them up.
        subscription: SubscriptionUid,
        /// Their offsets.
        offsets: Vec<u64>,
        /// Why the copy is not written, if it is not.
        refused: Option<Failure>,
    },
}

impl DataOp {
    /// Appends a dead letter, one batch, to partition `to`.
    #[must_use]
    pub const fn bury(to: PartitionUid, batch: Vec<u8>, claim: Claim) -> Self {
        Self::Bury(ProduceOp {
            partition: to,
            acks: Acks::Quorum,
            batches: batch,
            claim,
            count: 1,
            expect: None,
        })
    }

    /// The answer to an operation refused before it ran, with `failure`, or
    /// `None` for one that is never answered. Its buffer comes back in the
    /// answer, or is dropped.
    #[must_use]
    pub fn refused(self, failure: Failure) -> Option<Done> {
        match self {
            Self::Produce(op) | Self::Bury(op) => Some(Done::Produced(failed_produce(
                failure, op.batches, op.claim,
            ))),
            Self::Read(op) => Some(Done::Read(failed_read(failure, op.out))),
            // The fetch answers with what it has, as if the wait timed out.
            Self::Watch { .. } => Some(Done::Watched { fired: false }),
            Self::Subscribe(_) => Some(Done::Subscribed(Err(failure))),
            Self::Consume(_) => Some(Done::Consuming(Err(failure))),
            Self::Settle(op) => op
                .answered
                .then(|| Done::Settled(SettleDone::failed(failure))),
            Self::Purge(_) => Some(Done::Settled(SettleDone::failed(failure))),
            Self::Join(_) => Some(Done::Joined(Err(failure))),
            Self::Heartbeat(_) => Some(Done::Heard(Err(failure))),
            Self::Commit(_) => Some(Done::Committed(Err(failure))),
            Self::Seek(_) => Some(Done::Sought(Err(failure))),
            Self::Erase(_) => Some(Done::Erased(Err(failure))),
            Self::Part { .. }
            | Self::Unwatch { .. }
            | Self::Credit { .. }
            | Self::Unsubscribe { .. }
            | Self::Leave { .. }
            | Self::Buried { .. } => None,
        }
    }

    /// Whether it is answered, and so whether a full queue may refuse it:
    /// work that frees resources, which nobody hears back from, never is.
    #[must_use]
    pub const fn refusable(&self) -> bool {
        !matches!(
            self,
            Self::Unwatch { .. }
                | Self::Credit { .. }
                | Self::Unsubscribe { .. }
                | Self::Leave { .. }
                | Self::Part { .. }
                | Self::Buried { .. }
                | Self::Settle(SettleOp {
                    answered: false,
                    ..
                })
        )
    }

    /// The partition the operation is for.
    #[must_use]
    pub const fn partition(&self) -> PartitionUid {
        match self {
            Self::Produce(op) | Self::Bury(op) => op.partition,
            Self::Consume(op) => op.partition,
            Self::Settle(op) => op.partition,
            Self::Purge(op) => op.partition,
            Self::Seek(op) => op.partition,
            Self::Erase(op) => op.partition,
            Self::Join(op) => op.partition,
            Self::Heartbeat(op) => op.partition,
            Self::Commit(op) => op.partition,
            Self::Read(op) => op.partition,
            Self::Subscribe(op) => op.partition,
            Self::Watch { partition, .. }
            | Self::Unwatch { partition, .. }
            | Self::Credit { partition, .. }
            | Self::Unsubscribe { partition, .. }
            | Self::Leave { partition, .. }
            | Self::Part { partition, .. }
            | Self::Buried { partition, .. } => *partition,
        }
    }
}

/// What a produce came to on one partition.
#[derive(Debug, PartialEq, Eq)]
pub struct ProduceDone {
    /// `None` when every batch is written, or why one was not.
    pub failure: Option<Failure>,
    /// The offset of the first record of the first batch. If the produce
    /// expected another last message, the offset after the one there is.
    pub base_offset: Offset,
    /// The node's time when it wrote the batches, under log-append time;
    /// -1 otherwise.
    pub log_append_time: i64,
    /// The partition's first offset.
    pub log_start_offset: Offset,
    /// The produce's buffer, emptied, back for the pool it came from: a
    /// produce forwarded from another shard brings it home with its answer.
    pub batches: Vec<u8>,
    /// The memory `batches` takes, counted until it is dropped.
    pub claim: Claim,
}

impl ProduceDone {
    /// The last message there is, if the produce expected another one.
    #[must_use]
    pub fn last_offset(&self) -> Option<Offset> {
        last_offset(self.failure.as_ref(), self.base_offset)
    }
}

/// The last message there is, if a produce failed for expecting another one.
/// Its base offset says so, since most produces have no use for a field.
pub(crate) fn last_offset(failure: Option<&Failure>, base_offset: Offset) -> Option<Offset> {
    let is_wrong = failure.is_some_and(|failure| failure.code == ErrorCode::WRONG_LAST_OFFSET);
    let last = base_offset.get().checked_sub(1).filter(|_| is_wrong);
    last.map(Offset::new)
}

/// What a read returned.
#[derive(Debug, PartialEq, Eq)]
pub struct ReadDone {
    /// `None` on success.
    pub failure: Option<Failure>,
    /// The committed offset.
    pub high_watermark: Offset,
    /// The partition's first offset.
    pub log_start_offset: Offset,
    /// Whole batches in `data`.
    pub batch_count: u32,
    /// Where to read from next: after the last batch returned, or where
    /// the read started when nothing was.
    pub next_offset: Offset,
    /// The batches, back to back.
    pub data: Vec<u8>,
    /// The memory `data` takes, counted until it is dropped.
    pub claim: Claim,
}

/// One push to a subscription.
#[derive(Debug, PartialEq, Eq)]
pub struct PushDone {
    /// The partition.
    pub partition: PartitionUid,
    /// Whole batches in `data`.
    pub batch_count: u32,
    /// The committed offset.
    pub high_watermark: Offset,
    /// The batches, back to back.
    pub data: Vec<u8>,
    /// The memory `data` takes, counted until it is dropped.
    pub claim: Claim,
}

/// An answer to an operation.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Done {
    /// A produce's answer.
    Produced(ProduceDone),
    /// A read's answer.
    Read(ReadDone),
    /// A watch's answer: whether data came before it expired.
    Watched {
        /// Whether the partition committed past the offset.
        fired: bool,
    },
    /// A subscription started at this offset, or did not start.
    Subscribed(Result<Offset, Failure>),
    /// Batches for a subscription.
    Pushed(PushDone),
    /// A subscription or a consumer ended, and why. Nothing more comes for
    /// it.
    Ended(Failure),
    /// A consumer is attached, or not.
    Consuming(Result<(), Failure>),
    /// Messages for a consumer.
    /// Boxed, so that it does not make the answers of other requests larger.
    Handed(Box<HandedDone>),
    /// What was settled is written down.
    Settled(SettleDone),
    /// A member of a consumer group is in, and may be silent for this long.
    Joined(Result<core::time::Duration, Failure>),
    /// What a member has now.
    Assigned(Assignment),
    /// A member's word was taken.
    Heard(Result<(), Failure>),
    /// The offset that is committed now.
    Committed(Result<u64, Failure>),
    /// A consumer group reads on from another offset.
    Sought(Result<Sought, Failure>),
    /// Messages are gone from the partition.
    Erased(Result<Erased, Failure>),
}

/// Segments and bytes retention removed from one stream's partitions on a
/// shard, for one reason, since the shard started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Removed {
    /// The stream.
    pub stream: StreamUid,
    /// Why: the stream's size or time limit.
    pub reason: RetentionReason,
    /// Segments removed.
    pub segments: u64,
    /// Bytes of batches removed.
    pub bytes: u64,
}

/// Where a shard's retention stands: whose turn it is, and when it looks
/// next.
#[derive(Debug)]
struct RetentionRun {
    budget: IoBudget,
    /// When the next step may run.
    next_at: Instant,
    /// The partition whose turn it is, or the first when `None`.
    turn: Option<PartitionUid>,
    /// Partitions in a row that had nothing due: once every partition had
    /// its turn with nothing due, the shard waits a while.
    idle: usize,
    removed: Vec<Removed>,
    /// Messages that limits and purges took.
    dropped: Vec<Dropped>,
    /// When to look next at partitions that nobody writes to: their only
    /// segment may be too old.
    idle_at: Instant,
    /// Steps that failed with an error that left the log usable.
    errors: u64,
}

impl RetentionRun {
    fn count(&mut self, stream: StreamUid, reason: RetentionReason, bytes: u64) {
        let entry = if let Some(entry) = self
            .removed
            .iter_mut()
            .find(|entry| entry.stream == stream && entry.reason == reason)
        {
            entry
        } else {
            self.removed.push(Removed {
                stream,
                reason,
                segments: 0,
                bytes: 0,
            });
            self.removed
                .last_mut()
                .unwrap_or_else(|| unreachable!("an entry was just pushed"))
        };
        entry.segments += 1;
        entry.bytes += bytes;
    }
}

/// A partition to serve, as the metadata shard describes it.
#[derive(Clone, Debug)]
pub struct OpenPartition {
    /// The partition.
    pub uid: PartitionUid,
    /// Its directory.
    pub dir: PathBuf,
    /// The settings of its log.
    pub log: LogConfig,
    /// Its stream.
    pub stream: Arc<StreamView>,
    /// Where its offsets are published.
    pub offsets: Arc<Offsets>,
}

/// A produce waiting for its batches to be committed.
#[derive(Debug)]
struct Waiter<R> {
    reply: R,
    last_offset: Offset,
    done: ProduceDone,
}

#[derive(Debug)]
struct Watch<R> {
    id: u64,
    offset: Offset,
    until: Instant,
    reply: R,
}

#[derive(Debug)]
struct Subscription<R> {
    id: SubscriptionId,
    reply: R,
    next: Offset,
    records: i64,
    bytes: i64,
    filter: Option<Arc<SubjectFilter>>,
    /// Pushed and not yet sent.
    unsent: Share,
    /// How much the last push brought, as a guess at the next.
    typical: usize,
    /// The consumer group it reads for.
    group: Option<SubscriptionUid>,
    /// The offset after the last batch pushed.
    sent: Offset,
    /// Whether the group rests.
    paused: bool,
    /// Reads made for the next push that found blocks lacking.
    tries: u8,
}

/// A read that waits for blocks being read from the file.
#[derive(Debug)]
struct Parked<R> {
    op: ReadOp,
    reply: R,
    tries: u8,
}

impl<R: Clone> Subscription<R> {
    /// Marks the subscription as ended by `failure`, and returns the answer
    /// that says so.
    fn end(&mut self, failure: Failure) -> (R, Done) {
        self.records = i64::MIN;
        (self.reply.clone(), Done::Ended(failure))
    }
}

impl<R> Subscription<R> {
    const fn has_ended(&self) -> bool {
        self.records == i64::MIN
    }

    /// Takes a push of `data` off the credit.
    fn spend(&mut self, data: &[u8]) {
        self.records -= i64::from(records_in(data));
        self.bytes -= i64::try_from(data.len()).unwrap_or(i64::MAX);
        self.typical = data.len();
    }

    const fn has_credit(&self) -> bool {
        self.records > 0 && self.bytes > 0 && !self.paused
    }

    /// Whether it wants what is next in a partition from `start` to
    /// `committed`. A group goes on after what is gone without reading it.
    fn wants_more(&mut self, start: Offset, committed: Offset) -> bool {
        if self.group.is_some() {
            self.next = self.next.max(start);
        }
        self.has_credit() && self.next != committed
    }

    /// Takes the credit a consumer gives.
    fn credit(&mut self, records: u32, bytes: u64) {
        self.records = self.records.saturating_add(records.into());
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

/// One partition the shard serves, with everything waiting on it.
struct Served<S: Fs + Clone, R> {
    partition: Partition<S>,
    stream: Arc<StreamView>,
    offsets: Arc<Offsets>,
    /// Produces waiting for a commit, in offset order.
    waiters: VecDeque<Waiter<R>>,
    /// Retries answered with offsets below the newest waiter's, which a
    /// commit answers as it passes them.
    late: Vec<Waiter<R>>,
    watches: Vec<Watch<R>>,
    subscriptions: Vec<Subscription<R>>,
    /// Reads waiting for blocks from the file.
    parked: Vec<Parked<R>>,
    /// Appended to since the last commit.
    dirty: bool,
    /// Where it has batches with queue fields.
    fielded: Fielded,
    /// A subscription may have batches to push.
    push: bool,
    /// A subscription waits until what was pushed to it is sent.
    held_back: bool,
    /// Its share groups, if its stream has subscriptions.
    shares: Option<Box<Shares<S, R>>>,
    /// Why there are none though its stream has subscriptions.
    unshared: Option<Failure>,
    /// How the commit under way went, until it is dealt with.
    committed: Option<Result<(), StorageError>>,
    /// The failure every request gets after the log failed.
    failed: Option<Failure>,
    /// The damage that was reported, so that each is said once.
    damages: Vec<Damage>,
    /// What it keeps, if that is not simply what its log has.
    keeper: Option<Box<Keeper>>,
    seen: Seen,
}

/// What retention knows of a partition besides its stream's limits.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    /// Segments the log had rolled when retention last looked: a new one
    /// may take the partition past its size limit.
    rolls: u64,
    /// A segment can go that the limits do not see: behind the cut, or the
    /// only one.
    due: bool,
    /// Where the partition ended when it was last looked at, and since when.
    end: Option<(Offset, Instant)>,
    /// Nobody wrote to it for long since it got here.
    quiet: Option<Offset>,
}

impl Seen {
    /// Notes that the partition ends at `end` now. `keep_ms` is how long its
    /// stream keeps messages.
    fn look(&mut self, end: Offset, keep_ms: Option<NonZeroU64>, now: Instant) {
        let since = match self.end {
            Some((before, since)) if before == end => since,
            _ => now,
        };
        self.end = Some((end, since));
        let keep = keep_ms.map(|ms| core::time::Duration::from_millis(ms.get()));
        let after = keep.map_or(QUIET_AFTER, |keep| keep.min(QUIET_AFTER));
        self.quiet = (now >= since.saturating_add(after)).then_some(end);
    }
}

impl<S: Fs + Clone, R: Clone> Served<S, R> {
    /// Forgets the subscriptions that ended, which are answered already.
    fn forget_ended(&mut self, now: Instant) {
        for ended in self.subscriptions.extract_if(.., |sub| sub.has_ended()) {
            if let Some(shares) = self.shares.as_mut().filter(|_| ended.group.is_some()) {
                shares.part(ended.id, now);
            }
        }
    }

    /// The offset a position stands for, if the partition has it or ends
    /// with it.
    async fn point(&mut self, position: Position) -> Result<Offset, Failure> {
        let at = resolve(&mut self.partition, position).await;
        let at = at.map_err(|error| storage_failure(&error))?;
        let (start, end) = (self.start(), self.committed());
        if at < start || at > end {
            return Err(Failure::new(
                ErrorCode::OFFSET_OUT_OF_RANGE,
                format!("offset {at} is outside the partition's offsets, from {start} to {end}"),
            ));
        }
        Ok(at)
    }

    /// Pushes to the reader of `op` from now on, beginning at `from`.
    fn begin(&mut self, op: SubscribeOp, reply: R, from: Offset, done: &mut Vec<(R, Done)>) {
        done.push((reply.clone(), Done::Subscribed(Ok(from))));
        self.subscriptions.push(Subscription {
            id: op.id,
            reply,
            next: from,
            records: i64::from(op.records),
            bytes: i64::try_from(op.bytes).unwrap_or(i64::MAX),
            filter: op.filter,
            unsent: Share::default(),
            typical: 0,
            group: op.group.map(|(group, _)| group),
            sent: from,
            paused: false,
            tries: 0,
        });
        self.push = true;
    }
}

impl<S: Fs + Clone, R> Served<S, R> {
    /// Answers a produce once its batches are committed.
    fn wait(&mut self, waiter: Waiter<R>) {
        let newest = self.waiters.back();
        if newest.is_none_or(|newest| newest.last_offset < waiter.last_offset) {
            self.waiters.push_back(waiter);
        } else {
            self.late.push(waiter);
        }
    }

    fn committed(&self) -> Offset {
        self.partition.log().committed_offset()
    }

    fn start(&self) -> Offset {
        self.partition.log().start_offset()
    }

    /// Whether a commit of its log has something to do.
    fn wants_log(&self, now: Instant) -> bool {
        let log = self.partition.log();
        let due = log.sync_due().is_some_and(|at| at <= now);
        (self.dirty || due) && self.failed.is_none()
    }

    /// Whether a commit has something to do.
    fn wants_commit(&self, now: Instant) -> bool {
        self.wants_log(now)
            || self
                .shares
                .as_ref()
                .is_some_and(|shares| shares.wants_commit(now))
    }

    /// Commits its log and the journal of its share groups, side by side.
    async fn commit(&mut self, now: Instant) {
        let wants_log = self.wants_log(now);
        let journal = async |shares: Option<&mut Box<Shares<S, R>>>| {
            if let Some(shares) = shares.filter(|shares| shares.wants_commit(now)) {
                shares.commit(now).await;
            }
        };
        if !wants_log {
            journal(self.shares.as_mut()).await;
            return;
        }
        self.dirty = false;
        let log = self.partition.log_mut().commit(now);
        let result = if self.shares.is_some() {
            join(log, journal(self.shares.as_mut())).await.0
        } else {
            log.await
        };
        self.committed = Some(result.map(drop));
    }

    fn publish(&self) {
        self.offsets.set(self.start(), self.committed());
    }

    /// Reports the damage its log found since the last look.
    fn report_damage(&mut self, notices: &mut Vec<Notice>) {
        let known = self.partition.log().damages();
        for damage in &known {
            if !self.damages.contains(damage) {
                notices.push(self.notice(Finding::Damaged(*damage)));
            }
        }
        self.damages = known;
    }

    fn notice(&self, what: Finding) -> Notice {
        Notice {
            stream: self.stream.name.as_str().into(),
            partition: self.partition.log().partition(),
            what,
        }
    }
}

/// Reads the batches from `from` on, or says which blocks to read first. The
/// last of [`COLD_TRIES`] waits for the file.
pub(super) async fn read_log<S: Fs + Clone>(
    log: &mut PartitionLog<S>,
    from: Offset,
    max_bytes: usize,
    out: &mut Vec<u8>,
    (tail, segments): (&mut TailCache, &mut SegmentCache),
    tries: u8,
) -> Result<Result<LogRead, ColdRead<S::File>>, StorageError> {
    if tries < COLD_TRIES {
        log.read_or_cold(from, max_bytes, out, tail, segments).await
    } else {
        log.read(from, max_bytes, out, tail, segments).await.map(Ok)
    }
}

/// The most the next push to a reader may bring that has `used` bytes on
/// their way, or `None` if it has to wait until more was sent: a reader has
/// at most two pushes on their way, and one small one while all readers
/// together have too much (`spent`).
pub(super) fn room_for(used: usize, spent: bool, max_push: usize) -> Option<usize> {
    match (used, spent) {
        (0, true) => Some(max_push.min(SMALL_READ)),
        (used, false) if used < 2 * max_push => Some(max_push),
        _ => None,
    }
}

/// Does `work` on each of `items`, up to 32 at a time.
///
/// Each lane takes the next item once it is done with one. The lanes are
/// part of this future, and so of the storage task, which allocates nothing
/// for them.
async fn in_lanes<T>(items: impl Iterator<Item = T>, work: impl AsyncFn(T)) {
    let items = RefCell::new(items);
    let next = || items.borrow_mut().next();
    let lane = async || {
        while let Some(item) = next() {
            work(item).await;
        }
    };
    let two = || join(lane(), lane());
    let four = || join(two(), two());
    let eight = || join(four(), four());
    let sixteen = || join(eight(), eight());
    join(sixteen(), sixteen()).await;
}

/// What is known of a partition while its commit is under way.
#[derive(Debug)]
struct Away {
    offsets: Arc<Offsets>,
    damages: usize,
}

/// The partitions of one shard. `R` is the driver's reply token.
pub struct Partitions<S: Fs + Clone, R> {
    fs: S,
    config: DataConfig,
    served: BTreeMap<PartitionUid, Box<Served<S, R>>>,
    /// Partitions whose commit is under way, and what readers see of them.
    commits: Commits<Box<Served<S, R>>, Away, (DataOp, R)>,
    /// How many came back whose answers are not out yet.
    landed: usize,
    /// Work that waited for a partition that is back, in order.
    held: VecDeque<(DataOp, R)>,
    /// Operations that waited for a partition that was away.
    waits: u64,
    /// Partitions that were away when blocks came that they wait for.
    missed: Vec<PartitionUid>,
    /// Watches that ran out while their partition was away.
    overdue: Vec<(Instant, PartitionUid, u64)>,
    tail: TailCache,
    segments: SegmentCache,
    jobs: VecDeque<(DataOp, R)>,
    /// Reused for each step's jobs.
    batch: VecDeque<(DataOp, R)>,
    done: Vec<(R, Done)>,
    /// What was read and is not yet sent.
    unsent: Budget,
    /// Counts the messages that lag behind their subscriptions.
    waiting: Budget,
    /// Whether a partition holds back a subscription.
    held_back: bool,
    /// Whether a partition ever had a [`Keeper`].
    keeps: bool,
    cold: ColdReads,
    /// Reads to make again, now that the blocks they lacked came.
    resumed: Vec<Parked<R>>,
    /// Reads parked on their partitions.
    parked: usize,
    /// Watch expiries, earliest first; an entry whose watch is gone is
    /// skipped.
    expiries: BinaryHeap<Reverse<(Instant, PartitionUid, u64)>>,
    pool: Pool,
    /// Decompressed records, reused.
    scratch: Vec<u8>,
    /// Batches read before a filter, reused.
    unfiltered: Vec<u8>,
    /// Where each produced batch starts and ends, reused.
    bounds: Vec<(usize, usize)>,
    /// What cutting a batch to a filter's records reuses.
    filter_buffers: FilterBuffers,
    /// What the share groups of a partition read of its log, reused.
    stretches: Stretches,
    /// The tail cache of the journals, which holds nothing.
    no_tail: TailCache,
    /// Dead letters for the driver to bring to their streams.
    burials: Vec<Burial>,
    /// Burials that nobody said the end of yet.
    under_way: usize,
    /// What the groups of a partition found in a step, for its notices.
    findings: Vec<Finding>,
    /// Consumer groups for the driver to delete.
    expired: Vec<Expired>,
    /// Partitions that just failed, and nobody was told yet.
    failures: Vec<PartitionUid>,
    /// Admits writes while the data disk has room above its reserve.
    space: SpaceGuard,
    /// Changes in whether writes are admitted, for the driver to log.
    space_events: Vec<SpaceEvent>,
    /// Whether the last reading of free space failed, and the failure when
    /// it is new, for the driver to log once.
    space_unreadable: bool,
    space_error: Option<String>,
    retention: RetentionRun,
    scrub: ScrubRun,
    /// What was found on the disk, for the driver to log.
    notices: Vec<Notice>,
    health: StorageHealth,
}

impl<S: Fs + Clone, R> core::fmt::Debug for Partitions<S, R> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Partitions")
            .field("partitions", &self.served.len())
            .field("jobs", &self.jobs.len())
            .finish_non_exhaustive()
    }
}

impl<S: Fs + Clone + 'static, R: Clone + 'static> Partitions<S, R> {
    /// No partitions yet, on `fs`.
    ///
    /// The data disk is watched at the root of `fs` until
    /// [`watch_disk`](Self::watch_disk) names it.
    ///
    /// # Errors
    ///
    /// [`StorageError::Config`] if the segment cache or free-space
    /// settings are out of range.
    pub fn new(fs: S, config: DataConfig) -> Result<Self, StorageError> {
        let segments = SegmentCache::new(config.segment_cache)?;
        let cold_reads = segments.cold_reads();
        let space = SpaceGuard::new(Path::new(""), config.space)?;
        Ok(Self {
            fs,
            config,
            served: BTreeMap::new(),
            commits: Commits::new(commits::MOST),
            landed: 0,
            held: VecDeque::new(),
            waits: 0,
            missed: Vec::new(),
            overdue: Vec::new(),
            tail: TailCache::new(config.tail_cache_bytes),
            segments,
            jobs: VecDeque::with_capacity(config.max_jobs.min(1024)),
            batch: VecDeque::new(),
            done: Vec::new(),
            unsent: Budget::new(config.max_unsent_bytes),
            waiting: Budget::new(config.max_waiting_bytes),
            held_back: false,
            keeps: false,
            cold: ColdReads::new(cold_reads, config.segment_cache.read_bytes),
            resumed: Vec::new(),
            parked: 0,
            expiries: BinaryHeap::new(),
            pool: Pool::own(),
            scratch: Vec::new(),
            unfiltered: Vec::new(),
            bounds: Vec::new(),
            filter_buffers: FilterBuffers::new(),
            stretches: Stretches::default(),
            no_tail: TailCache::new(0),
            burials: Vec::new(),
            under_way: 0,
            findings: Vec::new(),
            expired: Vec::new(),
            failures: Vec::new(),
            space,
            space_events: Vec::new(),
            space_unreadable: false,
            space_error: None,
            retention: RetentionRun {
                budget: config.retention_budget,
                next_at: Instant::ZERO,
                turn: None,
                idle: 0,
                removed: Vec::new(),
                dropped: Vec::new(),
                idle_at: Instant::ZERO,
                errors: 0,
            },
            scrub: ScrubRun::new(config.scrub_bytes_per_sec),
            notices: Vec::new(),
            health: StorageHealth::default(),
        })
    }

    /// Watches the free space of the disk holding `path`, which `fs`
    /// resolves and every refusal names: the node's data directory.
    #[must_use]
    pub fn watch_disk(mut self, path: &Path) -> Self {
        // The settings were checked in `new`.
        if let Ok(space) = SpaceGuard::new(path, self.config.space) {
            self.space = space;
        }
        self
    }

    /// The guard of the data disk: its gauges and counts.
    #[must_use]
    pub const fn space(&self) -> &SpaceGuard {
        &self.space
    }

    /// Takes the changes in whether writes are admitted since the last
    /// call, each to be logged once.
    pub fn take_space_events(&mut self) -> std::vec::Drain<'_, SpaceEvent> {
        self.space_events.drain(..)
    }

    /// Segments and bytes retention removed, by stream and reason.
    #[must_use]
    pub fn removed(&self) -> &[Removed] {
        &self.retention.removed
    }

    /// Retention steps that failed and left the log usable.
    #[must_use]
    pub const fn retention_errors(&self) -> u64 {
        self.retention.errors
    }

    /// Takes why free space could not be read, once each time readings
    /// start failing.
    pub fn take_space_error(&mut self) -> Option<String> {
        self.space_error.take()
    }

    /// Takes what was found on the disk since the last call, each to be
    /// logged once.
    pub fn take_notices(&mut self) -> std::vec::Drain<'_, Notice> {
        self.notices.drain(..)
    }

    /// Counts of what was found on the disk since the shard started.
    #[must_use]
    pub fn health(&self) -> StorageHealth {
        let here = self.served.values().map(|served| served.damages.len());
        let ranges = here.chain(self.commits.known().map(|away| away.damages));
        StorageHealth {
            damaged_ranges: ranges.sum::<usize>() as u64,
            ..self.health
        }
    }

    /// Reads free space if the guard asks for it. A failed reading changes
    /// nothing: writes go on being admitted or refused as before, and the
    /// next produce reads again. The first failure in a row is reported.
    async fn measure_space(&mut self, now: Instant) {
        match self.space.check(&self.fs, now).await {
            Ok(event) => {
                self.space_unreadable = false;
                self.space_events.extend(event);
            }
            Err(error) => {
                if !self.space_unreadable {
                    self.space_unreadable = true;
                    self.space_error = Some(format!(
                        "cannot read the free space of the disk holding {}: {error}; writes go on \
                         without the reserve until a reading succeeds",
                        self.space.path().display()
                    ));
                }
            }
        }
    }

    /// Notes that the file system refused a write for lack of space.
    fn no_space(&mut self) {
        if let Some(event) = self.space.no_space() {
            self.space_events.push(event);
        }
    }

    /// The shard's buffer pool.
    #[must_use]
    pub const fn pool(&self) -> &Pool {
        &self.pool
    }

    /// Takes buffers from `pool`, and gives them back to it, from now on:
    /// the pool the shard's sessions use.
    #[must_use]
    pub fn with_pool(mut self, pool: Pool) -> Self {
        self.pool = pool;
        self
    }

    /// Whether the shard serves `partition`.
    #[must_use]
    pub fn serves(&self, partition: PartitionUid) -> bool {
        self.served.contains_key(&partition) || self.commits.away(partition).is_some()
    }

    /// The partitions served.
    #[must_use]
    pub fn len(&self) -> usize {
        self.served.len() + self.commits.len()
    }

    /// Whether no partition is served.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The committed offset of `partition`, if it is served.
    #[must_use]
    pub fn committed(&self, partition: PartitionUid) -> Option<Offset> {
        self.offsets(partition).map(|(_, committed)| committed)
    }

    /// The first offset of `partition` and its committed one, if it is served.
    #[must_use]
    pub fn offsets(&self, partition: PartitionUid) -> Option<(Offset, Offset)> {
        if let Some(away) = self.commits.away(partition) {
            return Some((away.offsets.start(), away.offsets.end()));
        }
        let served = self.served.get(&partition)?;
        Some((served.start(), served.committed()))
    }

    /// Opens a partition and serves it from now on. Opening one served
    /// already does nothing.
    ///
    /// # Errors
    ///
    /// As for [`Partition::open`]; the partition is not served then.
    pub async fn open(
        &mut self,
        open: OpenPartition,
        wall_ms: i64,
        now: Instant,
    ) -> Result<(), deras_storage::PartitionError> {
        if self.serves(open.uid) {
            return Ok(());
        }
        let config = PartitionConfig::new(open.log, self.config.producers);
        let (partition, recovery) = Partition::open(
            self.fs.clone(),
            open.dir,
            open.uid,
            config,
            wall_ms,
            now,
            &mut self.tail,
            &mut self.segments,
        )
        .await?;
        let fielded = Fielded::new(partition.log().next_offset().get());
        let mut served = Served {
            partition,
            stream: open.stream,
            offsets: open.offsets,
            waiters: VecDeque::new(),
            late: Vec::new(),
            watches: Vec::new(),
            subscriptions: Vec::new(),
            parked: Vec::new(),
            dirty: false,
            fielded,
            push: false,
            held_back: false,
            shares: None,
            unshared: None,
            committed: None,
            failed: None,
            damages: Vec::new(),
            keeper: None,
            seen: Seen::default(),
        };
        let end = served.partition.log().next_offset();
        self.notices
            .extend(recovery_notices(&served.stream, open.uid, &recovery, end));
        if let Some(active) = recovery.log.active {
            let read = active.end.get().saturating_sub(active.scanned_from.get());
            self.health.recovery_bytes += u64::from(read);
            self.health.torn_bytes += active.torn_bytes;
        }
        served.report_damage(&mut self.notices);
        self.scrub.start(now);
        roll_for_retention(&mut served);
        let finding = served.restore(&self.fs).await?;
        self.notices
            .extend(finding.map(|finding| served.notice(finding)));
        served.publish();
        if !served.stream.subscriptions.is_empty() {
            let fs = self.fs.clone();
            let (_, mut shard, notices) = self.parts(now, wall_ms);
            if let Err(failure) = Box::pin(served.share(&fs, &mut shard)).await {
                // The partition serves everything else.
                notices.push(served.notice(Finding::Unshared(failure.message)));
            }
        }
        self.keep_at_open(&mut served, true, now, wall_ms).await?;
        served.refit();
        if served.committed() == served.start() {
            // The limits of a new stream hold from its first message on.
            self.keep_at_open(&mut served, false, now, wall_ms).await?;
        }
        served.publish();
        self.keeps |= served.keeper.is_some();
        self.served.insert(open.uid, Box::new(served));
        Ok(())
    }

    /// Has a partition that is being opened follow its log and its limits.
    async fn keep_at_open(
        &mut self,
        served: &mut Served<S, R>,
        is_opening: bool,
        now: Instant,
        wall_ms: i64,
    ) -> Result<(), StorageError> {
        if served.keeper.is_none() {
            return Ok(());
        }
        let mut reading = Reading {
            fs: &self.fs,
            tail: &mut self.tail,
            segments: &mut self.segments,
            data: &mut self.unfiltered,
            scratch: &mut self.scratch,
        };
        Box::pin(served.keep(&mut reading, is_opening, now, wall_ms)).await
    }

    /// Stops serving `partition`: everything waiting on it is answered
    /// with `failure`, and its log is synced and closed. Returns whether it
    /// was served.
    pub async fn close(
        &mut self,
        partition: PartitionUid,
        failure: &Failure,
        now: Instant,
    ) -> bool {
        self.gather(now).await;
        let Some(mut served) = self.served.remove(&partition) else {
            return false;
        };
        self.fail_all(&mut served, failure);
        let journal = served.shares.take();
        self.close_journals(journal.into_iter().collect()).await;
        // A close that fails leaves nothing to answer: every request on the
        // partition has its answer, and the next open recovers the log.
        let _ = served.partition.close(now, &mut self.tail).await;
        true
    }

    /// Stops serving every partition: what was queued is done, what still
    /// waits is answered with `failure`, and each log is synced and closed,
    /// up to 32 at a time. Returns how many could not be closed, whose next
    /// open recovers them as after a crash.
    pub async fn stop(&mut self, failure: &Failure, now: Instant, wall_ms: i64) -> usize {
        self.step(now, wall_ms).await;
        let mut closing = Vec::with_capacity(self.served.len());
        let mut journals = Vec::new();
        for mut served in core::mem::take(&mut self.served).into_values() {
            self.fail_all(&mut served, failure);
            journals.extend(served.shares.take());
            closing.push(Box::pin(served.partition.close(now, &mut self.tail)));
        }
        // Reads that waited for blocks learn that the partition is gone.
        self.step(now, wall_ms).await;
        self.close_journals(journals).await;
        let failed = Cell::new(0);
        in_lanes(closing.into_iter(), async |close| {
            if close.await.is_err() {
                failed.set(failed.get() + 1);
            }
        })
        .await;
        failed.get()
    }

    /// Takes the newest description of each partition's stream.
    pub fn update_streams<'a>(
        &mut self,
        streams: impl Fn(PartitionUid) -> Option<&'a Arc<StreamView>>,
        now: Instant,
    ) {
        debug_assert!(!self.commits.under_way(), "gathered before");
        for (uid, served) in &mut self.served {
            if let Some(stream) = streams(*uid) {
                served.stream = Arc::clone(stream);
                roll_for_retention(served);
                served.refit();
                self.keeps |= served.keeper.is_some();
                if let Some(shares) = &mut served.shares {
                    shares.update(stream, now);
                }
                served.update_readers();
            }
        }
    }

    /// Queues `op`, answered by a later step with `reply`, or hands both
    /// back when the queue is full. Operations that end or credit work are
    /// never refused.
    ///
    /// # Errors
    ///
    /// The operation and its token, when the queue is full.
    pub fn submit(&mut self, op: DataOp, reply: R) -> Result<(), (DataOp, R)> {
        if op.refusable()
            && self.jobs.len() + self.held.len() + self.commits.waiting() + self.parked
                >= self.config.max_jobs
        {
            return Err((op, reply));
        }
        self.jobs.push_back((op, reply));
        Ok(())
    }

    /// Whether a step has work to do now.
    #[must_use]
    pub fn has_work(&self, now: Instant) -> bool {
        !self.jobs.is_empty()
            || self.landed > 0
            || !self.resumed.is_empty()
            || self.cold.has_turn()
            || (self.held_back && self.unsent.changed())
            || self.served.values().any(|served| {
                let shares = served.shares.as_ref();
                served.push
                    || shares.is_some_and(|shares| shares.has_work())
                    || served.needs_keeping()
            })
            || self.next_deadline().is_some_and(|at| at <= now)
    }

    /// When the next step is due even if nothing is submitted: the first
    /// watch to expire, the first sync due under the `interval` policy on a
    /// partition that has not failed, the next look of retention, or the
    /// scrubber's next read.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        // One that is away has its turn when it comes back.
        let retain = (self.retains() && !self.is_away(self.retention_turn()))
            .then_some(self.retention.next_at);
        let is_served = !self.served.is_empty() && !self.is_away(self.scrub_turn());
        let scrub = self.scrub.next_at().filter(|_| is_served);
        let idle = self.may_idle().then_some(self.retention.idle_at);
        let sweep = self
            .served
            .values()
            .filter_map(|served| served.sweep_at())
            .min();
        [self.next_request_deadline(), retain, scrub, idle, sweep]
            .into_iter()
            .flatten()
            .min()
    }

    /// The same, without retention and the scrubber: when work that requests are owed is due.
    #[must_use]
    pub fn next_request_deadline(&self) -> Option<Instant> {
        let watch = self.expiries.peek().map(|Reverse((at, _, _))| *at);
        // A failed partition syncs nothing more (rule 7), so its due sync
        // must not keep the shard busy.
        // While no more commits may start, one that ends is what to wait for.
        let sync = self
            .served
            .values()
            .filter(|served| served.failed.is_none() && !self.commits.is_full())
            .flat_map(|served| {
                let shares = served.shares.as_ref();
                [
                    served.partition.log().sync_due(),
                    shares.and_then(|shares| shares.next_deadline()),
                ]
            })
            .flatten()
            .min();
        [watch, sync].into_iter().flatten().min()
    }

    /// Whether retention may find work: a partition with a limit and a
    /// sealed segment, the only kind it removes. A partition gets its first
    /// sealed segment from a roll, which makes retention look at once.
    fn retains(&self) -> bool {
        self.served.values().any(|served| {
            served.failed.is_none()
                && (served.seen.due
                    || served.partition.log().segment_count() > 1
                        && !retention_of(served).is_unlimited())
        })
    }

    /// Whether a partition has a single segment that will be too old one day,
    /// if nobody writes to it any more.
    fn may_idle(&self) -> bool {
        self.served.values().any(|served| {
            let log = served.partition.log();
            served.failed.is_none()
                && served.stream.settings.retention_ms.is_some()
                && log.segment_count() == 1
                && log.start_offset() < log.committed_offset()
        })
    }

    /// Takes the answers produced so far, with their tokens.
    pub fn take_done(&mut self) -> std::vec::Drain<'_, (R, Done)> {
        self.done.drain(..)
    }

    /// Does the queued work and waits until what it wrote is committed and
    /// answered, for drivers with nothing to do beside it.
    pub async fn step(&mut self, now: Instant, wall_ms: i64) {
        self.turn(now, wall_ms).await;
        while self.landed > 0 || self.commits.under_way() {
            if self.landed == 0 {
                let landed = poll_fn(|cx| self.commits.poll_landed(cx, &mut self.held)).await;
                self.take_back(landed);
            }
            self.turn(now, wall_ms).await;
        }
    }

    /// Does the queued work: lets out what came of the commits that ended,
    /// then every operation in order, then starts a commit of each partition
    /// appended to. A partition is away while its commit is under way, and
    /// what comes for it meanwhile waits until it is back;
    /// [`resumable`](Self::resumable) says when one is.
    pub async fn turn(&mut self, now: Instant, wall_ms: i64) {
        self.land().await;
        if core::mem::take(&mut self.landed) > 0 {
            self.committed_now(now);
            self.let_out(now, wall_ms).await;
        }
        for Parked { op, reply, tries } in core::mem::take(&mut self.resumed) {
            self.read(op, reply, tries).await;
        }
        core::mem::swap(&mut self.held, &mut self.batch);
        self.batch.append(&mut self.jobs);
        while let Some((op, reply)) = self.batch.pop_front() {
            let Some((op, reply)) = self.commits.hold(op.partition(), (op, reply)) else {
                self.waits += 1;
                continue;
            };
            match op {
                DataOp::Produce(op) => self.produce(op, reply, false, now, wall_ms).await,
                DataOp::Bury(op) => self.produce(op, reply, true, now, wall_ms).await,
                DataOp::Consume(op) => {
                    Box::pin(self.consume(op, reply, now, wall_ms)).await;
                }
                DataOp::Settle(op) => self.settle(&op, reply, now, wall_ms),
                DataOp::Purge(op) => Box::pin(self.purge(op, reply)).await,
                DataOp::Join(op) => Box::pin(self.join(op, reply, now, wall_ms)).await,
                DataOp::Heartbeat(op) => self.heard(&op, reply, now),
                DataOp::Commit(op) => self.commit_offset(&op, reply),
                DataOp::Seek(op) => Box::pin(self.seek(op, reply, now, wall_ms)).await,
                DataOp::Erase(op) => Box::pin(self.erase(op, reply)).await,
                DataOp::Part { partition, id } => {
                    if let Some(shares) = self.shares(partition) {
                        shares.part(id, now);
                    }
                }
                DataOp::Leave {
                    partition,
                    id,
                    releases,
                } => {
                    if let Some(shares) = self.shares(partition) {
                        shares.leave(id, releases, now, wall_ms);
                    }
                }
                DataOp::Buried {
                    partition,
                    subscription,
                    offsets,
                    refused,
                } => {
                    self.under_way = self.under_way.saturating_sub(1);
                    if let Some(shares) = self.shares(partition) {
                        shares.buried(subscription, &offsets, refused, now);
                    }
                }
                DataOp::Read(op) => self.read(op, reply, 0).await,
                DataOp::Watch {
                    partition,
                    offset,
                    until,
                    id,
                } => self.watch(partition, offset, until, id, reply),
                DataOp::Unwatch { partition, id } => self.unwatch(partition, id),
                DataOp::Subscribe(op) if op.group.is_some() => {
                    Box::pin(self.own(op, reply, now, wall_ms)).await;
                }
                DataOp::Subscribe(op) => self.subscribe(op, reply).await,
                DataOp::Credit {
                    partition,
                    id,
                    records,
                    bytes,
                } => {
                    if let Some(served) = self.served.get_mut(&partition)
                        && let Some(sub) = served.subscriptions.iter_mut().find(|s| s.id == id)
                    {
                        sub.credit(records, bytes);
                        served.push = true;
                    }
                }
                DataOp::Unsubscribe { partition, id } => {
                    if let Some(served) = self.served.get_mut(&partition) {
                        served.subscriptions.retain(|sub| sub.id != id);
                        if let Some(shares) = &mut served.shares {
                            shares.part(id, now);
                        }
                    }
                }
            }
        }
        self.advance(now, wall_ms).await;
        self.expire(now);
        self.look_after(now, wall_ms).await;
        self.start_commits(now);
        // Partitions with nothing to commit are done in this turn.
        self.let_out(now, wall_ms).await;
        // Commits and reads started above reach the file system when first
        // polled.
        self.land().await;
    }

    /// Lets out what the partitions that are here have: what was committed
    /// goes to whoever waits for it.
    async fn let_out(&mut self, now: Instant, wall_ms: i64) {
        if self.keeps {
            Box::pin(self.keep(now, wall_ms)).await;
        }
        self.tell_failures();
        self.let_go();
        // What a commit made ready can be more than one push takes, and the
        // next step may have to wait for another commit first.
        for _ in 0..PUSHES {
            let done = self.done.len();
            self.push(now).await;
            if self.done.len() == done {
                break;
            }
        }
        self.finish(now, wall_ms).await;
    }

    /// Has each partition appended to, or due a sync, leave with its commit.
    ///
    /// Each partition's log is a file of its own, and a disk syncs many files
    /// in little more time than one, so the commits run side by side.
    fn start_commits(&mut self, now: Instant) {
        self.commits.start(
            &mut self.served,
            |served| served.wants_commit(now),
            |served| Away {
                offsets: Arc::clone(&served.offsets),
                damages: served.damages.len(),
            },
            |mut served| async move {
                served.commit(now).await;
                served
            },
        );
    }

    /// Takes a partition back whose commit ended.
    fn take_back(&mut self, landed: Option<(PartitionUid, Box<Served<S, R>>)>) {
        let Some((uid, mut served)) = landed else {
            return;
        };
        self.landed += 1;
        // Something may have been sent while it was away.
        served.push |= core::mem::take(&mut served.held_back);
        if let Some(shares) = &mut served.shares {
            shares.deliver |= core::mem::take(&mut shares.held_back);
        }
        self.served.insert(uid, served);
        if let Some(at) = self.missed.iter().position(|&missed| missed == uid) {
            self.missed.swap_remove(at);
            self.retry(uid);
        }
        for (at, _, id) in self.overdue.extract_if(.., |(_, of, _)| *of == uid) {
            self.expiries.push(Reverse((at, uid, id)));
        }
    }

    /// Waits until every partition is back, for a change to all of them.
    pub async fn gather(&mut self, now: Instant) {
        while self.commits.under_way() {
            let landed = poll_fn(|cx| self.commits.poll_landed(cx, &mut self.held)).await;
            self.take_back(landed);
        }
        self.committed_now(now);
    }

    /// Has the reads made again that waited for blocks of `partition`.
    fn retry(&mut self, partition: PartitionUid) {
        if self.commits.away(partition).is_some() {
            if !self.missed.contains(&partition) {
                self.missed.push(partition);
            }
            return;
        }
        if let Some(served) = self.served.get_mut(&partition) {
            served.push |= !served.subscriptions.is_empty();
            if let Some(shares) = &mut served.shares {
                (shares.active, shares.deliver) = (true, true);
            }
            self.parked -= served.parked.len();
            self.resumed.append(&mut served.parked);
        }
    }

    fn is_away(&self, partition: Option<PartitionUid>) -> bool {
        partition.is_some_and(|uid| self.commits.away(uid).is_some())
    }

    /// The first partition from `from` on, whether it is here or away.
    fn first_from(&self, from: Bound<PartitionUid>) -> Option<PartitionUid> {
        let range = (from, Bound::Unbounded);
        let here = self.served.range(range).next().map(|(&uid, _)| uid);
        let away = self.commits.first_from(from);
        here.into_iter().chain(away).min()
    }

    /// The partition that retention looks at next.
    fn retention_turn(&self) -> Option<PartitionUid> {
        let from = self
            .retention
            .turn
            .map_or(Bound::Unbounded, Bound::Included);
        self.first_from(from)
            .or_else(|| self.first_from(Bound::Unbounded))
    }

    /// The partition that the scrubber reads next, unless its pass is over.
    fn scrub_turn(&self) -> Option<PartitionUid> {
        self.first_from(self.scrub.turn)
    }

    /// Does what no request asked for: retention, and the scrubber.
    async fn look_after(&mut self, now: Instant, wall_ms: i64) {
        // Retention runs between the foreground work: after the step's
        // commits, at most one segment per step, and only when no new work
        // came in meanwhile.
        if now >= self.retention.idle_at {
            self.look_at_idle(now, wall_ms);
        }
        if self.jobs.is_empty() && now >= self.retention.next_at {
            self.retain(now, wall_ms).await;
        }
        // The scrubber comes last: while requests wait, or the disk is busy
        // with their reads or full, it waits as well.
        let busy = !self.jobs.is_empty() || self.cold.under_way();
        if self.scrub.takes_turn(busy, self.space.is_full(), now) {
            // Boxed, so that every step is not as large as this one.
            Box::pin(self.scrub(now)).await;
        }
    }

    /// Answers a watch as if it timed out, so that every watch is answered
    /// exactly once: a forwarded one holds its place on the ring until then.
    fn unwatch(&mut self, partition: PartitionUid, id: u64) {
        if let Some(served) = self.served.get_mut(&partition)
            && let Some(at) = served.watches.iter().position(|w| w.id == id)
        {
            let watch = served.watches.swap_remove(at);
            self.done
                .push((watch.reply, Done::Watched { fired: false }));
        }
    }

    /// Has the scrubber read a little of the partition whose turn it is.
    async fn scrub(&mut self, now: Instant) {
        let turn = self.scrub.turn;
        let Some(uid) = self.scrub_turn() else {
            // The pass went past the last partition.
            self.scrub.finished_pass();
            self.health.scrub_passes += u64::from(turn != Bound::Unbounded);
            return;
        };
        // One that is away has its turn when it comes back.
        let Some(served) = self.served.get_mut(&uid) else {
            return;
        };
        let mut done_with_it = served.failed.is_some();
        let mut bytes = 0;
        if !done_with_it {
            let before = served.partition.log().stats().scrubbed_bytes;
            let log = served.partition.log_mut();
            let result = log.scrub(STEP_BYTES).await;
            bytes = served.partition.log().stats().scrubbed_bytes - before;
            match result {
                Ok(done) => done_with_it = done.pass_finished,
                Err(error) => {
                    done_with_it = true;
                    self.health.scrub_errors += 1;
                    let what = Finding::Unreadable(error.to_string().into());
                    self.notices.push(served.notice(what));
                }
            }
            served.report_damage(&mut self.notices);
        }
        self.health.scrubbed_bytes += bytes;
        self.scrub.spent(bytes, now);
        self.scrub.turn = if done_with_it {
            Bound::Excluded(uid)
        } else {
            Bound::Included(uid)
        };
    }

    /// Takes what the commits and reads that ended brought, without waiting
    /// for others.
    async fn land(&mut self) {
        poll_fn(|cx| {
            while let Poll::Ready(landed @ Some(_)) = self.commits.poll_landed(cx, &mut self.held) {
                self.take_back(landed);
            }
            while let Poll::Ready(Some(uid)) = self.cold.poll_landed(cx, &mut self.segments) {
                self.retry(uid);
            }
            Poll::Ready(())
        })
        .await;
        let turns: Vec<_> = self.cold.turns().collect();
        for uid in turns {
            self.retry(uid);
        }
    }

    /// Has the next pushes look again at the subscriptions held back, if
    /// something was sent since they were.
    fn let_go(&mut self) {
        // Asked before the pushes look at what is unsent, so whatever is
        // sent after they looked is seen the next time.
        if self.unsent.await_change() && self.held_back {
            self.held_back = false;
            for served in self.served.values_mut() {
                served.push |= core::mem::take(&mut served.held_back);
                if let Some(shares) = &mut served.shares {
                    shares.deliver |= core::mem::take(&mut shares.held_back);
                }
            }
        }
    }

    /// Whether files are read or written beside the steps.
    #[must_use]
    pub fn reads_files(&self) -> bool {
        self.cold.under_way() || self.commits.under_way()
    }

    /// Reads from the files made beside the steps so far.
    #[must_use]
    pub const fn file_reads(&self) -> u64 {
        self.cold.started()
    }

    /// Operations that waited so far for a commit of their partition.
    #[must_use]
    pub const fn waits(&self) -> u64 {
        self.waits
    }

    /// Waits for what gives the next step work without an operation: a read
    /// or commit under way that ends, or pushes that were sent while others wait for
    /// them. Waits forever if there is neither. May be dropped at any time.
    pub async fn resumable(&mut self) {
        poll_fn(|cx| {
            if self.held_back && self.unsent.poll_changed(cx).is_ready() {
                return Poll::Ready(());
            }
            if self.commits.under_way()
                && let Poll::Ready(landed) = self.commits.poll_landed(cx, &mut self.held)
            {
                self.take_back(landed);
                return Poll::Ready(());
            }
            if self.cold.under_way()
                && let Poll::Ready(landed) = self.cold.poll_landed(cx, &mut self.segments)
            {
                if let Some(uid) = landed {
                    self.retry(uid);
                }
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await;
    }

    /// Has up to `most` commits run at a time from now on.
    #[cfg(test)]
    pub(super) fn limit_commits(&mut self, most: usize) {
        self.commits = Commits::new(most);
    }

    /// Whether what [`resumable`](Self::resumable) waits for is there.
    pub(super) async fn try_resume(&mut self) -> bool {
        let mut resumable = core::pin::pin!(self.resumable());
        poll_fn(|cx| Poll::Ready(resumable.as_mut().poll(cx).is_ready())).await
    }

    /// Runs one step of retention on the partition whose turn it is: looks
    /// for a due segment and removes it if the shard's budget allows.
    async fn retain(&mut self, now: Instant, wall_ms: i64) {
        let count = self.len();
        let Some(uid) = self.retention_turn() else {
            return;
        };
        let next = self.first_from(Bound::Excluded(uid));
        // One that is away has its turn when it comes back.
        let Some(served) = self.served.get_mut(&uid) else {
            return;
        };
        let retention = retention_of(served);
        if served.failed.is_some() || retention.is_unlimited() && !served.seen.due {
            self.retention.turn = next;
            self.idle(count, now);
            return;
        }
        let result = served
            .partition
            .log_mut()
            .retain(&retention, wall_ms, now, &mut self.retention.budget)
            .await;
        match result {
            Ok(Retained::Removed(segment)) => {
                self.retention.idle = 0;
                self.retention
                    .count(served.stream.uid, segment.reason, segment.bytes);
                // The partition starts later now: readers learn it from
                // its offsets, and the same partition goes again next step.
                served.publish();
                if let Some(shares) = &mut served.shares {
                    shares.active = true;
                }
                self.retention.next_at = now;
            }
            Ok(Retained::Throttled { ready_at }) => self.retention.next_at = ready_at,
            Ok(_) => {
                served.seen.due = false;
                self.retention.turn = next;
                self.idle(count, now);
            }
            Err(error) => {
                served.seen.due = false;
                if served.partition.log().is_poisoned() {
                    // A failed directory sync is fatal for the partition
                    // (rule 7), like a failed sync of its log.
                    let failure = storage_failure(&error);
                    served.failed = Some(failure);
                    self.failures.push(uid);
                    self.tell_failures();
                } else {
                    self.retention.errors += 1;
                }
                self.retention.turn = next;
                self.idle(count, now);
            }
        }
    }

    /// Has retention look at the partitions whose only segment is too old.
    fn look_at_idle(&mut self, now: Instant, wall_ms: i64) {
        self.retention.idle_at = now.saturating_add(IDLE_INTERVAL);
        for served in self.served.values_mut() {
            let (end, keep_ms) = (served.committed(), served.stream.settings.retention_ms);
            served.seen.look(end, keep_ms, now);
            let is_due = served
                .partition
                .log()
                .is_due(&retention_of(served), wall_ms);
            if is_due {
                served.seen.due = true;
                self.retention.next_at = self.retention.next_at.min(now);
            }
        }
    }

    /// Notes a partition with nothing due; once every partition had its
    /// turn, the next look waits.
    fn idle(&mut self, count: usize, now: Instant) {
        self.retention.idle += 1;
        if self.retention.idle >= count {
            self.retention.idle = 0;
            self.retention.turn = None;
            self.retention.next_at = now.saturating_add(RETENTION_INTERVAL);
        } else {
            self.retention.next_at = now;
        }
    }

    /// Appends a produce, or with `internal` what the node itself writes.
    async fn produce(
        &mut self,
        mut op: ProduceOp,
        reply: R,
        internal: bool,
        now: Instant,
        wall_ms: i64,
    ) {
        let term = self.config.term;
        if self.space.measure_due(now) && self.served.contains_key(&op.partition) {
            self.measure_space(now).await;
        }
        let Some(served) = self.served.get_mut(&op.partition) else {
            let done = failed_produce(Failure::unknown(op.partition), op.batches, op.claim);
            self.done.push((reply, Done::Produced(done)));
            return;
        };
        let failure = if let Some(failure) = &served.failed {
            Some(failure.clone())
        } else if served.waiters.len() + served.late.len() >= self.config.max_pending {
            Some(Failure::busy(
                "the partition has as many produces waiting for a commit as it takes",
            ))
        } else if let Err(full) = self.space.admit(op.batches.len() as u64) {
            Some(storage_failure(&StorageError::DiskFull {
                full,
                discarded_from: None,
            }))
        } else {
            let stream = (!internal).then_some(&*served.stream);
            check_batches(&op, stream, &mut self.scratch, &mut self.bounds).err()
        };
        let mut end = Offset::ZERO;
        let failure = failure.or_else(|| {
            let refused = served
                .admit(&op, &self.bounds, &mut self.scratch, now)
                .err()?;
            end = refused.end;
            Some(refused.failure)
        });
        if let Some(failure) = failure {
            let mut done = failed_produce(failure, op.batches, op.claim);
            done.base_offset = end;
            done.log_start_offset = served.start();
            self.done.push((reply, Done::Produced(done)));
            return;
        }
        let append_time = served.stream.settings.timestamp_type == TimestampType::Append;
        let (first, last, failure) = append_batches(
            served,
            &mut op.batches,
            &self.bounds,
            append_time,
            (term, wall_ms, now),
            (&mut self.tail, &mut self.scratch),
        )
        .await;
        if let Some((failure, Some(from))) = &failure {
            // A full disk discarded batches that earlier produces of this
            // step appended: they fail too, before their offsets are reused.
            answer_discarded(served, *from, failure, &mut self.done);
        }
        let failure = failure.map(|(failure, _)| failure);
        let start = served.start();
        if served.failed.is_some() {
            self.failures.push(op.partition);
        }
        if failure
            .as_ref()
            .is_some_and(|failure| failure.code == ErrorCode::STORAGE_FULL)
        {
            self.no_space();
        }
        op.batches.clear();
        let done = ProduceDone {
            failure,
            base_offset: first.unwrap_or_default(),
            log_append_time: if append_time { wall_ms } else { -1 },
            log_start_offset: start,
            batches: op.batches,
            claim: op.claim,
        };
        let Some(served) = self.served.get_mut(&op.partition) else {
            self.done.push((reply, Done::Produced(done)));
            return;
        };
        // A refused batch answers at once. So does a request whose batches
        // were all committed already: retries of batches written long ago.
        let Some(last) = last.filter(|_| done.failure.is_none()) else {
            self.done.push((reply, Done::Produced(done)));
            return;
        };
        if last < served.committed() {
            self.done.push((reply, Done::Produced(done)));
            return;
        }
        served.wait(Waiter {
            reply,
            last_offset: last,
            done,
        });
    }

    /// Makes a read, tried `tries` times before, and answers it, or parks
    /// it on its partition until the blocks it lacks are there.
    async fn read(&mut self, op: ReadOp, reply: R, tries: u8) {
        match self.try_read(op, tries).await {
            Ok(done) => self.done.push((reply, Done::Read(done))),
            Err(lacking) => {
                let (op, cold) = *lacking;
                let uid = op.partition;
                let tries = tries + u8::from(self.cold.start(uid, cold));
                if let Some(served) = self.served.get_mut(&uid) {
                    served.parked.push(Parked { op, reply, tries });
                    self.parked += 1;
                }
            }
        }
    }

    async fn try_read(
        &mut self,
        mut op: ReadOp,
        tries: u8,
    ) -> Result<ReadDone, Box<(ReadOp, ColdRead<S::File>)>> {
        let Some(served) = self.served.get_mut(&op.partition) else {
            return Ok(failed_read(Failure::unknown(op.partition), op.out));
        };
        let high_watermark = served.committed();
        let log_start_offset = served.start();
        let mut done = ReadDone {
            failure: served.failed.clone(),
            high_watermark,
            log_start_offset,
            batch_count: 0,
            next_offset: high_watermark,
            data: Vec::new(),
            claim: Claim::default(),
        };
        if done.failure.is_some() {
            done.data = op.out;
            return Ok(done);
        }
        let from = match resolve(&mut served.partition, op.position).await {
            Ok(from) => from,
            Err(error) => {
                done.failure = Some(storage_failure(&error));
                done.data = op.out;
                return Ok(done);
            }
        };
        done.next_offset = from;
        if from < log_start_offset || from > high_watermark {
            done.failure = Some(Failure::new(
                ErrorCode::OFFSET_OUT_OF_RANGE,
                format!(
                    "offset {from} is outside the partition's offsets, from {log_start_offset} \
                     (the earliest it still holds) to {high_watermark} (its end)"
                ),
            ));
            done.data = op.out;
            return Ok(done);
        }
        if from == high_watermark {
            done.data = op.out;
            return Ok(done);
        }
        let mut max = op.max_bytes as usize;
        if self.unsent.is_spent() {
            max = max.min(SMALL_READ);
        }
        let log = served.partition.log_mut();
        let keep = Keep::new(op.filter.as_deref(), served.keeper.as_deref());
        let is_sifted = !keep.has_all_from(from);
        let target = if is_sifted {
            self.unfiltered.clear();
            &mut self.unfiltered
        } else {
            &mut op.out
        };
        let caches = (&mut self.tail, &mut self.segments);
        let result = read_log(log, from, max, target, caches, tries).await;
        match result {
            Ok(Err(cold)) => return Err(Box::new((op, cold))),
            Ok(Ok(read)) => {
                done.next_offset = read.next_offset;
                done.batch_count = u32::try_from(read.count).unwrap_or(u32::MAX);
                if is_sifted {
                    match keep.sift(
                        &self.unfiltered,
                        op.partition,
                        &mut self.scratch,
                        &mut self.filter_buffers,
                        &mut op.out,
                    ) {
                        Ok((count, _)) => done.batch_count = count,
                        Err(failure) => done.failure = Some(failure),
                    }
                }
            }
            Err(error) => {
                if let StorageError::Damaged(damage) = &error {
                    done.next_offset = damage.resume;
                    served.report_damage(&mut self.notices);
                }
                done.failure = Some(storage_failure(&error));
            }
        }
        done.data = self.pool.fit(op.out);
        done.claim = self.unsent.claim(done.data.capacity());
        Ok(done)
    }

    fn watch(
        &mut self,
        partition: PartitionUid,
        offset: Offset,
        until: Instant,
        id: u64,
        reply: R,
    ) {
        let Some(served) = self.served.get_mut(&partition) else {
            // The fetch reads again, and learns there is no such partition.
            self.done.push((reply, Done::Watched { fired: true }));
            return;
        };
        if served.committed() > offset || served.failed.is_some() {
            self.done.push((reply, Done::Watched { fired: true }));
            return;
        }
        if served.watches.len() >= self.config.max_watches {
            // Answer at once: the fetch returns what it has, as if it timed out.
            self.done.push((reply, Done::Watched { fired: false }));
            return;
        }
        served.watches.push(Watch {
            id,
            offset,
            until,
            reply,
        });
        self.expiries.push(Reverse((until, partition, id)));
    }

    async fn subscribe(&mut self, op: SubscribeOp, reply: R) {
        let Some(served) = self.served.get_mut(&op.partition) else {
            self.done
                .push((reply, Done::Subscribed(Err(Failure::unknown(op.partition)))));
            return;
        };
        if let Some(failure) = &served.failed {
            self.done
                .push((reply, Done::Subscribed(Err(failure.clone()))));
            return;
        }
        if served.subscriptions.len() >= self.config.max_subscriptions {
            self.done.push((
                reply,
                Done::Subscribed(Err(Failure::busy(
                    "the partition has as many subscriptions as it takes",
                ))),
            ));
            return;
        }
        match served.point(op.position).await {
            Ok(from) => served.begin(op, reply, from, &mut self.done),
            Err(failure) => self.done.push((reply, Done::Subscribed(Err(failure)))),
        }
    }

    /// Answers what the commits that ended made written.
    fn committed_now(&mut self, now: Instant) {
        for (&uid, served) in &mut self.served {
            let Some(result) = served.committed.take() else {
                continue;
            };
            match result {
                Ok(()) => {}
                Err(error) => {
                    let failure = storage_failure(&error);
                    if error.is_retryable()
                        && let Some(event) = self.space.no_space()
                    {
                        self.space_events.push(event);
                    }
                    if let StorageError::DiskFull {
                        discarded_from: Some(from),
                        ..
                    } = &error
                    {
                        answer_discarded(served, *from, &failure, &mut self.done);
                    } else if fails_partition(&error) {
                        // Rule 7: a failed sync is fatal for the partition.
                        served.failed = Some(failure);
                        self.failures.push(uid);
                        continue;
                    }
                }
            }
            served.publish();
            let rolls = served.partition.log().stats().rolls;
            if rolls != served.seen.rolls {
                // A sealed segment more may put the partition over its size
                // limit: retention looks at once instead of at its interval.
                served.seen.rolls = rolls;
                self.retention.next_at = self.retention.next_at.min(now);
            }
            let committed = served.committed();
            while served
                .waiters
                .front()
                .is_some_and(|waiter| waiter.last_offset < committed)
            {
                if let Some(waiter) = served.waiters.pop_front() {
                    self.done.push((waiter.reply, Done::Produced(waiter.done)));
                }
            }
            for waiter in served
                .late
                .extract_if(.., |waiter| waiter.last_offset < committed)
            {
                self.done.push((waiter.reply, Done::Produced(waiter.done)));
            }
            for watch in served
                .watches
                .extract_if(.., |watch| watch.offset < committed)
            {
                self.done.push((watch.reply, Done::Watched { fired: true }));
            }
            // The push looks at each subscription; one at the end or out of
            // credit costs it a comparison.
            if !served.subscriptions.is_empty() {
                served.push = true;
            }
            if let Some(shares) = &mut served.shares {
                shares.active = true;
            }
        }
    }

    /// Pushes to each subscription with credits and batches to send, one
    /// push each, so that no subscription keeps the shard busy.
    async fn push(&mut self, now: Instant) {
        let max_push = self.config.max_push_bytes as usize;
        for (&uid, served) in &mut self.served {
            if !served.push {
                continue;
            }
            served.push = false;
            let (start, committed, mut damaged) = (served.start(), served.committed(), false);
            for sub in &mut served.subscriptions {
                if !sub.wants_more(start, committed) {
                    continue;
                }
                let Some(room) = room_for(sub.unsent.used(), self.unsent.is_spent(), max_push)
                else {
                    (served.held_back, self.held_back) = (true, true);
                    continue;
                };
                let max = usize::try_from(sub.bytes).unwrap_or(usize::MAX).min(room);
                let mut out = self.pool.take(sub.typical);
                self.unfiltered.clear();
                let keep = Keep::new(sub.filter.as_deref(), served.keeper.as_deref());
                let is_sifted = !keep.has_all_from(sub.next);
                let target = if is_sifted {
                    &mut self.unfiltered
                } else {
                    &mut out
                };
                let log = served.partition.log_mut();
                let caches = (&mut self.tail, &mut self.segments);
                let read = read_log(log, sub.next, max, target, caches, sub.tries).await;
                let read = match read {
                    Ok(Ok(read)) => {
                        sub.tries = 0;
                        read
                    }
                    Ok(Err(cold)) => {
                        self.pool.give(out);
                        sub.tries += u8::from(self.cold.start(uid, cold));
                        continue;
                    }
                    Err(StorageError::Damaged(damage)) => {
                        // The consumer reads on after the damaged range, and
                        // sees from the offsets that some are missing.
                        self.pool.give(out);
                        (sub.next, served.push, damaged) = (damage.resume, true, true);
                        continue;
                    }
                    Err(error) => {
                        self.pool.give(out);
                        self.done.push(sub.end(storage_failure(&error)));
                        continue;
                    }
                };
                // A push holds no more batches than the record credit
                // covers; the first batch always goes, so a large one is
                // never stuck.
                let target = if is_sifted {
                    &mut self.unfiltered
                } else {
                    &mut out
                };
                let (next, count) = within_credit(target, uid, sub.records)
                    .unwrap_or((read.next_offset, read.count));
                sub.next = next;
                let mut pushed = (u32::try_from(count).unwrap_or(u32::MAX), next);
                if is_sifted {
                    match keep.sift(
                        &self.unfiltered,
                        uid,
                        &mut self.scratch,
                        &mut self.filter_buffers,
                        &mut out,
                    ) {
                        Ok(left) => pushed = left,
                        Err(failure) => {
                            self.pool.give(out);
                            self.done.push(sub.end(failure));
                            continue;
                        }
                    }
                }
                let (batch_count, end) = pushed;
                if batch_count == 0 {
                    self.pool.give(out);
                } else {
                    sub.sent = end;
                    sub.spend(&out);
                    let out = self.pool.fit(out);
                    let push = PushDone {
                        claim: self.unsent.claim_for(Some(&sub.unsent), out.capacity()),
                        partition: uid,
                        batch_count,
                        high_watermark: committed,
                        data: out,
                    };
                    self.done.push((sub.reply.clone(), Done::Pushed(push)));
                }
                // A push may have left more behind it; the next step looks
                // again, and stops at the end or the credit.
                served.push = true;
            }
            served.forget_ended(now);
            if damaged {
                served.report_damage(&mut self.notices);
            }
        }
    }

    /// Answers every watch whose time is up, then drops the expiries of
    /// watches that fired or were cancelled from the front, so that
    /// [`next_deadline`](Self::next_deadline) names a watch still waiting.
    fn expire(&mut self, now: Instant) {
        while let Some(Reverse((at, partition, id))) = self.expiries.peek().copied() {
            if at > now {
                break;
            }
            self.expiries.pop();
            let Some(served) = self.served.get_mut(&partition) else {
                if self.commits.away(partition).is_some() {
                    self.overdue.push((at, partition, id));
                }
                continue;
            };
            if let Some(index) = served
                .watches
                .iter()
                .position(|w| w.id == id && w.until == at)
            {
                let watch = served.watches.swap_remove(index);
                self.done
                    .push((watch.reply, Done::Watched { fired: false }));
            }
        }
        while let Some(Reverse((at, partition, id))) = self.expiries.peek().copied() {
            let waiting = self
                .served
                .get(&partition)
                .is_some_and(|served| served.watches.iter().any(|w| w.id == id && w.until == at));
            if waiting || self.commits.away(partition).is_some() {
                break;
            }
            self.expiries.pop();
        }
    }

    /// Ends whatever waits for a partition that failed: until the node
    /// restarts, nothing will come.
    fn tell_failures(&mut self) {
        for uid in core::mem::take(&mut self.failures) {
            let Some(mut served) = self.served.remove(&uid) else {
                continue;
            };
            if let Some(failure) = served.failed.clone() {
                self.fail_all(&mut served, &failure);
            }
            self.served.insert(uid, served);
        }
    }

    fn fail_all(&mut self, served: &mut Served<S, R>, failure: &Failure) {
        // Made again, each learns the failure, or that there is no such
        // partition any more.
        self.parked -= served.parked.len();
        self.resumed.append(&mut served.parked);
        drain_waiters(served, failure, &mut self.done);
        for watch in served.watches.drain(..) {
            self.done.push((watch.reply, Done::Watched { fired: true }));
        }
        for sub in served.subscriptions.drain(..) {
            self.done.push((sub.reply, Done::Ended(failure.clone())));
        }
        if let Some(shares) = &mut served.shares {
            shares.fail(failure, &mut self.done);
        }
    }
}

/// Appends the checked batches of a produce, in order, until one is
/// refused. Returns the first batch's base offset, the last offset any
/// batch took, and why one was refused.
async fn append_batches<S: Fs + Clone, R>(
    served: &mut Served<S, R>,
    batches: &mut [u8],
    bounds: &[(usize, usize)],
    append_time: bool,
    (term, wall_ms, now): (Term, i64, Instant),
    (tail, scratch): (&mut TailCache, &mut Vec<u8>),
) -> (
    Option<Offset>,
    Option<Offset>,
    Option<(Failure, Option<Offset>)>,
) {
    let mut first = None;
    let mut last: Option<Offset> = None;
    for &(start, end) in bounds {
        let batch = &mut batches[start..end];
        if append_time {
            batch::set_log_append_time(batch, wall_ms);
        }
        match served
            .partition
            .append(batch, term, wall_ms, now, tail)
            .await
        {
            Ok(Produced::Appended(appended)) => {
                served.dirty = true;
                if batch::has_queue_fields(batch) {
                    served.fielded.note(appended.last_offset.get());
                }
                if let Some(keeper) = &mut served.keeper {
                    let uid = served.partition.log().partition();
                    keeper.note(batch, uid, &appended, scratch);
                }
                first.get_or_insert(appended.base_offset);
                last = Some(appended.last_offset);
            }
            Ok(Produced::Duplicate(written)) => {
                first.get_or_insert(written.base_offset);
                last = Some(last.map_or(written.last_offset, |l| l.max(written.last_offset)));
            }
            Ok(_) => {
                let failure = Failure::new(
                    ErrorCode::UNKNOWN_SERVER_ERROR,
                    "the partition answered the append in a way this node does not know",
                );
                return (first, last, Some((failure, None)));
            }
            Err(error) => {
                let mut discarded = None;
                if let deras_storage::PartitionError::Storage(storage) = &error {
                    if fails_partition(storage) {
                        served.failed = Some(storage_failure(storage));
                    }
                    if let StorageError::DiskFull {
                        discarded_from: Some(from),
                        ..
                    } = storage
                    {
                        discarded = Some(*from);
                    }
                }
                return (first, last, Some((partition_failure(&error), discarded)));
            }
        }
    }
    (first, last, None)
}

/// The retention limits of a partition's stream, as they are now: a change
/// to the stream applies from the next step.
fn retention_of<S: Fs + Clone, R>(served: &Served<S, R>) -> Retention {
    let settings = &served.stream.settings;
    let mut retention = Retention::new(settings.retention_ms, settings.retention_bytes);
    retention.is_quiet = served.seen.quiet == Some(served.committed());
    if served.stream.subscriptions.is_empty() {
        return retention;
    }
    // Groups that are not served may need every message.
    let shares = served.shares.as_ref();
    let oldest = shares.and_then(|shares| shares.oldest());
    let oldest = oldest.map_or_else(|| served.start(), Offset::new);
    if settings.keep_unread {
        retention = retention.held_from(oldest);
    }
    if settings.delete_acked {
        retention = retention.done_below(oldest);
    }
    retention
}

/// Has the partition's log roll often enough for its stream's retention.
fn roll_for_retention<S: Fs + Clone, R>(served: &mut Served<S, R>) {
    let roll = retention_of(served).roll(served.partition.log().config());
    served.partition.log_mut().roll_at(roll);
}

/// Whether a storage error stops the partition until the node restarts:
/// anything but a full disk, which clears as retention frees space.
fn fails_partition(error: &StorageError) -> bool {
    !matches!(
        error,
        StorageError::DiskFull { .. }
            | StorageError::Append(_)
            | StorageError::OffsetOutOfRange { .. }
            | StorageError::Damaged(_)
    )
}

fn drain_waiters<S: Fs + Clone, R>(
    served: &mut Served<S, R>,
    failure: &Failure,
    done: &mut Vec<(R, Done)>,
) {
    for waiter in served.waiters.drain(..).chain(served.late.drain(..)) {
        let mut answer = waiter.done;
        answer.failure = Some(failure.clone());
        done.push((waiter.reply, Done::Produced(answer)));
    }
}

/// Answers the produces whose batches a full disk discarded from `from`
/// on, at an append or a commit; older ones wait for the next commit.
fn answer_discarded<S: Fs + Clone, R>(
    served: &mut Served<S, R>,
    from: Offset,
    failure: &Failure,
    done: &mut Vec<(R, Done)>,
) {
    if let Some(keeper) = &mut served.keeper {
        keeper.discarded();
    }
    let mut kept = VecDeque::new();
    for waiter in served.waiters.drain(..) {
        if waiter.last_offset >= from {
            let mut answer = waiter.done;
            answer.failure = Some(failure.clone());
            done.push((waiter.reply, Done::Produced(answer)));
        } else {
            kept.push_back(waiter);
        }
    }
    served.waiters = kept;
    for waiter in served
        .late
        .extract_if(.., |waiter| waiter.last_offset >= from)
    {
        let mut answer = waiter.done;
        answer.failure = Some(failure.clone());
        done.push((waiter.reply, Done::Produced(answer)));
    }
}

fn failed_produce(failure: Failure, mut batches: Vec<u8>, claim: Claim) -> ProduceDone {
    batches.clear();
    ProduceDone {
        failure: Some(failure),
        base_offset: Offset::ZERO,
        log_append_time: -1,
        log_start_offset: Offset::ZERO,
        batches,
        claim,
    }
}

const fn failed_read(failure: Failure, data: Vec<u8>) -> ReadDone {
    ReadDone {
        failure: Some(failure),
        high_watermark: Offset::ZERO,
        log_start_offset: Offset::ZERO,
        batch_count: 0,
        next_offset: Offset::ZERO,
        data,
        claim: Claim::none(),
    }
}

/// The offset a position stands for on `partition`.
async fn resolve<S: Fs + Clone>(
    partition: &mut Partition<S>,
    position: Position,
) -> Result<Offset, StorageError> {
    let log = partition.log_mut();
    Ok(match position {
        Position::Offset(offset) => offset,
        Position::Earliest => log.start_offset(),
        Position::Timestamp(ms) => log
            .offset_for_time(ms)
            .await?
            .map_or_else(|| log.committed_offset(), |at| at.max(log.start_offset())),
        // `Latest`, and a position this build does not know: the end,
        // rather than a guess.
        _ => log.committed_offset(),
    })
}

/// Checks every batch of a produce before any is appended, and records
/// where each starts and ends in `bounds`: its framing, checksums and
/// size, then each record's reserved headers and subject, which the
/// stream must capture (ADR 0007). Records are read once. What the node
/// itself writes, without a `stream`, was checked when it came.
fn check_batches(
    op: &ProduceOp,
    stream: Option<&StreamView>,
    scratch: &mut Vec<u8>,
    bounds: &mut Vec<(usize, usize)>,
) -> Result<(), Failure> {
    bounds.clear();
    let limits = Limits {
        max_batch_len: stream.map_or(Limits::DEFAULT.max_batch_len, |stream| {
            stream.settings.max_message_bytes.get()
        }),
        ..Limits::DEFAULT
    };
    let mut at = 0;
    for slice in Batches::new(&op.batches) {
        let slice = slice.map_err(|e| Failure::new(e.code(), e.to_string()))?;
        let view = match batch::decode(slice, op.partition, &limits) {
            Ok(Decoded::Batch(view, _)) => view,
            Ok(Decoded::Incomplete { .. }) => {
                return Err(Failure::new(
                    ErrorCode::INVALID_BATCH,
                    "a batch is cut short; send whole batches",
                ));
            }
            Err(e) => {
                let code = match e {
                    batch::BatchError::HeaderChecksum { .. }
                    | batch::BatchError::BodyChecksum { .. } => ErrorCode::CORRUPT_BATCH,
                    batch::BatchError::TooLong { .. } => ErrorCode::BATCH_TOO_LARGE,
                    _ => ErrorCode::INVALID_BATCH,
                };
                return Err(Failure::new(code, format!("a batch is refused: {e}")));
            }
        };
        if view.attributes().is_control() {
            return Err(Failure::new(
                ErrorCode::INVALID_BATCH,
                "a producer may not send control batches; only the node writes them",
            ));
        }
        if let Some(stream) = stream {
            check_records(&view, stream, scratch, &limits)?;
        }
        bounds.push((at, at + slice.len()));
        at += slice.len();
    }
    if bounds.len() != op.count as usize {
        return Err(Failure::new(
            ErrorCode::INVALID_REQUEST,
            format!(
                "the request says the partition has {} batches, but its data holds {}",
                op.count,
                bounds.len()
            ),
        ));
    }
    if bounds.is_empty() {
        return Err(Failure::new(
            ErrorCode::INVALID_REQUEST,
            "a partition in a produce request has no batches; leave it out",
        ));
    }
    Ok(())
}

fn check_records(
    view: &batch::BatchView<'_>,
    stream: &StreamView,
    scratch: &mut Vec<u8>,
    limits: &Limits,
) -> Result<(), Failure> {
    let refused = |e: batch::BatchError| {
        Failure::new(ErrorCode::INVALID_BATCH, format!("a batch is refused: {e}"))
    };
    let mut queue_fields = false;
    for record in view.records(scratch, limits).map_err(refused)? {
        let record = record.map_err(refused)?;
        let fields = Reserved::parse(record.headers).map_err(refused)?;
        queue_fields |= fields.has_queue_fields();
        let Some(name) = fields.subject else {
            return Err(Failure::new(
                ErrorCode::INVALID_BATCH,
                format!(
                    "record {} of a batch has no subject; set the __deras.subject header",
                    record.offset_delta
                ),
            ));
        };
        let subject = Subject::new(name).map_err(|e| {
            Failure::new(
                ErrorCode::INVALID_SUBJECT,
                format!("record {} has subject {name:?}: {e}", record.offset_delta),
            )
        })?;
        if !stream.captures(subject) {
            return Err(Failure::new(
                ErrorCode::SUBJECT_NOT_CAPTURED,
                format!(
                    "stream {} does not capture subject {name}; send it to the stream that does",
                    stream.name
                ),
            ));
        }
    }
    if view.has_queue_fields() != queue_fields {
        return Err(refused(batch::BatchError::QueueFlag {
            flag: view.has_queue_fields(),
            present: queue_fields,
        }));
    }
    Ok(())
}

/// The records in the batches of `data`, read from each batch's body.
/// Cuts `data`, whole batches read for a subscription, to the batches its
/// record `credit` covers, keeping the first whatever its size. Returns
/// where to read next and how many batches are left, if it cut any.
fn within_credit(
    data: &mut Vec<u8>,
    partition: PartitionUid,
    credit: i64,
) -> Option<(Offset, usize)> {
    let mut at = 0;
    let mut records = 0_i64;
    let mut kept = 0;
    while let Ok(Decoded::Batch(view, len)) =
        batch::decode(&data[at..], partition, &Limits::DEFAULT)
    {
        if kept > 0 && records >= credit {
            let next = view.base_offset();
            data.truncate(at);
            return Some((next, kept));
        }
        records += i64::from(view.record_count());
        kept += 1;
        at += len;
    }
    None
}

fn records_in(data: &[u8]) -> u32 {
    let mut count = 0_u32;
    let mut rest = data;
    while let Some(len) = rest
        .get(8..12)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(|b| u32::from_le_bytes(b) as usize)
    {
        let Some(batch) = rest.get(..len) else {
            break;
        };
        if let Some(n) = batch
            .get(RECORD_COUNT_AT..RECORD_COUNT_AT + 4)
            .and_then(|b| <[u8; 4]>::try_from(b).ok())
        {
            count = count.saturating_add(u32::try_from(i32::from_be_bytes(n)).unwrap_or(0));
        }
        rest = &rest[len..];
        if len == 0 {
            break;
        }
    }
    count
}

mod groups;
mod keep;
#[cfg(test)]
mod tests;

pub use groups::Shared;
pub(super) use keep::Keep;
pub use keep::{Dropped, EraseOp, Erased, Expect};
use keep::{Keeper, Reading};
