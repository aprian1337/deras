// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition log: the chain of segments of one partition, with appends,
//! group commit, segment rolling, reads, and recovery after a crash
//! (PLAN 5.4, ADR 0006).
//!
//! The log owns one active segment and the sealed segments before it. An
//! append stamps the batch with its offset, term and link (ADR 0007) and
//! stages it; a commit then applies the fsync policy and moves the committed
//! offset, the high watermark: only batches below it count as written, and
//! reads never return anything at or past it.

use core::time::Duration;
use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use deras_io::{Fs, Instant, is_no_space};
use deras_proto::batch::{self, Decoded, HEADER_LEN, Link};
use deras_proto::{Offset, PartitionUid, Term};

use crate::cache::{CacheSlot, TailCache};
use crate::error::{AppendError, Corruption, Position, StorageError};
use crate::header::{FileKind, SegmentHeader, file_name, parse_file_name};
use crate::index::DATA_START;
use crate::policy::{FsyncPolicy, LogConfig};
use crate::retention::{
    IoBudget, RemovedSegment, Retained, Retention, RetentionReason, SEGMENT_DELETE_OPS,
};
use crate::segment::{self, ActiveSegment, Recovered, SealedSegment};
use crate::segment_cache::SegmentCache;
use crate::space::{DiskFull, FullCause};
use crate::state::Appended;

/// What a read of a partition log returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LogRead {
    /// Whole batches appended to the buffer. The first holds the offset
    /// asked for, and may start before it.
    pub count: usize,
    /// Bytes appended to the buffer.
    pub bytes: usize,
    /// The offset to read from next: the one after the last batch returned,
    /// or the offset asked for when nothing was returned.
    pub next_offset: Offset,
    /// Whether the batches came from the tail cache, with no file read.
    pub cached: bool,
}

/// What opening a partition log found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovery {
    /// Segments the log holds now, the active one included.
    pub segments: usize,
    /// Sealed segments whose index files could not be used and were rebuilt.
    pub indexes_rebuilt: usize,
    /// What recovering the active segment found, or `None` when the newest
    /// segment was being created at the crash and was created again.
    pub active: Option<Recovered>,
}

/// Counts of a partition log's work since it was opened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LogStats {
    /// Batches appended.
    pub appends: u64,
    /// Bytes of batches appended.
    pub appended_bytes: u64,
    /// Calls of [`PartitionLog::commit`] that succeeded.
    pub commits: u64,
    /// Syncs of the active log file: by commits, and by rolls, which sync
    /// the segment they seal.
    pub fsyncs: u64,
    /// Segments rolled.
    pub rolls: u64,
    /// Sealed segments retention deleted.
    pub removed_segments: u64,
    /// Bytes of batches in the segments retention deleted.
    pub removed_bytes: u64,
}

/// The log of one partition, on the files of `S`.
///
/// Every method takes the times it needs: the wall clock in milliseconds for
/// segment creation and age, and a monotonic [`Instant`] for the fsync
/// interval. Nothing here reads a clock (ADR 0002).
///
/// A full disk is a normal condition (PLAN 5.18): when the file system
/// refuses a write for lack of space, the batches not yet flushed are
/// discarded and the call fails with [`StorageError::DiskFull`]. The log
/// stays usable: reads go on, and appends succeed again once space is freed.
/// Nothing is deleted to make room. A [`SpaceGuard`](crate::SpaceGuard)
/// refuses writes before the disk gets that far; the shard asks it before
/// each append.
///
/// Any other failed write or sync poisons the log: every later append,
/// commit and read fails with [`StorageError::Poisoned`] until the log is
/// opened again, which recovers it from disk. A failed sync is never
/// retried, even for lack of space: the kernel may have dropped the pages
/// it could not write.
///
/// Reads use the shard's two caches: the [`TailCache`] for the newest
/// batches and the [`SegmentCache`] for the rest.
///
/// A log keeps a place in the shard's [`TailCache`] until
/// [`close`](Self::close); one dropped without closing, as after a crash
/// in a test, leaves its cached batches to age out.
///
/// ```
/// use std::path::Path;
///
/// use deras_io::mem::{MemFs, block_on};
/// use deras_io::{Fs, Instant};
/// use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Link, Record};
/// use deras_proto::{Offset, PartitionUid, Term};
/// use deras_storage::{
///     LogConfig, PartitionLog, SegmentCache, SegmentCacheConfig, StorageError, TailCache,
/// };
///
/// let partition = PartitionUid::new(7);
/// let fs = MemFs::new();
/// let mut cache = TailCache::new(1 << 20);
/// let mut segments = SegmentCache::new(SegmentCacheConfig::default())?;
/// block_on(async {
///     // Whoever places partitions creates their directories, durably.
///     fs.create_dir(Path::new("p7")).await.expect("a new directory");
///     fs.sync_dir(Path::new("")).await.expect("a synced parent");
///     let config = LogConfig::default();
///     let mut log = PartitionLog::create(fs.clone(), "p7", partition, config, 0, &mut cache).await?;
///
///     // A producer's batch carries no position yet; the log stamps it.
///     let info = BatchInfo {
///         base_offset: Offset::ZERO,
///         term: Term::ZERO,
///         prev_link: Link::new(0),
///         partition_uid: partition,
///         attributes: Attributes::default(),
///         last_offset_delta: 0,
///         base_timestamp: 1_000,
///         max_timestamp: 1_000,
///         producer_id: -1,
///         producer_epoch: -1,
///         base_sequence: -1,
///     };
///     let record = Record {
///         attributes: 0,
///         timestamp_delta: 0,
///         offset_delta: 0,
///         key: None,
///         value: Some(b"hello"),
///         headers: &[],
///     };
///     let mut batch = Vec::new();
///     BatchEncoder::new()
///         .encode(&info, &[record], &mut batch)
///         .expect("a valid batch");
///
///     let appended = log.append(&mut batch, Term::new(1), 1_000, &mut cache).await?;
///     assert_eq!(appended.base_offset, Offset::ZERO);
///     // Nothing counts as written until a commit syncs it.
///     assert_eq!(log.committed_offset(), Offset::ZERO);
///     assert_eq!(log.commit(Instant::ZERO).await?, Offset::new(1));
///
///     let mut out = Vec::new();
///     let read = log.read(Offset::ZERO, 1 << 20, &mut out, &mut cache, &mut segments).await?;
///     assert_eq!((read.count, read.next_offset), (1, Offset::new(1)));
///     assert!(read.cached, "the tail is read from memory");
///     assert_eq!(out, batch);
///     Ok::<_, StorageError>(())
/// })?;
/// # Ok::<_, StorageError>(())
/// ```
#[derive(Debug)]
pub struct PartitionLog<S: Fs> {
    fs: S,
    dir: PathBuf,
    partition: PartitionUid,
    config: LogConfig,
    sealed: Vec<SealedSegment<S::File>>,
    /// `None` after a roll failed, which poisons the log, or while the next
    /// segment waits to be created.
    active: Option<ActiveSegment<S::File>>,
    /// The link the next segment follows, while a full disk kept it from
    /// being created: the next append creates it, at the next offset.
    unborn: Option<Link>,
    next_offset: Offset,
    /// The high watermark: batches below it count as written.
    committed: Offset,
    /// Where the committed batches of the active segment end.
    committed_end: Position,
    /// Batches below this offset are on disk.
    durable: Offset,
    /// When the next sync is due under the `interval` policy.
    sync_due: Option<Instant>,
    slot: CacheSlot,
    stats: LogStats,
    /// The largest timestamp of the oldest sealed segment, `i64::MIN` if it
    /// holds no batch, once retention has read it. Only a deletion changes
    /// the oldest sealed segment, and it clears this.
    oldest_timestamp: Option<i64>,
}

impl<S: Fs> PartitionLog<S> {
    /// Creates the log of a new partition in `dir`, which must hold no
    /// segment yet: its first segment starts at offset 0 and links to the
    /// partition's genesis link. `wall_ms` is the creation time. `dir`
    /// must exist; whoever places partitions creates their directories.
    ///
    /// # Errors
    ///
    /// [`StorageError::Config`] for unusable settings, [`StorageError::Io`]
    /// with [`io::ErrorKind::AlreadyExists`] if `dir` holds a segment,
    /// [`StorageError::DiskFull`] if the disk has no space for the first
    /// segment, whose files are then removed, and [`StorageError::Io`] if
    /// the files cannot be created.
    pub async fn create(
        fs: S,
        dir: impl Into<PathBuf>,
        partition: PartitionUid,
        config: LogConfig,
        wall_ms: i64,
        cache: &mut TailCache,
    ) -> Result<Self, StorageError> {
        config.validate()?;
        let dir = dir.into();
        let files = SegmentFiles::list(&fs, &dir).await?;
        if !files.logs.is_empty() {
            return Err(StorageError::Io {
                op: "create partition",
                source: io::ErrorKind::AlreadyExists.into(),
            });
        }
        files.remove_orphans(&fs, &dir).await?;
        let header = SegmentHeader::new(partition, Offset::ZERO, Link::genesis(partition), wall_ms);
        let active = create_segment(&fs, &dir, header, config).await?;
        Ok(Self::new(
            fs,
            dir,
            partition,
            config,
            Vec::new(),
            Newest::Active(active),
            cache,
        ))
    }

    /// Opens the log of a partition from the segments in `dir`, after a
    /// clean stop or a crash.
    ///
    /// Sealed segments are opened with their indexes and must chain: each
    /// starts at the offset after the one before and links to its last
    /// batch. The newest segment is recovered (see
    /// [`ActiveSegment::recover`]): its batches are checked, a write the
    /// crash tore is cut off, and what is left is synced, so every batch the
    /// log holds counts as written. A newest segment whose creation the
    /// crash interrupted holds no batch and is created again, with `wall_ms`
    /// as its creation time.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] with [`io::ErrorKind::NotFound`] if `dir` holds
    /// no segment, [`StorageError::Corrupt`] if a segment fails a check or
    /// the segments do not chain, and otherwise as for
    /// [`create`](Self::create).
    pub async fn open(
        fs: S,
        dir: impl Into<PathBuf>,
        partition: PartitionUid,
        config: LogConfig,
        wall_ms: i64,
        cache: &mut TailCache,
    ) -> Result<(Self, Recovery), StorageError> {
        config.validate()?;
        let dir = dir.into();
        let files = SegmentFiles::list(&fs, &dir).await?;
        let Some((&newest, older)) = files.logs.split_last() else {
            return Err(StorageError::Io {
                op: "find segments",
                source: io::ErrorKind::NotFound.into(),
            });
        };
        files.remove_orphans(&fs, &dir).await?;
        let mut sealed = Vec::with_capacity(older.len());
        let mut indexes_rebuilt = 0;
        // The tail of the segments opened so far: what the next must follow.
        let mut prev: Option<(Offset, Link)> = None;
        for &base in older {
            let expected = follows(partition, base, prev)?;
            let segment = SealedSegment::open(&fs, &dir, partition, base, config.segment).await?;
            check_link(segment.header().prev_link, expected)?;
            indexes_rebuilt += usize::from(segment.index_rebuilt());
            prev = Some((segment.next_offset(), segment.last_link()));
            sealed.push(segment);
        }
        let expected = follows(partition, newest, prev)?;
        let recovered =
            ActiveSegment::recover(&fs, &dir, partition, newest, expected, config.segment).await;
        let (newest, recovered) = match recovered {
            Ok((active, recovered)) => (Newest::Active(active), Some(recovered)),
            Err(StorageError::Corrupt {
                position,
                corruption: corruption @ (Corruption::Header(_) | Corruption::FileSize { .. }),
            }) if position.get() == 0
                && segment::is_unborn(&fs, &dir, newest, config.segment).await? =>
            {
                // A segment's header is synced before its first batch is
                // written, so a segment without one never held a batch.
                let prev_link = expected.ok_or(StorageError::Corrupt {
                    position,
                    corruption,
                })?;
                segment::remove_files(&fs, &dir, newest).await?;
                let header = SegmentHeader::new(partition, newest, prev_link, wall_ms);
                match create_segment(&fs, &dir, header, config).await {
                    Ok(active) => (Newest::Active(active), None),
                    // The log opens without it and creates it at the next
                    // append: reads go on while the disk is full.
                    Err(StorageError::DiskFull { .. }) => (
                        Newest::Unborn {
                            base: newest,
                            prev_link,
                        },
                        None,
                    ),
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };
        let log = Self::new(fs, dir, partition, config, sealed, newest, cache);
        let recovery = Recovery {
            segments: log.segment_count(),
            indexes_rebuilt,
            active: recovered,
        };
        Ok((log, recovery))
    }

    fn new(
        fs: S,
        dir: PathBuf,
        partition: PartitionUid,
        config: LogConfig,
        sealed: Vec<SealedSegment<S::File>>,
        newest: Newest<S::File>,
        cache: &mut TailCache,
    ) -> Self {
        let (active, unborn, next_offset, end) = match newest {
            Newest::Active(active) => {
                assert_eq!(
                    active.durable_end(),
                    active.end(),
                    "a log starts with every batch durable"
                );
                let (next, end) = (active.next_offset(), active.end());
                (Some(active), None, next, end)
            }
            Newest::Unborn { base, prev_link } => {
                (None, Some(prev_link), base, Position::new(DATA_START))
            }
        };
        Self {
            fs,
            dir,
            partition,
            config,
            sealed,
            committed_end: end,
            active,
            unborn,
            next_offset,
            committed: next_offset,
            durable: next_offset,
            sync_due: None,
            slot: cache.register(),
            stats: LogStats::default(),
            oldest_timestamp: None,
        }
    }

    /// The partition the log belongs to.
    #[must_use]
    pub const fn partition(&self) -> PartitionUid {
        self.partition
    }

    /// The settings the log runs with.
    #[must_use]
    pub const fn config(&self) -> &LogConfig {
        &self.config
    }

    /// The directory of the log's segment files.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The first offset the log holds: the base offset of its oldest segment.
    #[must_use]
    pub fn start_offset(&self) -> Offset {
        match (self.sealed.first(), &self.active) {
            (Some(oldest), _) => oldest.header().base_offset,
            (None, Some(active)) => active.header().base_offset,
            // A failed roll consumed the active segment, which was the
            // only segment; it ended where the next offset starts.
            (None, None) => self.next_offset,
        }
    }

    /// The offset the next appended batch gets.
    #[must_use]
    pub const fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// The committed offset, the high watermark: batches below it count as
    /// written, and reads return nothing at or past it.
    #[must_use]
    pub const fn committed_offset(&self) -> Offset {
        self.committed
    }

    /// The offset below which batches are on disk. At least the committed
    /// offset under `per-batch`; it may trail it under the other policies.
    #[must_use]
    pub const fn durable_offset(&self) -> Offset {
        self.durable
    }

    /// Bytes of batches the log holds, in every segment, the active one
    /// included: what retention by size counts. Segment headers, seal
    /// trailers and index files are not counted.
    #[must_use]
    pub fn size_bytes(&self) -> u64 {
        let sealed: u64 = self.sealed.iter().map(|s| batch_bytes(s.end())).sum();
        sealed + self.active.as_ref().map_or(0, |a| batch_bytes(a.end()))
    }

    /// Segments the log holds, the active one included.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.sealed.len() + usize::from(self.active.is_some())
    }

    /// When the next commit must run to sync on time under the `interval`
    /// policy: some batch counts as written but is not on disk yet.
    #[must_use]
    pub const fn sync_due(&self) -> Option<Instant> {
        self.sync_due
    }

    /// Counts of the log's work since it was opened.
    #[must_use]
    pub const fn stats(&self) -> LogStats {
        self.stats
    }

    /// Whether a failed write or sync left the log unusable until it is
    /// opened again.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        match &self.active {
            Some(active) => active.is_poisoned(),
            None => self.unborn.is_none(),
        }
    }

    fn active_mut(&mut self) -> Result<&mut ActiveSegment<S::File>, StorageError> {
        self.active.as_mut().ok_or(StorageError::Poisoned)
    }

    /// Appends one batch a producer sent, with its position not set.
    ///
    /// The log stamps the batch in place with the next offset, `term` and
    /// the link of the last batch, recomputing its header checksum (ADR
    /// 0007), then checks it in full and stages it; a refused batch is not
    /// written and leaves the offsets as they were. Before the batch, the active segment is rolled if
    /// the batch would take it past `segment_bytes`, or `wall_ms` is
    /// `segment_ms` or more after the segment was created.
    ///
    /// The batch counts as written only after a [`commit`](Self::commit).
    /// The tail cache keeps a copy for reads.
    ///
    /// # Errors
    ///
    /// [`StorageError::Append`] if the batch is refused,
    /// [`StorageError::DiskFull`] if the disk has no space for it (see
    /// [`commit`](Self::commit) for what that discards), and
    /// [`StorageError::Io`] or [`StorageError::Poisoned`] as for writes.
    pub async fn append(
        &mut self,
        batch: &mut [u8],
        term: Term,
        wall_ms: i64,
        cache: &mut TailCache,
    ) -> Result<Appended, StorageError> {
        let next_offset = self.next_offset;
        let config = self.config;
        if let Some(prev_link) = self.unborn {
            let header = SegmentHeader::new(self.partition, next_offset, prev_link, wall_ms);
            let next = create_segment(&self.fs, &self.dir, header, config).await?;
            self.committed_end = next.end();
            self.active = Some(next);
            self.unborn = None;
        }
        let active = self.active_mut()?;
        if active.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        let Some(header) = batch.first_chunk_mut::<HEADER_LEN>() else {
            return Err(AppendError::NotOneBatch {
                len: batch.len(),
                batch_len: HEADER_LEN,
            }
            .into());
        };
        batch::set_position(header, next_offset, term, active.last_link());
        let len = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        let created = active.header().created_at_ms;
        let empty = active.end().get() == DATA_START;
        let too_old = wall_ms
            .checked_sub(created)
            .and_then(|age| u64::try_from(age).ok())
            .is_some_and(|age| age >= config.segment_ms);
        if !empty && too_old {
            let rolled = self.roll(wall_ms).await;
            rolled.map_err(|e| self.discarded(e, Some(cache)))?;
        }
        let appended = self.active_mut()?.append(batch).await;
        let appended = match appended {
            // The batch would take the segment past `segment_bytes`, or its
            // offsets would not fit in 32 bits after the segment's base: a
            // new segment holds it.
            Err(StorageError::Append(AppendError::SegmentFull { end, max })) => {
                // Every batch fits in an empty segment (`LogConfig::validate`),
                // so this cannot happen; refusing keeps an empty segment from
                // being sealed under the base offset its successor would take.
                if self.active_mut()?.end().get() == DATA_START {
                    return Err(AppendError::SegmentFull { end, max }.into());
                }
                let rolled = self.roll(wall_ms).await;
                rolled.map_err(|e| self.discarded(e, Some(cache)))?;
                let appended = self.active_mut()?.append(batch).await;
                appended.map_err(|e| self.discarded(e, Some(cache)))?
            }
            other => other.map_err(|e| self.discarded(e, Some(cache)))?,
        };
        self.next_offset = appended
            .last_offset
            .next()
            .unwrap_or_else(|| unreachable!("appends refuse the largest offset"));
        self.stats.appends += 1;
        self.stats.appended_bytes += len;
        cache.insert(self.slot, appended.base_offset, appended.last_offset, batch);
        Ok(appended)
    }

    /// Seals the active segment and starts the next. Sealing syncs every
    /// batch appended so far, so they all count as written.
    ///
    /// On a full disk the segment stays active if it could not be sealed,
    /// and the next segment waits to be created if it could not be.
    async fn roll(&mut self, wall_ms: i64) -> Result<(), StorageError> {
        let active = self.active.as_mut().ok_or(StorageError::Poisoned)?;
        if let Err(e) = active.write_seal().await {
            if !matches!(e, StorageError::DiskFull { .. }) {
                // The segment is gone with its state: the log stays poisoned
                // until it is opened again.
                self.active = None;
            }
            return Err(e);
        }
        let sealed = self
            .active
            .take()
            .unwrap_or_else(|| unreachable!("the segment was just sealed"))
            .into_sealed();
        assert_eq!(
            sealed.next_offset(),
            self.next_offset,
            "a sealed segment holds every appended batch"
        );
        let header = SegmentHeader::new(
            self.partition,
            sealed.next_offset(),
            sealed.last_link(),
            wall_ms,
        );
        let prev_link = sealed.last_link();
        self.sealed.push(sealed);
        self.durable = self.next_offset;
        self.committed = self.next_offset;
        self.sync_due = None;
        self.stats.rolls += 1;
        self.stats.fsyncs += 1;
        match create_segment(&self.fs, &self.dir, header, self.config).await {
            Ok(next) => {
                self.committed_end = next.end();
                self.active = Some(next);
                Ok(())
            }
            Err(e) => {
                if matches!(e, StorageError::DiskFull { .. }) {
                    self.unborn = Some(prev_link);
                }
                Err(e)
            }
        }
    }

    /// Brings the log in line after `error`: when a full disk discarded
    /// batches, the next offset goes back to the first of them and the tail
    /// cache drops them, and the batches left are on disk. Returns the
    /// error, with `discarded_from` set only when batches that an append
    /// had accepted were discarded.
    #[cold]
    fn discarded(&mut self, error: StorageError, cache: Option<&mut TailCache>) -> StorageError {
        let StorageError::DiskFull { full, .. } = error else {
            return error;
        };
        let Some(active) = &self.active else {
            return StorageError::DiskFull {
                full,
                discarded_from: None,
            };
        };
        let accepted = self.next_offset;
        self.next_offset = active.next_offset();
        assert!(
            self.committed <= self.next_offset && self.next_offset <= accepted,
            "a full disk discards only batches not yet committed"
        );
        // A full disk reaches the log from the active segment only through
        // its cut, which was synced: every batch left in it is on disk,
        // whether or not the cut took any.
        self.durable = self.next_offset;
        self.sync_due = None;
        self.stats.fsyncs += 1;
        let discarded_from = (self.next_offset < accepted).then_some(self.next_offset);
        if let (Some(from), Some(cache)) = (discarded_from, cache) {
            cache.truncate(self.slot, from);
        }
        StorageError::DiskFull {
            full,
            discarded_from,
        }
    }

    /// Applies the fsync policy to the batches appended so far and returns
    /// the committed offset: every batch below it counts as written.
    ///
    /// Under `per-batch`, one sync covers every batch appended since the
    /// last commit (group commit), and nothing counts as written before it
    /// is on disk. Under `interval`, appended batches count as written once
    /// the file system has them, and the log is synced at the first commit
    /// at least one interval after the first batch not on disk arrived; run
    /// a commit at [`sync_due`](Self::sync_due) for that. Under `none`,
    /// appended batches count as written once the file system has them.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a write or sync fails, which poisons the log,
    /// and [`StorageError::Poisoned`] after an earlier failure.
    ///
    /// # Panics
    ///
    /// Only if the log's own accounting of offsets is broken: a bug.
    pub async fn commit(&mut self, now: Instant) -> Result<Offset, StorageError> {
        // A roll synced every batch before the next segment could not be
        // created: there is nothing to commit.
        if self.active.is_none() && self.unborn.is_some() {
            self.stats.commits += 1;
            return Ok(self.committed);
        }
        let next = self.next_offset;
        let pending = self.durable < next;
        let policy = self.config.fsync;
        let due = self.sync_due;
        let active = self.active_mut()?;
        if active.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        let written = match policy {
            FsyncPolicy::PerBatch if pending => active.sync().await.map(|()| (true, None)),
            FsyncPolicy::PerBatch => Ok((false, None)),
            FsyncPolicy::Interval { interval_ms } => match active.flush().await {
                Ok(()) => {
                    let interval = Duration::from_millis(u64::from(interval_ms.get()));
                    let due = due.unwrap_or_else(|| now.saturating_add(interval));
                    if pending && now >= due {
                        active.sync().await.map(|()| (true, None))
                    } else {
                        Ok((false, pending.then_some(due)))
                    }
                }
                Err(e) => Err(e),
            },
            FsyncPolicy::None => active.flush().await.map(|()| (false, None)),
        };
        // On a full disk the tail cache may still hold discarded batches:
        // they lie at or past the committed offset, so no read is served
        // from them, and the next batch appended at their offset replaces
        // them.
        let (synced, sync_due) = written.map_err(|e| self.discarded(e, None))?;
        self.sync_due = sync_due;
        let active = self.active_mut()?;
        assert_eq!(
            active.visible_next_offset(),
            next,
            "a commit makes every appended batch visible"
        );
        self.committed_end = active.visible_end();
        if synced {
            self.durable = next;
            self.stats.fsyncs += 1;
        }
        self.committed = match policy {
            FsyncPolicy::PerBatch => self.durable,
            FsyncPolicy::Interval { .. } | FsyncPolicy::None => next,
        };
        self.stats.commits += 1;
        Ok(self.committed)
    }

    /// Appends whole committed batches to `out`, from the one holding
    /// `from` on: as many as fit in `max_bytes`, and always the first,
    /// whatever its size. Batches are returned as they are stored, with
    /// their positions set.
    ///
    /// The tail cache is tried first; a read it cannot serve goes to the
    /// segment that holds `from`, and returns batches of that segment only.
    /// That read goes through `segments`, the shard's segment cache, which
    /// reads the blocks it lacks from the file with direct I/O where the
    /// platform has it. Reading at the committed offset returns nothing: the
    /// reader is at the tail.
    ///
    /// # Errors
    ///
    /// [`StorageError::Poisoned`] after a failed write or sync,
    /// [`StorageError::OffsetOutOfRange`] if `from` is below the first
    /// offset or past the committed offset, [`StorageError::Corrupt`] if a
    /// batch read fails a check, and [`StorageError::Io`] if a read fails.
    pub async fn read(
        &mut self,
        from: Offset,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut TailCache,
        segments: &mut SegmentCache,
    ) -> Result<LogRead, StorageError> {
        // After a failed sync the file's cached pages may no longer match
        // the disk, so nothing is served until the log is opened again.
        if self.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        self.check_offset(from)?;
        if from == self.committed {
            return Ok(LogRead {
                count: 0,
                bytes: 0,
                next_offset: from,
                cached: false,
            });
        }
        if let Some(read) = cache.read(self.slot, from, self.committed, max_bytes, out) {
            return Ok(LogRead {
                count: read.count,
                bytes: read.bytes,
                next_offset: next_after(read.last_offset),
                cached: true,
            });
        }
        let committed_end = self.committed_end;
        let read = if let Some(index) = self.segment_of(from) {
            let segment = &mut self.sealed[index];
            if segment.wants_direct() {
                let base = segment.header().base_offset;
                segment.set_direct(open_direct(&self.fs, &self.dir, base).await?);
            }
            let found = segment.find_offset_cached(from, segments).await?;
            let location = found.ok_or_else(|| missing(from))?;
            segment
                .read_cached(location.position, max_bytes, out, segments)
                .await?
        } else {
            let active = self.active.as_mut().ok_or(StorageError::Poisoned)?;
            if active.wants_direct() {
                let base = active.header().base_offset;
                active.set_direct(open_direct(&self.fs, &self.dir, base).await?);
            }
            let found = active.find_offset_cached(from, segments).await?;
            let location = found.ok_or_else(|| missing(from))?;
            active
                .read_to_cached(committed_end, location.position, max_bytes, out, segments)
                .await?
        };
        let last = read.last_offset.ok_or_else(|| missing(from))?;
        Ok(LogRead {
            count: read.count,
            bytes: read.bytes,
            next_offset: next_after(last),
            cached: false,
        })
    }

    /// The offset of the first committed record whose timestamp is at or
    /// after `timestamp_ms`, or `None` if no committed record is that late.
    ///
    /// Segments are searched oldest first, by the time index, for the first
    /// batch whose largest timestamp is late enough; its records then give
    /// the offset. Under log-append time every record of a batch has its
    /// largest timestamp.
    ///
    /// # Errors
    ///
    /// [`StorageError::Poisoned`] after a failed write or sync,
    /// [`StorageError::Corrupt`] if a batch read fails a check, and
    /// [`StorageError::Io`] if a read fails.
    pub async fn offset_for_time(
        &mut self,
        timestamp_ms: i64,
    ) -> Result<Option<Offset>, StorageError> {
        if self.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        let mut found = None;
        for (index, segment) in self.sealed.iter_mut().enumerate() {
            if let Some(location) = segment.find_time(timestamp_ms).await? {
                found = Some((Some(index), location));
                break;
            }
        }
        if found.is_none()
            && let Some(active) = self.active.as_mut()
        {
            found = active
                .find_time(timestamp_ms)
                .await?
                .map(|location| (None, location));
        }
        let Some((segment, location)) = found else {
            return Ok(None);
        };
        if location.base_offset >= self.committed {
            return Ok(None);
        }
        let mut bytes = Vec::with_capacity(location.len as usize);
        if let Some(index) = segment {
            self.sealed[index]
                .read(location.position, 0, &mut bytes)
                .await?;
        } else {
            let end = self.committed_end;
            self.active_mut()?
                .read_to(end, location.position, 0, &mut bytes)
                .await?;
        }
        let limits = self.config.segment.limits;
        let corrupt = |e: deras_proto::batch::BatchError| {
            StorageError::corrupt(u64::from(location.position.get()), e.into())
        };
        let Decoded::Batch(view, _) =
            batch::decode(&bytes, self.partition, &limits).map_err(corrupt)?
        else {
            unreachable!("a read returns whole batches");
        };
        if view.attributes().is_log_append_time() {
            return Ok(Some(view.base_offset()));
        }
        let mut scratch = Vec::new();
        for record in view.records(&mut scratch, &limits).map_err(corrupt)? {
            let record = record.map_err(corrupt)?;
            let at = view.base_timestamp().saturating_add(record.timestamp_delta);
            if at >= timestamp_ms {
                let delta = u64::try_from(record.offset_delta).unwrap_or(0);
                return Ok(Some(Offset::new(
                    view.base_offset().get().saturating_add(delta),
                )));
            }
        }
        // The batch's largest timestamp is late enough though none of its
        // records is: never skip it.
        Ok(Some(view.base_offset()))
    }

    /// Runs one step of retention: deletes the oldest sealed segment if
    /// `retention` says it is due at wall time `wall_ms`, and `budget` can
    /// pay for it at `now` (see the [`retention`](crate::Retention) rules).
    ///
    /// A step deletes at most one segment, so a shard runs retention between
    /// its foreground work and calls again while segments are removed. The
    /// active segment is never deleted, nor any batch at or past the
    /// committed offset. While a full disk keeps the next segment from
    /// being created, the newest sealed segment stands in for the active
    /// one and stays too. Reads below the new start offset fail with
    /// [`StorageError::OffsetOutOfRange`], which names it.
    ///
    /// The segment's log file is removed first: from then on it is gone,
    /// and a crash leaves at most its index files, which opening removes.
    /// The partition's directory is then synced, so a deleted segment never
    /// comes back.
    ///
    /// # Errors
    ///
    /// [`StorageError::Poisoned`] after a failed write or sync;
    /// [`StorageError::Io`] if the timestamp read or a removal fails, which
    /// leaves the log usable, or if the directory sync fails, which poisons
    /// it; and [`StorageError::Corrupt`] if a batch read fails a check.
    ///
    /// # Panics
    ///
    /// Only if the log's own accounting of offsets is broken: a bug.
    pub async fn retain(
        &mut self,
        retention: &Retention,
        wall_ms: i64,
        now: Instant,
        budget: &mut IoBudget,
    ) -> Result<Retained, StorageError> {
        if self.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        // While a full disk keeps the next segment unborn, the newest
        // sealed segment is the last file that says where the log ends:
        // without it a restart would lose the next offset and the link
        // the next segment follows.
        if self.active.is_none() && self.sealed.len() == 1 {
            return Ok(Retained::Done);
        }
        let total = self.size_bytes();
        let committed = self.committed;
        let Some(oldest) = self.sealed.first_mut() else {
            return Ok(Retained::Done);
        };
        let base = oldest.header().base_offset;
        let next = oldest.next_offset();
        assert!(next <= committed, "a roll commits every sealed batch");
        let bytes = batch_bytes(oldest.end());
        let reason = if retention.over_size(total, bytes) {
            RetentionReason::Size
        } else if retention.ms.is_some() {
            let max_timestamp = if let Some(max_timestamp) = self.oldest_timestamp {
                max_timestamp
            } else {
                // A segment with no batch keeps no record: it is as old as
                // can be.
                let max_timestamp = oldest.max_timestamp().await?.unwrap_or(i64::MIN);
                self.oldest_timestamp = Some(max_timestamp);
                max_timestamp
            };
            if !retention.expired(max_timestamp, wall_ms) {
                return Ok(Retained::Done);
            }
            RetentionReason::Time
        } else {
            return Ok(Retained::Done);
        };
        if let Err(ready_at) = budget.try_take(now, SEGMENT_DELETE_OPS) {
            return Ok(Retained::Throttled { ready_at });
        }
        self.remove_oldest().await?;
        assert_eq!(
            self.start_offset(),
            next,
            "the log starts where the deleted segment ended"
        );
        self.stats.removed_segments += 1;
        self.stats.removed_bytes += bytes;
        Ok(Retained::Removed(RemovedSegment {
            base_offset: base,
            next_offset: next,
            bytes,
            reason,
        }))
    }

    /// Deletes the oldest sealed segment's files and syncs the directory.
    async fn remove_oldest(&mut self) -> Result<(), StorageError> {
        assert!(!self.sealed.is_empty(), "a sealed segment to remove");
        let base = self.sealed[0].header().base_offset;
        // Removing the log file is the deletion: until then nothing changed.
        let log = self.dir.join(file_name(base, FileKind::Log));
        match self.fs.remove(&log).await {
            Ok(()) => {}
            // Gone already, by hand: carry on with the rest of its files.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(StorageError::io("remove segment file")(e)),
        }
        self.sealed.remove(0);
        self.oldest_timestamp = None;
        // Index files left by a failure here are removed when the log opens.
        segment::remove_files(&self.fs, &self.dir, base).await?;
        if let Err(e) = self.fs.sync_dir(&self.dir).await {
            // What the directory holds after a crash is unknown, and a
            // failed sync is never retried (CLAUDE.md, rule 7).
            if let Some(active) = self.active.as_mut() {
                active.poison();
            }
            return Err(StorageError::io("sync partition directory")(e));
        }
        Ok(())
    }

    /// Syncs every appended batch and gives up the log's place in `cache`.
    ///
    /// # Errors
    ///
    /// As for [`commit`](Self::commit); the log is closed either way.
    pub async fn close(mut self, cache: &mut TailCache) -> Result<(), StorageError> {
        cache.release(self.slot);
        if self.active.is_none() && self.unborn.is_some() {
            // The roll that left the next segment unborn synced everything.
            return Ok(());
        }
        self.active_mut()?.sync().await
    }

    fn check_offset(&self, offset: Offset) -> Result<(), StorageError> {
        let start = self.start_offset();
        if offset < start || offset > self.committed {
            return Err(StorageError::OffsetOutOfRange {
                offset,
                start,
                end: self.committed,
            });
        }
        Ok(())
    }

    /// The index of the sealed segment holding `offset`, or `None` for the
    /// active segment.
    fn segment_of(&self, offset: Offset) -> Option<usize> {
        let after = self
            .sealed
            .partition_point(|segment| segment.header().base_offset <= offset);
        let index = after.checked_sub(1)?;
        (offset < self.sealed[index].next_offset()).then_some(index)
    }
}

/// Bytes of batches in a segment whose batches end at `end`.
fn batch_bytes(end: Position) -> u64 {
    u64::from(end.get().saturating_sub(DATA_START))
}

/// Opens the log of the segment at `base` in `dir` for direct reads.
async fn open_direct<S: Fs>(fs: &S, dir: &Path, base: Offset) -> Result<S::File, StorageError> {
    let path = dir.join(file_name(base, FileKind::Log));
    fs.open_direct(&path)
        .await
        .map_err(StorageError::io("open segment for direct reads"))
}

/// The offset after `last`, which a stored batch never makes the largest.
fn next_after(last: Offset) -> Offset {
    last.next()
        .unwrap_or_else(|| unreachable!("appends refuse the largest offset"))
}

fn missing(offset: Offset) -> StorageError {
    StorageError::corrupt(u64::from(DATA_START), Corruption::OffsetMissing { offset })
}

/// The newest segment of a log being opened.
#[expect(
    clippy::large_enum_variant,
    reason = "built once per open and moved straight into the log, which holds the segment inline anyway"
)]
enum Newest<F> {
    Active(ActiveSegment<F>),
    /// A full disk kept it from being created.
    Unborn {
        base: Offset,
        prev_link: Link,
    },
}

/// Creates a segment in `dir`. When the disk has no space for it, its files
/// are removed again, so creating it can be tried later, and the error is
/// [`StorageError::DiskFull`].
async fn create_segment<S: Fs>(
    fs: &S,
    dir: &Path,
    header: SegmentHeader,
    config: LogConfig,
) -> Result<ActiveSegment<S::File>, StorageError> {
    match ActiveSegment::create(fs, dir, header, config.segment).await {
        Err(StorageError::Io { source, .. }) if is_no_space(&source) => {
            // A crash before the removal is durable leaves a log file
            // without a synced header, which opening the partition removes
            // and creates again.
            segment::remove_files(fs, dir, header.base_offset).await?;
            Err(StorageError::DiskFull {
                full: DiskFull {
                    path: Arc::from(dir),
                    cause: FullCause::NoSpace,
                },
                discarded_from: None,
            })
        }
        other => other,
    }
}

/// The link a segment starting at `base` must follow, after the segments
/// whose tail is `prev`: the last link of the segment before, the genesis
/// link for the very first segment, or unknown for the oldest segment left
/// after older ones were deleted.
fn follows(
    partition: PartitionUid,
    base: Offset,
    prev: Option<(Offset, Link)>,
) -> Result<Option<Link>, StorageError> {
    match prev {
        Some((next, _)) if next != base => Err(StorageError::corrupt(
            0,
            Corruption::OffsetGap {
                expected: next,
                found: base,
            },
        )),
        Some((_, link)) => Ok(Some(link)),
        None => Ok((base == Offset::ZERO).then(|| Link::genesis(partition))),
    }
}

fn check_link(found: Link, expected: Option<Link>) -> Result<(), StorageError> {
    match expected {
        Some(expected) if found != expected => Err(StorageError::corrupt(
            0,
            Corruption::ChainBroken { expected, found },
        )),
        Some(_) | None => Ok(()),
    }
}

/// The segment files found in a partition's directory.
#[derive(Debug, Default)]
struct SegmentFiles {
    /// Base offsets of the log files, sorted.
    logs: Vec<Offset>,
    /// Base offsets of index files with no log file.
    orphans: Vec<Offset>,
}

impl SegmentFiles {
    async fn list<S: Fs>(fs: &S, dir: &Path) -> Result<Self, StorageError> {
        let names = fs
            .list(dir)
            .await
            .map_err(StorageError::io("list segments"))?;
        let mut logs = BTreeSet::new();
        let mut indexes = BTreeSet::new();
        for name in &names {
            // Files that are not segment files belong to someone else.
            let Some((base, kind)) = name.to_str().and_then(parse_file_name) else {
                continue;
            };
            match kind {
                FileKind::Log => logs.insert(base),
                FileKind::OffsetIndex | FileKind::TimeIndex => indexes.insert(base),
            };
        }
        let orphans = indexes.difference(&logs).copied().collect();
        Ok(Self {
            logs: logs.into_iter().collect(),
            orphans,
        })
    }

    /// Removes index files left without their log: by a crash while a
    /// segment was removed, they would stop a segment with that base from
    /// being created.
    async fn remove_orphans<S: Fs>(&self, fs: &S, dir: &Path) -> Result<(), StorageError> {
        for &base in &self.orphans {
            segment::remove_files(fs, dir, base).await?;
        }
        Ok(())
    }
}
