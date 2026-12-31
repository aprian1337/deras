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
use crate::error::{AppendError, Corruption, Damage, Position, StorageError};
use crate::header::{FileKind, SegmentHeader, file_name, parse_file_name};
use crate::index::DATA_START;
use crate::policy::{FsyncPolicy, LogConfig};
use crate::raft_state::{self, RaftState, StateFiles, StateLoad};
use crate::retention::{
    IoBudget, RemovedSegment, Retained, Retention, RetentionReason, Roll, SEGMENT_DELETE_OPS,
};
use crate::segment::{self, ActiveSegment, Recovered, ScrubPoint, SealedSegment, Synced};
use crate::segment_cache::{ColdRead, SegmentCache};
use crate::space::{DiskFull, FullCause};
use crate::state::Appended;
use crate::write_buffers::WriteBuffers;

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
    /// What the two Raft state files held: the newest valid copy, with the
    /// recovery point recovery started from, and why a copy was not used.
    pub raft_state: StateLoad,
    /// Segments the log holds now, the active one included.
    pub segments: usize,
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
    /// Recovery points written (ADR 0010).
    pub checkpoints: u64,
    /// Recovery points a full disk kept from being written: the last one
    /// written stands, so a restart reads more of the log.
    pub checkpoints_skipped: u64,
    /// Segments rolled.
    pub rolls: u64,
    /// Sealed segments retention deleted.
    pub removed_segments: u64,
    /// Bytes of batches in the segments retention deleted.
    pub removed_bytes: u64,
    /// Sealed segments opened: each opens on its first lookup, not when the
    /// log opens.
    pub sealed_opened: u64,
    /// Sealed segments whose index files could not be used and were
    /// rebuilt from the log when they opened.
    pub indexes_rebuilt: u64,
    /// Bytes of sealed segments the scrubber read and checked.
    pub scrubbed_bytes: u64,
    /// Passes of the scrubber over every sealed segment that finished.
    pub scrub_passes: u64,
}

/// What a call of [`PartitionLog::scrub`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Scrubbed {
    /// Bytes of batches read and checked, damaged ones included.
    pub bytes: u64,
    /// Damaged ranges found that were not known before.
    pub damages: usize,
    /// Whether the call finished a pass over every sealed segment; the
    /// next call starts the next pass from the oldest segment.
    pub pass_finished: bool,
}

/// Where the scrubber goes on: a sealed segment, named by its base offset,
/// and a point in it.
#[derive(Clone, Copy, Debug)]
struct ScrubAt {
    segment: Offset,
    point: Option<ScrubPoint>,
    /// The scrubber opened this segment, so it closes it when done.
    opened: bool,
}

/// A sealed segment of a log, opened on first use.
#[derive(Debug)]
enum Sealed<F> {
    /// Its header and seal trailer were checked when the log opened.
    Closed {
        base_offset: Offset,
        next_offset: Offset,
        /// Where its batches end, from the seal trailer.
        end: Position,
    },
    Open(SealedSegment<F>),
    /// It cannot be opened: all of its offsets are damaged.
    Lost(Damage),
}

impl<F: deras_io::File> Sealed<F> {
    const fn base_offset(&self) -> Offset {
        match self {
            Self::Closed { base_offset, .. } => *base_offset,
            Self::Open(segment) => segment.header().base_offset,
            Self::Lost(damage) => damage.segment,
        }
    }

    const fn next_offset(&self) -> Offset {
        match self {
            Self::Closed { next_offset, .. } => *next_offset,
            Self::Open(segment) => segment.next_offset(),
            Self::Lost(damage) => damage.resume,
        }
    }

    /// Where the segment's batches end. A lost segment's end is unknown, so
    /// it counts as holding no batch bytes.
    const fn end(&self) -> Position {
        match self {
            Self::Closed { end, .. } => *end,
            Self::Open(segment) => segment.end(),
            Self::Lost(_) => Position::new(DATA_START),
        }
    }
}

/// Damage that takes out a whole segment, found at `position`.
const fn lost(
    base_offset: Offset,
    next_offset: Offset,
    position: Position,
    corruption: Corruption,
) -> Damage {
    Damage {
        segment: base_offset,
        first: base_offset,
        resume: next_offset,
        start: position,
        end: position,
        corruption,
    }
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
    roll: Roll,
    sealed: Vec<Sealed<S::File>>,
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
    /// Batches below this offset are not there any more.
    cut: Offset,
    /// When the next sync is due under the `interval` policy.
    sync_due: Option<Instant>,
    /// The Raft state files, which carry the recovery point.
    state: StateFiles<S::File>,
    raft: RaftState,
    /// The segment and position of the last recovery point written.
    point: (Offset, u32),
    /// The offset after the batches of that point.
    point_offset: Offset,
    /// Set when writing the Raft state failed: what is on disk is unknown.
    state_failed: bool,
    slot: CacheSlot,
    write_buffers: WriteBuffers,
    stats: LogStats,
    /// The largest timestamp of the oldest sealed segment, `i64::MIN` if it
    /// holds no batch, once retention has read it. Only a deletion changes
    /// the oldest sealed segment, and it clears this.
    oldest_timestamp: Option<i64>,
    /// Where the scrubber goes on; `None` at the start of a pass.
    scrub_at: Option<ScrubAt>,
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
        let block = config.segment.block_bytes as usize;
        let (state, load) = StateFiles::open(&fs, &dir, partition, block).await?;
        let raft = load
            .record
            .map_or_else(RaftState::default, |record| record.state);
        let parts = Parts {
            sealed: Vec::new(),
            newest: Newest::Active(active),
            state,
            raft,
        };
        let mut log = Self::new(fs, dir, partition, config, parts, cache);
        log.checkpoint().await?;
        Ok(log)
    }

    /// Opens the log of a partition from the segments in `dir`, after a
    /// clean stop or a crash.
    ///
    /// Only each sealed segment's header and seal trailer are read, and they
    /// must chain: each starts at the offset after the one before and links
    /// to its last batch. A sealed segment opens with its indexes on first
    /// use; one whose header or trailer fails a check is recorded as damage
    /// over all its offsets. The newest segment is recovered (see
    /// [`ActiveSegment::recover`]): its batches are checked, a write the
    /// crash tore is cut off, and what is left is synced, so every batch the
    /// log holds counts as written. A newest segment whose creation the
    /// crash interrupted holds no batch and is created again, with `wall_ms`
    /// as its creation time.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] with [`io::ErrorKind::NotFound`] if `dir` holds
    /// no segment; [`StorageError::Corrupt`] if the newest segment fails a
    /// check that recovery cannot report as damage, the segments do not
    /// chain, or the log ends before the committed offset;
    /// [`StorageError::RaftState`] if the Raft state cannot be trusted; and
    /// otherwise as for [`create`](Self::create).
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
        let block = config.segment.block_bytes as usize;
        let (state, raft_state) = StateFiles::open(&fs, &dir, partition, block).await?;
        let point = raft_state.record.and_then(|record| record.point);
        if let Some(point) = point
            && point.base_offset > newest
        {
            // The point is written after its segment is created and synced
            // into the directory: that segment held synced batches.
            return Err(StorageError::corrupt(
                0,
                Corruption::SegmentMissing {
                    base_offset: point.base_offset,
                },
            ));
        }
        let (sealed, prev) = check_sealed(&fs, &dir, partition, older, newest, config).await?;
        let expected = follows(partition, newest, prev)?;
        let recovered = ActiveSegment::recover(
            &fs,
            &dir,
            partition,
            newest,
            expected,
            Synced {
                point,
                unpointed: config.checkpoint_bytes,
            },
            config.segment,
        )
        .await;
        // A point for the newest segment was written after its header was
        // synced, so that header cannot be missing.
        let pointed = point.is_some_and(|point| point.base_offset == newest);
        let (newest, recovered) = match recovered {
            Ok((active, recovered)) => (Newest::Active(active), Some(recovered)),
            Err(StorageError::Corrupt {
                position,
                corruption: corruption @ (Corruption::Header(_) | Corruption::FileSize { .. }),
            }) if position.get() == 0
                && !pointed
                && segment::is_unborn(&fs, &dir, newest).await? =>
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
        let recovery = Recovery {
            raft_state,
            segments: sealed.len() + usize::from(matches!(newest, Newest::Active(_))),
            active: recovered,
        };
        let raft = raft_state
            .record
            .map_or_else(RaftState::default, |record| record.state);
        let (next_offset, end) = match &newest {
            Newest::Active(active) => (active.next_offset(), active.end()),
            Newest::Unborn { base, .. } => (*base, Position::new(DATA_START)),
        };
        // The committed offset is never past a recovery point, which
        // recovery keeps whole: a log that ends before it lost batches a
        // quorum acknowledged, and is not served.
        if next_offset < raft.commit_index {
            return Err(StorageError::corrupt(
                u64::from(end.get()),
                Corruption::CommittedLost {
                    committed: raft.commit_index,
                    next_offset,
                },
            ));
        }
        let parts = Parts {
            sealed,
            newest,
            state,
            raft,
        };
        let mut log = Self::new(fs, dir, partition, config, parts, cache);
        // The next start reads only what is appended from here on.
        log.checkpoint().await?;
        Ok((log, recovery))
    }

    fn new(
        fs: S,
        dir: PathBuf,
        partition: PartitionUid,
        config: LogConfig,
        parts: Parts<S::File>,
        cache: &mut TailCache,
    ) -> Self {
        let Parts {
            sealed,
            newest,
            state,
            raft,
        } = parts;
        let (active, unborn, next_offset, end) = match newest {
            Newest::Active(mut active) => {
                active.share(cache.write_buffers());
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
        let newest_base = active
            .as_ref()
            .map_or(next_offset, |a| a.header().base_offset);
        Self {
            fs,
            dir,
            partition,
            config,
            roll: Roll::of(&config),
            sealed,
            committed_end: end,
            // No point is written for this segment yet.
            point: (newest_base, 0),
            point_offset: newest_base,
            active,
            unborn,
            next_offset,
            committed: next_offset,
            durable: next_offset,
            cut: Offset::ZERO,
            sync_due: None,
            state,
            raft,
            state_failed: false,
            slot: cache.register(),
            write_buffers: cache.write_buffers().clone(),
            stats: LogStats::default(),
            oldest_timestamp: None,
            scrub_at: None,
        }
    }

    /// Takes a recovery point: syncs the active segment and its indexes,
    /// and writes the point with the Raft state (ADR 0010).
    async fn checkpoint(&mut self) -> Result<(), StorageError> {
        self.checkpoint_as(false).await
    }

    /// Takes a recovery point, `closed` when nothing will follow it.
    async fn checkpoint_as(&mut self, closed: bool) -> Result<(), StorageError> {
        if self.state_failed {
            return Err(StorageError::Poisoned);
        }
        if self.active.is_none() && self.unborn.is_some() {
            // A full disk kept the newest segment from being created: it
            // holds no batch, and the last point still covers the log.
            return Ok(());
        }
        let Some(mut point) = self.active_mut()?.checkpoint().await? else {
            // A full disk kept index entries from being written, and a point
            // vouches for all of them: the last point stands.
            self.stats.checkpoints_skipped += 1;
            return Ok(());
        };
        point.closed = closed;
        // Only batches both synced at the point and committed count: a
        // replica's synced batches need not be committed yet.
        self.raft.commit_index = self
            .raft
            .commit_index
            .max(self.committed.min(point.next_offset));
        self.state_failed = true;
        let written = self
            .state
            .write(
                &self.fs,
                &self.dir,
                self.raft,
                Some(point),
                &self.write_buffers,
            )
            .await;
        match written {
            Ok(_) => {}
            // The write went to the copy that does not hold the newest
            // state, which stays whole, so the last point still holds: a
            // restart reads more, and the next point is tried at the next
            // commit. A failed sync still poisons the log (AGENTS.md,
            // rule 7).
            Err(StorageError::Io { op, source })
                if op == raft_state::WRITE_OP && is_no_space(&source) =>
            {
                self.state_failed = false;
                self.stats.checkpoints_skipped += 1;
                return Ok(());
            }
            Err(e) => return Err(e),
        }
        self.state_failed = false;
        self.point = (point.base_offset, point.end.get());
        self.point_offset = point.next_offset;
        self.stats.checkpoints += 1;
        Ok(())
    }

    /// Whether enough batches were synced since the last recovery point to
    /// take the next.
    fn checkpoint_due(&self) -> bool {
        self.active.as_ref().is_some_and(|active| {
            let (base, end) = self.point;
            base != active.header().base_offset
                || active.durable_end().get() - end >= self.config.checkpoint_bytes
        })
    }

    /// Raft's durable state, as last written with a recovery point.
    #[must_use]
    pub const fn raft_state(&self) -> RaftState {
        self.raft
    }

    /// The offset after the batches of the last recovery point written: a
    /// restart after a crash keeps at least these (ADR 0010).
    #[must_use]
    pub const fn recovery_offset(&self) -> Offset {
        self.point_offset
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

    /// The first offset the log has: the base offset of its oldest segment,
    /// or further on where it was [cut](Self::cut_to).
    #[must_use]
    pub fn start_offset(&self) -> Offset {
        self.first_offset().max(self.cut)
    }

    /// Hides everything below `offset`, up to the committed offset: from now
    /// on the log starts there, and retention deletes what is before it. The
    /// log does not write this down.
    pub fn cut_to(&mut self, offset: Offset) {
        self.cut = self.cut.max(offset.min(self.committed));
    }

    /// The base offset of the oldest segment.
    fn first_offset(&self) -> Offset {
        match (self.sealed.first(), &self.active) {
            (Some(oldest), _) => oldest.base_offset(),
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

    /// Whether appends bypass the kernel's page cache, so that no memory
    /// holds what was written but the caches with a limit. That needs a file
    /// system with direct I/O and blocks of 4 KiB, and starts with the first
    /// append to a segment.
    #[must_use]
    pub fn writes_directly(&self) -> bool {
        let active = self.active.as_ref();
        active.is_some_and(ActiveSegment::writes_directly)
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

    /// Reads and checks about `max_bytes` of the segments, going on where the
    /// last call stopped, oldest segment first; the active segment is checked
    /// up to its newest flushed batch, and the next call after it starts a
    /// new pass.
    ///
    /// Damage found is recorded as a read would record it: reads of the
    /// damaged range are refused with [`StorageError::Damaged`], and
    /// [`damages`](Self::damages) lists it. A caller paces the calls to
    /// keep the scrubber's reads to a small share of the disk; each call
    /// reads at most one batch more than `max_bytes`, besides the index
    /// files of a segment it opens. A call that meets damage also reads past
    /// it to where good batches resume, which can be the rest of the
    /// segment.
    ///
    /// A segment the scrubber opens is closed again when its scrub ends
    /// without damage, so a pass does not keep every index in memory.
    ///
    /// # Errors
    ///
    /// [`StorageError::Poisoned`] after a failed write or sync, and
    /// [`StorageError::Io`] if a read fails.
    pub async fn scrub(&mut self, max_bytes: u64) -> Result<Scrubbed, StorageError> {
        if self.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        let known = self.damages().len();
        let mut done = Scrubbed::default();
        while done.bytes < max_bytes {
            let at = self.scrub_at.unwrap_or(ScrubAt {
                segment: Offset::ZERO,
                point: None,
                opened: false,
            });
            // Retention may have removed the segment: go on at the next.
            let Some(index) = self
                .sealed
                .iter()
                .position(|sealed| sealed.base_offset() >= at.segment)
            else {
                // Then the active segment, up to its newest flushed batch.
                if self.active.is_none() {
                    // A log that is not poisoned and has no active segment
                    // has an unborn one: a full disk kept it from being
                    // created, so there is nothing past the sealed ones.
                    self.scrub_at = None;
                    self.stats.scrub_passes += 1;
                    done.pass_finished = true;
                    break;
                }
                let active = self.active_mut()?;
                let base = active.header().base_offset;
                let from = at
                    .point
                    .filter(|_| base == at.segment)
                    .unwrap_or_else(|| active.scrub_start());
                let (bytes, point) = active.scrub(from, max_bytes - done.bytes).await?;
                done.bytes += bytes;
                self.stats.scrubbed_bytes += bytes;
                if let Some(point) = point {
                    self.scrub_at = Some(ScrubAt {
                        segment: base,
                        point: Some(point),
                        opened: false,
                    });
                    continue;
                }
                self.scrub_at = None;
                self.stats.scrub_passes += 1;
                done.pass_finished = true;
                break;
            };
            let base = self.sealed[index].base_offset();
            let point = at.point.filter(|_| base == at.segment);
            let next = self.sealed[index].next_offset();
            // Opened by this call, or by an earlier call on the same scrub.
            let opened = matches!(self.sealed[index], Sealed::Closed { .. })
                || (point.is_some() && at.opened);
            let segment = match self.sealed_mut(index).await {
                Ok(segment) => segment,
                // Lost when it was opened, or before: nothing more to read.
                Err(StorageError::Damaged(_)) => {
                    self.scrub_at = Some(ScrubAt {
                        segment: next,
                        point: None,
                        opened: false,
                    });
                    continue;
                }
                Err(e) => return Err(e),
            };
            let from = point.unwrap_or_else(|| segment.scrub_start());
            let (bytes, point) = segment.scrub(from, max_bytes - done.bytes).await?;
            let clean = segment.damages().is_empty();
            let end = segment.end();
            done.bytes += bytes;
            self.stats.scrubbed_bytes += bytes;
            if point.is_none() && opened && clean {
                self.sealed[index] = Sealed::Closed {
                    base_offset: base,
                    next_offset: next,
                    end,
                };
            }
            self.scrub_at = Some(match point {
                Some(point) => ScrubAt {
                    segment: base,
                    point: Some(point),
                    opened,
                },
                None => ScrubAt {
                    segment: next,
                    point: None,
                    opened: false,
                },
            });
        }
        done.damages = self.damages().len() - known;
        Ok(done)
    }

    /// Whether a failed write or sync left the log unusable until it is
    /// opened again.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        self.state_failed
            || match &self.active {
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
    /// written and leaves the offsets as they were. Before the batch, the active segment is
    /// rolled if the batch would take it past `segment_bytes`, or `wall_ms`
    /// is `segment_ms` or more after the segment was created, or sooner if
    /// [`roll_at`](Self::roll_at) says so.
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
        let (config, roll_at) = (self.config, self.roll);
        // What the last commit synced is on disk before this batch is.
        let synced_before = self.durable == next_offset;
        if self.state_failed {
            return Err(StorageError::Poisoned);
        }
        if let Some(prev_link) = self.unborn {
            let header = SegmentHeader::new(self.partition, next_offset, prev_link, wall_ms);
            let mut next = create_segment(&self.fs, &self.dir, header, config).await?;
            next.share(&self.write_buffers);
            self.committed_end = next.end();
            self.active = Some(next);
            self.unborn = None;
            // The point moves to the new segment before any batch reaches it.
            self.checkpoint().await?;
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
        batch::set_synced_before(header, synced_before);
        batch::set_position(header, next_offset, term, active.last_link());
        let len = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        let created = active.header().created_at_ms;
        let empty = active.end().get() == DATA_START;
        let too_old = wall_ms
            .checked_sub(created)
            .and_then(|age| u64::try_from(age).ok())
            .is_some_and(|age| age >= roll_at.ms);
        let too_big = u64::from(active.end().get()) + len > u64::from(roll_at.bytes);
        if !empty && (too_old || too_big) {
            let rolled = self.roll(wall_ms).await;
            rolled.map_err(|e| self.discarded(e, Some(cache)))?;
        }
        let appended = self.append_to_active(batch).await;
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
                let appended = self.append_to_active(batch).await;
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

    /// Rolls segments at `roll` from the next append on, never later than the
    /// log's settings say.
    pub fn roll_at(&mut self, roll: Roll) {
        let most = Roll::of(&self.config);
        self.roll = Roll {
            bytes: roll.bytes.min(most.bytes),
            ms: roll.ms.min(most.ms),
        };
    }

    /// Appends `batch` to the active segment, whose first append opens the
    /// file that its writes go to past the page cache.
    async fn append_to_active(&mut self, batch: &[u8]) -> Result<Appended, StorageError> {
        let active = self.active.as_mut().ok_or(StorageError::Poisoned)?;
        if active.wants_direct() {
            let base = active.header().base_offset;
            // Without it, say with no file handle left, writes go through the
            // page cache, and the next append tries again.
            if let Ok(file) = open_direct(&self.fs, &self.dir, base).await {
                active.set_direct(file);
            }
        }
        active.append(batch).await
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
        self.sealed.push(Sealed::Open(sealed));
        self.durable = self.next_offset;
        self.committed = self.next_offset;
        self.sync_due = None;
        self.stats.rolls += 1;
        self.stats.fsyncs += 1;
        match create_segment(&self.fs, &self.dir, header, self.config).await {
            Ok(mut next) => {
                next.share(&self.write_buffers);
                self.committed_end = next.end();
                self.active = Some(next);
                // The point moves to the new segment before any batch
                // reaches it.
                self.checkpoint().await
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
        if self.state_failed {
            return Err(StorageError::Poisoned);
        }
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
        // After the committed offset moves, so the point records it.
        if synced && self.checkpoint_due() {
            self.checkpoint().await?;
        }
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
    /// offset or past the committed offset, [`StorageError::Damaged`] if
    /// `from` falls in a range that is damaged on disk, and
    /// [`StorageError::Io`] if a read fails.
    pub async fn read(
        &mut self,
        from: Offset,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut TailCache,
        segments: &mut SegmentCache,
    ) -> Result<LogRead, StorageError> {
        match self.read_cached(from, max_bytes, out, cache)? {
            Some(read) => Ok(read),
            None => self.read_files(from, max_bytes, out, segments).await,
        }
    }

    /// [`read`](Self::read), except that it does not wait for the file when
    /// `segments` lacks blocks the read needs. It appends nothing then, and
    /// returns what to read, so that one shard can have many such reads
    /// under way beside its other work. Once the blocks are in the cache
    /// ([`SegmentCache::keep_cold`]), the same read finds them there, unless
    /// others pushed them out.
    ///
    /// # Errors
    ///
    /// As for [`read`](Self::read).
    pub async fn read_or_cold(
        &mut self,
        from: Offset,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut TailCache,
        segments: &mut SegmentCache,
    ) -> Result<Result<LogRead, ColdRead<S::File>>, StorageError> {
        if let Some(read) = self.read_cached(from, max_bytes, out, cache)? {
            return Ok(Ok(read));
        }
        if segments.cold_reads() == 0 {
            return self
                .read_files(from, max_bytes, out, segments)
                .await
                .map(Ok);
        }
        let start = out.len();
        segments.only_memory(true);
        let read = self.read_files(from, max_bytes, out, segments).await;
        let lacking = segments.take_lacking();
        segments.only_memory(false);
        let file = self.direct_of(from);
        match (read, lacking.zip(file)) {
            // Nothing else is read from a file meanwhile, so this is why.
            (Err(StorageError::Io { .. }), Some((lacking, file))) => {
                out.truncate(start);
                Ok(Err(ColdRead { file, lacking }))
            }
            (read, _) => read.map(Ok),
        }
    }

    /// The handle for direct I/O of the segment that holds `offset`.
    fn direct_of(&self, offset: Offset) -> Option<Arc<S::File>> {
        match self.segment_of(offset) {
            Some(index) => match &self.sealed[index] {
                Sealed::Open(segment) => segment.direct(),
                Sealed::Lost(_) | Sealed::Closed { .. } => None,
            },
            None => self.active.as_ref()?.direct(),
        }
    }

    /// The checks every read makes, then the read from the tail cache:
    /// `None` when the batches at `from` must be read from the files.
    ///
    /// Kept out of [`read`](Self::read)'s file path so that a read served
    /// from the cache pays nothing for that path's state.
    fn read_cached(
        &self,
        from: Offset,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut TailCache,
    ) -> Result<Option<LogRead>, StorageError> {
        // After a failed sync the file's cached pages may no longer match
        // the disk, so nothing is served until the log is opened again.
        if self.is_poisoned() {
            return Err(StorageError::Poisoned);
        }
        self.check_offset(from)?;
        if from == self.committed {
            return Ok(Some(LogRead {
                count: 0,
                bytes: 0,
                next_offset: from,
                cached: false,
            }));
        }
        Ok(cache
            .read(self.slot, from, self.committed, max_bytes, out)
            .map(|read| LogRead {
                count: read.count,
                bytes: read.bytes,
                next_offset: next_after(read.last_offset),
                cached: true,
            }))
    }

    /// Reads the batches at `from` from the segment files.
    async fn read_files(
        &mut self,
        from: Offset,
        max_bytes: usize,
        out: &mut Vec<u8>,
        segments: &mut SegmentCache,
    ) -> Result<LogRead, StorageError> {
        let committed_end = self.committed_end;
        let read = if let Some(index) = self.segment_of(from) {
            if !matches!(self.sealed[index], Sealed::Open(_)) {
                self.sealed_mut(index).await?;
            }
            let segment = match &mut self.sealed[index] {
                Sealed::Open(segment) => segment,
                Sealed::Lost(damage) => return Err(StorageError::Damaged(Box::new(*damage))),
                Sealed::Closed { .. } => unreachable!("the segment was opened above"),
            };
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
    /// [`StorageError::Damaged`] if damage before the answer may hold it,
    /// since a damaged batch's timestamps cannot be read,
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
        for index in 0..self.sealed.len() {
            // A lost segment's timestamps are unknown, so it may hold the
            // answer: its damage is the answer instead of a later segment's.
            let segment = self.sealed_mut(index).await?;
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
            self.sealed_mut(index)
                .await?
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
        if self.sealed.is_empty() && self.active_is_due(retention, wall_ms) {
            // Nobody may write to the partition ever again to roll it.
            let rolled = self.roll(wall_ms).await;
            rolled.map_err(|e| self.discarded(e, None))?;
        }
        let Some(oldest) = self.sealed.first() else {
            return Ok(Retained::Done);
        };
        let base = oldest.base_offset();
        let next = oldest.next_offset();
        assert!(next <= committed, "a roll commits every sealed batch");
        let is_cut = next <= self.cut;
        if !is_cut && retention.held_from.is_some_and(|held| next > held) {
            return Ok(Retained::Done);
        }
        let bytes = batch_bytes(oldest.end());
        let lost = matches!(oldest, Sealed::Lost(_));
        let reason = if is_cut {
            RetentionReason::Cut
        } else if retention.done_below.is_some_and(|done| next <= done) {
            RetentionReason::Done
        } else if retention.over_size(total, bytes) {
            RetentionReason::Size
        } else if retention.ms.is_some() && !lost {
            // A lost segment's timestamps cannot be read: only retention by
            // size removes it.
            let max_timestamp = if let Some(max_timestamp) = self.oldest_timestamp {
                max_timestamp
            } else {
                // A segment with no batch keeps no record: it is as old as
                // can be.
                let oldest = self.sealed_mut(0).await?;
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
            self.first_offset(),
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

    /// Whether [`retain`](Self::retain) would remove something that the limits
    /// on size and time do not explain by themselves: a segment behind the
    /// [cut](Self::cut_to), or the only one, to which nobody writes any more.
    #[must_use]
    pub fn is_due(&self, retention: &Retention, wall_ms: i64) -> bool {
        self.sealed.first().map_or_else(
            || self.active_is_due(retention, wall_ms),
            |oldest| oldest.next_offset() <= self.cut,
        )
    }

    /// Whether the active segment, the only one, holds batches that are all
    /// committed and all past the time limit, or cut.
    fn active_is_due(&self, retention: &Retention, wall_ms: i64) -> bool {
        let Some(active) = self.active.as_ref() else {
            return false;
        };
        let has_batches = active.header().base_offset < self.next_offset;
        let is_settled = self.committed == self.next_offset;
        let is_held = || {
            retention
                .held_from
                .is_some_and(|held| held < self.next_offset)
        };
        let is_cut = self.cut >= self.next_offset;
        let is_old = || {
            retention.is_quiet
                && retention.expired(active.max_timestamp_ms(), wall_ms)
                && !is_held()
        };
        has_batches && is_settled && (is_cut || is_old())
    }

    /// Deletes the oldest sealed segment's files and syncs the directory.
    async fn remove_oldest(&mut self) -> Result<(), StorageError> {
        assert!(!self.sealed.is_empty(), "a sealed segment to remove");
        let base = self.sealed[0].base_offset();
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
            // failed sync is never retried (AGENTS.md, rule 7).
            if let Some(active) = self.active.as_mut() {
                active.poison();
            }
            return Err(StorageError::io("sync partition directory")(e));
        }
        Ok(())
    }

    /// Syncs every appended batch, takes a recovery point after them so the
    /// next start reads none of them again, and gives up the log's place in
    /// `cache`, which it does before it returns the rest as a future.
    ///
    /// # Errors
    ///
    /// As for [`commit`](Self::commit); the log is closed either way.
    pub fn close(
        self,
        cache: &mut TailCache,
    ) -> impl Future<Output = Result<(), StorageError>> + use<S> {
        cache.release(self.slot);
        self.finish()
    }

    async fn finish(mut self) -> Result<(), StorageError> {
        if self.active.is_none() && self.unborn.is_some() {
            // The roll that left the next segment unborn synced everything,
            // and no point can be taken until the next segment exists.
            return Ok(());
        }
        self.checkpoint_as(true).await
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

    /// The sealed segment at `index`, opened on its first use.
    ///
    /// # Errors
    ///
    /// [`StorageError::Damaged`] if the segment cannot be opened, and
    /// [`StorageError::Io`] if a file cannot be read.
    async fn sealed_mut(
        &mut self,
        index: usize,
    ) -> Result<&mut SealedSegment<S::File>, StorageError> {
        if let Sealed::Closed {
            base_offset,
            next_offset,
            ..
        } = self.sealed[index]
        {
            let opened = SealedSegment::open(
                &self.fs,
                &self.dir,
                self.partition,
                base_offset,
                self.config.segment,
            )
            .await;
            self.sealed[index] = match opened {
                Ok(segment) => {
                    self.stats.sealed_opened += 1;
                    self.stats.indexes_rebuilt += u64::from(segment.index_rebuilt());
                    Sealed::Open(segment)
                }
                Err(StorageError::Corrupt {
                    position,
                    corruption,
                }) => Sealed::Lost(lost(base_offset, next_offset, position, corruption)),
                Err(e) => return Err(e),
            };
        }
        match &mut self.sealed[index] {
            Sealed::Open(segment) => Ok(segment),
            Sealed::Lost(damage) => Err(StorageError::Damaged(Box::new(*damage))),
            Sealed::Closed { .. } => unreachable!("the segment was opened above"),
        }
    }

    /// The damaged ranges found so far, oldest first. Damage is found when
    /// a read, a lookup or a scrub reaches it, or when a segment that
    /// cannot be opened is first used.
    #[must_use]
    pub fn damages(&self) -> Vec<Damage> {
        let sealed = self.sealed.iter().flat_map(|segment| match segment {
            Sealed::Closed { .. } => &[][..],
            Sealed::Open(segment) => segment.damages(),
            Sealed::Lost(damage) => core::slice::from_ref(damage),
        });
        let active = self.active.iter().flat_map(ActiveSegment::damages);
        sealed.chain(active).copied().collect()
    }

    /// The index of the sealed segment holding `offset`, or `None` for the
    /// active segment.
    fn segment_of(&self, offset: Offset) -> Option<usize> {
        let after = self
            .sealed
            .partition_point(|segment| segment.base_offset() <= offset);
        let index = after.checked_sub(1)?;
        (offset < self.sealed[index].next_offset()).then_some(index)
    }
}

/// Bytes of batches in a segment whose batches end at `end`.
fn batch_bytes(end: Position) -> u64 {
    u64::from(end.get().saturating_sub(DATA_START))
}

/// Opens the log of the segment at `base` in `dir` for direct I/O.
async fn open_direct<S: Fs>(fs: &S, dir: &Path, base: Offset) -> Result<S::File, StorageError> {
    let path = dir.join(file_name(base, FileKind::Log));
    fs.open_direct(&path)
        .await
        .map_err(StorageError::io("open segment for direct I/O"))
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
            // and creates again. Once this log is opened again instead, it
            // goes on in the segment before, and the file must not come back.
            segment::remove_files(fs, dir, header.base_offset).await?;
            fs.sync_dir(dir)
                .await
                .map_err(StorageError::io("sync partition directory"))?;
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
    prev: Option<(Offset, Option<Link>)>,
) -> Result<Option<Link>, StorageError> {
    match prev {
        Some((next, _)) if next != base => Err(StorageError::corrupt(
            0,
            Corruption::OffsetGap {
                expected: next,
                found: base,
            },
        )),
        Some((_, link)) => Ok(link),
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

/// What a log is made of when it is created or opened.
struct Parts<F> {
    sealed: Vec<Sealed<F>>,
    newest: Newest<F>,
    state: StateFiles<F>,
    raft: RaftState,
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

/// Checks the header and seal trailer of each sealed segment, `older`,
/// oldest first, and that they chain; returns them closed, and the tail the
/// newest segment must follow. A start reads no batch of a sealed segment,
/// which opens on first use.
async fn check_sealed<S: Fs>(
    fs: &S,
    dir: &Path,
    partition: PartitionUid,
    older: &[Offset],
    newest: Offset,
    config: LogConfig,
) -> Result<(Vec<Sealed<S::File>>, Option<(Offset, Option<Link>)>), StorageError> {
    let mut sealed = Vec::with_capacity(older.len());
    // The tail of the segments checked so far: what the next must follow.
    let mut prev: Option<(Offset, Option<Link>)> = None;
    for (at, &base) in older.iter().enumerate() {
        let expected = follows(partition, base, prev)?;
        match SealedSegment::check(fs, dir, partition, base, config.segment).await {
            Ok((header, seal)) => {
                check_link(header.prev_link, expected)?;
                prev = Some((seal.next_offset, Some(seal.last_link)));
                sealed.push(Sealed::Closed {
                    base_offset: base,
                    next_offset: seal.next_offset,
                    end: seal.end,
                });
            }
            Err(StorageError::Corrupt {
                position,
                corruption,
            }) => {
                // Its offsets run up to the next segment's base, and no
                // link is known to check the next segment against.
                let next = older.get(at + 1).copied().unwrap_or(newest);
                sealed.push(Sealed::Lost(lost(base, next, position, corruption)));
                prev = Some((next, None));
            }
            Err(e) => return Err(e),
        }
    }
    Ok((sealed, prev))
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(0x0080);

    #[test]
    fn a_log_that_ends_before_the_committed_offset_is_not_served() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        let mut cache = TailCache::new(1 << 20);
        block_on(async {
            fs.create_dir(dir).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            let config = LogConfig::default();
            let log = PartitionLog::create(fs.clone(), dir, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
            log.close(&mut cache).await.unwrap();
            // Raft state that says offsets up to 5 were committed, though
            // the log holds none: no recovery point keeps the log whole.
            let block = config.segment.block_bytes as usize;
            let (mut files, _) = StateFiles::open(&fs, dir, PARTITION, block).await.unwrap();
            let state = RaftState::new(Term::new(1), None, Offset::new(5));
            files
                .write(&fs, dir, state, None, &WriteBuffers::default())
                .await
                .unwrap();
            let err = PartitionLog::open(fs.clone(), dir, PARTITION, config, 0, &mut cache)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    StorageError::Corrupt {
                        corruption: Corruption::CommittedLost {
                            committed,
                            next_offset: Offset::ZERO,
                        },
                        ..
                    } if committed == Offset::new(5)
                ),
                "{err}"
            );
        });
    }
}
