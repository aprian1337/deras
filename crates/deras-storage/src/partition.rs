// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition: its log and what it remembers of its idempotent producers
//! (ADR 0011).
//!
//! Every batch a producer sends goes through the producer check before the
//! log. A retry of a batch already written answers with the offsets it was
//! written at, and nothing is appended. The producer state is rebuilt when
//! the partition opens: from the newest snapshot the log still covers, then
//! from the batches after it. A snapshot is written each time the log rolls
//! a segment and when the partition closes, so a restart replays at most
//! one segment.

use core::fmt;
use std::io;
use std::path::{Path, PathBuf};

use deras_io::{Fs, Instant};
use deras_proto::batch::{self, BatchError, Decoded};
use deras_proto::{Offset, PartitionUid, Term};

use crate::cache::TailCache;
use crate::error::{AppendError, StorageError};
use crate::index::DATA_START;
use crate::log::{PartitionLog, Recovery};
use crate::policy::LogConfig;
use crate::producer::snapshot::{self, ProducerSnapshot};
use crate::producer::{
    ProducerConfig, ProducerConfigError, ProducerError, ProducerState, Verdict, WrittenBatch,
};
use crate::segment_cache::SegmentCache;
use crate::state::Appended;

/// Bytes read at a time while the producer state is rebuilt from the log.
const REPLAY_CHUNK: usize = 1 << 20;

/// What appending a batch to a partition did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Produced {
    /// The batch was appended. It counts as written after a
    /// [`commit`](PartitionLog::commit) of the log.
    Appended(Appended),
    /// The producer sent this batch before, and it was appended then, at
    /// these offsets; nothing was appended now.
    ///
    /// The first send may not be committed yet. Answer the producer only
    /// once the log's committed offset is past `last_offset`, as for the
    /// first send.
    Duplicate(WrittenBatch),
}

/// Why a batch was not appended to a partition.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PartitionError {
    /// The log refused the batch or failed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The producer check refused the batch.
    #[error(transparent)]
    Producer(#[from] ProducerError),
    /// The producer settings are out of range.
    #[error(transparent)]
    Config(#[from] ProducerConfigError),
}

impl From<BatchError> for PartitionError {
    fn from(error: BatchError) -> Self {
        Self::Storage(AppendError::Batch(error).into())
    }
}

/// The settings a partition runs with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PartitionConfig {
    /// Settings of the log.
    pub log: LogConfig,
    /// Bounds on the producer state.
    pub producers: ProducerConfig,
}

impl PartitionConfig {
    /// A partition with these log and producer settings.
    #[must_use]
    pub const fn new(log: LogConfig, producers: ProducerConfig) -> Self {
        Self { log, producers }
    }
}

/// What opening a partition found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PartitionRecovery {
    /// What opening the log found.
    pub log: Recovery,
    /// The offset of the snapshot the producer state started from, or
    /// `None` when it was rebuilt from the start of the log.
    pub snapshot: Option<Offset>,
    /// Snapshots removed because they could not be read, or no longer fit
    /// the log.
    pub snapshots_discarded: usize,
    /// Batches read back from the log to rebuild the producer state.
    pub batches_replayed: u64,
    /// Producers the partition remembers after opening.
    pub producers: usize,
}

/// Counts of a partition's snapshot work since it was opened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PartitionStats {
    /// Snapshots written.
    pub snapshots: u64,
    /// Snapshots that failed to write. The partition carries on: a
    /// snapshot only shortens the next open.
    pub snapshot_failures: u64,
}

/// One partition, on the files of `S`.
pub struct Partition<S: Fs + Clone> {
    fs: S,
    dir: PathBuf,
    log: PartitionLog<S>,
    producers: ProducerState,
    stats: PartitionStats,
}

impl<S: Fs + Clone> fmt::Debug for Partition<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Partition")
            .field("dir", &self.dir)
            .field("partition", &self.log.partition())
            .field("next_offset", &self.log.next_offset())
            .field("producers", &self.producers.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl<S: Fs + Clone> Partition<S> {
    /// Creates a new partition in `dir`, as [`PartitionLog::create`] does,
    /// remembering no producer. Snapshots a removed partition left in `dir`
    /// are removed.
    ///
    /// # Errors
    ///
    /// [`PartitionError::Config`] for unusable producer settings, and
    /// otherwise as for [`PartitionLog::create`].
    pub async fn create(
        fs: S,
        dir: impl Into<PathBuf>,
        partition: PartitionUid,
        config: PartitionConfig,
        wall_ms: i64,
        cache: &mut TailCache,
    ) -> Result<Self, PartitionError> {
        let producers = ProducerState::new(config.producers)?;
        let dir = dir.into();
        let log = PartitionLog::create(
            fs.clone(),
            dir.clone(),
            partition,
            config.log,
            wall_ms,
            cache,
        )
        .await?;
        let (offsets, _) = snapshot::list(&fs, &dir)
            .await
            .map_err(io_error("list snapshots"))?;
        for offset in offsets {
            snapshot::discard(&fs, &dir, offset)
                .await
                .map_err(io_error("remove snapshot"))?;
        }
        Ok(Self {
            fs,
            dir,
            log,
            producers,
            stats: PartitionStats::default(),
        })
    }

    /// Opens a partition from the files in `dir`, as
    /// [`PartitionLog::open`] does, and rebuilds its producer state: from
    /// the newest snapshot that can be read and that the log still covers,
    /// then from the batches after it. Without one, every batch of the log
    /// is read back, through `segments` for batches the tail cache lacks.
    /// Batches the disk damaged are passed over: a retry of one of them is
    /// not known as a retry any more. `now` starts the idle time of the
    /// producers replayed.
    ///
    /// # Errors
    ///
    /// [`PartitionError::Config`] for unusable producer settings, and
    /// otherwise as for [`PartitionLog::open`] and
    /// [`PartitionLog::read`].
    #[expect(
        clippy::too_many_arguments,
        reason = "the shard's two caches and its two clocks are separate inputs, as for the log"
    )]
    pub async fn open(
        fs: S,
        dir: impl Into<PathBuf>,
        partition: PartitionUid,
        config: PartitionConfig,
        wall_ms: i64,
        now: Instant,
        cache: &mut TailCache,
        segments: &mut SegmentCache,
    ) -> Result<(Self, PartitionRecovery), PartitionError> {
        let mut producers = ProducerState::new(config.producers)?;
        let dir = dir.into();
        let (mut log, recovery) = PartitionLog::open(
            fs.clone(),
            dir.clone(),
            partition,
            config.log,
            wall_ms,
            cache,
        )
        .await?;
        let (snapshot, discarded) = newest_snapshot(&fs, &log).await?;
        let mut from = log.start_offset();
        let mut used = None;
        if let Some(snapshot) = snapshot {
            for entry in &snapshot.entries {
                producers.restore(entry, now);
            }
            from = snapshot.offset;
            used = Some(snapshot.offset);
        }
        let mut replayed = replay(&mut log, &mut producers, from, now, cache, segments).await?;
        if replayed.is_none() {
            // The snapshot's offset is not where a batch starts: it does not
            // belong to this log. Rebuild from the log alone.
            producers = ProducerState::new(config.producers)?;
            used = None;
            let start = log.start_offset();
            replayed = replay(&mut log, &mut producers, start, now, cache, segments).await?;
        }
        let batches_replayed = replayed.unwrap_or_else(|| {
            unreachable!("the log's oldest segment starts with a batch at its base offset")
        });
        producers.finish_replay();
        producers.expire(now);
        let recovery = PartitionRecovery {
            log: recovery,
            snapshot: used,
            snapshots_discarded: discarded,
            batches_replayed,
            producers: producers.len(),
        };
        let partition = Self {
            fs,
            dir,
            log,
            producers,
            stats: PartitionStats::default(),
        };
        Ok((partition, recovery))
    }

    /// The partition's log.
    #[must_use]
    pub const fn log(&self) -> &PartitionLog<S> {
        &self.log
    }

    /// The partition's log, to commit and read. Batches go through
    /// [`append`](Self::append), never straight to the log, or the
    /// producer state no longer matches it.
    pub const fn log_mut(&mut self) -> &mut PartitionLog<S> {
        &mut self.log
    }

    /// What the partition remembers of its producers.
    #[must_use]
    pub const fn producers(&self) -> &ProducerState {
        &self.producers
    }

    /// Counts of the partition's snapshot work since it was opened.
    #[must_use]
    pub const fn stats(&self) -> PartitionStats {
        self.stats
    }

    /// Appends one batch a producer sent, as [`PartitionLog::append`] does,
    /// unless its producer sent it already or may not send it.
    ///
    /// A batch with no producer (ID, epoch and sequence all -1) is appended
    /// as it is. Otherwise the producer check decides: the next batch in
    /// sequence is appended; a retry of one of the producer's last batches
    /// answers with the offsets it was written at; anything else is
    /// refused. A batch that is answered or refused without being appended
    /// is still checked as the log would check it, so a damaged batch is
    /// never taken for a retry. `now` is the producer's time of activity.
    ///
    /// When the batch starts a new segment, a snapshot of the producer
    /// state is written first; failing to write it does not fail the
    /// append (see [`PartitionStats::snapshot_failures`]).
    ///
    /// # Errors
    ///
    /// [`PartitionError::Producer`] if the producer check refuses the
    /// batch, and otherwise as for [`PartitionLog::append`].
    pub async fn append(
        &mut self,
        batch: &mut [u8],
        term: Term,
        wall_ms: i64,
        now: Instant,
        cache: &mut TailCache,
    ) -> Result<Produced, PartitionError> {
        let Some(producer) = batch::producer_of(batch)? else {
            let appended = self.log.append(batch, term, wall_ms, cache).await?;
            if rolled(&appended) {
                let bytes = self.encode_snapshot(appended.base_offset, now);
                self.write_snapshot(appended.base_offset, bytes).await;
            }
            return Ok(Produced::Appended(appended));
        };
        let verdict = self.producers.check(&producer, now);
        match verdict {
            Ok(Verdict::Append) => {}
            Ok(Verdict::Duplicate(written)) => {
                self.check_batch(batch)?;
                return Ok(Produced::Duplicate(written));
            }
            Err(error) => {
                self.check_batch(batch)?;
                return Err(error.into());
            }
        }
        let appended = self.log.append(batch, term, wall_ms, cache).await?;
        // The state before this batch is what a snapshot at its offset holds.
        let snapshot = rolled(&appended).then(|| self.encode_snapshot(appended.base_offset, now));
        self.producers
            .record(&producer, appended.base_offset, appended.last_offset, now);
        if let Some(bytes) = snapshot {
            self.write_snapshot(appended.base_offset, bytes).await;
        }
        Ok(Produced::Appended(appended))
    }

    /// Whether [`append`](Self::append) would write `batch`, and not answer
    /// or refuse it because of what its producer sent before.
    #[must_use]
    pub fn is_new(&self, batch: &[u8], now: Instant) -> bool {
        batch::producer_of(batch).is_ok_and(|producer| {
            producer.is_none_or(|producer| {
                matches!(self.producers.verdict(&producer, now), Ok(Verdict::Append))
            })
        })
    }

    /// Forgets the producers idle for the expiry, and returns how many.
    pub fn expire(&mut self, now: Instant) -> usize {
        self.producers.expire(now)
    }

    /// Syncs every appended batch, as [`PartitionLog::close`] does, then
    /// writes a snapshot of the producer state, so the next open replays
    /// nothing.
    ///
    /// # Errors
    ///
    /// As for [`PartitionLog::close`], and [`StorageError::Io`] if the
    /// snapshot cannot be written; the partition is closed either way, and
    /// the next open rebuilds the state from the log.
    pub fn close(
        self,
        now: Instant,
        cache: &mut TailCache,
    ) -> impl Future<Output = Result<(), PartitionError>> + use<S> {
        let next = self.log.next_offset();
        let bytes = self.encode_snapshot(next, now);
        let Self { fs, dir, log, .. } = self;
        let closing = log.close(cache);
        async move {
            closing.await?;
            snapshot::write(&fs, &dir, next, bytes)
                .await
                .map_err(io_error("write snapshot"))?;
            Ok(())
        }
    }

    fn encode_snapshot(&self, offset: Offset, now: Instant) -> Vec<u8> {
        let entries: Vec<_> = self.producers.entries(now).collect();
        ProducerSnapshot::encode(self.log.partition(), offset, &entries)
    }

    async fn write_snapshot(&mut self, offset: Offset, bytes: Vec<u8>) {
        match snapshot::write(&self.fs, &self.dir, offset, bytes).await {
            Ok(()) => self.stats.snapshots += 1,
            Err(_) => self.stats.snapshot_failures += 1,
        }
    }

    /// Checks a batch that is not appended as the log would check its
    /// framing and checksums.
    fn check_batch(&self, batch: &[u8]) -> Result<(), PartitionError> {
        let limits = &self.log.config().segment.limits;
        match batch::decode(batch, self.log.partition(), limits)? {
            Decoded::Batch(_, len) if len == batch.len() => Ok(()),
            Decoded::Batch(_, len) | Decoded::Incomplete { needed: len } => {
                Err(StorageError::from(AppendError::NotOneBatch {
                    len: batch.len(),
                    batch_len: len,
                })
                .into())
            }
        }
    }
}

/// The newest snapshot of `log`'s partition that can be read and that the
/// log covers, and how many snapshots were removed on the way.
async fn newest_snapshot<S: Fs>(
    fs: &S,
    log: &PartitionLog<S>,
) -> Result<(Option<ProducerSnapshot>, usize), StorageError> {
    let dir = log.dir();
    let (offsets, _) = snapshot::list(fs, dir)
        .await
        .map_err(io_error("list snapshots"))?;
    let mut discarded = 0;
    for &offset in offsets.iter().rev() {
        let covered = (log.start_offset()..=log.next_offset()).contains(&offset);
        if covered
            && let Ok(snapshot) = snapshot::read(fs, dir, log.partition(), offset)
                .await
                .map_err(io_error("read snapshot"))?
        {
            return Ok((Some(snapshot), discarded));
        }
        snapshot::discard(fs, dir, offset)
            .await
            .map_err(io_error("remove snapshot"))?;
        discarded += 1;
    }
    Ok((None, discarded))
}

/// Whether `appended` is the first batch of a segment after the first: the
/// log just rolled, and every batch before it is on disk, so a snapshot at
/// its offset is never ahead of the log.
fn rolled(appended: &Appended) -> bool {
    appended.position.get() == DATA_START && appended.base_offset != Offset::ZERO
}

/// Records every batch of `log` from `from` on, and returns how many there
/// were, or `None` if `from` is not where a batch starts. Batches that the
/// disk damaged are passed over.
async fn replay<S: Fs>(
    log: &mut PartitionLog<S>,
    producers: &mut ProducerState,
    from: Offset,
    now: Instant,
    cache: &mut TailCache,
    segments: &mut SegmentCache,
) -> Result<Option<u64>, StorageError> {
    let partition = log.partition();
    let limits = log.config().segment.limits;
    let mut buf = Vec::with_capacity(REPLAY_CHUNK);
    let mut next = from;
    let mut count = 0_u64;
    // Whether the batch at `from` is still to come.
    let mut first = true;
    while next < log.committed_offset() {
        buf.clear();
        let read = match log
            .read(next, REPLAY_CHUNK, &mut buf, cache, segments)
            .await
        {
            Ok(read) => read,
            // Who wrote the damaged batches is not known any more. The
            // partition serves the others, so it opens without them.
            Err(StorageError::Damaged(damage)) => {
                assert!(damage.resume > next, "damage has an end");
                (next, first) = (damage.resume, false);
                continue;
            }
            Err(error) => return Err(error),
        };
        let mut rest = buf.as_slice();
        while !rest.is_empty() {
            let Decoded::Batch(view, len) = batch::decode(rest, partition, &limits)
                .map_err(|e| StorageError::from(AppendError::Batch(e)))?
            else {
                unreachable!("the log returns whole batches")
            };
            if first && view.base_offset() != from {
                return Ok(None);
            }
            first = false;
            let last = Offset::new(
                view.base_offset().get() + u64::from(view.last_offset_delta().unsigned_abs()),
            );
            // Batches reach the log through the producer check, which
            // refuses invalid producer fields; one that holds them anyway
            // was not written by an idempotent producer.
            if let Ok(Some(producer)) = batch::producer_of(&rest[..len]) {
                producers.replay(&producer, view.base_offset(), last, now);
            }
            count += 1;
            rest = &rest[len..];
        }
        assert!(read.next_offset > next, "every read of the log moves on");
        next = read.next_offset;
    }
    Ok(Some(count))
}

pub(crate) fn io_error(op: &'static str) -> impl FnOnce(io::Error) -> StorageError {
    move |source| StorageError::Io { op, source }
}

/// Where a partition keeps its producer snapshots.
#[must_use]
pub fn snapshot_dir(partition_dir: &Path) -> PathBuf {
    partition_dir.join(snapshot::SNAPSHOT_DIR)
}
