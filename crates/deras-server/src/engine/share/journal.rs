// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The journal of a partition's share groups (ADR 0018): a small log of its
//! own, of which each batch holds one record with the changes of a step.
//!
//! It holds little: a snapshot of every group starts each new segment, and
//! what is before the snapshot goes once the snapshot is on disk.

use std::path::Path;

use deras_core::share::journal::{Image, Images};
use deras_io::{Fs, Instant};
use deras_proto::batch::{
    self, Attributes, BatchEncoder, BatchInfo, Decoded, Limits, Link, Record,
};
use deras_proto::{Offset, PartitionUid, SubscriptionUid, Term};
use deras_storage::{
    IoBudget, LogConfig, PartitionLog, Retained, Retention, Roll, SegmentCache, StorageError,
    TailCache,
};

/// The directory of the journal in its partition's.
pub(super) const DIR: &str = "share";

/// Bytes of a segment of the journal, past which a snapshot starts the next.
const SEGMENT_BYTES: u32 = 8 << 20;

/// The most a segment allocates ahead, which every partition with
/// subscriptions takes on the disk.
const PREALLOCATE_BYTES: u32 = 1 << 20;

/// Where a journal is made before it is moved to its place.
const ASIDE: &str = "share.new";

/// Bytes read from the journal at a time when it is opened.
const READ_BYTES: usize = 1_048_576;

/// The shard's two caches, which every read goes through.
pub(super) type Caches<'a> = (&'a mut TailCache, &'a mut SegmentCache);

/// Why a journal cannot be used.
#[derive(Debug, thiserror::Error)]
pub(super) enum JournalFailure {
    /// The files cannot be read or written.
    #[error("its journal cannot be opened: {0}")]
    Storage(#[from] StorageError),
    /// Its records make no sense.
    #[error("its journal does not read at offset {at}: {what}")]
    Unreadable {
        /// The record.
        at: Offset,
        /// What is wrong.
        what: Box<str>,
    },
}

/// The journal of one partition.
pub(super) struct Journal<S: Fs> {
    log: PartitionLog<S>,
    /// Where the newest snapshot is, until the segments before it are gone.
    snapshot: Option<Offset>,
    /// Segments the log had rolled when the newest snapshot was written.
    rolls: u64,
    encoder: BatchEncoder,
    batch: Vec<u8>,
    /// Pays for removing segments, at most a few in a row.
    budget: IoBudget,
}

impl<S: Fs + Clone> Journal<S> {
    /// Opens the journal of the partition in `partition_dir`, or creates it,
    /// and reads the groups it has. It syncs as the partition's own log,
    /// which is configured as `like`, and takes no more room ahead.
    pub(super) async fn open(
        fs: &S,
        partition_dir: &Path,
        partition: PartitionUid,
        like: &LogConfig,
        wall_ms: i64,
        caches: Caches<'_>,
    ) -> Result<(Self, Images), JournalFailure> {
        let mut config = LogConfig::DEFAULT;
        config.fsync = like.fsync;
        // A snapshot can be larger than any batch of the partition.
        let (own, segment) = (config.segment, &mut config.segment);
        *segment = like.segment;
        segment.preallocate_bytes = segment.preallocate_bytes.min(PREALLOCATE_BYTES);
        segment.max_segment_bytes = own.max_segment_bytes;
        segment.limits = own.limits;
        let (tail, segments) = caches;
        let dir = partition_dir.join(DIR);
        let there = fs.list_dirs(partition_dir).await;
        let there = there.map_err(io("list the partition's directory"))?;
        let has = |dir| there.iter().any(|name| name == dir);
        if !has(DIR) {
            // It is made aside, so that one that is there was made to its
            // end: a journal that lacks something is damaged, and never new.
            let aside = partition_dir.join(ASIDE);
            if has(ASIDE) {
                empty(fs, &aside)
                    .await
                    .map_err(io("clear a journal that was not made"))?;
            } else {
                fs.create_dir(&aside)
                    .await
                    .map_err(io("create the journal's directory"))?;
            }
            PartitionLog::create(fs.clone(), &aside, partition, config, wall_ms, tail)
                .await?
                .close(tail)
                .await?;
            fs.rename(&aside, &dir)
                .await
                .map_err(io("move the journal to its place"))?;
            fs.sync_dir(partition_dir)
                .await
                .map_err(io("sync the partition's directory"))?;
        }
        let opened = PartitionLog::open(fs.clone(), &dir, partition, config, wall_ms, tail).await;
        let (mut log, _) = opened?;
        let mut roll = Roll::of(&config);
        roll.bytes = SEGMENT_BYTES.min(like.segment.max_segment_bytes);
        log.roll_at(roll);
        let mut journal = Self {
            rolls: log.stats().rolls,
            log,
            snapshot: None,
            encoder: BatchEncoder::new(),
            batch: Vec::new(),
            budget: IoBudget::DEFAULT,
        };
        let images = journal.replay((tail, segments)).await?;
        Ok((journal, images))
    }

    /// The groups as the journal has them.
    pub(super) async fn replay(
        &mut self,
        (tail, segments): Caches<'_>,
    ) -> Result<Images, JournalFailure> {
        self.snapshot = None;
        let mut images = Images::default();
        // What does not read is of no matter before a snapshot.
        let mut broken: Option<JournalFailure> = None;
        let mut data = Vec::new();
        let mut scratch = Vec::new();
        let mut from = self.log.start_offset();
        while from < self.log.committed_offset() {
            data.clear();
            let read = self.log.read(from, READ_BYTES, &mut data, tail, segments);
            match read.await {
                Ok(read) => from = read.next_offset,
                Err(StorageError::Damaged(damage)) => {
                    from = damage.resume;
                    broken.get_or_insert(StorageError::Damaged(damage).into());
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
            let mut rest = &data[..];
            while !rest.is_empty() {
                let (at, len) = match batch::decode(rest, self.log.partition(), &Limits::DEFAULT) {
                    Ok(Decoded::Batch(view, len)) => {
                        let at = view.base_offset();
                        match replay_batch(&view, &mut scratch, &mut images, broken.is_some()) {
                            Ok(Replayed::Snapshot) => {
                                broken = None;
                                self.snapshot = Some(at);
                            }
                            Ok(Replayed::Changes) => {}
                            Err(what) => {
                                broken.get_or_insert(JournalFailure::Unreadable { at, what });
                            }
                        }
                        (at, len)
                    }
                    Ok(Decoded::Incomplete { .. }) => (from, rest.len()),
                    Err(error) => {
                        let what = error.to_string().into();
                        broken.get_or_insert(JournalFailure::Unreadable { at: from, what });
                        (from, rest.len())
                    }
                };
                let _ = at;
                rest = &rest[len..];
            }
        }
        broken.map_or(Ok(images), Err)
    }

    /// Appends a record. It counts once a [`commit`](Self::commit) wrote it.
    /// Returns whether a snapshot has to follow it.
    pub(super) async fn append(
        &mut self,
        value: &[u8],
        wall_ms: i64,
        tail: &mut TailCache,
    ) -> Result<bool, StorageError> {
        self.write(value, wall_ms, tail).await?;
        Ok(self.log.stats().rolls != self.rolls)
    }

    /// Appends a snapshot of every group.
    pub(super) async fn append_snapshot(
        &mut self,
        value: &[u8],
        wall_ms: i64,
        tail: &mut TailCache,
    ) -> Result<(), StorageError> {
        debug_assert!(Images::is_snapshot(value), "a snapshot says so");
        self.snapshot = Some(self.write(value, wall_ms, tail).await?);
        self.rolls = self.log.stats().rolls;
        Ok(())
    }

    async fn write(
        &mut self,
        value: &[u8],
        wall_ms: i64,
        tail: &mut TailCache,
    ) -> Result<Offset, StorageError> {
        let info = BatchInfo {
            base_offset: Offset::ZERO,
            term: Term::ZERO,
            prev_link: Link::new(0),
            partition_uid: self.log.partition(),
            attributes: Attributes::default(),
            last_offset_delta: 0,
            base_timestamp: wall_ms,
            max_timestamp: wall_ms,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
        };
        let record = Record {
            attributes: 0,
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(value),
            headers: &[],
        };
        self.batch.clear();
        self.encoder
            .encode(&info, &[record], &mut self.batch)
            .map_err(|e| StorageError::Io {
                op: "encode the changes of a journal",
                source: std::io::Error::new(std::io::ErrorKind::InvalidData, e),
            })?;
        let term = Term::ZERO;
        let appended = self.log.append(&mut self.batch, term, wall_ms, tail);
        appended.await.map(|appended| appended.base_offset)
    }

    /// Whether a commit has something to do.
    pub(super) fn wants_commit(&self, now: Instant) -> bool {
        self.log.committed_offset() < self.log.next_offset()
            || self.sync_due().is_some_and(|at| at <= now)
    }

    /// When the journal has to be synced, under the `interval` policy.
    pub(super) fn sync_due(&self) -> Option<Instant> {
        if self.log.is_poisoned() {
            return None;
        }
        self.log.sync_due()
    }

    /// Writes what was appended, as the stream's fsync policy says.
    pub(super) async fn commit(&mut self, now: Instant) -> Result<(), StorageError> {
        self.log.commit(now).await.map(drop)
    }

    /// Removes a segment that a snapshot on disk makes needless, if there is
    /// one.
    pub(super) async fn tidy(&mut self, now: Instant, wall_ms: i64) -> Result<(), StorageError> {
        let Some(snapshot) = self.snapshot else {
            return Ok(());
        };
        if self.log.durable_offset() <= snapshot {
            return Ok(());
        }
        let retention = Retention::UNLIMITED.done_below(snapshot);
        let retained = self
            .log
            .retain(&retention, wall_ms, now, &mut self.budget)
            .await?;
        if retained == Retained::Done {
            self.snapshot = None;
        }
        Ok(())
    }

    /// Bytes of its batches.
    #[cfg(test)]
    pub(super) fn size_bytes(&self) -> u64 {
        self.log.size_bytes()
    }

    /// Segments it filled.
    #[cfg(test)]
    pub(super) const fn rolls(&self) -> u64 {
        self.log.stats().rolls
    }

    /// Syncs and closes it.
    pub(super) fn close(
        self,
        tail: &mut TailCache,
    ) -> impl Future<Output = Result<(), StorageError>> + use<S> {
        self.log.close(tail)
    }
}

fn io(op: &'static str) -> impl FnOnce(std::io::Error) -> StorageError {
    move |source| StorageError::Io { op, source }
}

/// Removes the files of a directory.
async fn empty<S: Fs>(fs: &S, dir: &Path) -> std::io::Result<()> {
    for name in fs.list(dir).await? {
        fs.remove(&dir.join(name)).await?;
    }
    Ok(())
}

enum Replayed {
    Snapshot,
    Changes,
}

/// Adds the records of a batch to `images`. While the ones before are
/// `broken`, only a snapshot counts.
fn replay_batch(
    view: &batch::BatchView<'_>,
    scratch: &mut Vec<u8>,
    images: &mut Images,
    broken: bool,
) -> Result<Replayed, Box<str>> {
    let mut found = Replayed::Changes;
    let wrong = |e: batch::BatchError| Box::from(e.to_string());
    for record in view.records(scratch, &Limits::DEFAULT).map_err(wrong)? {
        let value = record.map_err(wrong)?.value.unwrap_or_default();
        if Images::is_snapshot(value) {
            found = Replayed::Snapshot;
        } else if broken {
            continue;
        }
        images.replay(value).map_err(|e| Box::from(e.to_string()))?;
    }
    Ok(found)
}

/// Takes the image of `group` out of `images`, without what is past `end`,
/// which a power loss took from the log.
pub(super) fn image_of(images: &mut Images, group: SubscriptionUid, end: Offset) -> Option<Image> {
    let mut image = images.remove(group)?;
    image.cut(end.get());
    Some(image)
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU32;

    use deras_core::share::journal::Writer;
    use deras_io::mem::{MemFs, block_on};
    use deras_storage::{FsyncPolicy, SegmentCacheConfig};

    use super::*;

    const P: PartitionUid = PartitionUid::new(7);
    const NOW: Instant = Instant::from_nanos(0);

    struct World {
        journal: Journal<MemFs>,
        tail: TailCache,
        segments: SegmentCache,
    }

    impl World {
        fn new(fsync: FsyncPolicy) -> Self {
            let mut like = LogConfig::DEFAULT;
            like.fsync = fsync;
            like.segment.max_segment_bytes = 1 << 20;
            like.segment.preallocate_bytes = 64 << 10;
            let mut tail = TailCache::new(0);
            let mut segments = SegmentCache::new(SegmentCacheConfig::DEFAULT).unwrap();
            let caches = (&mut tail, &mut segments);
            let fs = MemFs::new();
            let opened = Journal::open(&fs, Path::new(""), P, &like, 5, caches);
            let (journal, _) = block_on(opened).unwrap();
            Self {
                journal,
                tail,
                segments,
            }
        }

        fn append(&mut self, value: &[u8]) {
            block_on(self.journal.append(value, 5, &mut self.tail)).unwrap();
            block_on(self.journal.commit(NOW)).unwrap();
        }
    }

    #[test]
    fn its_batches_have_no_producer() {
        let mut world = World::new(FsyncPolicy::PerBatch);
        world.append(b"changes");
        let (mut data, caches) = (Vec::new(), (&mut world.tail, &mut world.segments));
        let read = world
            .journal
            .log
            .read(Offset::ZERO, 1, &mut data, caches.0, caches.1);
        block_on(read).unwrap();
        let Ok(Decoded::Batch(view, _)) = batch::decode(&data, P, &Limits::DEFAULT) else {
            panic!("it reads");
        };
        let producer = (
            view.producer_id(),
            view.producer_epoch(),
            view.base_sequence(),
        );
        assert_eq!(producer, (-1, -1, -1));
        assert_eq!(view.max_timestamp(), 5);
    }

    #[test]
    fn it_syncs_as_the_log_of_the_partition() {
        let mut world = World::new(FsyncPolicy::Interval {
            interval_ms: NonZeroU32::new(10).unwrap(),
        });
        world.append(b"changes");
        let due = world.journal.sync_due().unwrap();
        assert!(!world.journal.wants_commit(NOW));
        assert!(world.journal.wants_commit(due));
        block_on(world.journal.commit(due)).unwrap();
        assert_eq!(world.journal.sync_due(), None);
        assert_eq!(world.journal.log.durable_offset(), Offset::new(1));
    }

    #[test]
    fn a_snapshot_makes_all_segments_before_it_needless() {
        let mut world = World::new(FsyncPolicy::PerBatch);
        let changes = vec![0; 600 << 10];
        for _ in 0..5 {
            world.append(&changes);
        }
        assert!(world.journal.log.segment_count() >= 4);
        let mut value = Vec::new();
        Writer::new(&mut value).snapshot();
        let journal = &mut world.journal;
        block_on(journal.append_snapshot(&value, 5, &mut world.tail)).unwrap();
        block_on(journal.commit(NOW)).unwrap();
        for _ in 0..10 {
            block_on(journal.tidy(NOW, 5)).unwrap();
        }
        assert_eq!(journal.log.segment_count(), 1);
        assert_eq!(journal.snapshot, None, "there is nothing more to do");
    }
}
