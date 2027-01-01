// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The partition log on in-memory files: group commit, rolling, reads, the
//! tail cache, the fsync policies, and recovery after a crash at any point.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::io;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{DirectBuf, File, Fs, Instant, OpenMode};
use deras_proto::batch::{self, Attributes, Link};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    AppendError, Corruption, FileKind, FsyncPolicy, IoBudget, LogConfig, PartitionLog,
    PendingAppends, Recovery, Retained, Retention, RetentionReason, SEAL_LEN, SEAL_MAGIC,
    STATE_FILE_NAMES, SealError, SegmentCache, SegmentCacheConfig, SegmentCacheStats, StorageError,
    TailCache, file_name,
};
use support::{PARTITION, partition_fs, produced, seal_trailer, segment_cache};

const DIR: &str = "p";
const T1: Term = Term::new(1);

/// Small segments, blocks and buffers, so a few batches roll and wrap.
fn small() -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.index_interval_bytes = 300;
    config.segment.block_bytes = 512;
    config.segment.write_buffer_bytes = 1024;
    config.segment.preallocate_bytes = 2048;
    config.segment.max_segment_bytes = 12 * 1024;
    config.segment.limits.max_batch_len = 4096;
    config
}

fn with_policy(policy: FsyncPolicy) -> LogConfig {
    let mut config = small();
    config.fsync = policy;
    config
}

fn interval(ms: u32) -> FsyncPolicy {
    FsyncPolicy::Interval {
        interval_ms: NonZeroU32::new(ms).unwrap(),
    }
}

fn at_ms(ms: u64) -> Instant {
    Instant::ZERO.saturating_add(Duration::from_millis(ms))
}

async fn create(fs: &MemFs, config: LogConfig, cache: &mut TailCache) -> PartitionLog<MemFs> {
    PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, cache)
        .await
        .unwrap()
}

async fn open(
    fs: &MemFs,
    config: LogConfig,
    cache: &mut TailCache,
) -> Result<(PartitionLog<MemFs>, Recovery), StorageError> {
    PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, cache).await
}

/// Reads every committed batch from `from`, one read after another.
async fn read_all(log: &mut PartitionLog<MemFs>, from: Offset, cache: &mut TailCache) -> Vec<u8> {
    let mut out = Vec::new();
    let mut next = from;
    let mut segments = segment_cache(8);
    for _ in 0..10_000 {
        let read = log
            .read(next, 1 << 20, &mut out, cache, &mut segments)
            .await
            .unwrap();
        if read.count == 0 {
            assert_eq!(next, log.committed_offset());
            return out;
        }
        next = read.next_offset;
    }
    panic!("reads never reached the committed offset");
}

fn log_path(base: u64, kind: FileKind) -> std::path::PathBuf {
    Path::new(DIR).join(file_name(Offset::new(base), kind))
}

#[test]
fn a_new_partition_needs_an_empty_directory_and_an_old_one_its_segments() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let err = open(&fs, small(), &mut cache).await.unwrap_err();
        assert!(
            matches!(&err, StorageError::Io { source, .. } if source.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
        let log = create(&fs, small(), &mut cache).await;
        assert_eq!(
            (
                log.start_offset(),
                log.next_offset(),
                log.committed_offset()
            ),
            (Offset::ZERO, Offset::ZERO, Offset::ZERO)
        );
        assert_eq!(log.segment_count(), 1);
        assert_eq!(log.partition(), PARTITION);
        assert_eq!(log.dir(), Path::new(DIR));
        assert_eq!(*log.config(), small());
        let err = PartitionLog::create(fs.clone(), DIR, PARTITION, small(), 0, &mut cache)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StorageError::Io { source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
            "{err}"
        );
        let mut bad = small();
        bad.segment_ms = 0;
        assert!(matches!(
            PartitionLog::create(fs.clone(), "q", PARTITION, bad, 0, &mut cache).await,
            Err(StorageError::Config(_))
        ));
        assert!(matches!(
            open(&fs, bad, &mut cache).await,
            Err(StorageError::Config(_))
        ));
        // Files that are not segments are left alone.
        fs.open(Path::new("p/raft.state"), OpenMode::Create)
            .await
            .unwrap();
        let (log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        assert_eq!(recovery.segments, 1);
        assert_eq!(log.next_offset(), Offset::ZERO);
        assert!(
            fs.list(Path::new(DIR))
                .await
                .unwrap()
                .iter()
                .any(|n| n == "raft.state")
        );
    });
}

#[test]
fn one_sync_commits_every_batch_appended_since_the_last() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    let mut segments = segment_cache(8);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let syncs = fs.stats().syncs;
        let mut batches = Vec::new();
        for i in 0..5 {
            let mut batch = produced(2, 40, 1000 + i, 1);
            let appended = log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            assert_eq!(
                appended.base_offset,
                Offset::new(2 * u64::try_from(i).unwrap())
            );
            batches.push(batch);
        }
        assert_eq!(log.next_offset(), Offset::new(10));
        // Nothing counts as written, and nothing can be read, before the commit.
        assert_eq!(log.committed_offset(), Offset::ZERO);
        let mut out = Vec::new();
        assert!(matches!(
            log.read(Offset::new(1), 100, &mut out, &mut cache, &mut segments).await,
            Err(StorageError::OffsetOutOfRange { offset, start, end })
                if offset == Offset::new(1) && start == Offset::ZERO && end == Offset::ZERO
        ));
        assert_eq!(fs.stats().syncs, syncs, "appends do not sync");
        assert_eq!(log.commit(Instant::ZERO).await.unwrap(), Offset::new(10));
        assert_eq!(fs.stats().syncs, syncs + 1, "one sync for five batches");
        assert_eq!(fs.syncs_of(&log_path(0, FileKind::Log)), 2);
        assert_eq!(log.durable_offset(), Offset::new(10));
        // A commit with nothing new does not sync again.
        assert_eq!(log.commit(Instant::ZERO).await.unwrap(), Offset::new(10));
        assert_eq!(fs.stats().syncs, syncs + 1);
        let stats = log.stats();
        assert_eq!((stats.appends, stats.commits, stats.fsyncs), (5, 2, 1));
        assert_eq!(
            stats.appended_bytes,
            batches.iter().map(|b| b.len() as u64).sum::<u64>()
        );
        assert_eq!(
            read_all(&mut log, Offset::ZERO, &mut cache).await,
            batches.concat()
        );
    });
}

#[test]
fn group_commit_answers_each_waiter_once_its_batch_is_on_disk() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let mut pending = PendingAppends::new(64);
        let mut answered = Vec::new();
        // Each round takes the producers that arrived during the last sync.
        for (round, arrivals) in [3, 1, 7, 2].into_iter().enumerate() {
            for producer in 0..arrivals {
                let mut batch = produced(1, 10, 0, 0);
                let appended = log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
                pending
                    .push(appended.last_offset, (round, producer))
                    .unwrap();
            }
            let committed = log.commit(Instant::ZERO).await.unwrap();
            while let Some(waiter) = pending.pop_committed(committed) {
                answered.push(waiter);
            }
            assert!(pending.is_empty());
        }
        assert_eq!(answered.len(), 13);
        assert_eq!(log.stats().fsyncs, 4, "one sync per round, not per batch");
    });
}

#[test]
fn reads_at_the_tail_come_from_memory_and_older_ones_from_disk() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let mut batches = Vec::new();
        for i in 0..20 {
            let mut batch = produced(1 + i % 3, 100, 0, 0);
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            batches.push(batch);
        }
        log.commit(Instant::ZERO).await.unwrap();
        let reads = fs.stats().reads;
        let all = read_all(&mut log, Offset::ZERO, &mut cache).await;
        assert_eq!(all, batches.concat());
        assert_eq!(
            fs.stats().reads,
            reads,
            "the tail is read with no file read"
        );
        assert!(cache.stats().hits > 0);

        // A new process starts with an empty cache: the same bytes come from disk.
        drop(log);
        let mut cold = TailCache::new(1 << 16);
        let mut segments = segment_cache(8);
        let (mut log, _) = open(&fs, small(), &mut cold).await.unwrap();
        let mut out = Vec::new();
        let read = log
            .read(Offset::ZERO, 1, &mut out, &mut cold, &mut segments)
            .await
            .unwrap();
        assert!(!read.cached);
        assert_eq!((read.count, read.next_offset), (1, Offset::new(1)));
        assert_eq!(out, batches[0]);
        assert!(fs.stats().reads > reads);
        assert_eq!(read_all(&mut log, Offset::ZERO, &mut cold).await, all);
        // The batch holding an offset comes back whole, from its start.
        out.clear();
        let read = log
            .read(Offset::new(2), 1, &mut out, &mut cold, &mut segments)
            .await
            .unwrap();
        assert_eq!((read.count, read.next_offset), (1, Offset::new(3)));
        assert_eq!(out, batches[1]);
        // Past the committed offset is out of range; at it, nothing is read.
        let end = log.committed_offset();
        let read = log
            .read(end, 1 << 20, &mut out, &mut cold, &mut segments)
            .await
            .unwrap();
        assert_eq!((read.count, read.bytes, read.next_offset), (0, 0, end));
        assert!(matches!(
            log.read(end.next().unwrap(), 1, &mut out, &mut cold, &mut segments)
                .await,
            Err(StorageError::OffsetOutOfRange { .. })
        ));
    });
}

/// Reading every batch beside other work brings the same bytes as waiting
/// for the file does, a block at a time, and the cache counts what was read.
#[test]
fn cold_reads_bring_what_reads_that_wait_do() {
    const BLOCK: usize = 4096;
    let fs = partition_fs();
    let mut tail = TailCache::new(0);
    block_on(async {
        let mut log = create(&fs, small(), &mut tail).await;
        for i in 0..100 {
            let mut batch = produced(1 + i % 3, 300, 0, 0);
            log.append(&mut batch, T1, 0, &mut tail).await.unwrap();
        }
        log.commit(Instant::ZERO).await.unwrap();
        assert!(log.segment_count() > 3);
        let all = read_all(&mut log, Offset::ZERO, &mut tail).await;

        let mut config = SegmentCacheConfig::DEFAULT;
        config.capacity_bytes = 160 * BLOCK;
        (config.block_bytes, config.read_bytes) = (BLOCK, BLOCK);
        config.read_ahead_bytes = 0;
        let mut segments = SegmentCache::new(config).unwrap();
        assert_eq!(segments.cold_reads(), 16, "a tenth is for new blocks");
        let mut other = SegmentCache::new(config).unwrap();
        let mut landing = DirectBuf::new(config.read_bytes);
        let before = fs.stats();
        let (mut out, mut next) = (Vec::new(), Offset::ZERO);
        let (mut cold, mut lacked) = (0, false);
        while next < log.committed_offset() {
            let read = log
                .read_or_cold(next, 1 << 20, &mut out, &mut tail, &mut segments)
                .await
                .unwrap();
            match read {
                Ok(read) => (next, lacked) = (read.next_offset, false),
                Err(lacking) => {
                    cold += 1;
                    assert!(!lacked || cold <= 3, "what is in memory is read first");
                    lacked = true;
                    // A read that is cut short brings nothing, nor does one
                    // for another cache, and both are made again.
                    if cold == 1 {
                        fs.faults().short_next_read(512);
                    }
                    let landed = lacking.run(landing).await;
                    let cache = if cold == 2 { &mut other } else { &mut segments };
                    cache.keep_cold(&landed);
                    landing = landed.into_landing();
                }
            }
        }
        assert_eq!(out, all);
        assert_eq!(other.stats(), SegmentCacheStats::default());
        let (stats, files) = (segments.stats(), fs.stats());
        assert_eq!(files.reads - before.reads, cold);
        assert_eq!(stats.reads, cold - 2);
        assert_eq!(stats.misses, cold - 2, "one block each");
        let first = BLOCK as u64;
        assert_eq!(
            stats.read_bytes,
            files.bytes_read - before.bytes_read - 512 - first
        );

        // A cache too small for reads beside each other waits for the file.
        config.read_bytes = 32 * BLOCK;
        let mut segments = SegmentCache::new(config).unwrap();
        assert_eq!(segments.cold_reads(), 0);
        let read = log
            .read_or_cold(Offset::ZERO, 1, &mut out, &mut tail, &mut segments)
            .await;
        assert_eq!(read.unwrap().unwrap().count, 1);
    });
}

/// A segment opens its file for direct I/O with its first append, or its
/// first read if it is an old one, and keeps the handle.
#[test]
fn each_segment_opens_for_direct_io_once() {
    let fs = partition_fs();
    let mut tail = TailCache::new(0);
    block_on(async {
        let mut log = create(&fs, small(), &mut tail).await;
        let batches = fill(&mut log, 60, &mut tail).await;
        let bases = segment_bases(&fs).await;
        assert!(bases.len() >= 3, "{bases:?}");
        let opened = bases.len() as u64;
        assert_eq!(fs.stats().direct_opens, opened, "by their appends");
        log.close(&mut tail).await.unwrap();
        let (mut log, _) = open(&fs, small(), &mut tail).await.unwrap();
        assert_eq!(fs.stats().direct_opens, opened, "nothing has needed one");
        let mut segments = segment_cache(8);
        let mut out = Vec::new();
        for _ in 0..2 {
            log.read(Offset::ZERO, 1, &mut out, &mut tail, &mut segments)
                .await
                .unwrap();
        }
        assert_eq!(fs.stats().direct_opens, opened + 1, "the oldest, once");
        let last = Offset::new(log.committed_offset().get() - 1);
        for _ in 0..2 {
            log.read(last, 1, &mut out, &mut tail, &mut segments)
                .await
                .unwrap();
        }
        assert_eq!(fs.stats().direct_opens, opened + 2, "the active, once");
        let all = read_all(&mut log, Offset::ZERO, &mut tail).await;
        assert_eq!(all, batches.concat());
        assert_eq!(fs.stats().direct_opens, 2 * opened, "every segment, once");
    });
}

#[test]
fn segments_roll_by_size_and_by_age_and_reads_cross_them() {
    let fs = partition_fs();
    let mut cache = TailCache::new(4096);
    block_on(async {
        let mut config = small();
        config.segment_ms = 1000;
        let mut log = create(&fs, config, &mut cache).await;
        let mut batches = Vec::new();
        let mut wall = 0;
        for i in 0..40_i64 {
            // Every tenth batch arrives after the age limit.
            if i % 10 == 9 {
                wall += 1000;
            }
            let mut batch = produced(2, 300, i, 0);
            log.append(&mut batch, T1, wall, &mut cache).await.unwrap();
            batches.push(batch);
            if i % 4 == 3 {
                log.commit(Instant::ZERO).await.unwrap();
            }
        }
        log.commit(Instant::ZERO).await.unwrap();
        let rolls = log.stats().rolls;
        assert!(rolls >= 4, "{rolls} rolls");
        assert_eq!(log.segment_count() as u64, rolls + 1);
        let logs = fs
            .list(Path::new(DIR))
            .await
            .unwrap()
            .into_iter()
            .filter(|n| n.to_string_lossy().ends_with(".log"))
            .count();
        assert_eq!(logs as u64, rolls + 1);
        // The cache holds only the newest few: the rest comes from disk.
        let reads = fs.stats().reads;
        assert_eq!(
            read_all(&mut log, Offset::ZERO, &mut cache).await,
            batches.concat()
        );
        assert!(fs.stats().reads > reads);

        // Every segment opens again, and the chain holds across them.
        drop(log);
        let (mut log, recovery) = open(&fs, config, &mut cache).await.unwrap();
        assert_eq!(recovery.segments as u64, rolls + 1);
        assert_eq!(log.committed_offset(), Offset::new(80));
        // Sealed segments open on first use, with the index files kept.
        assert_eq!(log.stats().sealed_opened, 0);
        assert_eq!(
            read_all(&mut log, Offset::ZERO, &mut cache).await,
            batches.concat()
        );
        assert_eq!(log.stats().sealed_opened, rolls);
        assert_eq!(log.stats().indexes_rebuilt, 0);
        // Appends go on in the newest segment, and a roll syncs once.
        let mut batch = produced(1, 10, 0, 0);
        let appended = log.append(&mut batch, T1, wall, &mut cache).await.unwrap();
        assert_eq!(appended.base_offset, Offset::new(80));
        log.commit(Instant::ZERO).await.unwrap();
        let mut batch = produced(1, 10, 0, 0);
        log.append(&mut batch, T1, wall + 1000, &mut cache)
            .await
            .unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        assert_eq!((log.stats().rolls, log.stats().fsyncs), (1, 3));
    });
}

#[test]
fn a_log_whose_oldest_segments_are_gone_starts_at_the_next_and_rebuilds_lost_indexes() {
    let fs = partition_fs();
    let mut cache = TailCache::new(4096);
    block_on(async {
        let config = small();
        let mut log = create(&fs, config, &mut cache).await;
        let mut batches = Vec::new();
        for i in 0..40_i64 {
            let mut batch = produced(2, 300, i, 0);
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            log.commit(Instant::ZERO).await.unwrap();
            batches.push(batch);
        }
        assert_eq!(log.start_offset(), Offset::ZERO);
        assert!(log.segment_count() >= 4, "{} segments", log.segment_count());
        drop(log);
        let mut bases: Vec<u64> = fs
            .list(Path::new(DIR))
            .await
            .unwrap()
            .iter()
            .filter_map(|n| n.to_string_lossy().strip_suffix(".log")?.parse().ok())
            .collect();
        bases.sort_unstable();
        // Retention dropped the oldest segment; two sealed ones lost their
        // offset indexes.
        for kind in [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex] {
            fs.remove(&log_path(bases[0], kind)).await.unwrap();
        }
        for &base in &bases[1..3] {
            fs.remove(&log_path(base, FileKind::OffsetIndex))
                .await
                .unwrap();
        }
        let (mut log, recovery) = open(&fs, config, &mut cache).await.unwrap();
        assert_eq!(recovery.segments, bases.len() - 1);
        let start = Offset::new(bases[1]);
        assert_eq!(log.start_offset(), start);
        let kept = usize::try_from(bases[1] / 2).unwrap();
        assert_eq!(
            read_all(&mut log, start, &mut cache).await,
            batches[kept..].concat()
        );
        assert_eq!(log.stats().indexes_rebuilt, 2);
    });
}

#[test]
fn a_batch_that_would_overflow_relative_offsets_rolls_the_segment() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut config = small();
        config.segment.max_segment_bytes = 64 * 1024;
        let mut log = create(&fs, config, &mut cache).await;
        let mut first = produced(1, 10, 0, 0);
        log.append(&mut first, T1, 0, &mut cache).await.unwrap();
        // A batch that claims u32::MAX more offsets than it has records:
        // the codec leaves that to the server, which only checks the range.
        let mut wide = produced(1, 10, 0, 0);
        wide[66..70].copy_from_slice(&i32::MAX.to_be_bytes());
        refresh_body_crc(&mut wide);
        let appended = log.append(&mut wide, T1, 0, &mut cache).await.unwrap();
        assert_eq!(appended.base_offset, Offset::new(1));
        assert_eq!(log.stats().rolls, 0, "a delta of i32::MAX still fits");
        let mut next = produced(1, 10, 0, 0);
        next[66..70].copy_from_slice(&i32::MAX.to_be_bytes());
        refresh_body_crc(&mut next);
        log.append(&mut next, T1, 0, &mut cache).await.unwrap();
        assert_eq!(
            log.stats().rolls,
            1,
            "past u32::MAX the batch needs a new segment"
        );
        log.commit(Instant::ZERO).await.unwrap();
        drop(log);
        let (log, recovery) = open(&fs, config, &mut cache).await.unwrap();
        assert_eq!(recovery.segments, 2);
        assert_eq!(
            log.next_offset(),
            Offset::new(2 + 2 * (i32::MAX as u64 + 1) - 1)
        );
    });
}

#[test]
fn refused_batches_change_nothing_and_do_not_poison() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let mut short = vec![0; 10];
        assert!(matches!(
            log.append(&mut short, T1, 0, &mut cache).await,
            Err(StorageError::Append(AppendError::NotOneBatch {
                len: 10,
                ..
            }))
        ));
        let mut other = produced(1, 10, 0, 0);
        // Another partition's batch fails its checks even once stamped.
        other[48..64].copy_from_slice(&PartitionUid::new(1).to_le_bytes());
        assert!(matches!(
            log.append(&mut other, T1, 0, &mut cache).await,
            Err(StorageError::Append(AppendError::Batch(_)))
        ));
        let mut ok = produced(1, 10, 0, 0);
        log.append(&mut ok, Term::new(5), 0, &mut cache)
            .await
            .unwrap();
        let mut stale = produced(1, 10, 0, 0);
        assert!(matches!(
            log.append(&mut stale, Term::new(4), 0, &mut cache).await,
            Err(StorageError::Append(AppendError::TermWentBack { .. }))
        ));
        assert!(!log.is_poisoned());
        assert_eq!(log.next_offset(), Offset::new(1));
        assert_eq!(log.commit(Instant::ZERO).await.unwrap(), Offset::new(1));
    });
}

#[test]
fn a_failed_sync_poisons_the_log_until_it_is_opened_again() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    let mut segments = segment_cache(8);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let mut acked = produced(1, 10, 0, 0);
        log.append(&mut acked, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        let mut lost = produced(1, 10, 0, 0);
        log.append(&mut lost, T1, 0, &mut cache).await.unwrap();
        fs.faults().fail_next_sync(io::ErrorKind::Other);
        assert!(matches!(
            log.commit(Instant::ZERO).await,
            Err(StorageError::Io { op: "sync log", .. })
        ));
        assert!(log.is_poisoned());
        assert_eq!(
            log.committed_offset(),
            Offset::new(1),
            "nothing more counts as written"
        );
        let mut out = Vec::new();
        for result in [
            log.commit(Instant::ZERO).await.map(|_| ()),
            log.append(&mut produced(1, 1, 0, 0), T1, 0, &mut cache)
                .await
                .map(|_| ()),
            // Even what was committed before, though it is in the cache.
            log.read(Offset::ZERO, 100, &mut out, &mut cache, &mut segments)
                .await
                .map(|_| ()),
            log.offset_for_time(0).await.map(|_| ()),
        ] {
            assert!(matches!(result, Err(StorageError::Poisoned)));
        }
        assert_eq!(out, [] as [u8; 0], "nothing was read");
        drop(log);
        fs.crash();
        let (mut log, _) = open(&fs, small(), &mut cache).await.unwrap();
        assert!(!log.is_poisoned());
        assert_eq!(read_all(&mut log, Offset::ZERO, &mut cache).await, acked);
    });
}

#[test]
fn interval_and_none_count_batches_as_written_before_they_are_synced() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, with_policy(interval(50)), &mut cache).await;
        let syncs = fs.stats().syncs;
        log.append(&mut produced(1, 10, 0, 0), T1, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.commit(at_ms(10)).await.unwrap(), Offset::new(1));
        assert_eq!(log.durable_offset(), Offset::ZERO);
        assert_eq!(log.sync_due(), Some(at_ms(60)));
        assert_eq!(fs.stats().syncs, syncs);
        log.append(&mut produced(1, 10, 0, 0), T1, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.commit(at_ms(59)).await.unwrap(), Offset::new(2));
        assert_eq!(
            log.sync_due(),
            Some(at_ms(60)),
            "the first unsynced batch sets the time"
        );
        assert_eq!(log.commit(at_ms(60)).await.unwrap(), Offset::new(2));
        assert_eq!(fs.stats().syncs, syncs + 1);
        assert_eq!(
            (log.durable_offset(), log.sync_due()),
            (Offset::new(2), None)
        );
        assert_eq!(log.commit(at_ms(500)).await.unwrap(), Offset::new(2));
        assert_eq!(fs.stats().syncs, syncs + 1, "nothing new to sync");

        let fs = partition_fs();
        let mut log = create(&fs, with_policy(FsyncPolicy::None), &mut cache).await;
        let syncs = fs.stats().syncs;
        for _ in 0..3 {
            log.append(&mut produced(1, 10, 0, 0), T1, 0, &mut cache)
                .await
                .unwrap();
            log.commit(at_ms(1_000_000)).await.unwrap();
        }
        assert_eq!(log.committed_offset(), Offset::new(3));
        assert_eq!(log.durable_offset(), Offset::ZERO);
        assert_eq!((fs.stats().syncs, log.sync_due()), (syncs, None));
        // A clean close syncs what the policy left unsynced.
        log.close(&mut cache).await.unwrap();
        fs.crash();
        let (log, _) = open(&fs, with_policy(FsyncPolicy::None), &mut cache)
            .await
            .unwrap();
        assert_eq!(log.committed_offset(), Offset::new(3));
    });
}

#[test]
fn time_lookups_find_the_first_record_late_enough() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        // Batches of four records, 10 ms apart, each batch 100 ms after the last.
        for i in 0..12 {
            log.append(&mut produced(4, 200, i * 100, 10), T1, 0, &mut cache)
                .await
                .unwrap();
        }
        // Rolls committed the older batches; the newest is not committed
        // and is never found.
        assert!(log.committed_offset() > Offset::ZERO);
        assert_eq!(log.offset_for_time(1101).await.unwrap(), None);
        log.commit(Instant::ZERO).await.unwrap();
        assert!(log.segment_count() > 1);
        for (ts, expected) in [
            (i64::MIN, Some(0)),
            (0, Some(0)),
            (1, Some(1)),
            (30, Some(3)),
            (31, Some(4)),
            (99, Some(4)),
            (520, Some(22)),
            (1130, Some(47)),
            (1131, None),
            (i64::MAX, None),
        ] {
            assert_eq!(
                log.offset_for_time(ts).await.unwrap(),
                expected.map(Offset::new),
                "time {ts}"
            );
        }
        let mut late = produced(4, 10, 5000, 10);
        log.append(&mut late, T1, 0, &mut cache).await.unwrap();
        assert_eq!(log.offset_for_time(5000).await.unwrap(), None);
        log.commit(Instant::ZERO).await.unwrap();
        assert_eq!(
            log.offset_for_time(5001).await.unwrap(),
            Some(Offset::new(49))
        );

        // Under log-append time every record has the batch's largest timestamp.
        let mut stamped = produced(3, 10, 7000, 10);
        let attributes = Attributes::default().get() | 0b1000;
        stamped[64..66].copy_from_slice(&attributes.to_be_bytes());
        refresh_body_crc(&mut stamped);
        log.append(&mut stamped, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        assert_eq!(
            log.offset_for_time(7015).await.unwrap(),
            Some(Offset::new(52))
        );
    });
}

/// Recomputes `body_crc` after a test changed the body.
fn refresh_body_crc(batch: &mut [u8]) {
    let crc = crc32c::crc32c(&batch[64..]);
    batch[16..20].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn recovery_cuts_a_torn_tail_and_keeps_every_committed_batch() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let mut committed = Vec::new();
        for _ in 0..3 {
            let mut batch = produced(1, 100, 0, 0);
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            committed.push(batch);
        }
        log.commit(Instant::ZERO).await.unwrap();
        // A batch appended but never committed: the crash tears its write,
        // leaving its first bytes after the committed ones.
        let mut torn = produced(1, 900, 0, 0);
        log.append(&mut torn, T1, 0, &mut cache).await.unwrap();
        drop(log);
        fs.crash();
        let end = 4096 + committed.iter().map(Vec::len).sum::<usize>();
        let file = fs
            .open(&log_path(0, FileKind::Log), OpenMode::Existing)
            .await
            .unwrap();
        file.write_at(torn[..300].to_vec(), end as u64)
            .await
            .0
            .unwrap();
        file.sync_data().await.unwrap();
        let syncs = fs.syncs_of(&log_path(0, FileKind::Log));
        let (mut log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        let recovered = recovery.active.unwrap();
        assert_eq!(recovered.end.get() as usize, end);
        assert!(recovered.cut_bytes > 0);
        assert!(recovered.torn.is_some(), "{recovered:?}");
        assert_eq!(
            read_all(&mut log, Offset::ZERO, &mut cache).await,
            committed.concat()
        );
        assert_eq!(
            fs.syncs_of(&log_path(0, FileKind::Log)),
            syncs + 1,
            "recovery syncs once"
        );
        assert_eq!(fs.stats().syncs, fs.stats().syncs);
    });
}

/// Appends a batch for each size, all in one commit.
async fn flush(
    log: &mut PartitionLog<MemFs>,
    sizes: &[usize],
    cache: &mut TailCache,
) -> Vec<(u64, Vec<u8>)> {
    let mut batches = Vec::new();
    for &size in sizes {
        let mut batch = produced(1, size, 0, 0);
        let at = log.append(&mut batch, T1, 0, cache).await.unwrap();
        batches.push((u64::from(at.position.get()), batch));
    }
    log.commit(Instant::ZERO).await.unwrap();
    batches
}

/// Flushes the batches of `flushes` one flush at a time, crashes, flips a
/// bit in each of the batches `damaged`, and opens the log again. Returns
/// the log, what recovery found, and the batches as they were.
async fn damaged_past_the_point(
    flushes: &[&[usize]],
    damaged: &[usize],
    cache: &mut TailCache,
) -> (PartitionLog<MemFs>, Recovery, Vec<(u64, Vec<u8>)>) {
    let fs = partition_fs();
    let mut log = create(&fs, small(), cache).await;
    let mut batches = Vec::new();
    for sizes in flushes {
        batches.extend(flush(&mut log, sizes, cache).await);
    }
    assert_eq!(
        log.recovery_offset(),
        Offset::ZERO,
        "no point past the start"
    );
    assert_eq!(log.segment_count(), 1);
    drop(log);
    fs.crash();
    for &i in damaged {
        let (at, batch) = &batches[i];
        let middle = at + batch.len() as u64 / 2;
        assert!(fs.faults().flip_bit(&log_path(0, FileKind::Log), middle, 3));
    }
    let (log, recovery) = open(&fs, small(), cache).await.unwrap();
    (log, recovery, batches)
}

/// A batch says in its header that all before it was synced, so a hole
/// before it is damage: nothing after the hole is cut, and the hole is
/// reported (ADR 0017).
#[test]
fn a_hole_before_a_later_flush_is_damage_and_not_the_end() {
    // Batches of several blocks, and a flush with more than one batch.
    let flushes: [&[usize]; 5] = [&[700], &[900], &[600, 800], &[1200], &[500, 400]];
    // The batches hit, and the range of offsets reported.
    let cases: [(&[usize], (u64, u64)); 7] = [
        (&[0], (0, 1)),
        (&[1], (1, 2)),
        // The first of a flush, the second, and both.
        (&[2], (2, 3)),
        (&[3], (3, 4)),
        (&[2, 3], (2, 4)),
        // No index says where the batch between two holes belongs: one range
        // holds it too.
        (&[1, 3], (1, 4)),
        (&[0, 1, 2, 3, 4], (0, 5)),
    ];
    let mut cache = TailCache::new(1 << 16);
    for (hit, range) in cases {
        block_on(async {
            let (mut log, recovery, batches) =
                damaged_past_the_point(&flushes, hit, &mut cache).await;
            let recovered = recovery.active.unwrap();
            assert_eq!(log.next_offset(), Offset::new(7), "{hit:?}: {recovered:?}");
            assert_eq!(recovered.torn, None, "{hit:?}");
            assert!(!recovered.index_rebuilt, "no point, so nothing to rebuild");
            let found: Vec<_> = log
                .damages()
                .iter()
                .map(|d| (d.first.get(), d.resume.get()))
                .collect();
            assert_eq!(found, [range], "{hit:?}");
            for (i, (_, batch)) in batches.iter().enumerate() {
                let mut out = Vec::new();
                let read = log
                    .read(
                        Offset::new(i as u64),
                        1,
                        &mut out,
                        &mut cache,
                        &mut segment_cache(4),
                    )
                    .await;
                if (range.0..range.1).contains(&(i as u64)) {
                    assert!(
                        matches!(read, Err(StorageError::Damaged(_))),
                        "{hit:?}: {i}"
                    );
                } else {
                    read.unwrap();
                    assert_eq!(&out, batch, "{hit:?}: {i}");
                }
            }
            // The log goes on after them.
            flush(&mut log, &[300], &mut cache).await;
            assert_eq!(log.committed_offset(), Offset::new(8));
        });
    }
}

/// What the last flush wrote has no later batch to speak for it: a hole in
/// it may be the write the crash tore, and the log ends there.
#[test]
fn a_hole_in_the_last_flush_is_a_torn_write() {
    let flushes: [&[usize]; 3] = [&[700], &[900], &[600, 800, 500]];
    let mut cache = TailCache::new(1 << 16);
    for (hit, kept) in [(2, 2), (3, 3), (4, 4)] {
        block_on(async {
            let (log, recovery, _) = damaged_past_the_point(&flushes, &[hit], &mut cache).await;
            let recovered = recovery.active.unwrap();
            assert_eq!(log.next_offset(), Offset::new(kept), "{hit}");
            assert!(recovered.torn.is_some(), "{hit}: {recovered:?}");
            assert_eq!(log.damages(), [], "{hit}");
        });
    }
}

fn says_synced_before(batch: &[u8]) -> bool {
    match batch::decode(batch, PARTITION, &batch::Limits::default()).unwrap() {
        batch::Decoded::Batch(view, _) => view.synced_before(),
        batch::Decoded::Incomplete { .. } => panic!("a whole batch"),
    }
}

/// The log says what it synced, whatever the producer's bytes say.
#[test]
fn only_the_first_batch_of_a_flush_vouches_for_those_before_it() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        for (sent, synced) in [(false, true), (true, false), (false, false)] {
            let mut batch = produced(1, 100, 0, 0);
            batch::set_synced_before(batch.first_chunk_mut().unwrap(), sent);
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            assert_eq!(says_synced_before(&batch), synced);
        }
        log.commit(Instant::ZERO).await.unwrap();
        let mut batch = produced(1, 100, 0, 0);
        log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
        assert!(says_synced_before(&batch));
    });
}

/// Appends `count` batches of two 300-byte records and commits them, which
/// rolls a `small` log every few batches. Returns the batches.
async fn fill(log: &mut PartitionLog<MemFs>, count: i64, cache: &mut TailCache) -> Vec<Vec<u8>> {
    let mut batches = Vec::new();
    for i in 0..count {
        let mut batch = produced(2, 300, i, 0);
        log.append(&mut batch, T1, 0, cache).await.unwrap();
        batches.push(batch);
    }
    log.commit(Instant::ZERO).await.unwrap();
    batches
}

/// The bases of the segments in the directory, oldest first.
async fn segment_bases(fs: &MemFs) -> Vec<u64> {
    let mut bases: Vec<u64> = fs
        .list(Path::new(DIR))
        .await
        .unwrap()
        .iter()
        .filter_map(|n| n.to_str()?.strip_suffix(".log")?.parse().ok())
        .collect();
    bases.sort_unstable();
    bases
}

async fn log_bytes(fs: &MemFs, base: u64) -> Vec<u8> {
    let file = fs
        .open(&log_path(base, FileKind::Log), OpenMode::Existing)
        .await
        .unwrap();
    let len = usize::try_from(file.size().await.unwrap()).unwrap();
    let (read, buf) = file.read_at(Vec::with_capacity(len), 0).await;
    assert_eq!(read.unwrap(), len);
    buf
}

/// Fills a `small` log over several segments and removes the newest, as if
/// the process stopped after sealing the one before it and before creating
/// the newest. Returns that sealed segment's base, the base the removed one
/// had, and the batches the log still holds.
async fn stop_after_sealing(fs: &MemFs, cache: &mut TailCache) -> (u64, u64, Vec<u8>) {
    let mut log = create(fs, small(), cache).await;
    let batches = fill(&mut log, 40, cache).await;
    drop(log);
    let bases = segment_bases(fs).await;
    assert!(bases.len() >= 3, "{bases:?}");
    let [.., sealed, newest] = bases[..] else {
        unreachable!()
    };
    for kind in [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex] {
        fs.remove(&log_path(newest, kind)).await.unwrap();
    }
    // The recovery point moved to the newest segment when it was created;
    // without it, the sealed segment is read from its start. A crash at
    // every step of a roll, with the point as it was, is in `crash.rs`.
    for name in STATE_FILE_NAMES {
        fs.remove(&Path::new(DIR).join(name)).await.unwrap();
    }
    // Every batch holds two records.
    let kept = batches[..usize::try_from(newest).unwrap() / 2].concat();
    (sealed, newest, kept)
}

#[test]
fn a_crash_between_sealing_and_the_next_segment_keeps_every_batch() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let (_, next, kept) = stop_after_sealing(&fs, &mut cache).await;
        let (mut log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        let recovered = recovery.active.unwrap();
        assert!(recovered.sealed, "{recovered:?}");
        assert_eq!(recovered.torn, None);
        assert!(recovered.cut_bytes >= SEAL_LEN as u64, "{recovered:?}");
        assert_eq!(log.next_offset(), Offset::new(next));
        assert_eq!(read_all(&mut log, Offset::ZERO, &mut cache).await, kept);
        // The segment is active again: it takes appends and seals once more.
        let more = fill(&mut log, 20, &mut cache).await;
        drop(log);
        let (mut log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        assert!(!recovery.active.unwrap().sealed);
        assert_eq!(
            read_all(&mut log, Offset::ZERO, &mut cache).await,
            [kept, more.concat()].concat()
        );
    });
}

#[test]
fn a_seal_trailer_that_disagrees_with_the_batches_is_a_torn_tail() {
    for (next_delta, link_delta) in [(1, 0), (0, 1)] {
        let fs = partition_fs();
        let mut cache = TailCache::new(1 << 16);
        block_on(async {
            let (sealed, next, kept) = stop_after_sealing(&fs, &mut cache).await;
            let log = log_bytes(&fs, sealed).await;
            let end = log.len() - SEAL_LEN;
            let link = u64::from_le_bytes(log[end + 32..end + 40].try_into().unwrap());
            let forged = seal_trailer(
                Offset::new(sealed),
                u32::try_from(end).unwrap(),
                Offset::new(next + next_delta),
                Link::new(link + link_delta),
            );
            let file = fs
                .open(&log_path(sealed, FileKind::Log), OpenMode::Existing)
                .await
                .unwrap();
            file.write_at(forged.to_vec(), end as u64).await.0.unwrap();
            file.sync_data().await.unwrap();
            drop(file);
            let (mut log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
            let recovered = recovery.active.unwrap();
            assert!(!recovered.sealed, "{recovered:?}");
            assert!(recovered.torn.is_some(), "{recovered:?}");
            assert_eq!(read_all(&mut log, Offset::ZERO, &mut cache).await, kept);
        });
    }
}

/// Preallocation leaves zeros past the batches, up to a full segment and its
/// trailer rounded up to a block. Only a misdirected write takes the log
/// past that; recovery reads no further than a segment either way, and cuts
/// the rest.
#[test]
fn recovery_takes_a_log_of_any_length() {
    let config = small();
    let block = u64::from(config.segment.block_bytes);
    let longest =
        (u64::from(config.segment.max_segment_bytes) + SEAL_LEN as u64).next_multiple_of(block);
    for len in [longest, longest + block, 64 * longest] {
        let fs = partition_fs();
        let mut cache = TailCache::new(1 << 16);
        block_on(async {
            let mut log = create(&fs, config, &mut cache).await;
            let batches = fill(&mut log, 3, &mut cache).await;
            drop(log);
            let file = fs
                .open(&log_path(0, FileKind::Log), OpenMode::Existing)
                .await
                .unwrap();
            file.set_len(len).await.unwrap();
            file.write_at(vec![0xff; 8], len - 8).await.0.unwrap();
            file.sync_data().await.unwrap();
            drop(file);
            let reads = fs.stats().reads;
            let (mut log, recovery) = open(&fs, config, &mut cache).await.unwrap();
            let recovered = recovery.active.unwrap();
            assert_eq!(
                u64::from(recovered.end.get()) + recovered.cut_bytes,
                len,
                "{len} bytes"
            );
            assert!(fs.stats().reads - reads < 16, "{len} bytes");
            assert_eq!(
                read_all(&mut log, Offset::ZERO, &mut cache).await,
                batches.concat()
            );
        });
    }
}

#[test]
fn a_log_with_only_its_header_is_recovered_not_created_again() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        drop(create(&fs, small(), &mut cache).await);
        assert_eq!(log_bytes(&fs, 0).await.len(), 4096);
        let (_, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        let recovered = recovery.active.unwrap();
        assert_eq!((recovered.end.get(), recovered.cut_bytes), (4096, 0));
    });
}

#[test]
fn a_segment_recovered_after_a_crash_seals_with_a_trailer() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let mut batches = fill(&mut log, 3, &mut cache).await;
        drop(log);
        fs.crash();
        let (mut log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        assert_eq!(recovery.segments, 1);
        assert!(!recovery.active.unwrap().sealed);
        // Enough appends after recovery to seal the recovered segment.
        batches.extend(fill(&mut log, 20, &mut cache).await);
        assert!(log.stats().rolls >= 1);
        drop(log);
        let log0 = log_bytes(&fs, 0).await;
        assert_eq!(log0[log0.len() - SEAL_LEN..][..4], SEAL_MAGIC);
        let (mut log, recovery) = open(&fs, small(), &mut cache).await.unwrap();
        assert!(recovery.segments >= 2);
        assert_eq!(
            read_all(&mut log, Offset::ZERO, &mut cache).await,
            batches.concat()
        );
        assert_eq!(log.stats().indexes_rebuilt, 0);
    });
}

#[test]
fn a_sealed_segment_cut_back_to_a_batch_boundary_is_reported_as_damage() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = create(&fs, small(), &mut cache).await;
        let batches = fill(&mut log, 40, &mut cache).await;
        let next = log.next_offset();
        drop(log);
        let bases = segment_bases(&fs).await;
        assert!(bases.len() >= 3);
        // The oldest segment loses its last batches, cut at a batch boundary.
        let cut = 4096 + batches[0].len() + batches[1].len();
        let file = fs
            .open(&log_path(0, FileKind::Log), OpenMode::Existing)
            .await
            .unwrap();
        file.set_len(cut as u64).await.unwrap();
        file.sync_data().await.unwrap();
        drop(file);
        // The log opens: the damage is not taken for the end of the log.
        let (mut log, _) = open(&fs, small(), &mut cache).await.unwrap();
        assert_eq!(log.next_offset(), next);
        let mut out = Vec::new();
        let err = log
            .read(
                Offset::new(0),
                1 << 20,
                &mut out,
                &mut cache,
                &mut segment_cache(64),
            )
            .await
            .unwrap_err();
        let StorageError::Damaged(damage) = err else {
            panic!("expected damage, got {err}");
        };
        let damage = *damage;
        assert_eq!(damage.first, Offset::new(0));
        assert_eq!(damage.resume, Offset::new(bases[1]));
        assert!(
            matches!(damage.corruption, Corruption::Seal(SealError::Missing)),
            "{damage}"
        );
        assert_eq!(damage.start.get() as usize, cut - SEAL_LEN);
        // Its timestamps cannot be read, so a lookup by time that it may
        // answer is refused too, not answered from a later segment.
        let err = log.offset_for_time(i64::MIN).await.unwrap_err();
        assert!(
            matches!(&err, StorageError::Damaged(d) if **d == damage),
            "{err}"
        );
        // Everything past the damaged segment is still served.
        let read = log
            .read(
                damage.resume,
                1 << 20,
                &mut out,
                &mut cache,
                &mut segment_cache(64),
            )
            .await
            .unwrap();
        assert!(read.count > 0);
        assert_eq!(log.damages(), vec![damage]);
        // Its timestamps cannot be read, so retention by time keeps it;
        // retention by size removes it.
        let mut budget = IoBudget::new(NonZeroU32::MAX, NonZeroU32::MAX);
        let by_time = Retention::new(NonZeroU64::new(1), None);
        let kept = log
            .retain(&by_time, i64::MAX, Instant::ZERO, &mut budget)
            .await
            .unwrap();
        assert_eq!(kept, Retained::Done);
        assert_eq!(log.start_offset(), Offset::ZERO);
        let by_size = Retention::new(None, NonZeroU64::new(1));
        let removed = log
            .retain(&by_size, 0, Instant::ZERO, &mut budget)
            .await
            .unwrap();
        let Retained::Removed(removed) = removed else {
            panic!("expected a removal, got {removed:?}");
        };
        assert_eq!(removed.reason, RetentionReason::Size);
        assert_eq!(removed.next_offset, damage.resume);
        assert_eq!(log.start_offset(), damage.resume);
        assert!(log.damages().is_empty(), "the damage went with the segment");
    });
}

mod model {
    use proptest::prelude::*;

    use super::*;

    #[derive(Clone, Debug)]
    enum Op {
        Append { records: usize, value_len: usize },
        Commit { ms: u64 },
        Read { at: u64, max_bytes: usize },
        Time { ms: i64 },
        Close,
        Crash,
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            6 => (1..5_usize, 0..800_usize)
                .prop_map(|(records, value_len)| Op::Append { records, value_len }),
            3 => (0..200_u64).prop_map(|ms| Op::Commit { ms }),
            4 => (0..400_u64, 1..3000_usize).prop_map(|(at, max_bytes)| Op::Read { at, max_bytes }),
            1 => (-10..200_i64).prop_map(|ms| Op::Time { ms }),
            1 => Just(Op::Close),
            1 => Just(Op::Crash),
        ]
    }

    fn policy() -> impl Strategy<Value = FsyncPolicy> {
        prop_oneof![
            Just(FsyncPolicy::PerBatch),
            (1..100_u32).prop_map(interval),
            Just(FsyncPolicy::None),
        ]
    }

    /// A batch the model holds: stamped bytes, offsets, first record time.
    struct Held {
        bytes: Vec<u8>,
        base: u64,
        last: u64,
        first_ms: i64,
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Every operation agrees with a model: reads return exactly the
        /// model's batches from the one holding the offset, never past the
        /// committed offset, through a segment cache of any size; a clean
        /// close keeps everything and a crash keeps a prefix with at least
        /// the batches on disk.
        #[test]
        fn the_log_agrees_with_a_model(
            fsync in policy(),
            blocks in 0..12_usize,
            ops in prop::collection::vec(op(), 1..80),
        ) {
            let config = with_policy(fsync);
            let fs = partition_fs();
            let mut cache = TailCache::new(3000);
            let mut segments = segment_cache(blocks);
            block_on(async {
                let mut log = create(&fs, config, &mut cache).await;
                let mut held: Vec<Held> = Vec::new();
                let mut ms = 0_i64;
                for op in ops {
                    match op {
                        Op::Append { records, value_len } => {
                            ms += 3;
                            let mut bytes = produced(records, value_len, ms, 1);
                            let appended = log.append(&mut bytes, T1, ms, &mut cache).await.unwrap();
                            let base = held.last().map_or(0, |h| h.last + 1);
                            assert_eq!(appended.base_offset, Offset::new(base));
                            let last = base + records as u64 - 1;
                            assert_eq!(appended.last_offset, Offset::new(last));
                            held.push(Held { bytes, base, last, first_ms: ms });
                        }
                        Op::Commit { ms: at } => {
                            let committed = log.commit(at_ms(at)).await.unwrap();
                            let next = held.last().map_or(0, |h| h.last + 1);
                            match fsync {
                                FsyncPolicy::PerBatch => {
                                    assert_eq!(committed, Offset::new(next));
                                    assert_eq!(log.durable_offset(), committed);
                                }
                                _ => assert_eq!(committed, Offset::new(next)),
                            }
                        }
                        Op::Read { at, max_bytes } => {
                            let committed = log.committed_offset().get();
                            let from = Offset::new(at);
                            let mut out = Vec::new();
                            let result = log.read(from, max_bytes, &mut out, &mut cache, &mut segments).await;
                            if at > committed {
                                assert!(matches!(result, Err(StorageError::OffsetOutOfRange { .. })));
                                continue;
                            }
                            let read = result.unwrap();
                            if at == committed {
                                assert_eq!(read.count, 0);
                                continue;
                            }
                            let first = held.iter().position(|h| h.base <= at && at <= h.last).unwrap();
                            let expected = &held[first..first + read.count];
                            assert!(read.count >= 1);
                            assert_eq!(out, expected.iter().flat_map(|h| h.bytes.iter().copied()).collect::<Vec<_>>());
                            let last = expected.last().unwrap();
                            assert!(last.last < committed, "never past the committed offset");
                            assert_eq!(read.next_offset, Offset::new(last.last + 1));
                            assert!(read.count == 1 || read.bytes <= max_bytes);
                        }
                        Op::Time { ms: ts } => {
                            let committed = log.committed_offset().get();
                            // Record i of a batch is at first_ms + i, and batches only get later.
                            let expected = held
                                .iter()
                                .filter(|h| h.base < committed)
                                .find(|h| h.first_ms + i64::try_from(h.last - h.base).unwrap() >= ts)
                                .map(|h| Offset::new(h.base + u64::try_from(ts - h.first_ms).unwrap_or(0)));
                            assert_eq!(log.offset_for_time(ts).await.unwrap(), expected, "time {ts}");
                        }
                        Op::Close => {
                            log.close(&mut cache).await.unwrap();
                            fs.crash();
                            let (reopened, _) = open(&fs, config, &mut cache).await.unwrap();
                            log = reopened;
                            let next = held.last().map_or(0, |h| h.last + 1);
                            assert_eq!(log.committed_offset(), Offset::new(next));
                        }
                        Op::Crash => {
                            let durable = log.durable_offset().get();
                            drop(log);
                            fs.crash();
                            let (reopened, _) = open(&fs, config, &mut cache).await.unwrap();
                            log = reopened;
                            let next = log.next_offset().get();
                            assert!(next >= durable, "batches on disk survive");
                            held.retain(|h| h.last < next);
                            assert_eq!(held.last().map_or(0, |h| h.last + 1), next, "a whole batch prefix");
                            assert_eq!(log.committed_offset(), Offset::new(next));
                        }
                    }
                }
            });
        }
    }
}

#[test]
fn a_roll_that_fails_leaves_the_log_poisoned() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let config = small();
        let mut log = create(&fs, config, &mut cache).await;
        log.append(&mut produced(1, 10, 0, 0), T1, 0, &mut cache)
            .await
            .unwrap();
        // Old enough to roll: the seal's flush of the first batch fails.
        let later = i64::try_from(config.segment_ms).unwrap();
        fs.faults().fail_next_write(io::ErrorKind::Other);
        let result = log
            .append(&mut produced(1, 10, later, 0), T1, later, &mut cache)
            .await;
        assert!(
            matches!(
                result,
                Err(StorageError::Io {
                    op: "write log",
                    ..
                })
            ),
            "{result:?}"
        );
        assert!(log.is_poisoned());
        assert!(matches!(
            log.commit(Instant::ZERO).await,
            Err(StorageError::Poisoned)
        ));
        assert!(matches!(
            log.close(&mut cache).await,
            Err(StorageError::Poisoned)
        ));
    });
}

/// A Raft state write that fails for any reason but a full disk fails the
/// close: only a full disk leaves the last recovery point standing.
#[test]
fn a_raft_state_write_that_fails_fails_the_close() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut config = with_policy(FsyncPolicy::PerBatch);
        config.checkpoint_bytes = 1;
        let mut log = create(&fs, config, &mut cache).await;
        log.append(&mut produced(1, 10, 0, 0), T1, 0, &mut cache)
            .await
            .unwrap();
        // The commit's point writes the batch and its index entries, so
        // the closing point's state copy is the next write.
        log.commit(Instant::ZERO).await.unwrap();
        assert_eq!(log.stats().checkpoints, 2);
        fs.faults().fail_next_write(io::ErrorKind::Other);
        let result = log.close(&mut cache).await;
        assert!(
            matches!(
                result,
                Err(StorageError::Io {
                    op: "write raft state",
                    ..
                })
            ),
            "{result:?}"
        );
    });
}

/// A batch whose header checks out but claims to run past the end of the
/// segment ends a read as damage, so the read records it instead of
/// stopping without a word.
#[test]
fn a_batch_that_claims_to_run_past_the_end_is_damage_mid_read() {
    let fs = partition_fs();
    let config = small();
    let mut cache = TailCache::new(1 << 20);
    let mut lens = Vec::new();
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        for wall in 0..3 {
            let mut batch = produced(2, 100, wall, 1);
            lens.push(batch.len());
            log.append(&mut batch, T1, wall, &mut cache).await.unwrap();
            log.commit(Instant::ZERO).await.unwrap();
        }
        log.close(&mut cache).await.unwrap();
        // The third batch's header now claims 1 KiB more, with its header
        // checksum made to match.
        let file = fs
            .open(
                &Path::new(DIR).join(file_name(Offset::ZERO, FileKind::Log)),
                OpenMode::Existing,
            )
            .await
            .unwrap();
        let third = 4096 + (lens[0] + lens[1]) as u64;
        let (result, mut header) = file.read_at(Vec::with_capacity(64), third).await;
        result.unwrap();
        assert_eq!(header.len(), 64);
        let claimed = u32::try_from(lens[2] + 1024).unwrap();
        header[8..12].copy_from_slice(&claimed.to_le_bytes());
        let crc = crc32c::crc32c(&header[..12]);
        let crc = crc32c::crc32c_append(crc, &[0; 4]);
        let crc = crc32c::crc32c_append(crc, &header[16..]);
        header[12..16].copy_from_slice(&crc.to_le_bytes());
        file.write_at(header, third).await.0.unwrap();
        file.sync_data().await.unwrap();

        let mut cache = TailCache::new(1 << 20);
        let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut out = Vec::new();
        let read = log
            .read(
                Offset::ZERO,
                1 << 20,
                &mut out,
                &mut cache,
                &mut segment_cache(64),
            )
            .await
            .unwrap();
        assert_eq!(read.count, 2);
        let damages = log.damages();
        assert_eq!(damages.len(), 1, "{damages:?}");
        assert_eq!(damages[0].first, Offset::new(4));
        assert!(matches!(
            damages[0].corruption,
            Corruption::Truncated { .. }
        ));
    });
}
