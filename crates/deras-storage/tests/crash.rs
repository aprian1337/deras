// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition log crashed at every point of a workload, with torn writes,
//! and recovered: every batch committed under `per-batch` is there, byte for
//! byte, and the log holds a prefix of the batches appended (issue #79).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use core::num::NonZeroU32;
use core::time::Duration;
use std::io;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, Instant, OpenMode, Rng, SeededRng};
use deras_proto::batch::Link;
use deras_proto::{Offset, Term};
use deras_storage::{
    Corruption, FileKind, FsyncPolicy, HeaderError, LogConfig, PartitionLog, SEGMENT_HEADER_LEN,
    STATE_FILE_NAMES, SegmentHeader, StorageError, TailCache, file_name,
};
use support::faulty::{Faulty, Op};
use support::{PARTITION, partition_fs, produced, segment_cache};

const DIR: &str = "p";

fn small(fsync: FsyncPolicy) -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.index_interval_bytes = 300;
    config.segment.block_bytes = 512;
    config.segment.write_buffer_bytes = 1024;
    config.segment.preallocate_bytes = 1024;
    config.segment.max_segment_bytes = 8 * 1024;
    config.segment.limits.max_batch_len = 3072;
    config.segment_ms = 2000;
    config.fsync = fsync;
    // Several recovery points per segment, so crashes land around them.
    config.checkpoint_bytes = 1500;
    config
}

/// [`small`] with blocks as large as direct writes need. Most of its commits
/// rewrite the block that the batches acknowledged before them end in.
fn direct(fsync: FsyncPolicy) -> LogConfig {
    let mut config = small(fsync);
    config.segment.block_bytes = 4096;
    config.segment.write_buffer_bytes = 4096;
    config.segment.preallocate_bytes = 4096;
    config.segment.max_segment_bytes = 16 * 1024;
    config
}

fn path(base: u64, kind: FileKind) -> std::path::PathBuf {
    Path::new(DIR).join(file_name(Offset::new(base), kind))
}

/// What a workload did before it stopped.
#[derive(Debug, Default)]
struct Run {
    /// Every batch passed to an append, stamped, in order. The log may hold
    /// any prefix of them that includes the committed ones.
    attempted: Vec<Vec<u8>>,
    /// Last offset of each attempted batch.
    lasts: Vec<Offset>,
    /// The committed offset the last successful commit returned.
    acked: Offset,
    /// Whether the workload ran to its end with no failure.
    completed: bool,
}

impl Run {
    /// Batches the producers were told are written.
    fn acked_batches(&self) -> usize {
        self.lasts
            .iter()
            .take_while(|&&last| last < self.acked)
            .count()
    }
}

/// Appends random batches, committing now and then and letting time pass so
/// segments roll by size and by age, until an operation fails.
async fn workload(fs: &MemFs, seed: u64, config: LogConfig) -> Run {
    let mut rng = SeededRng::new(seed);
    let mut run = Run::default();
    let mut cache = TailCache::new(4096);
    let Ok(mut log) = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await
    else {
        return run;
    };
    let mut wall = 0;
    let mut now = Instant::ZERO;
    let mut next = 0;
    for _ in 0..40 {
        let records = 1 + usize::try_from(rng.below(4)).unwrap();
        let value_len = usize::try_from(rng.below(600)).unwrap();
        let mut batch = produced(records, value_len, wall, 1);
        let appended = log.append(&mut batch, Term::new(1), wall, &mut cache).await;
        next += records as u64;
        run.attempted.push(batch);
        run.lasts.push(Offset::new(next - 1));
        match appended {
            Ok(appended) => assert_eq!(appended.last_offset, Offset::new(next - 1)),
            Err(StorageError::Io { .. } | StorageError::Poisoned) => return run,
            Err(e) => panic!("seed {seed}: {e}"),
        }
        if rng.chance(1, 3) {
            match log.commit(now).await {
                Ok(committed) => {
                    assert!(committed >= run.acked);
                    run.acked = committed;
                }
                Err(StorageError::Io { .. } | StorageError::Poisoned) => return run,
                Err(e) => panic!("seed {seed}: {e}"),
            }
        }
        wall += i64::try_from(rng.below(400)).unwrap();
        now = now.saturating_add(Duration::from_millis(rng.below(20)));
    }
    run.completed = true;
    run
}

/// Reads every committed batch of a log.
async fn read_all(log: &mut PartitionLog<MemFs>, cache: &mut TailCache) -> Vec<u8> {
    let mut out = Vec::new();
    let mut next = log.start_offset();
    let mut segments = segment_cache(8);
    for _ in 0..10_000 {
        let read = log
            .read(next, 1 << 20, &mut out, cache, &mut segments)
            .await
            .unwrap();
        if read.count == 0 {
            return out;
        }
        next = read.next_offset;
    }
    panic!("reads never reached the committed offset");
}

/// Opens the log after a crash and checks it against the run: a prefix of
/// the attempted batches, at least the acknowledged ones, byte for byte.
/// Returns the log and how many batches it holds.
async fn check_recovered(
    fs: &MemFs,
    config: LogConfig,
    run: &Run,
    context: &str,
) -> Option<(PartitionLog<MemFs>, usize)> {
    // Only `per-batch` acknowledges batches once they are on disk.
    let durable = config.fsync == FsyncPolicy::PerBatch;
    let mut cache = TailCache::new(1 << 16);
    let opened = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await;
    let mut log = match opened {
        Ok((log, _)) => log,
        Err(StorageError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
            assert!(
                !durable || run.acked == Offset::ZERO,
                "{context}: acknowledged batches vanished"
            );
            return None;
        }
        Err(e) => panic!("{context}: recovery failed: {e}"),
    };
    let bytes = read_all(&mut log, &mut cache).await;
    let mut end = 0;
    let mut held = None;
    for k in 0..=run.attempted.len() {
        if end == bytes.len() {
            held = Some(k);
            break;
        }
        let Some(batch) = run.attempted.get(k) else {
            break;
        };
        end += batch.len();
        if end > bytes.len() || bytes[end - batch.len()..end] != batch[..] {
            break;
        }
    }
    let held = held.unwrap_or_else(|| panic!("{context}: the log is not a prefix of the appends"));
    assert!(
        !durable || held >= run.acked_batches(),
        "{context}: {held} batches recovered, {} acknowledged",
        run.acked_batches()
    );
    let next = held
        .checked_sub(1)
        .map_or(Offset::ZERO, |k| run.lasts[k].next().unwrap());
    assert_eq!(log.next_offset(), next, "{context}");
    assert_eq!(
        log.committed_offset(),
        next,
        "{context}: all recovered batches are written"
    );
    Some((log, held))
}

/// Crashes the workload of `seed` after every number of file changes until
/// it completes, tearing unsynced writes as `torn` says, and checks each
/// recovery. Some recoveries crash too, and are recovered again.
fn crash_everywhere(seed: u64, config: LogConfig, torn: bool) {
    let fsync = config.fsync;
    let mut rng = SeededRng::new(seed ^ 0x5eed);
    for halt in 0..10_000 {
        let fs = partition_fs();
        fs.faults().halt_after(halt);
        let run = block_on(workload(&fs, seed, config));
        let context = format!("seed {seed}, {fsync}, halt after {halt}");
        let crash = |rng: &mut SeededRng| {
            if torn {
                fs.crash_with(512, || rng.chance(1, 2));
            } else {
                fs.crash();
            }
        };
        crash(&mut rng);
        if rng.chance(1, 4) {
            // The first recovery is cut short too.
            fs.faults().halt_after(rng.below(12));
            let mut cache = TailCache::new(1024);
            drop(block_on(PartitionLog::open(
                fs.clone(),
                DIR,
                PARTITION,
                config,
                0,
                &mut cache,
            )));
            crash(&mut rng);
        }
        let recovered = block_on(check_recovered(&fs, config, &run, &context));
        if let Some((mut log, held)) = recovered {
            // Appends go on after recovery, and survive the next crash.
            block_on(async {
                let mut cache = TailCache::new(1 << 16);
                let mut expected: Vec<u8> = run.attempted[..held].concat();
                for i in 0..3 {
                    let mut batch = produced(1, 50 + i * 200, 0, 0);
                    log.append(&mut batch, Term::new(2), 10_000, &mut cache)
                        .await
                        .unwrap();
                    expected.extend_from_slice(&batch);
                }
                if fsync == FsyncPolicy::PerBatch {
                    log.commit(Instant::ZERO).await.unwrap();
                } else {
                    log.close(&mut cache).await.unwrap();
                }
                fs.crash();
                let (mut log, _) =
                    PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                        .await
                        .unwrap();
                assert_eq!(read_all(&mut log, &mut cache).await, expected, "{context}");
            });
        }
        if run.completed {
            let writes = fs.stats().direct_writes;
            assert_eq!(writes > 0, config.segment.block_bytes == 4096);
            assert!(halt > 50, "the workload changes files many times");
            return;
        }
    }
    panic!("seed {seed}: the workload never completed");
}

#[test]
fn per_batch_keeps_every_acknowledged_batch_through_any_crash() {
    for seed in 0..6 {
        crash_everywhere(seed, small(FsyncPolicy::PerBatch), false);
        crash_everywhere(seed, small(FsyncPolicy::PerBatch), true);
        crash_everywhere(seed, direct(FsyncPolicy::PerBatch), true);
    }
}

/// A direct write rewrites the block the last acknowledged batch ends in. A
/// write that tears leaves that batch whole, wherever in the block it tears.
#[test]
fn acknowledged_bytes_survive_a_torn_rewrite_of_their_block() {
    let config = direct(FsyncPolicy::PerBatch);
    for (seed, tear) in (0..).zip([1, 7, 64, 512].repeat(8)) {
        let fs = partition_fs();
        let mut rng = SeededRng::new(seed);
        block_on(async {
            let mut cache = TailCache::new(4096);
            let create = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache);
            let mut log = create.await.unwrap();
            let mut first = produced(1, 300, 0, 1);
            let term = Term::new(1);
            log.append(&mut first, term, 0, &mut cache).await.unwrap();
            log.commit(Instant::ZERO).await.unwrap();
            assert!(log.writes_directly());
            let written = fs.stats().direct_writes;
            let mut second = produced(1, 900, 0, 1);
            log.append(&mut second, term, 0, &mut cache).await.unwrap();
            // The write is done, and the power goes before its sync.
            fs.faults().halt_after(1);
            log.commit(Instant::ZERO).await.unwrap_err();
            assert_eq!(fs.stats().direct_writes, written + 1);
            fs.crash_with(tear, || rng.chance(1, 2));

            let mut cache = TailCache::new(4096);
            let open = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache);
            let (mut log, _) = open.await.unwrap();
            let kept = read_all(&mut log, &mut cache).await;
            let both = [first.as_slice(), &second].concat();
            assert!(kept == first || kept == both, "seed {seed}, tear {tear}");
        });
    }
}

#[test]
fn other_policies_recover_a_prefix_of_the_appends() {
    let interval = FsyncPolicy::Interval {
        interval_ms: NonZeroU32::new(30).unwrap(),
    };
    for seed in 0..3 {
        crash_everywhere(seed, small(interval), true);
        crash_everywhere(seed, direct(interval), true);
        crash_everywhere(seed, small(FsyncPolicy::None), true);
    }
}

#[test]
fn a_segment_the_crash_left_half_created_is_created_again() {
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    // Crash a roll at each step until the next segment's log exists without
    // a durable header: a journaling file system may keep a new name though
    // nothing synced the directory.
    for halt in 0..100 {
        let fs = partition_fs();
        let (batches, next) = block_on(async {
            let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
            let mut batches = Vec::new();
            for _ in 0..3 {
                let mut batch = produced(1, 900, 0, 0);
                log.append(&mut batch, Term::new(1), 0, &mut cache)
                    .await
                    .unwrap();
                batches.push(batch);
            }
            log.commit(Instant::ZERO).await.unwrap();
            let next = log.next_offset();
            fs.faults().halt_after(halt);
            // Too old for the segment: the append rolls first.
            let rolled = log
                .append(&mut produced(1, 10, 0, 0), Term::new(1), 5000, &mut cache)
                .await;
            // The roll takes 17 changes, the last the directory sync.
            assert!(rolled.is_err() || halt > 16);
            (batches, next)
        });
        fs.crash_keeping_names();
        let header = block_on(async {
            let file = fs
                .open(&path(next.get(), FileKind::Log), OpenMode::Existing)
                .await
                .ok()?;
            let (_, bytes) = file.read_at(Vec::with_capacity(4), 0).await;
            Some(bytes)
        });
        if header.is_none_or(|bytes| bytes == b"DRSG") {
            continue;
        }
        block_on(async {
            let (mut log, recovery) =
                PartitionLog::open(fs.clone(), DIR, PARTITION, config, 77, &mut cache)
                    .await
                    .unwrap();
            assert_eq!(
                recovery.active, None,
                "the newest segment was created again"
            );
            assert_eq!(recovery.segments, 2);
            assert_eq!(log.next_offset(), next);
            assert_eq!(read_all(&mut log, &mut cache).await, batches.concat());
            let mut batch = produced(1, 10, 0, 0);
            let appended = log
                .append(&mut batch, Term::new(1), 80, &mut cache)
                .await
                .unwrap();
            assert_eq!(appended.base_offset, next);
            log.commit(Instant::ZERO).await.unwrap();

            // A header that does not check out over written batches is no
            // segment to create again. The start wrote a recovery point for
            // the segment after its header, so the header was damaged since:
            // it is written again, and the batches read back.
            let file = fs
                .open(&path(next.get(), FileKind::Log), OpenMode::Existing)
                .await
                .unwrap();
            file.write_at(vec![0xff; 8], 100).await.0.unwrap();
            drop(log);
            let (mut log, recovery) =
                PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                    .await
                    .unwrap();
            assert!(recovery.active.is_some_and(|active| active.header_rebuilt));
            let mut all = batches.concat();
            all.extend_from_slice(&batch);
            assert_eq!(read_all(&mut log, &mut cache).await, all);
        });
        return;
    }
    panic!("no crash left the next segment half created");
}

/// A roll creates the next segment's files; a crash right after the batch
/// that rolled was acknowledged must keep them, and so the batch, though a
/// file system drops names nobody synced.
#[test]
fn a_crash_after_a_roll_keeps_the_new_segment() {
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    let fs = partition_fs();
    let batches = block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut batches = Vec::new();
        for _ in 0..3 {
            let mut batch = produced(1, 900, 0, 0);
            log.append(&mut batch, Term::new(1), 0, &mut cache)
                .await
                .unwrap();
            batches.push(batch);
        }
        // Too old for the segment: the append rolls first.
        let mut batch = produced(1, 10, 0, 0);
        log.append(&mut batch, Term::new(1), 5000, &mut cache)
            .await
            .unwrap();
        batches.push(batch);
        log.commit(Instant::ZERO).await.unwrap();
        batches
    });
    fs.crash();
    block_on(async {
        let (mut log, recovery) =
            PartitionLog::open(fs.clone(), DIR, PARTITION, config, 77, &mut cache)
                .await
                .unwrap();
        assert_eq!(recovery.segments, 2, "the rolled segment survived");
        assert_eq!(read_all(&mut log, &mut cache).await, batches.concat());
    });
}

/// A newest log that is all zeros, of any length a segment may have, never
/// held a batch and is created again; one with a byte set past the header,
/// or longer than a full segment and its seal trailer rounded up to a
/// block, is corruption. Once a recovery point names the segment, its header
/// was synced before the point: the header is written again, and the batch
/// the point vouches for reads as damage, unless the log is too short to
/// hold it.
#[test]
fn an_unborn_log_of_any_length_is_created_again() {
    for pointed in [false, true] {
        unborn_logs(pointed);
    }
}

fn unborn_logs(pointed: bool) {
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    // 8 KiB of batches and the 64-byte trailer, rounded up to 512 bytes.
    let longest = 8704;
    for (len, set) in [
        (3584, None),
        (4096, None),
        (4608, None),
        (8192, None),
        (longest, None),
        (longest + 1, None),
        (8192, Some(8191)),
        (4608, Some(4096)),
    ] {
        let fs = partition_fs();
        let next = block_on(async {
            let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
            log.append(&mut produced(2, 100, 0, 0), Term::new(1), 0, &mut cache)
                .await
                .unwrap();
            // Too old for the segment: the append rolls first.
            log.append(&mut produced(1, 10, 0, 0), Term::new(1), 5000, &mut cache)
                .await
                .unwrap();
            log.close(&mut cache).await.unwrap();
            let file = fs
                .open(&path(2, FileKind::Log), OpenMode::Existing)
                .await
                .unwrap();
            file.set_len(0).await.unwrap();
            file.set_len(len).await.unwrap();
            if let Some(at) = set {
                file.write_at(vec![1], at).await.0.unwrap();
            }
            file.sync_data().await.unwrap();
            if !pointed {
                // As after a crash before any point named the segment.
                for name in STATE_FILE_NAMES {
                    fs.remove(&Path::new(DIR).join(name)).await.unwrap();
                }
            }
            Offset::new(2)
        });
        let opened = block_on(PartitionLog::open(
            fs.clone(),
            DIR,
            PARTITION,
            config,
            9,
            &mut cache,
        ));
        if pointed && len > 4096 {
            let (mut log, recovery) = opened.unwrap();
            assert!(
                recovery.active.is_some_and(|active| active.header_rebuilt),
                "length {len}"
            );
            assert_eq!(log.next_offset(), Offset::new(3), "length {len}");
            let mut out = Vec::new();
            let err =
                block_on(log.read(next, 1 << 20, &mut out, &mut cache, &mut segment_cache(64)))
                    .unwrap_err();
            assert!(
                matches!(&err, StorageError::Damaged(damage) if damage.first == next),
                "length {len}: {err}"
            );
        } else if !pointed && set.is_none() && len <= longest {
            let (log, recovery) = opened.unwrap();
            assert_eq!(recovery.active, None, "length {len}");
            assert_eq!(log.next_offset(), next, "length {len}");
        } else {
            assert!(
                matches!(opened, Err(StorageError::Corrupt { .. })),
                "a byte at {set:?} of {len}: {opened:?}"
            );
        }
    }
}

#[test]
fn index_files_without_a_log_are_removed() {
    let fs = partition_fs();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        drop(
            PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap(),
        );
        for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
            fs.open(&path(9, kind), OpenMode::CreateNew).await.unwrap();
        }
        PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let names = fs.list(Path::new(DIR)).await.unwrap();
        assert_eq!(names.len(), 5, "{names:?}");
        assert!(names.iter().all(|n| {
            let n = n.to_string_lossy();
            n.starts_with("0000") || n.starts_with("raft.state.")
        }));
        assert!(!names.iter().any(|n| n.to_string_lossy().contains("09.")));
    });
}

/// A log of at least three segments under `config`, and its next offset.
fn chained(config: LogConfig) -> (MemFs, Offset) {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    let next = block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        for _ in 0..12 {
            log.append(&mut produced(1, 900, 0, 0), Term::new(1), 0, &mut cache)
                .await
                .unwrap();
        }
        log.commit(Instant::ZERO).await.unwrap();
        assert!(log.segment_count() >= 2);
        log.next_offset()
    });
    (fs, next)
}

/// The base offsets of the segments on disk.
fn log_bases(fs: &MemFs) -> Vec<u64> {
    block_on(fs.list(Path::new(DIR)))
        .unwrap()
        .iter()
        .filter_map(|n| {
            let n = n.to_string_lossy();
            n.strip_suffix(".log").map(|b| b.parse().unwrap())
        })
        .collect()
}

#[test]
fn segments_that_do_not_chain_are_refused() {
    let config = small(FsyncPolicy::PerBatch);
    // Two segments of one partition, then each kind of break between them.
    let build = || chained(config);
    let open = |fs: &MemFs| {
        let mut cache = TailCache::new(1024);
        block_on(PartitionLog::open(
            fs.clone(),
            DIR,
            PARTITION,
            config,
            0,
            &mut cache,
        ))
        .map(|_| ())
    };
    let logs = log_bases;
    // A missing middle segment leaves a gap in the offsets.
    let (fs, _) = build();
    let bases = logs(&fs);
    assert!(bases.len() >= 3, "{bases:?}");
    for kind in [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex] {
        block_on(fs.remove(&path(bases[1], kind))).unwrap();
    }
    assert!(matches!(
        open(&fs),
        Err(StorageError::Corrupt {
            corruption: Corruption::OffsetGap { .. },
            ..
        })
    ));

    // A segment whose header links elsewhere breaks the chain, whether it
    // is sealed or active, and the first segment must link to genesis.
    for target in [1, usize::MAX, 0] {
        let (fs, _) = build();
        let bases = logs(&fs);
        let base = bases[target.min(bases.len() - 1)];
        let header = SegmentHeader::new(PARTITION, Offset::new(base), Link::new(42), 0);
        let file = block_on(fs.open(&path(base, FileKind::Log), OpenMode::Existing)).unwrap();
        block_on(file.write_at(header.encode().to_vec(), 0))
            .0
            .unwrap();
        let err = open(&fs).unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::Corrupt {
                    corruption: Corruption::ChainBroken { .. },
                    ..
                }
            ),
            "segment {base}: {err}"
        );
    }
}

#[test]
fn a_checksum_failure_in_a_sealed_segment_is_damage_not_an_end() {
    let config = small(FsyncPolicy::PerBatch);
    // A checksum failure inside a sealed segment is damage, never an end:
    // the log keeps every offset, refuses the damaged ones, and serves the
    // rest, with the indexes rebuilt or not.
    for rebuilt in [false, true] {
        let (fs, next) = chained(config);
        let bases = log_bases(&fs);
        let file = block_on(fs.open(&path(bases[0], FileKind::Log), OpenMode::Existing)).unwrap();
        block_on(file.write_at(vec![0x55; 4], 4096 + 200))
            .0
            .unwrap();
        if rebuilt {
            for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
                block_on(fs.remove(&path(bases[0], kind))).unwrap();
            }
        }
        let mut cache = TailCache::new(1024);
        let (mut log, _) = block_on(PartitionLog::open(
            fs.clone(),
            DIR,
            PARTITION,
            config,
            0,
            &mut cache,
        ))
        .unwrap();
        assert_eq!(log.next_offset(), next);
        let mut out = Vec::new();
        let err = block_on(log.read(
            Offset::ZERO,
            1 << 20,
            &mut out,
            &mut cache,
            &mut segment_cache(64),
        ))
        .unwrap_err();
        let StorageError::Damaged(damage) = err else {
            panic!("rebuilt {rebuilt}: {err}");
        };
        assert_eq!(damage.first, Offset::ZERO);
        assert_eq!(damage.start.get(), 4096);
        assert!(damage.resume > Offset::ZERO, "{damage}");
        // Every offset after the damage reads back.
        let mut from = damage.resume;
        while from < log.committed_offset() {
            let read =
                block_on(log.read(from, 1 << 20, &mut out, &mut cache, &mut segment_cache(64)))
                    .unwrap();
            assert!(read.count > 0);
            from = read.next_offset;
        }
        assert_eq!(log.damages().len(), 1, "rebuilt {rebuilt}");
    }
}

#[test]
fn recovery_tells_a_torn_write_from_unwritten_space() {
    let fs = partition_fs();
    let mut cache = TailCache::new(4096);
    block_on(async {
        // A segment that never got a batch is its header alone, and opens
        // as it is rather than being created again.
        let mut config = small(FsyncPolicy::PerBatch);
        config.segment.preallocate_bytes = 512;
        let log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        drop(log);
        fs.crash();
        let log_file = fs
            .open(&path(0, FileKind::Log), OpenMode::Existing)
            .await
            .unwrap();
        assert_eq!(log_file.size().await.unwrap(), 4096);
        let (mut log, recovery) =
            PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
        let recovered = recovery.active.unwrap();
        assert_eq!((recovered.end.get(), recovered.cut_bytes), (4096, 0));
        assert_eq!(recovered.torn, None);

        // Preallocated zeros after the last batch are unwritten space.
        let mut batch = produced(2, 100, 0, 0);
        log.append(&mut batch, Term::new(1), 0, &mut cache)
            .await
            .unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        drop(log);
        fs.crash();
        let end = 4096 + u64::try_from(batch.len()).unwrap();
        log_file.set_len(end + 3000).await.unwrap();
        log_file.sync_data().await.unwrap();
        let (log, recovery) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let recovered = recovery.active.unwrap();
        assert_eq!(u64::from(recovered.end.get()), end);
        assert_eq!((recovered.cut_bytes, recovered.torn), (3000, None));
        assert_eq!(log_file.size().await.unwrap(), end, "the zeros are cut");

        // Bytes other than zeros there, even a few into a batch header, are a
        // torn write.
        drop(log);
        log_file
            .write_at(vec![0, 0, 0, 0xff, 0], end)
            .await
            .0
            .unwrap();
        log_file.sync_data().await.unwrap();
        let (_log, recovery) =
            PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
        let recovered = recovery.active.unwrap();
        assert_eq!(u64::from(recovered.end.get()), end);
        assert_eq!(recovered.cut_bytes, 5);
        assert!(recovered.torn.is_some(), "{recovered:?}");
        assert_eq!(log_file.size().await.unwrap(), end);
    });
}

/// A newest segment whose header another format version wrote whole is
/// refused, even under a recovery point: rewriting the header as this
/// format would lose that format's data.
#[test]
fn a_header_from_another_format_is_refused_not_rewritten() {
    let fs = partition_fs();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 20);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut batch = produced(1, 10, 0, 0);
        log.append(&mut batch, Term::new(1), 0, &mut cache)
            .await
            .unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        drop(log);
        let file = fs
            .open(&path(0, FileKind::Log), OpenMode::Existing)
            .await
            .unwrap();
        let (result, mut header) = file.read_at(Vec::with_capacity(4096), 0).await;
        result.unwrap();
        assert_eq!(header.len(), 4096);
        header[4] = 0x7f;
        let crc = crc32c::crc32c(&header[..4092]);
        header[4092..].copy_from_slice(&crc.to_le_bytes());
        file.write_at(header.clone(), 0).await.0.unwrap();
        file.sync_data().await.unwrap();
        let Err(err) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await
        else {
            panic!("a header from another format was opened");
        };
        assert!(
            matches!(
                err,
                StorageError::Corrupt {
                    corruption: Corruption::Header(HeaderError::UnknownVersion { found: 0x7f }),
                    ..
                }
            ),
            "{err}"
        );
        let (result, kept) = file.read_at(Vec::with_capacity(4096), 0).await;
        result.unwrap();
        assert_eq!(kept, header);

        // The same version byte with the checksum left as it was is damage
        // to this format's header, which recovery writes again.
        let crc = crc32c::crc32c(&header[..4092]) ^ 1;
        header[4092..].copy_from_slice(&crc.to_le_bytes());
        file.write_at(header, 0).await.0.unwrap();
        file.sync_data().await.unwrap();
        let (mut log, recovery) =
            PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
        assert!(recovery.active.is_some_and(|active| active.header_rebuilt));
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
        assert_eq!(read.count, 1);
    });
}

/// A Raft state file that exists but cannot be opened fails the start: it
/// is never taken for missing and created again, which would lose the
/// state it holds.
#[test]
fn a_raft_state_file_that_cannot_be_opened_fails_the_start() {
    let fs = Faulty::default();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 20);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut batch = produced(1, 10, 0, 0);
        log.append(&mut batch, Term::new(1), 0, &mut cache)
            .await
            .unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        log.close(&mut cache).await.unwrap();
        for copy in ["0", "1"] {
            fs.fail(Op::Open, copy);
            let Err(err) =
                PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await
            else {
                panic!("raft.state.{copy} could not be opened, yet the log opened");
            };
            assert!(
                matches!(&err, StorageError::Io { source, .. } if source.kind() == io::ErrorKind::PermissionDenied),
                "{err}"
            );
        }
        let (log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.committed_offset(), Offset::new(1));
    });
}

#[test]
fn index_entries_past_the_recovery_point_are_cut() {
    let fs = partition_fs();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 20);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        for i in 0..6 {
            let mut batch = produced(2, 200, i * 10, 1);
            log.append(&mut batch, Term::new(1), 0, &mut cache)
                .await
                .unwrap();
            log.commit(Instant::ZERO).await.unwrap();
        }
        log.close(&mut cache).await.unwrap();
        let kinds = [FileKind::OffsetIndex, FileKind::TimeIndex];
        let mut kept = Vec::new();
        for kind in kinds {
            let bytes = read_file(&fs, kind).await;
            assert!(!bytes.is_empty(), "the log wrote {kind:?} entries");
            // Entries the point does not vouch for, as a crash after an
            // unsynced index write can leave them.
            let file = fs.open(&path(0, kind), OpenMode::Existing).await.unwrap();
            let (result, _) = file.write_at(vec![0xab; 4096], bytes.len() as u64).await;
            assert_eq!(result.unwrap(), 4096);
            kept.push(bytes);
        }
        let (log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        log.close(&mut cache).await.unwrap();
        for (kind, before) in kinds.into_iter().zip(kept) {
            assert_eq!(
                read_file(&fs, kind).await,
                before,
                "{kind:?} is cut back to the point"
            );
        }
    });
}

#[test]
fn a_restart_from_a_recovery_point_keeps_the_latest_timestamp() {
    // The interval keeps the time index at its first entry until well past
    // the restart, so only the recovery point knows the late batch's time.
    let mut config = small(FsyncPolicy::PerBatch);
    config.segment.index_interval_bytes = 2000;
    config.checkpoint_bytes = 1;
    let stamps = [0, 5000, 100, 200, 300, 400, 500, 600];
    let run = |restart_after: Option<usize>| {
        let fs = partition_fs();
        let mut cache = TailCache::new(1 << 20);
        block_on(async {
            let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
            for (i, &stamp) in stamps.iter().enumerate() {
                let mut batch = produced(2, 200, stamp, 1);
                log.append(&mut batch, Term::new(1), 0, &mut cache)
                    .await
                    .unwrap();
                log.commit(Instant::ZERO).await.unwrap();
                if restart_after == Some(i) {
                    // A crash: the log stops without closing.
                    drop(log);
                    (log, _) =
                        PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                            .await
                            .unwrap();
                }
            }
            assert_eq!(
                log.offset_for_time(3000).await.unwrap(),
                Some(Offset::new(2)),
                "the batch at 5000 is the first at or after 3000"
            );
            log.close(&mut cache).await.unwrap();
            read_file(&fs, FileKind::TimeIndex).await
        })
    };
    assert_eq!(
        run(Some(1)),
        run(None),
        "the restart left the time index as it was"
    );
}

#[test]
fn a_recovery_point_syncs_only_index_files_that_changed() {
    // Index entries every 2000 bytes: the first commits write none past
    // the first entry, though each takes a point.
    let mut config = small(FsyncPolicy::PerBatch);
    config.segment.index_interval_bytes = 2000;
    config.checkpoint_bytes = 1;
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 20);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let syncs =
            || [FileKind::OffsetIndex, FileKind::TimeIndex].map(|kind| fs.syncs_of(&path(0, kind)));
        let points = log.stats().checkpoints;
        let mut seen = Vec::new();
        for i in 0..3 {
            let mut batch = produced(1, 100, i, 1);
            log.append(&mut batch, Term::new(1), 0, &mut cache)
                .await
                .unwrap();
            log.commit(Instant::ZERO).await.unwrap();
            seen.push(syncs());
        }
        assert_eq!(
            log.stats().checkpoints - points,
            3,
            "each commit took a point"
        );
        assert_eq!(
            seen[1], seen[0],
            "no entry was added, so no index file was synced"
        );
        assert_eq!(
            seen[2], seen[0],
            "no entry was added, so no index file was synced"
        );
    });
}

#[test]
fn bytes_written_past_a_clean_close_are_read() {
    let fs = partition_fs();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 20);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut batch = produced(2, 200, 0, 1);
        log.append(&mut batch, Term::new(1), 0, &mut cache)
            .await
            .unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        log.close(&mut cache).await.unwrap();
        // A write after the close, as a stray write leaves: the start reads
        // past the point instead of trusting it.
        let end = batch.len() as u64 + SEGMENT_HEADER_LEN as u64;
        let file = fs
            .open(&path(0, FileKind::Log), OpenMode::Existing)
            .await
            .unwrap();
        let (result, _) = file.write_at(vec![0xab; 64], end).await;
        assert_eq!(result.unwrap(), 64);
        let (log, recovered) =
            PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
        assert_eq!(log.next_offset(), Offset::new(2));
        let active = recovered.active.unwrap();
        assert!(active.torn.is_some() && active.cut_bytes > 0, "{active:?}");
    });
}

async fn read_file(fs: &MemFs, kind: FileKind) -> Vec<u8> {
    let file = fs.open(&path(0, kind), OpenMode::Existing).await.unwrap();
    let size = usize::try_from(file.size().await.unwrap()).unwrap();
    let (result, bytes) = file.read_at(Vec::with_capacity(size), 0).await;
    assert_eq!(result.unwrap(), size);
    bytes
}
