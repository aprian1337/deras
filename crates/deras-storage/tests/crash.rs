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
    Corruption, FileKind, FsyncPolicy, LogConfig, PartitionLog, SegmentHeader, StorageError,
    TailCache, file_name,
};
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
fn crash_everywhere(seed: u64, fsync: FsyncPolicy, torn: bool) {
    let config = small(fsync);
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
            assert!(halt > 50, "the workload changes files many times");
            return;
        }
    }
    panic!("seed {seed}: the workload never completed");
}

#[test]
fn per_batch_keeps_every_acknowledged_batch_through_any_crash() {
    for seed in 0..6 {
        crash_everywhere(seed, FsyncPolicy::PerBatch, false);
        crash_everywhere(seed, FsyncPolicy::PerBatch, true);
    }
}

#[test]
fn other_policies_recover_a_prefix_of_the_appends() {
    let interval = FsyncPolicy::Interval {
        interval_ms: NonZeroU32::new(30).unwrap(),
    };
    for seed in 0..3 {
        crash_everywhere(seed, interval, true);
        crash_everywhere(seed, FsyncPolicy::None, true);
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

            // A header that does not check out over written batches is
            // corruption, not a segment to create again.
            let file = fs
                .open(&path(next.get(), FileKind::Log), OpenMode::Existing)
                .await
                .unwrap();
            file.write_at(vec![0xff; 8], 100).await.0.unwrap();
            drop(log);
            let err = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    StorageError::Corrupt {
                        corruption: Corruption::Header(_),
                        ..
                    }
                ),
                "{err}"
            );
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
/// block, is corruption.
#[test]
fn an_unborn_log_of_any_length_is_created_again() {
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
        if set.is_none() && len <= longest {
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
        assert_eq!(names.len(), 3, "{names:?}");
        assert!(
            names
                .iter()
                .all(|n| n.to_string_lossy().starts_with("0000"))
        );
        assert!(!names.iter().any(|n| n.to_string_lossy().contains("09.")));
    });
}

#[test]
fn segments_that_do_not_chain_are_refused() {
    let config = small(FsyncPolicy::PerBatch);
    // Two segments of one partition, then each kind of break between them.
    let build = || {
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
    };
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
    let logs = |fs: &MemFs| -> Vec<u64> {
        block_on(fs.list(Path::new(DIR)))
            .unwrap()
            .iter()
            .filter_map(|n| {
                let n = n.to_string_lossy();
                n.strip_suffix(".log").map(|b| b.parse().unwrap())
            })
            .collect()
    };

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

    // A checksum failure inside a sealed segment is corruption, never an end.
    let (fs, _) = build();
    let bases = logs(&fs);
    let file = block_on(fs.open(&path(bases[0], FileKind::Log), OpenMode::Existing)).unwrap();
    block_on(file.write_at(vec![0x55; 4], 4096 + 200))
        .0
        .unwrap();
    for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
        block_on(fs.remove(&path(bases[0], kind))).unwrap();
    }
    assert!(matches!(open(&fs), Err(StorageError::Corrupt { .. })));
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
