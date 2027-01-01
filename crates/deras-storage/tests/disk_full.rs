// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A full disk as a normal condition (issue #81): the partition log on an
//! in-memory file system whose space runs out at every possible point of a
//! workload. Writes fail with a retryable error that names the disk, reads
//! go on, nothing is corrupted, no discarded batch comes back after a
//! crash, and writes resume once space returns.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant};
use deras_proto::Offset;
use deras_proto::batch::{self, Decoded};
use deras_storage::{
    DiskFull, FsyncPolicy, FullCause, LogConfig, OFFSET_ENTRY_LEN, PartitionLog, STATE_FILE_LEN,
    SpaceConfig, SpaceGuard, StorageError, TailCache,
};
use support::{PARTITION, partition_fs, produced, segment_cache};

const DIR: &str = "p";
const T1: deras_proto::Term = deras_proto::Term::new(1);

/// Small segments, blocks and buffers, so a few batches roll, and the
/// buffer fills inside a batch.
fn small(fsync: FsyncPolicy) -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.index_interval_bytes = 300;
    config.segment.block_bytes = 512;
    config.segment.write_buffer_bytes = 1024;
    config.segment.preallocate_bytes = 2048;
    config.segment.max_segment_bytes = 8 * 1024;
    config.segment.limits.max_batch_len = 4096;
    config.fsync = fsync;
    config
}

/// What the log must hold: the committed batches, as stored, and the ones
/// appended since.
#[derive(Default)]
struct Model {
    committed: Vec<Vec<u8>>,
    pending: Vec<Vec<u8>>,
}

impl Model {
    fn next_offset(&self) -> Offset {
        self.committed
            .iter()
            .chain(&self.pending)
            .last()
            .map_or(Offset::ZERO, |b| last_offset(b).next().unwrap())
    }

    /// Drops the pending batches the log discarded.
    fn discard(&mut self, from: Option<Offset>) {
        if let Some(from) = from {
            let keep = self
                .pending
                .iter()
                .position(|b| base_offset(b) >= from)
                .unwrap_or(self.pending.len());
            assert!(keep < self.pending.len(), "{from} discards a pending batch");
            assert_eq!(
                base_offset(&self.pending[keep]),
                from,
                "at a batch boundary"
            );
            self.pending.truncate(keep);
        }
    }

    /// Moves the pending batches below `committed` to the committed ones.
    fn commit(&mut self, committed: Offset) {
        let done = self
            .pending
            .iter()
            .take_while(|b| last_offset(b) < committed)
            .count();
        self.committed.extend(self.pending.drain(..done));
        assert_eq!(
            self.committed
                .last()
                .map_or(Offset::ZERO, |b| last_offset(b).next().unwrap()),
            committed,
            "the commit ends at a batch"
        );
    }
}

fn view(batch: &[u8]) -> batch::BatchView<'_> {
    let limits = small(FsyncPolicy::PerBatch).segment.limits;
    match batch::decode(batch, PARTITION, &limits).unwrap() {
        Decoded::Batch(view, _) => view,
        Decoded::Incomplete { .. } => panic!("a whole batch"),
    }
}

fn base_offset(batch: &[u8]) -> Offset {
    view(batch).base_offset()
}

fn last_offset(batch: &[u8]) -> Offset {
    let view = view(batch);
    Offset::new(view.base_offset().get() + u64::try_from(view.last_offset_delta()).unwrap())
}

/// Checks that the log holds exactly `expected`, without printing either.
fn same(held: &[u8], expected: &[u8], what: &str) {
    assert!(
        held == expected,
        "{what}: the log holds {} bytes, {} expected, first difference at {:?}",
        held.len(),
        expected.len(),
        held.iter().zip(expected).position(|(a, b)| a != b)
    );
}

/// Reads every committed batch, one read after another.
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
            assert_eq!(next, log.committed_offset());
            return out;
        }
        next = read.next_offset;
    }
    panic!("reads never reached the committed offset");
}

/// Checks a disk-full error: it names the partition's directory and says
/// the file system had no space, and it is retryable.
fn disk_full(error: StorageError) -> Option<Offset> {
    assert!(error.is_retryable(), "{error}");
    let StorageError::DiskFull {
        full: DiskFull { path, cause, .. },
        discarded_from,
    } = error
    else {
        panic!("not a full disk: {error}");
    };
    assert_eq!(&*path, Path::new(DIR));
    assert_eq!(cause, FullCause::NoSpace);
    discarded_from
}

/// One batch of a workload: sizes vary so batches cross buffer and block
/// boundaries.
fn batch_for(step: usize) -> Vec<u8> {
    let records = 1 + step % 3;
    let value_len = 40 + (step * 97) % 400;
    produced(records, value_len, i64::try_from(step).unwrap() * 10, 1)
}

/// What a run saw.
#[derive(Debug, Default)]
struct Seen {
    refused: usize,
    discarded: usize,
    resumed: bool,
}

/// Appends and commits on a disk of `capacity` bytes until it fills, checks
/// the log after each refusal, then frees space and checks that writes
/// resume. With `crash`, crashes at the first refusal instead and checks
/// what the log holds when opened again.
async fn run(capacity: u64, fsync: FsyncPolicy, crash: bool) -> Seen {
    let fs = partition_fs();
    fs.set_capacity(Some(capacity));
    let config = small(fsync);
    let mut cache = TailCache::new(1 << 16);
    let mut seen = Seen::default();
    let mut log =
        match PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await {
            Ok(log) => log,
            Err(error) => {
                assert_eq!(disk_full(error), None);
                assert!(
                    fs.list(Path::new(DIR)).await.unwrap().is_empty(),
                    "a partition the disk had no room for leaves no files"
                );
                return seen;
            }
        };
    let mut model = Model::default();
    let mut step = 0;
    let mut now = Instant::ZERO;
    for round in 0..2 {
        if round == 1 {
            // Retention freed space.
            fs.set_capacity(None);
        }
        for _ in 0..40 {
            step += 1;
            let mut batch = batch_for(step);
            let result = log.append(&mut batch, T1, 0, &mut cache).await;
            let refused = match result {
                Ok(appended) => {
                    assert_eq!(appended.base_offset, model.next_offset());
                    model.pending.push(batch);
                    false
                }
                Err(error) => {
                    let from = disk_full(error);
                    seen.discarded += usize::from(from.is_some());
                    model.discard(from);
                    true
                }
            };
            let refused = refused
                || if step % 3 == 0 {
                    now = now.saturating_add(core::time::Duration::from_millis(5));
                    match log.commit(now).await {
                        Ok(committed) => {
                            model.commit(committed);
                            false
                        }
                        Err(error) => {
                            let from = disk_full(error);
                            seen.discarded += usize::from(from.is_some());
                            model.discard(from);
                            true
                        }
                    }
                } else {
                    false
                };
            assert!(!log.is_poisoned(), "a full disk never poisons the log");
            assert_eq!(log.next_offset(), model.next_offset());
            // A roll seals, and so commits, everything before it.
            model.commit(log.committed_offset());
            if refused {
                assert_eq!(round, 0, "writes resume once space returns");
                seen.refused += 1;
                if crash {
                    return crashed(&fs, config, model, seen).await;
                }
            }
            // Reads go on, full disk or not.
            let held = read_all(&mut log, &mut cache).await;
            same(
                &held,
                &model.committed.concat(),
                &format!("reads at step {step}, {capacity} bytes, {fsync:?}"),
            );
            assert!(fs.used_bytes() <= capacity || round == 1);
        }
        if round == 1 {
            seen.resumed = true;
        }
    }
    let committed = log.commit(now).await.unwrap();
    model.commit(committed);
    assert_eq!(model.pending.len(), 0, "every batch is committed");
    log.close(&mut cache).await.unwrap();
    fs.crash();
    let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
        .await
        .unwrap();
    let held = read_all(&mut log, &mut cache).await;
    same(&held, &model.committed.concat(), "after reopening");
    seen
}

/// After a crash at a refusal: the log opens, on a disk still full, and
/// holds every committed batch and at most the pending ones after them,
/// never a discarded one.
async fn crashed(fs: &MemFs, config: LogConfig, model: Model, seen: Seen) -> Seen {
    fs.crash();
    let mut cache = TailCache::new(1 << 16);
    let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
        .await
        .unwrap();
    let held = read_all(&mut log, &mut cache).await;
    let committed = model.committed.concat();
    assert!(
        held.starts_with(&committed),
        "every committed batch survives"
    );
    let mut rest = &held[committed.len()..];
    let mut pending = model.pending.iter();
    while !rest.is_empty() {
        let next = pending
            .next()
            .unwrap_or_else(|| panic!("a discarded batch came back: {} bytes", rest.len()));
        assert!(rest.starts_with(next), "only pending batches, in order");
        rest = &rest[next.len()..];
    }
    seen
}

/// Space runs out at every point of the workload, in steps smaller than a
/// block: inside a batch, a buffer, a seal trailer, a new segment's header
/// and the index files.
#[test]
fn a_full_disk_refuses_writes_and_keeps_the_log_whole_wherever_it_fills() {
    let mut refused = 0;
    let mut discarded = 0;
    for fsync in [
        FsyncPolicy::PerBatch,
        FsyncPolicy::Interval {
            interval_ms: core::num::NonZeroU32::new(10).unwrap(),
        },
        FsyncPolicy::None,
    ] {
        for capacity in (0..14_000).step_by(97) {
            let seen = block_on(run(capacity, fsync, false));
            refused += seen.refused;
            discarded += seen.discarded;
            if seen.refused > 0 {
                assert!(seen.resumed, "capacity {capacity}");
            }
        }
    }
    assert!(refused > 500, "the disk filled in most runs: {refused}");
    assert!(
        discarded > 50,
        "some refusals discarded batches: {discarded}"
    );
}

#[test]
fn a_crash_at_a_full_disk_brings_back_no_discarded_batch() {
    for fsync in [FsyncPolicy::PerBatch, FsyncPolicy::None] {
        let mut refused = 0;
        for capacity in (0..14_000).step_by(61) {
            refused += block_on(run(capacity, fsync, true)).refused;
        }
        assert!(refused > 100, "{refused}");
    }
}

/// The guard stops writes at the reserve, before the file system refuses
/// one, and lets them through again once space is freed.
#[test]
fn the_guard_stops_writes_at_the_reserve_before_the_disk_refuses_one() {
    let fs = partition_fs();
    fs.set_capacity(Some(40 * 1024));
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    let mut space = SpaceConfig::default();
    space.reserve_percent = 20;
    let mut guard = SpaceGuard::new(Path::new(DIR), space).unwrap();
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut stored = Vec::new();
        let mut refused = 0;
        for step in 0..200 {
            let now = Instant::ZERO;
            guard.check(&fs, now).await.unwrap();
            let mut batch = batch_for(step);
            let len = u64::try_from(batch.len()).unwrap();
            if let Err(full) = guard.admit(len) {
                assert!(
                    full.to_string().starts_with("the disk holding p is full: "),
                    "{full}"
                );
                refused += 1;
                continue;
            }
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            log.commit(now).await.unwrap();
            stored.push(batch);
        }
        assert!(refused > 100, "the reserve stopped writes: {refused}");
        assert_eq!(
            guard.stats().no_space_errors,
            0,
            "the disk never refused one"
        );
        let gauges = guard.gauges();
        assert!(gauges.full);
        assert!(gauges.available_bytes < gauges.reserve_bytes);
        same(
            &read_all(&mut log, &mut cache).await,
            &stored.concat(),
            "reads",
        );

        fs.set_capacity(Some(400 * 1024));
        guard.check(&fs, Instant::ZERO).await.unwrap();
        assert!(!guard.is_full());
        let mut batch = batch_for(0);
        guard.admit(1).unwrap();
        log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
    });
}

/// The batch a refused write cut short leaves nothing in the file.
#[test]
fn a_write_cut_short_leaves_the_file_ending_at_the_last_flushed_batch() {
    let fs = partition_fs();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut first = batch_for(1);
        log.append(&mut first, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        let path = Path::new(DIR).join(deras_storage::file_name(
            Offset::ZERO,
            deras_storage::FileKind::Log,
        ));
        let file = fs.open(&path, deras_io::OpenMode::Existing).await.unwrap();
        let end = 4096 + u64::try_from(first.len()).unwrap();
        // Room for part of the next write only.
        fs.set_capacity(Some(fs.used_bytes() + 700));
        let mut big = produced(3, 900, 0, 0);
        let fsyncs = log.stats().fsyncs;
        let error = log.append(&mut big, T1, 0, &mut cache).await.unwrap_err();
        assert_eq!(disk_full(error), None, "only the refused batch is lost");
        assert_eq!(log.stats().fsyncs, fsyncs + 1, "the cut was synced");
        assert_eq!(deras_io::File::size(&file).await.unwrap(), end);
        let next = last_offset(&first).next().unwrap();
        assert_eq!(log.next_offset(), next);
        same(&read_all(&mut log, &mut cache).await, &first, "reads");
        fs.set_capacity(None);
        let mut again = produced(3, 900, 0, 0);
        let appended = log.append(&mut again, T1, 0, &mut cache).await.unwrap();
        assert_eq!(appended.base_offset, next);
        log.commit(Instant::ZERO).await.unwrap();
        same(
            &read_all(&mut log, &mut cache).await,
            &[first, again].concat(),
            "reads",
        );
    });
}

/// A roll that sealed its segment but found no room for the next one
/// leaves every batch committed; commits and a close need no sync, and
/// the next append creates the segment once there is room.
#[test]
fn a_segment_that_cannot_be_created_waits_for_the_next_append() {
    let fs = partition_fs();
    let config = small(FsyncPolicy::PerBatch);
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut first = batch_for(1);
        log.append(&mut first, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        let next = last_offset(&first).next().unwrap();
        // Old enough to roll; the seal fits in the preallocated space, the
        // next segment's header does not.
        let later = i64::try_from(config.segment_ms).unwrap();
        fs.set_capacity(Some(fs.used_bytes()));
        let mut second = batch_for(2);
        let error = log
            .append(&mut second, T1, later, &mut cache)
            .await
            .unwrap_err();
        assert_eq!(disk_full(error), None);
        assert_eq!(log.stats().rolls, 1, "the segment was sealed");
        assert!(!log.is_poisoned());
        assert_eq!((log.next_offset(), log.committed_offset()), (next, next));
        let stats = log.stats();
        assert_eq!(log.commit(Instant::ZERO).await.unwrap(), next);
        assert_eq!(log.stats().commits, stats.commits + 1);
        assert_eq!(log.stats().fsyncs, stats.fsyncs, "nothing was left to sync");
        same(&read_all(&mut log, &mut cache).await, &first, "reads");
        // A scrub pass ends at the sealed segment: the newest one is unborn.
        let passes = log.stats().scrub_passes;
        let scrubbed = log.scrub(1 << 20).await.unwrap();
        assert!(scrubbed.pass_finished);
        assert_eq!(log.stats().scrub_passes, passes + 1);

        fs.set_capacity(None);
        let appended = log
            .append(&mut second, T1, later, &mut cache)
            .await
            .unwrap();
        assert_eq!(appended.base_offset, next);
        log.commit(Instant::ZERO).await.unwrap();
        log.close(&mut cache).await.unwrap();
        let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        same(
            &read_all(&mut log, &mut cache).await,
            &[first, second].concat(),
            "reads after reopening",
        );
    });
}

/// A log that is opened again after the disk had no room for its next
/// segment goes on in the one before. The file that was not made must not be
/// there after a crash: it would be taken for the newest segment.
#[test]
fn a_segment_that_found_no_room_does_not_come_back() {
    let config = small(FsyncPolicy::PerBatch);
    let later = i64::try_from(config.segment_ms).unwrap();
    for survive in 0..12 {
        let fs = partition_fs();
        let mut cache = TailCache::new(1 << 16);
        block_on(async {
            let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
            let mut batch = batch_for(0);
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            log.commit(Instant::ZERO).await.unwrap();
            // Old enough to roll; the seal fits, the next segment does not.
            fs.set_capacity(Some(fs.used_bytes()));
            let refused = log.append(&mut batch, T1, later, &mut cache).await;
            disk_full(refused.unwrap_err());
            drop(log);

            fs.set_capacity(None);
            let opened =
                PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await;
            let (mut log, _) = opened.unwrap();
            let mut batch = batch_for(1);
            log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
            let next = log.commit(Instant::ZERO).await.unwrap();
            drop(log);

            // Some of what was not synced is there, the oldest first.
            let mut asked = 0;
            fs.crash_with(512, || {
                asked += 1;
                asked <= survive
            });
            let opened =
                PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await;
            let (log, _) = opened.unwrap_or_else(|e| panic!("{survive} changes survive: {e}"));
            assert_eq!(log.next_offset(), next, "{survive} changes survive");
        });
    }
}

#[test]
fn a_full_disk_skips_a_recovery_point_and_keeps_the_last_one() {
    let fs = partition_fs();
    let mut config = small(FsyncPolicy::PerBatch);
    config.checkpoint_bytes = 1;
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        // Creating the log writes the first Raft state copy; the point after
        // the first commit is the first write of the second, which needs
        // space the disk no longer has once the batch is on it.
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let written = log.stats().checkpoints;
        let point = log.recovery_offset();
        let mut batch = batch_for(0);
        let len = batch.len();
        log.append(&mut batch, T1, 0, &mut cache).await.unwrap();
        // Room for the batch, which writes whole blocks, and less than the
        // copy, which is a whole state file.
        let room = u64::try_from(len.next_multiple_of(512) + 512).unwrap();
        assert!(room < STATE_FILE_LEN as u64);
        fs.set_capacity(Some(fs.used_bytes() + room));
        let committed = log.commit(Instant::ZERO).await;
        let stats = log.stats();
        assert_eq!(
            committed.unwrap(),
            log.next_offset(),
            "the batch is committed"
        );
        assert!(
            !log.is_poisoned(),
            "a skipped point does not poison the log"
        );
        assert_eq!(stats.checkpoints, written, "no point was written");
        assert_eq!(stats.checkpoints_skipped, 1);
        assert_eq!(log.recovery_offset(), point, "the last point stands");
        let next = log.next_offset();
        drop(log);
        fs.crash();
        fs.set_capacity(None);
        let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.next_offset(), next, "recovery read past the last point");
        assert_eq!(read_all(&mut log, &mut cache).await.len(), len);
    });
}

#[test]
fn a_full_disk_that_holds_back_index_entries_skips_the_recovery_point() {
    let fs = partition_fs();
    let mut config = small(FsyncPolicy::PerBatch);
    config.checkpoint_bytes = 1;
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let written = log.stats().checkpoints;
        let point = log.recovery_offset();
        let mut first = batch_for(0);
        log.append(&mut first, T1, 0, &mut cache).await.unwrap();
        // Room for the block the batch is written in, none for its index
        // entries, which a point vouches for.
        let room = u64::try_from(first.len().next_multiple_of(512)).unwrap();
        fs.set_capacity(Some(fs.used_bytes() + room));
        let next = last_offset(&first).next().unwrap();
        assert_eq!(log.commit(Instant::ZERO).await.unwrap(), next);
        let stats = log.stats();
        assert!(!log.is_poisoned());
        assert_eq!(stats.checkpoints, written, "no point was written");
        assert_eq!(stats.checkpoints_skipped, 1);
        assert_eq!(log.recovery_offset(), point, "the last point stands");

        // With room again, the next point writes the held-back entries.
        fs.set_capacity(None);
        let mut second = batch_for(1);
        log.append(&mut second, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        assert_eq!(log.stats().checkpoints, written + 1);
        assert_eq!(log.recovery_offset(), log.next_offset());
        let next = log.next_offset();
        drop(log);
        fs.crash();
        let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.next_offset(), next);
        same(
            &read_all(&mut log, &mut cache).await,
            &[first, second].concat(),
            "reads after the crash",
        );
    });
}

#[test]
fn a_full_disk_that_holds_back_either_index_skips_the_recovery_point() {
    for newer in [false, true] {
        either_index_held_back(newer);
    }
}

/// The second batch starts more than an index interval after the first, so
/// it gets an offset entry, and a time entry only if its timestamp is
/// `newer`. The disk has room for the offset entry only when there is a
/// time entry to hold back: either way one index lags, and a point vouches
/// for both.
fn either_index_held_back(newer: bool) {
    let fs = partition_fs();
    let mut config = small(FsyncPolicy::PerBatch);
    config.checkpoint_bytes = 1;
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut first = produced(1, 400, 0, 1);
        assert!(first.len() > config.segment.index_interval_bytes as usize);
        log.append(&mut first, T1, 0, &mut cache).await.unwrap();
        log.commit(Instant::ZERO).await.unwrap();
        let written = log.stats().checkpoints;
        let point = log.recovery_offset();
        assert_eq!(point, log.next_offset());
        let mut second = produced(1, 40, if newer { 10 } else { 0 }, 1);
        log.append(&mut second, T1, 0, &mut cache).await.unwrap();
        // The second batch fits in the block the first was written in.
        let room = if newer { OFFSET_ENTRY_LEN as u64 } else { 0 };
        fs.set_capacity(Some(fs.used_bytes() + room));
        let next = log.next_offset();
        assert_eq!(
            log.commit(Instant::ZERO).await.unwrap(),
            next,
            "newer {newer}"
        );
        let stats = log.stats();
        assert!(!log.is_poisoned());
        assert_eq!(stats.checkpoints, written, "newer {newer}: no point");
        assert_eq!(stats.checkpoints_skipped, 1, "newer {newer}");
        assert_eq!(log.recovery_offset(), point, "newer {newer}");
        drop(log);
        fs.crash();
        fs.set_capacity(None);
        let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.next_offset(), next, "newer {newer}");
        same(
            &read_all(&mut log, &mut cache).await,
            &[first, second].concat(),
            "reads after the crash",
        );
    });
}
