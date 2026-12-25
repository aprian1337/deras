// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a restart reads: after a crash, only the tail of the active segment
//! past the last recovery point, plus the index files, however long the
//! log is (issue #80, and the restart rows of `docs/quality/m1-targets.md`).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, Instant, OpenMode};
use deras_proto::{Offset, Term};
use deras_storage::{
    FileKind, LogConfig, PartitionLog, STATE_FILE_NAMES, StorageError, TailCache, file_name,
};
use support::{PARTITION, partition_fs, produced, segment_cache};

const DIR: &str = "p";

/// Writes `bytes` of batches of about 16 KiB, each committed, and returns
/// the file system with the log still open, as a crash would find it.
fn written(config: LogConfig, bytes: usize) -> (MemFs, PartitionLog<MemFs>) {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 20);
    let mut log = block_on(PartitionLog::create(
        fs.clone(),
        DIR,
        PARTITION,
        config,
        0,
        &mut cache,
    ))
    .unwrap();
    let mut wall = 0;
    let mut total = 0;
    while total < bytes {
        let mut batch = produced(4, 4000, wall, 1);
        total += batch.len();
        block_on(log.append(&mut batch, Term::new(1), wall, &mut cache)).unwrap();
        block_on(log.commit(Instant::ZERO)).unwrap();
        wall += 1;
    }
    (fs, log)
}

/// Bytes the opening of the log reads.
fn bytes_read_by_open(fs: &MemFs, config: LogConfig) -> u64 {
    let before = fs.stats().bytes_read;
    let mut cache = TailCache::new(1 << 20);
    block_on(PartitionLog::open(
        fs.clone(),
        DIR,
        PARTITION,
        config,
        0,
        &mut cache,
    ))
    .unwrap();
    fs.stats().bytes_read - before
}

fn config() -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.max_segment_bytes = 8 << 20;
    config.segment.limits.max_batch_len = 1 << 20;
    config
}

/// The size of the active segment's index files, which a start reads
/// whole; a sealed segment's open on first use.
fn index_bytes(fs: &MemFs) -> u64 {
    let names = block_on(fs.list(Path::new(DIR))).unwrap();
    let newest = names
        .iter()
        .filter_map(|name| name.to_str()?.strip_suffix(".log")?.parse::<u64>().ok())
        .max()
        .unwrap();
    [FileKind::OffsetIndex, FileKind::TimeIndex]
        .into_iter()
        .map(|kind| {
            let path = Path::new(DIR).join(file_name(Offset::new(newest), kind));
            let file = block_on(fs.open(&path, OpenMode::Existing)).unwrap();
            block_on(file.size()).unwrap()
        })
        .sum()
}

#[test]
fn a_restart_after_a_crash_reads_the_tail_past_the_last_point() {
    let config = config();
    // A log of one partly filled segment, and one of several segments.
    for size in [6 << 20, 40 << 20] {
        let (fs, log) = written(config, size);
        drop(log);
        fs.crash();
        let read = bytes_read_by_open(&fs, config) - index_bytes(&fs);
        // The bytes between two points, whether batches fill them or not,
        // since a torn write may start in any of them, the batch that
        // crosses the end, the header and raft.state. The chunk the last
        // batch ends in is read twice. Well inside the 1 MiB that
        // m1-targets allows.
        let most = u64::from(config.checkpoint_bytes) + 3 * 64 * 1024;
        eprintln!("{size}: {read}");
        assert!(
            read <= most,
            "{size} bytes logged: {read} read, most {most}"
        );
    }
}

#[test]
fn a_restart_after_a_clean_stop_reads_no_log_data() {
    let config = config();
    for size in [6 << 20, 40 << 20] {
        let (fs, log) = written(config, size);
        let mut cache = TailCache::new(1 << 20);
        block_on(log.close(&mut cache)).unwrap();
        let read = bytes_read_by_open(&fs, config) - index_bytes(&fs);
        // Each segment's header and seal trailer, the last partial block
        // and raft.state: the log was closed at its recovery point, and a
        // sealed segment opens on first use, so no batch is read.
        let sealed = block_on(fs.list(Path::new(DIR)))
            .unwrap()
            .iter()
            .filter(|name| name.to_string_lossy().ends_with(".log"))
            .count() as u64
            - 1;
        let most = 16 * 1024 + sealed * (4096 + 64);
        assert!(
            read <= most,
            "{size} bytes logged: {read} read, most {most}"
        );
    }
}

#[test]
fn a_bit_flip_below_the_point_never_shortens_the_log() {
    let config = config();
    let (fs, log) = written(config, 6 << 20);
    let next = log.next_offset();
    drop(log);
    let log_file = Path::new(DIR).join(file_name(Offset::ZERO, FileKind::Log));
    assert!(fs.faults().flip_bit(&log_file, 1 << 20, 3));
    fs.crash();
    let mut cache = TailCache::new(1 << 20);
    let (mut log, _) = block_on(PartitionLog::open(
        fs.clone(),
        DIR,
        PARTITION,
        config,
        0,
        &mut cache,
    ))
    .unwrap();
    assert_eq!(log.next_offset(), next, "recovery kept every batch");
    // The damaged batch is refused when read, never served, and the reads
    // go on past it to the end of the log.
    let mut out = Vec::new();
    let mut segments = segment_cache(64);
    let mut from = Offset::ZERO;
    let mut damaged = Vec::new();
    while from < next {
        match block_on(log.read(from, 1 << 20, &mut out, &mut cache, &mut segments)) {
            Ok(read) => {
                assert!(read.count > 0, "a read below the end returned nothing");
                from = read.next_offset;
            }
            Err(StorageError::Damaged(damage)) => {
                assert_eq!(damage.first, from);
                assert!(damage.resume > from);
                damaged.push(*damage);
                from = damage.resume;
            }
            Err(err) => panic!("{err}"),
        }
    }
    assert_eq!(from, next);
    assert_eq!(damaged.len(), 1, "{damaged:?}");
    assert_eq!(log.damages(), damaged);
}

#[test]
fn a_time_lookup_that_damage_may_answer_is_refused_after_a_restart() {
    let config = config();
    let (fs, log) = written(config, 6 << 20);
    let next = log.next_offset();
    let batches = next.get() / 4;
    drop(log);
    let log_file = Path::new(DIR).join(file_name(Offset::ZERO, FileKind::Log));
    assert!(fs.faults().flip_bit(&log_file, 2 << 20, 5));
    fs.crash();
    let mut cache = TailCache::new(1 << 20);
    let (mut log, _) = block_on(PartitionLog::open(
        fs.clone(),
        DIR,
        PARTITION,
        config,
        0,
        &mut cache,
    ))
    .unwrap();
    // Batch n holds offsets 4n to 4n + 3 at times n to n + 3, so the
    // first record as late as time t is the last of batch t - 3. A lookup
    // is answered by a batch that can be read, or refused with the damage
    // that may hold the answer, never answered from past it.
    let mut found = Vec::new();
    let mut refused = Vec::new();
    for ms in 0..i64::try_from(batches).unwrap() {
        match block_on(log.offset_for_time(ms)) {
            Ok(offset) => found.push((ms, offset.expect("a batch is that late"))),
            Err(StorageError::Damaged(damage)) => refused.push((ms, *damage)),
            Err(err) => panic!("time {ms}: {err}"),
        }
    }
    let damages = log.damages();
    assert_eq!(damages.len(), 1, "{damages:?}");
    let damage = damages[0];
    assert!(refused.iter().all(|&(_, d)| d == damage), "{refused:?}");
    let answer = |ms: i64| {
        let ms = u64::try_from(ms).unwrap();
        Offset::new(if ms < 3 { ms } else { 4 * (ms - 3) + 3 })
    };
    for &(ms, offset) in &found {
        assert_eq!(offset, answer(ms));
        assert!(
            offset < damage.first || offset >= damage.resume,
            "{offset} is inside {damage}"
        );
    }
    // Every time a damaged batch answers is refused, and the times before
    // them are answered.
    let in_damage = |ms: i64| damage.first <= answer(ms) && answer(ms) < damage.resume;
    let lost_times: Vec<i64> = (0..i64::try_from(batches).unwrap())
        .filter(|&ms| in_damage(ms))
        .collect();
    let first_lost = *lost_times.first().expect("the damage holds a batch");
    assert!(
        lost_times
            .iter()
            .all(|ms| refused.iter().any(|(r, _)| r == ms))
    );
    assert!(found.iter().any(|&(ms, _)| ms < first_lost));
}

#[test]
fn each_recovery_point_records_the_commit_it_follows() {
    let mut config = config();
    // A point after every commit.
    config.checkpoint_bytes = 1;
    let (_fs, log) = written(config, 256 << 10);
    assert_eq!(log.raft_state().commit_index, log.committed_offset());
    assert_eq!(log.recovery_offset(), log.committed_offset());
    // One when the log was created, then one after every commit.
    let stats = log.stats();
    assert_eq!(stats.checkpoints, stats.commits + 1);
}

#[test]
fn recovery_points_are_taken_every_checkpoint_bytes() {
    let mut config = config();
    config.checkpoint_bytes = 64 << 10;
    let (_fs, log) = written(config, 1 << 20);
    // Batches of about 16 KiB: a point every fourth or fifth commit, after
    // the one when the log was created, and none from a roll since the
    // log stays in one segment.
    let stats = log.stats();
    assert_eq!(stats.rolls, 0);
    let synced = stats.appended_bytes;
    let most = 1 + synced.div_ceil(u64::from(config.checkpoint_bytes));
    let least = 1 + synced / (u64::from(config.checkpoint_bytes) + (16 << 10));
    assert!(
        (least..=most).contains(&stats.checkpoints),
        "{} points for {synced} bytes in {} commits, expected {least} to {most}",
        stats.checkpoints,
        stats.commits
    );
}

/// Every byte the log serves, from its start to its committed offset.
fn read_everything(log: &mut PartitionLog<MemFs>) -> Vec<u8> {
    let mut cache = TailCache::new(1 << 20);
    let mut segments = segment_cache(4);
    let mut out = Vec::new();
    let mut from = log.start_offset();
    while from < log.committed_offset() {
        let read = block_on(log.read(from, 1 << 20, &mut out, &mut cache, &mut segments)).unwrap();
        from = read.next_offset;
    }
    out
}

/// The setting bounds the segments a log writes from here on, never what it
/// reads of those it has: sealed ones and the active one keep every batch,
/// with a recovery point past the new setting and with none.
#[test]
fn lowering_max_segment_bytes_keeps_every_batch() {
    let config = config();
    // One active segment, and two sealed ones before it.
    for size in [3 << 20, 20 << 20] {
        for point in [true, false] {
            let (fs, mut log) = written(config, size);
            let committed = log.committed_offset();
            let segments = log.segment_count();
            assert_eq!(segments > 1, size > 8 << 20);
            let everything = read_everything(&mut log);
            drop(log);
            fs.crash();
            if !point {
                for name in STATE_FILE_NAMES {
                    block_on(fs.remove(&Path::new(DIR).join(name))).unwrap();
                }
            }
            let mut lowered = config;
            lowered.segment.max_segment_bytes = 3 << 19;
            let mut cache = TailCache::new(1 << 20);
            let open = |cache: &mut TailCache| {
                block_on(PartitionLog::open(
                    fs.clone(),
                    DIR,
                    PARTITION,
                    lowered,
                    0,
                    cache,
                ))
                .unwrap()
            };
            let (mut log, recovery) = open(&mut cache);
            let what = format!("{size} bytes, recovery point: {point}, {recovery:?}");
            assert_eq!(recovery.raft_state.record.is_some(), point, "{what}");
            assert_eq!(log.committed_offset(), committed, "{what}");
            assert_eq!(log.segment_count(), segments, "{what}");
            assert!(read_everything(&mut log) == everything, "{what}");
            assert_eq!(log.damages(), [], "{what}");

            // The active segment is past the setting: the next append rolls.
            let mut batch = produced(4, 4000, 0, 1);
            block_on(log.append(&mut batch, Term::new(1), 0, &mut cache)).unwrap();
            block_on(log.commit(Instant::ZERO)).unwrap();
            assert_eq!(log.segment_count(), segments + 1, "{what}");
            assert_eq!(log.stats().rolls, 1, "{what}");
            let everything = [everything, batch].concat();
            assert!(read_everything(&mut log) == everything, "{what}");

            // And the segment sealed past the setting opens again.
            block_on(log.close(&mut cache)).unwrap();
            let (mut log, _) = open(&mut cache);
            assert!(read_everything(&mut log) == everything, "{what}");
            assert_eq!(log.damages(), [], "{what}");
        }
    }
}
