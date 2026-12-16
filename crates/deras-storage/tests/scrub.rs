// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The background scrubber: it reads every sealed segment a little at a
//! time and reports damage before a read finds it (issue #80).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant};
use deras_proto::{Offset, Term};
use deras_storage::{
    Damage, FileKind, LogConfig, PartitionLog, StorageError, TailCache, file_name,
};
use support::{PARTITION, partition_fs, produced, segment_cache};

const DIR: &str = "p";
/// Each call's budget.
const STEP: u64 = 64 * 1024;
/// The largest batch the tests write, about 16 KiB.
const BATCH: u64 = 17 * 1024;

fn config() -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.max_segment_bytes = 1 << 20;
    config.segment.limits.max_batch_len = 64 * 1024;
    config
}

/// A log of several sealed segments, closed and opened again, so no
/// sealed segment has been read.
fn sealed_log(fs: &MemFs) -> PartitionLog<MemFs> {
    let mut cache = TailCache::new(1 << 20);
    let mut log = block_on(PartitionLog::create(
        fs.clone(),
        DIR,
        PARTITION,
        config(),
        0,
        &mut cache,
    ))
    .unwrap();
    for wall in 0..300 {
        let mut batch = produced(4, 4000, wall, 1);
        block_on(log.append(&mut batch, Term::new(1), wall, &mut cache)).unwrap();
        block_on(log.commit(Instant::ZERO)).unwrap();
    }
    assert!(log.segment_count() >= 4);
    block_on(log.close(&mut cache)).unwrap();
    let (log, _) = block_on(PartitionLog::open(
        fs.clone(),
        DIR,
        PARTITION,
        config(),
        0,
        &mut cache,
    ))
    .unwrap();
    log
}

/// The base offsets of the segments, oldest first.
fn bases(fs: &MemFs) -> Vec<u64> {
    let mut bases: Vec<u64> = block_on(fs.list(Path::new(DIR)))
        .unwrap()
        .iter()
        .filter_map(|n| n.to_str()?.strip_suffix(".log")?.parse().ok())
        .collect();
    bases.sort_unstable();
    bases
}

/// The size of the log file of the segment at `base`.
fn log_len(fs: &MemFs, base: u64) -> u64 {
    let path = Path::new(DIR).join(file_name(Offset::new(base), FileKind::Log));
    let file = block_on(fs.open(&path, deras_io::OpenMode::Existing)).unwrap();
    block_on(deras_io::File::size(&file)).unwrap()
}

/// The bytes of batches in every segment: each log file less its header,
/// and the seal trailer of each sealed one. The log was opened again after
/// a close, so the active log ends at its last batch.
fn batch_bytes(fs: &MemFs) -> u64 {
    let bases = bases(fs);
    let newest = bases.len() - 1;
    bases
        .iter()
        .enumerate()
        .map(|(i, &base)| log_len(fs, base) - 4096 - if i == newest { 0 } else { 64 })
        .sum()
}

/// Scrubs until a pass finishes; returns the bytes checked and the calls.
fn pass(log: &mut PartitionLog<MemFs>) -> (u64, usize) {
    let mut bytes = 0;
    for calls in 1..10_000 {
        let done = block_on(log.scrub(STEP)).unwrap();
        assert!(done.bytes <= STEP + BATCH, "{done:?}");
        bytes += done.bytes;
        if done.pass_finished {
            return (bytes, calls);
        }
    }
    panic!("the pass never finished");
}

#[test]
fn a_pass_checks_every_batch_within_its_budget() {
    let fs = partition_fs();
    let mut log = sealed_log(&fs);
    let expected = batch_bytes(&fs);
    let (bytes, calls) = pass(&mut log);
    assert_eq!(bytes, expected);
    assert!(calls as u64 >= expected / (STEP + BATCH), "{calls} calls");
    assert_eq!(log.damages(), Vec::<Damage>::new());
    let stats = log.stats();
    assert_eq!(stats.scrubbed_bytes, expected);
    assert_eq!(stats.scrub_passes, 1);
    let sealed = bases(&fs).len() as u64 - 1;
    assert_eq!(stats.sealed_opened, sealed);
    // A pass leaves no segment open, so it keeps no index in memory: the
    // next pass opens each sealed segment again and reads the same.
    let (again, _) = pass(&mut log);
    assert_eq!(again, expected);
    assert_eq!(log.stats().sealed_opened, 2 * sealed);
}

#[test]
fn the_scrubber_finds_damage_in_a_sealed_segment_before_a_read_does() {
    finds_damage(|bases| bases[1]);
}

#[test]
fn the_scrubber_finds_damage_in_the_active_segment_before_a_read_does() {
    finds_damage(|bases| bases[bases.len() - 1]);
}

/// Flips a bit in the middle of the segment `pick` chooses from the base
/// offsets, oldest first, and checks that a scrub pass finds it, that reads
/// refuse it and serve the rest, and that the next pass finds nothing new.
fn finds_damage(pick: impl Fn(&[u64]) -> u64) {
    let fs = partition_fs();
    let mut log = sealed_log(&fs);
    let committed = log.committed_offset();
    let segment = pick(&bases(&fs));
    // A bit flips in a batch that nothing has read since the open.
    let flipped = Path::new(DIR).join(file_name(Offset::new(segment), FileKind::Log));
    let at = 4096 + (log_len(&fs, segment) - 4096) / 2;
    assert!(fs.faults().flip_bit(&flipped, at, 2));
    let mut found = 0;
    loop {
        let done = block_on(log.scrub(STEP)).unwrap();
        found += done.damages;
        if done.pass_finished {
            break;
        }
    }
    assert_eq!(found, 1);
    let damages = log.damages();
    assert_eq!(damages.len(), 1);
    let damage = damages[0];
    assert_eq!(damage.segment, Offset::new(segment));
    // Reads refuse the damage, and everything else reads back.
    let mut cache = TailCache::new(1 << 20);
    let mut out = Vec::new();
    let err = block_on(log.read(
        damage.first,
        1 << 20,
        &mut out,
        &mut cache,
        &mut segment_cache(64),
    ))
    .unwrap_err();
    assert!(
        matches!(&err, StorageError::Damaged(d) if **d == damage),
        "{err}"
    );
    let mut from = Offset::ZERO;
    while from < committed {
        if from == damage.first {
            from = damage.resume;
            continue;
        }
        let read = block_on(log.read(from, 1 << 20, &mut out, &mut cache, &mut segment_cache(64)))
            .unwrap();
        assert!(read.count > 0);
        from = read.next_offset;
    }
    assert_eq!(from, committed);
    // The next pass finds nothing new.
    loop {
        let done = block_on(log.scrub(STEP)).unwrap();
        assert_eq!(done.damages, 0);
        if done.pass_finished {
            break;
        }
    }
}

#[test]
fn a_scrub_stops_at_its_budget_and_keeps_open_what_a_read_opened() {
    let fs = partition_fs();
    let mut log = sealed_log(&fs);
    let mut cache = TailCache::new(1 << 20);
    let mut out = Vec::new();
    // A read opens the oldest segment; a budget of its first batch is used
    // up exactly by that batch, so the call stops there.
    let first = block_on(log.read(
        Offset::ZERO,
        1,
        &mut out,
        &mut cache,
        &mut segment_cache(64),
    ))
    .unwrap();
    assert_eq!(log.stats().sealed_opened, 1);
    let budget = first.bytes as u64;
    let done = block_on(log.scrub(budget)).unwrap();
    assert_eq!((done.bytes, done.pass_finished), (budget, false));
    // The scrub closes only the segments it opened itself, so the next
    // read of the oldest segment needs no open.
    pass(&mut log);
    let sealed = bases(&fs).len() as u64 - 1;
    assert_eq!(log.stats().sealed_opened, sealed);
    block_on(log.read(
        Offset::ZERO,
        1,
        &mut out,
        &mut cache,
        &mut segment_cache(64),
    ))
    .unwrap();
    assert_eq!(log.stats().sealed_opened, sealed);
}

#[test]
fn a_scrub_whose_budget_ends_with_a_segment_closes_it() {
    let fs = partition_fs();
    let mut log = sealed_log(&fs);
    let mut cache = TailCache::new(1 << 20);
    // A budget of exactly the oldest segment's batches: the scrub opens it,
    // checks all of it, and closes it again as finished.
    let budget = log_len(&fs, bases(&fs)[0]) - 4096 - 64;
    let done = block_on(log.scrub(budget)).unwrap();
    assert_eq!((done.bytes, done.pass_finished), (budget, false));
    assert_eq!(log.stats().sealed_opened, 1);
    let mut out = Vec::new();
    block_on(log.read(
        Offset::ZERO,
        1,
        &mut out,
        &mut cache,
        &mut segment_cache(64),
    ))
    .unwrap();
    assert_eq!(log.stats().sealed_opened, 2);
}
