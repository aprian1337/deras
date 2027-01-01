// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Retention on the partition log: deleting old sealed segments by time and
//! size, never the active one, under an I/O budget, and surviving a crash
//! or a failure in the middle of a deletion (issue #83).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::path::Path;

use deras_io::mem::block_on;
use deras_io::{Fs, Instant};
use deras_proto::{Offset, Term};
use deras_storage::{
    FileKind, IoBudget, LogConfig, PartitionLog, RemovedSegment, Retained, Retention,
    RetentionReason, Roll, SEGMENT_DELETE_OPS, STATE_FILE_NAMES, SegmentCache, SegmentCacheConfig,
    StorageError, TailCache, parse_file_name,
};
use proptest::prelude::*;
use support::faulty::{Faulty, Op};
use support::{PARTITION, partition_fs, produced};

const DIR: &str = "p";
const T1: Term = Term::new(1);
/// No segments deleted.
const NOTHING: [RemovedSegment; 0] = [];

/// Small segments, so a few batches roll.
fn small() -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.index_interval_bytes = 300;
    config.segment.block_bytes = 512;
    config.segment.write_buffer_bytes = 1024;
    config.segment.preallocate_bytes = 2048;
    config.segment.max_segment_bytes = 8 * 1024;
    config.segment.limits.max_batch_len = 4096;
    config
}

/// A budget that never throttles.
fn unlimited() -> IoBudget {
    IoBudget::new(NonZeroU32::MAX, NonZeroU32::MAX)
}

fn ms(n: u64) -> Option<NonZeroU64> {
    NonZeroU64::new(n)
}

/// A batch as the model keeps it.
#[derive(Clone, Debug)]
struct Held {
    bytes: Vec<u8>,
    base: u64,
    next: u64,
    max_timestamp_ms: i64,
}

/// A log and the batches appended to it, each committed.
struct Fixture<S: Fs> {
    log: PartitionLog<S>,
    cache: TailCache,
    segments: SegmentCache,
    held: Vec<Held>,
}

fn segment_cache() -> SegmentCache {
    SegmentCache::new(SegmentCacheConfig::DEFAULT).unwrap()
}

impl<S: Fs> Fixture<S> {
    async fn create(fs: S, config: LogConfig) -> Self {
        let mut cache = TailCache::new(1 << 16);
        let log = PartitionLog::create(fs, DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        Self {
            log,
            cache,
            segments: segment_cache(),
            held: Vec::new(),
        }
    }

    /// Appends and commits a batch of `records` records of `value_len`
    /// bytes, the first stamped `first_ms` and each next `step_ms` later.
    async fn append(&mut self, records: usize, value_len: usize, first_ms: i64, step_ms: i64) {
        let mut batch = produced(records, value_len, first_ms, step_ms);
        let appended = self
            .log
            .append(&mut batch, T1, 0, &mut self.cache)
            .await
            .unwrap();
        self.log.commit(Instant::ZERO).await.unwrap();
        let last = step_ms * i64::try_from(records - 1).unwrap();
        self.held.push(Held {
            bytes: batch,
            base: appended.base_offset.get(),
            next: appended.last_offset.get() + 1,
            max_timestamp_ms: first_ms + last.max(0),
        });
    }

    /// Runs retention steps until one finds nothing due.
    async fn retain_all(&mut self, retention: &Retention, wall_ms: i64) -> Vec<RemovedSegment> {
        let mut budget = unlimited();
        let mut removed = Vec::new();
        for _ in 0..10_000 {
            match self
                .log
                .retain(retention, wall_ms, Instant::ZERO, &mut budget)
                .await
                .unwrap()
            {
                Retained::Done => return removed,
                Retained::Removed(segment) => removed.push(segment),
                Retained::Throttled { ready_at } => panic!("throttled until {ready_at:?}"),
                other => panic!("unexpected step {other:?}"),
            }
        }
        panic!("retention never finished");
    }

    /// Reads every committed batch from `from` on.
    async fn read_from(&mut self, from: Offset) -> Vec<u8> {
        let mut out = Vec::new();
        let mut next = from;
        for _ in 0..10_000 {
            let read = self
                .log
                .read(next, 1 << 20, &mut out, &mut self.cache, &mut self.segments)
                .await
                .unwrap();
            if read.count == 0 {
                return out;
            }
            next = read.next_offset;
        }
        panic!("reads never reached the committed offset");
    }

    /// The model's batches from `from` on.
    fn held_from(&self, from: u64) -> Vec<u8> {
        self.held
            .iter()
            .filter(|h| h.base >= from)
            .flat_map(|h| h.bytes.iter().copied())
            .collect()
    }
}

/// Base offsets of the segments in the partition directory, sorted.
async fn bases<S: Fs>(fs: &S) -> Vec<u64> {
    let mut bases: Vec<u64> = fs
        .list(Path::new(DIR))
        .await
        .unwrap()
        .iter()
        .filter_map(|n| parse_file_name(n.to_str()?))
        .filter(|&(_, kind)| kind == FileKind::Log)
        .map(|(base, _)| base.get())
        .collect();
    bases.sort_unstable();
    bases
}

/// Every segment file in the partition directory, sorted: the Raft state
/// files, which retention never touches, are left out.
async fn files<S: Fs>(fs: &S) -> Vec<String> {
    let mut names: Vec<String> = fs
        .list(Path::new(DIR))
        .await
        .unwrap()
        .iter()
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|n| !STATE_FILE_NAMES.contains(&n.as_str()))
        .collect();
    names.sort_unstable();
    names
}

/// What the model says about one segment: its offsets, batch bytes and
/// newest record.
#[derive(Clone, Copy, Debug)]
struct SegmentModel {
    base: u64,
    next: u64,
    bytes: u64,
    max_timestamp_ms: Option<i64>,
}

fn segment_models(held: &[Held], bases: &[u64], end: u64) -> Vec<SegmentModel> {
    bases
        .iter()
        .enumerate()
        .map(|(i, &base)| {
            let next = bases.get(i + 1).copied().unwrap_or(end);
            let inside = held.iter().filter(|h| h.base >= base && h.next <= next);
            let bytes = inside.clone().map(|h| h.bytes.len() as u64).sum();
            let max_timestamp_ms = inside.map(|h| h.max_timestamp_ms).max();
            SegmentModel {
                base,
                next,
                bytes,
                max_timestamp_ms,
            }
        })
        .collect()
}

/// A cut hides records at once, and their segments go whoever needs them.
#[test]
fn what_is_cut_is_gone_and_its_segments_follow() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..60 {
            f.append(3, 200, 1_000 + i, 1).await;
        }
        let before = bases(&fs).await;
        let at = |segment: usize| Offset::new(before[segment]);
        let inside = at(2).next().unwrap();
        assert!(!f.log.is_due(&Retention::UNLIMITED, 0));
        f.log.cut_to(inside);
        assert!(f.log.is_due(&Retention::UNLIMITED, 0));
        f.log.cut_to(at(1));
        assert_eq!(f.log.start_offset(), inside, "it only moves up");
        let error = f
            .log
            .read(at(2), 1, &mut Vec::new(), &mut f.cache, &mut f.segments)
            .await
            .unwrap_err();
        let start = inside;
        assert!(
            matches!(error, StorageError::OffsetOutOfRange { start: s, .. } if s == start),
            "{error}"
        );
        assert_ne!(f.read_from(inside).await, []);

        let removed = f
            .retain_all(&Retention::UNLIMITED.held_from(at(1)), 0)
            .await;
        assert_eq!(removed.len(), 2);
        assert!(removed.iter().all(|r| r.reason == RetentionReason::Cut));
        assert_eq!(removed[0].reason.as_str(), "cut");
        assert_eq!(bases(&fs).await[0], before[2]);
        assert_eq!(f.log.start_offset(), inside);

        // All of it goes, the active segment too, and writes go on after it.
        let end = f.log.next_offset();
        f.log.cut_to(end.next().unwrap());
        assert_eq!(f.log.start_offset(), end, "no further than what is written");
        f.retain_all(&Retention::UNLIMITED, 0).await;
        assert_eq!(bases(&fs).await, [end.get()]);
        assert_eq!(f.log.size_bytes(), 0);
        assert_eq!(f.retain_all(&Retention::UNLIMITED, 0).await, []);
        f.append(1, 10, 0, 1).await;
        assert_eq!(f.log.start_offset(), end);
        assert_eq!(f.log.next_offset(), end.next().unwrap());
    });
}

/// Nobody writes to a partition any more, and its last segment goes as well.
#[test]
fn an_idle_partition_ends_up_empty() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        f.append(3, 10, 1_000, 1).await;
        let day = Retention::new(ms(100), None);
        let written = f.retain_all(&day, i64::MAX).await;
        assert_eq!(written, [], "somebody writes to it");
        let day = day.quiet();
        assert_eq!(f.retain_all(&day, 1_102).await, []);
        assert_eq!(f.log.segment_count(), 1);
        let held = day.held_from(Offset::new(2));
        assert!(!f.log.is_due(&held, 1_103));
        assert_eq!(f.retain_all(&held, 1_103).await, [], "somebody needs it");
        let read = day.held_from(Offset::new(3));
        assert!(f.log.is_due(&read, 1_103));
        let removed = f.retain_all(&read, 1_103).await;
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].reason, RetentionReason::Time);
        assert_eq!(removed[0].next_offset, Offset::new(3));
        assert_eq!(bases(&fs).await, [3]);
        assert_eq!(f.retain_all(&day, i64::MAX).await, [], "nothing is left");
        // It opens as it was.
        let end = f.log.next_offset();
        drop(f);
        let mut cache = TailCache::new(1 << 16);
        let opened = PartitionLog::open(fs, DIR, PARTITION, small(), 0, &mut cache).await;
        let (log, _) = opened.unwrap();
        assert_eq!((log.start_offset(), log.next_offset()), (end, end));
    });
}

/// Records go once nobody needs them, and stay while somebody does, whatever
/// the limits say.
#[test]
fn readers_say_what_goes_and_what_stays() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..60 {
            f.append(3, 200, 1_000 + i, 1).await;
        }
        let before = bases(&fs).await;
        assert!(before.len() >= 6, "{} segments", before.len());
        let at = |segment: usize| Offset::new(before[segment]);

        // Done up to inside the third segment: the first two go.
        let done = Retention::UNLIMITED.done_below(at(2).next().unwrap());
        assert_eq!(f.retain_all(&done.held_from(at(1)), 0).await.len(), 1);
        let removed = f.retain_all(&done, 0).await;
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].reason, RetentionReason::Done);
        assert_eq!(removed[0].reason.as_str(), "done");
        assert_eq!(f.log.start_offset(), at(2));

        // A limit takes no segment with a record somebody needs.
        let least = Retention::new(None, ms(1));
        let need = at(4).next().unwrap();
        let removed = f.retain_all(&least.held_from(need), 0).await;
        assert!(removed.iter().all(|r| r.reason == RetentionReason::Size));
        assert_eq!(f.log.start_offset(), at(4));
        // The active segment stays though all of it is done.
        let end = f.log.next_offset();
        f.retain_all(&done.done_below(end), 0).await;
        assert_eq!(f.log.start_offset().get(), *before.last().unwrap());
    });
}

#[test]
fn size_retention_keeps_at_least_the_limit_and_deletes_whole_segments() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..60 {
            f.append(3, 200, 1_000 + i, 1).await;
        }
        let before = bases(&fs).await;
        assert!(before.len() >= 6, "{} segments", before.len());
        let total: u64 = f.held.iter().map(|h| h.bytes.len() as u64).sum();
        assert_eq!(f.log.size_bytes(), total, "only batch bytes count");

        let limit = total / 2;
        let retention = Retention::new(None, ms(limit));
        let removed = f.retain_all(&retention, 0).await;
        assert_ne!(removed, NOTHING);
        let after = bases(&fs).await;
        // Whole segments, oldest first.
        assert_eq!(after[..], before[removed.len()..]);
        for (segment, base) in removed.iter().zip(&before) {
            assert_eq!(segment.base_offset.get(), *base);
            assert_eq!(segment.reason, RetentionReason::Size);
            assert_eq!(segment.offsets(), segment.next_offset.get() - base);
        }
        let start = f.log.start_offset();
        assert_eq!(start, removed.last().unwrap().next_offset);
        // At least the limit is kept, and deleting the oldest segment left
        // would take the log below it.
        let kept = f.log.size_bytes();
        assert!(kept >= limit, "{kept} < {limit}");
        let models = segment_models(&f.held, &after, f.log.next_offset().get());
        assert!(kept - models[0].bytes < limit);
        assert_eq!(f.log.stats().removed_segments, removed.len() as u64);
        assert_eq!(f.log.stats().removed_bytes, total - kept);

        // Reads below the start offset name it; reads from it are intact.
        let mut out = Vec::new();
        let err = f
            .log
            .read(
                Offset::ZERO,
                1 << 20,
                &mut out,
                &mut f.cache,
                &mut f.segments,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::OffsetOutOfRange { offset, start: s, .. }
                if offset == Offset::ZERO && s == start),
            "{err}"
        );
        assert!(
            err.to_string()
                .contains(&format!("{start} (the earliest it still holds)")),
            "{err}"
        );
        assert_eq!(f.read_from(start).await, f.held_from(start.get()));
        // No index file is left behind.
        let names = files(&fs).await;
        assert_eq!(names.len(), after.len() * 3, "{names:?}");
    });
}

#[test]
fn the_active_segment_is_never_deleted_for_its_size() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..40 {
            f.append(2, 300, i, 1).await;
        }
        let retention = Retention::new(None, ms(1));
        let removed = f.retain_all(&retention, i64::MAX).await;
        assert_eq!(f.log.segment_count(), 1, "only the active segment is left");
        assert_eq!(bases(&fs).await.len(), 1);
        let start = f.log.start_offset();
        assert_eq!(start, removed.last().unwrap().next_offset);
        assert!(
            f.log.size_bytes() > 0,
            "the active segment keeps its batches"
        );
        assert_eq!(f.read_from(start).await, f.held_from(start.get()));
        // Appends carry on, and nothing more is due.
        f.append(1, 10, 0, 0).await;
        assert_eq!(f.retain_all(&retention, i64::MAX).await, NOTHING);
    });
}

/// A log that keeps little starts segments sooner, so that one segment does
/// not hold more than the limit; no retention makes them larger or older
/// than the log's settings.
#[test]
fn a_log_rolls_as_often_as_its_retention_needs() {
    block_on(async {
        let mut f = Fixture::create(partition_fs(), LogConfig::default()).await;
        let mut roll = Roll::of(&LogConfig::default());
        // Exactly three batches after the header.
        let batch = u32::try_from(produced(1, 900, 0, 0).len()).unwrap();
        (roll.bytes, roll.ms) = (4096 + 3 * batch, 1000);
        f.log.roll_at(roll);
        for _ in 0..3 {
            f.append(1, 900, 0, 0).await;
        }
        assert_eq!(f.log.segment_count(), 1, "three fit");
        f.append(1, 900, 0, 0).await;
        assert_eq!(f.log.segment_count(), 2);

        // By age, counted from the segment's creation.
        let mut at = async |wall_ms| {
            let mut batch = produced(1, 10, 0, 0);
            let appended = f.log.append(&mut batch, T1, wall_ms, &mut f.cache).await;
            appended.unwrap();
            f.log.commit(Instant::ZERO).await.unwrap();
            f.log.segment_count()
        };
        assert_eq!(at(999).await, 2);
        assert_eq!(at(1000).await, 3);
        assert_eq!(at(1999).await, 3);

        let mut f = Fixture::create(partition_fs(), small()).await;
        (roll.bytes, roll.ms) = (u32::MAX, u64::MAX);
        f.log.roll_at(roll);
        for _ in 0..20 {
            f.append(1, 900, 0, 0).await;
        }
        assert!(f.log.segment_count() > 2, "the settings still hold");
    });
}

/// The bounds of the share of the limits that one segment holds.
#[test]
fn a_segment_holds_an_eighth_of_what_is_kept_within_bounds() {
    let config = LogConfig::default();
    let roll = |time, bytes| {
        let roll = Retention::new(ms(time), ms(bytes)).roll(&config);
        (roll.ms, roll.bytes)
    };
    let (minute, mib) = (60_000, 1 << 20);
    assert_eq!(roll(8 * minute - 1, 128 * mib - 1), (minute, 16 << 20));
    assert_eq!(
        roll(8 * minute + 8, 128 * mib + 8),
        (minute + 1, (16 << 20) + 1)
    );
    assert_eq!(roll(u64::MAX, u64::MAX), (config.segment_ms, 1 << 30));
}

#[test]
fn the_newest_sealed_segment_goes_while_the_active_one_waits_for_a_commit() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        // A batch of 3 KiB leaves too little room for a second in a segment,
        // so each append rolls.
        while f.log.segment_count() < 3 {
            f.append(1, 3000, 0, 0).await;
        }
        // Appended but not committed: the roll it makes commits everything
        // before it, so the newest sealed segment ends at the committed
        // offset and the active one holds only this batch.
        let mut batch = produced(1, 3000, 0, 0);
        let appended = f.log.append(&mut batch, T1, 0, &mut f.cache).await.unwrap();
        let committed = f.log.committed_offset();
        assert_eq!(committed, appended.base_offset);
        let retention = Retention::new(None, ms(1));
        let removed = f.retain_all(&retention, 0).await;
        assert_eq!(removed.last().map(|r| r.next_offset), Some(committed));
        assert_eq!(f.log.segment_count(), 1);
        assert_eq!(f.log.start_offset(), committed);
        assert_eq!(f.read_from(committed).await, Vec::<u8>::new());
        f.log.commit(Instant::ZERO).await.unwrap();
        assert_eq!(f.read_from(committed).await, batch);
    });
}

#[test]
fn time_retention_goes_by_each_segments_newest_record() {
    let fs = partition_fs();
    block_on(async {
        let mut config = small();
        // One index entry per segment, so the newest record of a segment
        // sits in batches after its last entry and must be read.
        config.segment.index_interval_bytes = 1 << 20;
        let mut f = Fixture::create(fs.clone(), config).await;
        // Timestamps grow by 10 a batch, except that one batch, late in the
        // log, carries an old producer timestamp, and one early batch
        // carries a late one.
        for i in 0..60_i64 {
            let first_ms = match i {
                5 => 5_000,
                40 => 0,
                _ => i * 10,
            };
            f.append(2, 250, first_ms, 1).await;
        }
        let segments = bases(&fs).await;
        let models = segment_models(&f.held, &segments, f.log.next_offset().get());
        let late = models
            .iter()
            .position(|m| m.base <= f.held[5].base && f.held[5].base < m.next)
            .unwrap();
        assert!(
            late + 2 < models.len(),
            "the late batch is in an old segment"
        );

        assert_ne!(
            models[late].base, f.held[5].base,
            "the late record is not on the segment's index entry"
        );
        // Everything is older than 1 ms at wall time 5,000 except the late
        // batch, stamped 5,000 and 5,001: deleting stops at its segment,
        // and keeps the newer segments after it.
        let retention = Retention::new(ms(1), None);
        let removed = f.retain_all(&retention, 5_000).await;
        assert_eq!(removed.len(), late, "stops at the late record");
        assert!(removed.iter().all(|r| r.reason == RetentionReason::Time));
        assert_eq!(f.log.start_offset().get(), models[late].base);

        // Once the clock passes its newest record, 5,001, by more than the
        // limit, every segment goes, the active one last.
        let retention = retention.quiet();
        assert_eq!(f.retain_all(&retention, 5_002).await, NOTHING);
        let removed = f.retain_all(&retention, 5_003).await;
        assert_eq!(removed.len(), models.len() - late);
        assert_eq!(f.log.segment_count(), 1);
        assert_eq!(f.log.size_bytes(), 0);

        // The limit is strict: a segment exactly as old as the limit stays.
        let retention = Retention::new(ms(10_000), None);
        let fs = partition_fs();
        let mut f = Fixture::create(fs.clone(), config).await;
        for _ in 0..40 {
            f.append(2, 250, 0, 0).await;
        }
        assert_eq!(f.retain_all(&retention, 10_000).await, NOTHING);
        assert_ne!(f.retain_all(&retention, 10_001).await, NOTHING);
    });
}

#[test]
fn size_and_time_together_delete_what_either_rule_makes_due() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..60_i64 {
            f.append(2, 250, i * 100, 1).await;
        }
        let segments = bases(&fs).await;
        let models = segment_models(&f.held, &segments, f.log.next_offset().get());
        // Time alone would delete the first two segments; size alone keeps
        // the newest half.
        let wall = models[1].max_timestamp_ms.unwrap() + 1_001;
        let total = f.log.size_bytes();
        let retention = Retention::new(ms(1_000), ms(total / 2));
        let removed = f.retain_all(&retention, wall).await;
        let by_size = removed
            .iter()
            .filter(|r| r.reason == RetentionReason::Size)
            .count();
        assert!(by_size >= 2, "size went further than time: {removed:?}");
        assert!(f.log.size_bytes() >= total / 2);
    });
}

#[test]
fn retention_with_no_limit_keeps_everything() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..40 {
            f.append(2, 300, i, 1).await;
        }
        let before = files(&fs).await;
        assert_eq!(f.retain_all(&Retention::UNLIMITED, i64::MAX).await, NOTHING);
        assert_eq!(files(&fs).await, before);
        assert_eq!(f.read_from(Offset::ZERO).await, f.held_from(0));
    });
}

#[test]
fn the_budget_throttles_deletions_and_charges_only_for_them() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..60 {
            f.append(3, 200, i, 1).await;
        }
        let retention = Retention::new(ms(1), None);
        // Room for one deletion at once, then one every 40 ms.
        let mut budget = IoBudget::new(
            NonZeroU32::new(100).unwrap(),
            NonZeroU32::new(SEGMENT_DELETE_OPS).unwrap(),
        );
        let t0 = Instant::ZERO.saturating_add(Duration::from_secs(10));
        let first = f
            .log
            .retain(&retention, i64::MAX, t0, &mut budget)
            .await
            .unwrap();
        assert!(matches!(first, Retained::Removed(_)), "{first:?}");
        let segments = f.log.segment_count();
        let second = f
            .log
            .retain(&retention, i64::MAX, t0, &mut budget)
            .await
            .unwrap();
        let ready_at = t0.saturating_add(Duration::from_millis(40));
        assert_eq!(second, Retained::Throttled { ready_at });
        assert_eq!(
            f.log.segment_count(),
            segments,
            "a throttled step deletes nothing"
        );
        let third = f
            .log
            .retain(&retention, i64::MAX, ready_at, &mut budget)
            .await
            .unwrap();
        assert!(matches!(third, Retained::Removed(_)), "{third:?}");

        // A step with nothing due costs nothing.
        let mut budget = IoBudget::new(NonZeroU32::MIN, NonZeroU32::MIN);
        let keep = Retention::UNLIMITED;
        for _ in 0..3 {
            let step = f
                .log
                .retain(&keep, i64::MAX, t0, &mut budget)
                .await
                .unwrap();
            assert_eq!(step, Retained::Done);
        }
        assert_eq!(budget.try_take(t0, 1), Ok(()));
    });
}

#[test]
fn a_reopened_log_starts_after_the_deleted_segments() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..50 {
            f.append(3, 200, i, 1).await;
        }
        let total = f.log.size_bytes();
        let removed = f.retain_all(&Retention::new(None, ms(total / 3)), 0).await;
        let start = f.log.start_offset();
        assert_ne!(removed, NOTHING);
        f.log.close(&mut f.cache).await.unwrap();
        fs.crash();

        let mut cache = TailCache::new(1 << 16);
        let (log, recovery) =
            PartitionLog::open(fs.clone(), DIR, PARTITION, small(), 0, &mut cache)
                .await
                .unwrap();
        assert_eq!(log.start_offset(), start, "a synced deletion stays deleted");
        assert_eq!(recovery.segments, bases(&fs).await.len());
        let mut f = Fixture {
            log,
            cache,
            segments: segment_cache(),
            held: f.held,
        };
        assert_eq!(f.read_from(start).await, f.held_from(start.get()));
        // Appends and retention carry on from there.
        f.append(1, 10, 0, 0).await;
        let more = f.retain_all(&Retention::new(None, ms(1)), 0).await;
        assert_eq!(more.first().map(|r| r.base_offset), Some(start));
    });
}

/// A crash at every point of a deletion leaves a log that opens, starts at
/// a segment boundary at or after where it started, and holds every batch
/// from its start offset on.
#[test]
fn a_crash_at_any_point_of_a_deletion_leaves_a_log_that_opens() {
    for changes in 0..6 {
        for keep_unsynced in [false, true] {
            let fs = partition_fs();
            block_on(async {
                let mut f = Fixture::create(fs.clone(), small()).await;
                for i in 0..30 {
                    f.append(3, 200, i, 1).await;
                }
                let before = bases(&fs).await;
                fs.faults().halt_after(changes);
                let mut budget = unlimited();
                let step = f
                    .log
                    .retain(
                        &Retention::new(ms(1), None),
                        i64::MAX,
                        Instant::ZERO,
                        &mut budget,
                    )
                    .await;
                drop(f.log);
                fs.crash_with(1, || keep_unsynced);

                let mut cache = TailCache::new(1 << 16);
                let (log, _) =
                    PartitionLog::open(fs.clone(), DIR, PARTITION, small(), 0, &mut cache)
                        .await
                        .unwrap_or_else(|e| panic!("after {changes} changes: {e}"));
                let start = log.start_offset().get();
                assert!(
                    start == before[0] || start == before[1],
                    "after {changes} changes the log starts at {start}"
                );
                if step.is_ok() {
                    assert_eq!(start, before[1], "a finished deletion is synced");
                }
                // No orphan index file survives an open.
                let names = files(&fs).await;
                assert_eq!(names.len(), bases(&fs).await.len() * 3, "{names:?}");
                let mut f = Fixture {
                    log,
                    cache,
                    segments: segment_cache(),
                    held: f.held,
                };
                assert_eq!(
                    f.read_from(Offset::new(start)).await,
                    f.held_from(start),
                    "after {changes} changes"
                );
            });
        }
    }
}

#[test]
fn a_failed_directory_sync_poisons_the_log() {
    let fs = Faulty::default();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..30 {
            f.append(3, 200, i, 1).await;
        }
        fs.fail(Op::SyncDir, "");
        let mut budget = unlimited();
        let err = f
            .log
            .retain(
                &Retention::new(ms(1), None),
                i64::MAX,
                Instant::ZERO,
                &mut budget,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, StorageError::Io { .. }), "{err}");
        assert!(f.log.is_poisoned());
        let mut out = Vec::new();
        let read = f
            .log
            .read(
                f.log.start_offset(),
                1,
                &mut out,
                &mut f.cache,
                &mut f.segments,
            )
            .await;
        assert!(matches!(read, Err(StorageError::Poisoned)), "{read:?}");
        let again = f
            .log
            .retain(
                &Retention::new(ms(1), None),
                i64::MAX,
                Instant::ZERO,
                &mut budget,
            )
            .await;
        assert!(matches!(again, Err(StorageError::Poisoned)), "{again:?}");

        // Opening again recovers: the deleted segment stays deleted.
        drop(f.log);
        let mut cache = TailCache::new(1 << 16);
        let (log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, small(), 0, &mut cache)
            .await
            .unwrap();
        let start = log.start_offset();
        assert!(start > Offset::ZERO);
        let mut f = Fixture {
            log,
            cache,
            segments: segment_cache(),
            held: f.held,
        };
        assert_eq!(f.read_from(start).await, f.held_from(start.get()));
    });
}

#[test]
fn a_segment_whose_log_file_is_already_gone_is_still_deleted() {
    let fs = partition_fs();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), small()).await;
        for i in 0..30 {
            f.append(3, 200, i, 1).await;
        }
        let first = bases(&fs).await[0];
        let name = deras_storage::file_name(Offset::new(first), FileKind::Log);
        fs.remove(&Path::new(DIR).join(name)).await.unwrap();
        let removed = f.retain_all(&Retention::new(None, ms(1)), 0).await;
        assert_eq!(removed[0].base_offset.get(), first);
        assert_eq!(files(&fs).await.len(), 3, "only the active segment's files");
    });
}

/// One batch a property test appends: records, value bytes, and the
/// timestamp of its first record, which may go back in time.
fn batch() -> impl Strategy<Value = (usize, usize, i64)> {
    (1usize..5, 0usize..600, 0i64..20_000)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Whatever the batches and the policy, retention deletes a prefix of
    /// the sealed segments, each one due when it was deleted; the oldest
    /// segment left is not due; the active segment goes only by time and
    /// after all others; and every batch
    /// from the new start offset on reads back unchanged.
    #[test]
    fn retained_data_always_satisfies_the_policy(
        batches in prop::collection::vec(batch(), 1..120),
        limit_ms in prop::option::of(1u64..20_000),
        limit_bytes in prop::option::of(1u64..40_000),
        wall_ms in 0i64..40_000,
    ) {
        let fs = partition_fs();
        block_on(async {
            let mut f = Fixture::create(fs.clone(), small()).await;
            for &(records, value_len, first_ms) in &batches {
                f.append(records, value_len, first_ms, 1).await;
            }
            let before = bases(&fs).await;
            let end = f.log.next_offset().get();
            let models = segment_models(&f.held, &before, end);
            let retention = Retention::new(limit_ms.and_then(NonZeroU64::new), limit_bytes.and_then(NonZeroU64::new));
            let removed = f.retain_all(&retention, wall_ms).await;

            // A prefix, with the active segment only if it is too old.
            let all_gone = removed.len() == models.len();
            if all_gone {
                prop_assert_eq!(removed[models.len() - 1].reason, RetentionReason::Time);
                prop_assert_eq!(&bases(&fs).await[..], &[end]);
                prop_assert_eq!(f.log.start_offset().get(), end);
            }
            let mut total: u64 = models.iter().map(|m| m.bytes).sum();
            for (segment, model) in removed.iter().zip(&models) {
                prop_assert_eq!(segment.base_offset.get(), model.base);
                prop_assert_eq!(segment.next_offset.get(), model.next);
                prop_assert_eq!(segment.bytes, model.bytes);
                // Due when deleted, for the reason given.
                let by_size = retention.over_size(total, model.bytes);
                let by_time = model
                    .max_timestamp_ms
                    .is_none_or(|ts| retention.expired(ts, wall_ms));
                match segment.reason {
                    RetentionReason::Size => prop_assert!(by_size),
                    RetentionReason::Time => prop_assert!(by_time && !by_size),
                    _ => prop_assert!(false, "unknown reason"),
                }
                total -= model.bytes;
            }
            prop_assert_eq!(f.log.size_bytes(), total);
            let kept = &models[removed.len()..];
            if all_gone {
                return Ok(());
            }
            prop_assert_eq!(&bases(&fs).await[..], &before[removed.len()..]);
            // The oldest segment left is the active one or not due.
            if kept.len() > 1 {
                let oldest = kept[0];
                prop_assert!(!retention.over_size(total, oldest.bytes));
                prop_assert!(
                    !oldest
                        .max_timestamp_ms
                        .is_none_or(|ts| retention.expired(ts, wall_ms))
                        || retention.ms.is_none()
                );
            }
            // Nothing newer was removed: every batch from the start is there.
            let start = f.log.start_offset();
            prop_assert_eq!(start.get(), kept[0].base);
            prop_assert_eq!(f.read_from(start).await, f.held_from(start.get()));
            Ok(())
        })?;
    }
}

/// A full disk can leave the log with no active segment: the roll sealed
/// the newest one but found no room for the next. That sealed segment then
/// holds where the log ends, so retention keeps it, and a restart still
/// knows the next offset.
#[test]
fn the_last_segment_stays_while_a_full_disk_keeps_the_next_one_unborn() {
    let fs = partition_fs();
    let config = small();
    block_on(async {
        let mut f = Fixture::create(fs.clone(), config).await;
        for _ in 0..12 {
            f.append(4, 300, 0, 0).await;
        }
        assert!(f.log.segment_count() >= 3, "{}", f.log.segment_count());
        let next = f.log.next_offset();
        // Old enough to roll; the seal fits, the next segment's header
        // does not.
        let later = i64::try_from(config.segment_ms).unwrap();
        fs.set_capacity(Some(fs.used_bytes()));
        let mut batch = produced(1, 10, later, 0);
        let error = f
            .log
            .append(&mut batch, T1, later, &mut f.cache)
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::DiskFull { .. }), "{error}");
        assert_eq!(f.log.next_offset(), next);

        // Every segment is sealed and over the limits; the newest stays.
        let removed = f.retain_all(&Retention::new(ms(1), ms(1)), i64::MAX).await;
        assert_ne!(removed, NOTHING);
        assert_eq!(f.log.segment_count(), 1);
        assert!(f.log.start_offset() < next);
        assert_eq!(f.log.next_offset(), next);
        assert_eq!(bases(&fs).await.len(), 1);

        // After a restart the log goes on from the same offset.
        drop(f.log);
        fs.set_capacity(None);
        let mut cache = TailCache::new(1 << 16);
        let (mut log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        assert_eq!(log.next_offset(), next);
        let appended = log.append(&mut batch, T1, later, &mut cache).await.unwrap();
        assert_eq!(appended.base_offset, next);
    });
}
