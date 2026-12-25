// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Segments on the in-memory file system: lookups against a linear scan,
//! sealing and reopening, refused appends, faults and corruption.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

mod support;

use std::io;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, OpenMode};
use deras_proto::batch::{BatchError, Link, MIN_BATCH_LEN};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    ActiveSegment, AppendError, BatchLocation, Corruption, Damage, FileKind, HeaderError, Position,
    SEAL_LEN, SEGMENT_HEADER_LEN, SealError, SealedSegment, SegmentConfig, SegmentHeader,
    StorageError, Synced, file_name,
};
use proptest::prelude::*;
use support::faulty::{Faulty, Op};
use support::{
    Chain, PARTITION, Spec, Written, check, partition_fs, raw_batch, reseal_index, seal_trailer,
};

const DIR: &str = "p";

fn spec(records: usize, value_len: usize, max_timestamp_ms: i64) -> Spec {
    Spec {
        records,
        value_len,
        max_timestamp_ms,
        term: Term::new(1),
    }
}

fn config(interval: u32, block: u32, buffer_blocks: u32, prealloc_blocks: u32) -> SegmentConfig {
    let mut config = SegmentConfig::default();
    config.index_interval_bytes = interval;
    config.block_bytes = block;
    config.write_buffer_bytes = block * buffer_blocks;
    config.preallocate_bytes = block * prealloc_blocks;
    config
}

fn small() -> SegmentConfig {
    config(256, 512, 2, 4)
}

fn header(base: Offset) -> SegmentHeader {
    SegmentHeader::new(PARTITION, base, Link::genesis(PARTITION), 1_700_000_000_000)
}

async fn create(
    fs: &MemFs,
    base: Offset,
    config: SegmentConfig,
) -> ActiveSegment<deras_io::mem::MemFile> {
    ActiveSegment::create(fs, Path::new(DIR), header(base), config)
        .await
        .unwrap()
}

async fn open(
    fs: &MemFs,
    base: Offset,
    config: SegmentConfig,
) -> Result<SealedSegment<deras_io::mem::MemFile>, StorageError> {
    SealedSegment::open(fs, Path::new(DIR), PARTITION, base, config).await
}

async fn file(fs: &MemFs, base: Offset, kind: FileKind) -> deras_io::mem::MemFile {
    fs.open(
        &Path::new(DIR).join(file_name(base, kind)),
        OpenMode::Existing,
    )
    .await
    .unwrap()
}

/// Appends `specs` and returns the model, flushing where `flush` says.
async fn fill<F: File>(
    segment: &mut ActiveSegment<F>,
    chain: &mut Chain,
    specs: &[(Spec, bool)],
) -> Vec<Written> {
    let mut model = Vec::new();
    for &(spec, flush) in specs {
        let written = chain.next(spec);
        let appended = segment.append(&written.bytes).await.unwrap();
        assert!(!segment.is_poisoned());
        assert_eq!(appended.position, Position::new(written.position));
        assert_eq!(
            (appended.base_offset, appended.last_offset),
            (written.base, written.last)
        );
        model.push(written);
        if flush {
            segment.flush().await.unwrap();
        }
    }
    model
}

/// The part of `model` an active segment shows after its last flush.
fn visible<'a>(
    segment: &ActiveSegment<deras_io::mem::MemFile>,
    model: &'a [Written],
) -> &'a [Written] {
    let end = segment.visible_end().get();
    let n = model.iter().take_while(|w| w.position < end).count();
    &model[..n]
}

fn arb_config() -> impl Strategy<Value = SegmentConfig> {
    (
        prop_oneof![Just(1u32), Just(128), Just(1024), Just(4096)],
        prop_oneof![Just(512u32), Just(4096)],
        1u32..4,
        1u32..8,
    )
        .prop_map(|(interval, block, buffer, prealloc)| config(interval, block, buffer, prealloc))
}

fn arb_batches() -> impl Strategy<Value = Vec<(usize, usize, i64, bool)>> {
    prop::collection::vec((1usize..6, 0usize..700, -40i64..120, any::<bool>()), 0..48)
}

proptest! {
    // Integration tests have no source file to keep regressions beside;
    // a failure prints its seed instead.
    #![proptest_config(ProptestConfig {
        cases: 96,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// Offset and time lookups agree with a linear scan: while active, at
    /// every flush; after sealing; and after opening the sealed files.
    #[test]
    fn lookups_agree_with_a_linear_scan(
        config in arb_config(),
        base in 0u64..1 << 40,
        batches in arb_batches(),
    ) {
        let fs = partition_fs();
        block_on(async {
            let base = Offset::new(base);
            let mut segment = create(&fs, base, config).await;
            let mut chain = Chain::new(base, Link::genesis(PARTITION));
            let mut model = Vec::new();
            let mut ts = 1_700_000_000_000;
            for (records, value_len, jitter, flush) in batches {
                ts += jitter;
                model.extend(fill(&mut segment, &mut chain, &[(spec(records, value_len, ts), false)]).await);
                if flush {
                    segment.flush().await.unwrap();
                    let shown = visible(&segment, &model).to_vec();
                    check(&mut segment, base, &shown).await;
                }
            }
            let shown = visible(&segment, &model).to_vec();
            check(&mut segment, base, &shown).await;
            let mut sealed = segment.seal().await.unwrap();
            assert_eq!(sealed.next_offset(), chain.next);
            assert_eq!(sealed.last_link(), chain.link);
            check(&mut sealed, base, &model).await;
            drop(sealed);
            let mut opened = open(&fs, base, config).await.unwrap();
            assert!(!opened.index_rebuilt());
            assert_eq!((opened.next_offset(), opened.last_link()), (chain.next, chain.link));
            check(&mut opened, base, &model).await;
        });
    }

    /// Indexes rebuilt from the log equal the ones written while appending.
    #[test]
    fn rebuilt_indexes_answer_like_written_ones(config in arb_config(), batches in arb_batches()) {
        let fs = partition_fs();
        block_on(async {
            let mut segment = create(&fs, Offset::ZERO, config).await;
            let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
            let specs: Vec<_> = batches
                .iter()
                .scan(0i64, |ts, &(records, len, jitter, _)| {
                    *ts += jitter;
                    Some((spec(records, len, *ts), false))
                })
                .collect();
            let model = fill(&mut segment, &mut chain, &specs).await;
            drop(segment.seal().await.unwrap());
            let idx = file(&fs, Offset::ZERO, FileKind::OffsetIndex).await;
            let tix = file(&fs, Offset::ZERO, FileKind::TimeIndex).await;
            let idx_len = idx.size().await.unwrap();
            let tix_len = tix.size().await.unwrap();
            idx.set_len(0).await.unwrap();
            let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
            assert!(opened.index_rebuilt());
            check(&mut opened, Offset::ZERO, &model).await;
            // The rebuilt files are written back, byte for byte as sealed.
            assert_eq!(idx.size().await.unwrap(), idx_len);
            assert_eq!(tix.size().await.unwrap(), tix_len);
            let again = open(&fs, Offset::ZERO, config).await.unwrap();
            assert!(!again.index_rebuilt());
        });
    }

    /// With several batches damaged, by a changed byte or by a copy of
    /// another batch written over them, and lookups made in any order, a
    /// sealed segment never gives a wrong answer; the damages it records
    /// are whole batches that do not overlap, each starting at a damaged
    /// batch; and an intact batch counts as damage only if nothing intact
    /// joins it to the next place known to be right.
    #[test]
    fn lookups_around_several_damages_never_give_a_wrong_answer(
        interval in prop_oneof![Just(1u32), Just(600), Just(2000), Just(1 << 20)],
        batches in prop::collection::vec((1usize..4, 60usize..400), 2..20),
        damages in prop::collection::vec((any::<prop::sample::Index>(), any::<Option<prop::sample::Index>>()), 1..5),
        rebuild in any::<bool>(),
        order in any::<u64>(),
    ) {
        let fs = partition_fs();
        let config = config(interval, 512, 2, 4);
        block_on(async {
            let base = Offset::new(1000);
            let mut segment = create(&fs, base, config).await;
            let mut chain = Chain::new(base, Link::genesis(PARTITION));
            let specs: Vec<_> = batches
                .iter()
                .enumerate()
                .map(|(i, &(records, len))| (spec(records, len, i64::try_from(i).unwrap()), false))
                .collect();
            let model = fill(&mut segment, &mut chain, &specs).await;
            let end = segment.seal().await.unwrap().end().get();
            let bounds: Vec<(u32, u32)> = model
                .iter()
                .map(|w| (w.position, w.position + u32::try_from(w.bytes.len()).unwrap()))
                .collect();
            let log = file(&fs, base, FileKind::Log).await;
            let mut hit = vec![false; model.len()];
            for &(at, copy) in &damages {
                let h = at.index(model.len());
                if hit[h] {
                    // A second change could undo the first.
                    continue;
                }
                // A whole other batch written over this one, as a misdirected
                // write leaves, cut short at the end, or else one flipped bit.
                let copy = copy.map(|c| c.index(model.len())).filter(|&c| c != h);
                let (from, to) = if let Some(c) = copy {
                    let len = model[c].bytes.len().min(usize::try_from(end - bounds[h].0).unwrap());
                    log.write_at(model[c].bytes[..len].to_vec(), u64::from(bounds[h].0)).await.0.unwrap();
                    (bounds[h].0, bounds[h].0 + u32::try_from(len).unwrap())
                } else {
                    let at = u64::from(bounds[h].1 - 1);
                    let byte = log.read_at(Vec::with_capacity(1), at).await.1;
                    log.write_at(vec![byte[0] ^ 0x20], at).await.0.unwrap();
                    (bounds[h].1 - 1, bounds[h].1)
                };
                for (i, &(start, stop)) in bounds.iter().enumerate() {
                    hit[i] |= start < to && from < stop;
                }
            }
            if rebuild {
                for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
                    fs.remove(&Path::new(DIR).join(file_name(base, kind))).await.unwrap();
                }
            }
            // Index entries as written: the first batch, then each batch at
            // least an interval after the last entry.
            let mut entries = vec![bounds[0].0];
            for &(start, _) in &bounds[1..] {
                if start - entries.last().unwrap() >= interval {
                    entries.push(start);
                }
            }
            let batch_at = |position: u32| bounds.iter().position(|&(start, _)| start == position);
            let boundary = |position: u32| position == end || batch_at(position).is_some();
            let mut offsets: Vec<Offset> = model.iter().flat_map(|w| [w.base, w.last]).collect();
            let mut state = order | 1;
            for i in (1..offsets.len()).rev() {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                offsets.swap(i, usize::try_from(state % (i as u64 + 1)).unwrap());
            }
            let Ok(mut opened) = open(&fs, base, config).await else {
                // A copy can leave batches the segment's end disagrees
                // with, which no read can step over: refused, not answered.
                return;
            };
            // Opening rebuilds the index when one is missing or a batch
            // after its last entry is damaged; the rebuild finds damage
            // with no index to check against.
            let rebuilt = opened.index_rebuilt();
            assert!(rebuilt || !rebuild);
            let mut refused = Vec::new();
            for offset in offsets {
                let holder = model.iter().position(|w| w.base <= offset && offset <= w.last).unwrap();
                match opened.find_offset(offset).await {
                    Ok(Some(found)) => {
                        assert!(!hit[holder] && model[holder].matches(&found), "offset {offset}: {found:?}");
                    }
                    Ok(None) => panic!("offset {offset} not found"),
                    Err(StorageError::Damaged(d)) => {
                        assert!(d.first <= offset && offset < d.resume, "offset {offset}: {d}");
                        refused.push(*d);
                    }
                    Err(StorageError::Corrupt { .. }) => {}
                    Err(err) => panic!("offset {offset}: {err}"),
                }
            }
            let damages = opened.damages();
            for d in &refused {
                assert!(damages.contains(d), "{d} refused a lookup but is not recorded");
            }
            for pair in damages.windows(2) {
                assert!(pair[0].end <= pair[1].start, "{damages:#?}");
            }
            for d in damages {
                let start = batch_at(d.start.get());
                assert!(start.is_some_and(|i| hit[i] && model[i].base == d.first), "{d}");
                assert!(d.start < d.end && boundary(d.end.get()), "{d}");
                let resume = batch_at(d.end.get()).map_or(chain.next, |i| model[i].base);
                assert_eq!(d.resume, resume, "{d}");
                for (j, &(position, _)) in bounds.iter().enumerate() {
                    if hit[j] || position < d.start.get() || position >= d.end.get() {
                        continue;
                    }
                    // An intact batch inside the damage: something damaged
                    // lies between it and the next index entry or the end,
                    // or is the batch that entry places, whose link to it
                    // cannot be checked.
                    let anchor = if rebuilt {
                        end
                    } else {
                        entries.iter().copied().find(|&e| e > position).unwrap_or(end)
                    };
                    let broken = (j..model.len()).any(|k| hit[k] && bounds[k].0 <= anchor);
                    assert!(broken, "intact batch {j} at {position} counted in {d}");
                }
            }
        });
    }

    /// With a byte changed in one batch, every lookup and read of a sealed
    /// segment gives the answer a linear scan of the intact batches gives,
    /// or refuses with the exact damage that may hold it: never a wrong
    /// answer, and never a refusal an intact batch can answer.
    #[test]
    fn lookups_around_damaged_batches_agree_with_a_linear_scan(
        config in arb_config(),
        base in 0u64..1 << 40,
        batches in prop::collection::vec((1usize..6, 60usize..700, 0i64..40), 1..24),
        damaged in any::<prop::sample::Index>(),
        rebuild in any::<bool>(),
    ) {
        let fs = partition_fs();
        block_on(async {
            let base = Offset::new(base);
            let mut segment = create(&fs, base, config).await;
            let mut chain = Chain::new(base, Link::genesis(PARTITION));
            let specs: Vec<_> = batches
                .iter()
                .scan(0i64, |ts, &(records, len, jitter)| {
                    *ts += jitter;
                    Some((spec(records, len, *ts), false))
                })
                .collect();
            let model = fill(&mut segment, &mut chain, &specs).await;
            let sealed = segment.seal().await.unwrap();
            let end = sealed.end().get();
            drop(sealed);
            // Intact batches between two damages link on to nothing known
            // to be right unless an index entry sits between them, so they
            // count as damage too; one damaged batch keeps the answer exact.
            let mut hit = vec![false; model.len()];
            hit[damaged.index(model.len())] = true;
            let log = file(&fs, base, FileKind::Log).await;
            for w in model.iter().zip(&hit).filter_map(|(w, &h)| h.then_some(w)) {
                let at = u64::from(w.position) + w.bytes.len() as u64 - 1;
                let byte = log.read_at(Vec::with_capacity(1), at).await.1;
                log.write_at(vec![byte[0] ^ 0x20], at).await.0.unwrap();
            }
            if rebuild {
                for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
                    fs.remove(&Path::new(DIR).join(file_name(base, kind))).await.unwrap();
                }
            }
            // Damage is not built outside the crate: compare its fields.
            let same = |found: &Damage, i: usize| {
                let next = model.get(i + 1);
                (found.segment, found.first, found.resume, found.start, found.end)
                    == (
                        base,
                        model[i].base,
                        next.map_or(chain.next, |w| w.base),
                        Position::new(model[i].position),
                        Position::new(next.map_or(end, |w| w.position)),
                    )
                    && matches!(found.corruption, Corruption::Batch(BatchError::BodyChecksum { .. }))
            };
            let mut opened = open(&fs, base, config).await.unwrap();
            // Opening reads the batches from the last one indexed, and
            // rebuilds the index if one of them is damaged.
            let mut last_indexed = 0;
            for (i, w) in model.iter().enumerate() {
                if w.position - model[last_indexed].position >= config.index_interval_bytes {
                    last_indexed = i;
                }
            }
            let last_hit = hit[last_indexed..].contains(&true);
            assert_eq!(opened.index_rebuilt(), rebuild || last_hit);
            assert_eq!((opened.next_offset(), opened.last_link()), (chain.next, chain.link));

            // Reads one batch at a time step over each damage. A read that
            // starts at damage not found yet cannot tell its offsets, so it
            // reports the failed check instead.
            let header_end = u32::try_from(SEGMENT_HEADER_LEN).unwrap();
            let read_all = async |opened: &mut SealedSegment<_>, known: bool| {
                let mut from = Position::new(header_end);
                for (i, w) in model.iter().enumerate() {
                    assert_eq!(from, Position::new(w.position));
                    let mut out = vec![7];
                    match opened.read(from, 1, &mut out).await {
                        Ok(read) => {
                            assert!(!hit[i], "batch {i} is damaged but was read");
                            assert_eq!((read.count, &out[1..]), (1, &w.bytes[..]));
                            from = read.next;
                            continue;
                        }
                        Err(StorageError::Damaged(d)) => assert!(hit[i] && same(&d, i), "batch {i}: {d}"),
                        Err(StorageError::Corrupt { position, corruption }) => assert!(
                            !known
                                && hit[i]
                                && position == Position::new(w.position)
                                && matches!(corruption, Corruption::Batch(BatchError::BodyChecksum { .. })),
                            "batch {i}: corrupt at {position}"
                        ),
                        Err(err) => panic!("batch {i}: {err}"),
                    }
                    assert_eq!(out, [7], "a refused read adds nothing");
                    from = Position::new(model.get(i + 1).map_or(end, |w| w.position));
                }
                assert_eq!(from.get(), end);
            };
            read_all(&mut opened, rebuild || last_hit).await;
            // A long read stops at the first damage after its start, and
            // records it.
            for (i, w) in model.iter().enumerate().filter(|&(i, _)| !hit[i]) {
                let mut out = Vec::new();
                let read = opened.read(Position::new(w.position), 1 << 20, &mut out).await.unwrap();
                let stop = (i..model.len()).find(|&j| hit[j]).unwrap_or(model.len());
                assert_eq!(read.count, stop - i);
                assert_eq!(read.next.get(), model.get(stop).map_or(end, |w| w.position));
            }
            let all: Vec<usize> = (0..model.len()).filter(|&i| hit[i]).collect();
            let noted = |opened: &SealedSegment<_>, expected: &[usize]| {
                let damages = opened.damages();
                assert_eq!(damages.len(), expected.len(), "{damages:?}");
                for (d, &i) in damages.iter().zip(expected) {
                    assert!(same(d, i), "{d}");
                }
            };
            // Every damage after an intact batch is found by the long reads.
            let after_intact: Vec<usize> = all.iter().copied().filter(|&i| i > 0 || rebuild || last_hit).collect();
            noted(&opened, &after_intact);

            // Offset lookups, on a fresh open so that each finds damage itself.
            let mut opened = open(&fs, base, config).await.unwrap();
            let mut offsets: Vec<u64> = model.iter().flat_map(|w| [w.base.get(), w.last.get()]).collect();
            offsets.extend([base.get().saturating_sub(1), chain.next.get(), u64::MAX]);
            for offset in offsets {
                let found = opened.find_offset(Offset::new(offset)).await;
                let holder = model.iter().position(|w| w.base.get() <= offset && offset <= w.last.get());
                match (found, holder) {
                    (Ok(None), None) => {}
                    (Ok(Some(found)), Some(i)) if !hit[i] => {
                        assert!(model[i].matches(&found), "offset {offset}: {found:?}");
                    }
                    (Err(StorageError::Damaged(d)), Some(i)) if hit[i] => {
                        assert!(same(&d, i), "offset {offset}: {d}");
                    }
                    (found, holder) => panic!("offset {offset}: {found:?}, batch {holder:?}"),
                }
            }
            noted(&opened, &all);
            read_all(&mut opened, true).await;

            // Time lookups: the first batch at or after a time, or a refusal
            // naming damage before it, which may hold an earlier answer.
            let mut opened = open(&fs, base, config).await.unwrap();
            let mut stamps = vec![i64::MIN, i64::MAX];
            stamps.extend(model.iter().flat_map(|w| [w.max_timestamp_ms - 1, w.max_timestamp_ms, w.max_timestamp_ms + 1]));
            for ts in stamps {
                let found = opened.find_time(ts).await;
                let answer = model.iter().position(|w| w.max_timestamp_ms >= ts);
                let limit = answer.unwrap_or(model.len());
                match found {
                    Ok(found) => {
                        assert!(answer.is_none_or(|i| !hit[i]), "time {ts}: {found:?}");
                        match (found, answer) {
                            (None, None) => {}
                            (Some(found), Some(i)) => assert!(model[i].matches(&found), "time {ts}: {found:?}"),
                            (found, answer) => panic!("time {ts}: {found:?}, batch {answer:?}"),
                        }
                    }
                    Err(StorageError::Damaged(d)) => {
                        let i = (0..model.len()).find(|&i| hit[i] && d.start.get() == model[i].position);
                        assert!(i.is_some_and(|i| i <= limit && same(&d, i)), "time {ts}: {d}");
                    }
                    Err(err) => panic!("time {ts}: {err}"),
                }
            }
        });
    }
}

#[test]
fn appended_batches_stay_hidden_until_a_flush_and_never_show_in_part() {
    let fs = partition_fs();
    block_on(async {
        // A batch four times the write buffer is written in pieces as it is staged.
        let config = config(256, 512, 2, 4);
        let mut segment = create(&fs, Offset::ZERO, config).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let small = fill(&mut segment, &mut chain, &[(spec(1, 10, 5), true)]).await;
        let big = chain.next(spec(3, 1400, 9));
        segment.append(&big.bytes).await.unwrap();
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let mut on_disk = Vec::with_capacity(8192);
        on_disk = log.read_at(on_disk, 0).await.1;
        assert!(
            on_disk.len() > big.position as usize + 512,
            "part of the batch is in the file"
        );
        assert_eq!(segment.visible_end(), Position::new(big.position));
        assert_eq!(segment.find_offset(Offset::new(1)).await.unwrap(), None);
        assert_eq!(segment.find_time(9).await.unwrap(), None);
        check(&mut segment, Offset::ZERO, &small).await;
        segment.flush().await.unwrap();
        check(&mut segment, Offset::ZERO, &[small[0].clone(), big]).await;
    });
}

#[test]
fn a_sealed_log_cut_inside_a_batch_is_damage_even_behind_a_seal_trailer() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let model = fill(&mut segment, &mut chain, &[(spec(2, 300, 1), false); 8]).await;
        drop(segment.seal().await.unwrap());
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let last = model.last().unwrap();
        // A trailer put right after the cut, as if the cut had been sealed.
        let cut = last.position + 100;
        log.set_len(u64::from(cut)).await.unwrap();
        let trailer = seal_trailer(Offset::ZERO, cut, chain.next, chain.link);
        log.write_at(trailer.to_vec(), u64::from(cut))
            .await
            .0
            .unwrap();
        // The cut batch is damage, never a shorter log: its offsets are
        // refused, and every batch before it is served.
        let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
        let [damage] = *opened.damages() else {
            panic!("{:?}", opened.damages());
        };
        assert_eq!(damage.first, last.base);
        assert_eq!(damage.resume, chain.next);
        assert_eq!(damage.start, Position::new(last.position));
        assert!(
            matches!(damage.corruption, Corruption::Truncated { .. }),
            "{damage}"
        );
        let err = opened.find_offset(last.base).await.unwrap_err();
        assert!(
            matches!(&err, StorageError::Damaged(d) if **d == damage),
            "{err}"
        );
        let (whole, _) = model.split_at(model.len() - 1);
        for w in whole {
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found), "{found:?} vs {w:?}");
        }
        assert_eq!(opened.next_offset(), chain.next);
    });
}

/// Seals `batches` batches and returns the model, the chain after them, and
/// the position of each batch boundary: the header's end, then each batch's.
async fn sealed(fs: &MemFs, batches: usize) -> (Vec<Written>, Chain, Vec<u32>) {
    let mut segment = create(fs, Offset::ZERO, small()).await;
    let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
    let specs: Vec<_> = (0..batches)
        .map(|i| {
            (
                spec(1 + i % 3, 60 + i * 13, i64::try_from(i).unwrap()),
                false,
            )
        })
        .collect();
    let model = fill(&mut segment, &mut chain, &specs).await;
    drop(segment.seal().await.unwrap());
    let boundaries = std::iter::once(u32::try_from(SEGMENT_HEADER_LEN).unwrap())
        .chain(
            model
                .iter()
                .map(|w| w.position + u32::try_from(w.bytes.len()).unwrap()),
        )
        .collect();
    (model, chain, boundaries)
}

/// What can happen to the index files besides the log being cut.
#[derive(Clone, Copy, Debug)]
enum IndexDamage {
    None,
    Byte(FileKind),
    Removed,
}

async fn damage_index(fs: &MemFs, damage: IndexDamage) {
    match damage {
        IndexDamage::None => {}
        IndexDamage::Byte(kind) => {
            let index = file(fs, Offset::ZERO, kind).await;
            let byte = index.read_at(Vec::with_capacity(1), 0).await.1;
            index.write_at(vec![byte[0] ^ 0x10], 0).await.0.unwrap();
        }
        IndexDamage::Removed => {
            for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
                fs.remove(&Path::new(DIR).join(file_name(Offset::ZERO, kind)))
                    .await
                    .unwrap();
            }
        }
    }
}

const DAMAGES: [IndexDamage; 4] = [
    IndexDamage::None,
    IndexDamage::Byte(FileKind::OffsetIndex),
    IndexDamage::Byte(FileKind::TimeIndex),
    IndexDamage::Removed,
];

#[test]
fn a_sealed_log_cut_back_to_a_batch_boundary_is_refused() {
    // Before seal trailers, such a log opened as a shorter segment that
    // answered "not here" for batches it had held (found by fuzzing).
    let (_, _, boundaries) = block_on(sealed(&partition_fs(), 12));
    // Every boundary but the last, which the trailer follows.
    for &cut in &boundaries[..boundaries.len() - 1] {
        for damage in DAMAGES {
            let fs = partition_fs();
            block_on(async {
                sealed(&fs, 12).await;
                damage_index(&fs, damage).await;
                let log = file(&fs, Offset::ZERO, FileKind::Log).await;
                log.set_len(u64::from(cut)).await.unwrap();
                let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
                let seal_at = cut - u32::try_from(SEAL_LEN).unwrap();
                if seal_at >= u32::try_from(SEGMENT_HEADER_LEN).unwrap() {
                    assert_corrupt(&err, seal_at, Corruption::Seal(SealError::Missing));
                } else {
                    let len = u64::from(cut);
                    assert_corrupt(&err, 0, Corruption::FileSize { len });
                }
            });
        }
    }
}

#[test]
fn a_seal_trailer_must_agree_with_the_batches() {
    for damage in DAMAGES {
        let fs = partition_fs();
        block_on(async {
            let (model, chain, boundaries) = sealed(&fs, 12).await;
            damage_index(&fs, damage).await;
            let log = file(&fs, Offset::ZERO, FileKind::Log).await;
            let end = *boundaries.last().unwrap();
            let original = log
                .read_at(Vec::with_capacity(end as usize + SEAL_LEN), 0)
                .await
                .1;
            // The log as sealed up to `at`, then `trailer`.
            let rewrite = |trailer: [u8; SEAL_LEN], at: u32| {
                let mut bytes = original[..at as usize].to_vec();
                bytes.extend_from_slice(&trailer);
                let log = &log;
                async move {
                    log.set_len(0).await.unwrap();
                    log.write_at(bytes, 0).await.0.unwrap();
                }
            };
            // A trailer recording more batches than the log holds.
            let cut = boundaries[7];
            rewrite(seal_trailer(Offset::ZERO, cut, chain.next, chain.link), cut).await;
            let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
            let found = Offset::new(model[6].last.get() + 1);
            let sealed = chain.next;
            assert_corrupt(
                &err,
                cut,
                Corruption::Seal(SealError::NextOffset { sealed, found }),
            );
            // The whole log behind a trailer naming another last batch.
            let other = Link::new(chain.link.get() ^ 1);
            rewrite(seal_trailer(Offset::ZERO, end, chain.next, other), end).await;
            let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
            assert_corrupt(
                &err,
                end,
                Corruption::Seal(SealError::LastLink {
                    sealed: other,
                    found: chain.link,
                }),
            );
            // The sealed trailer moved back over the end of an earlier batch.
            let trailer = seal_trailer(Offset::ZERO, end, chain.next, chain.link);
            assert_eq!(
                trailer[..],
                original[end as usize..],
                "the trailer seal wrote"
            );
            rewrite(trailer, cut).await;
            let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
            assert_corrupt(
                &err,
                cut,
                Corruption::Seal(SealError::WrongEnd {
                    expected: Position::new(cut),
                    found: Position::new(end),
                }),
            );
            // Put back as it was, the segment opens with every batch.
            rewrite(trailer, end).await;
            let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
            check(&mut opened, Offset::ZERO, &model).await;
        });
    }
}

#[test]
fn a_damaged_seal_trailer_is_refused() {
    let fs = partition_fs();
    block_on(async {
        let (_, _, boundaries) = sealed(&fs, 5).await;
        let end = *boundaries.last().unwrap();
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let at = u64::from(end) + 30;
        let byte = log.read_at(Vec::with_capacity(1), at).await.1;
        log.write_at(vec![byte[0] ^ 1], at).await.0.unwrap();
        let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Corrupt { position, corruption: Corruption::Seal(SealError::Checksum { .. }) }
                if position == Position::new(end)),
            "{err}"
        );
    });
}

#[test]
fn damaged_index_files_are_rebuilt_from_the_log() {
    // Each case damages a sealed segment's index files in one way.
    type Damage = fn(Vec<u8>) -> Vec<u8>;
    let cases: [(&str, Damage); 5] = [
        ("trailer byte", |mut b| {
            let n = b.len();
            b[n - 10] ^= 1;
            b
        }),
        ("entry byte", |mut b| {
            b[0] ^= 1;
            b
        }),
        ("cut short", |mut b| {
            b.truncate(b.len() - 1);
            b
        }),
        ("emptied", |_| Vec::new()),
        ("too long", |mut b| {
            b.resize(b.len() + (1 << 20), 0);
            b
        }),
    ];
    for (name, damage) in cases {
        for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
            let fs = partition_fs();
            block_on(async {
                let mut segment = create(&fs, Offset::ZERO, small()).await;
                let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
                let specs: Vec<_> = (0..30_i64)
                    .map(|i| {
                        (
                            spec(
                                usize::try_from(1 + i % 3).unwrap(),
                                usize::try_from(100 + i * 7).unwrap(),
                                i * 3,
                            ),
                            false,
                        )
                    })
                    .collect();
                let model = fill(&mut segment, &mut chain, &specs).await;
                drop(segment.seal().await.unwrap());
                let index = file(&fs, Offset::ZERO, kind).await;
                let len = usize::try_from(index.size().await.unwrap()).unwrap();
                let bytes = index.read_at(Vec::with_capacity(len), 0).await.1;
                let damaged = damage(bytes);
                index.set_len(0).await.unwrap();
                index.write_at(damaged, 0).await.0.unwrap();
                let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
                assert!(opened.index_rebuilt(), "{name} in {kind:?}");
                check(&mut opened, Offset::ZERO, &model).await;
            });
        }
    }
}

#[test]
fn missing_index_files_are_rebuilt() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::new(50), small()).await;
        let mut chain = Chain::new(Offset::new(50), Link::genesis(PARTITION));
        let model = fill(&mut segment, &mut chain, &[(spec(1, 40, 2), false); 20]).await;
        drop(segment.seal().await.unwrap());
        for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
            fs.remove(&Path::new(DIR).join(file_name(Offset::new(50), kind)))
                .await
                .unwrap();
        }
        let mut opened = open(&fs, Offset::new(50), small()).await.unwrap();
        assert!(opened.index_rebuilt());
        check(&mut opened, Offset::new(50), &model).await;
    });
}

#[test]
fn an_index_with_entries_missing_is_not_trusted() {
    let fs = partition_fs();
    block_on(async {
        // Sealed with a coarse interval and opened with a fine one, the
        // index lacks entries the fine interval calls for. The 41st batch
        // follows the last coarse entry by more than the fine interval.
        let coarse = config(4096, 512, 2, 4);
        let mut segment = create(&fs, Offset::ZERO, coarse).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let model = fill(&mut segment, &mut chain, &[(spec(1, 200, 2), false); 41]).await;
        drop(segment.seal().await.unwrap());
        assert!(
            !open(&fs, Offset::ZERO, coarse)
                .await
                .unwrap()
                .index_rebuilt()
        );
        let fine = config(256, 512, 2, 4);
        let mut opened = open(&fs, Offset::ZERO, fine).await.unwrap();
        assert!(opened.index_rebuilt());
        check(&mut opened, Offset::ZERO, &model).await;
    });
}

#[test]
fn an_index_of_another_segment_is_not_trusted() {
    let fs = partition_fs();
    block_on(async {
        // Two segments with the same base in different partitions' places.
        let mut a = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let model = fill(&mut a, &mut chain, &[(spec(1, 200, 2), false); 10]).await;
        drop(a.seal().await.unwrap());
        let other = PartitionUid::new(9);
        let b = ActiveSegment::create(
            &fs,
            Path::new("q"),
            SegmentHeader::new(other, Offset::ZERO, Link::genesis(other), 0),
            small(),
        )
        .await
        .unwrap();
        drop(b.seal().await.unwrap());
        for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
            let theirs = fs
                .open(
                    &Path::new("q").join(file_name(Offset::ZERO, kind)),
                    OpenMode::Existing,
                )
                .await
                .unwrap();
            let bytes = theirs.read_at(Vec::with_capacity(64), 0).await.1;
            let ours = file(&fs, Offset::ZERO, kind).await;
            ours.set_len(0).await.unwrap();
            ours.write_at(bytes, 0).await.0.unwrap();
        }
        let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
        assert!(opened.index_rebuilt());
        check(&mut opened, Offset::ZERO, &model).await;
    });
}

#[test]
fn damaged_batches_are_reported_where_they_go_wrong() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let model = fill(&mut segment, &mut chain, &[(spec(1, 50, 2), false); 12]).await;
        drop(segment.seal().await.unwrap());
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        // A flipped byte in the body of the fifth batch: the index is fine,
        // so the open succeeds and the lookup that reads the batch finds
        // the damage, whose offsets it refuses from then on.
        let hit = &model[4];
        let at = u64::from(hit.position) + 80;
        let byte = log.read_at(Vec::with_capacity(1), at).await.1;
        log.write_at(vec![byte[0] ^ 0x40], at).await.0.unwrap();
        let expect = |damage: &Damage| {
            assert_eq!(damage.first, hit.base);
            assert_eq!(damage.resume, model[5].base);
            assert_eq!(damage.start, Position::new(hit.position));
            assert_eq!(damage.end, Position::new(model[5].position));
            assert!(
                matches!(
                    damage.corruption,
                    Corruption::Batch(BatchError::BodyChecksum { .. })
                ),
                "{damage}"
            );
        };
        let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
        assert!(opened.damages().is_empty(), "nothing was read yet");
        let err = opened.find_offset(hit.base).await.unwrap_err();
        let StorageError::Damaged(damage) = err else {
            panic!("{err}");
        };
        expect(&damage);
        for w in model.iter().filter(|w| w.base != hit.base) {
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found), "{found:?} vs {w:?}");
        }
        // A read from the damaged batch is refused; one from before it
        // stops at the damage.
        let mut out = Vec::new();
        let err = opened
            .read(Position::new(hit.position), 1 << 20, &mut out)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StorageError::Damaged(d) if *d == damage),
            "{err}"
        );
        let start = Position::new(model[0].position);
        let read = opened.read(start, 1 << 20, &mut out).await.unwrap();
        assert_eq!(read.count, 4);
        assert_eq!(read.next, Position::new(hit.position));
        // With the index gone, the rebuild reads every batch, records the
        // damage, and indexes the rest.
        file(&fs, Offset::ZERO, FileKind::OffsetIndex)
            .await
            .set_len(0)
            .await
            .unwrap();
        let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
        assert!(opened.index_rebuilt());
        let [damage] = opened.damages() else {
            panic!("{:?}", opened.damages());
        };
        expect(damage);
        for w in model.iter().filter(|w| w.base != hit.base) {
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found), "{found:?} vs {w:?}");
        }
    });
}

#[test]
fn headers_and_file_sizes_are_checked_on_open() {
    let fs = partition_fs();
    block_on(async {
        drop(
            create(&fs, Offset::new(7), small())
                .await
                .seal()
                .await
                .unwrap(),
        );
        let err = SealedSegment::open(
            &fs,
            Path::new(DIR),
            PartitionUid::new(1),
            Offset::new(7),
            small(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::Corrupt {
                    corruption: Corruption::Header(HeaderError::WrongPartition { .. }),
                    ..
                }
            ),
            "{err}"
        );
        let log = file(&fs, Offset::new(7), FileKind::Log).await;
        log.write_at(vec![0xff], 100).await.0.unwrap();
        let err = open(&fs, Offset::new(7), small()).await.unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::Corrupt {
                    corruption: Corruption::Header(HeaderError::Checksum { .. }),
                    ..
                }
            ),
            "{err}"
        );
        log.set_len(100).await.unwrap();
        let err = open(&fs, Offset::new(7), small()).await.unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::Corrupt {
                    corruption: Corruption::FileSize { len: 100 },
                    ..
                }
            ),
            "{err}"
        );
        let err = open(&fs, Offset::new(8), small()).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Io { ref source, .. } if source.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
    });
}

#[test]
fn an_empty_segment_seals_and_opens() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::new(3), small()).await;
        segment.sync().await.unwrap();
        let mut sealed = segment.seal().await.unwrap();
        assert_eq!(sealed.end(), Position::new(4096));
        check(&mut sealed, Offset::new(3), &[]).await;
        let mut opened = open(&fs, Offset::new(3), small()).await.unwrap();
        assert!(!opened.index_rebuilt());
        assert_eq!(
            (opened.next_offset(), opened.last_link()),
            (Offset::new(3), Link::genesis(PARTITION))
        );
        check(&mut opened, Offset::new(3), &[]).await;
    });
}

#[test]
fn refused_batches_change_nothing() {
    let fs = partition_fs();
    block_on(async {
        let mut config = small();
        config.max_segment_bytes = 4096 + 1000;
        let mut segment = create(&fs, Offset::new(10), config).await;
        let mut chain = Chain::new(Offset::new(10), Link::genesis(PARTITION));
        let mut model = fill(
            &mut segment,
            &mut chain,
            &[(
                Spec {
                    term: Term::new(4),
                    ..spec(2, 20, 1)
                },
                true,
            )],
        )
        .await;

        let spec = |records, len, ts| Spec {
            term: Term::new(4),
            ..spec(records, len, ts)
        };
        let mut ahead = chain.clone();
        ahead.next = Offset::new(99);
        let err = segment
            .append(&ahead.encode(spec(1, 1, 1)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Append(AppendError::OffsetMismatch { expected, found })
            if expected == Offset::new(12) && found == Offset::new(99)),
            "{err}"
        );

        let mut forked = chain.clone();
        forked.link = Link::new(5);
        let err = segment
            .append(&forked.encode(spec(1, 1, 1)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Append(AppendError::ChainBroken { .. })),
            "{err}"
        );

        let err = segment
            .append(&chain.encode(Spec {
                term: Term::new(3),
                ..spec(1, 1, 1)
            }))
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Append(AppendError::TermWentBack { .. })),
            "{err}"
        );

        let one = chain.encode(spec(1, 1, 1));
        let err = segment.append(&one[..one.len() - 1]).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Append(AppendError::NotOneBatch { .. })),
            "{err}"
        );
        let mut two = one.clone();
        two.extend_from_slice(&one);
        let err = segment.append(&two).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Append(AppendError::NotOneBatch { .. })),
            "{err}"
        );
        let mut bad = one.clone();
        let n = bad.len();
        bad[n - 1] ^= 1;
        let err = segment.append(&bad).await.unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::Append(AppendError::Batch(BatchError::BodyChecksum { .. }))
            ),
            "{err}"
        );

        let err = segment
            .append(&chain.encode(spec(4, 400, 1)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Append(AppendError::SegmentFull { max, .. }) if max == 5096),
            "{err}"
        );

        // None of that moved the segment: the next proper batch fits.
        model.extend(fill(&mut segment, &mut chain, &[(spec(1, 1, 3), true)]).await);
        check(&mut segment, Offset::new(10), &model).await;
    });
}

async fn assert_poisoned<F: File>(segment: &mut ActiveSegment<F>, chain: &Chain) {
    assert!(segment.is_poisoned());
    assert!(matches!(segment.flush().await, Err(StorageError::Poisoned)));
    assert!(matches!(segment.sync().await, Err(StorageError::Poisoned)));
    assert!(matches!(
        segment.find_offset(Offset::ZERO).await,
        Err(StorageError::Poisoned)
    ));
    assert!(matches!(
        segment.find_time(0).await,
        Err(StorageError::Poisoned)
    ));
    let mut out = Vec::new();
    assert!(matches!(
        segment.read(Position::new(4096), 1, &mut out).await,
        Err(StorageError::Poisoned)
    ));
    let next = chain.encode(spec(1, 1, 1));
    assert!(matches!(
        segment.append(&next).await,
        Err(StorageError::Poisoned)
    ));
}

/// A segment whose directory did not sync could vanish in a crash with
/// every batch acknowledged in it, so creating it fails.
#[test]
fn a_failed_directory_sync_fails_the_create() {
    let fs = Faulty::default();
    fs.fail(Op::SyncDir, "");
    let result = block_on(ActiveSegment::create(
        &fs,
        Path::new(DIR),
        header(Offset::ZERO),
        config(1, 512, 2, 1),
    ));
    assert!(
        matches!(
            result,
            Err(StorageError::Io {
                op: "sync partition directory",
                ..
            })
        ),
        "{result:?}"
    );
}

#[test]
fn a_failed_write_or_sync_poisons_the_segment() {
    // Batches of about 100 bytes: one index entry each at interval 1, so
    // 600 of them leave more than 4 KiB of index entries for a flush to write.
    let cases = [
        ("log write", Op::Write, "log", 1),
        ("log sync", Op::Sync, "log", 1),
        ("log growth", Op::SetLen, "log", 1),
        ("offset index write", Op::Write, "idx", 600),
        ("time index write", Op::Write, "tix", 600),
    ];
    for (name, op, extension, batches) in cases {
        let fs = Faulty::default();
        block_on(async {
            let mut segment = ActiveSegment::create(
                &fs,
                Path::new(DIR),
                header(Offset::ZERO),
                config(1, 512, 2, 1),
            )
            .await
            .unwrap();
            let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
            for i in 0..batches {
                let ts = i64::from(i);
                segment
                    .append(&chain.next(spec(1, 1, ts)).bytes)
                    .await
                    .unwrap();
            }
            fs.fail(op, extension);
            let result = segment.sync().await;
            assert!(
                matches!(result, Err(StorageError::Io { .. })),
                "{name}: {result:?}"
            );
            assert_poisoned(&mut segment, &chain).await;
            assert!(
                matches!(segment.seal().await, Err(StorageError::Poisoned)),
                "{name}"
            );
        });
    }
}

#[test]
fn a_failed_seal_reports_the_step() {
    let steps = [
        (Op::SetLen, "log"),
        (Op::Sync, "log"),
        (Op::Write, "idx"),
        (Op::SetLen, "idx"),
        (Op::Sync, "idx"),
        (Op::Write, "tix"),
        (Op::SetLen, "tix"),
        (Op::Sync, "tix"),
    ];
    for (op, extension) in steps {
        let fs = Faulty::default();
        block_on(async {
            let mut segment =
                ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), small())
                    .await
                    .unwrap();
            let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
            segment
                .append(&chain.next(spec(1, 30, 1)).bytes)
                .await
                .unwrap();
            segment.sync().await.unwrap();
            fs.fail(op, extension);
            let result = segment.seal().await;
            assert!(
                matches!(result, Err(StorageError::Io { .. })),
                "{op:?} {extension}: {result:?}"
            );
        });
    }
}

#[test]
fn a_cancelled_write_poisons_the_segment() {
    let fs = Faulty::default();
    block_on(async {
        let mut segment = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), small())
            .await
            .unwrap();
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        segment
            .append(&chain.next(spec(1, 30, 1)).bytes)
            .await
            .unwrap();
        fs.plan.borrow_mut().stall_writes = true;
        {
            let mut flush = core::pin::pin!(segment.flush());
            let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
            assert!(flush.as_mut().poll(&mut cx).is_pending(), "the write waits");
        }
        assert_poisoned(&mut segment, &chain).await;
    });
}

#[test]
fn synced_batches_survive_a_crash_and_unsynced_ones_do_not() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let durable = fill(&mut segment, &mut chain, &[(spec(2, 333, 4), false); 9]).await;
        segment.sync().await.unwrap();
        let durable_end = segment.durable_end().get() as usize;
        assert_eq!(
            durable_end,
            durable
                .last()
                .map_or(4096, |w| w.position as usize + w.bytes.len())
        );
        fill(&mut segment, &mut chain, &[(spec(2, 333, 4), true); 5]).await;
        assert_eq!(segment.durable_end().get() as usize, durable_end);
        fs.crash();
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let bytes = log.read_at(Vec::with_capacity(1 << 16), 0).await.1;
        let all: Vec<u8> = durable.iter().flat_map(|w| w.bytes.clone()).collect();
        assert_eq!(&bytes[SEGMENT_HEADER_LEN..durable_end], all.as_slice());
        // What follows is zeros or a block rewritten in place, never a valid batch.
        let rest = &bytes[durable_end..];
        assert!(!matches!(
            deras_proto::batch::decode(rest, PARTITION, &deras_proto::batch::Limits::DEFAULT),
            Ok(deras_proto::batch::Decoded::Batch(..))
        ));
    });
}

#[test]
fn short_writes_and_reads_are_resumed() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, config(128, 512, 8, 4)).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let mut model = Vec::new();
        for i in 0..20 {
            fs.faults().short_next_write(700);
            model.extend(
                fill(
                    &mut segment,
                    &mut chain,
                    &[(spec(1, 200 + i * 50, i64::try_from(i).unwrap()), i % 3 == 0)],
                )
                .await,
            );
        }
        fs.faults().short_next_write(10);
        segment.flush().await.unwrap();
        fs.faults().short_next_read(3);
        check(&mut segment, Offset::ZERO, &model).await;
        let mut sealed = segment.seal().await.unwrap();
        fs.faults().short_next_read(1);
        check(&mut sealed, Offset::ZERO, &model).await;
    });
}

#[test]
fn reads_check_their_start() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let model = fill(&mut segment, &mut chain, &[(spec(1, 30, 1), true); 3]).await;
        let mut out = vec![1, 2, 3];
        let end = segment.visible_end();
        for from in [
            Position::new(0),
            Position::new(4095),
            Position::new(end.get() + 1),
        ] {
            let err = segment.read(from, 100, &mut out).await.unwrap_err();
            assert!(
                matches!(err, StorageError::OutOfRange { position, end: e } if position == from && e == end),
                "{err}"
            );
        }
        let err = segment
            .read(Position::new(model[1].position + 1), 100, &mut out)
            .await
            .unwrap_err();
        assert!(matches!(err, StorageError::Corrupt { .. }), "{err}");
        assert_eq!(out, [1, 2, 3], "a failed read leaves the buffer as it was");
        let read = segment
            .read(Position::new(model[1].position), 100_000, &mut out)
            .await
            .unwrap();
        assert_eq!((read.count, read.next), (2, end));
        assert_eq!(&out[..3], &[1, 2, 3]);
    });
}

#[test]
fn rolling_starts_the_next_segment_where_the_last_ended() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let first = fill(&mut segment, &mut chain, &[(spec(3, 30, 1), false); 4]).await;
        let (mut sealed, mut next) = segment
            .roll(&fs, Path::new(DIR), 1_800_000_000_000)
            .await
            .unwrap();
        check(&mut sealed, Offset::ZERO, &first).await;
        assert_eq!(next.header().base_offset, Offset::new(12));
        assert_eq!(next.header().prev_link, chain.link);
        assert_eq!(next.header().created_at_ms, 1_800_000_000_000);
        let mut chain2 = Chain::new(Offset::new(12), chain.link);
        let second = fill(&mut next, &mut chain2, &[(spec(1, 30, 2), true); 2]).await;
        check(&mut next, Offset::new(12), &second).await;
        // The new segment's files exist under their names, and the old ones are sealed.
        assert!(
            fs.open(
                &Path::new(DIR).join("00000000000000000012.log"),
                OpenMode::Existing
            )
            .await
            .is_ok()
        );
        let err = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::new(12)), small())
            .await
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Io { ref source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
            "{err}"
        );
        let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
        check(&mut opened, Offset::ZERO, &first).await;
    });
}

#[test]
fn unusable_settings_are_refused() {
    let fs = partition_fs();
    block_on(async {
        let mut bad = small();
        bad.block_bytes = 1000;
        let err = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), bad)
            .await
            .unwrap_err();
        assert!(matches!(err, StorageError::Config(_)), "{err}");
        let err = open(&fs, Offset::ZERO, bad).await.unwrap_err();
        assert!(matches!(err, StorageError::Config(_)), "{err}");
    });
}

/// Writes a sealed log by hand: the segment header, then `batches`, then a
/// seal trailer that records no batch. Opening checks the batches first, so
/// a bad batch is reported before the trailer disagrees.
async fn write_log(fs: &MemFs, base: Offset, batches: &[&[u8]]) {
    write_log_file(fs, base, batches, true).await;
}

/// Writes an active log by hand, as a crash leaves it: the segment header,
/// then `batches`, with no seal trailer.
async fn write_active_log(fs: &MemFs, base: Offset, batches: &[&[u8]]) {
    write_log_file(fs, base, batches, false).await;
}

async fn write_log_file(fs: &MemFs, base: Offset, batches: &[&[u8]], sealed: bool) {
    let mut bytes = header(base).encode().to_vec();
    for batch in batches {
        bytes.extend_from_slice(batch);
    }
    if sealed {
        let end = u32::try_from(bytes.len()).unwrap();
        bytes.extend_from_slice(&seal_trailer(base, end, base, Link::genesis(PARTITION)));
    }
    let path = Path::new(DIR).join(file_name(base, FileKind::Log));
    let log = fs.open(&path, OpenMode::CreateNew).await.unwrap();
    log.write_at(bytes, 0).await.0.unwrap();
}

#[track_caller]
fn assert_corrupt(err: &StorageError, at: u32, expected: Corruption) {
    assert!(
        matches!(err, StorageError::Corrupt { position, corruption }
            if *position == Position::new(at) && *corruption == expected),
        "expected {expected:?} at {at}, got {err:?}"
    );
}

#[test]
fn logs_whose_batches_do_not_follow_each_other_are_refused() {
    let genesis = Link::genesis(PARTITION);
    let base = Offset::new(10);
    let (first, link) = raw_batch(base, genesis, 0, 1);
    let second = u32::try_from(SEGMENT_HEADER_LEN + first.len()).unwrap();
    let cases = [
        (
            "an offset skipped",
            raw_batch(Offset::new(12), link, 0, 1).0,
            Corruption::OffsetGap {
                expected: Offset::new(11),
                found: Offset::new(12),
            },
        ),
        (
            "a broken chain",
            raw_batch(Offset::new(11), genesis, 0, 1).0,
            Corruption::ChainBroken {
                expected: link,
                found: genesis,
            },
        ),
        (
            "a negative offset delta",
            raw_batch(Offset::new(11), link, -1, 1).0,
            Corruption::NegativeOffsetDelta { delta: -1 },
        ),
    ];
    for (name, bad, expected) in cases {
        let fs = partition_fs();
        block_on(async {
            write_log(&fs, base, &[&first, &bad]).await;
            let err = open(&fs, base, small()).await.unwrap_err();
            assert!(
                matches!(err, StorageError::Corrupt { .. }),
                "{name}: {err:?}"
            );
            assert_corrupt(&err, second, expected);
        });
    }
    // The first batch must follow the segment header.
    let cases = [
        (
            raw_batch(Offset::new(11), genesis, 0, 1).0,
            Corruption::OffsetGap {
                expected: base,
                found: Offset::new(11),
            },
        ),
        (
            raw_batch(base, Link::new(5), 0, 1).0,
            Corruption::ChainBroken {
                expected: genesis,
                found: Link::new(5),
            },
        ),
    ];
    for (bad, expected) in cases {
        let fs = partition_fs();
        block_on(async {
            write_log(&fs, base, &[&bad]).await;
            let err = open(&fs, base, small()).await.unwrap_err();
            assert_corrupt(&err, 4096, expected);
        });
    }
}

#[test]
fn logs_past_the_offsets_a_segment_can_hold_are_refused() {
    let genesis = Link::genesis(PARTITION);
    let fs = partition_fs();
    block_on(async {
        // Relative offsets end at 2^32 - 1.
        let (a, link) = raw_batch(Offset::ZERO, genesis, i32::MAX, 1);
        let (b, link) = raw_batch(Offset::new(1 << 31), link, i32::MAX, 1);
        let (c, _) = raw_batch(Offset::new(1 << 32), link, 0, 1);
        write_log(&fs, Offset::ZERO, &[&a, &b, &c]).await;
        let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
        let at = u32::try_from(SEGMENT_HEADER_LEN + a.len() + b.len()).unwrap();
        assert_corrupt(
            &err,
            at,
            Corruption::OffsetRange {
                offset: Offset::new(1 << 32),
            },
        );
    });
    let fs = partition_fs();
    block_on(async {
        // A batch ending at the last offset leaves no next offset.
        let base = Offset::new(u64::MAX - 1);
        let (a, _) = raw_batch(base, genesis, 1, 1);
        write_log(&fs, base, &[&a]).await;
        let err = open(&fs, base, small()).await.unwrap_err();
        assert_corrupt(
            &err,
            4096,
            Corruption::OffsetRange {
                offset: Offset::new(u64::MAX),
            },
        );
    });
}

#[test]
fn recovery_cuts_a_log_where_it_passes_the_offsets_a_segment_can_hold() {
    let genesis = Link::genesis(PARTITION);
    let recover = |fs: MemFs, base: Offset| async move {
        ActiveSegment::recover(
            &fs,
            Path::new(DIR),
            PARTITION,
            base,
            Some(genesis),
            Synced {
                point: None,
                unpointed: u32::MAX,
            },
            small(),
        )
        .await
        .unwrap()
        .1
    };
    let fs = partition_fs();
    block_on(async {
        let (a, link) = raw_batch(Offset::ZERO, genesis, i32::MAX, 1);
        let (b, link) = raw_batch(Offset::new(1 << 31), link, i32::MAX, 1);
        let (c, _) = raw_batch(Offset::new(1 << 32), link, 0, 1);
        write_active_log(&fs, Offset::ZERO, &[&a, &b, &c]).await;
        let recovered = recover(fs.clone(), Offset::ZERO).await;
        let at = u32::try_from(SEGMENT_HEADER_LEN + a.len() + b.len()).unwrap();
        assert_eq!(recovered.end.get(), at);
        assert_eq!(
            recovered.torn,
            Some(Corruption::OffsetRange {
                offset: Offset::new(1 << 32),
            })
        );
    });
    let fs = partition_fs();
    block_on(async {
        let base = Offset::new(u64::MAX - 1);
        let (a, _) = raw_batch(base, genesis, 1, 1);
        write_active_log(&fs, base, &[&a]).await;
        let recovered = recover(fs.clone(), base).await;
        assert_eq!(recovered.end.get(), 4096);
        assert_eq!(
            recovered.torn,
            Some(Corruption::OffsetRange {
                offset: Offset::new(u64::MAX),
            })
        );
    });
}

#[test]
fn recovery_reads_the_log_in_large_chunks() {
    let fs = partition_fs();
    let mut config = small();
    config.max_segment_bytes = 1 << 20;
    block_on(async {
        let mut link = Link::genesis(PARTITION);
        let mut batches = Vec::new();
        for i in 0..1500 {
            let (batch, next) = raw_batch(Offset::new(i), link, 0, 1);
            link = next;
            batches.push(batch);
        }
        let refs: Vec<&[u8]> = batches.iter().map(Vec::as_slice).collect();
        write_active_log(&fs, Offset::ZERO, &refs).await;
        let len: usize = batches.iter().map(Vec::len).sum();
        assert!(len > 2 * 65_536, "{len} bytes of batches");
        let before = fs.stats().reads;
        let (segment, recovered) = ActiveSegment::recover(
            &fs,
            Path::new(DIR),
            PARTITION,
            Offset::ZERO,
            Some(Link::genesis(PARTITION)),
            Synced {
                point: None,
                unpointed: u32::MAX,
            },
            config,
        )
        .await
        .unwrap();
        assert_eq!(segment.next_offset(), Offset::new(1500));
        assert_eq!(recovered.torn, None);
        // 64 KiB at a time, not one index interval at a time.
        let reads = fs.stats().reads - before;
        assert!(reads <= 12, "{reads} reads");
    });
}

#[test]
fn a_trusted_index_does_not_let_a_log_run_past_its_offsets() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let (a, link) = raw_batch(Offset::ZERO, Link::genesis(PARTITION), i32::MAX, 1);
        segment.append(&a).await.unwrap();
        let (b, link) = raw_batch(Offset::new(1 << 31), link, i32::MAX, 1);
        segment.append(&b).await.unwrap();
        let end = segment.end().get();
        drop(segment.seal().await.unwrap());
        assert!(
            !open(&fs, Offset::ZERO, small())
                .await
                .unwrap()
                .index_rebuilt()
        );
        // A batch beyond relative offset 2^32 - 1 put after the sealed end,
        // within the interval of the last index entry.
        let (c, _) = raw_batch(Offset::new(1 << 32), link, 0, 1);
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let sealed_end = u64::from(end) + u64::try_from(c.len()).unwrap();
        log.write_at(c, u64::from(end)).await.0.unwrap();
        let trailer = seal_trailer(
            Offset::ZERO,
            u32::try_from(sealed_end).unwrap(),
            Offset::ZERO,
            link,
        );
        log.write_at(trailer.to_vec(), sealed_end).await.0.unwrap();
        let err = open(&fs, Offset::ZERO, small()).await.unwrap_err();
        assert_corrupt(
            &err,
            end,
            Corruption::OffsetRange {
                offset: Offset::new(1 << 32),
            },
        );
    });
}

#[test]
fn reads_check_the_chain_a_lookup_cannot() {
    let fs = partition_fs();
    block_on(async {
        // One index entry per batch, so opening checks only the last batch.
        let mut segment = create(&fs, Offset::ZERO, config(1, 512, 2, 4)).await;
        let genesis = Link::genesis(PARTITION);
        let (a, link) = raw_batch(Offset::ZERO, genesis, 0, 1);
        let (b, link_b) = raw_batch(Offset::new(1), link, 0, 2);
        let (c, _) = raw_batch(Offset::new(2), link_b, 0, 3);
        for batch in [&a, &b, &c] {
            segment.append(batch).await.unwrap();
        }
        drop(segment.seal().await.unwrap());
        // The middle batch, rewritten whole but linked to the wrong batch.
        let (bad, _) = raw_batch(Offset::new(1), genesis, 0, 2);
        assert_eq!(bad.len(), b.len());
        let at = SEGMENT_HEADER_LEN + a.len();
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        log.write_at(bad, at as u64).await.0.unwrap();

        let mut opened = open(&fs, Offset::ZERO, config(1, 512, 2, 4)).await.unwrap();
        assert!(!opened.index_rebuilt());
        // A lookup starts at an index entry and knows no link to check.
        assert!(opened.find_offset(Offset::new(1)).await.unwrap().is_some());
        // A read checks the chain: it serves the batch before the break,
        // and the break is damage from then on, so reading on from there
        // is refused rather than served unchecked.
        let mut out = b"kept".to_vec();
        let read = opened
            .read(Position::new(4096), usize::MAX, &mut out)
            .await
            .unwrap();
        assert_eq!(read.count, 1);
        assert_eq!(read.next, Position::new(u32::try_from(at).unwrap()));
        assert_eq!(out, [b"kept".as_slice(), &a].concat());
        let [damage] = *opened.damages() else {
            panic!("{:?}", opened.damages());
        };
        assert_eq!(damage.first, Offset::new(1));
        assert_eq!(damage.start, Position::new(u32::try_from(at).unwrap()));
        assert_eq!(
            damage.corruption,
            Corruption::ChainBroken {
                expected: link,
                found: genesis,
            }
        );
        let err = opened
            .read(read.next, usize::MAX, &mut out)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StorageError::Damaged(d) if **d == damage),
            "{err}"
        );
        let err = opened.find_offset(Offset::new(1)).await.unwrap_err();
        assert!(
            matches!(&err, StorageError::Damaged(d) if **d == damage),
            "{err}"
        );
    });
}

#[test]
fn a_time_index_promising_a_batch_the_log_lacks_is_corruption() {
    let fs = partition_fs();
    block_on(async {
        let base = Offset::new(10);
        let config = config(1, 512, 2, 4);
        let mut segment = create(&fs, base, config).await;
        let mut link = Link::genesis(PARTITION);
        for (i, ts) in [10, 20, 30, 40].into_iter().enumerate() {
            let (batch, next) = raw_batch(Offset::new(10 + i as u64), link, 0, ts);
            segment.append(&batch).await.unwrap();
            link = next;
        }
        drop(segment.seal().await.unwrap());
        // The third time entry claims 35 where the batch's largest is 30.
        let tix = file(&fs, base, FileKind::TimeIndex).await;
        let len = usize::try_from(tix.size().await.unwrap()).unwrap();
        let (_, mut bytes) = tix.read_at(Vec::with_capacity(len), 0).await;
        assert_eq!(bytes[24..32], 30_i64.to_le_bytes());
        bytes[24..32].copy_from_slice(&35_i64.to_le_bytes());
        reseal_index(&mut bytes);
        tix.write_at(bytes, 0).await.0.unwrap();

        let mut opened = open(&fs, base, config).await.unwrap();
        assert!(!opened.index_rebuilt());
        let found = opened.find_time(40).await.unwrap().unwrap();
        assert_eq!(found.base_offset, Offset::new(13));
        let err = opened.find_time(33).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Corrupt { corruption: Corruption::OffsetMissing { offset }, .. }
                if offset == Offset::new(12)),
            "{err:?}"
        );
    });
}

/// Seals batches at offsets 10 to 13 with largest timestamps 10, 20, 30 and
/// 40, one index entry each, then changes a byte inside the second batch.
/// Returns its log position.
async fn sealed_with_second_batch_damaged(fs: &MemFs, rebuild_index: bool) -> u32 {
    let base = Offset::new(10);
    let mut segment = create(fs, base, config(1, 512, 2, 4)).await;
    let mut link = Link::genesis(PARTITION);
    let mut at = SEGMENT_HEADER_LEN;
    let mut second = 0;
    for (i, ts) in [10, 20, 30, 40].into_iter().enumerate() {
        let (batch, next) = raw_batch(Offset::new(10 + i as u64), link, 0, ts);
        if i == 1 {
            second = at;
        }
        at += batch.len();
        segment.append(&batch).await.unwrap();
        link = next;
    }
    drop(segment.seal().await.unwrap());
    let log = file(fs, base, FileKind::Log).await;
    let inside = u64::try_from(second + 70).unwrap();
    let (_, byte) = log.read_at(Vec::with_capacity(1), inside).await;
    log.write_at(vec![byte[0] ^ 1], inside).await.0.unwrap();
    if rebuild_index {
        for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
            fs.remove(&Path::new(DIR).join(file_name(base, kind)))
                .await
                .unwrap();
        }
    }
    u32::try_from(second).unwrap()
}

#[track_caller]
fn assert_damaged_at(result: Result<Option<BatchLocation>, StorageError>, start: u32) {
    match result {
        Err(StorageError::Damaged(damage)) => assert_eq!(damage.start.get(), start),
        other => panic!("expected damage at {start}, found {other:?}"),
    }
}

#[test]
fn a_time_lookup_that_damage_may_answer_is_refused() {
    let fs = partition_fs();
    block_on(async {
        let base = Offset::new(10);
        let second = sealed_with_second_batch_damaged(&fs, false).await;
        let mut opened = open(&fs, base, config(1, 512, 2, 4)).await.unwrap();
        assert!(!opened.index_rebuilt());
        // The damaged batch may be the first at 15 or later; its time
        // cannot be read, so the answer is not given.
        assert_damaged_at(opened.find_time(15).await, second);
        // The first batch answers before the damage is reached.
        let found = opened.find_time(i64::MIN).await.unwrap().unwrap();
        assert_eq!(found.base_offset, base);
        // The index was written with the damaged batch's time, so lookups
        // that start after it are still answered.
        let found = opened.find_time(35).await.unwrap().unwrap();
        assert_eq!(found.base_offset, Offset::new(13));
        assert_eq!(opened.find_time(i64::MAX).await.unwrap(), None);
    });
}

#[test]
fn an_index_rebuilt_around_damage_answers_no_time_past_it() {
    let fs = partition_fs();
    block_on(async {
        let base = Offset::new(10);
        let second = sealed_with_second_batch_damaged(&fs, true).await;
        let mut opened = open(&fs, base, config(1, 512, 2, 4)).await.unwrap();
        assert!(opened.index_rebuilt());
        assert_eq!(opened.damages().len(), 1);
        let found = opened.find_time(5).await.unwrap().unwrap();
        assert_eq!(found.base_offset, base);
        // The rebuilt index never saw the damaged batch's time, which may
        // be later than any other.
        for ts in [15, 30, 35, 40, i64::MAX] {
            assert_damaged_at(opened.find_time(ts).await, second);
        }
        // Offsets are known on both sides of the damage.
        let found = opened.find_offset(Offset::new(13)).await.unwrap().unwrap();
        assert_eq!(found.base_offset, Offset::new(13));
    });
}

#[test]
fn a_time_lookup_with_no_batch_indexed_is_refused_when_damage_may_answer() {
    let fs = partition_fs();
    block_on(async {
        // The only batch is damaged, so an index rebuilt around it holds
        // no batch at all.
        let base = Offset::new(10);
        let mut segment = create(&fs, base, config(1, 512, 2, 4)).await;
        let (batch, _) = raw_batch(base, Link::genesis(PARTITION), 0, 10);
        segment.append(&batch).await.unwrap();
        drop(segment.seal().await.unwrap());
        let log = file(&fs, base, FileKind::Log).await;
        let inside = u64::try_from(SEGMENT_HEADER_LEN + 70).unwrap();
        let (_, byte) = log.read_at(Vec::with_capacity(1), inside).await;
        log.write_at(vec![byte[0] ^ 1], inside).await.0.unwrap();
        for kind in [FileKind::OffsetIndex, FileKind::TimeIndex] {
            fs.remove(&Path::new(DIR).join(file_name(base, kind)))
                .await
                .unwrap();
        }
        let mut opened = open(&fs, base, config(1, 512, 2, 4)).await.unwrap();
        assert!(opened.index_rebuilt());
        let start = u32::try_from(SEGMENT_HEADER_LEN).unwrap();
        for ts in [i64::MIN, 10, i64::MAX] {
            assert_damaged_at(opened.find_time(ts).await, start);
        }
    });
}

#[test]
fn active_index_files_are_written_four_kibibytes_at_a_time() {
    let fs = partition_fs();
    block_on(async {
        // Every batch gets an 8-byte offset entry and, its timestamp rising,
        // a 12-byte time entry.
        let config = config(1, 512, 16, 4);
        let mut segment = create(&fs, Offset::ZERO, config).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let mut model = Vec::new();
        let size = |kind| {
            let fs = &fs;
            async move { file(fs, Offset::ZERO, kind).await.size().await.unwrap() }
        };
        // (batches so far, .idx length, .tix length) after a flush.
        let checkpoints = [
            (341, 0, 0),
            (342, 0, 342 * 12),
            (511, 0, 342 * 12),
            (512, 4096, 342 * 12),
            (522, 4096, 342 * 12),
            (1024, 8192, 1024 * 12),
        ];
        for (batches, idx, tix) in checkpoints {
            while model.len() < batches {
                let ts = i64::try_from(model.len()).unwrap();
                model.extend(fill(&mut segment, &mut chain, &[(spec(1, 0, ts), false)]).await);
            }
            segment.flush().await.unwrap();
            assert_eq!(size(FileKind::OffsetIndex).await, idx, "{batches} batches");
            assert_eq!(size(FileKind::TimeIndex).await, tix, "{batches} batches");
        }
        check(&mut segment, Offset::ZERO, &model).await;
        drop(segment.seal().await.unwrap());
        assert_eq!(size(FileKind::OffsetIndex).await, 1024 * 8 + 64);
        assert_eq!(size(FileKind::TimeIndex).await, 1024 * 12 + 64);
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        assert!(!opened.index_rebuilt(), "what was written early is trusted");
        check(&mut opened, Offset::ZERO, &model).await;
    });
}

#[test]
fn sealing_writes_only_the_index_entries_not_yet_written() {
    let fs = Faulty::default();
    block_on(async {
        let config = config(1, 512, 16, 4);
        let mut segment = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), config)
            .await
            .unwrap();
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        // 600 batches leave 4,800 bytes of offset entries and 7,200 of time
        // entries: a flush writes both. Ten more stay in memory.
        let specs: Vec<_> = (0..600).map(|i| (spec(1, 0, i), false)).collect();
        let mut model = fill(&mut segment, &mut chain, &specs).await;
        segment.flush().await.unwrap();
        assert_eq!(fs.writes("idx").bytes, 600 * 8);
        assert_eq!(fs.writes("tix").bytes, 600 * 12);
        let specs: Vec<_> = (600..610).map(|i| (spec(1, 0, i), false)).collect();
        model.extend(fill(&mut segment, &mut chain, &specs).await);
        fs.reset_counts();
        drop(segment.seal().await.unwrap());
        assert_eq!(fs.writes("idx").bytes, 10 * 8 + 64);
        assert_eq!(fs.writes("tix").bytes, 10 * 12 + 64);
        let mut opened = SealedSegment::open(&fs, Path::new(DIR), PARTITION, Offset::ZERO, config)
            .await
            .unwrap();
        assert!(!opened.index_rebuilt());
        check(&mut opened, Offset::ZERO, &model).await;
    });
}

#[test]
fn the_log_grows_only_when_a_write_needs_room() {
    let fs = Faulty::default();
    block_on(async {
        // Preallocation in 2 KiB steps; batches of about 400 bytes.
        let config = config(4096, 512, 16, 4);
        let mut segment = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), config)
            .await
            .unwrap();
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let mut model = Vec::new();
        fs.reset_counts();
        let mut until = async |end: u32, segment: &mut ActiveSegment<_>| {
            while segment.end().get() <= end {
                model.extend(fill(segment, &mut chain, &[(spec(1, 300, 1), false)]).await);
            }
            segment.flush().await.unwrap();
        };
        // Past the 4 KiB the log was created with: grown to 6 KiB.
        until(4096, &mut segment).await;
        assert!(segment.end().get() <= 4608);
        assert_eq!(fs.set_lens("log"), 1);
        // Up to exactly the 6 KiB allocated, padding included: no growth.
        until(5632, &mut segment).await;
        assert!(segment.end().get() <= 6144);
        assert_eq!(fs.set_lens("log"), 1);
        // Past it: grown again.
        until(6144, &mut segment).await;
        assert_eq!(fs.set_lens("log"), 2);
    });
}

#[test]
fn a_rebuild_around_damage_reads_in_large_chunks() {
    let fs = Faulty::default();
    block_on(async {
        let config = config(4096, 4096, 256, 16);
        let mut segment = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), config)
            .await
            .unwrap();
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let specs: Vec<_> = (0..200).map(|i| (spec(1, 1000, i), false)).collect();
        let model = fill(&mut segment, &mut chain, &specs).await;
        let end = segment.end().get();
        drop(segment.seal().await.unwrap());
        let log = fs
            .open(
                &Path::new(DIR).join(file_name(Offset::ZERO, FileKind::Log)),
                OpenMode::Existing,
            )
            .await
            .unwrap();
        // A flipped bit, and then 100 KiB of zeros a resync reads past.
        let at = u64::from(model[1].position) + 100;
        let byte = log.read_at(Vec::with_capacity(1), at).await.1;
        log.write_at(vec![byte[0] ^ 0x01], at).await.0.unwrap();
        let zeros = model[20].position..model[120].position;
        log.write_at(vec![0; zeros.len()], u64::from(zeros.start))
            .await
            .0
            .unwrap();
        fs.remove(&Path::new(DIR).join(file_name(Offset::ZERO, FileKind::OffsetIndex)))
            .await
            .unwrap();
        // With no index, the batches after the damage are checked to the
        // end before reading goes on from them: 64 KiB at a time too, so
        // the rebuild reads the log about twice, besides its header, its
        // trailer and the chunk the damage sits in.
        fs.reset_counts();
        let opened = SealedSegment::open(&fs, Path::new(DIR), PARTITION, Offset::ZERO, config)
            .await
            .unwrap();
        assert!(opened.index_rebuilt());
        // With no index entry between them, the batches between the two
        // damages cannot be shown to link on, so one damage covers both.
        let [damage] = opened.damages() else {
            panic!("{:?}", opened.damages());
        };
        assert_eq!(damage.resume, model[120].base);
        let chunks = (end as usize - SEGMENT_HEADER_LEN).div_ceil(64 * 1024);
        let reads = fs.reads("log");
        assert!(
            reads.calls <= 2 * chunks + 6,
            "{reads:?} for {chunks} chunks"
        );
    });
}

#[test]
fn scans_read_in_large_chunks() {
    let fs = Faulty::default();
    block_on(async {
        let config = config(4096, 4096, 256, 16);
        let mut segment = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), config)
            .await
            .unwrap();
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let specs: Vec<_> = (0..200).map(|i| (spec(1, 1000, i), false)).collect();
        let model = fill(&mut segment, &mut chain, &specs).await;
        let end = segment.end().get();
        drop(segment.seal().await.unwrap());

        // A rebuild reads the log 64 KiB at a time, after its header and
        // its seal trailer.
        fs.remove(&Path::new(DIR).join(file_name(Offset::ZERO, FileKind::OffsetIndex)))
            .await
            .unwrap();
        fs.reset_counts();
        let mut opened = SealedSegment::open(&fs, Path::new(DIR), PARTITION, Offset::ZERO, config)
            .await
            .unwrap();
        assert!(opened.index_rebuilt());
        let chunks = (end as usize - SEGMENT_HEADER_LEN).div_ceil(64 * 1024);
        let reads = fs.reads("log");
        assert!(reads.calls <= chunks + 2, "{reads:?} for {chunks} chunks");

        // A lookup reads once from its index entry: the interval and the
        // batch that ends past it, 8 KiB at most.
        for w in &model {
            fs.reset_counts();
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found));
            let reads = fs.reads("log");
            assert_eq!(reads.calls, 1, "offset {}", w.base);
            assert!(reads.bytes <= 8192, "offset {}: {reads:?}", w.base);
        }
    });
}

#[test]
fn index_files_too_large_for_their_log_are_not_read() {
    let fs = Faulty::default();
    block_on(async {
        let config = small();
        let mut segment = ActiveSegment::create(&fs, Path::new(DIR), header(Offset::ZERO), config)
            .await
            .unwrap();
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let specs: Vec<_> = (0..10).map(|i| (spec(1, 200, i), false)).collect();
        let model = fill(&mut segment, &mut chain, &specs).await;
        let end = segment.end().get() as usize;
        drop(segment.seal().await.unwrap());

        // Each entry stands for a batch of at least MIN_BATCH_LEN bytes.
        let most = (end - SEGMENT_HEADER_LEN) / MIN_BATCH_LEN;
        for (kind, extension, entry_len) in [
            (FileKind::OffsetIndex, "idx", 8),
            (FileKind::TimeIndex, "tix", 12),
        ] {
            let limit = most * entry_len + 64;
            for (len, read) in [(limit + 1, false), (limit, true)] {
                let path = Path::new(DIR).join(file_name(Offset::ZERO, kind));
                let index = fs.open(&path, OpenMode::Existing).await.unwrap();
                index.set_len(0).await.unwrap();
                index.write_at(vec![0; len], 0).await.0.unwrap();
                fs.reset_counts();
                let mut opened =
                    SealedSegment::open(&fs, Path::new(DIR), PARTITION, Offset::ZERO, config)
                        .await
                        .unwrap();
                assert!(opened.index_rebuilt());
                assert_eq!(
                    fs.reads(extension).calls > 0,
                    read,
                    "{extension} of {len} bytes"
                );
                check(&mut opened, Offset::ZERO, &model).await;
            }
        }
    });
}

#[test]
fn preallocation_never_grows_a_log_past_the_largest_end() {
    let mut config = config(256, 512, 2, 64);
    config.limits.max_batch_len = 4096;
    config.max_segment_bytes = 8192;
    let fs = partition_fs();
    block_on(async {
        let active = create(&fs, Offset::ZERO, config).await;
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        assert_eq!(log.size().await.unwrap(), 8192, "capped at the largest end");
        drop(active);
        fs.crash();
        let (recovered, _) = ActiveSegment::recover(
            &fs,
            Path::new(DIR),
            PARTITION,
            Offset::ZERO,
            Some(Link::genesis(PARTITION)),
            Synced {
                point: None,
                unpointed: u32::MAX,
            },
            config,
        )
        .await
        .unwrap();
        assert_eq!(recovered.next_offset(), Offset::ZERO);
    });
}

#[test]
fn recovery_reports_a_sealed_segment_whose_batches_fill_it() {
    let fs = partition_fs();
    let mut link = Link::genesis(PARTITION);
    let mut batches = Vec::new();
    for i in 0..3 {
        let (batch, next) = raw_batch(Offset::new(i), link, 0, 1);
        link = next;
        batches.push(batch);
    }
    let len: usize = batches.iter().map(Vec::len).sum();
    let mut config = small();
    // The batches end exactly where the segment must, and the trailer after.
    config.max_segment_bytes = u32::try_from(SEGMENT_HEADER_LEN + len).unwrap();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, config).await;
        for batch in &batches {
            segment.append(batch).await.unwrap();
        }
        drop(segment.seal().await.unwrap());
        let (segment, recovered) = ActiveSegment::recover(
            &fs,
            Path::new(DIR),
            PARTITION,
            Offset::ZERO,
            Some(Link::genesis(PARTITION)),
            Synced {
                point: None,
                unpointed: u32::MAX,
            },
            config,
        )
        .await
        .unwrap();
        assert_eq!(segment.next_offset(), Offset::new(3));
        assert_eq!(recovered.end.get(), config.max_segment_bytes);
        assert_eq!(recovered.cut_bytes, SEAL_LEN as u64);
        assert_eq!((recovered.sealed, recovered.torn), (true, None));
    });
}

/// A full disk discards what was appended since the last flush, says from
/// which offset, and leaves the segment usable; a refused trailer
/// discards no batch.
#[test]
fn a_full_disk_discards_the_unflushed_batches_and_names_the_first() {
    let fs = partition_fs();
    let config = small();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, config).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let kept = fill(&mut segment, &mut chain, &[(spec(2, 100, 5), true)]).await;
        let discarded_from = |error: StorageError| match error {
            StorageError::DiskFull { discarded_from, .. } => discarded_from,
            other => panic!("{other:?}"),
        };
        fs.set_capacity(Some(fs.used_bytes()));
        let lost = chain.next(spec(3, 100, 6));
        segment.append(&lost.bytes).await.unwrap();
        let error = segment.flush().await.unwrap_err();
        assert_eq!(discarded_from(error), Some(lost.base));
        assert!(!segment.is_poisoned());
        assert_eq!(segment.next_offset(), lost.base);
        check(&mut segment, Offset::ZERO, &kept).await;

        // The cut gave back the preallocated space; take it again. With
        // nothing appended since the flush, the refused write is the
        // trailer.
        fs.set_capacity(Some(fs.used_bytes()));
        let Err(error) = segment.seal().await else {
            panic!("a segment was sealed on a full disk");
        };
        assert_eq!(discarded_from(error), None);
    });
}

#[derive(Clone, Copy, Debug)]
enum Stray {
    /// A whole copy of a later batch, as a misdirected write leaves.
    LaterBatch,
    /// An older copy of the same batch whose link the next batch does not
    /// follow, as a write lost before a crash leaves.
    StaleCopy,
}

#[test]
fn a_valid_batch_out_of_place_after_damage_is_damage_too() {
    for stray in [Stray::LaterBatch, Stray::StaleCopy] {
        let fs = partition_fs();
        block_on(async {
            let mut segment = create(&fs, Offset::ZERO, small()).await;
            let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
            let mut model = fill(&mut segment, &mut chain, &[(spec(1, 50, 2), false); 5]).await;
            let stale = chain.encode(spec(1, 50, 9));
            model.extend(fill(&mut segment, &mut chain, &[(spec(1, 50, 2), false); 7]).await);
            drop(segment.seal().await.unwrap());
            let log = file(&fs, Offset::ZERO, FileKind::Log).await;
            // The fifth batch fails its checksum, and the sixth holds a
            // batch that is valid on its own but does not belong there.
            let hit = &model[4];
            let at = u64::from(hit.position) + 80;
            let byte = log.read_at(Vec::with_capacity(1), at).await.1;
            log.write_at(vec![byte[0] ^ 0x40], at).await.0.unwrap();
            let bytes = match stray {
                Stray::LaterBatch => model[8].bytes.clone(),
                Stray::StaleCopy => stale.clone(),
            };
            assert_eq!(bytes.len(), model[5].bytes.len());
            log.write_at(bytes, u64::from(model[5].position))
                .await
                .0
                .unwrap();
            let expect = |damage: &Damage| {
                assert_eq!(damage.first, hit.base, "{stray:?}");
                assert_eq!(damage.resume, model[6].base, "{stray:?}");
                assert_eq!(damage.start, Position::new(hit.position), "{stray:?}");
                assert_eq!(damage.end, Position::new(model[6].position), "{stray:?}");
            };
            for rebuild in [false, true] {
                if rebuild {
                    file(&fs, Offset::ZERO, FileKind::OffsetIndex)
                        .await
                        .set_len(0)
                        .await
                        .unwrap();
                }
                let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
                assert_eq!(opened.index_rebuilt(), rebuild);
                for w in &model[4..6] {
                    let err = opened.find_offset(w.base).await.unwrap_err();
                    let StorageError::Damaged(damage) = err else {
                        panic!("{stray:?}: {err}");
                    };
                    expect(&damage);
                }
                let [damage] = opened.damages() else {
                    panic!("{stray:?}: {:?}", opened.damages());
                };
                expect(damage);
                for w in model[..4].iter().chain(&model[6..]) {
                    let found = opened.find_offset(w.base).await.unwrap().unwrap();
                    assert!(w.matches(&found), "{stray:?}: {found:?} vs {w:?}");
                }
                // Reading on from the damage serves the batches after it,
                // never the stray one.
                let mut out = Vec::new();
                let read = opened
                    .read(Position::new(model[6].position), 1 << 20, &mut out)
                    .await
                    .unwrap();
                assert_eq!(read.count, 6, "{stray:?}");
                let rest: Vec<u8> = model[6..].iter().flat_map(|w| w.bytes.clone()).collect();
                assert_eq!(out, rest, "{stray:?}");
            }
        });
    }
}

#[test]
fn damage_that_follows_damage_is_recorded_once() {
    let fs = partition_fs();
    let config = config(1, 512, 2, 4);
    block_on(async {
        let base = Offset::new(1000);
        let mut segment = create(&fs, base, config).await;
        let mut chain = Chain::new(base, Link::genesis(PARTITION));
        let specs = [
            (spec(1, 60, 0), false),
            (spec(1, 61, 1), false),
            (spec(1, 60, 2), false),
        ];
        let model = fill(&mut segment, &mut chain, &specs).await;
        drop(segment.seal().await.unwrap());
        // A copy of the second batch, one byte longer than the first, was
        // written over the first: it takes the second batch's first byte.
        let log = file(&fs, base, FileKind::Log).await;
        log.write_at(model[1].bytes.clone(), u64::from(model[0].position))
            .await
            .0
            .unwrap();
        let mut opened = open(&fs, base, config).await.unwrap();
        // The second batch is found damaged first, then the first, whose
        // damage ends where the second's starts.
        for _ in 0..3 {
            for w in model[..2].iter().rev() {
                let err = opened.find_offset(w.last).await.unwrap_err();
                assert!(matches!(err, StorageError::Damaged(_)), "{err}");
            }
        }
        let damages: Vec<_> = opened
            .damages()
            .iter()
            .map(|d| (d.first, d.resume, d.start.get(), d.end.get()))
            .collect();
        assert_eq!(
            damages,
            [
                (
                    model[0].base,
                    model[1].base,
                    model[0].position,
                    model[1].position
                ),
                (
                    model[1].base,
                    model[2].base,
                    model[1].position,
                    model[2].position
                ),
            ]
        );
        let found = opened.find_offset(model[2].base).await.unwrap().unwrap();
        assert!(model[2].matches(&found));
    });
}

/// Seven batches of one size, with index entries at the first, fourth and
/// seventh, sealed: what the next two tests damage.
async fn seven_indexed_at_thirds(fs: &MemFs) -> (Vec<Written>, SegmentConfig) {
    let probe = Chain::new(Offset::ZERO, Link::genesis(PARTITION))
        .encode(spec(1, 60, 0))
        .len();
    let config = config(u32::try_from(2 * probe + 1).unwrap(), 512, 2, 4);
    let mut segment = create(fs, Offset::ZERO, config).await;
    let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
    let specs: Vec<_> = (0..7).map(|i| (spec(1, 60, i), false)).collect();
    let model = fill(&mut segment, &mut chain, &specs).await;
    assert!(model.iter().all(|w| w.bytes.len() == probe));
    drop(segment.seal().await.unwrap());
    (model, config)
}

async fn flip_last_byte(fs: &MemFs, w: &Written) {
    let log = file(fs, Offset::ZERO, FileKind::Log).await;
    let at = u64::from(w.position) + w.bytes.len() as u64 - 1;
    let byte = log.read_at(Vec::with_capacity(1), at).await.1;
    log.write_at(vec![byte[0] ^ 0x01], at).await.0.unwrap();
}

fn spans(damages: &[Damage]) -> Vec<(Offset, Offset, u32, u32)> {
    damages
        .iter()
        .map(|d| (d.first, d.resume, d.start.get(), d.end.get()))
        .collect()
}

#[test]
fn a_batch_that_links_on_to_known_damage_is_read() {
    let fs = partition_fs();
    block_on(async {
        let (model, config) = seven_indexed_at_thirds(&fs).await;
        // The fourth batch, which an index entry places, and the second are
        // damaged; the third links on to where the fourth's damage starts.
        flip_last_byte(&fs, &model[1]).await;
        flip_last_byte(&fs, &model[3]).await;
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        assert!(!opened.index_rebuilt());
        for w in [&model[3], &model[1]] {
            let err = opened.find_offset(w.base).await.unwrap_err();
            assert!(matches!(err, StorageError::Damaged(_)), "{err}");
        }
        let found = opened.find_offset(model[2].base).await.unwrap().unwrap();
        assert!(model[2].matches(&found));
        let edge = |i: usize| (model[i].base, model[i + 1].base);
        assert_eq!(
            spans(opened.damages()),
            [1, 3].map(|i| (
                edge(i).0,
                edge(i).1,
                model[i].position,
                model[i + 1].position
            ))
        );
    });
}

#[test]
fn a_stray_copy_of_a_batch_past_the_damage_is_damage_too() {
    let fs = partition_fs();
    block_on(async {
        let (model, config) = seven_indexed_at_thirds(&fs).await;
        // The second batch is damaged and the third holds a copy of the
        // fourth, which is damaged too and found first.
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        log.write_at(model[3].bytes.clone(), u64::from(model[2].position))
            .await
            .0
            .unwrap();
        flip_last_byte(&fs, &model[1]).await;
        flip_last_byte(&fs, &model[3]).await;
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        assert!(!opened.index_rebuilt());
        for w in [&model[3], &model[1], &model[2]] {
            let err = opened.find_offset(w.base).await.unwrap_err();
            assert!(matches!(err, StorageError::Damaged(_)), "{err}");
        }
        // The copy is no place to read on from: the second batch's damage
        // runs to the fourth's.
        assert_eq!(
            spans(opened.damages()),
            [
                (
                    model[1].base,
                    model[3].base,
                    model[1].position,
                    model[3].position
                ),
                (
                    model[3].base,
                    model[4].base,
                    model[3].position,
                    model[4].position
                ),
            ]
        );
        for w in model[..1].iter().chain(&model[4..]) {
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found));
        }
    });
}

#[test]
fn damage_stops_at_a_batch_the_index_places() {
    let fs = partition_fs();
    block_on(async {
        let (model, config) = seven_indexed_at_thirds(&fs).await;
        // The batches before and after the fourth, which an index entry
        // places, are damaged: the fourth stands between two damages.
        flip_last_byte(&fs, &model[2]).await;
        flip_last_byte(&fs, &model[4]).await;
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        assert!(!opened.index_rebuilt());
        for w in [&model[2], &model[4]] {
            let err = opened.find_offset(w.base).await.unwrap_err();
            assert!(matches!(err, StorageError::Damaged(_)), "{err}");
        }
        let edge = |i: usize| (model[i].base, model[i + 1].base);
        assert_eq!(
            spans(opened.damages()),
            [2, 4].map(|i| (
                edge(i).0,
                edge(i).1,
                model[i].position,
                model[i + 1].position
            ))
        );
        for i in [0, 1, 3, 5, 6] {
            let found = opened.find_offset(model[i].base).await.unwrap().unwrap();
            assert!(model[i].matches(&found), "batch {i}");
        }
    });
}

#[test]
fn a_shifted_chain_that_meets_an_indexed_place_with_another_offset_is_damage() {
    let fs = partition_fs();
    block_on(async {
        let (model, config) = seven_indexed_at_thirds(&fs).await;
        // The second and third batches are copied one batch further on, so
        // the fourth batch, which an index entry places, is overwritten by
        // a copy of the third that links on to the copy of the second. The
        // second batch itself is damaged.
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let mut shifted = model[1].bytes.clone();
        shifted.extend_from_slice(&model[2].bytes);
        log.write_at(shifted, u64::from(model[2].position))
            .await
            .0
            .unwrap();
        flip_last_byte(&fs, &model[1]).await;
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        for w in &model[1..4] {
            let err = opened.find_offset(w.base).await.unwrap_err();
            assert!(matches!(err, StorageError::Damaged(_)), "{err}");
        }
        // The copies lead to the indexed place, but with the wrong offset:
        // no place to read on from, so the damage runs to the fifth batch.
        assert_eq!(
            spans(opened.damages()),
            [(
                model[1].base,
                model[4].base,
                model[1].position,
                model[4].position
            )]
        );
        for w in model[..1].iter().chain(&model[4..]) {
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found));
        }
    });
}

#[test]
fn bytes_past_the_last_batch_behind_a_seal_trailer_are_damage_that_refuses_no_read() {
    let fs = partition_fs();
    block_on(async {
        let mut segment = create(&fs, Offset::ZERO, small()).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let model = fill(&mut segment, &mut chain, &[(spec(2, 300, 1), false); 8]).await;
        drop(segment.seal().await.unwrap());
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        let last = model.last().unwrap();
        // Bytes that hold no batch, after the last one and before a trailer
        // that agrees with the batches on everything but where they end.
        let end = last.position + u32::try_from(last.bytes.len()).unwrap();
        let stray = 100;
        log.set_len(u64::from(end)).await.unwrap();
        let mut tail = vec![0x5a; stray as usize];
        tail.extend_from_slice(&seal_trailer(
            Offset::ZERO,
            end + stray,
            chain.next,
            chain.link,
        ));
        log.write_at(tail, u64::from(end)).await.0.unwrap();
        let mut opened = open(&fs, Offset::ZERO, small()).await.unwrap();
        let [damage] = *opened.damages() else {
            panic!("{:?}", opened.damages());
        };
        assert_eq!(
            (damage.first, damage.resume, damage.start, damage.end),
            (
                chain.next,
                chain.next,
                Position::new(end),
                Position::new(end + stray)
            ),
            "{damage}"
        );
        for w in &model {
            let found = opened.find_offset(w.base).await.unwrap().unwrap();
            assert!(w.matches(&found), "{found:?} vs {w:?}");
        }
        assert_eq!(opened.next_offset(), chain.next);
    });
}

#[test]
fn a_copy_of_a_later_batch_inside_damage_hides_no_batch_after_it() {
    let fs = partition_fs();
    block_on(async {
        let probe = Chain::new(Offset::ZERO, Link::genesis(PARTITION))
            .encode(spec(1, 60, 0))
            .len();
        // Only the first and last batches are indexed, so between them
        // nothing but known damage bounds a damage.
        let config = config(u32::try_from(9 * probe).unwrap(), 512, 2, 4);
        let mut segment = create(&fs, Offset::ZERO, config).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let specs: Vec<_> = (0..10).map(|i| (spec(1, 60, i), false)).collect();
        let model = fill(&mut segment, &mut chain, &specs).await;
        assert!(model.iter().all(|w| w.bytes.len() == probe));
        drop(segment.seal().await.unwrap());
        // The seventh batch is damaged; the second is too, and the third
        // holds a copy of the eighth, as a misdirected write leaves.
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        log.write_at(model[7].bytes.clone(), u64::from(model[2].position))
            .await
            .0
            .unwrap();
        flip_last_byte(&fs, &model[1]).await;
        flip_last_byte(&fs, &model[6]).await;
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        // A read from the sixth batch finds the seventh's damage first,
        // then a lookup finds the second's.
        let mut out = Vec::new();
        let read = opened
            .read(Position::new(model[5].position), 1 << 20, &mut out)
            .await
            .unwrap();
        assert_eq!(read.count, 1);
        let err = opened.find_offset(model[1].base).await.unwrap_err();
        assert!(matches!(err, StorageError::Damaged(_)), "{err}");
        // The copy is passed over: the batches after it link on to the
        // seventh batch's damage and are served.
        let edge = |i: usize, j: usize| {
            (
                model[i].base,
                model[j].base,
                model[i].position,
                model[j].position,
            )
        };
        assert_eq!(spans(opened.damages()), [edge(1, 3), edge(6, 7)]);
        for i in [0, 3, 4, 5, 7, 8, 9] {
            let found = opened.find_offset(model[i].base).await.unwrap().unwrap();
            assert!(model[i].matches(&found), "batch {i}");
        }
    });
}

#[test]
fn an_older_copy_of_the_last_batch_after_damage_is_never_served() {
    let fs = partition_fs();
    block_on(async {
        // Only the first batch is indexed, so the end of the segment is the
        // only place known to be right after the damage.
        let config = config(1 << 20, 512, 2, 4);
        let mut segment = create(&fs, Offset::ZERO, config).await;
        let mut chain = Chain::new(Offset::ZERO, Link::genesis(PARTITION));
        let specs: Vec<_> = (0..5).map(|i| (spec(1, 60, i), false)).collect();
        let mut model = fill(&mut segment, &mut chain, &specs).await;
        let stale = chain.encode(spec(1, 60, 99));
        model.extend(fill(&mut segment, &mut chain, &[(spec(1, 60, 5), false)]).await);
        assert_eq!(stale.len(), model[5].bytes.len());
        drop(segment.seal().await.unwrap());
        // The last batch holds the copy a lost write leaves: its offset and
        // the link it follows are right, its own link is not the one the
        // trailer records. The second batch is damaged.
        let log = file(&fs, Offset::ZERO, FileKind::Log).await;
        log.write_at(stale, u64::from(model[5].position))
            .await
            .0
            .unwrap();
        flip_last_byte(&fs, &model[1]).await;
        let mut opened = open(&fs, Offset::ZERO, config).await.unwrap();
        // No batch after the damage leads on to the end the trailer records,
        // so the damage runs to it and the copy is never served.
        assert_eq!(
            spans(opened.damages()),
            [(
                model[1].base,
                chain.next,
                model[1].position,
                model[5].position + u32::try_from(model[5].bytes.len()).unwrap()
            )]
        );
        for w in &model[1..] {
            let err = opened.find_offset(w.base).await.unwrap_err();
            assert!(matches!(err, StorageError::Damaged(_)), "{err}");
        }
        let found = opened.find_offset(model[0].base).await.unwrap().unwrap();
        assert!(model[0].matches(&found));
    });
}
