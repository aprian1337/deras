// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Segments on files: the active segment that takes appends, and sealed
//! segments opened from disk.
//!
//! The pure parts (header, indexes, write buffer, append checks) do no I/O;
//! this module drives them through the [`deras_io`] file traits, so the same
//! code runs on the in-memory files of the simulator and on the real driver.

use core::ops::ControlFlow;
use std::path::Path;
use std::sync::Arc;

use deras_io::{DIRECT_ALIGN, DirectBuf, File, Fs, OpenMode, is_no_space};
use deras_proto::batch::{HEADER_LEN, Link, MIN_BATCH_LEN};
use deras_proto::{Offset, PartitionUid};

use crate::config::{MAX_SEGMENT_END, SegmentConfig};
use crate::error::{Corruption, Damage, Position, StorageError};
use crate::header::{FileKind, HeaderError, SEGMENT_HEADER_LEN, SegmentHeader, file_name};
use crate::index::{
    DATA_START, IndexBuilder, IndexKind, IndexMark, IndexOwner, SparseIndex, TRAILER_LEN,
    check_file, decode_offsets, decode_times, encode_offsets, encode_times, trailer,
};
use crate::io::{read_exact_at, write_all_at, write_window_at};
use crate::raft_state::{RecoveryPoint, StateError};
use crate::scan::{self, Bounds, Expect, Meta, ReadBatches, Source, Walked};
use crate::seal::{SEAL_LEN, SealError, SealTrailer};
use crate::segment_cache::{SegmentCache, SegmentTag};
use crate::space::{DiskFull, FullCause};
use crate::stage::{Stage, Write};
use crate::state::{ActiveState, Appended, Tail};
use crate::write_buffers::WriteBuffers;

/// Pending index bytes written to an active index file at once. Active index
/// files are rebuilt after a crash, so they are written lazily and unsynced.
const INDEX_WRITE_BYTES: usize = 4096;

/// Where a scrub of a sealed segment goes on: the position of a batch and
/// its base offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ScrubPoint {
    pub(crate) position: u32,
    pub(crate) offset: Offset,
}

/// Where a batch lies in a segment file, as a lookup found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct BatchLocation {
    /// Where the batch starts.
    pub position: Position,
    /// Its length in bytes.
    pub len: u32,
    /// Offset of its first record.
    pub base_offset: Offset,
    /// Offset of its last record.
    pub last_offset: Offset,
    /// Largest timestamp of its records, in milliseconds since the epoch.
    pub max_timestamp_ms: i64,
}

impl From<Meta> for BatchLocation {
    fn from(meta: Meta) -> Self {
        Self {
            position: Position::new(meta.position),
            len: meta.len,
            base_offset: meta.base_offset,
            last_offset: meta.last_offset,
            max_timestamp_ms: meta.max_timestamp_ms,
        }
    }
}

/// What recovering an active segment found at the end of its log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovered {
    /// End of the last valid batch: where the log now ends.
    pub end: Position,
    /// Bytes cut from the log after `end`: never-written preallocated space,
    /// or batches whose write a crash interrupted.
    pub cut_bytes: u64,
    /// Why the log after `end` could not be read as a batch, when it held
    /// bytes other than zeros there: a write the crash tore. `None` when the
    /// log ended cleanly at `end`, ran into unwritten space, or ended with a
    /// seal trailer.
    pub torn: Option<Corruption>,
    /// Bytes of the write that was torn: from `end` to the last byte that is
    /// not zero. 0 when `torn` is `None`.
    pub torn_bytes: u64,
    /// Whether the log ended with a seal trailer that agrees with its
    /// batches: the process stopped after sealing the segment and before
    /// the next one was created. The trailer is cut with the rest, and the
    /// segment is active again with every batch it held.
    pub sealed: bool,
    /// Where checking batches began: the recovery point's end when it was
    /// used, so only the batches written after it were read, and the start
    /// of the log otherwise.
    pub scanned_from: Position,
    /// Whether the header failed its checks and was written again (see
    /// [`ActiveSegment::recover`]).
    pub header_rebuilt: bool,
    /// Whether the index files did not hold what the recovery point says they
    /// do, and were built again from the batches.
    pub index_rebuilt: bool,
}

/// What a segment's log is known to hold in full, for its recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Synced {
    /// The last recovery point, up to which every batch was synced.
    pub point: Option<RecoveryPoint>,
    /// How many bytes were synced after it at most, and may be damaged and
    /// not torn. Points are taken every so many bytes.
    pub unpointed: u32,
}

/// Where a scan ended, the indexes of what it read, and why it stopped short
/// of the end, if it did.
type Scanned = (Tail, IndexBuilder, Option<Corruption>);

/// Where damage must end: a position, the offset the batch there starts
/// with, and the link of the batch before it, when known.
#[derive(Clone, Copy, Debug)]
struct Until {
    position: u32,
    offset: Offset,
    link: Option<Link>,
}

/// Whether reading can go on from a batch found after damage.
#[derive(Clone, Copy, Debug)]
enum Lead {
    On,
    /// It cannot; the batches from it up to `checked_end` decoded in full
    /// and follow it.
    Off {
        checked_end: u32,
    },
}

/// Where a segment's reads go: through `cache` if given, which reads the
/// log for direct reads when there is one, and through the page cache
/// otherwise. The segment must have its tag in that cache.
fn source<'a, F>(
    log: &'a F,
    direct: Option<&'a F>,
    tag: Option<SegmentTag>,
    cache: Option<&'a mut SegmentCache>,
) -> Source<'a, F> {
    match (cache, tag) {
        (None, _) => Source::File(log),
        (Some(cache), Some(tag)) => Source::Cached {
            file: direct.unwrap_or(log),
            cache,
            tag,
        },
        (Some(_), None) => unreachable!("a segment is tagged before a cached read"),
    }
}

/// What lookups and reads need, shared by active and sealed segments.
#[derive(Debug)]
struct Reader<F> {
    log: F,
    /// The log opened for direct I/O, which appends and reads through the
    /// segment cache use when the partition has opened it.
    direct: Option<Arc<F>>,
    /// The segment's tag in the segment cache that read it last.
    tag: Option<SegmentTag>,
    header: SegmentHeader,
    config: SegmentConfig,
    scratch: Vec<u8>,
    /// Damaged ranges found so far, in file order. Nothing on disk records
    /// them: a segment opened again finds them again when it reads them.
    damages: Vec<Damage>,
    /// Where the damages that an index rebuilt around them never saw start.
    /// Their batches' timestamps are in no time entry.
    unindexed: Vec<u32>,
}

impl<F: File> Reader<F> {
    const fn new(log: F, header: SegmentHeader, config: SegmentConfig, scratch: Vec<u8>) -> Self {
        Self {
            log,
            direct: None,
            tag: None,
            header,
            config,
            scratch,
            damages: Vec::new(),
            unindexed: Vec::new(),
        }
    }

    /// The file appends go to: past the page cache if the partition opened
    /// one for that ([`ActiveSegment::set_direct`]) and the segment's blocks
    /// are as large as direct I/O needs.
    fn writer(&self) -> &F {
        let whole = (self.config.block_bytes as usize).is_multiple_of(DIRECT_ALIGN);
        self.direct
            .as_deref()
            .filter(|_| whole)
            .unwrap_or(&self.log)
    }

    /// Bounds of a scan from an index entry, through the file.
    fn bounds(&self, end: u32) -> Bounds<'_, F> {
        self.bounds_in(end, None)
    }

    /// Bounds of a scan from an index entry, through `cache` if given; the
    /// segment must have its tag in that cache ([`Self::tag_in`]).
    fn bounds_in<'a>(&'a self, end: u32, cache: Option<&'a mut SegmentCache>) -> Bounds<'a, F> {
        Bounds {
            source: source(&self.log, self.direct.as_deref(), self.tag, cache),
            partition: self.header.partition_uid,
            limits: self.config.limits,
            end,
            chunk: self.lookup_chunk(),
        }
    }

    /// Gives the segment its tag in `cache`, for reads through it.
    fn tag_in(&mut self, cache: &mut SegmentCache) {
        self.tag = Some(cache.tag(self.tag));
    }

    /// How much a lookup reads at once: an index interval and the batch
    /// that ends past it.
    fn lookup_chunk(&self) -> usize {
        scan::lookup_chunk(self.config.index_interval_bytes)
    }

    fn rel(&self, offset: Offset) -> Option<u32> {
        offset
            .get()
            .checked_sub(self.header.base_offset.get())
            .and_then(|rel| u32::try_from(rel).ok())
    }

    /// The batch holding `offset` among the batches before `visible`.
    async fn find_offset(
        &mut self,
        index: &SparseIndex,
        visible: Tail,
        offset: Offset,
        mut cache: Option<&mut SegmentCache>,
    ) -> Result<Option<BatchLocation>, StorageError> {
        if let Some(cache) = cache.as_deref_mut() {
            self.tag_in(cache);
        }
        if offset >= visible.next_offset {
            return Ok(None);
        }
        let Some(rel) = self.rel(offset) else {
            return Ok(None);
        };
        self.check_damage(offset)?;
        // An offset below the next one means at least one visible batch,
        // and so at least one visible index entry.
        let entry = index.floor(rel, visible.end).ok_or_else(|| {
            StorageError::corrupt(u64::from(DATA_START), Corruption::OffsetMissing { offset })
        })?;
        let start = Expect {
            offset: Some(self.at(entry.rel)),
            link: None,
        };
        let visit = |meta: &Meta| {
            if meta.last_offset >= offset {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        };
        let walked = self
            .walk_lookup(index, visible, entry.position, start, visit, cache)
            .await?;
        // The walk may have found the offset's batch damaged, and gone on.
        self.check_damage(offset)?;
        match walked {
            Walked::Stopped(meta) => {
                assert!(
                    meta.base_offset <= offset && offset <= meta.last_offset,
                    "the batch found holds the offset"
                );
                Ok(Some(meta.into()))
            }
            Walked::Finished(_) => Err(StorageError::corrupt(
                u64::from(visible.end),
                Corruption::OffsetMissing { offset },
            )),
        }
    }

    /// Fails with [`StorageError::Damaged`] if a known damage holds `offset`.
    fn check_damage(&self, offset: Offset) -> Result<(), StorageError> {
        match self
            .damages
            .iter()
            .find(|damage| damage.first <= offset && offset < damage.resume)
        {
            Some(&damage) => Err(StorageError::Damaged(Box::new(damage))),
            None => Ok(()),
        }
    }

    /// The known damage whose bytes hold `position`.
    fn damage_at(&self, position: u32) -> Option<Damage> {
        self.damages
            .iter()
            .find(|damage| damage.start.get() <= position && position < damage.end.get())
            .copied()
    }

    /// What bounds damage that ends no later than `limit`: the end of the
    /// visible batches, or known damage that starts there.
    fn until(&self, limit: u32, visible: Tail) -> Until {
        match self.damage_at(limit) {
            Some(damage) => {
                assert!(
                    damage.end.get() <= visible.end,
                    "known damage lies before the visible end"
                );
                Until {
                    position: limit,
                    offset: damage.first,
                    link: None,
                }
            }
            None => Until {
                position: visible.end,
                offset: visible.next_offset,
                link: Some(visible.last_link),
            },
        }
    }

    /// Where the next known damage after `position` starts, if before `end`.
    fn damage_after(&self, position: u32, end: u32) -> u32 {
        self.damages
            .iter()
            .map(|damage| damage.start.get())
            .find(|&start| start > position)
            .map_or(end, |start| start.min(end))
    }

    /// Records the damage that starts with the batch at `start`, which
    /// should begin with offset `first`, and finds where readable batches
    /// start again before `until`: the end of the batches, or known damage.
    async fn note_damage(
        &mut self,
        index: Option<&SparseIndex>,
        start: u32,
        first: Offset,
        corruption: Corruption,
        until: Until,
    ) -> Result<Damage, StorageError> {
        let found = self.resync(index, start, first, until).await?;
        let (end, resume) = match found {
            Some(meta) => {
                assert!(
                    meta.base_offset < until.offset,
                    "a resync finds batches before where the damage is bounded"
                );
                (meta.position, meta.base_offset)
            }
            // Offsets past where the damage is bounded, or bytes in a segment
            // that holds no offset: the segment's end disagrees with its
            // batches, which is no damage a read can step over.
            None if until.offset < first || until.offset == self.header.base_offset => {
                return Err(StorageError::corrupt(u64::from(start), corruption));
            }
            // Bytes that hold no offset are damaged, as when a batch was
            // written again, misdirected, over others: the damage is kept,
            // and refuses no read.
            None => (until.position, until.offset),
        };
        assert!(
            self.damage_at(start).is_none(),
            "damage at byte {start} is recorded once"
        );
        let damage = Damage {
            segment: self.header.base_offset,
            first,
            resume,
            start: Position::new(start),
            end: Position::new(end),
            corruption,
        };
        let Err(at) = self
            .damages
            .binary_search_by_key(&start, |known| known.start.get())
        else {
            unreachable!("damage at byte {start} is recorded once")
        };
        self.damages.insert(at, damage);
        Ok(damage)
    }

    /// The first batch after damage at `start` that reading can go on from:
    /// one that decodes in full with offsets from `first` up to `until`,
    /// and that [`leads_on`](Self::leads_on).
    async fn resync(
        &mut self,
        index: Option<&SparseIndex>,
        start: u32,
        first: Offset,
        until: Until,
    ) -> Result<Option<Meta>, StorageError> {
        let base = self.header.base_offset.get();
        // A batch the index places after where it was found was written to
        // the wrong place; no need to read on from it.
        let in_place = |meta: &Meta| {
            let rel = meta.base_offset.get().checked_sub(base);
            let rel = rel.and_then(|rel| u32::try_from(rel).ok());
            match (index, rel) {
                (Some(index), Some(rel)) => index
                    .floor(rel, until.position)
                    .is_none_or(|entry| entry.position <= meta.position),
                (None, _) | (_, None) => true,
            }
        };
        let mut after = start;
        // Each round tries a batch further on than the last.
        for _ in 0..scan::max_steps(start.min(until.position), until.position) {
            let mut scratch = core::mem::take(&mut self.scratch);
            // A resync reads in sequential chunks whatever the bounds say.
            let bounds = self.bounds(until.position);
            let found = scan::resync(bounds, after, first, in_place, &mut scratch).await;
            self.scratch = scratch;
            let Some(meta) = found? else {
                return Ok(None);
            };
            if meta.base_offset >= until.offset {
                // A copy of a batch past the damage, as a misdirected write
                // leaves: batches after it may still lead on.
                after = meta.position;
                continue;
            }
            match self.leads_on(index, &meta, until).await? {
                Lead::On => return Ok(Some(meta)),
                // Every batch the walk checked is on the same chain and would
                // end the same way, and a match inside a checked batch is that
                // batch's own bytes: look on after the last of them.
                Lead::Off { checked_end } => {
                    assert!(checked_end > meta.position, "a walk checks its first batch");
                    after = checked_end - 1;
                }
            }
        }
        unreachable!("a resync tries each batch once")
    }

    /// Where a scrub starts: the first batch.
    const fn scrub_start(&self) -> ScrubPoint {
        ScrubPoint {
            position: DATA_START,
            offset: self.header.base_offset,
        }
    }

    /// Checks the batches from `from` up to `tail`, as the scrubs of
    /// [`SealedSegment`] and [`ActiveSegment`] say.
    async fn scrub(
        &mut self,
        index: &SparseIndex,
        tail: Tail,
        from: ScrubPoint,
        max_bytes: u64,
    ) -> Result<(u64, Option<ScrubPoint>), StorageError> {
        let start = Expect {
            offset: Some(from.offset),
            link: None,
        };
        let mut checked = 0;
        let walked = self
            .walk_around(
                Some(index),
                tail,
                from.position,
                start,
                scan::SEQUENTIAL_CHUNK,
                |meta| {
                    checked += u64::from(meta.len);
                    if checked >= max_bytes {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                },
            )
            .await?;
        let next = match walked {
            Walked::Stopped(meta) => meta.last_offset.next().map(|offset| ScrubPoint {
                position: meta.end(),
                offset,
            }),
            Walked::Finished(_) => None,
        }
        .filter(|next| next.position < tail.end);
        let to = next.map_or(tail.end, |next| next.position);
        Ok((u64::from(to - from.position), next))
    }

    /// Whether the batches from `meta` on follow it, links included, as far
    /// as the next place known to be right: the batch an index entry places,
    /// or `until`. A batch written to the wrong place, or left over from a
    /// write that a crash cut and that was written again, does not get there.
    /// `meta` itself may be the batch an index entry places: it decoded in
    /// full, so it is right, and damage after it is damage of its own.
    async fn leads_on(
        &mut self,
        index: Option<&SparseIndex>,
        meta: &Meta,
        until: Until,
    ) -> Result<Lead, StorageError> {
        let anchor = index.and_then(|index| {
            index
                .offsets()
                .iter()
                .find(|entry| entry.position >= meta.position && entry.position < until.position)
                .map(|entry| (entry.position, self.at(entry.rel)))
        });
        let start = Expect {
            offset: Some(meta.base_offset),
            link: None,
        };
        let mut scratch = core::mem::take(&mut self.scratch);
        let bounds = Bounds {
            chunk: scan::SEQUENTIAL_CHUNK,
            ..self.bounds(until.position)
        };
        // `meta` decoded in full where it was found.
        let mut checked_end = meta.end();
        let walked = scan::walk(bounds, meta.position, start, &mut scratch, |next| {
            checked_end = next.end();
            if anchor.is_some_and(|(position, _)| next.position >= position) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await;
        self.scratch = scratch;
        let on = match (walked, anchor) {
            // The walk checked that the batch the index places links on.
            (Ok(Walked::Stopped(next)), Some((position, offset))) => {
                next.position == position && next.base_offset == offset
            }
            (Ok(Walked::Finished(Some(last))), None) => {
                last.last_offset.next() == Some(until.offset)
                    && until.link.is_none_or(|link| link == last.link)
            }
            (Ok(_) | Err(StorageError::Corrupt { .. }), _) => false,
            (Err(e), _) => return Err(e),
        };
        Ok(if on {
            Lead::On
        } else {
            Lead::Off { checked_end }
        })
    }

    /// Walks as [`walk_around`](Self::walk_around) does for a lookup, whose
    /// `visit` only looks. With no damage known, the walk is a plain one, so
    /// a lookup in a sound segment costs what it did before damage was
    /// tracked; a walk that meets damage starts again around it.
    async fn walk_lookup(
        &mut self,
        index: &SparseIndex,
        visible: Tail,
        from: u32,
        expect: Expect,
        visit: impl FnMut(&Meta) -> ControlFlow<()> + Copy,
        cache: Option<&mut SegmentCache>,
    ) -> Result<Walked, StorageError> {
        if self.damages.is_empty() {
            // The bounds are spelled out, not taken from `bounds_in`, so
            // that the walk borrows the scratch buffer in place.
            let bounds = Bounds {
                source: source(&self.log, self.direct.as_deref(), self.tag, cache),
                partition: self.header.partition_uid,
                limits: self.config.limits,
                end: visible.end,
                chunk: self.lookup_chunk(),
            };
            match scan::walk(bounds, from, expect, &mut self.scratch, visit).await {
                Err(StorageError::Corrupt { .. }) => {}
                done => return done,
            }
        }
        // Boxed: damage is rare, and walking around it would otherwise
        // enlarge every lookup's future. It reads through the page cache,
        // as damage is rare.
        let chunk = self.lookup_chunk();
        Box::pin(self.walk_around(Some(index), visible, from, expect, chunk, visit)).await
    }

    /// Walks the batches from `from` up to `visible.end` as [`scan::walk`]
    /// does, but around damage: a batch that fails a check is recorded as
    /// damage, and the walk goes on at the next readable batch, so `visit`
    /// sees every batch that can be read. A batch after damage need not
    /// link to the one before it. `expect.offset` must be set.
    async fn walk_around(
        &mut self,
        index: Option<&SparseIndex>,
        visible: Tail,
        mut from: u32,
        mut expect: Expect,
        chunk: usize,
        mut visit: impl FnMut(&Meta) -> ControlFlow<()>,
    ) -> Result<Walked, StorageError> {
        let mut last = None;
        // Each round ends the walk, passes one damage, or reaches the end,
        // and damage takes at least one batch's worth of bytes.
        for _ in 0..scan::max_steps(from.min(visible.end), visible.end) {
            // Damage can follow damage: pass all that is known here, so no
            // walk reads into known damage and records it again.
            while let Some(damage) = self.damage_at(from) {
                from = damage.end.get();
                expect = Expect {
                    offset: Some(damage.resume),
                    link: None,
                };
            }
            if from >= visible.end {
                return Ok(Walked::Finished(last));
            }
            let limit = self.damage_after(from, visible.end);
            let mut round_last: Option<Meta> = None;
            let mut scratch = core::mem::take(&mut self.scratch);
            let bounds = Bounds {
                chunk,
                ..self.bounds(limit)
            };
            let walked = scan::walk(bounds, from, expect, &mut scratch, |meta| {
                round_last = Some(*meta);
                visit(meta)
            })
            .await;
            self.scratch = scratch;
            if round_last.is_some() {
                last = round_last;
            }
            match walked {
                Ok(Walked::Stopped(meta)) => return Ok(Walked::Stopped(meta)),
                Ok(Walked::Finished(_)) => {
                    // At the end, which the next round stops at, or at the
                    // start of known damage, which it passes.
                    from = limit;
                }
                Err(StorageError::Corrupt {
                    position,
                    corruption,
                }) => {
                    let first = match round_last {
                        Some(meta) => meta.last_offset.next(),
                        None => expect.offset,
                    };
                    let Some(first) = first else {
                        return Err(StorageError::Corrupt {
                            position,
                            corruption,
                        });
                    };
                    let until = self.until(limit, visible);
                    // Boxed: damage is rare, and its search would otherwise
                    // enlarge every lookup's future.
                    Box::pin(self.note_damage(index, position.get(), first, corruption, until))
                        .await?;
                    from = position.get();
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!("a walk passes each damage once")
    }

    /// The first batch before `visible.end` whose largest timestamp is at
    /// or after `timestamp_ms`.
    async fn find_time(
        &mut self,
        index: &SparseIndex,
        visible: Tail,
        timestamp_ms: i64,
    ) -> Result<Option<BatchLocation>, StorageError> {
        let Some(span) = index.time_span(timestamp_ms, visible.end) else {
            // No batch before the end is indexed, so the index saw no damage
            // there either: any of it may hold the batch asked for.
            return match self.damages.first() {
                Some(&damage) => {
                    assert!(
                        damage.end.get() <= visible.end,
                        "known damage lies before the visible end"
                    );
                    Err(StorageError::Damaged(Box::new(damage)))
                }
                None => Ok(None),
            };
        };
        let start = Expect {
            offset: Some(self.at(span.from.rel)),
            link: None,
        };
        let through = span.through.map(|rel| self.at(rel));
        let late = |meta: &Meta| meta.max_timestamp_ms >= timestamp_ms;
        let visit = |meta: &Meta| {
            let past = through.is_some_and(|through| meta.base_offset >= through);
            if late(meta) || past {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        };
        let from = span.from.position;
        let walked = self
            .walk_lookup(index, visible, from, start, visit, None)
            .await?;
        // A damaged batch's timestamps cannot be read, so damage before where
        // the walk stopped may hold the batch asked for: damage the walk
        // passed, and damage before its start that the index never saw.
        // Damage before the start that the index saw held only earlier times.
        let stop = match walked {
            Walked::Stopped(meta) => meta.position,
            Walked::Finished(_) => visible.end,
        };
        let unseen = |d: &Damage| d.end.get() > from || self.unindexed.contains(&d.start.get());
        if let Some(&damage) = self
            .damages
            .iter()
            .find(|d| d.start.get() < stop && unseen(d))
        {
            return Err(StorageError::Damaged(Box::new(damage)));
        }
        match (walked, through) {
            (Walked::Stopped(meta), _) if late(&meta) => Ok(Some(meta.into())),
            // The time index promised a batch by `through`, and the log has none.
            (Walked::Stopped(meta), Some(through)) => Err(StorageError::corrupt(
                u64::from(meta.position),
                Corruption::OffsetMissing { offset: through },
            )),
            (Walked::Finished(_), Some(through)) => Err(StorageError::corrupt(
                u64::from(visible.end),
                Corruption::OffsetMissing { offset: through },
            )),
            (Walked::Stopped(_) | Walked::Finished(_), None) => Ok(None),
        }
    }

    /// Reads batches from `from` up to `end`, a batch boundary at or before
    /// the visible end, as [`scan::read`] does, but never into known damage.
    /// A batch after the first that the read finds damaged ends it, and is
    /// returned for the caller to record with [`Self::note_stopped`], so the
    /// read that starts at it reports the damage. Reads through `cache` need
    /// the segment tagged in it ([`Self::tag_in`]).
    async fn read(
        &self,
        end: u32,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
        mut cache: Option<&mut SegmentCache>,
    ) -> Result<(ReadBatches, Option<(Position, Corruption)>), StorageError> {
        if from.get() < DATA_START || from.get() > end {
            return Err(StorageError::OutOfRange {
                position: from,
                end: Position::new(end),
            });
        }
        if from.get() == end {
            return Ok((
                ReadBatches {
                    count: 0,
                    bytes: 0,
                    next: from,
                    last_offset: None,
                },
                None,
            ));
        }
        if let Some(damage) = self.damage_at(from.get()) {
            return Err(StorageError::Damaged(Box::new(damage)));
        }
        // A read stops short of known damage.
        let limit = self.damage_after(from.get(), end);
        let bounds = self.bounds_in(limit, cache.as_deref_mut());
        let (read, stopped) = scan::read(bounds, from.get(), max_bytes, out).await?;
        // The consumer is given the whole batches read, not all the bytes
        // read to find where they end.
        if let (Some(cache), Some(tag)) = (cache, self.tag) {
            cache.given(tag, from.get(), read.bytes);
        }
        Ok((read, stopped))
    }

    /// Records the damage a read stopped at, after the batches it returned,
    /// the last of which ends at `last`. The batches read stand either way;
    /// if the damage cannot be placed, the read that starts at it reports
    /// the failure.
    #[cold]
    async fn note_stopped(
        &mut self,
        index: &SparseIndex,
        visible: Tail,
        last: Option<Offset>,
        (position, corruption): (Position, Corruption),
    ) {
        if let Some(first) = last.and_then(Offset::next) {
            let until = self.until(self.damage_after(position.get(), visible.end), visible);
            self.note_damage(Some(index), position.get(), first, corruption, until)
                .await
                .ok();
        }
    }

    /// Indexes the batches before `point.end`, reading around damage.
    async fn index_up_to(&mut self, point: RecoveryPoint) -> Result<IndexBuilder, StorageError> {
        let (empty, builder) = self.empty();
        self.index_between(empty, point.tail(), builder).await
    }

    /// Indexes the batches from `from` to `to`, all of which were synced,
    /// reading around damage.
    async fn index_between(
        &mut self,
        from: Tail,
        to: Tail,
        mut builder: IndexBuilder,
    ) -> Result<IndexBuilder, StorageError> {
        let base = self.header.base_offset.get();
        let start = Expect {
            offset: Some(from.next_offset),
            link: Some(from.last_link),
        };
        self.walk_around(None, to, from.end, start, scan::SEQUENTIAL_CHUNK, |meta| {
            // Batches before the point hold offsets before its next offset,
            // whose distance from the base fits in 32 bits.
            if let Some(rel) =
                (meta.base_offset.get().checked_sub(base)).and_then(|rel| u32::try_from(rel).ok())
            {
                builder.observe(rel, meta.position, meta.max_timestamp_ms);
            }
            ControlFlow::Continue(())
        })
        .await?;
        self.mark_unindexed();
        Ok(builder)
    }

    /// Records that the index just built never saw the damage known so far.
    fn mark_unindexed(&mut self) {
        self.unindexed = self.damages.iter().map(|d| d.start.get()).collect();
    }

    /// The tail of a log with no batches, and a builder of its indexes.
    fn empty(&self) -> (Tail, IndexBuilder) {
        let tail = Tail {
            next_offset: self.header.base_offset,
            last_link: self.header.prev_link,
            last_term: None,
            end: DATA_START,
        };
        (tail, IndexBuilder::new(self.config.index_interval_bytes))
    }

    /// Reads every batch from `from.end` up to `end`, checking each and its
    /// chain from `from`, until the first byte that is not the next valid
    /// batch, and adds them to `builder`. Returns the tail after the last
    /// valid batch, the builder, and why reading stopped short of `end`, if
    /// it did.
    async fn scan_from(
        &mut self,
        from: Tail,
        mut builder: IndexBuilder,
        end: u32,
    ) -> Result<Scanned, StorageError> {
        let header = self.header;
        let base = header.base_offset.get();
        let start = Expect {
            offset: Some(from.next_offset),
            link: Some(from.last_link),
        };
        let mut last: Option<Meta> = None;
        let mut beyond = None;
        let mut scratch = core::mem::take(&mut self.scratch);
        let bounds = Bounds {
            chunk: scan::SEQUENTIAL_CHUNK,
            ..self.bounds(end)
        };
        let walked = scan::walk(bounds, from.end, start, &mut scratch, |meta| {
            // Appends keep every relative offset in 32 bits and never pass the
            // largest offset; a batch that does was not written by them.
            let rel = u32::try_from(meta.last_offset.get() - base)
                .ok()
                .zip(u32::try_from(meta.last_offset.get() - meta.base_offset.get()).ok());
            match rel {
                Some((rel_last, delta)) if meta.last_offset.next().is_some() => {
                    builder.observe(rel_last - delta, meta.position, meta.max_timestamp_ms);
                    last = Some(*meta);
                    ControlFlow::Continue(())
                }
                Some(_) | None => {
                    beyond = Some(Corruption::OffsetRange {
                        offset: meta.last_offset,
                    });
                    ControlFlow::Break(())
                }
            }
        })
        .await;
        self.scratch = scratch;
        let (stopped, at) = match walked {
            Ok(Walked::Finished(_)) => (None, end),
            Ok(Walked::Stopped(meta)) => (beyond, meta.position),
            Err(StorageError::Corrupt {
                corruption,
                position,
            }) => (Some(corruption), position.get()),
            Err(e) => return Err(e),
        };
        let tail = match last {
            None => from,
            Some(meta) => Tail {
                next_offset: meta
                    .last_offset
                    .next()
                    .unwrap_or_else(|| unreachable!("batches past the last offset are refused")),
                last_link: meta.link,
                last_term: Some(meta.term),
                end: meta.end(),
            },
        };
        assert_eq!(
            tail.end, at,
            "the scan stopped right after the last valid batch"
        );
        Ok((tail, builder, stopped))
    }

    /// Bytes from `end` to the last one that is not zero. Looks at least as
    /// far as `until`, where a torn write starts at the latest, and on to the
    /// first chunk of zeros, which nothing was written to.
    async fn written_after(&mut self, end: u32, until: u32, len: u64) -> Result<u64, StorageError> {
        let end = u64::from(end);
        let mut written = 0;
        for start in (end..len).step_by(scan::SEQUENTIAL_CHUNK) {
            let want = usize::try_from(len - start)
                .unwrap_or(usize::MAX)
                .min(scan::SEQUENTIAL_CHUNK);
            self.scratch.clear();
            read_exact_at(&self.log, &mut self.scratch, start, want)
                .await
                .map_err(StorageError::io("read log"))?;
            match self.scratch.iter().rposition(|&byte| byte != 0) {
                Some(last) => written = start - end + last as u64 + 1,
                None if start >= u64::from(until) => break,
                None => {}
            }
        }
        Ok(written)
    }

    /// Reads on from where a scan stopped if what stopped it is damage, and
    /// returns where the log ends then, with the bytes written after that.
    async fn past_damage(
        &mut self,
        (tail, index, stopped): Scanned,
        until: u32,
        end: u32,
        len: u64,
    ) -> Result<(Scanned, u64), StorageError> {
        let written = self.written_after(tail.end, until, len).await?;
        if written == 0 {
            return Ok(((tail, index, stopped), 0));
        }
        let Some(proof) = self.synced_past(tail, until, end).await? else {
            return Ok(((tail, index, stopped), written));
        };
        let index = self.index_between(tail, proof, index).await?;
        let scanned = self.scan_from(proof, index, end).await?;
        let written = self.written_after(scanned.0.end, until, len).await?;
        Ok((scanned, written))
    }

    /// The end of what is known to have been synced, if that is past `tail`,
    /// where the batches that can be read end: the last batch that starts
    /// before `until` and says that every batch before it was durable when it
    /// was written. What lies between is then damage and no torn write (ADR
    /// 0017).
    async fn synced_past(
        &mut self,
        tail: Tail,
        until: u32,
        end: u32,
    ) -> Result<Option<Tail>, StorageError> {
        let base = self.header.base_offset.get();
        let fits = |offset: Offset| u32::try_from(offset.get() - base).is_ok();
        let mut scratch = core::mem::take(&mut self.scratch);
        let bounds = self.bounds(end);
        let first = tail.next_offset;
        let found =
            scan::last_synced_before(bounds, tail.end, until, first, fits, &mut scratch).await;
        self.scratch = scratch;
        Ok(found?.map(|(position, info)| Tail {
            next_offset: info.base_offset,
            last_link: info.prev_link,
            last_term: Some(info.term),
            end: position,
        }))
    }

    /// Whether the log holds, at `tail.end` and short of `len`, a seal
    /// trailer that agrees with the batches before it.
    async fn sealed_at(&mut self, tail: Tail, len: u64) -> Result<bool, StorageError> {
        if u64::from(tail.end) + SEAL_LEN as u64 > len {
            return Ok(false);
        }
        self.scratch.clear();
        read_exact_at(&self.log, &mut self.scratch, u64::from(tail.end), SEAL_LEN)
            .await
            .map_err(StorageError::io("read log"))?;
        let block: &[u8; SEAL_LEN] = self
            .scratch
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exactly one trailer was read"));
        let header = self.header;
        Ok(SealTrailer::decode(
            block,
            header.partition_uid,
            header.base_offset,
            Position::new(tail.end),
        )
        .is_ok_and(|seal| seal.next_offset == tail.next_offset && seal.last_link == tail.last_link))
    }

    /// Whether the log holds only zeros in the first batch header's worth of
    /// bytes at `pos`, short of `len`.
    async fn zeros_at(&mut self, pos: u32, len: u64) -> Result<bool, StorageError> {
        let want = usize::try_from(len - u64::from(pos))
            .unwrap_or(usize::MAX)
            .min(HEADER_LEN);
        self.scratch.clear();
        read_exact_at(&self.log, &mut self.scratch, u64::from(pos), want)
            .await
            .map_err(StorageError::io("read log"))?;
        Ok(self.scratch.iter().all(|&byte| byte == 0))
    }

    fn at(&self, rel: u32) -> Offset {
        Offset::new(self.header.base_offset.get() + u64::from(rel))
    }
}

async fn open_file<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
    kind: FileKind,
    mode: OpenMode,
) -> Result<S::File, StorageError> {
    let op = match (kind, mode) {
        (FileKind::Log, OpenMode::CreateNew) => "create log",
        (FileKind::Log, _) => "open log",
        (FileKind::OffsetIndex, _) => "open offset index",
        (FileKind::TimeIndex, _) => "open time index",
    };
    fs.open(&dir.join(file_name(base, kind)), mode)
        .await
        .map_err(StorageError::io(op))
}

/// Reads and checks the header of a log file `len` bytes long.
///
/// A log longer than a segment can be is not refused here: recovery reads
/// no further than a segment and cuts the rest, which only a misdirected
/// write can have put there.
async fn read_header<F: File>(
    log: &F,
    len: u64,
    partition: PartitionUid,
    base_offset: Offset,
) -> Result<SegmentHeader, StorageError> {
    if len < u64::from(DATA_START) {
        return Err(StorageError::corrupt(0, Corruption::FileSize { len }));
    }
    let mut scratch = Vec::with_capacity(SEGMENT_HEADER_LEN);
    read_exact_at(log, &mut scratch, 0, SEGMENT_HEADER_LEN)
        .await
        .map_err(StorageError::io("read segment header"))?;
    let block: &[u8; SEGMENT_HEADER_LEN] = scratch
        .as_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!("exactly one header was read"));
    SegmentHeader::decode(block, partition, base_offset)
        .map_err(|e| StorageError::corrupt(0, e.into()))
}

/// Whether a header that fails `error` was damaged after it was written, as
/// opposed to written by another format or for another segment.
async fn is_damage<F: File>(log: &F, error: HeaderError) -> Result<bool, StorageError> {
    match error {
        // A header for another partition or segment passed its checksum: it
        // was copied, not damaged.
        HeaderError::WrongPartition { .. } | HeaderError::WrongBaseOffset { .. } => Ok(false),
        // The version is checked before the checksum, so a damaged version
        // byte reads as an unknown version too. Only a header whose checksum
        // holds was written whole by another format, and is never rewritten:
        // that format's data would be lost.
        HeaderError::UnknownVersion { .. } => {
            let mut block = Vec::with_capacity(SEGMENT_HEADER_LEN);
            read_exact_at(log, &mut block, 0, SEGMENT_HEADER_LEN)
                .await
                .map_err(StorageError::io("read segment header"))?;
            let block: &[u8; SEGMENT_HEADER_LEN] = block
                .as_slice()
                .try_into()
                .unwrap_or_else(|_| unreachable!("exactly one header was read"));
            Ok(!SegmentHeader::checksum_holds(block))
        }
        HeaderError::BadMagic | HeaderError::Checksum { .. } | HeaderError::ReservedNotZero => {
            Ok(true)
        }
    }
}

/// Cuts whatever follows the last batch of a recovered log, a torn write or
/// preallocated zeros, syncs the batches a process crash left in the page
/// cache, and returns the part of the last block that ends at `end`.
async fn cut_at<F: File>(log: &F, end: u32, block: usize) -> Result<Vec<u8>, StorageError> {
    // A file that ends there already is left as it is.
    log.set_len(u64::from(end))
        .await
        .map_err(StorageError::io("truncate log"))?;
    // Batches in the page cache are on no disk yet: make them durable before
    // they count as written.
    log.sync_data()
        .await
        .map_err(StorageError::io("sync log"))?;
    let partial = end as usize % block;
    let mut last_block = Vec::with_capacity(partial);
    read_exact_at(
        log,
        &mut last_block,
        u64::from(end) - partial as u64,
        partial,
    )
    .await
    .map_err(StorageError::io("read log"))?;
    Ok(last_block)
}

/// Reads the header of an active log, or writes it again from what
/// `rebuild_from` records when it is damaged. Pass `rebuild_from` only under
/// a recovery point for this segment: the point was written after the header
/// was synced, so a header that fails its checks there was damaged since,
/// and everything it records is known from elsewhere.
async fn recover_header<F: File>(
    log: &F,
    len: u64,
    partition: PartitionUid,
    base_offset: Offset,
    rebuild_from: Option<Link>,
    config: SegmentConfig,
) -> Result<(SegmentHeader, bool), StorageError> {
    match (
        read_header(log, len, partition, base_offset).await,
        rebuild_from,
    ) {
        (Ok(header), _) => Ok((header, false)),
        (
            Err(
                e @ StorageError::Corrupt {
                    corruption: Corruption::Header(error),
                    ..
                },
            ),
            Some(prev_link),
        ) => {
            if !is_damage(log, error).await? {
                return Err(e);
            }
            let header = rebuild_header(log, partition, base_offset, prev_link, config).await?;
            Ok((header, true))
        }
        (Err(e), _) => Err(e),
    }
}

/// Writes the header of the newest segment again, from what the file name,
/// the partition and the segment before it record, and syncs it. When the
/// segment was created is lost and is written as the epoch, so the segment
/// rolls at its next append.
async fn rebuild_header<F: File>(
    log: &F,
    partition: PartitionUid,
    base_offset: Offset,
    prev_link: Link,
    config: SegmentConfig,
) -> Result<SegmentHeader, StorageError> {
    let header = SegmentHeader::new(partition, base_offset, prev_link, 0);
    let block = config.block_bytes as usize;
    let (result, _) = write_all_at(log, header.encode().to_vec(), 0, block).await;
    result.map_err(StorageError::io("write segment header"))?;
    log.sync_data()
        .await
        .map_err(StorageError::io("sync log"))?;
    Ok(header)
}

/// Whether the newest segment of a partition was being created when the
/// process stopped: its header was never made durable, and nothing after the
/// header was written. Such a segment holds no batch and can be created again.
///
/// # Errors
///
/// [`StorageError::Io`] if the log cannot be opened or read.
pub(crate) async fn is_unborn<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
) -> Result<bool, StorageError> {
    let log = open_file(fs, dir, base, FileKind::Log, OpenMode::Existing).await?;
    let len = log
        .size()
        .await
        .map_err(StorageError::io("read log size"))?;
    let mut buf = Vec::with_capacity(scan::SEQUENTIAL_CHUNK);
    // One step per chunk of the file, which preallocation made.
    for start in (u64::from(DATA_START)..len).step_by(scan::SEQUENTIAL_CHUNK) {
        let want = usize::try_from(len - start)
            .unwrap_or(usize::MAX)
            .min(scan::SEQUENTIAL_CHUNK);
        buf.clear();
        read_exact_at(&log, &mut buf, start, want)
            .await
            .map_err(StorageError::io("read log"))?;
        if buf.iter().any(|&byte| byte != 0) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Index entries a recovery point vouches for, and their checksums.
#[derive(Clone, Copy, Debug, Default)]
struct Written {
    offsets: usize,
    times: usize,
    offset_crc: u32,
    time_crc: u32,
}

impl Written {
    const fn of(point: RecoveryPoint) -> Self {
        Self {
            offsets: point.offset_entries as usize,
            times: point.time_entries as usize,
            offset_crc: point.offset_crc,
            time_crc: point.time_crc,
        }
    }
}

impl Written {
    /// Cuts the index files to the entries the point vouches for.
    async fn truncate<F: File>(&self, idx: &F, tix: &F) -> Result<(), StorageError> {
        for (file, entries, kind) in [
            (idx, self.offsets, IndexKind::Offsets),
            (tix, self.times, IndexKind::Times),
        ] {
            file.set_len((entries * kind.entry_len()) as u64)
                .await
                .map_err(StorageError::io("truncate index"))?;
        }
        Ok(())
    }
}

/// Reads and checks the header and the seal trailer of a sealed log.
async fn read_head<F: File>(
    log: &F,
    partition: PartitionUid,
    base_offset: Offset,
    scratch: &mut Vec<u8>,
) -> Result<(SegmentHeader, SealTrailer), StorageError> {
    let len = log
        .size()
        .await
        .map_err(StorageError::io("read log size"))?;
    // The batches end where the seal trailer starts.
    let end = len
        .checked_sub(SEAL_LEN as u64)
        .and_then(|end| u32::try_from(end).ok())
        .filter(|&end| end >= DATA_START)
        .ok_or_else(|| StorageError::corrupt(0, Corruption::FileSize { len }))?;
    scratch.clear();
    read_exact_at(log, scratch, 0, SEGMENT_HEADER_LEN)
        .await
        .map_err(StorageError::io("read segment header"))?;
    let block: &[u8; SEGMENT_HEADER_LEN] = scratch
        .as_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!("exactly one header was read"));
    let header = SegmentHeader::decode(block, partition, base_offset)
        .map_err(|e| StorageError::corrupt(0, e.into()))?;
    scratch.clear();
    read_exact_at(log, scratch, u64::from(end), SEAL_LEN)
        .await
        .map_err(StorageError::io("read seal trailer"))?;
    let block: &[u8; SEAL_LEN] = scratch
        .as_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!("exactly one trailer was read"));
    let seal = SealTrailer::decode(block, partition, base_offset, Position::new(end))
        .map_err(|e| StorageError::corrupt(u64::from(end), e.into()))?;
    Ok((header, seal))
}

/// Opens a segment's offset and time indexes, creating any that are missing.
async fn open_indexes<S: Fs>(
    fs: &S,
    dir: &Path,
    base_offset: Offset,
) -> Result<[S::File; 2], StorageError> {
    let idx = open_file(
        fs,
        dir,
        base_offset,
        FileKind::OffsetIndex,
        OpenMode::Create,
    )
    .await?;
    let tix = open_file(fs, dir, base_offset, FileKind::TimeIndex, OpenMode::Create).await?;
    Ok([idx, tix])
}

/// Checks that a segment's header follows the segment before it.
fn check_chain(header: &SegmentHeader, prev_link: Option<Link>) -> Result<(), StorageError> {
    match prev_link {
        Some(expected) if header.prev_link != expected => Err(StorageError::corrupt(
            0,
            Corruption::ChainBroken {
                expected,
                found: header.prev_link,
            },
        )),
        Some(_) | None => Ok(()),
    }
}

/// Returns the recovery point if it belongs to this segment, refusing a log
/// shorter than what the point says was synced.
fn usable_point(
    point: Option<RecoveryPoint>,
    base_offset: Offset,
    len: u64,
) -> Result<Option<RecoveryPoint>, StorageError> {
    // A checksummed record names this segment: recovering it without the
    // point could cut synced batches, so a point that cannot be used is
    // refused, never passed over.
    let point = point.filter(|point| point.base_offset == base_offset);
    if point.is_some_and(|point| !point.fits()) {
        return Err(StorageError::RaftState(StateError::Point));
    }
    match point {
        Some(point) if u64::from(point.end.get()) > len => Err(StorageError::corrupt(
            len,
            Corruption::SyncedLost {
                synced: point.end,
                len,
            },
        )),
        _ => Ok(point),
    }
}

impl RecoveryPoint {
    /// Whether the point could have been taken in any segment: its end,
    /// offsets, and index entries agree. `max_segment_bytes` does not bound
    /// it, since a segment written before the setting was lowered keeps its
    /// length.
    fn fits(&self) -> bool {
        let end = self.end.get();
        let rel_next = self.next_offset.get().checked_sub(self.base_offset.get());
        let most = u64::from(end.saturating_sub(DATA_START)) / MIN_BATCH_LEN as u64 + 1;
        end >= DATA_START
            && rel_next.is_some_and(|rel| rel <= 1 << 32)
            && (end == DATA_START) == (rel_next == Some(0))
            && u64::from(self.offset_entries) <= most
            && self.time_entries <= self.offset_entries
            && (self.offset_entries == 0) == (end == DATA_START)
    }

    /// The tail of the segment at the point.
    const fn tail(&self) -> Tail {
        Tail {
            next_offset: self.next_offset,
            last_link: self.last_link,
            last_term: self.last_term,
            end: self.end.get(),
        }
    }
}

/// Reads back the index entries `point` vouches for and resumes building
/// the indexes after them, or `None` if the files do not hold them.
async fn resume_index<F: File>(
    idx: &F,
    tix: &F,
    point: RecoveryPoint,
    config: SegmentConfig,
) -> Result<Option<IndexBuilder>, StorageError> {
    let written = Written::of(point);
    let offsets = read_prefix(idx, IndexKind::Offsets, written.offsets, written.offset_crc).await?;
    let times = read_prefix(tix, IndexKind::Times, written.times, written.time_crc).await?;
    let index = offsets.zip(times).and_then(|(offsets, times)| {
        SparseIndex::from_entries(
            decode_offsets(&offsets),
            decode_times(&times),
            point.end.get(),
        )
    });
    Ok(index.map(|index| {
        IndexBuilder::resume(config.index_interval_bytes, index, point.max_timestamp_ms)
    }))
}

/// The first `entries` entries of an index file, if it holds them and they
/// have checksum `crc`.
async fn read_prefix<F: File>(
    file: &F,
    kind: IndexKind,
    entries: usize,
    crc: u32,
) -> Result<Option<Vec<u8>>, StorageError> {
    let want = entries * kind.entry_len();
    let len = file
        .size()
        .await
        .map_err(StorageError::io("read index size"))?;
    if len < want as u64 {
        return Ok(None);
    }
    let mut bytes = Vec::with_capacity(want);
    read_exact_at(file, &mut bytes, 0, want)
        .await
        .map_err(StorageError::io("read index"))?;
    Ok((crc32c::crc32c(&bytes) == crc).then_some(bytes))
}

/// Removes the three files of the segment starting at `base`, those that exist.
pub(crate) async fn remove_files<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
) -> Result<(), StorageError> {
    for kind in [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex] {
        match fs.remove(&dir.join(file_name(base, kind))).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(StorageError::io("remove segment file")(e)),
        }
    }
    Ok(())
}

/// The segment that takes appends.
///
/// Appended batches are staged in an aligned buffer and written in whole
/// blocks. [`flush`](Self::flush) writes them and makes them visible to
/// lookups and reads; [`sync`](Self::sync) also makes them durable. Readers
/// never see part of a batch.
///
/// A write the file system refuses for lack of space
/// ([`deras_io::is_no_space`]) discards every batch appended since the last
/// flush: the log is cut back to the visible batches and synced, so none of
/// the discarded batches can come back after a crash, and the segment stays
/// usable with [`StorageError::DiskFull`] as the answer. Any other failed or
/// cancelled write or sync poisons the segment: what is on disk is then
/// unknown, and every later operation fails with [`StorageError::Poisoned`]
/// until the partition recovers it from disk.
#[derive(Debug)]
pub struct ActiveSegment<F> {
    reader: Reader<F>,
    idx: F,
    tix: F,
    /// The partition's directory, to name the disk when it is full.
    dir: Arc<Path>,
    state: ActiveState,
    /// The batches lookups and reads see: those written by the last flush.
    visible: Tail,
    /// Where the index stood at the last flush.
    visible_index: IndexMark,
    /// End of the batches made durable by the last sync.
    durable_end: u32,
    stage: Stage,
    /// Size the log file has been extended to.
    allocated: u64,
    idx_written: usize,
    tix_written: usize,
    /// CRC32C of the entries written to each index file.
    idx_crc: u32,
    tix_crc: u32,
    /// Entries of each index file made durable.
    idx_synced: usize,
    tix_synced: usize,
    /// The buffer index entries are written from, kept between writes so
    /// that the append path does not allocate one each time (architecture
    /// rule 4).
    index_buf: Vec<u8>,
    poisoned: bool,
}

impl<F: File> ActiveSegment<F> {
    /// Creates the files of a new segment in `dir` and writes its header.
    ///
    /// The log is preallocated and its header synced, and so is `dir`, so the
    /// new files survive a crash; the index files start empty. `dir` must
    /// exist.
    ///
    /// # Errors
    ///
    /// [`StorageError::Config`] for unusable settings, and
    /// [`StorageError::Io`] if a file exists already or cannot be written.
    pub async fn create<S>(
        fs: &S,
        dir: &Path,
        header: SegmentHeader,
        config: SegmentConfig,
    ) -> Result<Self, StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let base = header.base_offset;
        let log = open_file(fs, dir, base, FileKind::Log, OpenMode::CreateNew).await?;
        let idx = open_file(fs, dir, base, FileKind::OffsetIndex, OpenMode::CreateNew).await?;
        let tix = open_file(fs, dir, base, FileKind::TimeIndex, OpenMode::CreateNew).await?;
        let block = config.block_bytes as usize;
        let (result, _) = write_all_at(&log, header.encode().to_vec(), 0, block).await;
        result.map_err(StorageError::io("write segment header"))?;
        // Never past the largest end, or the segment could not be opened again.
        let cap =
            u64::from(config.max_segment_bytes).next_multiple_of(u64::from(config.block_bytes));
        let allocated = u64::from(config.preallocate_bytes)
            .min(cap)
            .max(SEGMENT_HEADER_LEN as u64);
        log.set_len(allocated)
            .await
            .map_err(StorageError::io("preallocate log"))?;
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        // A new file survives a crash only once its directory is synced too
        // (ADR 0006); without it, a crash after a roll could drop the
        // segment and every batch acknowledged in it.
        fs.sync_dir(dir)
            .await
            .map_err(StorageError::io("sync partition directory"))?;
        let state = ActiveState::new(header, config);
        let visible = state.tail();
        Ok(Self {
            reader: Reader::new(log, header, config, Vec::new()),
            idx,
            tix,
            dir: Arc::from(dir),
            visible_index: state.index_mark(),
            state,
            visible,
            durable_end: DATA_START,
            stage: Stage::new(
                config.write_buffer_bytes as usize,
                block,
                u64::from(DATA_START),
            ),
            allocated,
            idx_written: 0,
            tix_written: 0,
            idx_crc: 0,
            tix_crc: 0,
            idx_synced: 0,
            tix_synced: 0,
            index_buf: Vec::new(),
            poisoned: false,
        })
    }

    /// Opens the newest segment of a partition after a stop or a crash, and
    /// makes it the active segment again.
    ///
    /// The header is checked, and so is `prev_link`, the link the segment
    /// must follow, when the caller knows it. Batches are then read and
    /// checked: checksums, partition, limits, dense offsets and the chain of
    /// links. Reading stops at the first byte that is not the next valid
    /// batch, which is where the batches written before the crash end: what
    /// follows is unwritten space or a write the crash tore. The log is cut
    /// there and synced, so every batch it keeps is durable before anyone
    /// reads it, and appends continue after the last batch.
    ///
    /// With a recovery point for this segment (ADR 0010), the batches before
    /// it were synced along with the index entries for them: those entries
    /// are read back and checked against the point, and only the batches
    /// after the point are read. A checksum failure among the batches before
    /// the point is never taken for the end of the log; reads find it. Without
    /// a point, or when the index files do not match it, every batch is read
    /// from the start and the indexes are rebuilt; a batch that fails a check
    /// before the point's end is then recorded as damage, never cut.
    ///
    /// Past the point, or without one, a batch that fails a check may be a
    /// write that the crash tore, and the log is cut there, unless a later
    /// batch says that everything before it was durable: then it is damage
    /// too (ADR 0017). Such a batch is looked for in the `unpointed` bytes
    /// after the point, as many as are synced at most before the next point
    /// is taken.
    ///
    /// # Errors
    ///
    /// [`StorageError::Corrupt`] at position 0 if the file is too short, or
    /// the header fails a check or does not follow `prev_link`. A header
    /// damaged after a recovery point for this segment was written is
    /// written again instead, when `prev_link` is known;
    /// [`StorageError::Corrupt`] if the log ends before the point;
    /// [`StorageError::RaftState`] if the point does not fit the segment;
    /// [`StorageError::Io`] if a file cannot be opened, read, cut or synced.
    pub async fn recover<S>(
        fs: &S,
        dir: &Path,
        partition: PartitionUid,
        base_offset: Offset,
        prev_link: Option<Link>,
        synced: Synced,
        config: SegmentConfig,
    ) -> Result<(Self, Recovered), StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let log = open_file(fs, dir, base_offset, FileKind::Log, OpenMode::Existing).await?;
        let len = log
            .size()
            .await
            .map_err(StorageError::io("read log size"))?;
        let point = usable_point(synced.point, base_offset, len)?;
        let (header, header_rebuilt) = recover_header(
            &log,
            len,
            partition,
            base_offset,
            prev_link.filter(|_| point.is_some()),
            config,
        )
        .await?;
        check_chain(&header, prev_link)?;
        // Bounded by what the format allows and not by `max_segment_bytes`,
        // which may have been lowered since the batches were written. The
        // next append then rolls the segment.
        let scan_end = u32::try_from(len).unwrap_or(MAX_SEGMENT_END);
        let mut reader = Reader::new(log, header, config, Vec::new());
        let [idx, tix] = open_indexes(fs, dir, base_offset).await?;
        let resumed = match point {
            Some(point) => resume_index(&idx, &tix, point, config).await?,
            None => None,
        };
        let index_rebuilt = point.is_some() && resumed.is_none();
        let (from, builder, written, closed) = match (point, resumed) {
            (Some(point), Some(builder)) => {
                (point.tail(), builder, Written::of(point), point.closed)
            }
            (Some(point), None) => {
                // The indexes cannot be resumed: rebuild them up to the
                // point. Every batch before it was synced, so one that fails
                // a check is damage, never a torn write.
                let builder = reader.index_up_to(point).await?;
                (point.tail(), builder, Written::default(), false)
            }
            (None, _) => {
                let (from, builder) = reader.empty();
                (from, builder, Written::default(), false)
            }
        };
        // A log closed at the point holds nothing past it, so a clean
        // restart reads no batches: only that no write followed the close.
        let (mut tail, mut index, mut stopped) = if closed && reader.zeros_at(from.end, len).await?
        {
            (from, builder, None)
        } else {
            reader.scan_from(from, builder, scan_end).await?
        };
        // Sealing writes the trailer before the next segment is created, so
        // a crash in between leaves the newest segment sealed: whole, with
        // nothing torn.
        let sealed = reader.sealed_at(tail, len).await?;
        let until = point.map_or(scan_end, |point| {
            scan_end.min(point.end.get().saturating_add(synced.unpointed))
        });
        let mut torn_bytes = 0;
        if stopped.is_some() && !sealed {
            let stop = (tail, index, stopped);
            ((tail, index, stopped), torn_bytes) =
                reader.past_damage(stop, until, scan_end, len).await?;
        }
        let end = tail.end;
        let block = config.block_bytes as usize;
        let last_block = cut_at(&reader.log, end, block).await?;
        // Index entries past those the point vouches for were not synced and
        // are written again from the rebuilt indexes.
        written.truncate(&idx, &tix).await?;
        let state = ActiveState::resume(header, config, tail, index);
        let segment = Self {
            reader,
            idx,
            tix,
            dir: Arc::from(dir),
            visible: tail,
            visible_index: state.index_mark(),
            durable_end: end,
            stage: Stage::resume(
                config.write_buffer_bytes as usize,
                block,
                u64::from(end),
                &last_block,
            ),
            state,
            allocated: u64::from(end),
            idx_written: written.offsets,
            tix_written: written.times,
            idx_crc: written.offset_crc,
            tix_crc: written.time_crc,
            idx_synced: written.offsets,
            tix_synced: written.times,
            index_buf: Vec::new(),
            poisoned: false,
        };
        let recovered = Recovered {
            end: Position::new(end),
            cut_bytes: len - u64::from(end),
            torn: stopped.filter(|_| torn_bytes > 0),
            torn_bytes,
            sealed,
            scanned_from: Position::new(from.end),
            header_rebuilt,
            index_rebuilt,
        };
        Ok((segment, recovered))
    }

    /// Makes every appended batch durable, and the index entries for them,
    /// and returns the recovery point that records it (ADR 0010), or `None`
    /// when a full disk kept some of the index entries from being written:
    /// a point vouches for every entry of its batches.
    ///
    /// # Errors
    ///
    /// As for [`sync`](Self::sync): a failed write or sync of an index file
    /// poisons the segment too.
    pub(crate) async fn checkpoint(&mut self) -> Result<Option<RecoveryPoint>, StorageError> {
        self.sync().await?;
        self.write_index(IndexKind::Offsets, 0).await?;
        self.write_index(IndexKind::Times, 0).await?;
        let index = self.state.index();
        if self.idx_written < index.offsets().len() || self.tix_written < index.times().len() {
            return Ok(None);
        }
        if self.idx_synced < self.idx_written {
            self.poisoned = true;
            self.idx
                .sync_data()
                .await
                .map_err(StorageError::io("sync index"))?;
            self.poisoned = false;
            self.idx_synced = self.idx_written;
        }
        if self.tix_synced < self.tix_written {
            self.poisoned = true;
            self.tix
                .sync_data()
                .await
                .map_err(StorageError::io("sync index"))?;
            self.poisoned = false;
            self.tix_synced = self.tix_written;
        }
        let tail = self.state.tail();
        assert_eq!(tail.end, self.durable_end, "every batch is synced");
        let count = |n: usize| {
            u32::try_from(n).unwrap_or_else(|_| unreachable!("entries of a segment fit in 32 bits"))
        };
        Ok(Some(RecoveryPoint {
            base_offset: self.reader.header.base_offset,
            end: Position::new(tail.end),
            next_offset: tail.next_offset,
            last_link: tail.last_link,
            last_term: tail.last_term,
            max_timestamp_ms: self.state.max_timestamp_ms(),
            offset_entries: count(self.idx_written),
            time_entries: count(self.tix_written),
            offset_crc: self.idx_crc,
            time_crc: self.tix_crc,
            closed: false,
        }))
    }

    /// Appends whole batches starting at `from` to `out`, as
    /// [`read`](Self::read) does, but none past `end`, the end of a batch
    /// at or before the visible end.
    pub(crate) async fn read_to(
        &mut self,
        end: Position,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        self.check()?;
        assert!(
            end.get() <= self.visible.end,
            "reads stay inside the visible batches"
        );
        let (read, stopped) = self
            .reader
            .read(end.get(), from, max_bytes, out, None)
            .await?;
        if let Some(stopped) = stopped {
            let visible = self.visible;
            Box::pin(self.reader.note_stopped(
                self.state.index(),
                visible,
                read.last_offset,
                stopped,
            ))
            .await;
        }
        Ok(read)
    }

    /// [`read_to`](Self::read_to) through the shard's segment cache.
    pub(crate) async fn read_to_cached(
        &mut self,
        end: Position,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut SegmentCache,
    ) -> Result<ReadBatches, StorageError> {
        self.check()?;
        assert!(
            end.get() <= self.visible.end,
            "reads stay inside the visible batches"
        );
        self.reader.tag_in(cache);
        let (read, stopped) = self
            .reader
            .read(end.get(), from, max_bytes, out, Some(cache))
            .await?;
        if let Some(stopped) = stopped {
            let visible = self.visible;
            Box::pin(self.reader.note_stopped(
                self.state.index(),
                visible,
                read.last_offset,
                stopped,
            ))
            .await;
        }
        Ok(read)
    }

    /// [`find_offset`](Self::find_offset) through the shard's segment cache.
    pub(crate) async fn find_offset_cached(
        &mut self,
        offset: Offset,
        cache: &mut SegmentCache,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.check()?;
        self.reader
            .find_offset(self.state.index(), self.visible, offset, Some(cache))
            .await
    }

    /// Whether the log still needs a handle for direct I/O.
    pub(crate) const fn wants_direct(&self) -> bool {
        self.reader.direct.is_none()
    }

    /// Gives the segment the handle for direct I/O on its log.
    pub(crate) fn set_direct(&mut self, file: F) {
        self.reader.direct = Some(Arc::new(file));
    }

    /// The handle for direct I/O, once there is one.
    pub(crate) fn direct(&self) -> Option<Arc<F>> {
        self.reader.direct.clone()
    }

    /// Whether appends bypass the kernel's page cache.
    pub(crate) fn writes_directly(&self) -> bool {
        self.reader.writer().is_direct()
    }

    /// The damaged ranges found in the segment so far, in file order.
    #[must_use]
    pub fn damages(&self) -> &[Damage] {
        &self.reader.damages
    }

    /// The largest timestamp of its batches, or `i64::MIN` without any.
    pub(crate) const fn max_timestamp_ms(&self) -> i64 {
        self.state.max_timestamp_ms()
    }

    /// The segment's header.
    #[must_use]
    pub const fn header(&self) -> &SegmentHeader {
        &self.reader.header
    }

    /// The offset the next batch must start at.
    #[must_use]
    pub const fn next_offset(&self) -> Offset {
        self.state.tail().next_offset
    }

    /// The link the next batch must store as `prev_link`.
    #[must_use]
    pub const fn last_link(&self) -> Link {
        self.state.tail().last_link
    }

    /// End of the appended batches, flushed or not.
    #[must_use]
    pub const fn end(&self) -> Position {
        Position::new(self.state.tail().end)
    }

    /// End of the batches lookups and reads see.
    #[must_use]
    pub const fn visible_end(&self) -> Position {
        Position::new(self.visible.end)
    }

    /// The offset after the last batch lookups and reads see.
    #[must_use]
    pub const fn visible_next_offset(&self) -> Offset {
        self.visible.next_offset
    }

    /// End of the batches made durable by the last sync.
    #[must_use]
    pub const fn durable_end(&self) -> Position {
        Position::new(self.durable_end)
    }

    /// Whether an earlier failure left the segment unusable.
    #[must_use]
    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Marks the segment unusable until the partition recovers it from
    /// disk: what the log does when a sync of its directory fails.
    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
    }

    const fn check(&self) -> Result<(), StorageError> {
        if self.poisoned {
            Err(StorageError::Poisoned)
        } else {
            Ok(())
        }
    }

    /// Appends one encoded batch.
    ///
    /// The batch is checked first (see [`AppendError`](crate::AppendError));
    /// a refused batch changes nothing. An accepted batch is staged and
    /// becomes visible at the next [`flush`](Self::flush). Whole buffers are
    /// written as they fill.
    ///
    /// # Errors
    ///
    /// [`StorageError::Append`] if the batch is refused, and
    /// [`StorageError::DiskFull`], [`StorageError::Io`] or
    /// [`StorageError::Poisoned`] as for [`flush`](Self::flush). On a full
    /// disk, `discarded_from` counts this batch too.
    ///
    /// # Panics
    ///
    /// Only if the segment's own accounting of staged bytes is broken: a bug.
    pub async fn append(&mut self, batch: &[u8]) -> Result<Appended, StorageError> {
        self.check()?;
        let appended = self.state.append(batch)?;
        self.stage_bytes(batch).await?;
        assert_eq!(
            self.stage.end(),
            u64::from(self.state.tail().end),
            "every appended byte is staged or written"
        );
        Ok(appended)
    }

    /// Writes the staged bytes and makes every appended batch visible.
    ///
    /// # Errors
    ///
    /// [`StorageError::DiskFull`] if the file system has no space for a
    /// write: every batch appended since the last flush is discarded, from
    /// `discarded_from` on, and the segment stays usable.
    /// [`StorageError::Io`] if a write fails otherwise, which poisons the
    /// segment, and [`StorageError::Poisoned`] after an earlier failure.
    pub async fn flush(&mut self) -> Result<(), StorageError> {
        self.check()?;
        if self.stage.is_dirty() {
            self.write_stage().await?;
        }
        self.visible = self.state.tail();
        self.visible_index = self.state.index_mark();
        self.write_index(IndexKind::Offsets, INDEX_WRITE_BYTES)
            .await?;
        self.write_index(IndexKind::Times, INDEX_WRITE_BYTES).await
    }

    /// Flushes and then makes every appended batch durable.
    ///
    /// # Errors
    ///
    /// As for [`flush`](Self::flush). A failed sync poisons the segment and
    /// is never retried: the kernel may have dropped the pages it failed to
    /// write.
    pub async fn sync(&mut self) -> Result<(), StorageError> {
        self.flush().await?;
        if self.durable_end == self.visible.end {
            return Ok(());
        }
        self.poisoned = true;
        self.reader
            .log
            .sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        self.poisoned = false;
        self.durable_end = self.visible.end;
        Ok(())
    }

    /// Has appends take turns on `buffers` with other segments.
    pub(crate) fn share(&mut self, buffers: &WriteBuffers) {
        self.stage.share(buffers.clone());
    }

    /// Stages `bytes` after those staged before, writing whole buffers as
    /// they fill.
    async fn stage_bytes(&mut self, bytes: &[u8]) -> Result<(), StorageError> {
        let mut rest = bytes;
        while !rest.is_empty() {
            // A stage is never left full, so it always takes some bytes.
            let taken = self.stage.push(rest);
            assert!(taken > 0, "a stage that is not full takes bytes");
            rest = &rest[taken..];
            if self.stage.is_full() {
                self.write_stage().await?;
            }
        }
        Ok(())
    }

    async fn write_stage(&mut self) -> Result<(), StorageError> {
        self.poisoned = true;
        let needed = self.stage.padded_end();
        if needed > self.allocated {
            let config = self.reader.config;
            let chunk = u64::from(config.preallocate_bytes);
            let cap =
                u64::from(config.max_segment_bytes).next_multiple_of(u64::from(config.block_bytes));
            let allocated = needed.next_multiple_of(chunk).min(cap).max(needed);
            match self.reader.log.set_len(allocated).await {
                Ok(()) => self.allocated = allocated,
                // Boxed, so the rare discard does not grow every write's future.
                Err(source) if is_no_space(&source) => {
                    return Box::pin(self.discard_unflushed(None)).await;
                }
                Err(source) => {
                    return Err(StorageError::Io {
                        op: "preallocate log",
                        source,
                    });
                }
            }
        }
        let Write { buf, pos, data_len } = self.stage.take();
        let block = self.reader.config.block_bytes as usize;
        let file = self.reader.writer();
        let (result, buf) = write_window_at(file, buf, pos, block).await;
        match result {
            Ok(()) => {
                self.stage.restore(Write { buf, pos, data_len });
                self.poisoned = false;
                Ok(())
            }
            Err(source) if is_no_space(&source) => {
                Box::pin(self.discard_unflushed(Some(buf))).await
            }
            Err(source) => Err(StorageError::Io {
                op: "write log",
                source,
            }),
        }
    }

    /// After the file system refused a write for lack of space, discards
    /// everything appended or staged since the last flush, and always
    /// returns [`StorageError::DiskFull`] or the failure that kept it from
    /// discarding.
    ///
    /// The log is cut back to the visible batches and synced: a batch that
    /// was written whole before the refused write must not come back after a
    /// crash, or a producer told to retry would find it stored twice. The
    /// segment stays poisoned if the cut or the sync fails. `buf` is the
    /// stage's buffer back from the refused write, if it was handed out.
    async fn discard_unflushed(&mut self, buf: Option<DirectBuf>) -> Result<(), StorageError> {
        let end = self.visible.end;
        let log = &self.reader.log;
        log.set_len(u64::from(end))
            .await
            .map_err(StorageError::io("truncate log"))?;
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        // The next write rewrites the last partial block, so its data is
        // staged again from the file, as after a recovery.
        let block = self.reader.config.block_bytes as usize;
        let partial = end as usize % block;
        let mut last_block = Vec::with_capacity(partial);
        read_exact_at(
            log,
            &mut last_block,
            u64::from(end) - partial as u64,
            partial,
        )
        .await
        .map_err(StorageError::io("read log"))?;
        self.stage.rewind(buf, u64::from(end), &last_block);
        let discarded = self.state.tail().next_offset > self.visible.next_offset;
        self.state.rewind(self.visible, self.visible_index);
        assert!(
            self.idx_written <= self.visible_index.offsets()
                && self.tix_written <= self.visible_index.times(),
            "index files hold only entries of flushed batches"
        );
        self.allocated = u64::from(end);
        self.durable_end = end;
        self.poisoned = false;
        Err(StorageError::DiskFull {
            full: DiskFull {
                path: Arc::clone(&self.dir),
                cause: FullCause::NoSpace,
            },
            discarded_from: discarded.then_some(self.visible.next_offset),
        })
    }

    /// Writes pending entries of one index once at least `min_bytes` wait.
    async fn write_index(&mut self, kind: IndexKind, min_bytes: usize) -> Result<(), StorageError> {
        let index = self.state.index();
        let (file, written, total) = match kind {
            IndexKind::Offsets => (&self.idx, self.idx_written, index.offsets().len()),
            IndexKind::Times => (&self.tix, self.tix_written, index.times().len()),
        };
        if (total - written) * kind.entry_len() < min_bytes.max(1) {
            return Ok(());
        }
        // Reused from write to write: once it has grown to the largest batch
        // of entries, encoding allocates nothing.
        let mut bytes = core::mem::take(&mut self.index_buf);
        bytes.clear();
        match kind {
            IndexKind::Offsets => encode_offsets(&index.offsets()[written..], &mut bytes),
            IndexKind::Times => encode_times(&index.times()[written..], &mut bytes),
        }
        let pos = (written * kind.entry_len()) as u64;
        self.poisoned = true;
        let (result, bytes) = write_all_at(file, bytes, pos, 1).await;
        match result {
            Ok(()) => self.poisoned = false,
            // The entries stay pending and are written again from the same
            // place later; nothing reads an active index file before a
            // crash, which rebuilds it from the log.
            Err(source) if is_no_space(&source) => {
                self.poisoned = false;
                self.index_buf = bytes;
                return Ok(());
            }
            Err(source) => {
                return Err(StorageError::Io {
                    op: "write index",
                    source,
                });
            }
        }
        match kind {
            IndexKind::Offsets => {
                self.idx_written = total;
                self.idx_crc = crc32c::crc32c_append(self.idx_crc, &bytes);
            }
            IndexKind::Times => {
                self.tix_written = total;
                self.tix_crc = crc32c::crc32c_append(self.tix_crc, &bytes);
            }
        }
        self.index_buf = bytes;
        Ok(())
    }

    /// The visible batch holding `offset`, if any.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails, and [`StorageError::Corrupt`] if
    /// the log does not hold what the segment wrote.
    pub async fn find_offset(
        &mut self,
        offset: Offset,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.check()?;
        self.reader
            .find_offset(self.state.index(), self.visible, offset, None)
            .await
    }

    /// The first visible batch whose largest timestamp is at or after
    /// `timestamp_ms`, if any.
    ///
    /// # Errors
    ///
    /// As for [`find_offset`](Self::find_offset).
    pub async fn find_time(
        &mut self,
        timestamp_ms: i64,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.check()?;
        self.reader
            .find_time(self.state.index(), self.visible, timestamp_ms)
            .await
    }

    /// Appends whole visible batches starting at `from` to `out`: as many
    /// as fit in `max_bytes`, and always the first. `from` is the position
    /// of a batch, from a [`BatchLocation`] or an earlier read.
    ///
    /// Every batch is checked again as it is read.
    ///
    /// # Errors
    ///
    /// [`StorageError::OutOfRange`] if `from` is not inside the visible
    /// batches, and otherwise as for [`find_offset`](Self::find_offset).
    pub async fn read(
        &mut self,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        self.check()?;
        let (read, stopped) = self
            .reader
            .read(self.visible.end, from, max_bytes, out, None)
            .await?;
        if let Some(stopped) = stopped {
            let visible = self.visible;
            Box::pin(self.reader.note_stopped(
                self.state.index(),
                visible,
                read.last_offset,
                stopped,
            ))
            .await;
        }
        Ok(read)
    }

    /// Where a scrub of the segment starts: its first batch.
    pub(crate) const fn scrub_start(&self) -> ScrubPoint {
        self.reader.scrub_start()
    }

    /// Reads and checks the batches from `from` up to the end of the visible
    /// batches, as a sealed segment's scrub does: until at least
    /// `max_bytes` have been checked or the visible batches end.
    ///
    /// # Errors
    ///
    /// [`StorageError::Poisoned`] after a failed write or sync, and
    /// [`StorageError::Io`] if a read fails.
    pub(crate) async fn scrub(
        &mut self,
        from: ScrubPoint,
        max_bytes: u64,
    ) -> Result<(u64, Option<ScrubPoint>), StorageError> {
        self.check()?;
        self.reader
            .scrub(self.state.index(), self.visible, from, max_bytes)
            .await
    }

    /// Seals the segment: writes every batch and, right after the last, the
    /// seal trailer that records where they end (ADR 0008); cuts the log
    /// after the trailer and syncs it; then writes both index files with
    /// their trailers.
    ///
    /// # Errors
    ///
    /// As for [`sync`](Self::sync); the segment is consumed either way, and
    /// after a failure the partition recovers it from disk.
    pub async fn seal(mut self) -> Result<SealedSegment<F>, StorageError> {
        self.write_seal().await?;
        Ok(self.into_sealed())
    }

    /// Does the writing of [`seal`](Self::seal), and keeps the segment: on
    /// [`StorageError::DiskFull`] it stays active and usable, with the
    /// trailer discarded, and batches too if the flush was refused. Index
    /// files a full disk keeps from being written are rebuilt when the
    /// segment is opened again.
    ///
    /// # Panics
    ///
    /// Only if the segment's own accounting of staged bytes is broken: a bug.
    pub(crate) async fn write_seal(&mut self) -> Result<(), StorageError> {
        self.flush().await?;
        let tail = self.visible;
        let header = self.reader.header;
        let seal = SealTrailer::new(
            header.partition_uid,
            header.base_offset,
            Position::new(tail.end),
            tail.next_offset,
            tail.last_link,
        );
        // Staged like a batch, the trailer is written in whole aligned blocks,
        // and the block it shares with the last batch keeps that batch's bytes.
        self.stage_bytes(&seal.encode()).await?;
        self.write_stage().await?;
        let end = u64::from(tail.end) + SEAL_LEN as u64;
        assert_eq!(self.stage.end(), end, "the trailer follows the last batch");
        self.poisoned = true;
        let log = &self.reader.log;
        log.set_len(end)
            .await
            .map_err(StorageError::io("truncate log"))?;
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        let owner = IndexOwner {
            partition_uid: self.reader.header.partition_uid,
            base_offset: self.reader.header.base_offset,
        };
        let index = self.state.index();
        seal_index(
            &self.idx,
            IndexKind::Offsets,
            owner,
            index,
            self.idx_written,
        )
        .await?;
        seal_index(&self.tix, IndexKind::Times, owner, index, self.tix_written).await?;
        // Sealed, the segment takes no more appends: only `into_sealed`.
        self.durable_end = tail.end;
        Ok(())
    }

    /// The segment as sealed, after [`write_seal`](Self::write_seal).
    pub(crate) fn into_sealed(self) -> SealedSegment<F> {
        SealedSegment {
            reader: self.reader,
            tail: self.visible,
            index: self.state.into_index(),
            index_rebuilt: false,
        }
    }

    /// Seals the segment and creates the next one in `dir`, which starts at
    /// this one's next offset and links to its last batch.
    ///
    /// # Errors
    ///
    /// As for [`seal`](Self::seal) and [`create`](Self::create).
    pub async fn roll<S>(
        self,
        fs: &S,
        dir: &Path,
        created_at_ms: i64,
    ) -> Result<(SealedSegment<F>, Self), StorageError>
    where
        S: Fs<File = F>,
    {
        let config = self.reader.config;
        let sealed = self.seal().await?;
        let header = SegmentHeader::new(
            sealed.header().partition_uid,
            sealed.next_offset(),
            sealed.last_link(),
            created_at_ms,
        );
        let next = Self::create(fs, dir, header, config).await?;
        Ok((sealed, next))
    }
}

/// Writes the rest of an index file and its trailer, cuts it, and syncs it.
///
/// A full disk leaves the file without its trailer and is no error: the
/// indexes are in memory, and opening the segment again rebuilds the file.
async fn seal_index<F: File>(
    file: &F,
    kind: IndexKind,
    owner: IndexOwner,
    index: &SparseIndex,
    written: usize,
) -> Result<(), StorageError> {
    let mut bytes = Vec::new();
    match kind {
        IndexKind::Offsets => encode_offsets(index.offsets(), &mut bytes),
        IndexKind::Times => encode_times(index.times(), &mut bytes),
    }
    let tail = trailer(kind, owner, &bytes);
    let from = written * kind.entry_len();
    assert!(
        from <= bytes.len(),
        "no more entries are written than exist"
    );
    let mut rest = bytes.split_off(from);
    rest.extend_from_slice(&tail);
    let len = (from + rest.len()) as u64;
    let (result, _) = write_all_at(file, rest, from as u64, 1).await;
    match result {
        Ok(()) => {}
        Err(source) if is_no_space(&source) => return Ok(()),
        Err(source) => {
            return Err(StorageError::Io {
                op: "write index",
                source,
            });
        }
    }
    file.set_len(len)
        .await
        .map_err(StorageError::io("truncate index"))?;
    file.sync_data()
        .await
        .map_err(StorageError::io("sync index"))
}

/// A sealed segment: read-only, with its indexes in memory.
#[derive(Debug)]
pub struct SealedSegment<F> {
    reader: Reader<F>,
    tail: Tail,
    index: SparseIndex,
    index_rebuilt: bool,
}

impl<F: File> SealedSegment<F> {
    /// Opens the sealed segment of `partition` starting at `base_offset`.
    ///
    /// The header and the seal trailer are checked, and the index files are
    /// used if their trailers are valid and their entries agree with the log;
    /// the batches after the last index entry are read and checked. Otherwise
    /// the indexes are rebuilt from the log, checking every batch, and written
    /// back. Either way the last batch must be the one the seal trailer
    /// records, so a log cut short is refused, never read as a shorter one.
    ///
    /// # Errors
    ///
    /// [`StorageError::Corrupt`] if the header, the seal trailer or a batch
    /// fails a check, the log ends inside a batch, or the batches end other
    /// than the seal trailer records; [`StorageError::Io`] if a file cannot be
    /// opened, read or written.
    pub async fn open<S>(
        fs: &S,
        dir: &Path,
        partition: PartitionUid,
        base_offset: Offset,
        config: SegmentConfig,
    ) -> Result<Self, StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let log = open_file(fs, dir, base_offset, FileKind::Log, OpenMode::Existing).await?;
        let mut scratch = Vec::with_capacity(SEGMENT_HEADER_LEN);
        let (header, seal) = read_head(&log, partition, base_offset, &mut scratch).await?;
        let end = seal.end.get();
        let idx = open_file(
            fs,
            dir,
            base_offset,
            FileKind::OffsetIndex,
            OpenMode::Create,
        )
        .await?;
        let tix = open_file(fs, dir, base_offset, FileKind::TimeIndex, OpenMode::Create).await?;
        let mut segment = Self {
            reader: Reader::new(log, header, config, scratch),
            tail: Tail {
                next_offset: base_offset,
                last_link: header.prev_link,
                last_term: None,
                end,
            },
            index: SparseIndex::default(),
            index_rebuilt: false,
        };
        let owner = IndexOwner {
            partition_uid: partition,
            base_offset,
        };
        // Each entry stands for a batch of its own, and a batch is at least
        // MIN_BATCH_LEN bytes; a larger file is not read.
        let max_entries = (end - DATA_START) as usize / MIN_BATCH_LEN;
        let offsets = load_index(&idx, IndexKind::Offsets, owner, max_entries).await?;
        let times = load_index(&tix, IndexKind::Times, owner, max_entries).await?;
        let loaded = offsets.zip(times).and_then(|(o, t)| {
            SparseIndex::from_entries(decode_offsets(&o), decode_times(&t), end)
        });
        if let Some(index) = loaded
            && segment.adopt(index).await?
        {
            segment.check_seal(&seal)?;
            return Ok(segment);
        }
        segment.rebuild(&seal).await?;
        segment.check_seal(&seal)?;
        // Indexes over damage are not kept: the next open finds it again.
        if segment.reader.damages.is_empty() {
            segment.persist(&idx, &tix, owner).await?;
        }
        Ok(segment)
    }

    /// Checks the header and the seal trailer of the sealed segment of
    /// `partition` starting at `base_offset`, reading nothing else, and
    /// returns them. A log opens its sealed segments this way, and
    /// [`open`](Self::open)s each on first use.
    ///
    /// # Errors
    ///
    /// As for [`open`](Self::open), for the header and the seal trailer.
    pub async fn check<S>(
        fs: &S,
        dir: &Path,
        partition: PartitionUid,
        base_offset: Offset,
        config: SegmentConfig,
    ) -> Result<(SegmentHeader, SealTrailer), StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let log = open_file(fs, dir, base_offset, FileKind::Log, OpenMode::Existing).await?;
        let mut scratch = Vec::with_capacity(SEGMENT_HEADER_LEN);
        read_head(&log, partition, base_offset, &mut scratch).await
    }

    /// Checks that the batches end as the seal trailer records.
    fn check_seal(&self, seal: &SealTrailer) -> Result<(), StorageError> {
        let at = u64::from(self.tail.end);
        if self.tail.next_offset != seal.next_offset {
            return Err(StorageError::corrupt(
                at,
                SealError::NextOffset {
                    sealed: seal.next_offset,
                    found: self.tail.next_offset,
                }
                .into(),
            ));
        }
        if self.tail.last_link != seal.last_link {
            return Err(StorageError::corrupt(
                at,
                SealError::LastLink {
                    sealed: seal.last_link,
                    found: self.tail.last_link,
                }
                .into(),
            ));
        }
        Ok(())
    }

    /// Uses `index` if the batches after its last entry agree with it, and
    /// finds the tail of the log. Returns whether it was used.
    async fn adopt(&mut self, index: SparseIndex) -> Result<bool, StorageError> {
        let end = self.tail.end;
        let Some(&last) = index.offsets().last() else {
            // No entries: right only for a log with no batches.
            if end == DATA_START {
                self.index = index;
                return Ok(true);
            }
            return Ok(false);
        };
        let interval = self.reader.config.index_interval_bytes;
        let start = Expect {
            offset: Some(self.reader.at(last.rel)),
            link: None,
        };
        let mut scratch = core::mem::take(&mut self.reader.scratch);
        // An entry is due once a batch starts `interval` past the last one;
        // a batch that late means the index is missing entries.
        let walked = scan::walk(
            self.reader.bounds(end),
            last.position,
            start,
            &mut scratch,
            |meta| {
                if meta.position - last.position >= interval {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            },
        )
        .await;
        self.reader.scratch = scratch;
        match walked {
            Ok(Walked::Finished(Some(meta))) if self.reader.rel(meta.last_offset).is_some() => {
                self.set_tail(&meta)?;
                self.index = index;
                Ok(true)
            }
            // A missing entry, or a batch the entry does not point to, is the
            // index's fault: the full rebuild finds any fault in the log.
            Ok(Walked::Finished(_) | Walked::Stopped(_)) | Err(StorageError::Corrupt { .. }) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Reads every batch from the start, checking each and its chain, and
    /// builds the indexes from them. A batch that fails a check is recorded
    /// as damage, and the batches after it are read and indexed too.
    async fn rebuild(&mut self, seal: &SealTrailer) -> Result<(), StorageError> {
        let end = self.tail.end;
        let base = self.reader.header.base_offset.get();
        let start = Expect {
            offset: Some(self.reader.header.base_offset),
            link: Some(self.reader.header.prev_link),
        };
        let sealed = Tail {
            next_offset: seal.next_offset,
            last_link: seal.last_link,
            last_term: None,
            end,
        };
        let mut builder = IndexBuilder::new(self.reader.config.index_interval_bytes);
        let mut overflow = None;
        let walked = self
            .reader
            .walk_around(
                None,
                sealed,
                DATA_START,
                start,
                scan::SEQUENTIAL_CHUNK,
                |meta| {
                    if let Ok(rel_last) = u32::try_from(meta.last_offset.get() - base) {
                        // The batch's offsets run from its base to its last.
                        let delta = u32::try_from(meta.last_offset.get() - meta.base_offset.get())
                            .unwrap_or_else(|_| {
                                unreachable!(
                                    "a batch spans fewer offsets than its last relative offset"
                                )
                            });
                        let rel = rel_last - delta;
                        builder.observe(rel, meta.position, meta.max_timestamp_ms);
                        ControlFlow::Continue(())
                    } else {
                        overflow = Some((meta.position, meta.last_offset));
                        ControlFlow::Break(())
                    }
                },
            )
            .await?;
        if let Some((position, offset)) = overflow {
            return Err(StorageError::corrupt(
                u64::from(position),
                Corruption::OffsetRange { offset },
            ));
        }
        let damaged_to_end = self
            .reader
            .damages
            .last()
            .is_some_and(|damage| damage.end.get() == end);
        if damaged_to_end {
            // Damage runs to the trailer, which records how the batches end.
            self.tail = sealed;
        } else {
            match walked {
                Walked::Finished(Some(meta)) => self.set_tail(&meta)?,
                Walked::Finished(None) | Walked::Stopped(_) => {}
            }
        }
        self.index = builder.into_index();
        self.reader.mark_unindexed();
        self.index_rebuilt = true;
        Ok(())
    }

    fn set_tail(&mut self, last: &Meta) -> Result<(), StorageError> {
        let next_offset = last.last_offset.next().ok_or_else(|| {
            StorageError::corrupt(
                u64::from(last.position),
                Corruption::OffsetRange {
                    offset: last.last_offset,
                },
            )
        })?;
        assert_eq!(last.end(), self.tail.end, "the last batch ends the log");
        self.tail = Tail {
            next_offset,
            last_link: last.link,
            last_term: Some(last.term),
            end: self.tail.end,
        };
        Ok(())
    }

    /// Writes rebuilt indexes over the index files.
    async fn persist(&self, idx: &F, tix: &F, owner: IndexOwner) -> Result<(), StorageError> {
        seal_index(idx, IndexKind::Offsets, owner, &self.index, 0).await?;
        seal_index(tix, IndexKind::Times, owner, &self.index, 0).await
    }

    /// The segment's header.
    #[must_use]
    pub const fn header(&self) -> &SegmentHeader {
        &self.reader.header
    }

    /// The offset after the segment's last batch.
    #[must_use]
    pub const fn next_offset(&self) -> Offset {
        self.tail.next_offset
    }

    /// The link of the segment's last batch, or its `prev_link` if it has none.
    #[must_use]
    pub const fn last_link(&self) -> Link {
        self.tail.last_link
    }

    /// End of the segment's last batch, where its seal trailer starts.
    #[must_use]
    pub const fn end(&self) -> Position {
        Position::new(self.tail.end)
    }

    /// Whether opening rebuilt the indexes because the files could not be used.
    #[must_use]
    pub const fn index_rebuilt(&self) -> bool {
        self.index_rebuilt
    }

    /// The largest record timestamp of the segment's batches, or `None` if
    /// it holds none: what retention by time goes by.
    ///
    /// The time index holds the largest timestamp up to its last entry,
    /// which sits on the last offset entry; only the batches from that entry
    /// on are read, at most `index_interval_bytes` and one batch, and each is
    /// checked.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails, and [`StorageError::Corrupt`] if
    /// a batch fails a check.
    pub async fn max_timestamp(&mut self) -> Result<Option<i64>, StorageError> {
        let Some(&last) = self.index.offsets().last() else {
            return Ok(None);
        };
        // A time entry is added at an offset entry whenever the largest
        // timestamp has grown, so the last one holds the largest timestamp
        // up to the last offset entry.
        let mut max = self
            .index
            .times()
            .last()
            .map_or(i64::MIN, |entry| entry.timestamp_ms);
        let start = Expect {
            offset: Some(self.reader.at(last.rel)),
            link: None,
        };
        let mut scratch = core::mem::take(&mut self.reader.scratch);
        let walked = scan::walk(
            self.reader.bounds(self.tail.end),
            last.position,
            start,
            &mut scratch,
            |meta| {
                max = max.max(meta.max_timestamp_ms);
                ControlFlow::Continue(())
            },
        )
        .await;
        self.reader.scratch = scratch;
        match walked? {
            // A walk finishes only at the end it was given.
            Walked::Finished(Some(_)) => Ok(Some(max)),
            Walked::Finished(None) | Walked::Stopped(_) => Err(StorageError::corrupt(
                u64::from(last.position),
                Corruption::OffsetMissing {
                    offset: self.reader.at(last.rel),
                },
            )),
        }
    }

    /// The damaged ranges found in the segment so far, in file order.
    #[must_use]
    pub fn damages(&self) -> &[Damage] {
        &self.reader.damages
    }

    /// Where a scrub of the segment starts: its first batch.
    pub(crate) const fn scrub_start(&self) -> ScrubPoint {
        self.reader.scrub_start()
    }

    /// Reads and checks the batches from `from`, a point an earlier scrub
    /// returned or [`scrub_start`](Self::scrub_start), until at least
    /// `max_bytes` have been checked or the segment ends. A batch that
    /// fails a check is recorded as damage, and the scrub goes on past it.
    ///
    /// Returns the bytes passed and where the next scrub goes on, or `None`
    /// once the segment's end was reached.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails.
    pub(crate) async fn scrub(
        &mut self,
        from: ScrubPoint,
        max_bytes: u64,
    ) -> Result<(u64, Option<ScrubPoint>), StorageError> {
        self.reader
            .scrub(&self.index, self.tail, from, max_bytes)
            .await
    }

    /// The batch holding `offset`, if any.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails, and [`StorageError::Corrupt`] if
    /// a batch fails a check.
    pub async fn find_offset(
        &mut self,
        offset: Offset,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.reader
            .find_offset(&self.index, self.tail, offset, None)
            .await
    }

    /// [`find_offset`](Self::find_offset) through the shard's segment cache.
    pub(crate) async fn find_offset_cached(
        &mut self,
        offset: Offset,
        cache: &mut SegmentCache,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.reader
            .find_offset(&self.index, self.tail, offset, Some(cache))
            .await
    }

    /// [`read`](Self::read) through the shard's segment cache.
    pub(crate) async fn read_cached(
        &mut self,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut SegmentCache,
    ) -> Result<ReadBatches, StorageError> {
        self.reader.tag_in(cache);
        let (read, stopped) = self
            .reader
            .read(self.tail.end, from, max_bytes, out, Some(cache))
            .await?;
        if let Some(stopped) = stopped {
            let visible = self.tail;
            Box::pin(
                self.reader
                    .note_stopped(&self.index, visible, read.last_offset, stopped),
            )
            .await;
        }
        Ok(read)
    }

    /// Whether the log still needs a handle for direct I/O.
    pub(crate) const fn wants_direct(&self) -> bool {
        self.reader.direct.is_none()
    }

    /// Gives the segment the handle for direct I/O on its log.
    pub(crate) fn set_direct(&mut self, file: F) {
        self.reader.direct = Some(Arc::new(file));
    }

    /// The handle for direct I/O, once there is one.
    pub(crate) fn direct(&self) -> Option<Arc<F>> {
        self.reader.direct.clone()
    }

    /// The first batch whose largest timestamp is at or after `timestamp_ms`,
    /// if any.
    ///
    /// # Errors
    ///
    /// As for [`find_offset`](Self::find_offset).
    pub async fn find_time(
        &mut self,
        timestamp_ms: i64,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.reader
            .find_time(&self.index, self.tail, timestamp_ms)
            .await
    }

    /// Appends whole batches starting at `from` to `out`, as
    /// [`ActiveSegment::read`] does.
    ///
    /// # Errors
    ///
    /// As for [`ActiveSegment::read`].
    pub async fn read(
        &mut self,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        let (read, stopped) = self
            .reader
            .read(self.tail.end, from, max_bytes, out, None)
            .await?;
        if let Some(stopped) = stopped {
            let visible = self.tail;
            Box::pin(
                self.reader
                    .note_stopped(&self.index, visible, read.last_offset, stopped),
            )
            .await;
        }
        Ok(read)
    }
}

/// Reads a sealed index file, if it is no larger than `max_entries` entries
/// and its trailer is valid; returns the entries.
async fn load_index<F: File>(
    file: &F,
    kind: IndexKind,
    owner: IndexOwner,
    max_entries: usize,
) -> Result<Option<Vec<u8>>, StorageError> {
    let len = file
        .size()
        .await
        .map_err(StorageError::io("read index size"))?;
    let limit = max_entries * kind.entry_len() + TRAILER_LEN;
    let Some(len) = usize::try_from(len).ok().filter(|&len| len <= limit) else {
        return Ok(None);
    };
    let mut bytes = Vec::with_capacity(len);
    read_exact_at(file, &mut bytes, 0, len)
        .await
        .map_err(StorageError::io("read index"))?;
    let Some(entries) = check_file(&bytes, kind, owner) else {
        return Ok(None);
    };
    let n = entries.len();
    bytes.truncate(n);
    Ok(Some(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The length of the smallest batch.
    fn smallest() -> u32 {
        u32::try_from(MIN_BATCH_LEN).unwrap()
    }

    /// A point three batches into a segment, with one index entry of each kind.
    fn point() -> RecoveryPoint {
        RecoveryPoint {
            base_offset: Offset::new(100),
            end: Position::new(DATA_START + 3 * smallest()),
            next_offset: Offset::new(103),
            last_link: Link::new(7),
            last_term: None,
            max_timestamp_ms: 0,
            offset_entries: 1,
            time_entries: 1,
            offset_crc: 0,
            time_crc: 0,
            closed: false,
        }
    }

    /// A reader of a segment that begins at offset `base`, whose log holds
    /// `bytes`.
    fn reader(base: u64, bytes: Vec<u8>) -> Reader<deras_io::mem::MemFile> {
        let log = deras_io::mem::block_on(async {
            let fs = deras_io::mem::MemFs::new();
            let log = fs.open(Path::new("log"), OpenMode::Create).await.unwrap();
            log.write_at(bytes, 0).await.0.unwrap();
            log
        });
        let header = SegmentHeader::new(P, Offset::new(base), Link::new(1), 0);
        Reader::new(log, header, SegmentConfig::DEFAULT, Vec::new())
    }

    const P: PartitionUid = PartitionUid::new(5);

    #[test]
    fn a_segment_uses_the_buffers_it_shares() {
        let fs = deras_io::mem::MemFs::new();
        let header = SegmentHeader::new(P, Offset::ZERO, Link::new(1), 0);
        let segment = ActiveSegment::create(&fs, Path::new(""), header, SegmentConfig::DEFAULT);
        let mut segment = deras_io::mem::block_on(segment).unwrap();
        let buffers = WriteBuffers::default();
        let mut buf = buffers.take(1);
        buf.push(b"before");
        let at = buf.filled().as_ptr();
        buffers.give(buf);
        segment.share(&buffers);
        segment.stage.push(b"now");
        assert_eq!(segment.stage.take().buf.filled().as_ptr(), at);
    }

    #[test]
    fn a_torn_write_is_as_long_as_its_last_byte_says() {
        const CHUNK: usize = scan::SEQUENTIAL_CHUNK;
        let end = 100;
        let written = |until: usize, bytes: &[usize]| {
            let mut log = vec![0; 4 * CHUNK];
            for &at in bytes {
                log[at] = 1;
            }
            let len = log.len() as u64;
            let until = u32::try_from(until).unwrap();
            let mut reader = reader(0, log);
            let written = reader.written_after(end, until, len);
            deras_io::mem::block_on(written).unwrap()
        };
        assert_eq!(written(100, &[]), 0);
        assert_eq!(written(100, &[99]), 0, "before the end");
        assert_eq!(written(100, &[100]), 1);
        assert_eq!(written(100, &[100, 350]), 251);
        let next = 100 + CHUNK;
        assert_eq!(written(100, &[350, next + 9]), CHUNK as u64 + 10);
        // Past a chunk of zeros it looks only as far as a write can lie.
        assert_eq!(written(100, &[next + 9]), 0);
        assert_eq!(written(next, &[next + 9]), CHUNK as u64 + 10);
        assert_eq!(written(next, &[next + CHUNK + 9]), 0);
        assert_eq!(
            written(next + 1, &[next + CHUNK + 9]),
            2 * CHUNK as u64 + 10
        );
    }

    /// Offsets are far past 32 bits in a partition that lived long; those of
    /// one segment are within 32 bits of its first.
    #[test]
    fn what_was_synced_is_found_whatever_the_offsets() {
        let base = 5 << 32;
        let batch = |offset: u64| {
            let info = deras_proto::batch::BatchInfo {
                base_offset: Offset::new(offset),
                term: deras_proto::Term::new(1),
                prev_link: Link::new(9),
                partition_uid: P,
                attributes: deras_proto::batch::Attributes::default(),
                last_offset_delta: 0,
                base_timestamp: 0,
                max_timestamp: 0,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
            };
            let record = deras_proto::batch::Record {
                attributes: 0,
                timestamp_delta: 0,
                offset_delta: 0,
                key: None,
                value: None,
                headers: &[],
            };
            let mut out = Vec::new();
            deras_proto::batch::BatchEncoder::new()
                .encode(&info, &[record], &mut out)
                .unwrap();
            let header = out.first_chunk_mut().unwrap();
            deras_proto::batch::set_synced_before(header, true);
            deras_proto::batch::set_position(
                header,
                Offset::new(offset),
                info.term,
                info.prev_link,
            );
            out
        };
        let find = |offset: u64| {
            let mut log = vec![0; 8192];
            let batch = batch(offset);
            log[5000..5000 + batch.len()].copy_from_slice(&batch);
            let tail = Tail {
                next_offset: Offset::new(base + 3),
                last_link: Link::new(2),
                last_term: None,
                end: DATA_START,
            };
            let mut reader = reader(base, log);
            let found = deras_io::mem::block_on(reader.synced_past(tail, 8192, 8192)).unwrap();
            found.map(|tail| (tail.next_offset.get(), tail.end))
        };
        assert_eq!(find(base + 8), Some((base + 8, 5000)));
        let last = base + u64::from(u32::MAX);
        assert_eq!(find(last), Some((last, 5000)));
        assert_eq!(find(last + 1), None, "not an offset of the segment");
    }

    #[test]
    fn a_point_fits_only_when_its_end_offsets_and_entries_agree() {
        assert!(point().fits());
        let empty = RecoveryPoint {
            end: Position::new(DATA_START),
            next_offset: Offset::new(100),
            offset_entries: 0,
            time_entries: 0,
            ..point()
        };
        assert!(empty.fits());
        // As many offset entries as batches of the smallest size fit, and
        // one more.
        let most = (point().end.get() - DATA_START) / smallest() + 1;
        let full = RecoveryPoint {
            offset_entries: most,
            ..point()
        };
        assert!(full.fits());
        let refused = [
            (
                "an end inside the header",
                RecoveryPoint {
                    end: Position::new(DATA_START - 1),
                    ..point()
                },
            ),
            (
                "offsets before the base",
                RecoveryPoint {
                    next_offset: Offset::new(99),
                    ..point()
                },
            ),
            (
                "more offsets than 32 bits hold",
                RecoveryPoint {
                    next_offset: Offset::new(100 + (1 << 32) + 1),
                    ..point()
                },
            ),
            (
                "offsets with no bytes",
                RecoveryPoint {
                    end: Position::new(DATA_START),
                    offset_entries: 0,
                    time_entries: 0,
                    ..point()
                },
            ),
            (
                "bytes with no offsets",
                RecoveryPoint {
                    next_offset: Offset::new(100),
                    ..point()
                },
            ),
            (
                "more offset entries than batches",
                RecoveryPoint {
                    offset_entries: most + 1,
                    time_entries: 1,
                    ..point()
                },
            ),
            (
                "more time entries than offset entries",
                RecoveryPoint {
                    time_entries: 2,
                    ..point()
                },
            ),
            (
                "batches with no offset entry",
                RecoveryPoint {
                    offset_entries: 0,
                    time_entries: 0,
                    ..point()
                },
            ),
        ];
        for (what, point) in refused {
            assert!(!point.fits(), "{what}: {point:?}");
        }
    }
}
