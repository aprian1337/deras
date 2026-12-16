// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Sparse offset and time indexes, in memory and in their files.
//!
//! An entry is added for the first batch of a segment and then for the first
//! batch that starts `index_interval_bytes` or more after the last indexed
//! batch. Each offset entry (`.idx`) maps a relative offset to the file
//! position of that batch. When the largest timestamp seen so far has grown
//! since the last time entry, a time entry (`.tix`) is added beside it,
//! holding that largest timestamp and the same relative offset.
//!
//! Both kinds of entry are strictly increasing in every field, which bounds
//! each lookup to the batches between two neighbouring offset entries: at
//! most `index_interval_bytes` plus one batch.
//!
//! A sealed index file is its entries followed by a 64-byte trailer:
//!
//! | Bytes  | Field                                   |
//! |--------|-----------------------------------------|
//! | 0..4   | magic `DRIX` (`.idx`) or `DRTX` (`.tix`)|
//! | 4      | `format_version`, 2                     |
//! | 5..8   | reserved, zero                          |
//! | 8..12  | entry count                             |
//! | 12..16 | CRC32C of the entries                   |
//! | 16..24 | `base_offset`                           |
//! | 24..40 | `partition_uid`                         |
//! | 40..60 | reserved, zero                          |
//! | 60..64 | CRC32C of bytes 0..60                   |
//!
//! Offset entries are a `u32` relative offset and a `u32` position; time
//! entries an `i64` timestamp and a `u32` relative offset. All little-endian.

use deras_proto::{Offset, PartitionUid};

use crate::header::{FORMAT_VERSION, SEGMENT_HEADER_LEN, field, put};

/// Size of one `.idx` entry.
pub const OFFSET_ENTRY_LEN: usize = 8;
/// Size of one `.tix` entry.
pub const TIME_ENTRY_LEN: usize = 12;
/// Size of the trailer of a sealed index file.
pub const TRAILER_LEN: usize = 64;
/// Magic of a sealed `.idx` trailer.
pub const OFFSET_INDEX_MAGIC: [u8; 4] = *b"DRIX";
/// Magic of a sealed `.tix` trailer.
pub const TIME_INDEX_MAGIC: [u8; 4] = *b"DRTX";

/// Position of the first batch in a segment file.
#[expect(clippy::cast_possible_truncation, reason = "4096 fits in a u32")]
pub(crate) const DATA_START: u32 = SEGMENT_HEADER_LEN as u32;

mod at {
    pub(super) const VERSION: usize = 4;
    pub(super) const RESERVED: usize = 5;
    pub(super) const COUNT: usize = 8;
    pub(super) const ENTRIES_CRC: usize = 12;
    pub(super) const BASE_OFFSET: usize = 16;
    pub(super) const PARTITION_UID: usize = 24;
    pub(super) const PADDING: usize = 40;
    pub(super) const CRC: usize = 60;
}

/// One `.idx` entry: the batch at `position` starts at relative offset `rel`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OffsetEntry {
    pub(crate) rel: u32,
    pub(crate) position: u32,
}

/// One `.tix` entry: no batch up to the one at `rel` has a larger timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TimeEntry {
    pub(crate) timestamp_ms: i64,
    pub(crate) rel: u32,
}

/// Where a lookup scans: from the batch at `from`, through the batch at
/// `through` if it is known, else to the end of what is readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub(crate) from: OffsetEntry,
    pub(crate) through: Option<u32>,
}

/// The sparse indexes of one segment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SparseIndex {
    offsets: Vec<OffsetEntry>,
    times: Vec<TimeEntry>,
}

impl SparseIndex {
    pub(crate) fn offsets(&self) -> &[OffsetEntry] {
        &self.offsets
    }

    pub(crate) fn times(&self) -> &[TimeEntry] {
        &self.times
    }

    /// Indexes the batch at `position` starting at `rel`, when the largest
    /// timestamp so far, `max_timestamp_ms`, is known.
    pub(crate) fn push(&mut self, rel: u32, position: u32, max_timestamp_ms: i64) {
        if let Some(last) = self.offsets.last() {
            assert!(
                rel > last.rel && position > last.position,
                "index entries only grow: ({rel}, {position}) after ({}, {})",
                last.rel,
                last.position
            );
        } else {
            assert!(
                rel == 0 && position == DATA_START,
                "the first entry indexes the first batch, not ({rel}, {position})"
            );
        }
        self.offsets.push(OffsetEntry { rel, position });
        if self
            .times
            .last()
            .is_none_or(|last| max_timestamp_ms > last.timestamp_ms)
        {
            self.times.push(TimeEntry {
                timestamp_ms: max_timestamp_ms,
                rel,
            });
        }
    }

    /// The entries that point below `end`, the end of what is readable.
    fn visible(&self, end: u32) -> (&[OffsetEntry], &[TimeEntry]) {
        let offsets = &self.offsets[..self.offsets.partition_point(|e| e.position < end)];
        let last_rel = offsets.last().map(|e| e.rel);
        let times = &self.times[..self
            .times
            .partition_point(|t| last_rel.is_some_and(|rel| t.rel <= rel))];
        (offsets, times)
    }

    /// The indexed batch at or before relative offset `rel`, among batches
    /// below `end`.
    pub(crate) fn floor(&self, rel: u32, end: u32) -> Option<OffsetEntry> {
        let (offsets, _) = self.visible(end);
        let i = offsets.partition_point(|e| e.rel <= rel);
        i.checked_sub(1).map(|i| offsets[i])
    }

    /// Where the first batch below `end` with a timestamp at or after
    /// `timestamp_ms` lies.
    ///
    /// Let entry `k` be the first time entry at or after the timestamp. Every
    /// batch up to the offset entry before `k`'s has a smaller largest
    /// timestamp, or `k` would have been added there, so the batch sought is
    /// after it and no later than `k`'s. With no such entry, it is after the
    /// last offset entry, if anywhere.
    pub(crate) fn time_span(&self, timestamp_ms: i64, end: u32) -> Option<Span> {
        let (offsets, times) = self.visible(end);
        let last = *offsets.last()?;
        let k = times.partition_point(|t| t.timestamp_ms < timestamp_ms);
        let Some(entry) = times.get(k) else {
            return Some(Span {
                from: last,
                through: None,
            });
        };
        // Time entries sit beside offset entries, which `check_times` verifies.
        let i = offsets.partition_point(|e| e.rel < entry.rel);
        assert!(
            offsets.get(i).is_some_and(|e| e.rel == entry.rel),
            "time entry at relative offset {} has no offset entry",
            entry.rel
        );
        Some(Span {
            from: offsets[i.saturating_sub(1)],
            through: Some(entry.rel),
        })
    }

    /// Builds an index from entries read back from files, checking that they
    /// could have been written by [`SparseIndex::push`] for a log ending at `end`.
    pub(crate) fn from_entries(
        offsets: Vec<OffsetEntry>,
        times: Vec<TimeEntry>,
        end: u32,
    ) -> Option<Self> {
        let first_ok = offsets
            .first()
            .is_none_or(|first| first.rel == 0 && first.position == DATA_START);
        let grows = offsets
            .windows(2)
            .all(|w| w[1].rel > w[0].rel && w[1].position > w[0].position);
        let inside = offsets.last().is_none_or(|last| last.position < end);
        // The first batch always gets a time entry beside its offset entry,
        // and later time entries sit beside offset entries too.
        let times_ok = times.is_empty() == offsets.is_empty()
            && times.first().is_none_or(|t| t.rel == 0)
            && times
                .windows(2)
                .all(|w| w[1].rel > w[0].rel && w[1].timestamp_ms > w[0].timestamp_ms)
            && times
                .iter()
                .all(|t| offsets.binary_search_by_key(&t.rel, |e| e.rel).is_ok());
        (first_ok && grows && inside && times_ok).then_some(Self { offsets, times })
    }
}

/// Builds a [`SparseIndex`] one batch at a time, by the rule in the module
/// docs. Appends and rebuilds use the same builder, so both give the same index.
#[derive(Clone, Debug)]
pub(crate) struct IndexBuilder {
    interval: u32,
    last_entry_position: u32,
    max_timestamp_ms: i64,
    index: SparseIndex,
}

/// Where an [`IndexBuilder`] stood, to go back to when batches observed
/// after it are discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexMark {
    offsets: usize,
    times: usize,
    last_entry_position: u32,
    max_timestamp_ms: i64,
}

impl IndexMark {
    /// Entries of the offset index at the mark.
    pub(crate) const fn offsets(self) -> usize {
        self.offsets
    }

    /// Entries of the time index at the mark.
    pub(crate) const fn times(self) -> usize {
        self.times
    }
}

impl IndexBuilder {
    pub(crate) fn new(interval: u32) -> Self {
        assert!(interval > 0, "the index interval is at least one byte");
        Self {
            interval,
            last_entry_position: DATA_START,
            max_timestamp_ms: i64::MIN,
            index: SparseIndex::default(),
        }
    }

    /// A builder that goes on after `index`, built from the batches before
    /// it, the largest of whose timestamps was `max_timestamp_ms`.
    pub(crate) fn resume(interval: u32, index: SparseIndex, max_timestamp_ms: i64) -> Self {
        assert!(interval > 0, "the index interval is at least one byte");
        Self {
            interval,
            last_entry_position: index.offsets.last().map_or(DATA_START, |e| e.position),
            max_timestamp_ms,
            index,
        }
    }

    pub(crate) const fn index(&self) -> &SparseIndex {
        &self.index
    }

    /// The largest timestamp of the batches observed, or `i64::MIN`.
    pub(crate) const fn max_timestamp_ms(&self) -> i64 {
        self.max_timestamp_ms
    }

    pub(crate) fn into_index(self) -> SparseIndex {
        self.index
    }

    /// Where the builder stands now.
    pub(crate) fn mark(&self) -> IndexMark {
        IndexMark {
            offsets: self.index.offsets.len(),
            times: self.index.times.len(),
            last_entry_position: self.last_entry_position,
            max_timestamp_ms: self.max_timestamp_ms,
        }
    }

    /// Forgets every batch observed after `mark`, an earlier mark of this
    /// builder.
    pub(crate) fn rewind(&mut self, mark: IndexMark) {
        assert!(
            mark.offsets <= self.index.offsets.len() && mark.times <= self.index.times.len(),
            "a mark is never ahead of the builder"
        );
        self.index.offsets.truncate(mark.offsets);
        self.index.times.truncate(mark.times);
        self.last_entry_position = mark.last_entry_position;
        self.max_timestamp_ms = mark.max_timestamp_ms;
    }

    /// Takes the next batch: it starts at `position` and relative offset `rel`.
    pub(crate) fn observe(&mut self, rel: u32, position: u32, max_timestamp_ms: i64) {
        assert!(
            position >= self.last_entry_position,
            "batches are observed in file order"
        );
        self.max_timestamp_ms = self.max_timestamp_ms.max(max_timestamp_ms);
        if self.index.offsets.is_empty() && (rel, position) != (0, DATA_START) {
            // Damage took out the first batches. An entry still marks where
            // the batches start, and a lookup from it walks around the damage.
            self.index.push(0, DATA_START, self.max_timestamp_ms);
            self.last_entry_position = DATA_START;
        }
        // The interval rule also keeps the position growing: the last entry
        // sits at `last_entry_position` and the interval is at least a byte.
        let after_last = self.index.offsets.last().is_none_or(|last| rel > last.rel);
        if after_last
            && (self.index.offsets.is_empty()
                || position - self.last_entry_position >= self.interval)
        {
            self.index.push(rel, position, self.max_timestamp_ms);
            self.last_entry_position = position;
        }
    }
}

/// Which index file a trailer closes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexKind {
    Offsets,
    Times,
}

impl IndexKind {
    const fn magic(self) -> [u8; 4] {
        match self {
            Self::Offsets => OFFSET_INDEX_MAGIC,
            Self::Times => TIME_INDEX_MAGIC,
        }
    }

    pub(crate) const fn entry_len(self) -> usize {
        match self {
            Self::Offsets => OFFSET_ENTRY_LEN,
            Self::Times => TIME_ENTRY_LEN,
        }
    }
}

/// Identifies the segment an index file belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexOwner {
    pub(crate) partition_uid: PartitionUid,
    pub(crate) base_offset: Offset,
}

pub(crate) fn encode_offsets(entries: &[OffsetEntry], out: &mut Vec<u8>) {
    for entry in entries {
        out.extend_from_slice(&entry.rel.to_le_bytes());
        out.extend_from_slice(&entry.position.to_le_bytes());
    }
}

pub(crate) fn encode_times(entries: &[TimeEntry], out: &mut Vec<u8>) {
    for entry in entries {
        out.extend_from_slice(&entry.timestamp_ms.to_le_bytes());
        out.extend_from_slice(&entry.rel.to_le_bytes());
    }
}

/// The trailer for `entries`, the encoded entries of a sealed index.
pub(crate) fn trailer(kind: IndexKind, owner: IndexOwner, entries: &[u8]) -> [u8; TRAILER_LEN] {
    assert_eq!(
        entries.len() % kind.entry_len(),
        0,
        "an index holds whole entries"
    );
    let count = u32::try_from(entries.len() / kind.entry_len())
        .unwrap_or_else(|_| unreachable!("a 4 GiB segment has fewer than 2^32 index entries"));
    let mut block = [0; TRAILER_LEN];
    block[..4].copy_from_slice(&kind.magic());
    block[at::VERSION] = FORMAT_VERSION;
    put(&mut block, at::COUNT, &count.to_le_bytes());
    put(
        &mut block,
        at::ENTRIES_CRC,
        &crc32c::crc32c(entries).to_le_bytes(),
    );
    put(
        &mut block,
        at::BASE_OFFSET,
        &owner.base_offset.get().to_le_bytes(),
    );
    put(
        &mut block,
        at::PARTITION_UID,
        &owner.partition_uid.to_le_bytes(),
    );
    let crc = crc32c::crc32c(&block[..at::CRC]);
    put(&mut block, at::CRC, &crc.to_le_bytes());
    block
}

/// Splits a sealed index file into its entries, if its trailer is valid and
/// matches `owner`. Anything else means the file must be rebuilt.
pub(crate) fn check_file(file: &[u8], kind: IndexKind, owner: IndexOwner) -> Option<&[u8]> {
    let (entries, trailer) = file.split_last_chunk::<TRAILER_LEN>()?;
    let count = usize::try_from(u32::from_le_bytes(field(trailer, at::COUNT))).ok()?;
    let valid = trailer[..4] == kind.magic()
        && trailer[at::VERSION] == FORMAT_VERSION
        && u32::from_le_bytes(field(trailer, at::CRC)) == crc32c::crc32c(&trailer[..at::CRC])
        && trailer[at::RESERVED..at::COUNT] == [0; 3]
        && trailer[at::PADDING..at::CRC] == [0; at::CRC - at::PADDING]
        && u64::from_le_bytes(field(trailer, at::BASE_OFFSET)) == owner.base_offset.get()
        && PartitionUid::from_le_bytes(field(trailer, at::PARTITION_UID)) == owner.partition_uid
        && count.checked_mul(kind.entry_len()) == Some(entries.len())
        && u32::from_le_bytes(field(trailer, at::ENTRIES_CRC)) == crc32c::crc32c(entries);
    valid.then_some(entries)
}

pub(crate) fn decode_offsets(entries: &[u8]) -> Vec<OffsetEntry> {
    entries
        .as_chunks::<OFFSET_ENTRY_LEN>()
        .0
        .iter()
        .map(|e| OffsetEntry {
            rel: u32::from_le_bytes(field(e, 0)),
            position: u32::from_le_bytes(field(e, 4)),
        })
        .collect()
}

pub(crate) fn decode_times(entries: &[u8]) -> Vec<TimeEntry> {
    entries
        .as_chunks::<TIME_ENTRY_LEN>()
        .0
        .iter()
        .map(|e| TimeEntry {
            timestamp_ms: i64::from_le_bytes(field(e, 0)),
            rel: u32::from_le_bytes(field(e, 8)),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const OWNER: IndexOwner = IndexOwner {
        partition_uid: PartitionUid::new(0x77),
        base_offset: Offset::new(1000),
    };

    const fn entry(rel: u32, position: u32) -> OffsetEntry {
        OffsetEntry { rel, position }
    }

    const fn time(timestamp_ms: i64, rel: u32) -> TimeEntry {
        TimeEntry { timestamp_ms, rel }
    }

    /// Batches as (offsets in the batch, length, largest timestamp).
    fn arb_batches() -> impl Strategy<Value = Vec<(u32, u32, i64)>> {
        prop::collection::vec((1u32..5, 104u32..3000, -1000i64..1000), 1..80)
    }

    struct Batch {
        rel: u32,
        position: u32,
        max_timestamp_ms: i64,
    }

    fn build(interval: u32, batches: &[(u32, u32, i64)]) -> (IndexBuilder, Vec<Batch>, u32) {
        let mut builder = IndexBuilder::new(interval);
        let mut placed = Vec::new();
        let (mut rel, mut position) = (0, DATA_START);
        for &(count, len, ts) in batches {
            builder.observe(rel, position, ts);
            placed.push(Batch {
                rel,
                position,
                max_timestamp_ms: ts,
            });
            rel += count;
            position += len;
        }
        (builder, placed, position)
    }

    proptest! {
        /// The span a time lookup scans holds the first batch at or after
        /// the timestamp, and floor finds an entry at or before any offset:
        /// both checked against a linear scan of the batches.
        #[test]
        fn lookups_are_bounded_and_complete(
            interval in prop_oneof![Just(1u32), 100u32..5000],
            batches in arb_batches(),
            cut in 0usize..80,
        ) {
            let (builder, placed, end) = build(interval, &batches);
            let index = builder.index();
            // Lookups see the batches below a visible end, as an active segment does.
            let visible_end = placed.get(cut).map_or(end, |b| b.position);
            let shown: Vec<&Batch> = placed.iter().filter(|b| b.position < visible_end).collect();
            for target in shown.iter().map(|b| b.max_timestamp_ms).chain([-2000, 2000]) {
                for ts in [target - 1, target, target + 1] {
                    let expected = shown.iter().find(|b| b.max_timestamp_ms >= ts);
                    match (index.time_span(ts, visible_end), expected) {
                        (None, _) => prop_assert!(shown.is_empty()),
                        (Some(span), Some(b)) => {
                            prop_assert!(span.from.position <= b.position);
                            if let Some(through) = span.through {
                                prop_assert!(b.rel <= through);
                            }
                        }
                        (Some(span), None) => prop_assert!(span.through.is_none()),
                    }
                }
            }
            for b in &shown {
                let found = index.floor(b.rel, visible_end).unwrap();
                prop_assert!(found.rel <= b.rel && found.position <= b.position);
                // Nothing indexed between the entry and the batch is skipped,
                // and the gap is at most one interval plus a batch.
                prop_assert!(b.position - found.position < interval + 3000);
            }
            prop_assert_eq!(index.floor(0, DATA_START), None);
        }

        /// Entries written to files read back to the same index.
        #[test]
        fn index_files_round_trip(interval in 1u32..5000, batches in arb_batches()) {
            let (builder, _, end) = build(interval, &batches);
            let index = builder.into_index();
            let mut offsets = Vec::new();
            encode_offsets(index.offsets(), &mut offsets);
            let mut times = Vec::new();
            encode_times(index.times(), &mut times);
            prop_assert_eq!(offsets.len(), index.offsets().len() * OFFSET_ENTRY_LEN);
            prop_assert_eq!(times.len(), index.times().len() * TIME_ENTRY_LEN);
            let mut file = offsets.clone();
            file.extend_from_slice(&trailer(IndexKind::Offsets, OWNER, &offsets));
            let back = check_file(&file, IndexKind::Offsets, OWNER).unwrap();
            let mut tfile = times.clone();
            tfile.extend_from_slice(&trailer(IndexKind::Times, OWNER, &times));
            let tback = check_file(&tfile, IndexKind::Times, OWNER).unwrap();
            let read = SparseIndex::from_entries(decode_offsets(back), decode_times(tback), end);
            prop_assert_eq!(read, Some(index));
        }
    }

    #[test]
    fn entries_are_added_by_the_interval_rule() {
        let mut builder = IndexBuilder::new(100);
        builder.observe(0, 4096, 50);
        builder.observe(2, 4150, 70);
        builder.observe(3, 4195, 60);
        builder.observe(5, 4196, 40);
        builder.observe(9, 4300, 65);
        builder.observe(12, 4400, 90);
        let index = builder.into_index();
        assert_eq!(
            index.offsets(),
            [
                entry(0, 4096),
                entry(5, 4196),
                entry(9, 4300),
                entry(12, 4400)
            ]
        );
        // Running largest timestamps 50, 70, 70, 90: no entry while it stays.
        assert_eq!(index.times(), [time(50, 0), time(70, 5), time(90, 12)]);
    }

    #[test]
    fn a_rewind_forgets_the_batches_observed_after_the_mark() {
        let mut builder = IndexBuilder::new(100);
        builder.observe(0, 4096, 50);
        builder.observe(5, 4196, 70);
        let mark = builder.mark();
        assert_eq!((mark.offsets(), mark.times()), (2, 2));
        builder.observe(9, 4300, 90);
        builder.observe(12, 4350, 95);
        assert_eq!((builder.mark().offsets(), builder.mark().times()), (3, 3));
        builder.rewind(mark);
        assert_eq!(builder.mark(), mark);
        // The builder goes on as if the later batches never came: the
        // interval counts from the last kept entry, and the running largest
        // timestamp from the kept batches.
        builder.observe(7, 4250, 60);
        builder.observe(8, 4296, 60);
        let index = builder.into_index();
        assert_eq!(
            index.offsets(),
            [entry(0, 4096), entry(5, 4196), entry(8, 4296)]
        );
        assert_eq!(index.times(), [time(50, 0), time(70, 5)]);
    }

    #[test]
    fn an_entry_never_repeats_the_offset_or_position_of_the_one_before() {
        // The first readable batch is a copy of the first one, which a
        // misdirected write left past the damaged start of the log: the
        // entry marking where the batches start already has its offset.
        let mut copy = IndexBuilder::new(1);
        copy.observe(0, DATA_START + 200, 50);
        assert_eq!(copy.index().offsets(), [entry(0, DATA_START)]);
        // A batch at the start of the batches whose offset is not the
        // segment's first: the entry there already has its position.
        let mut late = IndexBuilder::new(1);
        late.observe(3, DATA_START, 50);
        assert_eq!(late.index().offsets(), [entry(0, DATA_START)]);
        late.observe(5, DATA_START + 100, 60);
        assert_eq!(
            late.index().offsets(),
            [entry(0, DATA_START), entry(5, DATA_START + 100)]
        );
    }

    #[test]
    fn a_resumed_builder_adds_what_the_first_would_have() {
        let batches = [
            (0, 4096, 50),
            (2, 4150, 70),
            (3, 4195, 60),
            (5, 4196, 40),
            (9, 4300, 95),
            (12, 4400, 90),
            (13, 4450, 96),
        ];
        let mut whole = IndexBuilder::new(100);
        for &(rel, position, ts) in &batches {
            whole.observe(rel, position, ts);
        }
        for split in 0..=batches.len() {
            let mut first = IndexBuilder::new(100);
            for &(rel, position, ts) in &batches[..split] {
                first.observe(rel, position, ts);
            }
            let max = first.max_timestamp_ms();
            let mut resumed = IndexBuilder::resume(100, first.into_index(), max);
            for &(rel, position, ts) in &batches[split..] {
                resumed.observe(rel, position, ts);
            }
            assert_eq!(resumed.index(), whole.index(), "split at {split}");
            assert_eq!(resumed.max_timestamp_ms(), 96);
        }
    }

    #[test]
    fn only_entries_below_the_visible_end_are_used() {
        let mut builder = IndexBuilder::new(1);
        builder.observe(0, 4096, 10);
        builder.observe(4, 4200, 20);
        builder.observe(9, 4300, 30);
        let index = builder.into_index();
        assert_eq!(index.floor(100, 4300), Some(entry(4, 4200)));
        assert_eq!(index.floor(100, 4301), Some(entry(9, 4300)));
        assert_eq!(index.floor(3, 5000), Some(entry(0, 4096)));
        assert_eq!(index.floor(4, 5000), Some(entry(4, 4200)));
        assert_eq!(index.floor(0, 4096), None);
        assert_eq!(
            index.time_span(30, 4300),
            Some(Span {
                from: entry(4, 4200),
                through: None
            })
        );
        assert_eq!(
            index.time_span(30, 4301),
            Some(Span {
                from: entry(4, 4200),
                through: Some(9)
            })
        );
        assert_eq!(
            index.time_span(15, 5000),
            Some(Span {
                from: entry(0, 4096),
                through: Some(4)
            })
        );
        assert_eq!(
            index.time_span(i64::MIN, 5000),
            Some(Span {
                from: entry(0, 4096),
                through: Some(0)
            })
        );
        assert_eq!(index.time_span(0, 4096), None);
    }

    #[test]
    fn entries_that_could_not_have_been_written_are_refused() {
        let ok = (
            vec![entry(0, 4096), entry(3, 5000)],
            vec![time(1, 0), time(2, 3)],
        );
        let check = |(o, t): (Vec<OffsetEntry>, Vec<TimeEntry>), end| {
            SparseIndex::from_entries(o, t, end).is_some()
        };
        assert!(check(ok.clone(), 5001));
        assert!(check((vec![], vec![]), 4096));
        let bad: [(&str, Vec<OffsetEntry>, Vec<TimeEntry>, u32); 11] = [
            ("entry at the end", ok.0.clone(), ok.1.clone(), 5000),
            (
                "first not at the start",
                vec![entry(0, 4097)],
                vec![time(1, 0)],
                9000,
            ),
            (
                "first not offset 0",
                vec![entry(1, 4096)],
                vec![time(1, 1)],
                9000,
            ),
            (
                "offsets repeat",
                vec![entry(0, 4096), entry(0, 5000)],
                vec![time(1, 0)],
                9000,
            ),
            (
                "positions repeat",
                vec![entry(0, 4096), entry(2, 4096)],
                vec![time(1, 0)],
                9000,
            ),
            ("no time entries", ok.0.clone(), vec![], 9000),
            (
                "time entry beside no offset entry",
                ok.0.clone(),
                vec![time(1, 0), time(2, 2)],
                9000,
            ),
            (
                "time not growing",
                ok.0.clone(),
                vec![time(2, 0), time(2, 3)],
                9000,
            ),
            (
                "time rel not growing",
                ok.0.clone(),
                vec![time(1, 0), time(2, 0)],
                9000,
            ),
            (
                "first time not offset 0",
                ok.0.clone(),
                vec![time(1, 3)],
                9000,
            ),
            (
                "time entries without offsets",
                vec![],
                vec![time(1, 0)],
                9000,
            ),
        ];
        for (name, offsets, times, end) in bad {
            assert!(!check((offsets, times), end), "{name}");
        }
    }

    #[test]
    fn trailers_are_checked_field_by_field() {
        let mut entries = Vec::new();
        encode_offsets(&[entry(0, 4096), entry(7, 8192)], &mut entries);
        let good = trailer(IndexKind::Offsets, OWNER, &entries);
        assert_eq!(&good[..4], b"DRIX");
        assert_eq!(good[4], 2);
        assert_eq!(good[8..12], 2_u32.to_le_bytes());
        assert_eq!(good[12..16], crc32c::crc32c(&entries).to_le_bytes());
        assert_eq!(good[16..24], 1000_u64.to_le_bytes());
        assert_eq!(good[24..40], 0x77_u128.to_le_bytes());
        assert_eq!(good[60..], crc32c::crc32c(&good[..60]).to_le_bytes());
        assert_eq!(&trailer(IndexKind::Times, OWNER, &[])[..4], b"DRTX");
        let file = |t: &[u8]| [entries.as_slice(), t].concat();
        assert_eq!(
            check_file(&file(&good), IndexKind::Offsets, OWNER),
            Some(entries.as_slice())
        );
        assert_eq!(
            check_file(&file(&good), IndexKind::Times, OWNER),
            None,
            "wrong magic"
        );
        let other = IndexOwner {
            base_offset: Offset::new(1),
            ..OWNER
        };
        assert_eq!(check_file(&file(&good), IndexKind::Offsets, other), None);
        let other = IndexOwner {
            partition_uid: PartitionUid::new(1),
            ..OWNER
        };
        assert_eq!(check_file(&file(&good), IndexKind::Offsets, other), None);
        assert_eq!(
            check_file(&good[1..], IndexKind::Offsets, OWNER),
            None,
            "short file"
        );
        assert_eq!(
            check_file(&entries[..8], IndexKind::Offsets, OWNER),
            None,
            "no trailer"
        );
        // Every byte of the trailer matters: with its CRC fixed up, a change
        // to any field is still caught by the field's own check.
        for at in 0..at::CRC {
            let mut t = good;
            t[at] ^= 1;
            assert_eq!(
                check_file(&file(&t), IndexKind::Offsets, OWNER),
                None,
                "byte {at}"
            );
            let crc = crc32c::crc32c(&t[..at::CRC]);
            put(&mut t, at::CRC, &crc.to_le_bytes());
            assert_eq!(
                check_file(&file(&t), IndexKind::Offsets, OWNER),
                None,
                "resealed byte {at}"
            );
        }
        let mut changed = file(&good);
        changed[3] ^= 1;
        assert_eq!(
            check_file(&changed, IndexKind::Offsets, OWNER),
            None,
            "entry byte"
        );
    }

    #[test]
    #[should_panic(expected = "index entries only grow")]
    fn entries_out_of_order_are_a_bug() {
        let mut index = SparseIndex::default();
        index.push(0, DATA_START, 0);
        index.push(0, DATA_START + 200, 0);
    }

    #[test]
    #[should_panic(expected = "the first entry indexes the first batch")]
    fn a_first_entry_elsewhere_is_a_bug() {
        SparseIndex::default().push(3, DATA_START, 0);
    }
}
