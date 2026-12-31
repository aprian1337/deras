// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Stretches of partitions' logs, read once for all who need them: the groups
//! that look at new messages, and then the consumers that get them, a few at
//! a time.

use std::collections::VecDeque;
use std::ops::Range;

use deras_core::subject::{self, FilterBuffers, FilterError, Filtered};
use deras_io::Fs;
use deras_proto::batch::{self, BatchError, BatchView, Decoded, Layout, Limits};
use deras_proto::{Offset, PartitionUid};
use deras_storage::{Damage, SegmentCache, StorageError, TailCache};

use super::Home;
use crate::engine::cold::ColdReads;
use crate::engine::data::{Failure, Keep, read_log};

/// Bytes read at a time, unless one batch is larger: few at first, because
/// workers that take one message after the other need one batch here and one
/// there, and twice as many with each read that goes on where the last one
/// ended.
const FIRST_READ: usize = 16_384;
const MAX_READ: usize = 262_144;
/// Bytes kept of what was read, besides the last read: a few batches of each
/// partition that is busy, since its consumers come for every batch many
/// times.
pub(in crate::engine) const KEPT_BYTES: usize = 8 << 20;
/// Stretches kept at most, since each is looked at to find one.
const KEPT: usize = 64;

/// Where reads of the log go through.
pub(in crate::engine) struct Reads<'a> {
    pub(in crate::engine) tail: &'a mut TailCache,
    pub(in crate::engine) segments: &'a mut SegmentCache,
    pub(in crate::engine) cold: &'a mut ColdReads,
}

/// What a shard read last of the logs of its partitions.
#[derive(Debug, Default)]
pub(in crate::engine) struct Stretches {
    /// The one that was used last comes first.
    read: VecDeque<Stretch>,
    /// Room for the next, reused.
    spare: Stretch,
    /// Batches cut to what is there, reused.
    sifted: Vec<u8>,
}

/// Batches that follow each other in one partition's log.
#[derive(Debug, Default)]
struct Stretch {
    partition: Option<PartitionUid>,
    data: Vec<u8>,
    batches: Vec<Held>,
    /// How many bytes the read took at most.
    max_bytes: usize,
}

#[derive(Debug)]
struct Held {
    base: u64,
    last: u64,
    /// Where it is in the data: nowhere, if nothing of it is there any more.
    at: Range<usize>,
    /// Whether some of its records are not there any more.
    has_gaps: bool,
    /// Where its records are, once that was needed.
    layout: Option<Layout>,
}

/// What the log says at an offset.
#[derive(Debug)]
pub(super) enum Found {
    /// The batch with this index of the stretch that was used last holds it.
    Here(usize),
    /// Nothing is there before this offset, though the log has it.
    Nothing(u64),
    /// Its blocks are being read from the disk.
    Later,
    /// The disk damaged it.
    Damaged(Damage),
    /// The log ends before it, or starts after it.
    Gone,
    /// The log cannot be read.
    Failed(StorageError),
    /// What was read cannot be cut to what is there.
    Unfit(Failure),
}

impl Stretches {
    /// Forgets what was read of `partition`.
    pub(in crate::engine) fn forget(&mut self, partition: PartitionUid) {
        self.read
            .retain(|stretch| stretch.partition != Some(partition));
    }

    /// The batch that holds `offset`, read from `log` unless it is here
    /// already. `tries` counts the reads that had to wait for the disk.
    pub(super) async fn find<S: Fs + Clone>(
        &mut self,
        home: &mut Home<'_, S>,
        offset: u64,
        reads: &mut Reads<'_>,
        (scratch, buffers): (&mut Vec<u8>, &mut FilterBuffers),
        tries: &mut u8,
    ) -> Found {
        let log = &mut *home.log;
        let partition = log.partition();
        if let Some(found) = self.look(partition, offset) {
            return found;
        }
        let max_bytes = self.reach(partition, offset);
        let mut stretch = self.vacate(partition);
        let from = Offset::new(offset);
        let caches = (&mut *reads.tail, &mut *reads.segments);
        match read_log(log, from, max_bytes, &mut stretch.data, caches, *tries).await {
            Ok(Ok(_)) => *tries = 0,
            Ok(Err(cold)) => {
                self.spare = stretch;
                *tries += u8::from(reads.cold.start(partition, cold));
                return Found::Later;
            }
            Err(StorageError::Damaged(damage)) => return Found::Damaged(*damage),
            Err(StorageError::OffsetOutOfRange { .. }) => return Found::Gone,
            Err(error) => return Found::Failed(error),
        }
        stretch.max_bytes = max_bytes;
        stretch.split(partition);
        let keep = Keep {
            filter: None,
            cut: home.cut,
        };
        if !keep.has_all_from(from)
            && let Err(failure) =
                stretch.sift(keep, partition, &mut self.sifted, (scratch, buffers))
        {
            return Found::Unfit(failure);
        }
        self.read.push_front(stretch);
        self.look(partition, offset).unwrap_or(Found::Gone)
    }

    /// Finds `offset` in what was read, and puts that stretch first.
    fn look(&mut self, partition: PartitionUid, offset: u64) -> Option<Found> {
        let (which, at) = self.read.iter().enumerate().find_map(|(which, stretch)| {
            let at = (stretch.partition == Some(partition)).then(|| stretch.position(offset));
            Some((which, at??))
        })?;
        if let Some(stretch) = self.read.remove(which) {
            self.read.push_front(stretch);
        }
        self.read.front().map(|stretch| stretch.found(at))
    }

    /// How many bytes to read at `offset`.
    fn reach(&self, partition: PartitionUid, offset: u64) -> usize {
        let goes_on = |stretch: &&Stretch| {
            stretch.partition == Some(partition)
                && stretch
                    .batches
                    .last()
                    .is_some_and(|held| held.last + 1 == offset)
        };
        let before = self.read.iter().find(goes_on);
        before.map_or(FIRST_READ, |stretch| (2 * stretch.max_bytes).min(MAX_READ))
    }

    /// An empty stretch of `partition`, for which the oldest ones go if they
    /// take too much.
    fn vacate(&mut self, partition: PartitionUid) -> Stretch {
        let mut bytes: usize = self.read.iter().map(|read| read.data.capacity()).sum();
        while bytes > KEPT_BYTES || self.read.len() >= KEPT {
            let Some(oldest) = self.read.pop_back() else {
                break;
            };
            bytes -= oldest.data.capacity();
            self.spare = oldest;
        }
        let mut stretch = core::mem::take(&mut self.spare);
        stretch.partition = Some(partition);
        stretch.data.clear();
        stretch.batches.clear();
        stretch
    }

    /// The offsets of a batch that are there, if that is not all.
    pub(super) fn offsets(&self, at: usize, scratch: &mut Vec<u8>) -> Option<Vec<u64>> {
        let held = self.held(at).filter(|held| held.has_gaps)?;
        let view = self.view(at)?;
        let records = view.records(scratch, &Limits::DEFAULT).ok()?.flatten();
        let offset = |delta: i32| held.base.saturating_add_signed(delta.into());
        Some(records.map(|record| offset(record.offset_delta)).collect())
    }

    fn held(&self, at: usize) -> Option<&Held> {
        self.read.front()?.batches.get(at)
    }

    /// The first and the last offset of a batch, and its bytes.
    pub(super) fn batch(&self, at: usize) -> (u64, u64, &[u8]) {
        let stretch = &self.read[0];
        let held = &stretch.batches[at];
        (held.base, held.last, &stretch.data[held.at.clone()])
    }

    /// Appends a batch with the messages in `runs` to `out`, unless that is
    /// all or none of them. They are `count`, and all of them are there.
    pub(super) fn cut(
        &mut self,
        at: usize,
        (runs, count): (impl Iterator<Item = (Offset, Offset)>, u32),
        (scratch, buffers): (&mut Vec<u8>, &mut FilterBuffers),
        out: &mut Vec<u8>,
    ) -> Result<Filtered, FilterError> {
        let stretch = &mut self.read[0];
        let held = &mut stretch.batches[at];
        let stored = &stretch.data[held.at.clone()];
        let view = batch::view_again(stored).ok_or(BatchError::Truncated)?;
        if view.record_count().unsigned_abs() == count {
            return Ok(Filtered::Unchanged);
        }
        let limits = Limits::DEFAULT;
        let layout = if let Some(layout) = &held.layout {
            layout
        } else {
            let records = view.records(scratch, &limits)?;
            let layout = Layout::of(records, view.has_queue_fields())?;
            held.layout.insert(layout)
        };
        subject::cut(&view, layout, runs, (scratch, &limits), buffers, out)
    }

    /// A batch, which was checked when it was read.
    pub(super) fn view(&self, at: usize) -> Option<BatchView<'_>> {
        batch::view_again(self.batch(at).2)
    }
}

impl Stretch {
    /// Finds the batches in what was read.
    fn split(&mut self, partition: PartitionUid) {
        let mut at = 0;
        while let Ok(Decoded::Batch(view, len)) =
            batch::decode(&self.data[at..], partition, &Limits::DEFAULT)
        {
            let base = view.base_offset().get();
            self.batches.push(Held {
                base,
                last: base.saturating_add_signed(view.last_offset_delta().into()),
                at: at..at + len,
                has_gaps: false,
                layout: None,
            });
            at += len;
        }
    }

    fn found(&self, at: usize) -> Found {
        let held = &self.batches[at];
        if held.at.is_empty() {
            Found::Nothing(held.last + 1)
        } else {
            Found::Here(at)
        }
    }

    /// Cuts the batches to what is there.
    fn sift(
        &mut self,
        keep: Keep<'_>,
        partition: PartitionUid,
        sifted: &mut Vec<u8>,
        (scratch, buffers): (&mut Vec<u8>, &mut FilterBuffers),
    ) -> Result<(), Failure> {
        sifted.clear();
        for held in &mut self.batches {
            let (stored, start) = (&self.data[held.at.clone()], sifted.len());
            keep.sift(stored, partition, scratch, buffers, sifted)?;
            held.has_gaps = sifted.len() - start != held.at.len();
            held.at = start..sifted.len();
        }
        core::mem::swap(&mut self.data, sifted);
        Ok(())
    }

    fn position(&self, offset: u64) -> Option<usize> {
        let at = self.batches.partition_point(|held| held.last < offset);
        self.batches
            .get(at)
            .is_some_and(|held| held.base <= offset)
            .then_some(at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uid(n: u8) -> PartitionUid {
        PartitionUid::from_le_bytes([n; 16])
    }

    /// A read of `len` bytes with one batch.
    fn stretch(partition: u8, offsets: Range<u64>, len: usize) -> Stretch {
        Stretch {
            partition: Some(uid(partition)),
            data: Vec::with_capacity(len),
            batches: vec![Held {
                base: offsets.start,
                last: offsets.end - 1,
                at: 0..1,
                has_gaps: false,
                layout: None,
            }],
            max_bytes: FIRST_READ,
        }
    }

    #[test]
    fn reads_that_follow_each_other_grow() {
        let mut stretches = Stretches::default();
        stretches.read.push_back(stretch(1, 3..8, 1));
        assert_eq!(stretches.reach(uid(1), 8), 2 * FIRST_READ);
        assert_eq!(stretches.reach(uid(1), 9), FIRST_READ, "it goes elsewhere");
        assert_eq!(stretches.reach(uid(2), 8), FIRST_READ, "another partition");
        stretches.read[0].max_bytes = MAX_READ;
        assert_eq!(stretches.reach(uid(1), 8), MAX_READ);
    }

    #[test]
    fn what_was_used_longest_ago_goes_first() {
        let mut stretches = Stretches::default();
        let part = KEPT_BYTES / 4;
        for partition in [1, 2, 3, 5] {
            stretches.read.push_front(stretch(partition, 0..4, part));
        }
        assert!(matches!(stretches.look(uid(1), 3), Some(Found::Here(0))));
        assert!(stretches.look(uid(1), 4).is_none());
        // It is kept as long as it is no more than that.
        assert_eq!(stretches.vacate(uid(4)).data.capacity(), 0);
        stretches.read.push_front(stretch(4, 0..4, 2 * part));
        assert_eq!(stretches.vacate(uid(6)).partition, Some(uid(6)));
        let left: Vec<_> = stretches.read.iter().map(|s| s.partition).collect();
        assert_eq!(left, [4, 1, 5].map(|n| Some(uid(n))));
        stretches.forget(uid(1));
        assert!(stretches.look(uid(1), 3).is_none());

        for _ in 0..KEPT {
            stretches.read.push_front(stretch(6, 0..1, 1));
        }
        drop(stretches.vacate(uid(7)));
        assert_eq!(stretches.read.len(), KEPT - 1);
    }
}
