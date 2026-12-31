// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A stretch of a partition's log, read once for all who need it in a step:
//! the groups that look at new messages, and then the consumers that get
//! them.

use std::ops::Range;

use deras_core::subject::FilterBuffers;
use deras_io::Fs;
use deras_proto::batch::{self, BatchView, Decoded, Limits};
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

/// Where reads of the log go through.
pub(in crate::engine) struct Reads<'a> {
    pub(in crate::engine) tail: &'a mut TailCache,
    pub(in crate::engine) segments: &'a mut SegmentCache,
    pub(in crate::engine) cold: &'a mut ColdReads,
}

/// Batches that follow each other in one partition's log.
#[derive(Debug, Default)]
pub(in crate::engine) struct Stretch {
    /// The partition it is of: the partitions of a shard take turns.
    partition: Option<PartitionUid>,
    data: Vec<u8>,
    batches: Vec<Held>,
    /// Batches cut to what is there, reused.
    sifted: Vec<u8>,
    /// The offset after the last read, and how many bytes that took at most.
    /// Both stay when what was read is forgotten.
    next: (u64, usize),
}

#[derive(Debug)]
struct Held {
    base: u64,
    last: u64,
    /// Where it is in the data: nowhere, if nothing of it is there any more.
    at: Range<usize>,
    /// Whether some of its records are not there any more.
    has_gaps: bool,
}

/// What the log says at an offset.
#[derive(Debug)]
pub(super) enum Found {
    /// The batch with this index of the stretch holds it.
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

impl Stretch {
    /// Forgets what was read.
    pub(in crate::engine) fn clear(&mut self) {
        self.batches.clear();
        self.data.clear();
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
        let known = self.partition == Some(log.partition());
        if let Some(at) = self.position(offset).filter(|_| known) {
            return self.found(at);
        }
        self.clear();
        self.partition = Some(log.partition());
        let max_bytes = self.reach(known, offset);
        let from = Offset::new(offset);
        let caches = (&mut *reads.tail, &mut *reads.segments);
        match read_log(log, from, max_bytes, &mut self.data, caches, *tries).await {
            Ok(Ok(_)) => *tries = 0,
            Ok(Err(cold)) => {
                self.data.clear();
                *tries += u8::from(reads.cold.start(log.partition(), cold));
                return Found::Later;
            }
            Err(StorageError::Damaged(damage)) => return Found::Damaged(*damage),
            Err(StorageError::OffsetOutOfRange { .. }) => return Found::Gone,
            Err(error) => return Found::Failed(error),
        }
        let mut at = 0;
        while let Ok(Decoded::Batch(view, len)) =
            batch::decode(&self.data[at..], log.partition(), &Limits::DEFAULT)
        {
            let base = view.base_offset().get();
            self.batches.push(Held {
                base,
                last: base.saturating_add_signed(view.last_offset_delta().into()),
                at: at..at + len,
                has_gaps: false,
            });
            at += len;
        }
        self.read_up_to(max_bytes);
        let keep = Keep {
            filter: None,
            cut: home.cut,
        };
        if !keep.has_all_from(from)
            && let Err(failure) = self.sift(keep, log.partition(), scratch, buffers)
        {
            self.clear();
            return Found::Unfit(failure);
        }
        self.position(offset)
            .map_or(Found::Gone, |at| self.found(at))
    }

    /// How many bytes to read at `offset`, in the partition that was read
    /// last if it is `known`.
    fn reach(&self, known: bool, offset: u64) -> usize {
        match self.next {
            (next, before) if known && next == offset => (2 * before).min(MAX_READ),
            _ => FIRST_READ,
        }
    }

    /// Notes where a read of at most `max_bytes` ended.
    fn read_up_to(&mut self, max_bytes: usize) {
        if let Some(held) = self.batches.last() {
            self.next = (held.last + 1, max_bytes);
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
        scratch: &mut Vec<u8>,
        buffers: &mut FilterBuffers,
    ) -> Result<(), Failure> {
        self.sifted.clear();
        for held in &mut self.batches {
            let (stored, start) = (&self.data[held.at.clone()], self.sifted.len());
            keep.sift(stored, partition, scratch, buffers, &mut self.sifted)?;
            held.has_gaps = self.sifted.len() - start != held.at.len();
            held.at = start..self.sifted.len();
        }
        core::mem::swap(&mut self.data, &mut self.sifted);
        Ok(())
    }

    /// The offsets of a batch that are there, if that is not all.
    pub(super) fn offsets(&self, at: usize, scratch: &mut Vec<u8>) -> Option<Vec<u64>> {
        let held = self.batches.get(at).filter(|held| held.has_gaps)?;
        let view = self.view(at)?;
        let records = view.records(scratch, &Limits::DEFAULT).ok()?.flatten();
        let offset = |delta: i32| held.base.saturating_add_signed(delta.into());
        Some(records.map(|record| offset(record.offset_delta)).collect())
    }

    fn position(&self, offset: u64) -> Option<usize> {
        let at = self.batches.partition_point(|held| held.last < offset);
        self.batches
            .get(at)
            .is_some_and(|held| held.base <= offset)
            .then_some(at)
    }

    /// The first and the last offset of a batch, and its bytes.
    pub(super) fn batch(&self, at: usize) -> (u64, u64, &[u8]) {
        let held = &self.batches[at];
        (held.base, held.last, &self.data[held.at.clone()])
    }

    /// A batch, which was checked when it was read.
    pub(super) fn view(&self, at: usize) -> Option<BatchView<'_>> {
        batch::view_again(self.batch(at).2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_that_follow_each_other_grow() {
        let mut stretch = Stretch::default();
        stretch.batches.push(Held {
            base: 3,
            last: 7,
            at: 0..1,
            has_gaps: false,
        });
        stretch.read_up_to(FIRST_READ);
        assert_eq!(stretch.reach(true, 8), 2 * FIRST_READ);
        assert_eq!(stretch.reach(true, 9), FIRST_READ, "it goes elsewhere");
        assert_eq!(stretch.reach(false, 8), FIRST_READ, "another partition");
        stretch.read_up_to(MAX_READ);
        assert_eq!(stretch.reach(true, 8), MAX_READ);
    }
}
