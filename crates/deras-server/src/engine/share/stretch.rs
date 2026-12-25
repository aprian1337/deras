// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A stretch of a partition's log, read once for all who need it in a step:
//! the groups that look at new messages, and then the consumers that get
//! them.

use std::ops::Range;

use deras_io::Fs;
use deras_proto::batch::{self, BatchView, Decoded, Limits};
use deras_proto::{Offset, PartitionUid};
use deras_storage::{Damage, PartitionLog, SegmentCache, StorageError, TailCache};

use crate::engine::cold::ColdReads;
use crate::engine::data::read_log;

/// Bytes read at a time, unless one batch is larger.
const READ_BYTES: usize = 256 * 1024;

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
}

#[derive(Debug)]
struct Held {
    base: u64,
    last: u64,
    at: Range<usize>,
}

/// What the log says at an offset.
#[derive(Debug)]
pub(super) enum Found {
    /// The batch with this index of the stretch holds it.
    Here(usize),
    /// Its blocks are being read from the disk.
    Later,
    /// The disk damaged it.
    Damaged(Damage),
    /// The log ends before it, or starts after it.
    Gone,
    /// The log cannot be read.
    Failed(StorageError),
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
        log: &mut PartitionLog<S>,
        offset: u64,
        reads: &mut Reads<'_>,
        tries: &mut u8,
    ) -> Found {
        let known = self.partition == Some(log.partition());
        if let Some(at) = self.position(offset).filter(|_| known) {
            return Found::Here(at);
        }
        self.clear();
        self.partition = Some(log.partition());
        let from = Offset::new(offset);
        if from < log.start_offset() || from >= log.committed_offset() {
            return Found::Gone;
        }
        let caches = (&mut *reads.tail, &mut *reads.segments);
        match read_log(log, from, READ_BYTES, &mut self.data, caches, *tries).await {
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
            });
            at += len;
        }
        self.position(offset).map_or(Found::Gone, Found::Here)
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

    /// A batch, read.
    pub(super) fn view(&self, at: usize, partition: PartitionUid) -> Option<BatchView<'_>> {
        match batch::decode(self.batch(at).2, partition, &Limits::DEFAULT) {
            Ok(Decoded::Batch(view, _)) => Some(view),
            Ok(Decoded::Incomplete { .. }) | Err(_) => None,
        }
    }
}
