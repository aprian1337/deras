// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads from the segment files that are under way while the shard goes on.
//!
//! A reader that has fallen behind needs blocks that are in no cache. If a
//! step waited for them, one such reader would hold up every produce and
//! every other reader of the shard, and the disk would see one read at a
//! time. Instead the blocks are read beside the steps, several at a time,
//! and the read is made again once they are in the shard's segment cache.

use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::VecDeque;

use futures_util::stream::{FuturesUnordered, Stream};

use deras_io::{DirectBuf, File};
use deras_proto::PartitionUid;
use deras_storage::{ColdBlocks, ColdRead, Landed, SegmentCache};

/// A read under way. Each is boxed: one allocation for up to a megabyte
/// read from the disk.
type Flight = Pin<Box<dyn Future<Output = (PartitionUid, Landed)>>>;

/// The reads under way of one shard.
pub(super) struct ColdReads {
    flights: FuturesUnordered<Flight>,
    /// What each of them reads.
    blocks: Vec<ColdBlocks>,
    /// Partitions with a read to make once there is room for it.
    waiting: VecDeque<PartitionUid>,
    /// Buffers of finished reads, for the next ones.
    landings: Vec<DirectBuf>,
    started: u64,
    /// The most reads under way.
    limit: usize,
    /// The most bytes one read brings.
    read_bytes: usize,
}

impl fmt::Debug for ColdReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ColdReads")
            .field("under_way", &self.blocks.len())
            .field("waiting", &self.waiting.len())
            .finish_non_exhaustive()
    }
}

impl ColdReads {
    /// None yet, and up to `limit` at a time, of up to `read_bytes` each.
    pub(super) fn new(limit: usize, read_bytes: usize) -> Self {
        Self {
            flights: FuturesUnordered::new(),
            blocks: Vec::new(),
            waiting: VecDeque::new(),
            landings: Vec::new(),
            started: 0,
            limit,
            read_bytes,
        }
    }

    /// Whether a read is under way.
    pub(super) fn under_way(&self) -> bool {
        !self.blocks.is_empty()
    }

    /// Reads started so far.
    pub(super) const fn started(&self) -> u64 {
        self.started
    }

    /// Starts `read` for `partition`. If its blocks are being read already,
    /// that read does for both; if as many reads are under way as there may
    /// be, the partition waits for its turn. Returns whether a read started.
    pub(super) fn start<F: File + 'static>(
        &mut self,
        partition: PartitionUid,
        read: ColdRead<F>,
    ) -> bool {
        if self.blocks.contains(&read.blocks()) {
            return false;
        }
        if self.blocks.len() >= self.limit {
            if !self.waiting.contains(&partition) {
                self.waiting.push_back(partition);
            }
            return false;
        }
        self.started += 1;
        self.blocks.push(read.blocks());
        let landing = self
            .landings
            .pop()
            .unwrap_or_else(|| DirectBuf::new(self.read_bytes));
        self.flights.push(Box::pin(
            async move { (partition, read.run(landing).await) },
        ));
        true
    }

    /// Whether a partition that waited has its turn.
    pub(super) fn has_turn(&self) -> bool {
        !self.waiting.is_empty() && self.blocks.len() < self.limit
    }

    /// The partitions whose turn it is, now that there is room: as many as
    /// there are places. Each makes its read again, and may start one then.
    pub(super) fn turns(&mut self) -> impl Iterator<Item = PartitionUid> {
        let places = self.limit.saturating_sub(self.blocks.len());
        self.waiting.drain(..places.min(self.waiting.len()))
    }

    /// Puts the blocks of the next read to end into `cache`, and returns the
    /// partition it was for, which makes its reads again. Pending while
    /// reads are under way and none ended, and `None` when there are none.
    pub(super) fn poll_landed(
        &mut self,
        cx: &mut Context<'_>,
        cache: &mut SegmentCache,
    ) -> Poll<Option<PartitionUid>> {
        let Some((partition, landed)) =
            core::task::ready!(Pin::new(&mut self.flights).poll_next(cx))
        else {
            return Poll::Ready(None);
        };
        cache.keep_cold(&landed);
        let blocks = landed.blocks();
        self.blocks.retain(|&other| other != blocks);
        self.landings.push(landed.into_landing());
        Poll::Ready(Some(partition))
    }
}
