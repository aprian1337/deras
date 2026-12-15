// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Which shard serves each partition. The node decides this alone, so it is
//! not stored: it follows from the catalog and the shard count.

use std::collections::HashMap;
use std::num::NonZeroU16;

use deras_proto::{PartitionUid, ShardId};

use crate::catalog::StreamMeta;

/// The shard of every partition the node serves.
///
/// Each new partition goes to the shard with the fewest, the lowest id on a
/// tie, so the counts never differ by more than one while partitions are
/// only added. Built at startup over the streams in creation order, the
/// map is the same on every start with the same streams and shard count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardMap {
    load: Vec<u32>,
    of: HashMap<PartitionUid, ShardId>,
}

impl ShardMap {
    /// A map with nothing placed on `shards` shards.
    #[must_use]
    pub fn new(shards: NonZeroU16) -> Self {
        Self {
            load: vec![0; usize::from(shards.get())],
            of: HashMap::new(),
        }
    }

    /// A map placing every partition of `streams`, in their order.
    #[must_use]
    pub fn build<'a>(
        shards: NonZeroU16,
        streams: impl IntoIterator<Item = &'a StreamMeta>,
    ) -> Self {
        let mut map = Self::new(shards);
        for stream in streams {
            map.place(stream);
        }
        map
    }

    /// Places the partitions of `stream` not placed yet.
    pub fn place(&mut self, stream: &StreamMeta) {
        for partition in &stream.partitions {
            if self.of.contains_key(&partition.uid) {
                continue;
            }
            // `load` has one entry per shard, at least one.
            let (shard, _) = self
                .load
                .iter()
                .enumerate()
                .min_by_key(|&(shard, &load)| (load, shard))
                .unwrap_or((0, &0));
            self.load[shard] += 1;
            #[expect(
                clippy::cast_possible_truncation,
                reason = "shard indexes come from a u16 count"
            )]
            self.of.insert(partition.uid, ShardId::new(shard as u16));
        }
    }

    /// Forgets the partitions of `stream`.
    pub fn remove(&mut self, stream: &StreamMeta) {
        for partition in &stream.partitions {
            if let Some(shard) = self.of.remove(&partition.uid) {
                self.load[usize::from(shard.get())] -= 1;
            }
        }
    }

    /// The shard serving `partition`.
    #[must_use]
    pub fn shard(&self, partition: PartitionUid) -> Option<ShardId> {
        self.of.get(&partition).copied()
    }

    /// Partitions on each shard, by shard id.
    #[must_use]
    pub fn load(&self) -> &[u32] {
        &self.load
    }
}
