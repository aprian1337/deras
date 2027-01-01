// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The tail cache: the newest batches of every partition of a shard, kept in
//! memory so consumers that keep up never read a file (PLAN 5.4).
//!
//! One ring buffer holds the batches of all partitions of a shard, in the
//! order they were appended, and is allocated once. A new batch evicts the
//! oldest ones, of whatever partition, until it fits. The number of
//! batches is bounded too, so what is noted about each stays small beside
//! the ring. Each partition keeps a
//! queue of where its batches lie in the ring; its batches always cover one
//! unbroken run of offsets, so a read either finds its offset in the run or
//! goes to the log.

use std::collections::VecDeque;

use deras_proto::Offset;

use crate::write_buffers::WriteBuffers;

/// One partition's place in a [`TailCache`], returned by
/// [`TailCache::register`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CacheSlot {
    index: u32,
    generation: u32,
}

/// The ring has room for the notes on one batch in this many bytes. An
/// [`Entry`] and a [`Placed`] take 56, so notes stay small beside the
/// batches, however small those are.
const BYTES_A_BATCH: usize = 512;
/// A ring has room for the notes on this many in any case.
const LEAST_BATCHES: usize = 1024;

/// Where one cached batch lies in the ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    base: Offset,
    last: Offset,
    /// Position in the stream of bytes ever written to the ring.
    pos: u64,
    len: u32,
}

/// A batch in the order of the ring, for eviction.
#[derive(Clone, Copy, Debug)]
struct Placed {
    slot: u32,
    pos: u64,
    len: u32,
}

#[derive(Debug, Default)]
struct Partition {
    generation: u32,
    live: bool,
    entries: VecDeque<Entry>,
}

/// What a read from the cache returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CacheRead {
    pub(crate) count: usize,
    pub(crate) bytes: usize,
    pub(crate) last_offset: Offset,
}

/// Counts of the cache's work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CacheStats {
    /// Reads served from memory.
    pub hits: u64,
    /// Reads that had to go to the log.
    pub misses: u64,
    /// Batches stored.
    pub inserted: u64,
    /// Batches dropped to make room.
    pub evicted: u64,
    /// Batches not stored because they are larger than the whole cache.
    pub oversized: u64,
}

/// The newest batches of the partitions of one shard, in one ring buffer.
///
/// ```
/// use deras_storage::TailCache;
///
/// let mut cache = TailCache::new(64 * 1024 * 1024);
/// let slot = cache.register();
/// assert_eq!(cache.capacity(), 64 * 1024 * 1024);
/// cache.release(slot);
/// ```
#[derive(Debug)]
pub struct TailCache {
    ring: Box<[u8]>,
    /// Stream position of the oldest byte still held.
    head: u64,
    /// Stream position the next batch is written at.
    tail: u64,
    order: VecDeque<Placed>,
    partitions: Vec<Partition>,
    free: Vec<u32>,
    /// What the partitions write from. They are here because every partition
    /// of the shard is opened with this cache.
    write_buffers: WriteBuffers,
    stats: CacheStats,
}

impl TailCache {
    /// A cache of `capacity` bytes, allocated now. A capacity of zero caches
    /// nothing.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            ring: vec![0; capacity].into_boxed_slice(),
            head: 0,
            tail: 0,
            order: VecDeque::new(),
            partitions: Vec::new(),
            free: Vec::new(),
            write_buffers: WriteBuffers::default(),
            stats: CacheStats::default(),
        }
    }

    /// The buffers the shard's partitions write from.
    pub(crate) const fn write_buffers(&self) -> &WriteBuffers {
        &self.write_buffers
    }

    /// The size of the ring in bytes.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.ring.len()
    }

    /// Bytes of batches held now.
    #[must_use]
    pub const fn used(&self) -> u64 {
        self.tail - self.head
    }

    /// Counts of the cache's work so far.
    #[must_use]
    pub const fn stats(&self) -> CacheStats {
        self.stats
    }

    /// Gives a partition a place in the cache.
    ///
    /// # Panics
    ///
    /// If 2^32 partitions are registered at once.
    pub fn register(&mut self) -> CacheSlot {
        let index = self.free.pop().unwrap_or_else(|| {
            let index = u32::try_from(self.partitions.len())
                .unwrap_or_else(|_| unreachable!("a shard holds fewer than 2^32 partitions"));
            self.partitions.push(Partition::default());
            index
        });
        let partition = &mut self.partitions[index as usize];
        assert!(!partition.live, "a free slot is not in use");
        partition.live = true;
        CacheSlot {
            index,
            generation: partition.generation,
        }
    }

    /// Drops a partition's batches and frees its place. A slot that was
    /// released already is ignored.
    pub fn release(&mut self, slot: CacheSlot) {
        if let Some(partition) = self.partition_mut(slot) {
            partition.entries.clear();
            partition.live = false;
            partition.generation = partition.generation.wrapping_add(1);
            self.free.push(slot.index);
        }
    }

    /// Drops a partition's batches; its place stays.
    pub fn clear(&mut self, slot: CacheSlot) {
        if let Some(partition) = self.partition_mut(slot) {
            partition.entries.clear();
        }
    }

    /// Drops a partition's batches from offset `from` on, which the log
    /// discarded; the batches before them stay.
    pub(crate) fn truncate(&mut self, slot: CacheSlot, from: Offset) {
        if let Some(partition) = self.partition_mut(slot) {
            // Their bytes stay in the ring until eviction reaches them, which
            // then finds them gone from the partition and skips them.
            while partition
                .entries
                .back()
                .is_some_and(|entry| entry.last >= from)
            {
                partition.entries.pop_back();
            }
        }
    }

    fn partition_mut(&mut self, slot: CacheSlot) -> Option<&mut Partition> {
        self.partitions
            .get_mut(slot.index as usize)
            .filter(|p| p.live && p.generation == slot.generation)
    }

    /// Stores the batch `bytes`, holding offsets `base` to `last`, as the
    /// newest batch of the partition in `slot`, evicting the oldest batches
    /// of the shard until it fits. A batch that does not follow the
    /// partition's newest one, or does not fit in the whole cache, empties
    /// the partition's run instead, so the run never has a gap.
    pub(crate) fn insert(&mut self, slot: CacheSlot, base: Offset, last: Offset, bytes: &[u8]) {
        let capacity = self.ring.len() as u64;
        let len = bytes.len() as u64;
        let Some(partition) = self.partition_mut(slot) else {
            return;
        };
        if partition
            .entries
            .back()
            .is_some_and(|newest| newest.last.next() != Some(base))
        {
            partition.entries.clear();
        }
        if len > capacity || len == 0 {
            partition.entries.clear();
            self.stats.oversized += 1;
            return;
        }
        // Each step evicts one batch, and the ring holds at most one batch per byte.
        for _ in 0..=self.order.len() {
            if self.fits(len) {
                break;
            }
            self.evict_oldest();
        }
        assert!(
            self.tail + len - self.head <= capacity,
            "eviction made room for the batch"
        );
        let pos = self.tail;
        self.copy_in(pos, bytes);
        self.tail += len;
        let len = u32::try_from(len)
            .unwrap_or_else(|_| unreachable!("a batch is shorter than a segment"));
        self.order.push_back(Placed {
            slot: slot.index,
            pos,
            len,
        });
        if let Some(partition) = self.partition_mut(slot) {
            partition.entries.push_back(Entry {
                base,
                last,
                pos,
                len,
            });
        }
        self.stats.inserted += 1;
    }

    /// Whether a batch of `len` bytes has room, for itself and its notes.
    fn fits(&self, len: u64) -> bool {
        let most = (self.ring.len() / BYTES_A_BATCH).max(LEAST_BATCHES);
        self.used() + len <= self.ring.len() as u64 && self.order.len() < most
    }

    /// Drops the oldest batch in the ring, unless its partition dropped it
    /// already, and moves the head past it.
    fn evict_oldest(&mut self) {
        let Some(oldest) = self.order.pop_front() else {
            return;
        };
        self.head = oldest.pos + u64::from(oldest.len);
        if let Some(partition) = self.partitions.get_mut(oldest.slot as usize)
            && partition
                .entries
                .front()
                .is_some_and(|entry| entry.pos == oldest.pos)
        {
            // Positions are never reused, so a match is this very batch.
            partition.entries.pop_front();
            self.stats.evicted += 1;
        }
        if self.order.is_empty() {
            self.head = self.tail;
        }
    }

    /// Where stream position `pos` lies in the ring.
    fn ring_index(&self, pos: u64) -> usize {
        let capacity = self.ring.len() as u64;
        usize::try_from(pos % capacity)
            .unwrap_or_else(|_| unreachable!("an index into the ring fits in usize"))
    }

    fn copy_in(&mut self, pos: u64, bytes: &[u8]) {
        let capacity = self.ring.len();
        let start = self.ring_index(pos);
        let first = bytes.len().min(capacity - start);
        self.ring[start..start + first].copy_from_slice(&bytes[..first]);
        self.ring[..bytes.len() - first].copy_from_slice(&bytes[first..]);
    }

    fn copy_out(&self, entry: &Entry, out: &mut Vec<u8>) {
        let capacity = self.ring.len();
        let start = self.ring_index(entry.pos);
        let len = entry.len as usize;
        let first = len.min(capacity - start);
        out.extend_from_slice(&self.ring[start..start + first]);
        out.extend_from_slice(&self.ring[..len - first]);
    }

    /// Appends to `out` the cached batches of `slot` from the one holding
    /// `from` on, as many as fit in `max_bytes` and always the first, none
    /// holding `end` or later. `None`, a miss, if `from` is not cached.
    pub(crate) fn read(
        &mut self,
        slot: CacheSlot,
        from: Offset,
        end: Offset,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Option<CacheRead> {
        let found = self.find(slot, from, end);
        let Some((index, entries)) = found else {
            self.stats.misses += 1;
            return None;
        };
        let mut read = CacheRead {
            count: 0,
            bytes: 0,
            last_offset: from,
        };
        for entry in entries.range(index..) {
            let len = entry.len as usize;
            if entry.last >= end || (read.count > 0 && read.bytes + len > max_bytes) {
                break;
            }
            self.copy_out(entry, out);
            read.count += 1;
            read.bytes += len;
            read.last_offset = entry.last;
        }
        assert!(read.count > 0, "the batch holding the offset is read");
        self.stats.hits += 1;
        Some(read)
    }

    /// The partition's entries and the index of the one holding `from`, if
    /// that batch is cached and ends before `end`.
    fn find(
        &self,
        slot: CacheSlot,
        from: Offset,
        end: Offset,
    ) -> Option<(usize, &VecDeque<Entry>)> {
        let partition = self
            .partitions
            .get(slot.index as usize)
            .filter(|p| p.live && p.generation == slot.generation)?;
        let entries = &partition.entries;
        let index = entries.partition_point(|entry| entry.last < from);
        let entry = entries.get(index)?;
        (entry.base <= from && entry.last < end).then_some((index, entries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn o(n: u64) -> Offset {
        Offset::new(n)
    }

    /// A fake batch of `len` bytes, all `tag`.
    fn bytes(tag: u8, len: usize) -> Vec<u8> {
        vec![tag; len]
    }

    #[test]
    fn reads_whole_batches_from_the_one_holding_the_offset() {
        let mut cache = TailCache::new(100);
        let slot = cache.register();
        cache.insert(slot, o(0), o(2), &bytes(1, 10));
        cache.insert(slot, o(3), o(3), &bytes(2, 20));
        cache.insert(slot, o(4), o(9), &bytes(3, 30));
        let mut out = Vec::new();
        let read = cache.read(slot, o(1), o(10), 1000, &mut out).unwrap();
        assert_eq!(
            read,
            CacheRead {
                count: 3,
                bytes: 60,
                last_offset: o(9)
            }
        );
        assert_eq!(out[..10], bytes(1, 10)[..]);
        assert_eq!(out[10..30], bytes(2, 20)[..]);

        // Bounded by bytes, but the first batch always comes back.
        out.clear();
        let read = cache.read(slot, o(3), o(10), 5, &mut out).unwrap();
        assert_eq!((read.count, read.bytes, read.last_offset), (1, 20, o(3)));
        out.clear();
        let read = cache.read(slot, o(0), o(10), 30, &mut out).unwrap();
        assert_eq!((read.count, read.bytes), (2, 30));

        // Bounded by the end: batches holding `end` or later stay out.
        out.clear();
        let read = cache.read(slot, o(0), o(9), 1000, &mut out).unwrap();
        assert_eq!((read.count, read.last_offset), (2, o(3)));
        assert_eq!(cache.read(slot, o(4), o(9), 1000, &mut out), None);
        assert_eq!(cache.read(slot, o(10), o(20), 1000, &mut out), None);
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses, stats.inserted), (4, 2, 3));
    }

    #[test]
    fn small_batches_take_no_more_notes_than_there_is_room_for() {
        let held = |capacity| {
            let mut cache = TailCache::new(capacity);
            let slot = cache.register();
            for at in 0..5000 {
                cache.insert(slot, o(at), o(at), &bytes(1, 10));
            }
            let mut out = Vec::new();
            let held = cache.order.len();
            let oldest = 5000 - held as u64;
            assert_eq!(cache.used(), held as u64 * 10);
            assert!(cache.read(slot, o(oldest), o(5000), 10, &mut out).is_some());
            assert!(
                cache
                    .read(slot, o(oldest - 1), o(5000), 10, &mut out)
                    .is_none()
            );
            held
        };
        assert_eq!(held(1 << 20), 2048);
        assert_eq!(held(100_000), LEAST_BATCHES);
        assert_eq!(held(5000), 500);
        assert!(size_of::<Entry>() + size_of::<Placed>() <= 56);
    }

    #[test]
    fn evicts_the_oldest_batches_of_any_partition() {
        let mut cache = TailCache::new(50);
        let a = cache.register();
        let b = cache.register();
        cache.insert(a, o(0), o(0), &bytes(1, 20));
        cache.insert(b, o(0), o(0), &bytes(2, 20));
        assert_eq!(cache.used(), 40);
        // 20 more bytes pass 50: a's batch goes.
        cache.insert(b, o(1), o(1), &bytes(3, 20));
        assert_eq!(cache.used(), 40);
        let mut out = Vec::new();
        assert_eq!(cache.read(a, o(0), o(1), 100, &mut out), None);
        let read = cache.read(b, o(0), o(2), 100, &mut out).unwrap();
        assert_eq!(read.count, 2);
        // The second batch of b wrapped around the end of the ring.
        assert_eq!(out[20..], bytes(3, 20)[..]);
        assert_eq!(cache.stats().evicted, 1);
    }

    #[test]
    fn a_batch_that_wraps_reads_back_whole() {
        let mut cache = TailCache::new(32);
        let slot = cache.register();
        let first: Vec<u8> = (0..20).collect();
        let second: Vec<u8> = (100..120).collect();
        cache.insert(slot, o(0), o(0), &first);
        cache.insert(slot, o(1), o(1), &second);
        let mut out = Vec::new();
        let read = cache.read(slot, o(1), o(2), 100, &mut out).unwrap();
        assert_eq!(read.count, 1);
        assert_eq!(out, second);
        assert_eq!(cache.read(slot, o(0), o(2), 100, &mut out), None);
    }

    #[test]
    fn a_gap_or_an_oversized_batch_empties_the_partition() {
        let mut cache = TailCache::new(40);
        assert_eq!(cache.capacity(), 40);
        let slot = cache.register();
        let other = cache.register();
        cache.insert(other, o(7), o(7), &bytes(9, 5));
        cache.insert(slot, o(0), o(0), &bytes(1, 10));
        cache.insert(slot, o(5), o(5), &bytes(2, 10));
        let mut out = Vec::new();
        assert_eq!(cache.read(slot, o(0), o(9), 100, &mut out), None);
        assert!(cache.read(slot, o(5), o(9), 100, &mut out).is_some());
        cache.insert(slot, o(6), o(6), &bytes(3, 41));
        assert_eq!(cache.read(slot, o(5), o(9), 100, &mut out), None);
        assert_eq!(cache.read(slot, o(6), o(9), 100, &mut out), None);
        assert_eq!(cache.stats().oversized, 1);
        // The next batch starts a new run.
        cache.insert(slot, o(7), o(7), &bytes(4, 10));
        assert!(cache.read(slot, o(7), o(9), 100, &mut out).is_some());
        assert!(cache.read(other, o(7), o(9), 100, &mut out).is_some());
    }

    #[test]
    fn a_batch_as_large_as_the_cache_fits() {
        let mut cache = TailCache::new(40);
        let slot = cache.register();
        cache.insert(slot, o(0), o(0), &bytes(1, 10));
        cache.insert(slot, o(1), o(1), &bytes(2, 40));
        let mut out = Vec::new();
        let read = cache.read(slot, o(1), o(2), 100, &mut out).unwrap();
        assert_eq!((read.count, out), (1, bytes(2, 40)));
        assert_eq!(cache.stats().oversized, 0);
        assert_eq!(cache.used(), 40);
    }

    #[test]
    fn released_slots_forget_their_batches_and_are_reused() {
        let mut cache = TailCache::new(100);
        let old = cache.register();
        cache.insert(old, o(0), o(0), &bytes(1, 10));
        cache.release(old);
        assert_eq!(cache.read(old, o(0), o(1), 100, &mut Vec::new()), None);
        cache.release(old);
        let new = cache.register();
        assert_ne!(old, new);
        let mut out = Vec::new();
        assert_eq!(cache.read(new, o(0), o(1), 100, &mut out), None);
        // The old slot is dead: inserts and reads through it do nothing, even
        // though the new slot lives in its place.
        cache.insert(old, o(0), o(0), &bytes(1, 10));
        assert_eq!(cache.read(new, o(0), o(1), 100, &mut out), None);
        cache.insert(new, o(1), o(1), &bytes(5, 10));
        assert_eq!(cache.read(old, o(1), o(2), 100, &mut out), None);
        assert!(cache.read(new, o(1), o(2), 100, &mut out).is_some());
        cache.insert(new, o(3), o(3), &bytes(2, 10));
        cache.clear(new);
        assert_eq!(cache.read(new, o(3), o(4), 100, &mut out), None);
        // Evicting a batch whose partition dropped it already is harmless.
        for n in 0..20 {
            cache.insert(new, o(n), o(n), &bytes(3, 10));
        }
        assert_eq!(cache.used(), 100);
        let read = cache.read(new, o(10), o(20), 1000, &mut out).unwrap();
        assert_eq!(read.count, 10);
    }

    #[test]
    fn a_truncate_drops_the_discarded_batches_only() {
        let mut cache = TailCache::new(100);
        let slot = cache.register();
        let other = cache.register();
        cache.insert(slot, o(0), o(1), &bytes(1, 10));
        cache.insert(slot, o(2), o(4), &bytes(2, 10));
        cache.insert(slot, o(5), o(5), &bytes(3, 10));
        cache.insert(other, o(3), o(3), &bytes(4, 10));
        cache.truncate(slot, o(3));
        let mut out = Vec::new();
        let read = cache.read(slot, o(0), o(6), 100, &mut out).unwrap();
        assert_eq!((read.count, read.last_offset), (1, o(1)));
        assert_eq!(cache.read(slot, o(2), o(6), 100, &mut out), None);
        assert_eq!(cache.read(slot, o(5), o(6), 100, &mut out), None);
        assert!(
            cache.read(other, o(3), o(4), 100, &mut out).is_some(),
            "other partitions keep their batches"
        );
        cache.truncate(slot, o(2));
        assert!(cache.read(slot, o(0), o(2), 100, &mut out).is_some());
    }

    #[test]
    fn a_cache_of_no_bytes_holds_nothing() {
        let mut cache = TailCache::new(0);
        let slot = cache.register();
        cache.insert(slot, o(0), o(0), &bytes(1, 1));
        let mut out = Vec::new();
        assert_eq!(cache.read(slot, o(0), o(1), 100, &mut out), None);
        assert_eq!(cache.used(), 0);
    }
}
