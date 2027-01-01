// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The tail cache: the newest batches of every partition of a shard, kept in
//! memory so consumers that keep up never read a file (PLAN 5.4).
//!
//! Each partition keeps its newest batches one after the other, and its
//! batches always cover one unbroken run of offsets, so a read either finds
//! its offset in the run or goes to the log. The bytes lie in pieces that
//! the partition takes as it needs them and gives back when nobody needs
//! what is in them.
//!
//! All partitions together have a largest size, and they take only as much
//! of it as their readers need (ADR 0028). The cache notes where the readers
//! of a partition are. Below a small total everything is kept. Above it, a
//! partition keeps what its slowest reader has yet to read. At the largest
//! size the oldest batches go, of whatever partition. The number of batches
//! is bounded too, so what is noted about each stays small beside them.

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

/// What all partitions together keep without a reader that needs it.
const KEPT_ANYWAY: u64 = 64 << 20;
/// What a partition keeps at least, if there is more than that in all.
const LEAST_KEPT: u64 = 256 << 10;
/// How many readers of a partition are followed.
const READERS: usize = 64;
/// The smallest and the largest piece, in a cache that is not tiny.
const PIECES: (usize, usize) = (4 << 10, 1 << 20);
/// A partition takes pieces of about this part of what it holds, so that
/// little of them is empty.
const PARTS: u64 = 8;
/// Free pieces of one size kept for the next that needs one.
const SPARE: usize = 4;
/// A partition remembers where this many of its evicted batches were.
const MARKS: usize = 8;
/// The cache has room for the notes on one batch in this many bytes. An
/// [`Entry`] takes 32, so notes stay small beside the batches, however small
/// those are.
const BYTES_A_BATCH: u64 = 512;
/// It has room for the notes on this many in any case.
const LEAST_BATCHES: u64 = 1024;

/// Where one cached batch lies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    base: Offset,
    last: Offset,
    /// Position in the stream of bytes the partition ever cached.
    pos: u64,
    len: u32,
}

/// A part of a partition's stream of bytes.
#[derive(Debug)]
struct Piece {
    /// Position of its first byte.
    start: u64,
    bytes: Vec<u8>,
}

impl Piece {
    fn end(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }

    fn room(&self) -> usize {
        self.bytes.capacity() - self.bytes.len()
    }
}

/// A piece in the order they were taken, of all partitions.
#[derive(Clone, Copy, Debug)]
struct Taken {
    slot: CacheSlot,
    /// Position of its first byte.
    start: u64,
}

/// A reader of a partition, known by where its next read should begin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reader {
    /// Where its last read began, and where its next one should.
    from: Offset,
    next: Offset,
    /// Position of the last batch it read, or of one before it if that was
    /// not cached.
    pos: u64,
    /// Whether the last batch it read was cached.
    hit: bool,
    /// Whether it went on from where it was, and was not a single look.
    goes_on: bool,
    /// What the shard had cached in all when it read last.
    seen: u64,
}

#[derive(Debug, Default)]
struct Partition {
    generation: u32,
    live: bool,
    entries: VecDeque<Entry>,
    pieces: VecDeque<Piece>,
    /// Position the next batch is written at.
    tail: u64,
    readers: Vec<Reader>,
    /// Some of the batches evicted, oldest first: their offsets and where
    /// they were.
    gone: VecDeque<(Offset, u64)>,
}

impl Partition {
    /// Bytes from its oldest batch on.
    fn used(&self) -> u64 {
        self.tail - self.entries.front().map_or(self.tail, |entry| entry.pos)
    }

    /// Bytes free in its newest piece.
    fn room(&self) -> usize {
        self.pieces.back().map_or(0, Piece::room)
    }

    /// Notes where a reader is. It is the one whose last read ended there, or
    /// went past it; or else a new one, for two readers at one place are two.
    fn note(&mut self, now: Reader) {
        let readers = &self.readers;
        let found = readers
            .iter()
            .position(|reader| reader.next == now.from)
            .or_else(|| {
                let inside = |r: &Reader| r.from < now.from && now.from < r.next;
                readers.iter().position(inside)
            })
            .or_else(|| {
                // Where a read out of the log ended is not known.
                let before = |r: &(usize, &Reader)| !r.1.hit && r.1.from < now.from;
                let before = readers.iter().enumerate().filter(before);
                before.max_by_key(|(_, r)| r.from).map(|(at, _)| at)
            });
        if let Some(found) = found {
            let before = self.readers[found];
            let goes_on = before.goes_on || before.from < now.from;
            self.readers[found] = Reader { goes_on, ..now };
            return;
        }
        if self.readers.len() == READERS {
            let idle = self.readers.iter().enumerate().min_by_key(|(_, r)| r.seen);
            if let Some((idle, _)) = idle {
                self.readers.swap_remove(idle);
            }
        }
        self.readers.push(now);
    }

    /// Forgets the readers that are further behind than `most`, and those
    /// that have left, and returns the position of the slowest that is here.
    /// One that read nothing while the shard cached half of `most` has left.
    /// For one that never went on, a sixteenth is enough: groups look back at
    /// single batches.
    fn slowest(&mut self, written: u64, most: u64) -> u64 {
        let tail = self.tail;
        self.readers.retain(|reader| {
            let wait = if reader.goes_on { most / 2 } else { most / 16 };
            written - reader.seen <= wait && tail - reader.pos <= most
        });
        let positions = self.readers.iter().map(|reader| reader.pos);
        positions.min().unwrap_or(tail)
    }

    /// Where the batch with `offset` was, or a little before, if it was
    /// evicted and is remembered.
    fn was_at(&self, offset: Offset) -> Option<u64> {
        let is_later = |entry: &Entry| entry.base <= offset;
        if self.entries.front().is_some_and(is_later) {
            return None;
        }
        let later = self.gone.partition_point(|&(base, _)| base <= offset);
        Some(self.gone.get(later.checked_sub(1)?)?.1)
    }

    /// Drops its oldest batch, and remembers where it was if that is `apart`
    /// from the last one remembered.
    fn evict(&mut self, apart: u64) {
        let Some(entry) = self.entries.pop_front() else {
            return;
        };
        let newest = self.gone.back().map(|&(_, pos)| pos);
        if newest.is_none_or(|pos| entry.pos - pos >= apart) {
            self.gone.push_back((entry.base, entry.pos));
            if self.gone.len() > MARKS {
                self.gone.pop_front();
            }
        }
    }

    /// Appends `len` bytes from `pos` on to `out`.
    fn copy_out(&self, pos: u64, mut len: usize, out: &mut Vec<u8>) {
        let after = self.pieces.partition_point(|piece| piece.start <= pos);
        let mut skip = pos - self.pieces[after - 1].start;
        for piece in self.pieces.range(after - 1..) {
            let at = usize::try_from(skip).unwrap_or(usize::MAX);
            let part = &piece.bytes[at..];
            let part = &part[..part.len().min(len)];
            out.extend_from_slice(part);
            len -= part.len();
            if len == 0 {
                return;
            }
            skip = 0;
        }
        unreachable!("the pieces of a cached batch are held");
    }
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
    /// Batches dropped to make room, or because no reader needed them.
    pub evicted: u64,
    /// Batches not stored because they are larger than the whole cache.
    pub oversized: u64,
}

/// The memory of the pieces.
#[derive(Debug)]
struct Memory {
    /// The smallest piece. Others are twice, four times and so on as large.
    smallest: usize,
    /// Free pieces, by size, the smallest first.
    spare: Vec<Vec<Vec<u8>>>,
    /// The pieces that partitions hold, and their bytes.
    pieces: usize,
    held: u64,
}

impl Memory {
    /// The size of the next piece of a partition that gets `len` bytes more.
    fn next_for(&self, partition: &Partition, len: usize) -> usize {
        let rest = len.saturating_sub(partition.room());
        let part = usize::try_from(partition.used() / PARTS).unwrap_or(usize::MAX);
        let size = part.max(rest).min(PIECES.1);
        let mut of = self.smallest;
        while of < size {
            of *= 2;
        }
        of
    }

    fn class(&self, size: usize) -> usize {
        (size / self.smallest).ilog2() as usize
    }

    fn take(&mut self, size: usize) -> Vec<u8> {
        self.held += size as u64;
        self.pieces += 1;
        let class = self.class(size);
        let spare = self.spare.get_mut(class).and_then(Vec::pop);
        spare.unwrap_or_else(|| Vec::with_capacity(size))
    }

    fn give(&mut self, mut piece: Vec<u8>) {
        let size = piece.capacity();
        self.held -= size as u64;
        self.pieces -= 1;
        let class = self.class(size);
        if self.spare.len() <= class {
            self.spare.resize_with(class + 1, Vec::new);
        }
        let spare = &mut self.spare[class];
        if spare.len() < SPARE {
            piece.clear();
            spare.push(piece);
        }
    }

    /// Takes back the pieces of `partition` before its oldest batch.
    fn take_back(&mut self, partition: &mut Partition) {
        let oldest = partition.tail - partition.used();
        let is_empty = partition.entries.is_empty();
        while partition
            .pieces
            .front()
            .is_some_and(|piece| is_empty || piece.end() <= oldest)
        {
            if let Some(piece) = partition.pieces.pop_front() {
                self.give(piece.bytes);
            }
        }
    }
}

/// The newest batches of the partitions of one shard.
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
    capacity: u64,
    memory: Memory,
    /// Batches held.
    batches: u64,
    /// Bytes cached in all since the cache was made, its only clock.
    written: u64,
    /// The pieces that partitions hold, in the order they were taken, and
    /// some they gave back since.
    taken: VecDeque<Taken>,
    partitions: Vec<Partition>,
    /// The partition to look at next for batches no reader needs.
    look_at: usize,
    free: Vec<u32>,
    /// What the partitions write from. They are here because every partition
    /// of the shard is opened with this cache.
    write_buffers: WriteBuffers,
    stats: CacheStats,
}

impl TailCache {
    /// A cache of at most `capacity` bytes, of which it takes what its
    /// readers use. A capacity of zero caches nothing.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity as u64,
            memory: Memory {
                smallest: (capacity / 16).clamp(1, PIECES.0),
                spare: Vec::new(),
                pieces: 0,
                held: 0,
            },
            batches: 0,
            written: 0,
            taken: VecDeque::new(),
            partitions: Vec::new(),
            look_at: 0,
            free: Vec::new(),
            write_buffers: WriteBuffers::default(),
            stats: CacheStats::default(),
        }
    }

    /// The buffers the shard's partitions write from.
    pub(crate) const fn write_buffers(&self) -> &WriteBuffers {
        &self.write_buffers
    }

    /// The most bytes it holds, but for what the last piece has room for.
    #[must_use]
    pub fn capacity(&self) -> usize {
        usize::try_from(self.capacity).unwrap_or(usize::MAX)
    }

    /// Bytes of memory that batches take now.
    #[must_use]
    pub const fn used(&self) -> u64 {
        self.memory.held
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
        *partition = Partition {
            generation: partition.generation,
            live: true,
            ..Partition::default()
        };
        CacheSlot {
            index,
            generation: partition.generation,
        }
    }

    /// Drops a partition's batches and frees its place. A slot that was
    /// released already is ignored.
    pub fn release(&mut self, slot: CacheSlot) {
        self.clear(slot);
        if let Some(partition) = partition_of(&mut self.partitions, slot) {
            *partition = Partition {
                generation: partition.generation.wrapping_add(1),
                ..Partition::default()
            };
            self.free.push(slot.index);
        }
    }

    /// Drops a partition's batches; its place stays.
    pub fn clear(&mut self, slot: CacheSlot) {
        if let Some(partition) = partition_of(&mut self.partitions, slot) {
            self.batches -= partition.entries.len() as u64;
            partition.entries.clear();
            partition.gone.clear();
            self.memory.take_back(partition);
        }
    }

    /// Drops a partition's batches from offset `from` on, which the log
    /// discarded; the batches before them stay.
    pub(crate) fn truncate(&mut self, slot: CacheSlot, from: Offset) {
        if let Some(partition) = partition_of(&mut self.partitions, slot) {
            partition.gone.retain(|&(base, _)| base < from);
            // Their bytes stay until the batches after them go.
            while partition
                .entries
                .back()
                .is_some_and(|entry| entry.last >= from)
            {
                partition.entries.pop_back();
                self.batches -= 1;
            }
            self.memory.take_back(partition);
        }
    }

    /// Stores the batch `bytes`, holding offsets `base` to `last`, as the
    /// newest batch of the partition in `slot`. A batch that does not follow
    /// the partition's newest one, or does not fit in the whole cache,
    /// empties the partition's run instead, so the run never has a gap.
    pub(crate) fn insert(&mut self, slot: CacheSlot, base: Offset, last: Offset, bytes: &[u8]) {
        let Some(partition) = partition_of(&mut self.partitions, slot) else {
            return;
        };
        let newest = partition.entries.back();
        if newest.is_some_and(|newest| newest.last.next() != Some(base)) {
            self.clear(slot);
        }
        if bytes.len() as u64 > self.capacity || bytes.is_empty() {
            self.clear(slot);
            self.stats.oversized += 1;
            return;
        }
        self.make_room(slot, bytes.len());
        self.store(slot, base, last, bytes);
        self.stats.inserted += 1;
        if self.memory.held > KEPT_ANYWAY {
            // One more partition each time, for one may get no batches.
            self.trim(slot.index as usize);
            self.look_at = (self.look_at + 1) % self.partitions.len();
            self.trim(self.look_at);
        }
    }

    /// Evicts the oldest batches of the shard until `len` bytes more fit,
    /// with the notes on them.
    fn make_room(&mut self, slot: CacheSlot, len: usize) {
        let most = (self.capacity / BYTES_A_BATCH).max(LEAST_BATCHES);
        loop {
            let needed = self.needed(slot, len);
            if self.memory.held + needed <= self.capacity && self.batches < most {
                return;
            }
            let Some(oldest) = self.taken.pop_front() else {
                // Nothing is left, and the pieces are a little larger than
                // the batch.
                return;
            };
            self.evict_through(oldest);
        }
    }

    /// Bytes of the pieces that `len` bytes more take for `slot`.
    fn needed(&self, slot: CacheSlot, len: usize) -> u64 {
        let partition = &self.partitions[slot.index as usize];
        let rest = len.saturating_sub(partition.room());
        rest.next_multiple_of(self.memory.next_for(partition, len)) as u64
    }

    /// Evicts the batches in `piece`, if its partition still holds it.
    fn evict_through(&mut self, piece: Taken) {
        let apart = self.apart();
        let Some(partition) = partition_of(&mut self.partitions, piece.slot) else {
            return;
        };
        while partition
            .pieces
            .front()
            .is_some_and(|front| front.start <= piece.start)
        {
            partition.evict(apart);
            self.batches -= 1;
            self.stats.evicted += 1;
            self.memory.take_back(partition);
        }
    }

    /// Writes a batch at the end of its partition.
    fn store(&mut self, slot: CacheSlot, base: Offset, last: Offset, mut bytes: &[u8]) {
        let Some(partition) = partition_of(&mut self.partitions, slot) else {
            return;
        };
        let len = u32::try_from(bytes.len())
            .unwrap_or_else(|_| unreachable!("a batch is shorter than a segment"));
        let size = self.memory.next_for(partition, bytes.len());
        self.written += bytes.len() as u64;
        partition.entries.push_back(Entry {
            base,
            last,
            pos: partition.tail,
            len,
        });
        self.batches += 1;
        while !bytes.is_empty() {
            let room = partition.room();
            if room == 0 {
                let start = partition.tail;
                let piece = self.memory.take(size);
                partition.pieces.push_back(Piece {
                    start,
                    bytes: piece,
                });
                self.taken.push_back(Taken { slot, start });
                continue;
            }
            let (now, rest) = bytes.split_at(room.min(bytes.len()));
            if let Some(piece) = partition.pieces.back_mut() {
                piece.bytes.extend_from_slice(now);
            }
            partition.tail += now.len() as u64;
            bytes = rest;
        }
        self.forget_given_back();
    }

    /// Takes the pieces that were given back out of the order, if they are
    /// most of it.
    fn forget_given_back(&mut self) {
        if self.taken.len() <= 2 * self.memory.pieces + 64 {
            return;
        }
        let partitions = &mut self.partitions;
        self.taken.retain(|taken| {
            let pieces = partition_of(partitions, taken.slot).map(|partition| &partition.pieces);
            pieces.is_some_and(|pieces| {
                let found = pieces.binary_search_by_key(&taken.start, |piece| piece.start);
                found.is_ok()
            })
        });
    }

    /// How far apart the evicted batches are that a partition remembers.
    fn apart(&self) -> u64 {
        self.capacity / MARKS as u64
    }

    /// Drops what no reader of a partition needs, the oldest first, until no
    /// more is held than is kept anyway.
    fn trim(&mut self, index: usize) {
        let apart = self.apart();
        let partition = &mut self.partitions[index];
        let slowest = partition.slowest(self.written, self.capacity);
        let oldest = slowest.min(partition.tail.saturating_sub(LEAST_KEPT));
        // The newest batch stays, however large it is.
        while self.memory.held > KEPT_ANYWAY
            && partition
                .entries
                .get(1)
                .is_some_and(|next| next.pos <= oldest)
        {
            partition.evict(apart);
            self.batches -= 1;
            self.stats.evicted += 1;
            self.memory.take_back(partition);
        }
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
        let Some(partition) = partition_of(&mut self.partitions, slot) else {
            self.stats.misses += 1;
            return None;
        };
        let entries = &partition.entries;
        let index = entries.partition_point(|entry| entry.last < from);
        let first = entries.get(index);
        let Some(first) = first.filter(|first| first.base <= from && first.last < end) else {
            self.stats.misses += 1;
            // If it went lately, what follows it is kept for the reader.
            if let Some(pos) = partition.was_at(from) {
                partition.note(Reader {
                    from,
                    next: from,
                    pos,
                    hit: false,
                    goes_on: false,
                    seen: self.written,
                });
            }
            return None;
        };
        let mut pos = first.pos;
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
            partition.copy_out(entry.pos, len, out);
            read.count += 1;
            read.bytes += len;
            read.last_offset = entry.last;
            pos = entry.pos;
        }
        assert!(read.count > 0, "the batch holding the offset is read");
        self.stats.hits += 1;
        partition.note(Reader {
            from,
            next: read.last_offset.next().unwrap_or(read.last_offset),
            pos,
            hit: true,
            goes_on: false,
            seen: self.written,
        });
        Some(read)
    }
}

fn partition_of(partitions: &mut [Partition], slot: CacheSlot) -> Option<&mut Partition> {
    partitions
        .get_mut(slot.index as usize)
        .filter(|p| p.live && p.generation == slot.generation)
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
            let held = cache.batches;
            let oldest = 5000 - held;
            assert_eq!(cache.partitions[0].entries.len() as u64, held);
            assert!(cache.read(slot, o(oldest), o(5000), 10, &mut out).is_some());
            assert!(
                cache
                    .read(slot, o(oldest - 1), o(5000), 10, &mut out)
                    .is_none()
            );
            held
        };
        // The oldest piece goes as a whole, with up to 410 of them.
        assert!((2048 - 410..=2048).contains(&held(1 << 20)));
        assert!((LEAST_BATCHES - 820..=LEAST_BATCHES).contains(&held(100_000)));
        assert!((400..=500).contains(&held(5000)));
        assert!(size_of::<Entry>() <= 32);
    }

    #[test]
    fn evicts_the_oldest_batches_of_any_partition() {
        let mut cache = TailCache::new(50);
        let a = cache.register();
        let b = cache.register();
        cache.insert(a, o(0), o(0), &bytes(1, 20));
        cache.insert(b, o(0), o(0), &bytes(2, 20));
        assert_eq!(cache.used(), 48, "in pieces of 24");
        // 20 more bytes pass 50: a's batch goes.
        cache.insert(b, o(1), o(1), &bytes(3, 20));
        assert_eq!(cache.used(), 48);
        let mut out = Vec::new();
        assert_eq!(cache.read(a, o(0), o(1), 100, &mut out), None);
        let read = cache.read(b, o(0), o(2), 100, &mut out).unwrap();
        assert_eq!(read.count, 2);
        // The second batch of b lies in two pieces.
        assert_eq!(out[20..], bytes(3, 20)[..]);
        assert_eq!(cache.stats().evicted, 1);
    }

    #[test]
    fn a_batch_in_the_place_of_an_older_one_reads_back_whole() {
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
        assert_eq!(cache.batches, 1);
    }

    #[test]
    fn released_slots_forget_their_batches_and_are_reused() {
        let mut cache = TailCache::new(100);
        let old = cache.register();
        cache.insert(old, o(0), o(0), &bytes(1, 10));
        cache.release(old);
        assert_eq!(cache.read(old, o(0), o(1), 100, &mut Vec::new()), None);
        assert_eq!(cache.stats().misses, 1);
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
        assert!(cache.used() <= 100, "{}", cache.used());
        let read = cache.read(new, o(13), o(20), 1000, &mut out).unwrap();
        assert_eq!(read.count, 7);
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

    const MIB: u64 = 1 << 20;

    /// A cache of at most `mib`, and a partition that gets a batch of a
    /// mebibyte at a time, its number its offset and its bytes.
    struct Flow {
        cache: TailCache,
        slot: CacheSlot,
        next: u64,
    }

    impl Flow {
        fn new(mib: u64) -> Self {
            let mut cache = TailCache::new(usize::try_from(mib * MIB).unwrap());
            let slot = cache.register();
            Self {
                cache,
                slot,
                next: 0,
            }
        }

        fn write(&mut self, mib: u64) {
            for _ in 0..mib {
                let batch = bytes((self.next % 251) as u8, 1 << 20);
                let offset = o(self.next);
                self.cache.insert(self.slot, offset, offset, &batch);
                self.next += 1;
            }
        }

        /// Reads the batch `behind` mebibytes before the end.
        fn read(&mut self, behind: u64) -> bool {
            let offset = self.next - behind;
            let mut out = Vec::new();
            let (slot, end) = (self.slot, o(self.next));
            let read = self.cache.read(slot, o(offset), end, 1, &mut out);
            if read.is_some() {
                assert_eq!(out, bytes((offset % 251) as u8, 1 << 20));
            }
            read.is_some()
        }

        /// Mebibytes held, and that no more are than the pieces say.
        fn held(&self) -> u64 {
            let pieces = self.cache.partitions.iter().flat_map(|p| &p.pieces);
            let bytes: usize = pieces.map(|piece| piece.bytes.capacity()).sum();
            assert_eq!(self.cache.used(), bytes as u64);
            self.cache.used() / MIB
        }
    }

    #[test]
    fn readers_that_keep_up_need_little() {
        let mut flow = Flow::new(256);
        for written in 1..=400 {
            flow.write(1);
            assert!(flow.read(1));
            assert_eq!(flow.held(), written.min(64));
        }
        let spare: usize = flow.cache.memory.spare.iter().map(Vec::len).sum();
        assert!(spare <= SPARE, "{spare}");
    }

    #[test]
    fn what_the_slowest_reader_has_yet_to_read_is_kept() {
        let mut flow = Flow::new(256);
        flow.write(100);
        flow.next = 64;
        assert!(flow.read(1), "one goes on from 64");
        flow.next = 100;
        for _ in 0..600 {
            flow.write(1);
            assert!(flow.read(1), "one keeps up");
            assert!(flow.read(37), "the other stays 36 behind");
        }
        assert_eq!(flow.held(), 64, "both fit in what is kept anyway");
        // Now it falls behind, and gets there again.
        for _ in 0..100 {
            flow.write(1);
            assert!(flow.read(1));
        }
        assert_eq!(flow.held(), 137, "with the batch it read last");
        for behind in (1..=136).rev() {
            assert!(flow.read(behind));
        }
        flow.write(1);
        assert_eq!(flow.held(), 64);
    }

    #[test]
    fn a_reader_that_left_keeps_nothing() {
        let held = |looks: u64| {
            let mut flow = Flow::new(256);
            flow.write(64);
            for look in 0..looks {
                assert!(flow.read(64 - look));
            }
            (0..200)
                .map(|_| {
                    flow.write(1);
                    flow.held()
                })
                .max()
                .unwrap()
        };
        assert_eq!(held(1), 64 + 16, "a single look");
        assert_eq!(held(2), 63 + 128, "it went on, and left");
    }

    #[test]
    fn a_reader_out_of_the_log_gets_back_into_the_cache() {
        let mut flow = Flow::new(256);
        flow.write(200);
        assert_eq!(flow.held(), 64);
        // It reads two for each that is written.
        let mut behind = 150;
        while !flow.read(behind) {
            assert!(behind > 60, "it does not get there");
            flow.write(1);
            behind -= 1;
        }
        assert!(behind > 100, "what it was to read was kept: {behind}");
        for behind in (1..behind).rev() {
            assert!(flow.read(behind), "and it stays there");
        }
    }

    #[test]
    fn a_reader_too_far_back_is_left_to_the_log() {
        let mut flow = Flow::new(256);
        flow.write(1000);
        for behind in (800..900).rev() {
            assert!(!flow.read(behind));
            flow.write(1);
        }
        assert_eq!(flow.held(), 64);
        // So is one that is too slow, once the largest cache is full.
        let mut flow = Flow::new(256);
        flow.write(10);
        let mut most = 0;
        for at in 0..600 {
            flow.write(2);
            flow.read(flow.next - at);
            most = most.max(flow.held());
        }
        assert_eq!((most, flow.held()), (256, 64));
    }

    #[test]
    fn a_partition_without_batches_gives_back_what_it_holds() {
        let mut flow = Flow::new(256);
        let quiet = flow.cache.register();
        for at in 0..60 {
            flow.cache.insert(quiet, o(at), o(at), &bytes(1, 1 << 20));
        }
        // The other has a reader that is 100 behind, and needs the room.
        for _ in 0..300 {
            flow.write(1);
            flow.read(flow.next.min(100));
        }
        assert_eq!(flow.cache.partitions[1].entries.len(), 1);
        assert_eq!(flow.held(), 102);
    }

    #[test]
    fn a_batch_larger_than_what_is_kept_anyway_is_cached() {
        let mut cache = TailCache::new(usize::try_from(256 * MIB).unwrap());
        let slot = cache.register();
        let batch = bytes(7, usize::try_from(65 * MIB).unwrap());
        cache.insert(slot, o(0), o(0), &batch);
        let mut out = Vec::new();
        assert!(cache.read(slot, o(0), o(1), 1, &mut out).is_some());
        assert!(out == batch);
    }

    #[test]
    fn a_partition_with_little_takes_little() {
        let mut cache = TailCache::new(usize::try_from(256 * MIB).unwrap());
        for _ in 0..1000 {
            let slot = cache.register();
            cache.insert(slot, o(0), o(0), &bytes(1, 100));
        }
        assert_eq!(cache.used(), 1000 * 4096);
    }

    #[test]
    fn pieces_given_back_are_not_listed_for_ever() {
        let mut cache = TailCache::new(usize::try_from(256 * MIB).unwrap());
        let (slot, other) = (cache.register(), cache.register());
        cache.insert(other, o(0), o(0), &bytes(2, 100));
        // Each batch leaves a gap, which empties the partition.
        for at in 0..1000 {
            cache.insert(slot, o(2 * at), o(2 * at), &bytes(1, 100));
        }
        assert!(cache.taken.len() <= 69, "{}", cache.taken.len());
        assert_eq!(cache.memory.pieces, 2);
        let listed = |cache: &TailCache, slot| cache.taken.iter().any(|t| t.slot == slot);
        assert!(listed(&cache, slot) && listed(&cache, other));
    }

    fn reader(from: u64, next: u64, hit: bool, seen: u64) -> Reader {
        Reader {
            from: o(from),
            next: o(next),
            pos: from,
            hit,
            goes_on: false,
            seen,
        }
    }

    fn places(partition: &Partition) -> Vec<(u64, bool)> {
        let readers = partition.readers.iter();
        readers.map(|r| (r.from.get(), r.goes_on)).collect()
    }

    #[test]
    fn readers_are_told_apart_by_where_they_are() {
        let mut partition = Partition::default();
        partition.note(reader(0, 10, true, 0));
        partition.note(reader(0, 10, true, 0));
        assert_eq!(places(&partition), [(0, false), (0, false)], "two");
        partition.note(reader(10, 20, true, 0));
        assert_eq!(places(&partition), [(10, true), (0, false)]);
        // One used less of its last read than it got.
        partition.note(reader(15, 25, true, 0));
        assert_eq!(places(&partition), [(15, true), (0, false)]);
        // What is before the last read, or after its end, is another's.
        partition.note(reader(5, 7, true, 0));
        partition.note(reader(3, 4, true, 0));
        partition.note(reader(26, 30, true, 0));
        let all = [(15, true), (5, true), (3, false), (26, false)];
        assert_eq!(places(&partition), all);
    }

    #[test]
    fn a_reader_out_of_the_log_is_the_nearest_before() {
        let mut partition = Partition::default();
        partition.note(reader(10, 20, true, 0));
        partition.note(reader(30, 30, false, 0));
        partition.note(reader(40, 40, false, 0));
        let all = [(10, false), (40, true)];
        assert_eq!(places(&partition), all);
        let mut single = Partition::default();
        single.note(reader(40, 40, false, 0));
        single.note(reader(40, 40, false, 1));
        assert_eq!(places(&single), [(40, false)], "it did not go on");
        partition.note(reader(40, 40, false, 1));
        assert_eq!(places(&partition), all, "it tries again");
        partition.note(reader(35, 35, false, 1));
        partition.note(reader(38, 50, true, 1));
        assert_eq!(places(&partition), [(10, false), (40, true), (38, true)]);
    }

    #[test]
    fn of_too_many_readers_the_one_idle_longest_goes() {
        let mut partition = Partition::default();
        for at in 0..READERS as u64 {
            partition.note(reader(1000 * (at + 1), 1000 * (at + 1), true, 100 - at));
        }
        partition.note(reader(1, 2, true, 200));
        let places = places(&partition);
        assert_eq!(places.len(), READERS);
        assert!(!places.contains(&(1000 * READERS as u64, false)));
        assert!(places.contains(&(1, false)) && places.contains(&(1000, false)));
    }

    /// Counts the batches that partitions hold, and that the cache knows.
    fn batches(cache: &TailCache) -> u64 {
        let held = cache.partitions.iter().map(|p| p.entries.len() as u64);
        let held = held.sum();
        assert_eq!(cache.batches, held);
        held
    }

    #[test]
    fn batches_are_counted_however_they_go() {
        let mut cache = TailCache::new(1 << 20);
        let (slot, other) = (cache.register(), cache.register());
        for at in 0..10 {
            cache.insert(slot, o(at), o(at), &bytes(1, 100));
            cache.insert(other, o(at), o(at), &bytes(1, 100));
        }
        assert_eq!(batches(&cache), 20);
        cache.truncate(slot, o(7));
        assert_eq!(batches(&cache), 17);
        cache.clear(slot);
        assert_eq!(batches(&cache), 10);
        cache.release(other);
        assert_eq!(batches(&cache), 0);
        assert_eq!((cache.used(), cache.memory.pieces), (0, 0));
        // Evicted for room, and because nobody needs them.
        let slot = cache.register();
        for at in 0..3000 {
            cache.insert(slot, o(at), o(at), &bytes(1, 1000));
        }
        assert_eq!(cache.stats().evicted + batches(&cache), 3000);
        let mut flow = Flow::new(256);
        flow.write(100);
        assert_eq!(batches(&flow.cache), 64);
        assert_eq!(flow.cache.stats().evicted, 36);
    }

    #[test]
    fn eight_evicted_batches_far_apart_are_remembered() {
        let mut flow = Flow::new(256);
        flow.write(1000);
        let gone = |flow: &Flow| -> Vec<u64> {
            let gone = flow.cache.partitions[0].gone.iter();
            gone.map(|(offset, _)| offset.get()).collect()
        };
        let apart = [704, 736, 768, 800, 832, 864, 896, 928];
        assert_eq!(gone(&flow), apart);
        // What the log discarded may come back as something else.
        flow.cache.truncate(flow.slot, o(800));
        assert_eq!(gone(&flow), apart[..3]);
    }

    #[test]
    fn pieces_grow_with_what_a_partition_holds() {
        let mut cache = TailCache::new(usize::try_from(256 * MIB).unwrap());
        let slot = cache.register();
        let mut at = 0;
        let mut piece_at = |bytes_held: u64| {
            while cache.partitions[0].used() < bytes_held {
                cache.insert(slot, o(at), o(at), &bytes(1, 1024));
                at += 1;
            }
            let newest = cache.partitions[0].pieces.back();
            newest.map(|piece| piece.bytes.capacity())
        };
        assert_eq!(piece_at(1024), Some(4 << 10));
        assert_eq!(piece_at(MIB), Some(128 << 10));
        assert_eq!(piece_at(4 * MIB), Some(512 << 10));
        assert_eq!(piece_at(32 * MIB), Some(1 << 20), "and no further");
    }

    #[test]
    fn a_few_free_pieces_of_each_size_are_kept() {
        let mut memory = TailCache::new(1 << 20).memory;
        assert_eq!((memory.class(4 << 10), memory.class(1 << 20)), (0, 8));
        for size in [4 << 10, 64 << 10] {
            let pieces: Vec<_> = (0..10).map(|_| memory.take(size)).collect();
            assert_eq!((memory.pieces, memory.held), (10, 10 * size as u64));
            for piece in pieces {
                memory.give(piece);
            }
            assert_eq!((memory.pieces, memory.held), (0, 0));
            assert_eq!(memory.spare[memory.class(size)].len(), SPARE);
            drop(memory.take(size));
            assert_eq!(memory.spare[memory.class(size)].len(), SPARE - 1);
            (memory.pieces, memory.held) = (0, 0);
        }
    }

    #[test]
    fn a_partition_keeps_a_little_without_a_reader() {
        let mut flow = Flow::new(256);
        let small = flow.cache.register();
        flow.write(64);
        assert!(flow.read(64) && flow.read(63), "one needs the rest");
        flow.write(1);
        for at in 0..100 {
            flow.cache.insert(small, o(at), o(at), &bytes(1, 32 << 10));
        }
        let kept = flow.cache.partitions[1].used();
        assert_eq!(kept, LEAST_KEPT);
    }

    #[test]
    fn evicted_batches_are_remembered_by_offset() {
        let mut partition = Partition::default();
        partition.gone.extend([(o(3), 10), (o(8), 20)]);
        assert_eq!(partition.was_at(o(2)), None, "before all it knows");
        assert_eq!(partition.was_at(o(3)), Some(10));
        assert_eq!(partition.was_at(o(7)), Some(10));
        assert_eq!(partition.was_at(o(9)), Some(20));
        partition.entries.push_back(Entry {
            base: o(9),
            last: o(9),
            pos: 30,
            len: 1,
        });
        assert_eq!(partition.was_at(o(9)), None, "it is cached");
        assert_eq!(partition.was_at(o(8)), Some(20));
    }
}
