// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A shard's pool of byte buffers, so that produced and fetched batches
//! move through the shard without an allocation per request (CLAUDE.md
//! rule 4).

use std::cell::RefCell;
use std::rc::Rc;

/// Buffers handed out and taken back.
///
/// They come in sizes, each twice the one before, so that a small batch does
/// not hold the memory of a large one. The pool keeps free buffers up to a
/// number of bytes in all, and none larger than 4 MiB, so neither a
/// burst nor one large batch pins its memory for good.
///
/// A clone is a handle to the same buffers: a shard's sessions and its
/// partitions share one pool, so a buffer a session hands to the
/// partitions, or the partitions to a session, comes back to where the
/// next one is taken. The pool stays on its shard; only the buffers move
/// between shards, and each comes back with its answer.
#[derive(Clone, Debug)]
pub struct Pool(Rc<RefCell<Buffers>>);

#[derive(Debug)]
struct Buffers {
    /// Free buffers by size: those at `i` have room for `SMALLEST << i`
    /// bytes or more, and for less than twice that.
    free: [Vec<Vec<u8>>; SIZES],
    /// Room in the free buffers, and the most there may be.
    bytes: usize,
    max_bytes: usize,
    taken: u64,
    allocated: u64,
}

/// The smallest buffer handed out, a page.
const SMALLEST: usize = 4 << 10;

/// The largest buffer a pool keeps: a produce or fetch of a few batches,
/// with room to spare. A larger one is freed when it comes back.
const LARGEST: usize = 4 << 20;

/// Sizes from the smallest to the largest.
const SIZES: usize = (LARGEST / SMALLEST).ilog2() as usize + 1;

/// The memory of a shard's free buffers: about what a shard has under way
/// when it is busy, so that a busy shard allocates nothing.
pub(crate) const SHARD_POOL_BYTES: usize = 32 << 20;

/// The memory of the free buffers of one session or one set of partitions,
/// before it is handed the shard's.
const OWN_BYTES: usize = 8 << 20;

impl Pool {
    /// The pool a shard's sessions and partitions share.
    #[must_use]
    pub fn for_shard() -> Self {
        Self::new(SHARD_POOL_BYTES)
    }

    /// The small pool of a session or a set of partitions on its own.
    #[must_use]
    pub fn own() -> Self {
        Self::new(OWN_BYTES)
    }

    /// A pool whose free buffers take up to `max_bytes`.
    #[must_use]
    pub fn new(max_bytes: usize) -> Self {
        Self(Rc::new(RefCell::new(Buffers {
            free: core::array::from_fn(|_| Vec::new()),
            bytes: 0,
            max_bytes,
            taken: 0,
            allocated: 0,
        })))
    }

    /// An empty buffer with room for `len` bytes: one given back earlier, up
    /// to four times as large, or a new one.
    #[must_use]
    pub fn take(&self, len: usize) -> Vec<u8> {
        let mut buffers = self.0.borrow_mut();
        buffers.taken += 1;
        let size = len.div_ceil(SMALLEST).next_power_of_two().ilog2() as usize;
        for size in size..SIZES.min(size + 2) {
            if let Some(buf) = buffers.free[size].pop() {
                buffers.bytes -= buf.capacity();
                return buf;
            }
        }
        buffers.allocated += 1;
        Vec::with_capacity(len.max(SMALLEST << size.min(SIZES - 1)))
    }

    /// Takes `buf` back, emptied, unless it is too large to keep or smaller
    /// than any this hands out. A larger free buffer makes room for it.
    pub fn give(&self, mut buf: Vec<u8>) {
        let room = buf.capacity();
        let mut buffers = self.0.borrow_mut();
        if !(SMALLEST..=LARGEST).contains(&room) {
            return;
        }
        let size = (room / SMALLEST).ilog2() as usize;
        while buffers.bytes + room > buffers.max_bytes {
            let mut larger = buffers.free[size + 1..].iter_mut().rev();
            let Some(freed) = larger.find_map(Vec::pop) else {
                return;
            };
            buffers.bytes -= freed.capacity();
        }
        buf.clear();
        buffers.bytes += room;
        buffers.free[size].push(buf);
    }

    /// Returns `buf`, or a copy of it in a smaller buffer if most of its
    /// room is empty: what is read is often far less than what was asked for.
    #[must_use]
    pub fn fit(&self, buf: Vec<u8>) -> Vec<u8> {
        if buf.capacity() <= 4 * buf.len().max(SMALLEST) {
            return buf;
        }
        let mut small = self.take(buf.len());
        small.extend_from_slice(&buf);
        self.give(buf);
        small
    }

    /// Buffers handed out, and how many of them were new allocations.
    #[must_use]
    pub fn counts(&self) -> (u64, u64) {
        let buffers = self.0.borrow();
        (buffers.taken, buffers.allocated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: usize = 1024;

    fn free(pool: &Pool) -> usize {
        pool.0.borrow().free.iter().map(Vec::len).sum()
    }

    #[test]
    fn a_buffer_given_back_is_handed_out_again_empty() {
        let pool = Pool::new(1 << 20);
        let mut buf = pool.take(5);
        assert_eq!(buf.capacity(), 4 * KIB);
        buf.extend_from_slice(b"batch");
        let at = buf.as_ptr();
        pool.give(buf);
        let again = pool.take(0);
        assert!(again.is_empty(), "a buffer comes back empty");
        assert_eq!(again.as_ptr(), at, "the same allocation");
        assert_eq!(pool.counts(), (2, 1));
    }

    #[test]
    fn a_clone_shares_the_buffers() {
        let pool = Pool::new(1 << 20);
        let other = pool.clone();
        other.give(Vec::with_capacity(8 * KIB));
        assert_eq!(pool.take(1).capacity(), 8 * KIB);
        assert_eq!(other.counts(), (1, 0));
    }

    #[test]
    fn a_buffer_has_room_for_what_was_asked_and_not_much_more() {
        let pool = Pool::own();
        for (len, room) in [
            (0, 4),
            (4 * KIB, 4),
            (4 * KIB + 1, 8),
            (64 * KIB, 64),
            (4096 * KIB, 4096),
            (5000 * KIB, 5000),
        ] {
            assert_eq!(pool.take(len).capacity(), room * KIB, "{len}");
        }
        for room in [15, 16, 32, 64] {
            pool.give(Vec::with_capacity(room * KIB));
        }
        let mut rooms = Vec::new();
        for _ in 0..4 {
            rooms.push(pool.take(16 * KIB).capacity() / KIB);
        }
        assert_eq!(rooms, [16, 32, 16, 16], "15 is too small and 64 too large");
    }

    #[test]
    fn the_pool_keeps_neither_too_many_bytes_nor_too_large_buffers() {
        let pool = Pool::new(100 * KIB);
        for room in [3, 4097] {
            pool.give(Vec::with_capacity(room * KIB));
        }
        assert_eq!(free(&pool), 0);
        for _ in 0..3 {
            pool.give(Vec::with_capacity(40 * KIB));
        }
        assert_eq!(free(&pool), 2);
        // A smaller one takes the place of a larger one.
        pool.give(Vec::with_capacity(20 * KIB));
        pool.give(Vec::with_capacity(16 * KIB));
        assert_eq!(free(&pool), 3);
        assert_eq!(pool.0.borrow().bytes, 76 * KIB);
        // One that would push out only smaller ones is let go.
        pool.give(Vec::with_capacity(60 * KIB));
        assert_eq!(free(&pool), 3);
        let _ = pool.take(40 * KIB);
        assert_eq!(pool.0.borrow().bytes, 76 * KIB);
        let _ = pool.take(32 * KIB);
        assert_eq!(pool.0.borrow().bytes, 36 * KIB);
        let full = Pool::new(80 * KIB);
        for _ in 0..3 {
            full.give(Vec::with_capacity(40 * KIB));
        }
        full.give(Vec::with_capacity(81 * KIB));
        assert_eq!(free(&full), 2, "as many as fit");
        let large = Pool::new(8 << 20);
        large.give(Vec::with_capacity(LARGEST));
        assert_eq!(free(&large), 1);
        large.give(Vec::with_capacity(LARGEST + 1));
        assert_eq!(free(&large), 1);
        assert_eq!(large.take(LARGEST).capacity(), LARGEST);
    }

    #[test]
    fn a_nearly_empty_buffer_is_swapped_for_a_smaller_one() {
        let pool = Pool::new(1 << 20);
        let mut buf = Vec::with_capacity(64 * KIB);
        buf.resize(16 * KIB, 1);
        let at = buf.as_ptr();
        let kept = pool.fit(buf);
        assert_eq!(kept.as_ptr(), at, "a quarter full");
        let mut buf = kept;
        buf.truncate(16 * KIB - 1);
        let fitted = pool.fit(buf);
        assert_eq!(fitted, vec![1; 16 * KIB - 1]);
        assert_eq!(fitted.capacity(), 16 * KIB);
        assert_eq!(free(&pool), 1, "the large one is free");
        let page = Vec::with_capacity(16 * KIB);
        let at = page.as_ptr();
        let page = pool.fit(page);
        assert_eq!(page.as_ptr(), at, "not worth a copy");
    }
}
