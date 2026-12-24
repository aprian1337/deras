// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A shard's pool of byte buffers, so that produced and fetched batches
//! move through the shard without an allocation per request (CLAUDE.md
//! rule 4).

use std::cell::RefCell;
use std::rc::Rc;

/// Buffers handed out and taken back.
///
/// The pool keeps at most `keep` buffers, and none that grew past
/// `max_capacity`, so one large batch does not pin its memory for good.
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
    free: Vec<Vec<u8>>,
    keep: usize,
    max_capacity: usize,
    taken: u64,
    allocated: u64,
}

/// The largest buffer a pool keeps: a produce or fetch of a few batches,
/// with room to spare. A larger one is freed when it comes back.
const MAX_KEPT_BUFFER: usize = 4 << 20;

/// Buffers a shard's pool keeps, enough for every request in flight on a
/// busy shard to hold one.
const SHARD_BUFFERS: usize = 1024;

/// Buffers the pool of one session or one set of partitions keeps, before
/// it is handed the shard's.
const OWN_BUFFERS: usize = 16;

impl Pool {
    /// The pool a shard's sessions and partitions share.
    #[must_use]
    pub fn for_shard() -> Self {
        Self::new(SHARD_BUFFERS, MAX_KEPT_BUFFER)
    }

    /// The small pool of a session or a set of partitions on its own.
    #[must_use]
    pub fn own() -> Self {
        Self::new(OWN_BUFFERS, MAX_KEPT_BUFFER)
    }

    /// A pool that keeps up to `keep` buffers of up to `max_capacity`
    /// bytes each.
    #[must_use]
    pub fn new(keep: usize, max_capacity: usize) -> Self {
        Self(Rc::new(RefCell::new(Buffers {
            free: Vec::with_capacity(keep),
            keep,
            max_capacity,
            taken: 0,
            allocated: 0,
        })))
    }

    /// An empty buffer: one given back earlier, or a new one.
    #[must_use]
    pub fn take(&self) -> Vec<u8> {
        let mut buffers = self.0.borrow_mut();
        buffers.taken += 1;
        if let Some(buf) = buffers.free.pop() {
            buf
        } else {
            buffers.allocated += 1;
            Vec::new()
        }
    }

    /// Takes `buf` back, emptied, unless the pool is full, `buf` grew too
    /// large to keep, or it holds no memory: handing that one out again
    /// would only make its taker allocate.
    pub fn give(&self, mut buf: Vec<u8>) {
        let mut buffers = self.0.borrow_mut();
        if buffers.free.len() < buffers.keep
            && buf.capacity() > 0
            && buf.capacity() <= buffers.max_capacity
        {
            buf.clear();
            buffers.free.push(buf);
        }
    }

    /// Buffers handed out, and how many of them were new allocations.
    #[must_use]
    pub fn counts(&self) -> (u64, u64) {
        let buffers = self.0.borrow();
        (buffers.taken, buffers.allocated)
    }

    #[cfg(test)]
    fn free(&self) -> usize {
        self.0.borrow().free.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_given_back_is_handed_out_again_empty() {
        let pool = Pool::new(2, 1024);
        let mut buf = pool.take();
        buf.extend_from_slice(b"batch");
        let at = buf.as_ptr();
        pool.give(buf);
        let again = pool.take();
        assert!(again.is_empty(), "a buffer comes back empty");
        assert_eq!(again.as_ptr(), at, "the same allocation");
        assert_eq!(pool.counts(), (2, 1));
    }

    #[test]
    fn a_clone_shares_the_buffers() {
        let pool = Pool::new(2, 1024);
        let other = pool.clone();
        other.give(Vec::with_capacity(8));
        assert_eq!(pool.take().capacity(), 8);
        assert_eq!(other.counts(), (1, 0));
    }

    #[test]
    fn the_pool_keeps_neither_too_many_nor_too_large_buffers() {
        let pool = Pool::new(1, 16);
        pool.give(Vec::with_capacity(8));
        pool.give(Vec::with_capacity(8));
        pool.give(Vec::with_capacity(64));
        assert_eq!(pool.free(), 1);
        let kept = pool.take();
        assert_eq!(kept.capacity(), 8);
        pool.give(Vec::with_capacity(64));
        assert_eq!(pool.free(), 0, "a buffer past the cap is dropped");
        pool.give(Vec::new());
        assert_eq!(pool.free(), 0, "a buffer that holds no memory is dropped");
    }

    #[test]
    fn the_pools_keep_the_documented_counts_and_sizes() {
        for (pool, keep) in [(Pool::for_shard(), 1024), (Pool::own(), 16)] {
            pool.give(Vec::with_capacity(4 << 20));
            assert_eq!(pool.free(), 1, "a 4 MiB buffer is kept");
            pool.give(Vec::with_capacity((4 << 20) + 1));
            assert_eq!(pool.free(), 1, "a larger one is not");
            for _ in 0..keep {
                pool.give(Vec::with_capacity(8));
            }
            assert_eq!(pool.free(), keep);
        }
    }
}
