// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The buffers that the partitions of a shard take turns to write from.

use core::cell::RefCell;
use std::rc::Rc;

use deras_io::DirectBuf;

/// The smallest buffer handed out: a small batch behind a partial block.
const SMALLEST: usize = 8 << 10;

/// Sizes of buffers, each twice the one before: the largest is 16 MiB, and
/// one larger still is not kept.
const SIZES: usize = 12;

/// Memory of the free buffers kept: more than a disk takes in one go.
const KEPT_BYTES: usize = 16 << 20;

/// Aligned buffers for batches on their way to the segment files, shared by
/// the partitions of a shard.
///
/// A partition holds one only while it has batches that are not in its file,
/// and one as large as they need. So the memory follows what is being
/// written, not the number of partitions.
#[derive(Clone, Debug, Default)]
pub(crate) struct WriteBuffers(Rc<RefCell<Free>>);

#[derive(Debug, Default)]
struct Free {
    /// Buffers of `SMALLEST << i` bytes or more, and less than twice that.
    sizes: [Vec<DirectBuf>; SIZES],
    bytes: usize,
    /// Buffers of a page or less, for what is not written directly.
    pages: Vec<Vec<u8>>,
}

/// Free pages kept, one for each partition that commits at the same time.
const KEPT_PAGES: usize = 32;

/// The size that holds `len` bytes.
fn size_for(len: usize) -> usize {
    len.div_ceil(SMALLEST).next_power_of_two().ilog2() as usize
}

impl WriteBuffers {
    /// An empty buffer that holds at least `len` bytes.
    pub(crate) fn take(&self, len: usize) -> DirectBuf {
        let mut free = self.0.borrow_mut();
        let size = size_for(len);
        if let Some(buf) = free.sizes.get_mut(size).and_then(Vec::pop) {
            free.bytes -= buf.capacity();
            return buf;
        }
        DirectBuf::new(SMALLEST << size)
    }

    /// Takes a buffer back, unless enough are kept.
    pub(crate) fn give(&self, mut buf: DirectBuf) {
        let free = &mut *self.0.borrow_mut();
        let bytes = free.bytes + buf.capacity();
        if bytes <= KEPT_BYTES
            && let Some(kept) = free.sizes.get_mut(size_for(buf.capacity()))
        {
            buf.clear();
            free.bytes = bytes;
            kept.push(buf);
        }
    }

    /// An empty buffer for a write of a page.
    pub(crate) fn take_page(&self) -> Vec<u8> {
        self.0.borrow_mut().pages.pop().unwrap_or_default()
    }

    /// Takes a page back, unless enough are kept.
    pub(crate) fn give_page(&self, mut page: Vec<u8>) {
        let mut free = self.0.borrow_mut();
        if free.pages.len() < KEPT_PAGES {
            page.clear();
            free.pages.push(page);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: usize = 1024;

    fn kept(buffers: &WriteBuffers) -> (usize, usize) {
        let free = buffers.0.borrow();
        (free.sizes.iter().map(Vec::len).sum(), free.bytes)
    }

    #[test]
    fn a_buffer_is_as_large_as_asked_and_is_used_again() {
        let buffers = WriteBuffers::default();
        for (len, capacity) in [(1, 8), (8 * KIB, 8), (8 * KIB + 1, 16), (1000 * KIB, 1024)] {
            assert_eq!(buffers.take(len).capacity(), capacity * KIB);
        }
        let mut buf = buffers.take(10 * KIB);
        buf.push(b"batch");
        let at = buf.filled().as_ptr();
        buffers.clone().give(buf);
        assert_eq!(kept(&buffers), (1, 16 * KIB));
        assert_eq!(buffers.take(1).capacity(), 8 * KIB, "not one too large");
        let again = buffers.take(16 * KIB);
        assert_eq!(again.filled(), b"");
        assert_eq!(again.filled().as_ptr(), at);
        assert_eq!(kept(&buffers), (0, 0));
    }

    #[test]
    fn pages_are_used_again_too() {
        let buffers = WriteBuffers::default();
        let page = vec![1; 4 * KIB];
        let at = page.as_ptr();
        buffers.give_page(page);
        let page = buffers.take_page();
        assert_eq!((page.as_ptr(), page.len()), (at, 0));
        assert_eq!(buffers.take_page().capacity(), 0);
        for _ in 0..=KEPT_PAGES {
            buffers.give_page(Vec::new());
        }
        assert_eq!(buffers.0.borrow().pages.len(), KEPT_PAGES);
    }

    #[test]
    fn no_more_is_kept_than_a_disk_takes_at_once() {
        let buffers = WriteBuffers::default();
        buffers.give(buffers.take(KEPT_BYTES + 1));
        assert_eq!(kept(&buffers), (0, 0));
        let all: Vec<_> = (0..17).map(|_| buffers.take(KIB * KIB)).collect();
        for buf in all {
            buffers.give(buf);
        }
        assert_eq!(kept(&buffers), (16, KEPT_BYTES));
    }
}
