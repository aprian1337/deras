// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The aligned buffer appends are staged in before they are written.
//!
//! Every write starts on a block boundary, covers whole blocks, and comes from
//! aligned memory, as `O_DIRECT` requires. After a write, the last partial block stays at the
//! front of the buffer, so the next write rewrites that block with its
//! earlier bytes unchanged in front of the new ones (ADR 0006). Bytes past the
//! data in the last block are written as zeros, which fail a batch's magic.
//!
//! The buffer is one of the shard's [`WriteBuffers`], held from the first
//! byte staged until it is written; the bytes of the last partial block are
//! all that stays. A buffer is handed to the file and back for each write, so
//! staging does not allocate once the shard has a few of them.

use deras_io::DirectBuf;

use crate::write_buffers::WriteBuffers;

/// Staged bytes and where they go.
#[derive(Debug)]
pub(crate) struct Stage {
    buffers: WriteBuffers,
    /// Bytes from `file_pos` on.
    bytes: Bytes,
    /// The memory of [`Bytes::Written`], while the bytes are elsewhere.
    spare: Vec<u8>,
    /// File position of the first byte, a multiple of `block`.
    file_pos: u64,
    block: usize,
    capacity: usize,
    /// Staged bytes that are already in the file as they are now.
    written: usize,
}

/// Where staged bytes are.
#[derive(Debug)]
enum Bytes {
    /// All of them are in the file: the data of its last partial block.
    Written(Vec<u8>),
    /// Some of them are not.
    Staged(DirectBuf),
    /// With the file, which borrows the stage meanwhile.
    Away,
}

/// A buffer handed to the file: write all of `buf` at `pos`; `data_len` of
/// its bytes are data and the rest is zero padding up to a block boundary.
#[derive(Debug)]
pub(crate) struct Write {
    pub(crate) buf: DirectBuf,
    pub(crate) pos: u64,
    pub(crate) data_len: usize,
}

impl Stage {
    /// An empty stage whose first byte goes to `file_pos`.
    pub(crate) fn new(capacity: usize, block: usize, file_pos: u64) -> Self {
        Self::resume(capacity, block, file_pos, &[])
    }

    /// A stage that resumes appending after data already in the file, whose
    /// last partial block, `tail`, ends at `end`. The next write rewrites that
    /// block with `tail` unchanged in front of the new bytes.
    pub(crate) fn resume(capacity: usize, block: usize, end: u64, tail: &[u8]) -> Self {
        assert!(
            block.is_power_of_two() && capacity >= block && capacity.is_multiple_of(block),
            "the stage holds whole blocks: capacity {capacity}, block {block}"
        );
        let mut stage = Self {
            buffers: WriteBuffers::default(),
            bytes: Bytes::Away,
            spare: Vec::new(),
            file_pos: 0,
            block,
            capacity,
            written: 0,
        };
        stage.rest(end, tail);
        stage
    }

    /// Takes buffers from `buffers` from now on.
    pub(crate) fn share(&mut self, buffers: WriteBuffers) {
        self.buffers = buffers;
    }

    /// Drops everything staged or written from `end` on and resumes after
    /// data in the file that ends at `end`, as [`resume`](Self::resume)
    /// does: `tail` is the data of its last partial block. `returned` is the
    /// buffer back from a failed write, or `None` when the stage still holds
    /// it.
    pub(crate) fn rewind(&mut self, returned: Option<DirectBuf>, end: u64, tail: &[u8]) {
        assert_eq!(
            returned.is_some(),
            matches!(self.bytes, Bytes::Away),
            "a buffer comes back if and only if it was handed out"
        );
        if let Some(buf) = returned {
            self.buffers.give(buf);
        }
        self.rest(end, tail);
    }

    /// Holds nothing but `tail`, the data of the file's last partial block,
    /// which ends at `end`.
    fn rest(&mut self, end: u64, tail: &[u8]) {
        let file_pos = end - end % self.block as u64;
        assert_eq!(
            end - file_pos,
            tail.len() as u64,
            "the tail is the data of the last partial block"
        );
        let mut bytes = match core::mem::replace(&mut self.bytes, Bytes::Away) {
            Bytes::Written(bytes) => bytes,
            Bytes::Staged(buf) => {
                self.buffers.give(buf);
                core::mem::take(&mut self.spare)
            }
            Bytes::Away => core::mem::take(&mut self.spare),
        };
        bytes.clear();
        // At most a block, and no more than there is: with many partitions
        // this is most of the memory each takes.
        bytes.reserve_exact(tail.len());
        bytes.extend_from_slice(tail);
        self.written = tail.len();
        self.file_pos = file_pos;
        self.bytes = Bytes::Written(bytes);
    }

    /// The staged bytes.
    fn bytes(&self) -> &[u8] {
        match &self.bytes {
            Bytes::Written(bytes) => bytes,
            Bytes::Staged(buf) => buf.filled(),
            Bytes::Away => {
                unreachable!("the bytes are only away during a write, which borrows the stage")
            }
        }
    }

    fn len(&self) -> usize {
        self.bytes().len()
    }

    /// File position just past the staged data.
    pub(crate) fn end(&self) -> u64 {
        self.file_pos + self.len() as u64
    }

    /// Whether staged bytes are not yet in the file.
    pub(crate) fn is_dirty(&self) -> bool {
        self.len() > self.written
    }

    /// Whether the stage has no room left.
    pub(crate) fn is_full(&self) -> bool {
        self.len() == self.capacity
    }

    /// Copies as much of `bytes` as fits and returns how many bytes it took.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> usize {
        let len = self.len();
        let n = bytes.len().min(self.capacity - len);
        let buf = self.buffer(len + n);
        buf.push(&bytes[..n]);
        n
    }

    /// The buffer with the staged bytes and room for `len` in all.
    fn buffer(&mut self, len: usize) -> &mut DirectBuf {
        let fits = matches!(&self.bytes, Bytes::Staged(buf) if buf.capacity() >= len);
        if !fits {
            let mut larger = self.buffers.take(len);
            larger.push(self.bytes());
            match core::mem::replace(&mut self.bytes, Bytes::Staged(larger)) {
                Bytes::Written(bytes) => self.spare = bytes,
                Bytes::Staged(buf) => self.buffers.give(buf),
                Bytes::Away => {}
            }
        }
        let Bytes::Staged(buf) = &mut self.bytes else {
            unreachable!("the bytes were staged above");
        };
        buf
    }

    /// File position just past the zero padding of the next write.
    pub(crate) fn padded_end(&self) -> u64 {
        self.file_pos + self.len().next_multiple_of(self.block) as u64
    }

    /// Hands out the buffer, padded with zeros to whole blocks, for writing.
    pub(crate) fn take(&mut self) -> Write {
        let data_len = self.len();
        let padded = data_len.next_multiple_of(self.block);
        assert!(
            padded <= self.capacity,
            "a write covers whole blocks inside the buffer"
        );
        self.buffer(padded).pad_to(padded);
        let Bytes::Staged(buf) = core::mem::replace(&mut self.bytes, Bytes::Away) else {
            unreachable!("the bytes were staged above");
        };
        Write {
            buf,
            pos: self.file_pos,
            data_len,
        }
    }

    /// Takes the buffer back after its write succeeded and keeps the last
    /// partial block, which the next write rewrites.
    pub(crate) fn restore(&mut self, write: Write) {
        assert!(matches!(self.bytes, Bytes::Away), "restore follows take");
        assert_eq!(
            write.pos, self.file_pos,
            "the buffer comes back from its write"
        );
        let keep_from = write.data_len / self.block * self.block;
        let end = write.pos + write.data_len as u64;
        self.rest(end, &write.buf.filled()[keep_from..write.data_len]);
        self.buffers.give(write.buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_whole_blocks_and_keeps_the_partial_tail() {
        let mut stage = Stage::new(16, 8, 8);
        assert!(!stage.is_dirty());
        assert_eq!(stage.push(b"abcdefghijk"), 11);
        assert!(stage.is_dirty());
        assert_eq!((stage.end(), stage.padded_end()), (19, 24));

        let write = stage.take();
        assert_eq!(write.pos, 8);
        assert_eq!(write.data_len, 11);
        assert_eq!(write.buf.filled(), b"abcdefghijk\0\0\0\0\0");
        stage.restore(write);
        assert!(!stage.is_dirty());
        assert_eq!(stage.end(), 19);

        // The tail block is written again with its bytes unchanged in front.
        assert_eq!(stage.push(b"lmnopq"), 6);
        let write = stage.take();
        assert_eq!(write.pos, 16);
        assert_eq!(write.buf.filled(), b"ijklmnopq\0\0\0\0\0\0\0");
        stage.restore(write);
        assert_eq!((stage.end(), stage.padded_end()), (25, 32));
    }

    #[test]
    fn a_stage_uses_the_buffers_it_shares() {
        let buffers = WriteBuffers::default();
        let mut stage = Stage::new(16, 8, 8);
        stage.share(buffers.clone());
        stage.push(b"abc");
        let write = stage.take();
        let at = write.buf.filled().as_ptr();
        stage.restore(write);
        let mut buf = buffers.take(16);
        buf.push(b"x");
        assert_eq!(buf.filled().as_ptr(), at);
    }

    #[test]
    fn a_resumed_stage_rewrites_the_partial_block_it_resumed() {
        let mut stage = Stage::resume(16, 8, 19, b"ijk");
        assert!(!stage.is_dirty());
        assert_eq!((stage.end(), stage.padded_end()), (19, 24));
        assert_eq!(stage.push(b"lm"), 2);
        assert!(stage.is_dirty());
        let write = stage.take();
        assert_eq!(write.pos, 16);
        assert_eq!(write.data_len, 5);
        assert_eq!(write.buf.filled(), b"ijklm\0\0\0");

        let aligned = Stage::resume(16, 8, 24, b"");
        assert!(!aligned.is_dirty());
        assert_eq!((aligned.end(), aligned.padded_end()), (24, 24));
    }

    #[test]
    fn a_rewound_stage_resumes_where_it_is_told() {
        let mut stage = Stage::new(16, 8, 8);
        stage.push(b"abcdefghijklmnop");
        let write = stage.take();
        // The write failed: go back to byte 11 of the file.
        stage.rewind(Some(write.buf), 11, b"abc");
        assert!(!stage.is_dirty());
        assert_eq!((stage.end(), stage.padded_end()), (11, 16));
        stage.push(b"de");
        let write = stage.take();
        assert_eq!((write.pos, write.data_len), (8, 5));
        assert_eq!(write.buf.filled(), b"abcde\0\0\0");
        stage.restore(write);

        // A rewind with the buffer still staged, to a block boundary.
        stage.push(b"xyz");
        stage.rewind(None, 16, b"");
        assert!(!stage.is_dirty());
        assert_eq!((stage.end(), stage.padded_end()), (16, 16));
        assert_eq!(stage.push(b"0123456789abcdefg"), 16);
    }

    #[test]
    fn a_full_stage_takes_no_more_and_leaves_nothing_behind() {
        let mut stage = Stage::new(8, 4, 0);
        assert_eq!(stage.push(b"0123456789"), 8);
        assert!(stage.is_full());
        assert_eq!(stage.push(b"x"), 0);
        let write = stage.take();
        assert_eq!(write.buf.filled(), b"01234567");
        stage.restore(write);
        assert!(!stage.is_full() && !stage.is_dirty());
        assert_eq!((stage.end(), stage.padded_end()), (8, 8));
    }
}
