// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The aligned buffer appends are staged in before they are written.
//!
//! Every write starts on a block boundary and covers whole blocks, as
//! `O_DIRECT` requires. After a write, the last partial block stays at the
//! front of the buffer, so the next write rewrites that block with its
//! earlier bytes unchanged in front of the new ones (ADR 0006). Bytes past the
//! data in the last block are written as zeros, which fail a batch's magic.
//!
//! The buffer is allocated once and handed to the file and back for each
//! write, so staging never allocates.

/// Staged bytes and where they go.
#[derive(Debug)]
pub(crate) struct Stage {
    /// Bytes from `file_pos` on; `None` while the buffer is with the file.
    buf: Option<Vec<u8>>,
    /// File position of the first byte of `buf`, a multiple of `block`.
    file_pos: u64,
    block: usize,
    capacity: usize,
    /// Bytes of `buf` that are already in the file as they are now.
    written: usize,
}

/// A buffer handed to the file: write all of `buf` at `pos`; `data_len` of
/// its bytes are data and the rest is zero padding up to a block boundary.
#[derive(Debug)]
pub(crate) struct Write {
    pub(crate) buf: Vec<u8>,
    pub(crate) pos: u64,
    pub(crate) data_len: usize,
}

impl Stage {
    /// An empty stage whose first byte goes to `file_pos`.
    pub(crate) fn new(capacity: usize, block: usize, file_pos: u64) -> Self {
        assert!(
            block.is_power_of_two() && capacity >= block && capacity.is_multiple_of(block),
            "the stage holds whole blocks: capacity {capacity}, block {block}"
        );
        assert_eq!(file_pos % block as u64, 0, "the stage starts on a block");
        Self {
            buf: Some(Vec::with_capacity(capacity)),
            file_pos,
            block,
            capacity,
            written: 0,
        }
    }

    /// A stage that resumes appending after data already in the file, whose
    /// last partial block, `tail`, ends at `end`. The next write rewrites that
    /// block with `tail` unchanged in front of the new bytes.
    pub(crate) fn resume(capacity: usize, block: usize, end: u64, tail: &[u8]) -> Self {
        let file_pos = end - end % block as u64;
        assert_eq!(
            end - file_pos,
            tail.len() as u64,
            "the tail is the data of the last partial block"
        );
        let mut stage = Self::new(capacity, block, file_pos);
        stage.push(tail);
        stage.written = tail.len();
        stage
    }

    /// Drops everything staged or written from `end` on and resumes after
    /// data in the file that ends at `end`, as [`resume`](Self::resume)
    /// does: `tail` is the data of its last partial block. `returned` is the
    /// buffer back from a failed write, or `None` when the stage still holds
    /// it. The buffer is reused.
    pub(crate) fn rewind(&mut self, returned: Option<Vec<u8>>, end: u64, tail: &[u8]) {
        let mut buf = match returned {
            Some(buf) => {
                assert!(self.buf.is_none(), "a returned buffer was taken");
                buf
            }
            None => self
                .buf
                .take()
                .unwrap_or_else(|| unreachable!("the stage holds a buffer it did not hand out")),
        };
        let file_pos = end - end % self.block as u64;
        assert_eq!(
            end - file_pos,
            tail.len() as u64,
            "the tail is the data of the last partial block"
        );
        buf.clear();
        buf.extend_from_slice(tail);
        self.file_pos = file_pos;
        self.written = tail.len();
        self.buf = Some(buf);
    }

    fn buf(&self) -> &Vec<u8> {
        self.buf.as_ref().unwrap_or_else(|| {
            unreachable!("the buffer is only away during a write, which borrows the stage")
        })
    }

    /// File position just past the staged data.
    pub(crate) fn end(&self) -> u64 {
        self.file_pos + self.buf().len() as u64
    }

    /// Whether staged bytes are not yet in the file.
    pub(crate) fn is_dirty(&self) -> bool {
        self.buf().len() > self.written
    }

    /// Whether the buffer has no room left.
    pub(crate) fn is_full(&self) -> bool {
        self.buf().len() == self.capacity
    }

    /// Copies as much of `bytes` as fits and returns how many bytes it took.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> usize {
        let capacity = self.capacity;
        let buf = self
            .buf
            .as_mut()
            .unwrap_or_else(|| unreachable!("the buffer is only away during a write"));
        let n = bytes.len().min(capacity - buf.len());
        buf.extend_from_slice(&bytes[..n]);
        assert!(
            buf.len() <= capacity,
            "the stage never grows past its capacity"
        );
        n
    }

    /// File position just past the zero padding of the next write.
    pub(crate) fn padded_end(&self) -> u64 {
        self.file_pos + self.buf().len().next_multiple_of(self.block) as u64
    }

    /// Hands out the buffer, padded with zeros to whole blocks, for writing.
    pub(crate) fn take(&mut self) -> Write {
        let mut buf = self
            .buf
            .take()
            .unwrap_or_else(|| unreachable!("one write at a time"));
        let data_len = buf.len();
        buf.resize(data_len.next_multiple_of(self.block), 0);
        assert!(
            buf.len() <= self.capacity && buf.len().is_multiple_of(self.block),
            "a write covers whole blocks inside the buffer"
        );
        Write {
            buf,
            pos: self.file_pos,
            data_len,
        }
    }

    /// Takes the buffer back after its write succeeded and keeps the last
    /// partial block, which the next write rewrites.
    pub(crate) fn restore(&mut self, mut write: Write) {
        assert!(self.buf.is_none(), "restore follows take");
        assert_eq!(
            write.pos, self.file_pos,
            "the buffer comes back from its write"
        );
        let keep_from = write.data_len / self.block * self.block;
        write.buf.copy_within(keep_from..write.data_len, 0);
        write.buf.truncate(write.data_len - keep_from);
        self.file_pos += keep_from as u64;
        self.written = write.buf.len();
        assert!(
            self.written < self.block && self.file_pos.is_multiple_of(self.block as u64),
            "only a partial block stays behind, starting on a block"
        );
        self.buf = Some(write.buf);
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
        assert_eq!(write.buf, b"abcdefghijk\0\0\0\0\0");
        stage.restore(write);
        assert!(!stage.is_dirty());
        assert_eq!(stage.end(), 19);

        // The tail block is written again with its bytes unchanged in front.
        assert_eq!(stage.push(b"lmnopq"), 6);
        let write = stage.take();
        assert_eq!(write.pos, 16);
        assert_eq!(write.buf, b"ijklmnopq\0\0\0\0\0\0\0");
        stage.restore(write);
        assert_eq!((stage.end(), stage.padded_end()), (25, 32));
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
        assert_eq!(write.buf, b"ijklm\0\0\0");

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
        assert_eq!(write.buf, b"abcde\0\0\0");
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
        assert_eq!(write.buf, b"01234567");
        stage.restore(write);
        assert!(!stage.is_full() && !stage.is_dirty());
        assert_eq!((stage.end(), stage.padded_end()), (8, 8));
    }
}
