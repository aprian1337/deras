// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Buffers for direct reads, which bypass the kernel's page cache.
//!
//! A direct read (`O_DIRECT` on Linux) moves data between the device and the
//! caller's memory with no copy in between, so the kernel requires the file
//! position, the length, and the memory address to be aligned. [`DirectBuf`]
//! keeps an aligned window inside an ordinary allocation, so no `unsafe` code
//! is needed to get one.

/// The alignment of every direct read: position, length, and memory address.
///
/// Devices report a logical block size of 512 or 4096 bytes, and their memory
/// alignment is never larger than that, so 4096 satisfies all of them. A file
/// system that needs more is read without direct I/O (see
/// [`Fs::open_direct`](crate::Fs::open_direct)).
pub const DIRECT_ALIGN: usize = 4096;

/// A buffer whose readable window starts at a [`DIRECT_ALIGN`]ed address, for
/// [`File::read_direct`](crate::File::read_direct).
///
/// The window holds [`capacity`](Self::capacity) bytes, a multiple of
/// [`DIRECT_ALIGN`]; a read fills it from its start. The buffer allocates once,
/// when it is made, and never again.
///
/// ```
/// use deras_io::{DIRECT_ALIGN, DirectBuf};
///
/// let buf = DirectBuf::new(10_000);
/// assert_eq!(buf.capacity(), 3 * DIRECT_ALIGN);
/// assert_eq!(buf.filled(), &[] as &[u8]);
/// ```
#[derive(Debug)]
pub struct DirectBuf {
    /// `pad` bytes of padding, then the filled part of the window. The
    /// allocation holds `pad + capacity` bytes at least and is never grown,
    /// so the window never moves.
    bytes: Vec<u8>,
    pad: usize,
    capacity: usize,
}

impl DirectBuf {
    /// A buffer whose window holds at least `capacity` bytes, rounded up to
    /// a multiple of [`DIRECT_ALIGN`].
    ///
    /// # Panics
    ///
    /// If that much memory cannot be allocated, as [`Vec::with_capacity`].
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.div_ceil(DIRECT_ALIGN).saturating_mul(DIRECT_ALIGN);
        let mut bytes: Vec<u8> = Vec::with_capacity(capacity.saturating_add(DIRECT_ALIGN));
        let pad = bytes.as_ptr().addr().wrapping_neg() % DIRECT_ALIGN;
        // The padding is initialized so the vector's length can cover it.
        bytes.resize(pad, 0);
        let buf = Self {
            bytes,
            pad,
            capacity,
        };
        assert!(buf.is_aligned(), "the window starts at an aligned address");
        buf
    }

    /// Bytes the window holds.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// The bytes the last read put in the window.
    #[must_use]
    pub fn filled(&self) -> &[u8] {
        &self.bytes[self.pad..]
    }

    /// Empties the window.
    pub fn clear(&mut self) {
        self.bytes.truncate(self.pad);
    }

    /// Whether the window still starts at an aligned address; it always does.
    fn is_aligned(&self) -> bool {
        self.bytes
            .as_ptr()
            .addr()
            .wrapping_add(self.pad)
            .is_multiple_of(DIRECT_ALIGN)
            && self.bytes.capacity() >= self.pad + self.capacity
    }

    /// The padding and the window, as a vector and the range of the window,
    /// for a driver to read into; the window must be empty.
    #[cfg(any(test, feature = "compio"))]
    pub(crate) fn into_parts(self) -> (Vec<u8>, usize, usize) {
        assert_eq!(
            self.bytes.len(),
            self.pad,
            "a read starts with an empty window"
        );
        (self.bytes, self.pad, self.capacity)
    }

    /// The buffer again, after a driver read into the window.
    ///
    /// # Panics
    ///
    /// If the driver moved the allocation or filled past the window.
    #[cfg(any(test, feature = "compio"))]
    pub(crate) fn from_parts(bytes: Vec<u8>, pad: usize, capacity: usize) -> Self {
        let buf = Self {
            bytes,
            pad,
            capacity,
        };
        assert!(buf.is_aligned(), "a read never moves the buffer");
        assert!(
            buf.bytes.len() <= pad + capacity,
            "a read stays inside the window"
        );
        buf
    }

    /// Appends `bytes` to the window, for drivers that copy instead of
    /// reading into it.
    pub(crate) fn extend(&mut self, bytes: &[u8]) {
        assert!(
            self.filled().len() + bytes.len() <= self.capacity,
            "a read stays inside the window"
        );
        self.bytes.extend_from_slice(bytes);
    }
}

/// Whether a direct read of `len` bytes at `pos` is aligned.
pub(crate) const fn is_aligned(pos: u64, len: usize) -> bool {
    pos.is_multiple_of(DIRECT_ALIGN as u64) && len.is_multiple_of(DIRECT_ALIGN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_are_aligned_and_rounded_up() {
        for capacity in [0, 1, 4095, 4096, 4097, 65_536] {
            let buf = DirectBuf::new(capacity);
            assert!(buf.is_aligned());
            assert_eq!(buf.capacity(), capacity.next_multiple_of(DIRECT_ALIGN));
            assert_eq!(buf.filled(), &[] as &[u8]);
        }
    }

    #[test]
    fn a_shifted_or_overlong_window_is_not_aligned() {
        let (bytes, pad, capacity) = DirectBuf::new(DIRECT_ALIGN).into_parts();
        // One byte on, the window starts off the alignment, though the
        // allocation still has room for it.
        let shifted = DirectBuf {
            bytes,
            pad: pad + 1,
            capacity,
        };
        assert!(!shifted.is_aligned());
        // In place, but longer than the allocation.
        let overlong = DirectBuf {
            bytes: shifted.bytes,
            pad,
            capacity: capacity + 2 * DIRECT_ALIGN,
        };
        assert!(!overlong.is_aligned());
        let fine = DirectBuf {
            bytes: overlong.bytes,
            pad,
            capacity,
        };
        assert!(fine.is_aligned());
    }

    #[test]
    fn filling_and_clearing_keep_the_window_in_place() {
        let mut buf = DirectBuf::new(8192);
        let start = buf.filled().as_ptr().addr();
        buf.extend(&[7; 5000]);
        assert_eq!(buf.filled(), &[7; 5000][..]);
        assert_eq!(buf.filled().as_ptr().addr(), start);
        buf.clear();
        assert_eq!(buf.filled(), &[] as &[u8]);
        let (bytes, pad, capacity) = buf.into_parts();
        let mut buf = DirectBuf::from_parts(bytes, pad, capacity);
        buf.extend(&[1; 8192]);
        assert_eq!(buf.filled().len(), 8192);
        assert_eq!(buf.filled().as_ptr().addr(), start);
    }

    #[test]
    #[should_panic(expected = "a read stays inside the window")]
    fn a_window_does_not_overflow() {
        let mut buf = DirectBuf::new(4096);
        buf.extend(&[0; 4097]);
    }

    #[test]
    fn alignment_needs_both_position_and_length() {
        assert!(is_aligned(0, 0));
        assert!(is_aligned(8192, 4096));
        assert!(!is_aligned(512, 4096));
        assert!(!is_aligned(4096, 512));
    }
}
