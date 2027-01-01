// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Whole reads and writes on top of the positional file traits.

use std::{io, mem};

use deras_io::{DirectBuf, File};

/// Appends `len` bytes read at `pos` to `buf`.
///
/// A read fills all the spare capacity of the buffer it is given, so a
/// buffer with more room than `len` would read bytes nobody asked for. Such
/// a buffer is not read into directly: the bytes are read into one of exactly
/// `len`, which replaces `buf` when it is empty and is appended otherwise.
/// The file must hold the bytes asked for.
pub(crate) async fn read_exact_at<F: File>(
    file: &F,
    buf: &mut Vec<u8>,
    pos: u64,
    len: usize,
) -> io::Result<()> {
    buf.reserve_exact(len);
    if buf.capacity() - buf.len() == len {
        return read_into(file, buf, pos, len).await;
    }
    let mut exact = Vec::with_capacity(len);
    read_into(file, &mut exact, pos, len).await?;
    if buf.is_empty() {
        *buf = exact;
    } else {
        buf.extend_from_slice(&exact);
    }
    Ok(())
}

/// Appends `len` bytes read at `pos` to `buf`, whose spare capacity is
/// exactly `len`.
async fn read_into<F: File>(file: &F, buf: &mut Vec<u8>, pos: u64, len: usize) -> io::Result<()> {
    let start = buf.len();
    let target = start + len;
    assert_eq!(
        buf.capacity(),
        target,
        "a read fills exactly what was asked"
    );
    let mut owned = mem::take(buf);
    // Every pass reads at least one byte or stops, so this ends.
    while owned.len() < target {
        let at = pos + (owned.len() - start) as u64;
        let (result, back) = file.read_at(owned, at).await;
        owned = back;
        match result {
            Ok(0) => {
                owned.truncate(start);
                *buf = owned;
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            Ok(_) => {}
            Err(e) => {
                owned.truncate(start);
                *buf = owned;
                return Err(e);
            }
        }
    }
    *buf = owned;
    Ok(())
}

/// Writes all of `buf` at `pos`, retrying short writes from the last whole
/// `block` written so every write stays aligned.
///
/// The first attempt writes `buf` as it is; only a short write, which is
/// rare on regular files, splits it. `buf` comes back unchanged.
pub(crate) async fn write_all_at<F: File>(
    file: &F,
    buf: Vec<u8>,
    pos: u64,
    block: usize,
) -> (io::Result<()>, Vec<u8>) {
    let total = buf.len();
    let write = async |mut buf: Vec<u8>, from: usize| {
        if from == 0 {
            return file.write_at(buf, pos).await;
        }
        let rest = buf.split_off(from);
        let (result, rest) = file.write_at(rest, pos + from as u64).await;
        buf.extend_from_slice(&rest);
        (result, buf)
    };
    write_all(buf, total, block, write).await
}

/// Writes the window of `buf` at `pos` like [`write_all_at`], straight to
/// the device if the file was opened for direct I/O.
pub(crate) async fn write_window_at<F: File>(
    file: &F,
    buf: DirectBuf,
    pos: u64,
    block: usize,
) -> (io::Result<()>, DirectBuf) {
    let total = buf.filled().len();
    let write = async |buf, from: usize| file.write_direct(buf, from, pos + from as u64).await;
    write_all(buf, total, block, write).await
}

/// Calls `write` with `buf` and where to go on in it until all of its
/// `total` bytes are written.
async fn write_all<B>(
    buf: B,
    total: usize,
    block: usize,
    write: impl AsyncFn(B, usize) -> (io::Result<usize>, B),
) -> (io::Result<()>, B) {
    let (result, mut buf) = write(buf, 0).await;
    let mut done = match result {
        Ok(n) if n >= total => return (Ok(()), buf),
        Ok(n) => n / block * block,
        Err(e) => return (Err(e), buf),
    };
    // A write that ends short of a whole block makes no aligned progress;
    // allow a few, then give up rather than spin. A regular file takes fewer
    // bytes than asked only when its disk, quota or size limit runs out, and
    // the retry rewrites the bytes that did fit, so the file system never
    // gets to say so: the stall itself reports the disk as full, which the
    // log treats as such (issue #81) rather than as a broken disk.
    let mut stalls = 0;
    loop {
        let (result, back) = write(buf, done).await;
        buf = back;
        let n = match result {
            Ok(n) => n,
            Err(e) => return (Err(e), buf),
        };
        if n >= total - done {
            return (Ok(()), buf);
        }
        // Short of the end, so short of `total` by at least a byte.
        let progress = n / block * block;
        if progress == 0 {
            stalls += 1;
            if stalls == 3 {
                let full = io::Error::new(
                    io::ErrorKind::StorageFull,
                    "the file took no more whole blocks: no space left",
                );
                return (Err(full), buf);
            }
        }
        done += progress;
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::path::Path;

    use deras_io::mem::{MemFs, block_on};
    use deras_io::{BufResult, Fs, OpenMode};

    use super::*;

    /// A file whose writes follow a script: each takes at most so many
    /// bytes, or fails. It records where each write started and how long it was.
    #[derive(Default)]
    struct Scripted {
        steps: RefCell<VecDeque<Result<usize, io::ErrorKind>>>,
        writes: RefCell<Vec<(u64, usize)>>,
        data: RefCell<Vec<u8>>,
    }

    impl Scripted {
        fn new(steps: impl IntoIterator<Item = Result<usize, io::ErrorKind>>) -> Self {
            Self {
                steps: RefCell::new(steps.into_iter().collect()),
                ..Self::default()
            }
        }
    }

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "the trait's methods are async"
    )]
    impl File for Scripted {
        async fn read_at(&self, buf: Vec<u8>, _pos: u64) -> BufResult<usize> {
            (Ok(0), buf)
        }

        async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
            self.writes.borrow_mut().push((pos, buf.len()));
            let step = self
                .steps
                .borrow_mut()
                .pop_front()
                .unwrap_or(Ok(usize::MAX));
            let n = match step {
                Ok(max) => max.min(buf.len()),
                Err(kind) => return (Err(kind.into()), buf),
            };
            let start = usize::try_from(pos).unwrap();
            let mut data = self.data.borrow_mut();
            if data.len() < start + n {
                data.resize(start + n, 0);
            }
            data[start..start + n].copy_from_slice(&buf[..n]);
            (Ok(n), buf)
        }

        async fn sync_data(&self) -> io::Result<()> {
            Ok(())
        }

        async fn size(&self) -> io::Result<u64> {
            Ok(self.data.borrow().len() as u64)
        }

        async fn set_len(&self, _len: u64) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_whole_write_is_one_call() {
        let file = Scripted::default();
        // Nine bytes in blocks of four: a whole write ends there, even off a
        // block boundary.
        let (result, buf) = block_on(write_all_at(&file, b"abcdefghi".to_vec(), 8, 4));
        result.unwrap();
        assert_eq!(buf, b"abcdefghi");
        assert_eq!(*file.writes.borrow(), [(8, 9)]);
    }

    #[test]
    fn short_writes_resume_on_a_block_boundary() {
        // 6 of 12 bytes land: the retry starts after the one whole block,
        // rewriting the two bytes of the partial block.
        let file = Scripted::new([Ok(6), Ok(5)]);
        let (result, buf) = block_on(write_all_at(&file, b"abcdefghijkl".to_vec(), 4, 4));
        result.unwrap();
        assert_eq!(
            buf, b"abcdefghijkl",
            "the buffer comes back whole and in order"
        );
        assert_eq!(*file.writes.borrow(), [(4, 12), (8, 8), (12, 4)]);
        assert_eq!(&file.data.borrow()[4..], b"abcdefghijkl");
    }

    #[test]
    fn writes_that_never_cover_a_block_give_up_as_a_full_disk() {
        let file = Scripted::new([Ok(3), Ok(3), Ok(3), Ok(3), Ok(3)]);
        let (result, buf) = block_on(write_all_at(&file, b"abcdefgh".to_vec(), 0, 4));
        let error = result.unwrap_err();
        assert!(deras_io::is_no_space(&error), "{error}");
        assert_eq!(buf, b"abcdefgh");
        // The first attempt and three retries that each made no aligned progress.
        assert_eq!(file.writes.borrow().len(), 4);
    }

    #[test]
    fn a_short_write_that_covers_the_rest_finishes() {
        // The retry writes 5 bytes, which is everything left: no block needed.
        let file = Scripted::new([Ok(4)]);
        let (result, _) = block_on(write_all_at(&file, b"abcdefghi".to_vec(), 0, 4));
        result.unwrap();
        assert_eq!(*file.writes.borrow(), [(0, 9), (4, 5)]);
    }

    #[test]
    fn write_errors_come_back_with_the_buffer() {
        let file = Scripted::new([Err(io::ErrorKind::StorageFull)]);
        let (result, buf) = block_on(write_all_at(&file, b"abcd".to_vec(), 0, 4));
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::StorageFull);
        assert_eq!(buf, b"abcd");

        let file = Scripted::new([Ok(4), Err(io::ErrorKind::StorageFull)]);
        let (result, buf) = block_on(write_all_at(&file, b"abcdefgh".to_vec(), 0, 4));
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::StorageFull);
        assert_eq!(
            buf, b"abcdefgh",
            "a failed retry still returns the whole buffer"
        );
    }

    /// A file of `len` bytes that records the room each read was given,
    /// and the buffer it was given it in.
    struct Spare {
        len: u64,
        offered: RefCell<Vec<usize>>,
        buffers: RefCell<Vec<*const u8>>,
    }

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "the trait's methods are async"
    )]
    impl File for Spare {
        async fn read_at(&self, mut buf: Vec<u8>, pos: u64) -> BufResult<usize> {
            let room = buf.capacity() - buf.len();
            self.offered.borrow_mut().push(room);
            self.buffers.borrow_mut().push(buf.as_ptr());
            let n = room.min(usize::try_from(self.len.saturating_sub(pos)).unwrap());
            let pos = usize::try_from(pos).unwrap();
            buf.extend((0..n).map(|i| u8::try_from((pos + i) % 251).unwrap()));
            (Ok(n), buf)
        }

        async fn write_at(&self, buf: Vec<u8>, _pos: u64) -> BufResult<usize> {
            (Ok(0), buf)
        }

        async fn sync_data(&self) -> io::Result<()> {
            Ok(())
        }

        async fn size(&self) -> io::Result<u64> {
            Ok(self.len)
        }

        async fn set_len(&self, _len: u64) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn reads_ask_for_exactly_what_is_wanted() {
        let file = Spare {
            len: 1 << 20,
            offered: RefCell::default(),
            buffers: RefCell::default(),
        };
        let expected = |pos: usize, len: usize| -> Vec<u8> {
            (pos..pos + len)
                .map(|i| u8::try_from(i % 251).unwrap())
                .collect()
        };
        block_on(async {
            // A buffer with far more room than wanted, empty: replaced.
            let mut buf = Vec::with_capacity(1 << 16);
            read_exact_at(&file, &mut buf, 10, 100).await.unwrap();
            assert_eq!(buf, expected(10, 100));
            assert_eq!(buf.capacity(), 100);
            // Not empty: appended to, its bytes kept.
            let mut buf = Vec::with_capacity(1 << 16);
            buf.push(7);
            read_exact_at(&file, &mut buf, 10, 100).await.unwrap();
            assert_eq!(buf[0], 7);
            assert_eq!(buf[1..], expected(10, 100));
            // Room for exactly what is wanted: read in place.
            let mut buf = Vec::with_capacity(3);
            buf.push(7);
            let allocation = buf.as_ptr();
            read_exact_at(&file, &mut buf, 0, 2).await.unwrap();
            assert_eq!(buf, [7, 0, 1]);
            assert_eq!(
                file.buffers.borrow().last(),
                Some(&allocation),
                "read in place"
            );
            let mut buf = Vec::with_capacity(2);
            let allocation = buf.as_ptr();
            read_exact_at(&file, &mut buf, 3, 2).await.unwrap();
            assert_eq!(buf, [3, 4]);
            assert_eq!(
                file.buffers.borrow().last(),
                Some(&allocation),
                "read in place"
            );
        });
        assert_eq!(*file.offered.borrow(), [100, 100, 2, 2]);
    }

    #[test]
    fn reads_past_the_end_fail_and_keep_the_buffer() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("f"), OpenMode::Create).await.unwrap();
            file.write_at(b"abc".to_vec(), 0).await.0.unwrap();
            let mut buf = b">".to_vec();
            let err = read_exact_at(&file, &mut buf, 0, 8).await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
            assert_eq!(buf, b">", "a failed read leaves the buffer as it was");

            fs.faults().short_next_read(1);
            read_exact_at(&file, &mut buf, 1, 2).await.unwrap();
            assert_eq!(buf, b">bc");

            // Spare capacity may take more than asked; the excess is cut off.
            let mut big = Vec::with_capacity(64);
            read_exact_at(&file, &mut big, 0, 1).await.unwrap();
            assert_eq!(big, b"a");
        });
    }
}
