// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::io;
use std::path::Path;

use crate::direct::{self, DirectBuf};

/// The result of an operation that takes ownership of a buffer and returns it.
///
/// Completion-based I/O (`io_uring`) needs the buffer to stay alive until the
/// kernel is done with it, so I/O methods take buffers by value and hand them
/// back with the result, even on error.
pub type BufResult<T> = (io::Result<T>, Vec<u8>);

/// How [`Fs::open`] treats an existing or missing file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    /// Open an existing file; fail with [`io::ErrorKind::NotFound`] if it is missing.
    Existing,
    /// Open the file, creating it empty if it is missing.
    Create,
    /// Create the file; fail with [`io::ErrorKind::AlreadyExists`] if it exists.
    CreateNew,
}

/// A file system, as seen by one shard.
///
/// Futures are not `Send`: each shard runs its own single-threaded executor
/// (ADR 0003), and file handles never cross threads.
#[expect(
    async_fn_in_trait,
    reason = "shard executors are single-threaded; futures are never sent"
)]
pub trait Fs {
    /// An open file, which borrows nothing, so an operation on it can go on beside its owner.
    type File: File + 'static;

    /// Opens `path` for reading and writing.
    ///
    /// The directory that holds `path` must exist. A file created here is
    /// durable only after [`File::sync_data`] for its contents and
    /// [`Fs::sync_dir`] on its directory for its name.
    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File>;

    /// Removes the file at `path`. The removal is durable only after
    /// [`Fs::sync_dir`] on its directory.
    async fn remove(&self, path: &Path) -> io::Result<()>;

    /// Returns the names of the files in the directory `dir`, sorted.
    ///
    /// Only regular files are listed, by name without the directory. A
    /// partition finds its segments this way when it opens.
    async fn list(&self, dir: &Path) -> io::Result<Vec<OsString>>;

    /// Opens the existing file at `path` for direct I/O that bypasses the
    /// kernel's page cache where the platform and the file system allow it,
    /// and for ordinary I/O elsewhere; [`File::is_direct`] says which. Either
    /// way [`File::read_direct`] and [`File::write_direct`] work on it.
    ///
    /// Data written through another handle and not synced yet is still read
    /// correctly: the kernel writes it back before a direct read of it. And
    /// what is written directly is what other handles read: the kernel drops
    /// what its page cache holds of it.
    ///
    /// The default opens the file as [`open`](Self::open) does, for drivers
    /// without direct I/O.
    async fn open_direct(&self, path: &Path) -> io::Result<Self::File> {
        self.open(path, OpenMode::Existing).await
    }

    /// Returns the names of the directories in the directory `dir`, sorted,
    /// by name without the directory.
    async fn list_dirs(&self, dir: &Path) -> io::Result<Vec<OsString>>;

    /// Creates the directory `path`, whose parent must exist.
    ///
    /// Fails with [`io::ErrorKind::AlreadyExists`] if something exists at
    /// `path`. The new directory is durable only after [`Fs::sync_dir`] on
    /// its parent.
    async fn create_dir(&self, path: &Path) -> io::Result<()>;

    /// Removes the empty directory `path`. The removal is durable only after
    /// [`Fs::sync_dir`] on its parent.
    async fn remove_dir(&self, path: &Path) -> io::Result<()>;

    /// Moves the file or directory `from` to `to`, replacing a file at `to`.
    ///
    /// Both must be on this file system, and the parent of `to` must exist.
    /// The move is atomic: a crash leaves the entry under one of its two
    /// names, never both and never neither. It is durable only after
    /// [`Fs::sync_dir`] on both parents.
    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Makes the names in the directory `dir` durable: files and directories
    /// created, removed, or renamed in it since the last sync survive a
    /// crash from now on (ADR 0006).
    async fn sync_dir(&self, dir: &Path) -> io::Result<()>;

    /// Returns the size and free space of the file system that holds `path`,
    /// as an unprivileged process sees them: space reserved for the
    /// administrator does not count as free.
    ///
    /// A node reads this to stop writes before the disk is full (PLAN 5.18
    /// item 5). It is a snapshot: other writers change it at any time, so a
    /// write can still fail with [`io::ErrorKind::StorageFull`] (see
    /// [`is_no_space`]).
    async fn space(&self, path: &Path) -> io::Result<Space>;
}

/// The size and free space of a file system, from [`Fs::space`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    total_bytes: u64,
    available_bytes: u64,
}

impl Space {
    /// A file system of `total_bytes`, of which `available_bytes` are free.
    /// Free space past the total is counted as the total.
    #[must_use]
    pub const fn new(total_bytes: u64, available_bytes: u64) -> Self {
        let available_bytes = if available_bytes > total_bytes {
            total_bytes
        } else {
            available_bytes
        };
        Self {
            total_bytes,
            available_bytes,
        }
    }

    /// The size of the file system in bytes.
    #[must_use]
    pub const fn total_bytes(self) -> u64 {
        self.total_bytes
    }

    /// The bytes an unprivileged process can still write.
    #[must_use]
    pub const fn available_bytes(self) -> u64 {
        self.available_bytes
    }
}

/// Whether `error` says the file system has no room for a write: no space
/// left on the device (`ENOSPC`) or a disk quota exceeded (`EDQUOT`).
///
/// Such a write failed for lack of room, not because the device is broken,
/// so a caller can undo it and try again once space is freed (PLAN 5.18 item
/// 5). A failed sync is never one of these to retry, whatever its error.
#[must_use]
pub fn is_no_space(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}

/// An open file with positional reads and writes.
#[expect(
    async_fn_in_trait,
    reason = "shard executors are single-threaded; futures are never sent"
)]
pub trait File {
    /// Reads from `pos` into the spare capacity of `buf`, after its current length.
    ///
    /// Returns the number of bytes read, which the buffer's length has grown by.
    /// A short read is allowed; 0 means `pos` is at or past the end of the file
    /// or `buf` has no spare capacity.
    async fn read_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize>;

    /// Writes the bytes of `buf` at `pos`, extending the file if needed.
    ///
    /// Returns the number of bytes written, which may be fewer than `buf.len()`.
    /// Writing past the end fills the gap with zeros. Data is durable only after
    /// [`File::sync_data`] returns.
    async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize>;

    /// Makes all written data durable.
    async fn sync_data(&self) -> io::Result<()>;

    /// Returns the size of the file in bytes.
    async fn size(&self) -> io::Result<u64>;

    /// Truncates or extends the file to `len` bytes; extension fills with zeros.
    async fn set_len(&self, len: u64) -> io::Result<()>;

    /// Empties the window of `buf` and reads up to `len` bytes at `pos` into
    /// it, straight from the device when the file was opened for direct reads
    /// ([`Fs::open_direct`]).
    ///
    /// `pos` and `len` must be multiples of [`DIRECT_ALIGN`](crate::DIRECT_ALIGN),
    /// and `len` at most the buffer's capacity; otherwise the read fails with
    /// [`io::ErrorKind::InvalidInput`] and reads nothing. Returns the number of
    /// bytes read, which may be fewer than `len`, as at the end of the file;
    /// a short count need not be aligned.
    ///
    /// The default reads with [`read_at`](Self::read_at) into a temporary
    /// buffer and copies, for files without direct I/O.
    async fn read_direct(
        &self,
        mut buf: DirectBuf,
        pos: u64,
        len: usize,
    ) -> (io::Result<usize>, DirectBuf) {
        buf.clear();
        if !direct::is_aligned(pos, len) || len > buf.capacity() {
            return (Err(io::ErrorKind::InvalidInput.into()), buf);
        }
        let mut done = 0;
        let mut scratch = Vec::with_capacity(len);
        // Every pass reads at least one byte or stops, so this ends.
        while done < len {
            let (result, back) = self.read_at(scratch, pos + done as u64).await;
            scratch = back;
            match result {
                Ok(0) => break,
                Ok(n) => done += n,
                Err(e) => return (Err(e), buf),
            }
        }
        buf.push(&scratch);
        (Ok(done), buf)
    }

    /// Writes the bytes that the window of `buf` holds from index `from` on
    /// at `pos`, straight to the device when the file was opened for direct
    /// I/O ([`Fs::open_direct`]).
    ///
    /// In such a file `pos`, `from` and the number of bytes must be multiples
    /// of [`DIRECT_ALIGN`](crate::DIRECT_ALIGN); otherwise the write fails
    /// with [`io::ErrorKind::InvalidInput`] and writes nothing. Returns the
    /// number of bytes written, which may be fewer than asked. As after
    /// [`write_at`](Self::write_at), data is durable only once
    /// [`sync_data`](Self::sync_data) returns: a direct write can still be in
    /// the cache of the device.
    ///
    /// The default copies the bytes and writes them with
    /// [`write_at`](Self::write_at), for files without direct I/O.
    async fn write_direct(
        &self,
        buf: DirectBuf,
        from: usize,
        pos: u64,
    ) -> (io::Result<usize>, DirectBuf) {
        let (result, _) = self.write_at(buf.filled()[from..].to_vec(), pos).await;
        (result, buf)
    }

    /// Whether I/O bypasses the kernel's page cache: the file was opened with
    /// [`Fs::open_direct`] where direct I/O is available.
    fn is_direct(&self) -> bool {
        false
    }
}

/// Writes all of `buf` at `pos`, retrying short writes.
///
/// # Errors
///
/// Returns the first error, or [`io::ErrorKind::WriteZero`] if a write makes no progress.
pub async fn write_all_at<F: File>(file: &F, mut buf: Vec<u8>, mut pos: u64) -> BufResult<()> {
    let total = buf.len();
    let mut done = 0;
    while done < total {
        let rest = buf.split_off(done);
        let (result, rest) = file.write_at(rest, pos).await;
        buf.extend_from_slice(&rest);
        match result {
            Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
            Ok(n) => {
                done += n;
                pos += n as u64;
            }
            Err(e) => return (Err(e), buf),
        }
    }
    (Ok(()), buf)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::mem::{MemFile, MemFs, block_on};
    use crate::{DIRECT_ALIGN, Fs, OpenMode};

    /// A file with the default direct reads, over an in-memory file.
    struct Plain(MemFile);

    impl File for Plain {
        async fn read_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
            self.0.read_at(buf, pos).await
        }

        async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
            self.0.write_at(buf, pos).await
        }

        async fn sync_data(&self) -> io::Result<()> {
            self.0.sync_data().await
        }

        async fn size(&self) -> io::Result<u64> {
            self.0.size().await
        }

        async fn set_len(&self, len: u64) -> io::Result<()> {
            self.0.set_len(len).await
        }
    }

    #[test]
    fn the_default_direct_read_reads_on_after_a_short_read() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            let data: Vec<u8> = (0..4 * DIRECT_ALIGN)
                .map(|i| u8::try_from(i % 251).unwrap())
                .collect();
            write_all_at(&file, data.clone(), 0).await.0.unwrap();
            let file = Plain(file);
            assert!(!file.is_direct());

            fs.faults().short_next_read(100);
            let before = fs.stats().reads;
            let pos = DIRECT_ALIGN as u64;
            let (n, buf) = file
                .read_direct(DirectBuf::new(2 * DIRECT_ALIGN), pos, 2 * DIRECT_ALIGN)
                .await;
            assert_eq!(n.unwrap(), 2 * DIRECT_ALIGN, "a whole window, in two reads");
            assert_eq!(buf.filled(), &data[DIRECT_ALIGN..3 * DIRECT_ALIGN]);
            assert_eq!(
                fs.stats().reads - before,
                2,
                "no read once the window is full"
            );

            let (n, buf) = file
                .read_direct(buf, 3 * DIRECT_ALIGN as u64, 2 * DIRECT_ALIGN)
                .await;
            assert_eq!(n.unwrap(), DIRECT_ALIGN, "the end of the file stops a read");
            assert_eq!(buf.filled(), &data[3 * DIRECT_ALIGN..]);

            for (pos, len, what) in [
                (1, DIRECT_ALIGN, "a position off the block size"),
                (0, DIRECT_ALIGN + 1, "a length off the block size"),
                (0, 3 * DIRECT_ALIGN, "a length over the capacity"),
            ] {
                let (n, back) = file
                    .read_direct(DirectBuf::new(2 * DIRECT_ALIGN), pos, len)
                    .await;
                assert_eq!(n.unwrap_err().kind(), io::ErrorKind::InvalidInput, "{what}");
                assert_eq!(back.filled(), &[] as &[u8], "{what} reads nothing");
            }
        });
    }

    #[test]
    fn free_space_never_passes_the_total() {
        let space = Space::new(100, 40);
        assert_eq!((space.total_bytes(), space.available_bytes()), (100, 40));
        let space = Space::new(100, 101);
        assert_eq!((space.total_bytes(), space.available_bytes()), (100, 100));
        assert_eq!(Space::new(0, 0).available_bytes(), 0);
    }

    #[test]
    fn no_space_means_a_full_device_or_quota_only() {
        assert!(is_no_space(&io::ErrorKind::StorageFull.into()));
        assert!(is_no_space(&io::ErrorKind::QuotaExceeded.into()));
        for kind in [
            io::ErrorKind::WriteZero,
            io::ErrorKind::FileTooLarge,
            io::ErrorKind::Other,
            io::ErrorKind::PermissionDenied,
        ] {
            assert!(!is_no_space(&kind.into()), "{kind:?}");
        }
        #[cfg(target_os = "linux")]
        {
            // ENOSPC and EDQUOT, as the kernel reports them.
            assert!(is_no_space(&io::Error::from_raw_os_error(28)));
            assert!(is_no_space(&io::Error::from_raw_os_error(122)));
            assert!(!is_no_space(&io::Error::from_raw_os_error(5)));
        }
    }

    #[test]
    fn write_all_at_finishes_a_short_write() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.faults().short_next_write(2);
            let (result, _) = write_all_at(&file, b"hello".to_vec(), 3).await;
            result.unwrap();
            let (n, read) = file.read_at(Vec::with_capacity(16), 0).await;
            assert_eq!(n.unwrap(), 8);
            assert_eq!(read, b"\0\0\0hello");
        });
    }
}
