// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::io;
use std::path::Path;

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
    /// An open file.
    type File: File;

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
    use crate::mem::{MemFs, block_on};
    use crate::{Fs, OpenMode};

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
