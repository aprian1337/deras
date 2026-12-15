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
