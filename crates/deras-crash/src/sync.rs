// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A file system wrapper for the runs, with two changes the command line
//! turns on:
//!
//! - every data sync does nothing, to show that the power-loss runs see a
//!   missing sync (issue #121): a log written through it acknowledges
//!   batches that never reached the disk. It wraps the file system the log
//!   is given rather than changing the storage code, so the proof runs
//!   against the same build as every other run;
//! - files are opened for ordinary reads where the log asks for direct
//!   ones. LazyFS passes `O_DIRECT` on to its own reads, whose buffers are
//!   not aligned, and they fail with `EINVAL` now and then. What the
//!   power-loss runs check is what reached the disk, which ordinary reads
//!   show as well; the kill runs cover direct reads.

use std::ffi::OsString;
use std::io;
use std::path::Path;

use deras_io::{BufResult, DirectBuf, File, Fs, OpenMode, Space};

/// `F`, changed as its two settings say.
#[derive(Clone, Debug)]
pub(crate) struct Changed<F> {
    pub(crate) fs: F,
    /// [`File::sync_data`] does nothing on every file it opens.
    pub(crate) drop_data_sync: bool,
    /// [`Fs::open_direct`] opens files for ordinary reads.
    pub(crate) buffered_reads: bool,
}

/// A file of [`Changed`].
#[derive(Debug)]
pub(crate) struct ChangedFile<T> {
    file: T,
    drop_data_sync: bool,
}

impl<F: Fs> Changed<F> {
    fn wrap(&self, file: F::File) -> ChangedFile<F::File> {
        ChangedFile {
            file,
            drop_data_sync: self.drop_data_sync,
        }
    }
}

impl<F: Fs> Fs for Changed<F> {
    type File = ChangedFile<F::File>;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        self.fs.open(path, mode).await.map(|f| self.wrap(f))
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        self.fs.remove(path).await
    }

    async fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.fs.list(dir).await
    }

    async fn open_direct(&self, path: &Path) -> io::Result<Self::File> {
        let file = if self.buffered_reads {
            self.fs.open(path, OpenMode::Existing).await
        } else {
            self.fs.open_direct(path).await
        };
        file.map(|f| self.wrap(f))
    }

    async fn list_dirs(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.fs.list_dirs(dir).await
    }

    async fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.fs.create_dir(path).await
    }

    async fn remove_dir(&self, path: &Path) -> io::Result<()> {
        self.fs.remove_dir(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.fs.rename(from, to).await
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.fs.sync_dir(dir).await
    }

    async fn space(&self, path: &Path) -> io::Result<Space> {
        self.fs.space(path).await
    }
}

impl<T: File> File for ChangedFile<T> {
    async fn read_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        self.file.read_at(buf, pos).await
    }

    async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        self.file.write_at(buf, pos).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        if self.drop_data_sync {
            // The bug this setting exists for.
            return Ok(());
        }
        self.file.sync_data().await
    }

    async fn size(&self) -> io::Result<u64> {
        self.file.size().await
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len).await
    }

    async fn read_direct(
        &self,
        buf: DirectBuf,
        pos: u64,
        len: usize,
    ) -> (io::Result<usize>, DirectBuf) {
        self.file.read_direct(buf, pos, len).await
    }

    fn is_direct(&self) -> bool {
        self.file.is_direct()
    }
}
