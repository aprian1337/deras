// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A file system wrapper for the runs, with the changes the command line
//! turns on:
//!
//! - every sync of a segment, or of a directory, does nothing, to show that
//!   the power-loss runs see a missing sync (issue #121): what is written
//!   through it is acknowledged before it reached the disk. It wraps the
//!   file system the storage code is given rather than changing that code,
//!   so the proof runs against the same build as every other run;
//! - changes to directories are written down, so that a power loss can take
//!   back those no sync covered (see [`crate::dirs`]);
//! - files are opened for ordinary reads where the log asks for direct
//!   ones. LazyFS passes `O_DIRECT` on to its own reads, whose buffers are
//!   not aligned, and they fail with `EINVAL` now and then. What the
//!   power-loss runs check is what reached the disk, which ordinary reads
//!   show as well; the kill runs cover direct reads.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};

use deras_io::{BufResult, DirectBuf, File, Fs, OpenMode, Space};

use crate::args::Args;
use crate::dirs::{Journal, Places};

/// `F`, changed as its settings say.
#[derive(Clone, Debug)]
pub(crate) struct Changed<F> {
    pub(crate) fs: F,
    /// [`File::sync_data`] does nothing on the files that hold the batches
    /// of a partition. A node that syncs its metadata and not its data is
    /// harder to catch than one that syncs nothing.
    pub(crate) drop_data_sync: bool,
    /// [`Fs::sync_dir`] does nothing.
    pub(crate) drop_dir_sync: bool,
    /// Where changes to directories are written down.
    pub(crate) dirs: Option<Journal>,
    /// [`Fs::open_direct`] opens files for ordinary reads.
    pub(crate) buffered_reads: bool,
}

/// A file of [`Changed`].
#[derive(Debug)]
pub(crate) struct ChangedFile<T> {
    file: T,
    drop_data_sync: bool,
}

/// The changes, as the process to be killed gets them on its command line.
#[derive(Clone, Debug)]
pub(crate) struct FsArgs {
    drop_data_sync: bool,
    drop_dir_sync: bool,
    buffered_reads: bool,
    journal: Option<PathBuf>,
}

impl FsArgs {
    pub(crate) fn parse(args: &mut Args) -> Result<Self, String> {
        Ok(Self {
            drop_data_sync: args.flag("drop-data-sync"),
            drop_dir_sync: args.flag("drop-dir-sync"),
            buffered_reads: args.flag("buffered-reads"),
            journal: args.text("journal")?.map(PathBuf::from),
        })
    }

    /// Opens the directory journal, if there is one, for a node whose data
    /// is in `data`.
    pub(crate) fn open(&self, data: &Path) -> Result<Changes, String> {
        let dirs = match &self.journal {
            Some(journal) => {
                let work = journal.parent().unwrap_or_else(|| Path::new(""));
                let opened = Journal::open(Places::new(data, work));
                Some(opened.map_err(|e| format!("no directory journal: {e}"))?)
            }
            None => None,
        };
        Ok(Changed {
            fs: (),
            drop_data_sync: self.drop_data_sync,
            drop_dir_sync: self.drop_dir_sync,
            dirs,
            buffered_reads: self.buffered_reads,
        })
    }
}

/// The changes, over no file system yet.
pub(crate) type Changes = Changed<()>;

impl Changes {
    /// These changes over `fs`.
    pub(crate) fn over<F>(&self, fs: F) -> Changed<F> {
        Changed {
            fs,
            drop_data_sync: self.drop_data_sync,
            drop_dir_sync: self.drop_dir_sync,
            dirs: self.dirs.clone(),
            buffered_reads: self.buffered_reads,
        }
    }
}

impl<F> Changed<F> {
    /// `fs` as it is.
    pub(crate) const fn new(fs: F) -> Self {
        Self {
            fs,
            drop_data_sync: false,
            drop_dir_sync: false,
            dirs: None,
            buffered_reads: false,
        }
    }
}

impl<F: Fs> Changed<F> {
    fn wrap(&self, path: &Path, file: F::File) -> ChangedFile<F::File> {
        ChangedFile {
            file,
            drop_data_sync: self.drop_data_sync && path.extension().is_some_and(|e| e == "log"),
        }
    }
}

impl<F: Fs> Fs for Changed<F> {
    type File = ChangedFile<F::File>;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        let new = match &self.dirs {
            Some(dirs) if mode != OpenMode::Existing && !dirs.exists(path) => Some(dirs),
            _ => None,
        };
        let file = self.fs.open(path, mode).await?;
        if let Some(dirs) = new {
            dirs.made(path)?;
        }
        Ok(self.wrap(path, file))
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        match &self.dirs {
            Some(dirs) => self.fs.rename(path, &dirs.removing(path)?).await,
            None => self.fs.remove(path).await,
        }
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
        file.map(|f| self.wrap(path, f))
    }

    async fn list_dirs(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.fs.list_dirs(dir).await
    }

    async fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.fs.create_dir(path).await?;
        self.dirs.as_ref().map_or(Ok(()), |dirs| dirs.made(path))
    }

    async fn remove_dir(&self, path: &Path) -> io::Result<()> {
        self.fs.remove_dir(path).await?;
        self.dirs.as_ref().map_or(Ok(()), |dirs| dirs.unmade(path))
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let Some(dirs) = &self.dirs else {
            return self.fs.rename(from, to).await;
        };
        if !dirs.exists(from) {
            return Err(io::ErrorKind::NotFound.into());
        }
        let (id, aside) = dirs.renaming(from, to)?;
        if dirs.exists(to) {
            self.fs.rename(to, &aside).await?;
        }
        self.fs.rename(from, to).await?;
        dirs.done(id)
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        if self.drop_dir_sync {
            return Ok(());
        }
        let Some(dirs) = &self.dirs else {
            return self.fs.sync_dir(dir).await;
        };
        let covered = dirs.next();
        self.fs.sync_dir(dir).await?;
        dirs.synced(dir, covered)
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

    async fn write_direct(
        &self,
        buf: DirectBuf,
        from: usize,
        pos: u64,
    ) -> (io::Result<usize>, DirectBuf) {
        self.file.write_direct(buf, from, pos).await
    }

    fn is_direct(&self) -> bool {
        self.file.is_direct()
    }
}
