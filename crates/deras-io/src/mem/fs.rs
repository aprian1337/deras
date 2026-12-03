// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use crate::{BufResult, File, Fs, OpenMode};

/// An in-memory file system that models what survives a crash.
///
/// Every file keeps two copies of its contents: what reads see, and what was
/// last made durable with [`File::sync_data`]. [`MemFs::crash`] throws away
/// everything that was not synced, the way a power loss would.
///
/// Clones share the same files.
///
/// ```
/// use std::path::Path;
/// use deras_io::mem::{MemFs, block_on};
/// use deras_io::{File, Fs, OpenMode};
///
/// let fs = MemFs::new();
/// block_on(async {
///     let file = fs.open(Path::new("log"), OpenMode::Create).await.unwrap();
///     file.write_at(b"durable".to_vec(), 0).await.0.unwrap();
///     file.sync_data().await.unwrap();
///     file.write_at(b"lost".to_vec(), 7).await.0.unwrap();
///     fs.crash();
///     assert_eq!(file.size().await.unwrap(), 7);
/// });
/// ```
#[derive(Clone, Debug, Default)]
pub struct MemFs {
    inner: Rc<RefCell<Inner>>,
}

#[derive(Debug, Default)]
struct Inner {
    files: BTreeMap<PathBuf, Contents>,
    faults: Faults,
}

#[derive(Debug, Default)]
struct Contents {
    current: Vec<u8>,
    durable: Vec<u8>,
}

#[derive(Debug, Default)]
struct Faults {
    fail_next_write: Option<io::ErrorKind>,
    fail_next_sync: Option<io::ErrorKind>,
    short_next_read: Option<usize>,
    short_next_write: Option<usize>,
}

impl MemFs {
    /// Creates an empty file system.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a handle for injecting faults into the next operations.
    #[must_use]
    pub fn faults(&self) -> FsFaults {
        FsFaults {
            inner: Rc::clone(&self.inner),
        }
    }

    /// Simulates a power loss: every file reverts to its last synced contents.
    pub fn crash(&self) {
        let mut inner = self.inner.borrow_mut();
        for contents in inner.files.values_mut() {
            contents.current.clone_from(&contents.durable);
        }
    }
}

/// Injects one-shot faults into a [`MemFs`]. Each fault applies to the next
/// matching operation on any file, then clears.
#[derive(Debug)]
pub struct FsFaults {
    inner: Rc<RefCell<Inner>>,
}

impl FsFaults {
    /// Makes the next write fail with `kind`, writing nothing.
    pub fn fail_next_write(&self, kind: io::ErrorKind) {
        self.inner.borrow_mut().faults.fail_next_write = Some(kind);
    }

    /// Makes the next sync fail with `kind`, leaving unsynced data not durable.
    pub fn fail_next_sync(&self, kind: io::ErrorKind) {
        self.inner.borrow_mut().faults.fail_next_sync = Some(kind);
    }

    /// Limits the next read to at most `max` bytes.
    pub fn short_next_read(&self, max: usize) {
        self.inner.borrow_mut().faults.short_next_read = Some(max);
    }

    /// Limits the next write to at most `max` bytes.
    pub fn short_next_write(&self, max: usize) {
        self.inner.borrow_mut().faults.short_next_write = Some(max);
    }
}

impl Fs for MemFs {
    type File = MemFile;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<MemFile> {
        let mut inner = self.inner.borrow_mut();
        let exists = inner.files.contains_key(path);
        match (mode, exists) {
            (OpenMode::Existing, false) => return Err(io::ErrorKind::NotFound.into()),
            (OpenMode::CreateNew, true) => return Err(io::ErrorKind::AlreadyExists.into()),
            (OpenMode::Create | OpenMode::CreateNew, false) => {
                inner.files.insert(path.to_path_buf(), Contents::default());
            }
            (OpenMode::Existing | OpenMode::Create, true) => {}
        }
        Ok(MemFile {
            inner: Rc::clone(&self.inner),
            path: path.to_path_buf(),
        })
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        match self.inner.borrow_mut().files.remove(path) {
            Some(_) => Ok(()),
            None => Err(io::ErrorKind::NotFound.into()),
        }
    }
}

/// A file in a [`MemFs`]. Operations on a removed file fail with `NotFound`.
#[derive(Debug)]
pub struct MemFile {
    inner: Rc<RefCell<Inner>>,
    path: PathBuf,
}

impl MemFile {
    fn with<T>(
        &self,
        f: impl FnOnce(&mut Contents, &mut Faults) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut inner = self.inner.borrow_mut();
        let Inner { files, faults } = &mut *inner;
        let contents = files.get_mut(&self.path).ok_or(io::ErrorKind::NotFound)?;
        f(contents, faults)
    }
}

fn index(pos: u64) -> io::Result<usize> {
    usize::try_from(pos).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

impl File for MemFile {
    async fn read_at(&self, mut buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let result = self.with(|contents, faults| {
            let start = index(pos)?;
            let available = contents.current.len().saturating_sub(start);
            let mut n = available.min(buf.capacity() - buf.len());
            if let Some(max) = faults.short_next_read.take() {
                n = n.min(max);
            }
            if n > 0 {
                buf.extend_from_slice(&contents.current[start..start + n]);
            }
            Ok(n)
        });
        (result, buf)
    }

    async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let result = self.with(|contents, faults| {
            if let Some(kind) = faults.fail_next_write.take() {
                return Err(kind.into());
            }
            let start = index(pos)?;
            let mut n = buf.len();
            if let Some(max) = faults.short_next_write.take() {
                n = n.min(max);
            }
            let end = start.checked_add(n).ok_or(io::ErrorKind::InvalidInput)?;
            if contents.current.len() < end {
                contents.current.resize(end, 0);
            }
            contents.current[start..end].copy_from_slice(&buf[..n]);
            Ok(n)
        });
        (result, buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.with(|contents, faults| {
            if let Some(kind) = faults.fail_next_sync.take() {
                return Err(kind.into());
            }
            contents.durable.clone_from(&contents.current);
            Ok(())
        })
    }

    async fn size(&self) -> io::Result<u64> {
        self.with(|contents, _| Ok(contents.current.len() as u64))
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.with(|contents, _| {
            contents.current.resize(index(len)?, 0);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract;
    use crate::mem::block_on;

    #[test]
    fn passes_the_file_contract() {
        block_on(contract::fs(&MemFs::new()));
    }

    #[test]
    fn crash_keeps_only_synced_data() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"abc".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            file.write_at(b"XYZ".to_vec(), 1).await.0.unwrap();
            fs.crash();
            let (n, buf) = file.read_at(Vec::with_capacity(8), 0).await;
            assert_eq!(n.unwrap(), 3);
            assert_eq!(buf, b"abc");
        });
    }

    #[test]
    fn failed_sync_leaves_data_volatile() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"abc".to_vec(), 0).await.0.unwrap();
            fs.faults().fail_next_sync(io::ErrorKind::Other);
            assert!(file.sync_data().await.is_err());
            fs.crash();
            assert_eq!(file.size().await.unwrap(), 0);
        });
    }

    #[test]
    fn injected_faults_fire_once() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.faults().fail_next_write(io::ErrorKind::StorageFull);
            let (result, _) = file.write_at(b"abc".to_vec(), 0).await;
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::StorageFull);
            assert_eq!(file.size().await.unwrap(), 0);

            fs.faults().short_next_write(1);
            assert_eq!(file.write_at(b"abc".to_vec(), 0).await.0.unwrap(), 1);
            assert_eq!(file.write_at(b"abc".to_vec(), 0).await.0.unwrap(), 3);

            fs.faults().short_next_read(2);
            assert_eq!(file.read_at(Vec::with_capacity(8), 0).await.0.unwrap(), 2);
            assert_eq!(file.read_at(Vec::with_capacity(8), 0).await.0.unwrap(), 3);
        });
    }

    #[test]
    fn removed_file_handles_fail() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.remove(Path::new("a")).await.unwrap();
            assert_eq!(
                file.size().await.unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        });
    }
}
