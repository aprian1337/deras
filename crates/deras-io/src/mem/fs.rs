// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::OsString;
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
    stats: FsStats,
}

#[derive(Debug, Default)]
struct Contents {
    current: Vec<u8>,
    durable: Vec<u8>,
    syncs: u64,
    /// The bytes written since the last sync, as one range, so that a sync
    /// copies only them and not the whole file.
    dirty: Option<(usize, usize)>,
    /// The shortest length since the last sync: durable bytes past it are stale.
    low_len: usize,
}

impl Contents {
    fn wrote(&mut self, start: usize, end: usize) {
        self.dirty = Some(match self.dirty {
            Some((lo, hi)) => (lo.min(start), hi.max(end)),
            None => (start, end),
        });
    }

    /// Makes the durable contents equal the current ones.
    fn sync(&mut self) {
        self.durable.truncate(self.low_len);
        self.durable.resize(self.current.len(), 0);
        if let Some((lo, hi)) = self.dirty.take() {
            // Both are as long as the file now; a range past its end was cut.
            let hi = hi.min(self.current.len());
            if let (Some(to), Some(from)) = (self.durable.get_mut(lo..hi), self.current.get(lo..hi))
            {
                to.copy_from_slice(from);
            }
        }
        self.low_len = self.current.len();
    }
}

#[derive(Debug, Default)]
struct Faults {
    fail_next_write: Option<io::ErrorKind>,
    fail_next_sync: Option<io::ErrorKind>,
    short_next_read: Option<usize>,
    short_next_write: Option<usize>,
    /// Changes left before the file system halts; `Some(0)` means halted.
    halt_after: Option<u64>,
}

impl Faults {
    /// Counts one operation that would change a file, and fails it, changing
    /// nothing, once the file system has halted.
    fn change(&mut self) -> io::Result<()> {
        match &mut self.halt_after {
            None => Ok(()),
            Some(0) => Err(halted()),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
        }
    }

    /// Fails an operation that only reads once the file system has halted.
    fn look(&self) -> io::Result<()> {
        if self.halt_after == Some(0) {
            Err(halted())
        } else {
            Ok(())
        }
    }
}

fn halted() -> io::Error {
    io::Error::other("the in-memory file system halted for a simulated crash")
}

/// Operations a [`MemFs`] has served, for tests that count I/O.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FsStats {
    /// Calls of [`File::read_at`].
    pub reads: u64,
    /// Bytes those calls returned.
    pub bytes_read: u64,
    /// Calls of [`File::write_at`].
    pub writes: u64,
    /// Calls of [`File::sync_data`] that succeeded.
    pub syncs: u64,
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
        self.crash_with(1, || false);
    }

    /// Simulates a power loss after which some writes made since the last
    /// sync survive, and ends a halt (see [`FsFaults::halt_after`]).
    ///
    /// Storage writes each `block` atomically, but keeps unsynced blocks in
    /// any order, so every block that differs from its synced contents
    /// survives on its own: `keep` is asked once for each such block, in
    /// order of path and position, and returns whether its new contents
    /// survive. A file whose size changed is asked first whether the new size
    /// survives; a block past the synced size that is not kept reads as zeros.
    /// What survives becomes the synced contents.
    ///
    /// # Panics
    ///
    /// If `block` is zero.
    pub fn crash_with(&self, block: usize, mut keep: impl FnMut() -> bool) {
        assert!(block > 0, "blocks have at least one byte");
        let mut inner = self.inner.borrow_mut();
        inner.faults.halt_after = None;
        for contents in inner.files.values_mut() {
            contents.dirty = None;
            contents.low_len = contents.current.len();
            let Contents {
                current, durable, ..
            } = contents;
            if current == durable {
                continue;
            }
            let len = if current.len() != durable.len() && keep() {
                current.len()
            } else {
                durable.len()
            };
            let mut survived = vec![0; len];
            for start in (0..len).step_by(block) {
                let end = (start + block).min(len);
                let old = durable.get(start..end.min(durable.len())).unwrap_or(&[]);
                let new = current.get(start..end.min(current.len())).unwrap_or(&[]);
                let chosen = if old != new && keep() { new } else { old };
                survived[start..start + chosen.len()].copy_from_slice(chosen);
            }
            current.clone_from(&survived);
            *durable = survived;
            contents.low_len = len;
        }
    }

    /// Whether a halt set by [`FsFaults::halt_after`] has happened.
    #[must_use]
    pub fn halted(&self) -> bool {
        self.inner.borrow().faults.halt_after == Some(0)
    }

    /// Counts of the operations served so far.
    #[must_use]
    pub fn stats(&self) -> FsStats {
        self.inner.borrow().stats
    }

    /// Successful syncs of the file at `path`, or 0 if there is none.
    #[must_use]
    pub fn syncs_of(&self, path: &Path) -> u64 {
        self.inner
            .borrow()
            .files
            .get(path)
            .map_or(0, |contents| contents.syncs)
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

    /// Halts the file system after `changes` more operations that change
    /// files (creating, removing, writing, syncing, resizing). From then on
    /// every operation fails and changes nothing, as if the machine had lost
    /// power at that moment, until [`MemFs::crash_with`] or [`MemFs::crash`].
    pub fn halt_after(&self, changes: u64) {
        self.inner.borrow_mut().faults.halt_after = Some(changes);
    }
}

impl Fs for MemFs {
    type File = MemFile;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<MemFile> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let exists = inner.files.contains_key(path);
        match (mode, exists) {
            (OpenMode::Existing, false) => return Err(io::ErrorKind::NotFound.into()),
            (OpenMode::CreateNew, true) => return Err(io::ErrorKind::AlreadyExists.into()),
            (OpenMode::Create | OpenMode::CreateNew, false) => {
                inner.faults.change()?;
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
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        if !inner.files.contains_key(path) {
            return Err(io::ErrorKind::NotFound.into());
        }
        inner.faults.change()?;
        inner.files.remove(path);
        Ok(())
    }

    async fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        let inner = self.inner.borrow();
        inner.faults.look()?;
        // The map is sorted by path, so the names of one directory come sorted.
        Ok(inner
            .files
            .keys()
            .filter(|path| path.parent() == Some(dir))
            .filter_map(|path| path.file_name().map(OsString::from))
            .collect())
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
        f: impl FnOnce(&mut Contents, &mut Faults, &mut FsStats) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut inner = self.inner.borrow_mut();
        let Inner {
            files,
            faults,
            stats,
        } = &mut *inner;
        faults.look()?;
        let contents = files.get_mut(&self.path).ok_or(io::ErrorKind::NotFound)?;
        f(contents, faults, stats)
    }
}

fn index(pos: u64) -> io::Result<usize> {
    usize::try_from(pos).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

impl File for MemFile {
    async fn read_at(&self, mut buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let result = self.with(|contents, faults, stats| {
            let start = index(pos)?;
            let available = contents.current.len().saturating_sub(start);
            let mut n = available.min(buf.capacity() - buf.len());
            if let Some(max) = faults.short_next_read.take() {
                n = n.min(max);
            }
            if n > 0 {
                buf.extend_from_slice(&contents.current[start..start + n]);
            }
            stats.reads += 1;
            stats.bytes_read += n as u64;
            Ok(n)
        });
        (result, buf)
    }

    async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let result = self.with(|contents, faults, stats| {
            faults.change()?;
            stats.writes += 1;
            if let Some(kind) = faults.fail_next_write.take() {
                return Err(kind.into());
            }
            let start = index(pos)?;
            let mut n = buf.len();
            if let Some(max) = faults.short_next_write.take() {
                n = n.min(max);
            }
            let end = start.checked_add(n).ok_or(io::ErrorKind::InvalidInput)?;
            let len = contents.current.len().max(end);
            contents.current.resize(len, 0);
            contents.current[start..end].copy_from_slice(&buf[..n]);
            contents.wrote(start, end);
            Ok(n)
        });
        (result, buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.with(|contents, faults, stats| {
            faults.change()?;
            if let Some(kind) = faults.fail_next_sync.take() {
                return Err(kind.into());
            }
            contents.sync();
            contents.syncs += 1;
            stats.syncs += 1;
            Ok(())
        })
    }

    async fn size(&self) -> io::Result<u64> {
        self.with(|contents, _, _| Ok(contents.current.len() as u64))
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.with(|contents, faults, _| {
            let len = index(len)?;
            faults.change()?;
            contents.current.resize(len, 0);
            contents.low_len = contents.low_len.min(len);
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

    /// Syncs copy only what changed; random writes, length changes, syncs,
    /// and crashes leave the same contents as copying the whole file.
    #[test]
    fn syncs_agree_with_copying_the_whole_file() {
        use crate::{Rng, SeededRng};
        for seed in 0..64 {
            let mut rng = SeededRng::new(seed);
            let fs = MemFs::new();
            let (mut current, mut durable) = (Vec::<u8>::new(), Vec::<u8>::new());
            block_on(async {
                let file = fs.open(Path::new("f"), OpenMode::Create).await.unwrap();
                for _ in 0..200 {
                    match rng.below(5) {
                        0 | 1 => {
                            let pos = usize::try_from(rng.below(300)).unwrap();
                            let len = usize::try_from(1 + rng.below(40)).unwrap();
                            let byte = u8::try_from(1 + rng.below(255)).unwrap();
                            file.write_at(vec![byte; len], pos as u64).await.0.unwrap();
                            current.resize(current.len().max(pos + len), 0);
                            current[pos..pos + len].fill(byte);
                        }
                        2 => {
                            let len = usize::try_from(rng.below(350)).unwrap();
                            file.set_len(len as u64).await.unwrap();
                            current.resize(len, 0);
                        }
                        3 => {
                            file.sync_data().await.unwrap();
                            durable.clone_from(&current);
                        }
                        _ => {
                            fs.crash();
                            current.clone_from(&durable);
                        }
                    }
                }
                fs.crash();
                let (_, read) = file.read_at(Vec::with_capacity(400), 0).await;
                assert_eq!(read, durable, "seed {seed}");
            });
        }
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

    #[test]
    fn lists_files_of_one_directory_sorted() {
        let fs = MemFs::new();
        block_on(async {
            for name in ["d/b", "d/a", "d/sub/c", "e/x", "top"] {
                fs.open(Path::new(name), OpenMode::Create).await.unwrap();
            }
            assert_eq!(fs.list(Path::new("d")).await.unwrap(), ["a", "b"]);
            assert_eq!(fs.list(Path::new("d/sub")).await.unwrap(), ["c"]);
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["top"]);
            assert_eq!(
                fs.list(Path::new("none")).await.unwrap(),
                Vec::<OsString>::new()
            );
        });
    }

    #[test]
    fn counts_operations() {
        let fs = MemFs::new();
        block_on(async {
            let path = Path::new("a");
            let file = fs.open(path, OpenMode::Create).await.unwrap();
            file.write_at(b"abcd".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            let (n, _) = file.read_at(Vec::with_capacity(3), 1).await;
            assert_eq!(n.unwrap(), 3);
            fs.faults().fail_next_sync(io::ErrorKind::Other);
            assert!(file.sync_data().await.is_err());
            let stats = fs.stats();
            assert_eq!(
                stats,
                FsStats {
                    reads: 1,
                    bytes_read: 3,
                    writes: 1,
                    syncs: 1,
                }
            );
            assert_eq!(fs.syncs_of(path), 1);
            assert_eq!(fs.syncs_of(Path::new("other")), 0);
        });
    }

    #[test]
    fn halt_stops_every_operation_after_the_count() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.faults().halt_after(2);
            assert!(!fs.halted());
            file.write_at(b"ab".to_vec(), 0).await.0.unwrap();
            // Opening an existing file changes nothing and is not counted.
            fs.open(Path::new("a"), OpenMode::Existing).await.unwrap();
            file.sync_data().await.unwrap();
            assert!(fs.halted());
            assert!(file.write_at(b"cd".to_vec(), 2).await.0.is_err());
            assert!(file.sync_data().await.is_err());
            assert!(file.set_len(0).await.is_err());
            assert!(file.size().await.is_err());
            assert!(file.read_at(Vec::with_capacity(2), 0).await.0.is_err());
            assert!(fs.open(Path::new("b"), OpenMode::Create).await.is_err());
            assert!(fs.remove(Path::new("a")).await.is_err());
            assert!(fs.list(Path::new("")).await.is_err());
            fs.crash();
            assert!(!fs.halted());
            assert_eq!(file.size().await.unwrap(), 2);
            assert!(fs.open(Path::new("b"), OpenMode::Existing).await.is_err());
        });
    }

    #[test]
    fn halt_fails_the_change_that_would_exceed_the_count() {
        let fs = MemFs::new();
        block_on(async {
            fs.faults().halt_after(1);
            fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            assert!(fs.open(Path::new("b"), OpenMode::Create).await.is_err());
            fs.crash();
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["a"]);
            fs.faults().halt_after(0);
            assert!(fs.remove(Path::new("a")).await.is_err());
            fs.crash();
            let file = fs.open(Path::new("a"), OpenMode::Existing).await.unwrap();
            fs.faults().halt_after(0);
            assert!(file.set_len(4).await.is_err());
            fs.crash();
            assert_eq!(file.size().await.unwrap(), 0);
        });
    }

    #[test]
    fn torn_crash_keeps_the_chosen_blocks() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"aaaabbbb".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            file.write_at(b"AAAAbbbbCCCCDD".to_vec(), 0)
                .await
                .0
                .unwrap();
            // Asked: the new size, then blocks 0, 2 and 3 (block 1 is the same).
            let mut answers = [true, false, false, true].into_iter();
            fs.crash_with(4, || answers.next().unwrap());
            assert!(answers.next().is_none());
            let (n, buf) = file.read_at(Vec::with_capacity(16), 0).await;
            assert_eq!(n.unwrap(), 14);
            assert_eq!(buf, b"aaaabbbb\0\0\0\0DD");
            // What survived is now synced.
            fs.crash();
            assert_eq!(file.size().await.unwrap(), 14);
        });
    }

    #[test]
    fn torn_crash_can_keep_the_old_size() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"aaaabb".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            file.write_at(b"AAAABBBBcc".to_vec(), 0).await.0.unwrap();
            let mut asked = 0;
            fs.crash_with(4, || {
                asked += 1;
                asked != 1
            });
            // Asked for the size (no), then blocks 0 and 1, cut to the old size.
            assert_eq!(asked, 3);
            let (_, buf) = file.read_at(Vec::with_capacity(16), 0).await;
            assert_eq!(buf, b"AAAABB");
        });
    }

    #[test]
    fn torn_crash_can_shrink_a_file() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"aaaabbbb".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            file.set_len(2).await.unwrap();
            fs.crash_with(4, || true);
            let (_, buf) = file.read_at(Vec::with_capacity(16), 0).await;
            assert_eq!(buf, b"aa");
        });
    }
}
