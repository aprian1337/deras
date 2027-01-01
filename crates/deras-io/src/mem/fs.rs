// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::future::poll_fn;
use std::io;
use std::path::{Component, Path};
use std::rc::Rc;
use std::task::{Poll, Waker};

use crate::direct::{self, DirectBuf};
use crate::{BufResult, File, Fs, OpenMode, Space};

/// An in-memory file system that models what survives a crash.
///
/// Every file keeps two copies of its contents: what reads see, and what was
/// last made durable with [`File::sync_data`]. Every directory keeps two
/// copies of its names in the same way: a file or directory created,
/// removed, or renamed is durable only after [`Fs::sync_dir`] on the
/// directory that holds it, as on ext4 and XFS (ADR 0006). [`MemFs::crash`]
/// throws away everything that was not synced, the way a power loss would.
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
///     // Without this the file itself would not survive the crash.
///     fs.sync_dir(Path::new("")).await.unwrap();
///     file.write_at(b"lost".to_vec(), 7).await.0.unwrap();
///     fs.crash();
///     assert_eq!(file.size().await.unwrap(), 7);
/// });
/// ```
#[derive(Clone, Debug, Default)]
pub struct MemFs {
    inner: Rc<RefCell<Inner>>,
}

/// An inode number. Handles refer to inodes, so a renamed file keeps working.
type Ino = u64;

/// The root directory, which always exists.
const ROOT: Ino = 0;

#[derive(Debug)]
struct Inner {
    nodes: BTreeMap<Ino, Node>,
    next_ino: Ino,
    /// Changes to names not yet durable, oldest first.
    pending: Vec<NameChange>,
    faults: Faults,
    stats: FsStats,
    /// Bytes the files may take in all, or `None` for no limit.
    capacity: Option<u64>,
}

impl Default for Inner {
    fn default() -> Self {
        let mut nodes = BTreeMap::new();
        nodes.insert(ROOT, Node::Dir(Dir::default()));
        Self {
            nodes,
            next_ino: ROOT + 1,
            pending: Vec::new(),
            faults: Faults::default(),
            stats: FsStats::default(),
            capacity: None,
        }
    }
}

#[derive(Debug)]
enum Node {
    File(Contents),
    Dir(Dir),
}

/// The names in one directory, as seen now and as they would survive a crash.
#[derive(Clone, Debug, Default)]
struct Dir {
    current: BTreeMap<OsString, Ino>,
    durable: BTreeMap<OsString, Ino>,
}

/// One change to the names of a directory, or of two for a rename.
///
/// A crash keeps the changes made durable by a directory sync and, when
/// torn, a prefix of the others: file systems journal name changes in the
/// order they were made, and a rename is one change, so a crash never keeps
/// an entry under both names or under neither.
#[derive(Clone, Debug)]
enum NameChange {
    Link {
        dir: Ino,
        name: OsString,
        ino: Ino,
    },
    Unlink {
        dir: Ino,
        name: OsString,
    },
    Move {
        from_dir: Ino,
        from: OsString,
        to_dir: Ino,
        to: OsString,
        ino: Ino,
        /// Which of the two directories were synced since the move; it is
        /// durable once both were, as the [`Fs::rename`] contract asks.
        synced: (bool, bool),
    },
}

impl NameChange {
    /// Records that `dir` was synced, and returns whether the change is
    /// durable now.
    fn sync(&mut self, dir: Ino) -> bool {
        match self {
            Self::Link { dir: d, .. } | Self::Unlink { dir: d, .. } => *d == dir,
            Self::Move {
                from_dir,
                to_dir,
                synced,
                ..
            } => {
                synced.0 |= *from_dir == dir;
                synced.1 |= *to_dir == dir;
                synced.0 && synced.1
            }
        }
    }

    /// Applies the change to the durable names.
    fn persist(&self, nodes: &mut BTreeMap<Ino, Node>) {
        fn durable(
            nodes: &mut BTreeMap<Ino, Node>,
            dir: Ino,
        ) -> Option<&mut BTreeMap<OsString, Ino>> {
            match nodes.get_mut(&dir) {
                Some(Node::Dir(d)) => Some(&mut d.durable),
                Some(Node::File(_)) | None => None,
            }
        }
        match self {
            Self::Link { dir, name, ino } => {
                if let Some(names) = durable(nodes, *dir) {
                    names.insert(name.clone(), *ino);
                }
            }
            Self::Unlink { dir, name } => {
                if let Some(names) = durable(nodes, *dir) {
                    names.remove(name);
                }
            }
            Self::Move {
                from_dir,
                from,
                to_dir,
                to,
                ino,
                synced: _,
            } => {
                if let Some(names) = durable(nodes, *from_dir) {
                    names.remove(from);
                }
                if let Some(names) = durable(nodes, *to_dir) {
                    names.insert(to.clone(), *ino);
                }
            }
        }
    }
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
    /// Whether a name refers to the file now. Handles of an unlinked file
    /// fail, though a crash can bring the file back.
    linked: bool,
    /// Bytes of the file that take space: everything up to the end of the
    /// furthest write. A file extended by [`File::set_len`] is sparse, as
    /// on ext4 and XFS, so its new zeros take none until written.
    allocated: usize,
    /// What the storage would hold after a sync, when it differs from what
    /// reads see because a write was lost (see [`FsFaults::lose_next_write`]).
    /// Writes after the lost one reach it as usual; a sync copies it whole.
    media: Option<Vec<u8>>,
}

impl Contents {
    fn wrote(&mut self, start: usize, end: usize) {
        self.dirty = Some(match self.dirty {
            Some((lo, hi)) => (lo.min(start), hi.max(end)),
            None => (start, end),
        });
    }

    /// Makes the durable contents equal the current ones, or what the
    /// storage holds of them after a lost write.
    fn sync(&mut self) {
        if let Some(media) = &self.media {
            self.durable.clone_from(media);
            self.dirty = None;
            self.low_len = self.current.len();
            return;
        }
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

    /// Reverts to what survives a crash: the durable contents, with the
    /// blocks and the new size `keep` picks.
    fn crash(&mut self, block: usize, keep: &mut impl FnMut() -> bool) {
        // What a lost write left on the storage is what was synced.
        self.media = None;
        self.dirty = None;
        self.low_len = self.current.len();
        if self.current == self.durable {
            return;
        }
        let Self {
            current, durable, ..
        } = self;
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
        self.low_len = len;
        self.allocated = self.allocated.min(len);
    }
}

#[derive(Debug, Default)]
struct Faults {
    fail_next_write: Option<io::ErrorKind>,
    fail_next_sync: Option<io::ErrorKind>,
    fail_next_remove: Option<io::ErrorKind>,
    fail_next_read: Option<io::ErrorKind>,
    short_next_read: Option<usize>,
    short_next_write: Option<usize>,
    /// The next write lands this many bytes away from where it was aimed.
    misdirect_next_write: Option<i64>,
    /// The next write is acknowledged but never reaches the storage.
    lose_next_write: bool,
    /// Changes left before the file system halts; `Some(0)` means halted.
    halt_after: Option<u64>,
    /// Whether direct reads wait, and those that do.
    hold_direct_reads: bool,
    slow_syncs: u32,
    held: Vec<Waker>,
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
    /// Calls of [`File::read_at`] and [`File::read_direct`].
    pub reads: u64,
    /// Bytes those calls returned.
    pub bytes_read: u64,
    /// Files opened with [`Fs::open_direct`].
    pub direct_opens: u64,
    /// Calls of [`File::write_at`] and [`File::write_direct`].
    pub writes: u64,
    /// Calls of [`File::write_direct`] on a file opened with
    /// [`Fs::open_direct`].
    pub direct_writes: u64,
    /// Calls of [`File::sync_data`] that succeeded.
    pub syncs: u64,
    /// Calls of [`Fs::sync_dir`] that succeeded.
    pub dir_syncs: u64,
}

/// Splits `path` into the names it walks through. The empty path is the root.
fn names(path: &Path) -> io::Result<Vec<&OsStr>> {
    path.components()
        .map(|component| match component {
            Component::Normal(name) => Ok(name),
            Component::CurDir
            | Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "in-memory paths are relative and plain",
            )),
        })
        .collect()
}

impl Inner {
    /// Bytes the files that a name reaches take.
    fn used(&self) -> u64 {
        self.nodes
            .values()
            .map(|node| match node {
                Node::File(contents) if contents.linked => contents.allocated as u64,
                Node::File(_) | Node::Dir(_) => 0,
            })
            .sum()
    }

    /// Bytes new writes may still take, or `None` for no limit.
    fn room(&self) -> Option<u64> {
        self.capacity
            .map(|capacity| capacity.saturating_sub(self.used()))
    }

    fn dir(&self, ino: Ino) -> io::Result<&Dir> {
        match self.nodes.get(&ino) {
            Some(Node::Dir(dir)) => Ok(dir),
            Some(Node::File(_)) => Err(io::ErrorKind::NotADirectory.into()),
            None => Err(io::ErrorKind::NotFound.into()),
        }
    }

    fn dir_mut(&mut self, ino: Ino) -> io::Result<&mut Dir> {
        match self.nodes.get_mut(&ino) {
            Some(Node::Dir(dir)) => Ok(dir),
            Some(Node::File(_)) => Err(io::ErrorKind::NotADirectory.into()),
            None => Err(io::ErrorKind::NotFound.into()),
        }
    }

    /// The inode `path` names now.
    fn resolve(&self, path: &Path) -> io::Result<Ino> {
        let mut ino = ROOT;
        for name in names(path)? {
            ino = *self
                .dir(ino)?
                .current
                .get(name)
                .ok_or(io::ErrorKind::NotFound)?;
        }
        Ok(ino)
    }

    /// The directory that holds `path`, and the name of `path` in it.
    fn parent<'p>(&self, path: &'p Path) -> io::Result<(Ino, &'p OsStr)> {
        let names = names(path)?;
        let Some((name, dirs)) = names.split_last() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the root has no parent",
            ));
        };
        let mut ino = ROOT;
        for dir in dirs {
            ino = *self
                .dir(ino)?
                .current
                .get(*dir)
                .ok_or(io::ErrorKind::NotFound)?;
        }
        self.dir(ino)?;
        Ok((ino, name))
    }

    fn is_dir(&self, ino: Ino) -> bool {
        matches!(self.nodes.get(&ino), Some(Node::Dir(_)))
    }

    fn set_linked(&mut self, ino: Ino, linked: bool) {
        if let Some(Node::File(contents)) = self.nodes.get_mut(&ino) {
            contents.linked = linked;
        }
    }

    fn new_ino(&mut self) -> Ino {
        let ino = self.next_ino;
        self.next_ino += 1;
        ino
    }

    /// Adds a name to the current names of `dir` and remembers the change.
    fn link(&mut self, dir: Ino, name: &OsStr, ino: Ino) -> io::Result<()> {
        self.dir_mut(dir)?.current.insert(name.to_owned(), ino);
        self.set_linked(ino, true);
        self.pending.push(NameChange::Link {
            dir,
            name: name.to_owned(),
            ino,
        });
        Ok(())
    }

    fn unlink(&mut self, dir: Ino, name: &OsStr) -> io::Result<Ino> {
        let ino = self
            .dir_mut(dir)?
            .current
            .remove(name)
            .ok_or(io::ErrorKind::NotFound)?;
        self.set_linked(ino, false);
        self.pending.push(NameChange::Unlink {
            dir,
            name: name.to_owned(),
        });
        Ok(ino)
    }

    /// Makes the pending changes `durable` picks durable, in order, and
    /// keeps the rest pending.
    fn persist(&mut self, mut durable: impl FnMut(&mut NameChange) -> bool) {
        let pending = std::mem::take(&mut self.pending);
        for mut change in pending {
            if durable(&mut change) {
                change.persist(&mut self.nodes);
            } else {
                self.pending.push(change);
            }
        }
    }

    /// After a crash: every directory holds its durable names, files no name
    /// reaches are gone, and the others are linked again.
    fn revert_names(&mut self) {
        self.pending.clear();
        let mut reached = BTreeSet::from([ROOT]);
        let mut walk = vec![ROOT];
        while let Some(ino) = walk.pop() {
            let children: Vec<Ino> = match self.nodes.get_mut(&ino) {
                Some(Node::Dir(dir)) => {
                    dir.current.clone_from(&dir.durable);
                    dir.durable.values().copied().collect()
                }
                Some(Node::File(_)) | None => Vec::new(),
            };
            for child in children {
                if reached.insert(child) {
                    walk.push(child);
                }
            }
        }
        self.nodes.retain(|ino, _| reached.contains(ino));
        for node in self.nodes.values_mut() {
            if let Node::File(contents) = node {
                contents.linked = true;
            }
        }
    }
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

    /// Simulates a power loss: every file reverts to its last synced
    /// contents, and every directory to its last synced names.
    pub fn crash(&self) {
        self.crash_with(1, || false);
    }

    /// Simulates a power loss after which every change to names made since
    /// the last sync survives but no unsynced contents do, as when a
    /// journaling file system commits its metadata ahead of the data: a file
    /// created and never synced survives, empty or with zeros.
    pub fn crash_keeping_names(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.faults.halt_after = None;
        for node in inner.nodes.values_mut() {
            if let Node::File(contents) = node {
                contents.crash(1, &mut || false);
            }
        }
        inner.persist(|_| true);
        inner.revert_names();
    }

    /// Simulates a power loss after which some changes made since the last
    /// sync survive, and ends a halt (see [`FsFaults::halt_after`]).
    ///
    /// Storage writes each `block` atomically, but keeps unsynced blocks in
    /// any order, so every block that differs from its synced contents
    /// survives on its own: `keep` is asked once for each such block, file by
    /// file in the order they were created and by position, and returns
    /// whether its new contents survive. A file whose size changed is asked
    /// first whether the new size survives; a block past the synced size that
    /// is not kept reads as zeros. Then `keep` is asked about each change to
    /// names not yet synced, oldest first, until it answers no: the changes
    /// before that survive, as from a journal cut short. What survives
    /// becomes the synced state.
    ///
    /// # Panics
    ///
    /// If `block` is zero.
    pub fn crash_with(&self, block: usize, mut keep: impl FnMut() -> bool) {
        assert!(block > 0, "blocks have at least one byte");
        let mut inner = self.inner.borrow_mut();
        inner.faults.halt_after = None;
        for node in inner.nodes.values_mut() {
            if let Node::File(contents) = node {
                contents.crash(block, &mut keep);
            }
        }
        let mut cut = false;
        inner.persist(|_| {
            cut = cut || !keep();
            !cut
        });
        inner.revert_names();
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

    /// Limits the bytes all files may take to `bytes`, or lifts the limit
    /// with `None`, as if the rest of the disk filled or emptied.
    ///
    /// A write that would take more fails with
    /// [`io::ErrorKind::StorageFull`] once nothing fits, and is cut short
    /// where only part of it fits, as `write(2)` does on a full disk.
    /// Writes over bytes already written take no new space. A limit below
    /// what the files take now leaves no room; [`Fs::space`] reports the
    /// limit as the size of the file system. Without a limit the size is
    /// `u64::MAX` bytes.
    pub fn set_capacity(&self, bytes: Option<u64>) {
        self.inner.borrow_mut().capacity = bytes;
    }

    /// Bytes the files take now: in each file, everything up to the end of
    /// its furthest write.
    #[must_use]
    pub fn used_bytes(&self) -> u64 {
        self.inner.borrow().used()
    }

    /// Successful syncs of the file at `path`, or 0 if there is none.
    #[must_use]
    pub fn syncs_of(&self, path: &Path) -> u64 {
        let inner = self.inner.borrow();
        match inner.resolve(path).map(|ino| inner.nodes.get(&ino)) {
            Ok(Some(Node::File(contents))) => contents.syncs,
            Ok(Some(Node::Dir(_)) | None) | Err(_) => 0,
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

    /// Makes the next sync of a file or a directory fail with `kind`,
    /// leaving what it would have made durable volatile.
    pub fn fail_next_sync(&self, kind: io::ErrorKind) {
        self.inner.borrow_mut().faults.fail_next_sync = Some(kind);
    }

    /// Makes the next removal of a file fail with `kind`, removing nothing.
    pub fn fail_next_remove(&self, kind: io::ErrorKind) {
        self.inner.borrow_mut().faults.fail_next_remove = Some(kind);
    }

    /// Makes the next read fail with `kind`, as a disk does that cannot read
    /// a sector.
    pub fn fail_next_read(&self, kind: io::ErrorKind) {
        self.inner.borrow_mut().faults.fail_next_read = Some(kind);
    }

    /// Limits the next read to at most `max` bytes.
    pub fn short_next_read(&self, max: usize) {
        self.inner.borrow_mut().faults.short_next_read = Some(max);
    }

    /// Makes direct reads wait until this is called with `false`, as a busy
    /// disk does.
    pub fn hold_direct_reads(&self, hold: bool) {
        let mut inner = self.inner.borrow_mut();
        inner.faults.hold_direct_reads = hold;
        if !hold {
            for waker in inner.faults.held.drain(..) {
                waker.wake();
            }
        }
    }

    /// Has each sync of a file be waited for `polls` times before it is made,
    /// as on a disk that takes a while. 0, the default, makes it at once.
    pub fn slow_syncs(&self, polls: u32) {
        self.inner.borrow_mut().faults.slow_syncs = polls;
    }

    /// Limits the next write to at most `max` bytes.
    pub fn short_next_write(&self, max: usize) {
        self.inner.borrow_mut().faults.short_next_write = Some(max);
    }

    /// Makes the next write land `shift` bytes away from the position it was
    /// aimed at (never before the start of the file), as a misdirected write
    /// on a faulty disk or controller does: it reports success, the bytes
    /// it replaces are lost, and the place it was aimed at keeps its old
    /// contents.
    pub fn misdirect_next_write(&self, shift: i64) {
        self.inner.borrow_mut().faults.misdirect_next_write = Some(shift);
    }

    /// Makes the next write a lost write: it reports success and reads see
    /// it, as from a cache, but the storage never stores it, so a sync does
    /// not make it durable and a crash brings back the old contents.
    pub fn lose_next_write(&self) {
        self.inner.borrow_mut().faults.lose_next_write = true;
    }

    /// Flips bit `bit` (0 to 7) of the byte at `pos` of the file at `path`,
    /// in what reads see and in what is durable, as a media error does.
    /// Returns whether the file holds that byte.
    ///
    /// # Panics
    ///
    /// If `bit` is not below 8.
    #[must_use = "a flip past the end of the file changes nothing"]
    pub fn flip_bit(&self, path: &Path, pos: u64, bit: u8) -> bool {
        assert!(bit < 8, "a byte has 8 bits, not {bit}");
        let mut inner = self.inner.borrow_mut();
        let Ok(ino) = inner.resolve(path) else {
            return false;
        };
        let (Some(Node::File(contents)), Ok(at)) =
            (inner.nodes.get_mut(&ino), usize::try_from(pos))
        else {
            return false;
        };
        let mask = 1 << bit;
        let mut flipped = false;
        if let Some(byte) = contents.current.get_mut(at) {
            *byte ^= mask;
            flipped = true;
        }
        if let Some(byte) = contents.durable.get_mut(at) {
            *byte ^= mask;
            flipped = true;
        }
        if let Some(byte) = contents.media.as_mut().and_then(|media| media.get_mut(at)) {
            *byte ^= mask;
        }
        flipped
    }

    /// Halts the file system after `changes` more operations that change
    /// files or directories (creating, removing, renaming, writing, syncing,
    /// resizing). From then on every operation fails and changes nothing, as
    /// if the machine had lost power at that moment, until
    /// [`MemFs::crash_with`] or [`MemFs::crash`].
    pub fn halt_after(&self, changes: u64) {
        self.inner.borrow_mut().faults.halt_after = Some(changes);
    }
}

impl Fs for MemFs {
    type File = MemFile;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<MemFile> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let (dir, name) = inner.parent(path)?;
        let existing = inner.dir(dir)?.current.get(name).copied();
        let ino = match (mode, existing) {
            (OpenMode::Existing, None) => return Err(io::ErrorKind::NotFound.into()),
            (OpenMode::CreateNew, Some(_)) => return Err(io::ErrorKind::AlreadyExists.into()),
            (OpenMode::Existing | OpenMode::Create, Some(ino)) => {
                if inner.is_dir(ino) {
                    return Err(io::ErrorKind::IsADirectory.into());
                }
                ino
            }
            (OpenMode::Create | OpenMode::CreateNew, None) => {
                inner.faults.change()?;
                let ino = inner.new_ino();
                inner.nodes.insert(ino, Node::File(Contents::default()));
                inner.link(dir, name, ino)?;
                ino
            }
        };
        Ok(MemFile {
            inner: Rc::clone(&self.inner),
            ino,
            direct: false,
        })
    }

    /// Opens the file for direct I/O, whose alignment
    /// [`File::read_direct`] and [`File::write_direct`] check as the kernel
    /// would; ordinary writes fail.
    async fn open_direct(&self, path: &Path) -> io::Result<MemFile> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let (dir, name) = inner.parent(path)?;
        let ino = *inner
            .dir(dir)?
            .current
            .get(name)
            .ok_or(io::ErrorKind::NotFound)?;
        if inner.is_dir(ino) {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        inner.stats.direct_opens += 1;
        Ok(MemFile {
            inner: Rc::clone(&self.inner),
            ino,
            direct: true,
        })
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let (dir, name) = inner.parent(path)?;
        let ino = *inner
            .dir(dir)?
            .current
            .get(name)
            .ok_or(io::ErrorKind::NotFound)?;
        if inner.is_dir(ino) {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        if let Some(kind) = inner.faults.fail_next_remove.take() {
            return Err(kind.into());
        }
        inner.faults.change()?;
        inner.unlink(dir, name)?;
        Ok(())
    }

    async fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.entries(dir, false)
    }

    async fn list_dirs(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.entries(dir, true)
    }

    async fn create_dir(&self, path: &Path) -> io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let (dir, name) = inner.parent(path)?;
        if inner.dir(dir)?.current.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        inner.faults.change()?;
        let ino = inner.new_ino();
        inner.nodes.insert(ino, Node::Dir(Dir::default()));
        inner.link(dir, name, ino)
    }

    async fn remove_dir(&self, path: &Path) -> io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let (dir, name) = inner.parent(path)?;
        let ino = *inner
            .dir(dir)?
            .current
            .get(name)
            .ok_or(io::ErrorKind::NotFound)?;
        if !inner.dir(ino)?.current.is_empty() {
            return Err(io::ErrorKind::DirectoryNotEmpty.into());
        }
        inner.faults.change()?;
        inner.unlink(dir, name)?;
        Ok(())
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let (from_dir, from_name) = inner.parent(from)?;
        let (to_dir, to_name) = inner.parent(to)?;
        let ino = *inner
            .dir(from_dir)?
            .current
            .get(from_name)
            .ok_or(io::ErrorKind::NotFound)?;
        let replaced = inner.dir(to_dir)?.current.get(to_name).copied();
        if replaced == Some(ino) {
            return Ok(());
        }
        if let Some(replaced) = replaced {
            // Only a file replaces a file; directories are never replaced.
            if inner.is_dir(ino) || inner.is_dir(replaced) {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
        }
        if inner.is_dir(ino) {
            // A directory cannot move into itself or below itself.
            let mut walk = vec![ino];
            while let Some(dir) = walk.pop() {
                if dir == to_dir {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "a directory cannot move inside itself",
                    ));
                }
                walk.extend(
                    inner
                        .dir(dir)?
                        .current
                        .values()
                        .copied()
                        .filter(|&child| inner.is_dir(child)),
                );
            }
        }
        inner.faults.change()?;
        inner.dir_mut(from_dir)?.current.remove(from_name);
        if let Some(replaced) = inner
            .dir_mut(to_dir)?
            .current
            .insert(to_name.to_owned(), ino)
        {
            inner.set_linked(replaced, false);
        }
        inner.pending.push(NameChange::Move {
            from_dir,
            from: from_name.to_owned(),
            to_dir,
            to: to_name.to_owned(),
            ino,
            synced: (false, false),
        });
        Ok(())
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        inner.faults.look()?;
        let ino = inner.resolve(dir)?;
        inner.dir(ino)?;
        inner.faults.change()?;
        if let Some(kind) = inner.faults.fail_next_sync.take() {
            return Err(kind.into());
        }
        inner.persist(|change| change.sync(ino));
        inner.stats.dir_syncs += 1;
        Ok(())
    }

    async fn space(&self, path: &Path) -> io::Result<Space> {
        let inner = self.inner.borrow();
        inner.faults.look()?;
        inner.resolve(path)?;
        Ok(match inner.capacity {
            Some(total) => Space::new(total, total.saturating_sub(inner.used())),
            None => Space::new(u64::MAX, u64::MAX),
        })
    }
}

impl MemFs {
    /// The names in `dir` of files, or of directories when `dirs`, sorted.
    fn entries(&self, dir: &Path, dirs: bool) -> io::Result<Vec<OsString>> {
        let inner = self.inner.borrow();
        inner.faults.look()?;
        let ino = inner.resolve(dir)?;
        // The names are kept sorted.
        Ok(inner
            .dir(ino)?
            .current
            .iter()
            .filter(|&(_, &child)| inner.is_dir(child) == dirs)
            .map(|(name, _)| name.clone())
            .collect())
    }
}

/// A file in a [`MemFs`]. Operations on a file that no name refers to any
/// more fail with `NotFound`.
#[derive(Debug)]
pub struct MemFile {
    inner: Rc<RefCell<Inner>>,
    ino: Ino,
    /// Opened by [`Fs::open_direct`], for direct I/O.
    direct: bool,
}

impl MemFile {
    fn with<T>(
        &self,
        f: impl FnOnce(&mut Contents, &mut Faults, &mut FsStats) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut inner = self.inner.borrow_mut();
        let Inner {
            nodes,
            faults,
            stats,
            ..
        } = &mut *inner;
        faults.look()?;
        match nodes.get_mut(&self.ino) {
            Some(Node::File(contents)) if contents.linked => f(contents, faults, stats),
            Some(Node::File(_) | Node::Dir(_)) | None => Err(io::ErrorKind::NotFound.into()),
        }
    }

    fn write(&self, buf: &[u8], pos: u64) -> io::Result<usize> {
        let room = self.inner.borrow().room();
        self.with(|contents, faults, stats| {
            faults.change()?;
            stats.writes += 1;
            stats.direct_writes += u64::from(self.direct);
            if let Some(kind) = faults.fail_next_write.take() {
                return Err(kind.into());
            }
            let aimed = index(pos)?;
            let mut n = buf.len();
            if let Some(max) = faults.short_next_write.take() {
                n = n.min(max);
            }
            let start = match faults.misdirect_next_write.take() {
                Some(shift) => {
                    let to = i128::from(pos) + i128::from(shift);
                    index(u64::try_from(to.max(0)).unwrap_or(u64::MAX))?
                }
                None => aimed,
            };
            if let Some(room) = room {
                // Space runs out at this position in the file: past it,
                // nothing fits.
                let room = usize::try_from(room).unwrap_or(usize::MAX);
                let fits = contents
                    .allocated
                    .saturating_add(room)
                    .saturating_sub(start);
                if n > fits {
                    if fits == 0 {
                        return Err(io::ErrorKind::StorageFull.into());
                    }
                    n = fits;
                }
            }
            let end = start.checked_add(n).ok_or(io::ErrorKind::InvalidInput)?;
            if n == 0 {
                // As `pwrite(2)`: writing nothing leaves the file as it is,
                // even past its end.
                return Ok(0);
            }
            contents.allocated = contents.allocated.max(end);
            if faults.lose_next_write {
                faults.lose_next_write = false;
                // The storage keeps what it would have held without this write.
                let mut media = contents.current.clone();
                if let Some(earlier) = &contents.media {
                    media.clone_from(earlier);
                }
                contents.media = Some(media);
            } else if let Some(media) = &mut contents.media {
                let len = media.len().max(end);
                media.resize(len, 0);
                media[start..end].copy_from_slice(&buf[..n]);
            }
            let len = contents.current.len().max(end);
            contents.current.resize(len, 0);
            contents.current[start..end].copy_from_slice(&buf[..n]);
            contents.wrote(start, end);
            Ok(n)
        })
    }
}

fn index(pos: u64) -> io::Result<usize> {
    usize::try_from(pos).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

impl File for MemFile {
    async fn read_at(&self, mut buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let result = self.with(|contents, faults, stats| {
            if let Some(kind) = faults.fail_next_read.take() {
                return Err(kind.into());
            }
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
        // Nothing aligns this buffer, so the kernel would refuse it.
        let result = if self.direct {
            Err(io::ErrorKind::InvalidInput.into())
        } else {
            self.write(&buf, pos)
        };
        (result, buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        let mut polls = self.with(|_, faults, _| Ok(faults.slow_syncs))?;
        poll_fn(|cx| {
            if polls == 0 {
                return Poll::Ready(());
            }
            polls -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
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
            if let Some(media) = &mut contents.media {
                media.resize(len, 0);
            }
            contents.low_len = contents.low_len.min(len);
            contents.allocated = contents.allocated.min(len);
            Ok(())
        })
    }

    async fn read_direct(
        &self,
        mut buf: DirectBuf,
        pos: u64,
        len: usize,
    ) -> (io::Result<usize>, DirectBuf) {
        buf.clear();
        // The kernel refuses a misaligned direct read with `EINVAL`, and so
        // does this, for every file, so the simulator finds a misaligned
        // read that a file system without direct I/O would let pass.
        if !direct::is_aligned(pos, len) || len > buf.capacity() {
            return (Err(io::ErrorKind::InvalidInput.into()), buf);
        }
        let held = poll_fn(|cx| {
            let held = self.with(|_, faults, _| {
                if faults.hold_direct_reads {
                    faults.held.push(cx.waker().clone());
                }
                Ok(faults.hold_direct_reads)
            });
            match held {
                Ok(true) => Poll::Pending,
                Ok(false) => Poll::Ready(Ok(())),
                Err(e) => Poll::Ready(Err(e)),
            }
        });
        if let Err(e) = held.await {
            return (Err(e), buf);
        }
        let result = self.with(|contents, faults, stats| {
            if let Some(kind) = faults.fail_next_read.take() {
                return Err(kind.into());
            }
            let start = index(pos)?;
            let available = contents.current.len().saturating_sub(start);
            let mut n = available.min(len);
            if let Some(max) = faults.short_next_read.take() {
                n = n.min(max);
            }
            if n > 0 {
                buf.push(&contents.current[start..start + n]);
            }
            stats.reads += 1;
            stats.bytes_read += n as u64;
            Ok(n)
        });
        (result, buf)
    }

    async fn write_direct(
        &self,
        buf: DirectBuf,
        from: usize,
        pos: u64,
    ) -> (io::Result<usize>, DirectBuf) {
        let bytes = &buf.filled()[from..];
        let aligned = direct::is_aligned(pos, bytes.len()) && direct::is_aligned(0, from);
        let result = if self.direct && !aligned {
            Err(io::ErrorKind::InvalidInput.into())
        } else {
            self.write(bytes, pos)
        };
        (result, buf)
    }

    fn is_direct(&self) -> bool {
        self.direct
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DIRECT_ALIGN;
    use crate::contract;
    use crate::mem::block_on;

    #[test]
    fn passes_the_file_contract() {
        block_on(contract::fs(&MemFs::new()));
    }

    #[test]
    fn direct_handles_say_so_and_their_reads_are_counted() {
        let fs = MemFs::new();
        block_on(async {
            let path = Path::new("a");
            let file = fs.open(path, OpenMode::Create).await.unwrap();
            assert!(!file.is_direct());
            crate::write_all_at(&file, vec![9; 3 * DIRECT_ALIGN], 0)
                .await
                .0
                .unwrap();
            let direct = fs.open_direct(path).await.unwrap();
            assert!(direct.is_direct());
            assert_eq!(
                fs.open_direct(Path::new("b")).await.unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
            fs.create_dir(Path::new("d")).await.unwrap();
            assert_eq!(
                fs.open_direct(Path::new("d")).await.unwrap_err().kind(),
                io::ErrorKind::IsADirectory
            );
            assert_eq!(
                fs.stats().direct_opens,
                1,
                "a missing file or a directory is not opened"
            );

            let before = fs.stats();
            // A read may take the whole window.
            let (n, buf) = direct
                .read_direct(DirectBuf::new(2 * DIRECT_ALIGN), 0, 2 * DIRECT_ALIGN)
                .await;
            assert_eq!(n.unwrap(), 2 * DIRECT_ALIGN);
            let (n, _) = direct
                .read_direct(buf, 2 * DIRECT_ALIGN as u64, 2 * DIRECT_ALIGN)
                .await;
            assert_eq!(n.unwrap(), DIRECT_ALIGN);
            let after = fs.stats();
            assert_eq!(after.reads - before.reads, 2);
            assert_eq!(
                after.bytes_read - before.bytes_read,
                3 * DIRECT_ALIGN as u64
            );
        });
    }

    #[test]
    fn writes_are_counted_by_the_handle_they_go_through() {
        let fs = MemFs::new();
        block_on(async {
            let path = Path::new("a");
            let file = fs.open(path, OpenMode::Create).await.unwrap();
            let direct = fs.open_direct(path).await.unwrap();
            let mut buf = DirectBuf::new(DIRECT_ALIGN);
            buf.push(&[1; DIRECT_ALIGN]);
            for handle in [&file, &direct, &direct] {
                let (n, back) = handle.write_direct(buf, 0, 0).await;
                assert_eq!(n.unwrap(), DIRECT_ALIGN);
                buf = back;
            }
            let stats = fs.stats();
            assert_eq!((stats.writes, stats.direct_writes), (3, 2));
        });
    }

    #[test]
    fn a_slow_sync_is_waited_for_before_it_is_made() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("f"), OpenMode::CreateNew).await.unwrap();
            fs.faults().slow_syncs(2);
            let mut sync = core::pin::pin!(file.sync_data());
            for _ in 0..2 {
                let is_pending = poll_fn(|cx| Poll::Ready(sync.as_mut().poll(cx).is_pending()));
                assert!(is_pending.await);
                assert_eq!(fs.stats().syncs, 0);
            }
            sync.await.unwrap();
            assert_eq!(fs.stats().syncs, 1);
        });
    }

    #[test]
    fn held_direct_reads_go_on_once_they_are_let_go() {
        use std::task::{Context, Wake, Waker};

        #[derive(Default)]
        struct Woken(std::sync::atomic::AtomicBool);
        impl Wake for Woken {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let fs = MemFs::new();
        let file = block_on(async {
            let path = Path::new("a");
            let file = fs.open(path, OpenMode::Create).await.unwrap();
            file.write_at(vec![7; DIRECT_ALIGN], 0).await.0.unwrap();
            fs.open_direct(path).await.unwrap()
        });
        fs.faults().hold_direct_reads(true);
        let woken = std::sync::Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        let mut read =
            std::pin::pin!(file.read_direct(DirectBuf::new(DIRECT_ALIGN), 0, DIRECT_ALIGN));
        assert!(read.as_mut().poll(&mut cx).is_pending());
        fs.faults().hold_direct_reads(true);
        let is_woken = || woken.0.load(std::sync::atomic::Ordering::SeqCst);
        assert!(!is_woken(), "still held");
        fs.faults().hold_direct_reads(false);
        assert!(is_woken());
        let Poll::Ready((n, _)) = read.as_mut().poll(&mut cx) else {
            panic!("nothing holds it any more");
        };
        assert_eq!(n.unwrap(), DIRECT_ALIGN);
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
                fs.sync_dir(Path::new("")).await.unwrap();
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
    fn a_full_disk_cuts_writes_short_then_refuses_them() {
        let fs = MemFs::new();
        fs.set_capacity(Some(10));
        block_on(async {
            let root = Path::new("");
            let space = fs.space(root).await.unwrap();
            assert_eq!((space.total_bytes(), space.available_bytes()), (10, 10));
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            let (n, _) = file.write_at(vec![1; 6], 0).await;
            assert_eq!(n.unwrap(), 6);
            let (n, _) = file.write_at(vec![2; 6], 6).await;
            assert_eq!(n.unwrap(), 4, "only what fits is written");
            let (n, _) = file.write_at(vec![3; 1], 10).await;
            assert_eq!(n.unwrap_err().kind(), io::ErrorKind::StorageFull);
            let (n, _) = file.write_at(vec![4; 4], 2).await;
            assert_eq!(n.unwrap(), 4, "rewriting written bytes takes no space");
            let (n, _) = file.write_at(Vec::new(), 50).await;
            assert_eq!(n.unwrap(), 0, "an empty write needs no space");
            assert_eq!(fs.space(root).await.unwrap().available_bytes(), 0);
            assert_eq!(fs.used_bytes(), 10);

            file.set_len(4).await.unwrap();
            assert_eq!(fs.used_bytes(), 4, "truncating frees space");
            file.set_len(100).await.unwrap();
            assert_eq!(fs.used_bytes(), 4, "extending makes a sparse file");
            let (n, _) = file.write_at(vec![5; 8], 90).await;
            assert_eq!(
                n.unwrap_err().kind(),
                io::ErrorKind::StorageFull,
                "writing into the hole takes the space up to it"
            );
            fs.remove(Path::new("a")).await.unwrap();
            assert_eq!(fs.used_bytes(), 0, "removing a file frees its space");
            fs.set_capacity(None);
            let space = fs.space(root).await.unwrap();
            assert_eq!(space.available_bytes(), u64::MAX);
            assert_eq!(
                fs.space(Path::new("missing")).await.unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        });
    }

    #[test]
    fn a_crash_frees_the_space_of_lost_writes() {
        let fs = MemFs::new();
        fs.set_capacity(Some(8));
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            file.write_at(vec![1; 3], 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            file.write_at(vec![2; 5], 3).await.0.unwrap();
            assert_eq!(fs.used_bytes(), 8);
            fs.crash();
            assert_eq!(fs.used_bytes(), 3, "the unsynced bytes are gone");
            let (n, _) = file.write_at(vec![3; 5], 3).await;
            assert_eq!(n.unwrap(), 5);
        });
    }

    /// Random writes, resizes, removals and crashes never take more space
    /// than the limit, and the space taken matches the files' lengths up to
    /// their furthest writes.
    #[test]
    fn files_never_take_more_than_the_limit() {
        use crate::{Rng, SeededRng};
        // Under Miri, which looks for memory errors rather than wrong
        // answers, two seeds reach every path; 64 run past its time limit.
        let seeds = if cfg!(miri) { 2 } else { 64 };
        for seed in 0..seeds {
            let mut rng = SeededRng::new(seed);
            let fs = MemFs::new();
            let capacity = 64 + rng.below(256);
            fs.set_capacity(Some(capacity));
            block_on(async {
                let names = [Path::new("a"), Path::new("b")];
                for _ in 0..300 {
                    let name = names[usize::try_from(rng.below(2)).unwrap()];
                    match rng.below(6) {
                        0..=2 => {
                            let file = fs.open(name, OpenMode::Create).await.unwrap();
                            let pos = rng.below(400);
                            let len = usize::try_from(1 + rng.below(60)).unwrap();
                            let before = fs.used_bytes();
                            let (n, _) = file.write_at(vec![7; len], pos).await;
                            match n {
                                Ok(n) => assert!(n > 0 && n <= len, "seed {seed}"),
                                Err(e) => {
                                    assert_eq!(e.kind(), io::ErrorKind::StorageFull);
                                    assert_eq!(fs.used_bytes(), before, "seed {seed}");
                                }
                            }
                        }
                        3 => {
                            let file = fs.open(name, OpenMode::Create).await.unwrap();
                            file.set_len(rng.below(500)).await.unwrap();
                        }
                        4 => {
                            if fs.remove(name).await.is_ok() {
                                fs.sync_dir(Path::new("")).await.unwrap();
                            }
                        }
                        _ => {
                            if let Ok(file) = fs.open(name, OpenMode::Existing).await {
                                file.sync_data().await.unwrap();
                            }
                            fs.sync_dir(Path::new("")).await.unwrap();
                            fs.crash();
                        }
                    }
                    assert!(fs.used_bytes() <= capacity, "seed {seed}");
                    let space = fs.space(Path::new("")).await.unwrap();
                    assert_eq!(space.available_bytes(), capacity - fs.used_bytes());
                }
            });
        }
    }

    #[test]
    fn crash_keeps_only_synced_data() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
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
            fs.sync_dir(Path::new("")).await.unwrap();
            file.write_at(b"abc".to_vec(), 0).await.0.unwrap();
            fs.faults().fail_next_sync(io::ErrorKind::Other);
            assert!(file.sync_data().await.is_err());
            fs.crash();
            assert_eq!(file.size().await.unwrap(), 0);
        });
    }

    #[test]
    fn a_failed_read_fires_once() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(vec![1, 2, 3], 0).await.0.unwrap();
            fs.faults().fail_next_read(io::ErrorKind::Other);
            let (read, buf) = file.read_at(Vec::with_capacity(3), 0).await;
            assert_eq!(read.unwrap_err().kind(), io::ErrorKind::Other);
            let (read, buf) = file.read_at(buf, 0).await;
            assert_eq!((read.unwrap(), buf), (3, vec![1, 2, 3]));
        });
    }

    #[test]
    fn a_failed_removal_keeps_the_file_and_fires_once() {
        let fs = MemFs::new();
        block_on(async {
            fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.faults()
                .fail_next_remove(io::ErrorKind::PermissionDenied);
            let error = fs.remove(Path::new("a")).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["a"]);
            fs.remove(Path::new("a")).await.unwrap();
            assert_eq!(
                fs.list(Path::new("")).await.unwrap(),
                Vec::<std::ffi::OsString>::new()
            );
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
    fn lists_files_and_directories_of_one_directory_sorted() {
        let fs = MemFs::new();
        block_on(async {
            for dir in ["d", "d/sub", "e"] {
                fs.create_dir(Path::new(dir)).await.unwrap();
            }
            for name in ["d/b", "d/a", "d/sub/c", "e/x", "top"] {
                fs.open(Path::new(name), OpenMode::Create).await.unwrap();
            }
            assert_eq!(fs.list(Path::new("d")).await.unwrap(), ["a", "b"]);
            assert_eq!(fs.list(Path::new("d/sub")).await.unwrap(), ["c"]);
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["top"]);
            assert_eq!(fs.list_dirs(Path::new("")).await.unwrap(), ["d", "e"]);
            assert_eq!(fs.list_dirs(Path::new("d")).await.unwrap(), ["sub"]);
            let missing = fs.list(Path::new("none")).await.unwrap_err();
            assert_eq!(missing.kind(), io::ErrorKind::NotFound);
            let not_dir = fs.list(Path::new("top")).await.unwrap_err();
            assert_eq!(not_dir.kind(), io::ErrorKind::NotADirectory);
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
                    direct_opens: 0,
                    writes: 1,
                    direct_writes: 0,
                    syncs: 1,
                    dir_syncs: 0,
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
            fs.sync_dir(Path::new("")).await.unwrap();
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
            assert!(fs.create_dir(Path::new("d")).await.is_err());
            assert!(fs.sync_dir(Path::new("")).await.is_err());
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
            fs.faults().halt_after(2);
            fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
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
            fs.sync_dir(Path::new("")).await.unwrap();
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
            fs.sync_dir(Path::new("")).await.unwrap();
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
            fs.sync_dir(Path::new("")).await.unwrap();
            file.write_at(b"aaaabbbb".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            file.set_len(2).await.unwrap();
            fs.crash_with(4, || true);
            let (_, buf) = file.read_at(Vec::with_capacity(16), 0).await;
            assert_eq!(buf, b"aa");
        });
    }

    #[test]
    fn a_new_name_needs_a_directory_sync_to_survive() {
        let fs = MemFs::new();
        block_on(async {
            let kept = fs.open(Path::new("kept"), OpenMode::Create).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            let lost = fs.open(Path::new("lost"), OpenMode::Create).await.unwrap();
            for file in [&kept, &lost] {
                file.write_at(b"data".to_vec(), 0).await.0.unwrap();
                file.sync_data().await.unwrap();
            }
            fs.crash();
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["kept"]);
            assert_eq!(kept.size().await.unwrap(), 4);
            assert_eq!(
                lost.size().await.unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
            assert_eq!(fs.stats().dir_syncs, 1);
        });
    }

    #[test]
    fn a_removal_needs_a_directory_sync_to_survive() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"old".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            file.write_at(b"new".to_vec(), 0).await.0.unwrap();
            fs.remove(Path::new("a")).await.unwrap();
            assert_eq!(
                file.size().await.unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
            fs.crash();
            // The removal was not durable: the file is back, as last synced.
            let (_, buf) = file.read_at(Vec::with_capacity(8), 0).await;
            assert_eq!(buf, b"old");
            fs.remove(Path::new("a")).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            fs.crash();
            assert_eq!(
                fs.list(Path::new("")).await.unwrap(),
                Vec::<OsString>::new()
            );
        });
    }

    #[test]
    fn a_directory_survives_only_once_its_parent_is_synced() {
        let fs = MemFs::new();
        block_on(async {
            fs.create_dir(Path::new("d")).await.unwrap();
            let file = fs.open(Path::new("d/f"), OpenMode::Create).await.unwrap();
            file.sync_data().await.unwrap();
            fs.sync_dir(Path::new("d")).await.unwrap();
            fs.crash();
            assert_eq!(
                fs.list_dirs(Path::new("")).await.unwrap(),
                Vec::<OsString>::new()
            );

            fs.create_dir(Path::new("d")).await.unwrap();
            fs.open(Path::new("d/f"), OpenMode::Create).await.unwrap();
            fs.sync_dir(Path::new("d")).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            fs.crash();
            assert_eq!(fs.list(Path::new("d")).await.unwrap(), ["f"]);
        });
    }

    #[test]
    fn a_rename_is_atomic_and_durable_once_both_directories_are_synced() {
        let fs = MemFs::new();
        block_on(async {
            for dir in ["a", "b"] {
                fs.create_dir(Path::new(dir)).await.unwrap();
            }
            let file = fs.open(Path::new("a/f"), OpenMode::Create).await.unwrap();
            file.write_at(b"x".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            for dir in ["a", ""] {
                fs.sync_dir(Path::new(dir)).await.unwrap();
            }
            let none = Vec::<OsString>::new();

            fs.rename(Path::new("a/f"), Path::new("b/g")).await.unwrap();
            assert_eq!(file.size().await.unwrap(), 1, "a handle follows the file");
            fs.crash();
            assert_eq!(fs.list(Path::new("a")).await.unwrap(), ["f"]);
            assert_eq!(fs.list(Path::new("b")).await.unwrap(), none);

            // One directory synced is not enough, whichever it is.
            for dir in ["a", "b"] {
                fs.rename(Path::new("a/f"), Path::new("b/g")).await.unwrap();
                fs.sync_dir(Path::new(dir)).await.unwrap();
                fs.crash();
                assert_eq!(fs.list(Path::new("a")).await.unwrap(), ["f"], "{dir}");
                assert_eq!(fs.list(Path::new("b")).await.unwrap(), none, "{dir}");
            }

            fs.rename(Path::new("a/f"), Path::new("b/g")).await.unwrap();
            fs.sync_dir(Path::new("b")).await.unwrap();
            fs.sync_dir(Path::new("a")).await.unwrap();
            fs.crash();
            assert_eq!(fs.list(Path::new("a")).await.unwrap(), none);
            assert_eq!(fs.list(Path::new("b")).await.unwrap(), ["g"]);

            // Within one directory, one sync covers both names.
            fs.rename(Path::new("b/g"), Path::new("b/h")).await.unwrap();
            fs.sync_dir(Path::new("b")).await.unwrap();
            fs.crash();
            assert_eq!(fs.list(Path::new("b")).await.unwrap(), ["h"]);
        });
    }

    #[test]
    fn a_crash_keeping_names_keeps_new_files_but_not_their_contents() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"abc".to_vec(), 0).await.0.unwrap();
            fs.open(Path::new("b"), OpenMode::Create).await.unwrap();
            fs.remove(Path::new("b")).await.unwrap();
            fs.crash_keeping_names();
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["a"]);
            let file = fs.open(Path::new("a"), OpenMode::Existing).await.unwrap();
            assert_eq!(file.size().await.unwrap(), 0);
        });
    }

    #[test]
    fn a_torn_crash_keeps_a_prefix_of_the_name_changes() {
        let fs = MemFs::new();
        block_on(async {
            for name in ["a", "b", "c"] {
                fs.open(Path::new(name), OpenMode::Create).await.unwrap();
            }
            let mut asked = 0;
            fs.crash_with(1, || {
                asked += 1;
                asked == 1
            });
            assert_eq!(asked, 2, "no more is asked after the first no");
            assert_eq!(fs.list(Path::new("")).await.unwrap(), ["a"]);
        });
    }

    #[test]
    fn refuses_what_a_file_system_refuses() {
        let fs = MemFs::new();
        block_on(async {
            let kind = |result: io::Result<()>| result.unwrap_err().kind();
            let open = fs.open(Path::new("none/f"), OpenMode::Create).await;
            assert_eq!(open.unwrap_err().kind(), io::ErrorKind::NotFound);
            fs.create_dir(Path::new("d")).await.unwrap();
            fs.create_dir(Path::new("d/e")).await.unwrap();
            fs.open(Path::new("d/f"), OpenMode::Create).await.unwrap();
            assert_eq!(
                kind(fs.create_dir(Path::new("d")).await),
                io::ErrorKind::AlreadyExists
            );
            assert_eq!(
                kind(fs.remove_dir(Path::new("d")).await),
                io::ErrorKind::DirectoryNotEmpty
            );
            assert_eq!(
                kind(fs.remove(Path::new("d")).await),
                io::ErrorKind::IsADirectory
            );
            assert_eq!(
                kind(fs.remove_dir(Path::new("d/f")).await),
                io::ErrorKind::NotADirectory
            );
            let open = fs.open(Path::new("d"), OpenMode::Create).await;
            assert_eq!(open.unwrap_err().kind(), io::ErrorKind::IsADirectory);
            assert_eq!(
                kind(fs.rename(Path::new("d"), Path::new("d/e/x")).await),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                kind(fs.rename(Path::new("d/f"), Path::new("d/e")).await),
                io::ErrorKind::AlreadyExists
            );
            assert_eq!(
                kind(fs.sync_dir(Path::new("d/f")).await),
                io::ErrorKind::NotADirectory
            );
            assert_eq!(
                kind(fs.sync_dir(Path::new("x")).await),
                io::ErrorKind::NotFound
            );
            let parent = fs.open(Path::new("../x"), OpenMode::Create).await;
            assert_eq!(parent.unwrap_err().kind(), io::ErrorKind::InvalidInput);
            fs.remove_dir(Path::new("d/e")).await.unwrap();
            fs.rename(Path::new("d"), Path::new("moved")).await.unwrap();
            assert_eq!(fs.list(Path::new("moved")).await.unwrap(), ["f"]);
        });
    }

    #[test]
    fn a_failed_directory_sync_leaves_names_volatile() {
        let fs = MemFs::new();
        block_on(async {
            fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.faults().fail_next_sync(io::ErrorKind::Other);
            assert!(fs.sync_dir(Path::new("")).await.is_err());
            fs.crash();
            assert_eq!(
                fs.list(Path::new("")).await.unwrap(),
                Vec::<OsString>::new()
            );
        });
    }

    async fn contents(file: &MemFile) -> Vec<u8> {
        let (_, buf) = file.read_at(Vec::with_capacity(64), 0).await;
        buf
    }

    #[test]
    fn a_misdirected_write_lands_elsewhere_and_reports_success() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"aaaabbbb".to_vec(), 0).await.0.unwrap();
            fs.faults().misdirect_next_write(4);
            let (n, _) = file.write_at(b"XY".to_vec(), 1).await;
            assert_eq!(n.unwrap(), 2);
            assert_eq!(contents(&file).await, b"aaaabXYb");
            // Before the start of the file it lands at the start.
            fs.faults().misdirect_next_write(-10);
            file.write_at(b"Z".to_vec(), 3).await.0.unwrap();
            assert_eq!(contents(&file).await, b"ZaaabXYb");
            // Only the next write is misdirected.
            file.write_at(b"Q".to_vec(), 7).await.0.unwrap();
            file.sync_data().await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            fs.crash();
            assert_eq!(contents(&file).await, b"ZaaabXYQ");
        });
    }

    #[test]
    fn a_lost_write_is_read_but_never_made_durable() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            file.write_at(b"aaaa".to_vec(), 0).await.0.unwrap();
            fs.faults().lose_next_write();
            file.write_at(b"LOST".to_vec(), 2).await.0.unwrap();
            // Writes after it reach the storage, and so does a later resize.
            file.write_at(b"k".to_vec(), 0).await.0.unwrap();
            file.write_at(b"tail".to_vec(), 8).await.0.unwrap();
            assert_eq!(contents(&file).await, b"kaLOST\0\0tail");
            file.sync_data().await.unwrap();
            assert_eq!(
                contents(&file).await,
                b"kaLOST\0\0tail",
                "reads still see it"
            );
            fs.crash();
            assert_eq!(contents(&file).await, b"kaaa\0\0\0\0tail");
            // After the crash, writes are stored again.
            file.write_at(b"ok".to_vec(), 2).await.0.unwrap();
            file.sync_data().await.unwrap();
            fs.crash();
            assert_eq!(contents(&file).await, b"kaok\0\0\0\0tail");
        });
    }

    #[test]
    fn a_flipped_bit_is_both_read_and_durable() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"ab".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            // b is 0x62, so flipping its bit 1, which is set, clears it, and
            // flipping it again sets it.
            assert!(fs.faults().flip_bit(Path::new("a"), 1, 1));
            assert_eq!(contents(&file).await, b"a`");
            fs.crash();
            assert_eq!(contents(&file).await, b"a`");
            assert!(fs.faults().flip_bit(Path::new("a"), 1, 1));
            assert_eq!(contents(&file).await, b"ab");
            assert!(!fs.faults().flip_bit(Path::new("a"), 2, 0), "past the end");
            assert!(!fs.faults().flip_bit(Path::new("b"), 0, 0), "no such file");
        });
    }

    #[test]
    fn a_flipped_bit_reaches_what_a_lost_write_left_on_the_storage() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(b"ab".to_vec(), 0).await.0.unwrap();
            file.sync_data().await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            fs.faults().lose_next_write();
            file.write_at(b"xy".to_vec(), 0).await.0.unwrap();
            // Bit 5 is set both in y, which reads see, and in b, which the
            // storage keeps, so flipping it clears it in both.
            assert!(fs.faults().flip_bit(Path::new("a"), 1, 5));
            assert_eq!(contents(&file).await, b"xY");
            file.sync_data().await.unwrap();
            fs.crash();
            assert_eq!(contents(&file).await, b"aB");
        });
    }
}
