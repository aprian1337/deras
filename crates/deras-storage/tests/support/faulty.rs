// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A file system over [`MemFs`] that fails or stalls chosen operations on
//! chosen files, which the one-shot faults of `MemFs` cannot aim, and counts
//! reads, writes and resizes by file extension.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::path::Path;
use std::rc::Rc;

use deras_io::mem::{MemFile, MemFs};
use deras_io::{BufResult, File, Fs, OpenMode, Space};

/// An operation a plan can fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Write,
    Sync,
    SetLen,
    /// Syncing a directory; the extension is that of the directory's name.
    SyncDir,
    /// Opening a file, whatever the mode.
    Open,
    /// Removing a file.
    Remove,
    /// Listing a directory, given by its name and no extension.
    List,
    /// Creating a directory, given by its name and no extension.
    CreateDir,
}

/// What goes wrong next.
#[derive(Debug, Default)]
pub(crate) struct Plan {
    /// Fail the next such operation on a file with this extension.
    pub(crate) fail: Option<(Op, &'static str)>,
    /// How many such opens go well first; other operations fail at once.
    pub(crate) after: usize,
    /// How it fails, unless with an error of kind `Other`, or
    /// `PermissionDenied` for an open.
    pub(crate) kind: Option<io::ErrorKind>,
    /// Make every write wait for one more poll before it runs.
    pub(crate) stall_writes: bool,
    /// Reads by extension: calls, and bytes returned.
    pub(crate) reads: BTreeMap<String, Traffic>,
    /// Writes by extension: calls, and bytes written.
    pub(crate) writes: BTreeMap<String, Traffic>,
    /// `set_len` calls by extension.
    pub(crate) set_lens: BTreeMap<String, usize>,
}

/// Reads or writes made to the files with one extension.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Traffic {
    pub(crate) calls: usize,
    pub(crate) bytes: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct Faulty {
    pub(crate) mem: MemFs,
    pub(crate) plan: Rc<RefCell<Plan>>,
}

impl Default for Faulty {
    /// Over [`super::partition_fs`], so the partition directories exist.
    fn default() -> Self {
        Self {
            mem: super::partition_fs(),
            plan: Rc::default(),
        }
    }
}

impl Faulty {
    pub(crate) fn fail(&self, op: Op, extension: &'static str) {
        self.fail_as(op, extension, None);
    }

    /// The same, with an error of `kind`.
    pub(crate) fn fail_as(
        &self,
        op: Op,
        extension: &'static str,
        kind: impl Into<Option<io::ErrorKind>>,
    ) {
        let mut plan = self.plan.borrow_mut();
        plan.fail = Some((op, extension));
        plan.after = 0;
        plan.kind = kind.into();
    }

    /// Fails `op` on the file or directory `what` names if that is planned.
    fn trip(&self, op: Op, what: Option<&OsStr>) -> io::Result<()> {
        let what = what.unwrap_or_default();
        let mut plan = self.plan.borrow_mut();
        if plan
            .fail
            .is_some_and(|(planned, ext)| planned == op && *ext == *what)
        {
            plan.fail = None;
            return Err(plan.kind.map_or_else(failure, io::Error::from));
        }
        Ok(())
    }

    /// Reads of files with `extension` since the counts were last reset.
    pub(crate) fn reads(&self, extension: &str) -> Traffic {
        self.plan
            .borrow()
            .reads
            .get(extension)
            .copied()
            .unwrap_or_default()
    }

    /// Writes to files with `extension` since the counts were last reset.
    pub(crate) fn writes(&self, extension: &str) -> Traffic {
        self.plan
            .borrow()
            .writes
            .get(extension)
            .copied()
            .unwrap_or_default()
    }

    /// `set_len` calls on files with `extension` since the last reset.
    pub(crate) fn set_lens(&self, extension: &str) -> usize {
        self.plan
            .borrow()
            .set_lens
            .get(extension)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn reset_counts(&self) {
        let mut plan = self.plan.borrow_mut();
        plan.reads.clear();
        plan.writes.clear();
        plan.set_lens.clear();
    }
}

#[derive(Debug)]
pub(crate) struct FaultyFile {
    file: MemFile,
    extension: String,
    plan: Rc<RefCell<Plan>>,
}

impl FaultyFile {
    fn fails(&self, op: Op) -> bool {
        let mut plan = self.plan.borrow_mut();
        let hit = plan
            .fail
            .is_some_and(|(o, ext)| o == op && ext == self.extension);
        if hit {
            plan.fail = None;
        }
        hit
    }
}

fn failure() -> io::Error {
    io::Error::other("injected")
}

/// Returns pending once, then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl Fs for Faulty {
    type File = FaultyFile;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<FaultyFile> {
        let extension = path
            .extension()
            .map_or_else(String::new, |e| e.to_string_lossy().into_owned());
        {
            let mut plan = self.plan.borrow_mut();
            if plan
                .fail
                .is_some_and(|(op, ext)| op == Op::Open && ext == extension)
                && {
                    plan.after = plan.after.wrapping_sub(1);
                    plan.after == usize::MAX
                }
            {
                plan.fail = None;
                return Err(io::Error::from(io::ErrorKind::PermissionDenied));
            }
        }
        let file = self.mem.open(path, mode).await?;
        Ok(FaultyFile {
            file,
            extension,
            plan: Rc::clone(&self.plan),
        })
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        self.trip(Op::Remove, path.extension())?;
        self.mem.remove(path).await
    }

    async fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.trip(Op::List, dir.file_name())?;
        self.mem.list(dir).await
    }

    async fn list_dirs(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.mem.list_dirs(dir).await
    }

    async fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.trip(Op::CreateDir, path.file_name())?;
        self.mem.create_dir(path).await
    }

    async fn remove_dir(&self, path: &Path) -> io::Result<()> {
        self.mem.remove_dir(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.mem.rename(from, to).await
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let extension = dir
            .extension()
            .map_or_else(String::new, |e| e.to_string_lossy().into_owned());
        let planned = {
            let mut plan = self.plan.borrow_mut();
            let planned = plan
                .fail
                .is_some_and(|(op, ext)| op == Op::SyncDir && ext == extension);
            if planned {
                plan.fail = None;
            }
            planned
        };
        if planned {
            return Err(failure());
        }
        self.mem.sync_dir(dir).await
    }

    async fn space(&self, path: &Path) -> io::Result<Space> {
        self.mem.space(path).await
    }
}

impl File for FaultyFile {
    async fn read_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let (result, buf) = self.file.read_at(buf, pos).await;
        let mut plan = self.plan.borrow_mut();
        let reads = plan.reads.entry(self.extension.clone()).or_default();
        reads.calls += 1;
        reads.bytes += result.as_ref().map_or(0, |&n| n);
        (result, buf)
    }

    async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let stall = self.plan.borrow().stall_writes;
        if stall {
            YieldOnce(false).await;
        }
        if self.fails(Op::Write) {
            return (Err(failure()), buf);
        }
        let (result, buf) = self.file.write_at(buf, pos).await;
        let mut plan = self.plan.borrow_mut();
        let writes = plan.writes.entry(self.extension.clone()).or_default();
        writes.calls += 1;
        writes.bytes += result.as_ref().map_or(0, |&n| n);
        drop(plan);
        (result, buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        if self.fails(Op::Sync) {
            return Err(failure());
        }
        self.file.sync_data().await
    }

    async fn size(&self) -> io::Result<u64> {
        self.file.size().await
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        if self.fails(Op::SetLen) {
            let kind = self.plan.borrow().kind;
            return Err(kind.map_or_else(failure, io::Error::from));
        }
        *self
            .plan
            .borrow_mut()
            .set_lens
            .entry(self.extension.clone())
            .or_default() += 1;
        self.file.set_len(len).await
    }
}
