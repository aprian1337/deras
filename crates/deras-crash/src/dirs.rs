// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a power loss does to directories.
//!
//! LazyFS holds back file data only: a file that was created, renamed or
//! removed is so on the file system under it at once, synced or not. This
//! journal holds the rest to account. The node's file system writes down
//! every change to a directory, and every directory sync that made changes
//! durable. After the kill, [`lose`] takes back changes no sync covered:
//! files and directories made are removed, those renamed get their old name
//! back, and those removed come back, because a removal only moves the file
//! aside until its directory is synced.
//!
//! A file system may still have written some of the unsynced changes, in
//! the order they were made, so a seeded number of the oldest survive.
//!
//! The journal is outside the node's data directory and not on LazyFS. A
//! kill cannot lose what was written to it.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A change to a directory, or what became of earlier ones. Paths are below
/// the data directory.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Entry {
    /// A file or directory was made.
    Made(PathBuf),
    /// An empty directory was removed.
    Unmade(PathBuf),
    /// A file is moved aside, so that it can come back.
    Removed(PathBuf),
    /// A file or directory gets another name, after what had that name is
    /// moved aside. Written before it happens, since it takes two steps.
    Renamed(PathBuf, PathBuf),
    /// The change with this number happened in full.
    Done(u64),
    /// Every change in this directory with a lower number is durable.
    Synced(PathBuf, u64),
}

impl Entry {
    fn line(&self, id: u64) -> String {
        let (kind, a, b) = match self {
            Self::Made(p) => ("made", p.display().to_string(), String::new()),
            Self::Unmade(p) => ("unmade", p.display().to_string(), String::new()),
            Self::Removed(p) => ("removed", p.display().to_string(), String::new()),
            Self::Renamed(from, to) => (
                "renamed",
                from.display().to_string(),
                to.display().to_string(),
            ),
            Self::Done(n) => ("done", n.to_string(), String::new()),
            Self::Synced(dir, n) => ("synced", dir.display().to_string(), n.to_string()),
        };
        format!("{id}\t{kind}\t{a}\t{b}\n")
    }

    fn parse(line: &str) -> Result<(u64, Self), String> {
        let bad = || format!("the directory journal holds `{line}`");
        let mut parts = line.split('\t');
        let mut next = || parts.next().ok_or_else(bad);
        let id = next()?.parse().map_err(|_| bad())?;
        let (kind, a, b) = (next()?, next()?, next()?);
        let entry = match kind {
            "made" => Self::Made(a.into()),
            "unmade" => Self::Unmade(a.into()),
            "removed" => Self::Removed(a.into()),
            "renamed" => Self::Renamed(a.into(), b.into()),
            "done" => Self::Done(a.parse().map_err(|_| bad())?),
            "synced" => Self::Synced(a.into(), b.parse().map_err(|_| bad())?),
            _ => return Err(bad()),
        };
        Ok((id, entry))
    }

    /// The directories whose sync makes the change durable.
    fn dirs(&self) -> Vec<&Path> {
        match self {
            Self::Made(p) | Self::Unmade(p) | Self::Removed(p) => vec![dir_of(p)],
            Self::Renamed(from, to) => vec![dir_of(from), dir_of(to)],
            Self::Done(_) | Self::Synced(..) => Vec::new(),
        }
    }
}

fn dir_of(path: &Path) -> &Path {
    path.parent().unwrap_or_else(|| Path::new(""))
}

/// Where a run keeps the journal and the files moved aside.
#[derive(Clone, Debug)]
pub(crate) struct Places {
    /// The node's data directory.
    pub(crate) data: PathBuf,
    /// Beside it, on the same file system: what was removed or replaced and
    /// is not yet gone for good, by the number of the change.
    pub(crate) aside: PathBuf,
    /// The journal.
    pub(crate) journal: PathBuf,
}

impl Places {
    /// Those for a data directory, with the journal in `work`.
    pub(crate) fn new(data: &Path, work: &Path) -> Self {
        Self {
            data: data.to_owned(),
            aside: data.with_extension("aside"),
            journal: work.join("directories.log"),
        }
    }
}

/// The journal of a running node, shared by its shards.
#[derive(Clone, Debug)]
pub(crate) struct Journal(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    places: Places,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    file: File,
    next: u64,
    /// Files moved aside, with the directories whose sync lets them go.
    aside: Vec<(u64, Vec<PathBuf>)>,
}

impl Journal {
    pub(crate) fn open(places: Places) -> io::Result<Self> {
        fs::create_dir_all(&places.aside)?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&places.journal)?;
        Ok(Self(Arc::new(Shared {
            places,
            state: Mutex::new(State {
                file,
                next: 0,
                aside: Vec::new(),
            }),
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn note(&self, entry: &Entry) -> io::Result<u64> {
        let mut state = self.state();
        let id = state.next;
        state.file.write_all(entry.line(id).as_bytes())?;
        state.next += 1;
        if matches!(entry, Entry::Removed(_) | Entry::Renamed(..)) {
            let dirs = entry.dirs().into_iter().map(Path::to_path_buf).collect();
            state.aside.push((id, dirs));
        }
        Ok(id)
    }

    /// Whether something is at `path` in the data directory.
    pub(crate) fn exists(&self, path: &Path) -> bool {
        self.0.places.data.join(path).symlink_metadata().is_ok()
    }

    /// Notes that a file or directory was made.
    pub(crate) fn made(&self, path: &Path) -> io::Result<()> {
        self.note(&Entry::Made(path.to_owned())).map(drop)
    }

    /// Notes that an empty directory was removed.
    pub(crate) fn unmade(&self, path: &Path) -> io::Result<()> {
        self.note(&Entry::Unmade(path.to_owned())).map(drop)
    }

    /// Notes that the file at `path` is about to be removed, and returns
    /// where to move it.
    pub(crate) fn removing(&self, path: &Path) -> io::Result<PathBuf> {
        let id = self.note(&Entry::Removed(path.to_owned()))?;
        Ok(self.aside(id))
    }

    /// Notes that `from` is about to be renamed, and returns the number of
    /// the change and where to move what is at `to` now.
    pub(crate) fn renaming(&self, from: &Path, to: &Path) -> io::Result<(u64, PathBuf)> {
        let id = self.note(&Entry::Renamed(from.to_owned(), to.to_owned()))?;
        Ok((id, self.aside(id)))
    }

    /// Notes that change `id` happened in full.
    pub(crate) fn done(&self, id: u64) -> io::Result<()> {
        self.note(&Entry::Done(id)).map(drop)
    }

    /// The number the next change gets: what a sync that starts now covers
    /// comes before it.
    pub(crate) fn next(&self) -> u64 {
        self.state().next
    }

    /// Notes that `dir` was synced with every change before `below`, and
    /// lets go of what those removed.
    pub(crate) fn synced(&self, dir: &Path, below: u64) -> io::Result<()> {
        self.note(&Entry::Synced(dir.to_owned(), below))?;
        let mut gone = Vec::new();
        self.state().aside.retain_mut(|(id, dirs)| {
            if *id < below {
                dirs.retain(|d| d != dir);
            }
            if dirs.is_empty() {
                gone.push(*id);
            }
            !dirs.is_empty()
        });
        for id in gone {
            // It may never have been there: a rename that replaced nothing.
            let _removed = fs::remove_file(self.0.places.data.join(self.aside(id)));
        }
        Ok(())
    }

    /// Where change `id` moves a file, as a path from the data directory.
    fn aside(&self, id: u64) -> PathBuf {
        let name = self.0.places.aside.file_name().unwrap_or_default();
        Path::new("..").join(name).join(id.to_string())
    }
}

/// Takes back changes to directories that no sync covered, as a power loss
/// does, and starts an empty journal. `survivors` picks how many of them, of
/// the number it is given, reached the disk all the same. Returns how many
/// were taken back.
pub(crate) fn lose(
    places: &Places,
    survivors: impl FnOnce(usize) -> usize,
) -> Result<usize, String> {
    let text = match fs::read_to_string(&places.journal) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(format!("the directory journal cannot be read: {e}")),
    };
    let entries = text
        .lines()
        .map(Entry::parse)
        .collect::<Result<Vec<_>, _>>()?;
    let lost = unsynced(&entries, survivors);
    for &(id, entry) in lost.iter().rev() {
        take_back(places, *id, entry)
            .map_err(|e| format!("change {id}, {entry:?}, cannot be taken back: {e}"))?;
    }
    let started_again = fs::remove_dir_all(&places.aside)
        .and_then(|()| fs::create_dir(&places.aside))
        .and_then(|()| fs::write(&places.journal, ""));
    started_again.map_err(|e| format!("the directory journal cannot start again: {e}"))?;
    Ok(lost.len())
}

/// The changes a power loss takes, in the order they were made.
fn unsynced(
    entries: &[(u64, Entry)],
    survivors: impl FnOnce(usize) -> usize,
) -> Vec<&(u64, Entry)> {
    let mut synced: HashMap<&Path, u64> = HashMap::new();
    let mut done = Vec::new();
    for (_, entry) in entries {
        match entry {
            Entry::Synced(dir, below) => {
                let covered = synced.entry(dir).or_default();
                *covered = (*covered).max(*below);
            }
            Entry::Done(id) => done.push(*id),
            _ => {}
        }
    }
    let lost: Vec<&(u64, Entry)> = entries
        .iter()
        .filter(|(id, entry)| {
            entry
                .dirs()
                .iter()
                .any(|dir| synced.get(dir).is_none_or(|below| id >= below))
        })
        .collect();
    let mut survive = survivors(lost.len());
    lost.into_iter()
        .filter(|(id, entry)| {
            // A rename that was cut short happened in neither way yet.
            let whole = !matches!(entry, Entry::Renamed(..)) || done.contains(id);
            if survive > 0 {
                survive -= 1;
                !whole
            } else {
                true
            }
        })
        .collect()
}

fn take_back(places: &Places, id: u64, entry: &Entry) -> io::Result<()> {
    let at = |path: &Path| places.data.join(path);
    let aside = places.aside.join(id.to_string());
    // What was written down may not have happened: the kill came first. Or
    // the directory it happened in was removed for good.
    let missing_is_fine = |result: io::Result<()>| match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    };
    match entry {
        Entry::Made(path) => {
            let path = at(path);
            let is_dir = path.symlink_metadata().is_ok_and(|m| m.is_dir());
            missing_is_fine(if is_dir {
                fs::remove_dir_all(path)
            } else {
                fs::remove_file(path)
            })
        }
        Entry::Unmade(path) => missing_is_fine(fs::create_dir(at(path))),
        Entry::Removed(path) => missing_is_fine(fs::rename(aside, at(path))),
        Entry::Renamed(from, to) => {
            missing_is_fine(fs::rename(at(to), at(from)))?;
            missing_is_fine(fs::rename(aside, at(to)))
        }
        Entry::Done(_) | Entry::Synced(..) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use deras_io::compio::{CompioFs, Driver, runtime};
    use deras_io::{File as _, Fs, OpenMode};

    use super::*;
    use crate::sync::Changed;

    /// A data directory that is gone at the end of the test.
    struct Home(PathBuf);

    impl Drop for Home {
        fn drop(&mut self) {
            let _removed = fs::remove_dir_all(&self.0);
        }
    }

    /// Runs `write` on a fresh data directory, loses what was not synced but
    /// for `survive` changes, and returns what is left, with contents.
    fn after(
        name: &str,
        survive: usize,
        write: impl AsyncFnOnce(&Changed<CompioFs>),
    ) -> Vec<(String, String)> {
        let home = Home(std::env::temp_dir().join(format!(
            "deras-crash-dirs-{name}-{survive}-{}",
            std::process::id()
        )));
        let places = Places::new(&home.0.join("data"), &home.0);
        fs::create_dir_all(&places.data).unwrap();
        let fs = Changed {
            dirs: Some(Journal::open(places.clone()).unwrap()),
            ..Changed::new(CompioFs::new(&places.data))
        };
        let rt = runtime(Driver::Polling).unwrap();
        rt.block_on(write(&fs));
        lose(&places, |_| survive).unwrap();
        assert_eq!(fs::read_dir(&places.aside).unwrap().count(), 0);
        let mut found = Vec::new();
        list(&places.data, "", &mut found);
        found
    }

    fn list(dir: &Path, prefix: &str, found: &mut Vec<(String, String)>) {
        let mut names: Vec<_> = fs::read_dir(dir).unwrap().map(Result::unwrap).collect();
        names.sort_by_key(fs::DirEntry::file_name);
        for entry in names {
            let name = format!("{prefix}{}", entry.file_name().display());
            if entry.path().is_dir() {
                found.push((format!("{name}/"), String::new()));
                list(&entry.path(), &format!("{name}/"), found);
            } else {
                found.push((name, fs::read_to_string(entry.path()).unwrap()));
            }
        }
    }

    async fn put(fs: &Changed<CompioFs>, path: &str, text: &str) {
        let file = fs.open(Path::new(path), OpenMode::Create).await.unwrap();
        file.write_at(text.as_bytes().to_vec(), 0).await.0.unwrap();
    }

    fn files(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(n, t)| ((*n).to_owned(), (*t).to_owned()))
            .collect()
    }

    /// Everything a node does to directories, with a sync at `sync`.
    async fn changes(fs: &Changed<CompioFs>, sync: bool) {
        let root = Path::new("");
        put(fs, "kept", "old").await;
        put(fs, "gone", "still here").await;
        fs.create_dir(Path::new("empty")).await.unwrap();
        fs.sync_dir(root).await.unwrap();

        put(fs, "kept.new", "new").await;
        fs.rename(Path::new("kept.new"), Path::new("kept"))
            .await
            .unwrap();
        fs.remove(Path::new("gone")).await.unwrap();
        fs.remove_dir(Path::new("empty")).await.unwrap();
        fs.create_dir(Path::new("dir")).await.unwrap();
        put(fs, "dir/inside", "x").await;
        fs.sync_dir(Path::new("dir")).await.unwrap();
        if sync {
            fs.sync_dir(root).await.unwrap();
        }
    }

    #[test]
    fn a_power_loss_takes_back_what_no_sync_covered() {
        assert_eq!(
            after("lost", 0, async |fs| changes(fs, false).await),
            files(&[("empty/", ""), ("gone", "still here"), ("kept", "old")])
        );
    }

    #[test]
    fn synced_changes_stay() {
        let expected = files(&[("dir/", ""), ("dir/inside", "x"), ("kept", "new")]);
        assert_eq!(
            after("synced", 0, async |fs| changes(fs, true).await),
            expected
        );
        // As do those the file system wrote by itself.
        assert_eq!(
            after("written", 9, async |fs| changes(fs, false).await),
            expected
        );
        // Of those it writes the oldest first.
        assert_eq!(
            after("some", 2, async |fs| changes(fs, false).await),
            files(&[("empty/", ""), ("gone", "still here"), ("kept", "new")])
        );
    }

    #[test]
    fn what_was_in_a_directory_that_is_gone_stays_gone() {
        let left = after("inner", 0, async |fs| {
            let (outer, inner) = (Path::new("outer"), Path::new("outer/inner"));
            fs.create_dir(outer).await.unwrap();
            fs.create_dir(inner).await.unwrap();
            put(fs, "outer/inner/f", "x").await;
            for dir in [inner, outer, Path::new("")] {
                fs.sync_dir(dir).await.unwrap();
            }
            fs.remove(Path::new("outer/inner/f")).await.unwrap();
            fs.remove_dir(inner).await.unwrap();
            fs.remove_dir(outer).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
        });
        assert_eq!(left, files(&[]));
    }

    #[test]
    fn a_rename_cut_short_did_not_happen() {
        let left = after("cut", 9, async |fs| {
            put(fs, "to", "old").await;
            put(fs, "from", "new").await;
            fs.sync_dir(Path::new("")).await.unwrap();
            let journal = fs.dirs.as_ref().unwrap();
            let (_, aside) = journal
                .renaming(Path::new("from"), Path::new("to"))
                .unwrap();
            fs.fs.rename(Path::new("to"), &aside).await.unwrap();
        });
        assert_eq!(left, files(&[("from", "new"), ("to", "old")]));
    }

    #[test]
    fn failed_changes_leave_nothing_to_take_back() {
        let left = after("failed", 0, async |fs| {
            assert!(fs.remove(Path::new("none")).await.is_err());
            assert!(
                fs.rename(Path::new("none"), Path::new("other"))
                    .await
                    .is_err()
            );
            put(fs, "there", "x").await;
            fs.sync_dir(Path::new("")).await.unwrap();
            // Opened again, not made.
            put(fs, "there", "y").await;
            let again = fs.open(Path::new("there"), OpenMode::CreateNew).await;
            assert!(again.is_err());
        });
        assert_eq!(left, files(&[("there", "y")]));
    }

    #[test]
    fn a_sync_left_out_loses_everything() {
        let left = after("dropped", 0, async |fs| {
            let fs = Changed {
                drop_dir_sync: true,
                ..fs.clone()
            };
            put(&fs, "f", "x").await;
            fs.sync_dir(Path::new("")).await.unwrap();
        });
        assert_eq!(left, files(&[]));
    }
}
