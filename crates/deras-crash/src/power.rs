// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Power losses: LazyFS drops the file data no sync covered, and the
//! [directory journal](crate::dirs) the changes to directories.

use std::fs;
use std::path::{Path, PathBuf};

use deras_io::{Rng, SeededRng};

use crate::dirs::{self, Places};
use crate::lazyfs::LazyFs;
use crate::plan::{Failure, KillPoint};

/// The file system of a run whose kills are power losses.
pub(crate) struct Power {
    lazy: LazyFs,
    places: Places,
    /// Whether a torn write is asked for that may not have happened.
    armed: bool,
}

impl Power {
    /// Mounts LazyFS in `work`, with a data directory on it.
    pub(crate) fn start(binary: &Path, work: &Path) -> Result<Self, String> {
        let lazy = LazyFs::start(binary, work)?;
        let places = Places::new(&lazy.mount_point().join("data"), work);
        Ok(Self {
            lazy,
            places,
            armed: false,
        })
    }

    /// The data directory, as the process to be killed sees it.
    pub(crate) fn data(&self) -> &Path {
        &self.places.data
    }

    /// The directory journal the process to be killed writes.
    pub(crate) fn journal(&self) -> &Path {
        &self.places.journal
    }

    /// Asks LazyFS to tear a write to come, if the kill point says so and
    /// there is a file to tear.
    pub(crate) fn arm(&mut self, kill: KillPoint, pick: u64) -> Result<(), Failure> {
        let Some((occurrence, persist)) = kill.torn else {
            return Ok(());
        };
        let mut files = Vec::new();
        list_files(&self.lazy.root().join("data"), &mut files);
        if let Some(file) = torn_target(files, pick) {
            self.lazy.torn_write(&file, occurrence, persist)?;
            self.armed = true;
        }
        Ok(())
    }

    /// Whether LazyFS stopped itself, as it does after a torn write.
    pub(crate) fn stopped(&mut self) -> Result<bool, Failure> {
        Ok(self.lazy.crashed()?)
    }

    /// Drops what was not synced, once the process is dead. Returns whether
    /// LazyFS had stopped itself.
    pub(crate) fn lose(&mut self, seed: u64) -> Result<bool, Failure> {
        let stopped = self.lazy.crashed()?;
        // A torn write that did not happen is still armed: only a restart
        // takes it away. A restart also loses the cache, as clearing it does.
        if self.armed || stopped {
            self.lazy.restart()?;
            self.armed = false;
        } else {
            self.lazy.clear_cache()?;
        }
        let mut rng = SeededRng::new(seed);
        dirs::lose(&self.places, |unsynced| {
            // Often none, so that one missing sync shows; else some.
            if rng.chance(1, 2) {
                return 0;
            }
            let count = u64::try_from(unsynced).unwrap_or(0);
            usize::try_from(rng.below(count + 1)).unwrap_or(0)
        })?;
        Ok(stopped)
    }
}

/// Every file below `dir`.
fn list_files(dir: &Path, files: &mut Vec<PathBuf>) {
    // What cannot be read is not torn.
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            list_files(&path, files);
        } else {
            files.push(path);
        }
    }
}

/// The newest segment file of a partition, or, when `pick` says so, any
/// other file, for a torn write to hit.
fn torn_target(mut files: Vec<PathBuf>, pick: u64) -> Option<PathBuf> {
    files.sort();
    let any = pick.is_multiple_of(4);
    if !any {
        // The files of a partition sort by the offset they start at.
        files.retain(|p| p.extension().is_some_and(|e| e == "log"));
        files.reverse();
        files.dedup_by(|a, b| a.parent() == b.parent());
    }
    let index = usize::try_from(pick / 4)
        .unwrap_or(0)
        .checked_rem(files.len())?;
    Some(files.swap_remove(index))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn torn_writes_hit_the_newest_segment_or_any_file() {
        let files: Vec<PathBuf> = ["p/0.log", "p/0.idx", "p/8.log", "q/0.log", "q/meta"]
            .iter()
            .map(PathBuf::from)
            .collect();
        let hit = |pick| torn_target(files.clone(), pick).unwrap();
        for pick in (0..64).filter(|p| p % 4 != 0) {
            assert!([Path::new("p/8.log"), Path::new("q/0.log")].contains(&hit(pick).as_path()));
        }
        assert!((0..64).any(|pick| hit(pick) == Path::new("p/8.log")));
        assert!((0..64).any(|pick| hit(pick) == Path::new("q/0.log")));
        assert!((0..64).any(|pick| hit(pick) == Path::new("q/meta")));
        assert_eq!(torn_target(Vec::new(), 1), None);
        assert_eq!(torn_target(vec!["meta".into()], 1), None);
    }
}
