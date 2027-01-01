// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Lets the disk rest between runs. Many disks take a few gigabytes much
//! faster than they can go on, and put them away later. A system that came
//! after one that wrote a lot would then find a slower disk than the others.

use std::fs;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

/// How long it rests at most, and what it puts away in a second meanwhile,
/// with room to spare.
pub const MOST: Duration = Duration::from_secs(25);
const PUT_AWAY: u64 = 250_000_000;
const LEAST: Duration = Duration::from_secs(1);

/// What has to be free before a run, in bytes, and how much of the disk in
/// percent. A run can write a few gigabytes, and some systems refuse writes
/// while the disk is almost full, which would look like a failure of theirs.
const FREE: u64 = 10_000_000_000;
const FREE_PERCENT: u64 = 6;

/// The disk under a directory.
pub struct Disk {
    directory: PathBuf,
    counts: Option<PathBuf>,
    written: u64,
}

impl Disk {
    pub fn under(directory: &Path) -> Self {
        let device = fs::metadata(directory).ok().map(|it| it.dev());
        let counts = device.map(|device| {
            let (major, minor) = (rustix::fs::major(device), rustix::fs::minor(device));
            PathBuf::from(format!("/sys/dev/block/{major}:{minor}/stat"))
        });
        let directory = directory.to_owned();
        let mut disk = Self {
            directory,
            counts,
            written: 0,
        };
        disk.written = disk.written().unwrap_or(0);
        disk
    }

    /// Bytes written to it since the machine started.
    fn written(&self) -> Option<u64> {
        let counts = fs::read_to_string(self.counts.as_ref()?).ok()?;
        let sectors: u64 = counts.split_whitespace().nth(6)?.parse().ok()?;
        Some(sectors * 512)
    }

    /// Waits until the disk had the time to put away what was written since
    /// the last rest.
    ///
    /// # Errors
    ///
    /// If too little of it is free for the next run to say anything.
    pub fn rest(&mut self) -> Result<(), String> {
        if let Ok(room) = rustix::fs::statvfs(&self.directory) {
            let (free, all) = (room.f_bavail * room.f_frsize, room.f_blocks * room.f_frsize);
            let needed = needed(all);
            if free < needed {
                return Err(format!(
                    "{} has {} GB free, and a run needs {} GB",
                    self.directory.display(),
                    free / 1_000_000_000,
                    needed / 1_000_000_000,
                ));
            }
        }
        let written = self.written();
        let since = written.map(|written| written.saturating_sub(self.written));
        self.written = written.unwrap_or(0);
        thread::sleep(for_bytes(since));
        Ok(())
    }
}

/// What has to be free of a disk of `all` bytes.
fn needed(all: u64) -> u64 {
    FREE + all / 100 * FREE_PERCENT
}

/// How long the disk rests after `written` bytes. Not known, the longest.
fn for_bytes(written: Option<u64>) -> Duration {
    let needed = |bytes: u64| Duration::from_millis(bytes / (PUT_AWAY / 1000));
    written.map_or(MOST, |bytes| needed(bytes).clamp(LEAST, MOST))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_larger_disk_has_to_have_more_free() {
        assert_eq!(needed(0), FREE);
        assert_eq!(needed(1_000_000_000_000), 70_000_000_000);
    }

    #[test]
    fn a_disk_rests_as_long_as_it_worked() {
        assert_eq!(for_bytes(Some(0)), LEAST);
        assert_eq!(for_bytes(Some(1_000_000_000)), Duration::from_secs(4));
        assert_eq!(for_bytes(Some(u64::MAX)), MOST);
        assert_eq!(for_bytes(None), MOST);
    }
}
