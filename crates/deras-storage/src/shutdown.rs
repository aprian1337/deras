// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node's clean-shutdown marker (issue #80, ADR 0010).
//!
//! A graceful stop closes every partition log, then writes the marker in
//! the data directory as its last step. A start takes the marker away
//! before it writes anything, so a crash at any later point finds none.
//! Its presence says every partition was closed at its recovery point;
//! its absence says the node crashed or was killed.
//!
//! The marker informs the node, not the logs: each partition decides how
//! much to read from its own Raft state, which records whether it was
//! closed (ADR 0010), and checks that the segment agrees. A marker left
//! behind by mistake, say restored from a backup, never makes a log skip
//! a check.

use std::io;
use std::path::Path;

use deras_io::{File, Fs, OpenMode, write_all_at};

use crate::error::StorageError;
use crate::io::read_exact_at;

/// File name of the clean-shutdown marker in the data directory.
pub const CLEAN_SHUTDOWN_FILE: &str = "clean-shutdown";

/// Format version of the marker.
const VERSION: u32 = 1;
/// Length of the marker: magic, version and CRC32C of both.
const MARKER_LEN: usize = 16;

/// The marker's bytes: `DRSCLEAN`, the version, and the CRC32C of the 12
/// bytes before it, little-endian.
fn marker() -> [u8; MARKER_LEN] {
    let mut bytes = [0; MARKER_LEN];
    bytes[..8].copy_from_slice(b"DRSCLEAN");
    bytes[8..12].copy_from_slice(&VERSION.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..12]);
    bytes[12..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

/// Writes the clean-shutdown marker in `data_dir` and makes it durable.
/// Call it last in a graceful stop, after every partition log closed.
///
/// # Errors
///
/// [`StorageError::Io`] if the marker cannot be written or synced.
pub async fn mark_clean_shutdown<S: Fs>(fs: &S, data_dir: &Path) -> Result<(), StorageError> {
    let file = fs
        .open(&data_dir.join(CLEAN_SHUTDOWN_FILE), OpenMode::Create)
        .await
        .map_err(StorageError::io("create clean-shutdown marker"))?;
    file.set_len(0)
        .await
        .map_err(StorageError::io("write clean-shutdown marker"))?;
    write_all_at(&file, marker().to_vec(), 0)
        .await
        .0
        .map_err(StorageError::io("write clean-shutdown marker"))?;
    file.sync_data()
        .await
        .map_err(StorageError::io("sync clean-shutdown marker"))?;
    fs.sync_dir(data_dir)
        .await
        .map_err(StorageError::io("sync data directory"))
}

/// Takes the clean-shutdown marker from `data_dir`, durably, and returns
/// whether the last stop was clean: the marker was there and intact. Call
/// it first in a start, before any log opens.
///
/// # Errors
///
/// [`StorageError::Io`] if the marker cannot be read or removed.
pub async fn take_clean_shutdown<S: Fs>(fs: &S, data_dir: &Path) -> Result<bool, StorageError> {
    let path = data_dir.join(CLEAN_SHUTDOWN_FILE);
    let file = match fs.open(&path, OpenMode::Existing).await {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(StorageError::io("open clean-shutdown marker")(e)),
    };
    let len = file
        .size()
        .await
        .map_err(StorageError::io("read clean-shutdown marker"))?;
    let mut bytes = Vec::with_capacity(MARKER_LEN);
    if len == MARKER_LEN as u64 {
        read_exact_at(&file, &mut bytes, 0, MARKER_LEN)
            .await
            .map_err(StorageError::io("read clean-shutdown marker"))?;
    }
    drop(file);
    fs.remove(&path)
        .await
        .map_err(StorageError::io("remove clean-shutdown marker"))?;
    fs.sync_dir(data_dir)
        .await
        .map_err(StorageError::io("sync data directory"))?;
    Ok(bytes == marker())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests fail loudly")]

    use deras_io::mem::{MemFs, block_on};

    use super::*;

    const DIR: &str = "data";

    /// A file system holding the data directory, created durably.
    fn data_fs() -> MemFs {
        let fs = MemFs::new();
        block_on(async {
            fs.create_dir(Path::new(DIR)).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
        });
        fs
    }

    #[test]
    fn a_start_after_a_clean_stop_sees_it_once() {
        let fs = data_fs();
        let dir = Path::new(DIR);
        assert!(!block_on(take_clean_shutdown(&fs, dir)).unwrap());
        block_on(mark_clean_shutdown(&fs, dir)).unwrap();
        fs.crash();
        assert!(block_on(take_clean_shutdown(&fs, dir)).unwrap());
        // The start took the marker: a crash after it reads as a crash.
        fs.crash();
        assert!(!block_on(take_clean_shutdown(&fs, dir)).unwrap());
    }

    #[test]
    fn a_damaged_marker_reads_as_a_crash() {
        let fs = data_fs();
        let dir = Path::new(DIR);
        block_on(mark_clean_shutdown(&fs, dir)).unwrap();
        let path = dir.join(CLEAN_SHUTDOWN_FILE);
        assert!(fs.faults().flip_bit(&path, 9, 0));
        assert!(!block_on(take_clean_shutdown(&fs, dir)).unwrap());
        // Cut short, and empty.
        for len in [MARKER_LEN as u64 - 1, 0] {
            block_on(mark_clean_shutdown(&fs, dir)).unwrap();
            let file = block_on(fs.open(&path, OpenMode::Existing)).unwrap();
            block_on(file.set_len(len)).unwrap();
            drop(file);
            assert!(!block_on(take_clean_shutdown(&fs, dir)).unwrap());
        }
        let names = block_on(fs.list(dir)).unwrap();
        assert!(names.is_empty(), "{names:?}");
    }

    /// Writes `bytes` as the marker file.
    fn put_marker(fs: &MemFs, bytes: Vec<u8>) {
        let path = Path::new(DIR).join(CLEAN_SHUTDOWN_FILE);
        let file = block_on(fs.open(&path, OpenMode::Create)).unwrap();
        block_on(file.write_at(bytes, 0)).0.unwrap();
    }

    #[test]
    fn only_the_marker_of_this_version_reads_as_a_clean_stop() {
        let fs = data_fs();
        let dir = Path::new(DIR);
        // The format, spelled out: a name, the version and a checksum.
        let mut marker = b"DRSCLEAN\x01\0\0\0".to_vec();
        marker.extend_from_slice(&crc32c::crc32c(&marker).to_le_bytes());
        put_marker(&fs, marker);
        assert!(block_on(take_clean_shutdown(&fs, dir)).unwrap());
        for fill in [0, 1, 0xff] {
            put_marker(&fs, vec![fill; MARKER_LEN]);
            assert!(!block_on(take_clean_shutdown(&fs, dir)).unwrap());
        }
    }

    #[test]
    fn a_marker_that_cannot_be_opened_fails_the_start() {
        let fs = data_fs();
        let dir = Path::new(DIR);
        // A directory where the marker goes cannot be opened as a file: an
        // error other than a missing marker, which the start reports.
        block_on(fs.create_dir(&dir.join(CLEAN_SHUTDOWN_FILE))).unwrap();
        let err = block_on(take_clean_shutdown(&fs, dir)).unwrap_err();
        assert!(
            matches!(&err, StorageError::Io { source, .. } if source.kind() == io::ErrorKind::IsADirectory),
            "{err}"
        );
    }
}
