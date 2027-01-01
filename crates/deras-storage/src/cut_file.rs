// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The file that says what is no longer there of a partition (ADR 0020).
//!
//! There is one for each partition that ever removed a message its segments
//! may still hold. It is written whole under another name, synced and renamed
//! into place, so a crash leaves the old file or the new one.
//!
//! ```text
//! offset  size  field
//!      0     4  magic          "DRCT"
//!      4     2  version        1, little-endian
//!      6    16  partition_uid  big-endian
//!     22     n  body           what the engine wrote
//!   22+n     4  crc            CRC32C of everything before
//! ```

use std::io;
use std::path::Path;

use deras_io::{File, Fs, OpenMode};
use deras_proto::PartitionUid;

use crate::error::StorageError;
use crate::partition::io_error;

/// The name of the file in the partition's directory.
pub const CUT_FILE: &str = "cut.state";

const MAGIC: &[u8; 4] = b"DRCT";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 22;

/// The most a file may hold: a million subjects with long names stay below.
const MAX_LEN: u64 = 1 << 30;

/// Why a file cannot be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CutFileError {
    /// It is too short, too long, or not such a file.
    #[error("it is not a file of this kind")]
    Kind,
    /// A newer version wrote it.
    #[error("its version {0} is not known to this build")]
    Version(u16),
    /// Its checksum is wrong.
    #[error("its checksum is wrong")]
    Checksum,
    /// It is of another partition.
    #[error("it is of partition {0}")]
    Partition(PartitionUid),
}

/// Writes `body` as the cut of `partition`, whose directory is `dir`. Once
/// this returns, it is on the disk.
///
/// # Errors
///
/// [`StorageError::Io`]; the file from before is still there then.
pub async fn write_cut<S: Fs>(
    fs: &S,
    dir: &Path,
    partition: PartitionUid,
    body: &[u8],
) -> Result<(), StorageError> {
    let mut bytes = Vec::with_capacity(HEADER_LEN + body.len() + 4);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&partition.get().to_be_bytes());
    bytes.extend_from_slice(body);
    let crc = crc32c::crc32c(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    replace(fs, dir, bytes).await.map_err(io_error("write cut"))
}

async fn replace<S: Fs>(fs: &S, dir: &Path, bytes: Vec<u8>) -> io::Result<()> {
    let temp = dir.join(format!("{CUT_FILE}.tmp"));
    let len = bytes.len() as u64;
    let file = fs.open(&temp, OpenMode::Create).await?;
    let (written, _) = deras_io::write_all_at(&file, bytes, 0).await;
    written?;
    file.set_len(len).await?;
    file.sync_data().await?;
    drop(file);
    fs.rename(&temp, &dir.join(CUT_FILE)).await?;
    fs.sync_dir(dir).await
}

/// Reads the cut of `partition` from its directory, or `None` if it has none.
///
/// # Errors
///
/// [`StorageError::Io`] if the file cannot be read; `Ok(Some(Err(_)))` if it
/// can, and is of no use.
pub async fn read_cut<S: Fs>(
    fs: &S,
    dir: &Path,
    partition: PartitionUid,
) -> Result<Option<Result<Vec<u8>, CutFileError>>, StorageError> {
    let bytes = match read_all(fs, &dir.join(CUT_FILE)).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error("read cut")(error)),
    };
    Ok(Some(check(bytes, partition)))
}

/// The bytes of a file, or none if it is longer than any cut.
async fn read_all<S: Fs>(fs: &S, path: &Path) -> io::Result<Vec<u8>> {
    let file = fs.open(path, OpenMode::Existing).await?;
    let len = file.size().await?;
    let len = usize::try_from(if len > MAX_LEN { 0 } else { len }).unwrap_or(0);
    let mut bytes = Vec::with_capacity(len);
    while bytes.len() < len {
        let at = bytes.len() as u64;
        let (read, back) = file.read_at(bytes, at).await;
        bytes = back;
        if read? == 0 {
            break;
        }
    }
    Ok(bytes)
}

fn check(mut bytes: Vec<u8>, partition: PartitionUid) -> Result<Vec<u8>, CutFileError> {
    let (header, crc) = bytes
        .split_last_chunk::<4>()
        .and_then(|(rest, crc)| Some((rest.first_chunk::<HEADER_LEN>()?, crc)))
        .ok_or(CutFileError::Kind)?;
    let (magic, rest) = header.split_at(4);
    let (version, uid) = rest.split_at(2);
    if magic != MAGIC {
        return Err(CutFileError::Kind);
    }
    let version = u16::from_le_bytes(version.try_into().unwrap_or_default());
    if version != VERSION {
        return Err(CutFileError::Version(version));
    }
    let end = bytes.len() - 4;
    if crc32c::crc32c(&bytes[..end]) != u32::from_le_bytes(*crc) {
        return Err(CutFileError::Checksum);
    }
    let uid = PartitionUid::new(u128::from_be_bytes(uid.try_into().unwrap_or_default()));
    if uid != partition {
        return Err(CutFileError::Partition(uid));
    }
    bytes.truncate(end);
    bytes.drain(..HEADER_LEN);
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};

    use super::*;

    const P: PartitionUid = PartitionUid::new(7);

    fn read(fs: &MemFs, partition: PartitionUid) -> Option<Result<Vec<u8>, CutFileError>> {
        block_on(read_cut(fs, Path::new("p"), partition)).unwrap()
    }

    fn put(fs: &MemFs, bytes: Vec<u8>) {
        block_on(replace(fs, Path::new("p"), bytes)).unwrap();
    }

    #[test]
    fn what_was_written_last_is_read_back() {
        let fs = MemFs::new();
        block_on(fs.create_dir(Path::new("p"))).unwrap();
        assert_eq!(read(&fs, P), None);
        for body in [&b"first, and longer"[..], b"second", b""] {
            block_on(write_cut(&fs, Path::new("p"), P, body)).unwrap();
            assert_eq!(read(&fs, P), Some(Ok(body.to_vec())));
        }
        block_on(write_cut(&fs, Path::new("p"), P, b"in two reads")).unwrap();
        fs.faults().short_next_read(5);
        assert_eq!(read(&fs, P), Some(Ok(b"in two reads".to_vec())));
        let other = PartitionUid::new(8);
        assert_eq!(read(&fs, other), Some(Err(CutFileError::Partition(P))));
    }

    #[test]
    fn a_file_that_changed_is_not_used() {
        let fs = MemFs::new();
        block_on(fs.create_dir(Path::new("p"))).unwrap();
        block_on(write_cut(&fs, Path::new("p"), P, b"body")).unwrap();
        let bytes = block_on(read_all(&fs, &Path::new("p").join(CUT_FILE))).unwrap();
        for at in 0..bytes.len() {
            let mut bytes = bytes.clone();
            bytes[at] ^= 1;
            put(&fs, bytes);
            assert!(read(&fs, P).unwrap().is_err(), "byte {at}");
        }
        for len in 0..bytes.len() {
            put(&fs, bytes[..len].to_vec());
            assert!(read(&fs, P).unwrap().is_err(), "{len} bytes");
        }
        let mut newer = bytes;
        newer[4] = 2;
        put(&fs, newer);
        assert_eq!(read(&fs, P), Some(Err(CutFileError::Version(2))));
    }
}
