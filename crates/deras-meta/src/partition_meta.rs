// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `partition.meta`: which stream and partition a directory holds, and the
//! stream's name when it was made, so the directory explains itself to
//! `deras debug` and to a person looking at the disk (ADR 0006).

use std::io;
use std::path::Path;

use deras_io::{File, Fs, OpenMode};
use deras_proto::{PartitionUid, StreamUid};

use crate::name::{DEFAULT_NAMESPACE, StreamName};

/// The file's name in a partition directory.
pub const PARTITION_META: &str = "partition.meta";

const TEMP: &str = "partition.meta.tmp";
const MAGIC: [u8; 4] = *b"DRPM";
const VERSION: u16 = 1;
/// Longer than any file this version writes.
const MAX_LEN: u64 = 1024;

/// What `partition.meta` records.
///
/// ```text
/// offset  size  field
///      0     4  magic           "DRPM"
///      4     2  format_version  1
///      6     2  reserved        zero
///      8    16  stream_uid
///     24    16  partition_uid
///     40     4  partition_index
///     44     …  namespace       u16 length, then UTF-8
///      …     …  stream name     u16 length, then UTF-8
///      …     4  crc             CRC32C of every byte before it
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PartitionFile {
    /// The stream.
    pub stream: StreamUid,
    /// The partition.
    pub partition: PartitionUid,
    /// Its index in the stream.
    pub index: u32,
    /// The stream's name when the partition was made.
    pub name: StreamName,
}

/// A `partition.meta` that cannot be read or written.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PartitionFileError {
    /// The file system failed.
    #[error("cannot {op} {path}: {source}")]
    Io {
        /// What was being done.
        op: &'static str,
        /// The file or directory.
        path: String,
        /// The error.
        #[source]
        source: io::Error,
    },
    /// The file is there but does not check out.
    #[error("{path} is damaged or not a partition.meta file: {why}")]
    Corrupt {
        /// The file.
        path: String,
        /// What does not check out.
        why: &'static str,
    },
}

impl PartitionFile {
    /// The file's bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.name.as_str().len());
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&self.stream.to_le_bytes());
        out.extend_from_slice(&self.partition.to_le_bytes());
        out.extend_from_slice(&self.index.to_le_bytes());
        for text in [DEFAULT_NAMESPACE, self.name.as_str()] {
            // Both are at most 255 bytes.
            let len = u16::try_from(text.len()).unwrap_or(u16::MAX);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Reads bytes [`encode`](Self::encode) wrote.
    ///
    /// # Errors
    ///
    /// What does not check out, in a few words.
    pub fn decode(bytes: &[u8]) -> Result<Self, &'static str> {
        let (body, crc) = bytes
            .split_last_chunk::<4>()
            .ok_or("shorter than its checksum")?;
        if crc32c::crc32c(body) != u32::from_le_bytes(*crc) {
            return Err("the checksum does not match");
        }
        let mut r = body;
        let mut take = |n: usize| -> Result<&[u8], &'static str> {
            let (head, rest) = r.split_at_checked(n).ok_or("it ends inside a field")?;
            r = rest;
            Ok(head)
        };
        if take(4)? != MAGIC {
            return Err("the magic bytes are wrong");
        }
        let version = u16::from_le_bytes([take(1)?[0], take(1)?[0]]);
        if version != VERSION {
            return Err("its format version is not one this node reads");
        }
        if take(2)? != [0, 0] {
            return Err("its reserved bytes are not zero");
        }
        let mut id = || -> Result<u128, &'static str> {
            let mut b = [0; 16];
            b.copy_from_slice(take(16)?);
            Ok(u128::from_le_bytes(b))
        };
        let stream = StreamUid::new(id()?);
        let partition = PartitionUid::new(id()?);
        let mut b = [0; 4];
        b.copy_from_slice(take(4)?);
        let index = u32::from_le_bytes(b);
        let mut text = || -> Result<&str, &'static str> {
            let len = take(2)?;
            let len = usize::from(u16::from_le_bytes([len[0], len[1]]));
            core::str::from_utf8(take(len)?).map_err(|_| "a name is not UTF-8")
        };
        if text()? != DEFAULT_NAMESPACE {
            return Err("its namespace is unknown");
        }
        let name = StreamName::new(text()?).map_err(|_| "its stream name is invalid")?;
        if !r.is_empty() {
            return Err("it has bytes after its last field");
        }
        Ok(Self {
            stream,
            partition,
            index,
            name,
        })
    }

    /// Writes the file into `dir` under a temporary name, syncs it, renames
    /// it into place and syncs `dir`.
    ///
    /// # Errors
    ///
    /// The step that failed.
    pub async fn write<S: Fs>(&self, fs: &S, dir: &Path) -> Result<(), PartitionFileError> {
        let temp = dir.join(TEMP);
        let path = dir.join(PARTITION_META);
        let io = |op, path: &Path| {
            let path = path.display().to_string();
            move |source| PartitionFileError::Io { op, path, source }
        };
        let file = fs
            .open(&temp, OpenMode::Create)
            .await
            .map_err(io("create", &temp))?;
        let bytes = self.encode();
        let len = bytes.len() as u64;
        let (result, _) = deras_io::write_all_at(&file, bytes, 0).await;
        result.map_err(io("write", &temp))?;
        file.set_len(len).await.map_err(io("truncate", &temp))?;
        file.sync_data().await.map_err(io("sync", &temp))?;
        drop(file);
        fs.rename(&temp, &path)
            .await
            .map_err(io("rename into place", &path))?;
        fs.sync_dir(dir).await.map_err(io("sync", dir))
    }

    /// Reads the file in `dir`; `None` if there is none.
    ///
    /// # Errors
    ///
    /// The file cannot be read, or does not check out.
    pub async fn read<S: Fs>(fs: &S, dir: &Path) -> Result<Option<Self>, PartitionFileError> {
        let path = dir.join(PARTITION_META);
        let io = |op, source| PartitionFileError::Io {
            op,
            path: path.display().to_string(),
            source,
        };
        let file = match fs.open(&path, OpenMode::Existing).await {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io("open", e)),
        };
        let len = file.size().await.map_err(|e| io("size", e))?;
        let corrupt = |why| PartitionFileError::Corrupt {
            path: path.display().to_string(),
            why,
        };
        if len > MAX_LEN {
            return Err(corrupt("it is longer than any partition.meta"));
        }
        let bytes = read_all(&file, len).await.map_err(|e| io("read", e))?;
        Self::decode(&bytes).map(Some).map_err(corrupt)
    }
}

/// Reads the first `len` bytes of `file`, at most [`MAX_LEN`].
async fn read_all<F: File>(file: &F, len: u64) -> io::Result<Vec<u8>> {
    let len = usize::try_from(len.min(MAX_LEN)).unwrap_or(0);
    let mut out = Vec::with_capacity(len);
    // A read fills the buffer's spare capacity; every pass reads at least
    // one byte or stops.
    while out.len() < len {
        let pos = out.len() as u64;
        let (read, back) = file.read_at(out, pos).await;
        out = back;
        if read? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};

    use super::*;

    fn sample() -> PartitionFile {
        PartitionFile {
            stream: StreamUid::new(7),
            partition: PartitionUid::new(9),
            index: 3,
            name: StreamName::new("orders").unwrap(),
        }
    }

    #[test]
    fn round_trips_and_refuses_any_flipped_bit() {
        let bytes = sample().encode();
        assert_eq!(PartitionFile::decode(&bytes), Ok(sample()));
        for bit in 0..bytes.len() * 8 {
            let mut flipped = bytes.clone();
            flipped[bit / 8] ^= 1 << (bit % 8);
            assert!(PartitionFile::decode(&flipped).is_err(), "bit {bit}");
        }
        for len in 0..bytes.len() {
            assert!(PartitionFile::decode(&bytes[..len]).is_err(), "len {len}");
        }
    }

    #[test]
    fn survives_a_crash_once_written() {
        let fs = MemFs::new();
        block_on(async {
            fs.create_dir(Path::new("p")).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
            assert!(
                PartitionFile::read(&fs, Path::new("p"))
                    .await
                    .unwrap()
                    .is_none()
            );
            sample().write(&fs, Path::new("p")).await.unwrap();
        });
        fs.crash();
        let read = block_on(PartitionFile::read(&fs, Path::new("p"))).unwrap();
        assert_eq!(read, Some(sample()));
    }

    /// The reason `read` gives for a file of `len` bytes that is no
    /// `partition.meta`.
    fn refusal(len: u64) -> String {
        let fs = MemFs::new();
        block_on(async {
            fs.create_dir(Path::new("p")).await.unwrap();
            let file = fs
                .open(&Path::new("p").join(PARTITION_META), OpenMode::Create)
                .await
                .unwrap();
            let len = usize::try_from(len).unwrap();
            deras_io::write_all_at(&file, vec![0xAB; len], 0)
                .await
                .0
                .unwrap();
            match PartitionFile::read(&fs, Path::new("p")).await {
                Err(PartitionFileError::Corrupt { why, .. }) => why.to_owned(),
                other => panic!("{len} bytes read as {other:?}"),
            }
        })
    }

    #[test]
    fn a_file_is_read_up_to_the_length_limit_and_refused_past_it() {
        let too_long = "it is longer than any partition.meta";
        assert_ne!(refusal(MAX_LEN), too_long);
        assert_eq!(refusal(MAX_LEN + 1), too_long);
    }
}
