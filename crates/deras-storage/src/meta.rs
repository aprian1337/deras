// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node's metadata log: a durable, mirrored sequence of records
//! (ADR 0009).
//!
//! The log keeps what a node must never lose or misread: which streams
//! exist, their settings, and which of them are being deleted. It holds
//! opaque records; what they mean is the catalog's business. Records are
//! rare, so each append is made durable in two copies of the log before it
//! returns: a sector that goes bad in one copy is read from the other and
//! repaired, and a record lost in both copies stops recovery instead of
//! being taken for the end of the log (PLAN 5.18 item 3).
//!
//! ```
//! use std::path::Path;
//!
//! use deras_io::Fs;
//! use deras_io::mem::{MemFs, block_on};
//! use deras_storage::{MetaError, MetaLog};
//!
//! let fs = MemFs::new();
//! block_on(async {
//!     fs.create_dir(Path::new("meta")).await.expect("a new directory");
//!     fs.sync_dir(Path::new("")).await.expect("a synced parent");
//!
//!     let mut log = MetaLog::create(fs.clone(), "meta").await?;
//!     log.append(b"stream orders created").await?;
//!     drop(log);
//!
//!     fs.crash();
//!     let (_, replay) = MetaLog::open(fs.clone(), "meta").await?;
//!     assert_eq!(replay.entries, [b"stream orders created".to_vec()]);
//!     Ok::<_, MetaError>(())
//! })?;
//! # Ok::<_, MetaError>(())
//! ```

use std::cmp::Ordering;
use std::io;
use std::path::{Path, PathBuf};

use deras_io::{File, Fs, OpenMode};

use crate::io::read_exact_at;

/// Names of the two copies of the log, in the order they are written.
pub const META_FILES: [&str; 2] = ["meta.0", "meta.1"];

/// Names a copy is written under during compaction, before it is renamed
/// over the copy.
const TEMP_FILES: [&str; 2] = ["meta.0.tmp", "meta.1.tmp"];

/// Magic number at the start of each copy: `DRML`.
pub const META_MAGIC: [u8; 4] = *b"DRML";

/// Magic number at the start of each record: `DRMR`.
pub const META_RECORD_MAGIC: [u8; 4] = *b"DRMR";

/// The version of the copy layout this build writes and reads.
pub const META_FORMAT_VERSION: u16 = 1;

/// Length of the header at the start of each copy.
pub const META_HEADER_LEN: usize = 64;

/// Length of the header before each record's payload.
pub const META_RECORD_HEADER_LEN: usize = 24;

/// The largest record payload, snapshots included.
pub const MAX_META_RECORD_BYTES: usize = 64 << 20;

/// The longest a copy may grow; compaction keeps it far shorter.
pub const MAX_META_FILE_BYTES: u64 = 1 << 30;

/// Entries written since the last snapshot past which [`MetaLog::needs_compaction`]
/// says so, unless the snapshot is larger.
const COMPACT_AFTER_BYTES: u64 = 4 << 20;

mod at {
    // Copy header.
    pub(super) const VERSION: usize = 4;
    pub(super) const HEADER_LEN: usize = 6;
    pub(super) const GENERATION: usize = 8;
    pub(super) const FIRST_INDEX: usize = 16;
    pub(super) const HEADER_CRC: usize = 60;
    // Record header.
    pub(super) const LEN: usize = 4;
    pub(super) const INDEX: usize = 8;
    pub(super) const KIND: usize = 16;
    pub(super) const RECORD_CRC: usize = 20;
}

/// What a record holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// One change, applied after the ones before it.
    Entry = 0,
    /// Everything the records before it held, as one record; only the
    /// first record of a compacted copy.
    Snapshot = 1,
}

/// A metadata log whose contents cannot be trusted.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MetaCorruption {
    /// Neither copy holds a readable record at `index`, but a later record
    /// survives, so records were lost, not merely left unwritten by a crash.
    #[error("record {index} is damaged in both copies while later records survive")]
    Gap {
        /// The first record lost.
        index: u64,
    },
    /// The copies hold different records at `index`.
    #[error("the two copies hold different records at {index}")]
    Disagree {
        /// The record.
        index: u64,
    },
    /// A copy was written by a newer build.
    #[error("{file} has format version {version}; this build reads version {META_FORMAT_VERSION}")]
    Version {
        /// The copy.
        file: &'static str,
        /// Its version.
        version: u16,
    },
    /// A copy is longer than a log can grow.
    #[error("{file} is {len} bytes, longer than a metadata log can be")]
    TooLong {
        /// The copy.
        file: &'static str,
        /// Its length.
        len: u64,
    },
    /// Neither copy has a readable header, though at least one holds more
    /// than a header.
    #[error("neither copy has a readable header, though {file} holds {len} bytes")]
    Header {
        /// A copy with more than a header.
        file: &'static str,
        /// Its length.
        len: u64,
    },
    /// A compacted copy does not start with its snapshot, and the other
    /// copy cannot stand in.
    #[error("generation {generation} has no readable snapshot")]
    Snapshot {
        /// The generation of the copy.
        generation: u64,
    },
}

/// An operation on the metadata log that failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MetaError {
    /// The file system failed. If the log was writing, it is poisoned.
    #[error("{op} failed: {source}")]
    Io {
        /// What was being done.
        op: &'static str,
        /// The error from the file system.
        #[source]
        source: io::Error,
    },
    /// An earlier write or sync failed, so what is on disk is unknown; the
    /// log must be opened again from disk. A failed sync is never retried.
    #[error("the metadata log is poisoned by an earlier failed write or sync; open it again")]
    Poisoned,
    /// The directory holds no metadata log.
    #[error("there is no metadata log in this directory")]
    Missing,
    /// The directory already holds a metadata log, or a copy too damaged to
    /// tell, so creating one would overwrite it.
    #[error("the directory already holds a metadata log")]
    Exists,
    /// The record is larger than a record may be; nothing was written.
    #[error("a metadata record of {len} bytes is larger than the limit of {MAX_META_RECORD_BYTES}")]
    TooLarge {
        /// Its length.
        len: usize,
    },
    /// The log is full; compact it first. Nothing was written.
    #[error("the metadata log is full at {len} bytes; compact it before appending")]
    Full {
        /// The copies' length.
        len: u64,
    },
    /// The log cannot be read without guessing; nothing was changed.
    #[error("the metadata log is corrupt: {0}")]
    Corrupt(#[from] MetaCorruption),
}

impl MetaError {
    fn io(op: &'static str) -> impl FnOnce(io::Error) -> Self {
        move |source| Self::Io { op, source }
    }
}

/// What a log held when it was opened.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Replay {
    /// The last snapshot, which stands for every record before it.
    pub snapshot: Option<Vec<u8>>,
    /// The records after the snapshot, oldest first.
    pub entries: Vec<Vec<u8>>,
    /// Which copies recovery rewrote because they were missing, damaged,
    /// behind, or ended in a torn write.
    pub repaired: [bool; 2],
}

/// The header of a copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Header {
    generation: u64,
    /// The index of the first record in the copy.
    first_index: u64,
}

impl Header {
    fn encode(self, out: &mut Vec<u8>) {
        let start = out.len();
        out.resize(start + META_HEADER_LEN, 0);
        let block = &mut out[start..];
        block[..4].copy_from_slice(&META_MAGIC);
        block[at::VERSION..at::VERSION + 2].copy_from_slice(&META_FORMAT_VERSION.to_le_bytes());
        #[expect(clippy::cast_possible_truncation, reason = "64 fits in a u16")]
        let len = META_HEADER_LEN as u16;
        block[at::HEADER_LEN..at::HEADER_LEN + 2].copy_from_slice(&len.to_le_bytes());
        block[at::GENERATION..at::GENERATION + 8].copy_from_slice(&self.generation.to_le_bytes());
        block[at::FIRST_INDEX..at::FIRST_INDEX + 8]
            .copy_from_slice(&self.first_index.to_le_bytes());
        let crc = crc32c::crc32c(&block[..at::HEADER_CRC]);
        block[at::HEADER_CRC..].copy_from_slice(&crc.to_le_bytes());
    }
}

fn u16_at(bytes: &[u8], at: usize) -> u16 {
    let mut le = [0; 2];
    le.copy_from_slice(&bytes[at..at + 2]);
    u16::from_le_bytes(le)
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    let mut le = [0; 4];
    le.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(le)
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    let mut le = [0; 8];
    le.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(le)
}

/// Appends a record to `out`.
fn encode_record(index: u64, kind: Kind, payload: &[u8], out: &mut Vec<u8>) {
    let start = out.len();
    out.resize(start + META_RECORD_HEADER_LEN, 0);
    out.extend_from_slice(payload);
    let record = &mut out[start..];
    record[..4].copy_from_slice(&META_RECORD_MAGIC);
    // Callers checked the payload against MAX_META_RECORD_BYTES.
    let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
    record[at::LEN..at::LEN + 4].copy_from_slice(&len.to_le_bytes());
    record[at::INDEX..at::INDEX + 8].copy_from_slice(&index.to_le_bytes());
    record[at::KIND] = kind as u8;
    let crc = record_crc(record);
    record[at::RECORD_CRC..at::RECORD_CRC + 4].copy_from_slice(&crc.to_le_bytes());
}

/// CRC32C of a record's header up to its checksum, then its payload.
fn record_crc(record: &[u8]) -> u32 {
    let crc = crc32c::crc32c(&record[..at::RECORD_CRC]);
    crc32c::crc32c_append(crc, &record[META_RECORD_HEADER_LEN..])
}

/// A record found in a copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Found {
    index: u64,
    kind: Kind,
    /// Where the record starts and ends in the copy.
    start: usize,
    end: usize,
}

/// The record at `pos`, if one is there whole with a matching checksum.
fn record_at(bytes: &[u8], pos: usize) -> Option<Found> {
    let head = bytes.get(pos..pos.checked_add(META_RECORD_HEADER_LEN)?)?;
    if head[..4] != META_RECORD_MAGIC || head[at::KIND + 1..at::RECORD_CRC] != [0; 3] {
        return None;
    }
    let kind = match head[at::KIND] {
        0 => Kind::Entry,
        1 => Kind::Snapshot,
        _ => return None,
    };
    let len = usize::try_from(u32_at(head, at::LEN)).ok()?;
    if len > MAX_META_RECORD_BYTES {
        return None;
    }
    let end = pos.checked_add(META_RECORD_HEADER_LEN + len)?;
    let record = bytes.get(pos..end)?;
    (record_crc(record) == u32_at(record, at::RECORD_CRC)).then_some(Found {
        index: u64_at(record, at::INDEX),
        kind,
        start: pos,
        end,
    })
}

/// What one copy holds.
#[derive(Debug)]
enum Copy {
    /// No file, or one a crash left before its header was written whole:
    /// no record was ever acknowledged from it.
    Absent,
    /// A header that does not check out over more bytes than a header: the
    /// copy held records once.
    Damaged { len: u64 },
    /// A readable copy.
    Valid(Parsed),
}

#[derive(Debug)]
struct Parsed {
    header: Header,
    bytes: Vec<u8>,
    /// The records from the header on, each with the next index, up to the
    /// first that is not.
    records: Vec<Found>,
    /// Readable entries past the first record that is not, which only
    /// damage leaves behind: a torn append is always the last record.
    beyond: Vec<Found>,
}

impl Parsed {
    /// Whether the copy starts as its generation must: a compacted copy
    /// with its snapshot.
    fn starts_well(&self) -> bool {
        self.header.generation == 0
            || self
                .records
                .first()
                .is_some_and(|r| r.kind == Kind::Snapshot)
    }

    /// The record at `index` in the unbroken run from the header.
    fn record(&self, index: u64) -> Option<(Kind, &[u8])> {
        let i = usize::try_from(index.checked_sub(self.header.first_index)?).ok()?;
        self.records.get(i).map(|r| (r.kind, self.payload(r)))
    }

    /// Readable entries at `index` past the break. A damaged record's
    /// payload can hold bytes that read as a record, so there may be more
    /// than one, and none is trusted unless the other copy holds the same.
    fn strays(&self, index: u64) -> impl Iterator<Item = (Kind, &[u8])> {
        self.beyond
            .iter()
            .filter(move |r| r.index == index)
            .map(|r| (r.kind, self.payload(r)))
    }

    fn payload(&self, found: &Found) -> &[u8] {
        &self.bytes[found.start + META_RECORD_HEADER_LEN..found.end]
    }
}

/// Reads what a copy holds.
fn parse(file: &'static str, bytes: Option<Vec<u8>>) -> Result<Copy, MetaError> {
    let Some(bytes) = bytes else {
        return Ok(Copy::Absent);
    };
    let len = bytes.len() as u64;
    let header = bytes.get(..META_HEADER_LEN).filter(|block| {
        block[..4] == META_MAGIC
            && crc32c::crc32c(&block[..at::HEADER_CRC]) == u32_at(block, at::HEADER_CRC)
    });
    let Some(block) = header else {
        // A crash during create can leave a copy with part of its header;
        // only one that holds more than a header ever held records.
        return Ok(if bytes.len() <= META_HEADER_LEN {
            Copy::Absent
        } else {
            Copy::Damaged { len }
        });
    };
    let version = u16_at(block, at::VERSION);
    if version != META_FORMAT_VERSION
        || usize::from(u16_at(block, at::HEADER_LEN)) != META_HEADER_LEN
    {
        return Err(MetaCorruption::Version { file, version }.into());
    }
    let header = Header {
        generation: u64_at(block, at::GENERATION),
        first_index: u64_at(block, at::FIRST_INDEX),
    };
    let mut records = Vec::new();
    let mut pos = META_HEADER_LEN;
    let mut next = header.first_index;
    while let Some(found) = record_at(&bytes, pos) {
        let first = records.is_empty();
        // Only the first record of a compacted copy is a snapshot.
        let kind_fits = (found.kind == Kind::Snapshot) == (first && header.generation > 0);
        if found.index != next || !kind_fits {
            break;
        }
        records.push(found);
        pos = found.end;
        next = next.saturating_add(1);
    }
    // Damage can leave readable records past a bad one; a torn append
    // cannot, since it is the last record written.
    // The scan starts at the break itself: a readable record there that
    // does not follow on is a record out of place, not the end.
    let mut beyond = Vec::new();
    let mut scan = pos;
    loop {
        let found = (scan..bytes.len())
            .filter(|&p| bytes[p..].starts_with(&META_RECORD_MAGIC))
            .find_map(|p| record_at(&bytes, p));
        let Some(found) = found else { break };
        if found.index >= next && found.kind == Kind::Entry {
            beyond.push(found);
        }
        scan = found.end;
    }
    Ok(Copy::Valid(Parsed {
        header,
        bytes,
        records,
        beyond,
    }))
}

/// The contents both copies must hold after recovery.
#[derive(Debug, PartialEq, Eq)]
struct Canonical {
    header: Header,
    /// Header and records, as written.
    bytes: Vec<u8>,
    replay: Replay,
}

/// What one usable copy holds on its own.
fn alone(copy: &Parsed) -> Result<Canonical, MetaError> {
    if !copy.starts_well() {
        return Err(MetaCorruption::Snapshot {
            generation: copy.header.generation,
        }
        .into());
    }
    if !copy.beyond.is_empty() {
        let index = copy.header.first_index + copy.records.len() as u64;
        return Err(MetaCorruption::Gap { index }.into());
    }
    Ok(canonical(
        copy.header,
        copy.records.iter().map(|r| (r.kind, copy.payload(r))),
    ))
}

/// Both copies of one generation, record by record: each record from
/// whichever copy holds it.
fn together(a: &Parsed, b: &Parsed) -> Result<Canonical, MetaError> {
    if a.header != b.header {
        return Err(MetaCorruption::Disagree {
            index: a.header.first_index.min(b.header.first_index),
        }
        .into());
    }
    // The indexes run from the first a copy should hold to the last any
    // copy holds, so the loop ends whatever the bytes say.
    let last = [a, b]
        .into_iter()
        .flat_map(|copy| copy.records.iter().chain(&copy.beyond))
        .map(|r| r.index)
        .max();
    let first = a.header.first_index;
    let mut records = Vec::new();
    let mut stop = None;
    for index in first..=last.unwrap_or(first) {
        // A record in one copy's unbroken run is taken unless the other
        // copy holds a different one there: the other copy may lack it
        // because damage took it, or because the crash came before it was
        // written there. Past a break in both copies, a record either copy
        // holds is taken, unless they hold different ones; a damaged
        // record's payload can hold bytes that read as a record.
        let found = match (a.record(index), b.record(index)) {
            (Some(x), Some(y)) => (x == y).then_some(x),
            (Some(x), None) => agrees(x, b.strays(index)).then_some(x),
            (None, Some(y)) => agrees(y, a.strays(index)).then_some(y),
            (None, None) => {
                let mut all = a.strays(index).chain(b.strays(index));
                let Some(one) = all.next() else {
                    stop = Some(index);
                    break;
                };
                a.strays(index)
                    .find(|x| b.strays(index).any(|y| y == *x))
                    .or_else(|| all.all(|x| x == one).then_some(one))
            }
        };
        let Some(found) = found else {
            return Err(MetaCorruption::Disagree { index }.into());
        };
        records.push(found);
    }
    // Each copy's unbroken run ends before the first index neither copy
    // holds, so only a record past a break can lie beyond it. Without such
    // an index, every record the copies hold was taken.
    if let Some(index) = stop {
        let later = |copy: &Parsed| copy.beyond.iter().any(|r| r.index > index);
        if later(a) || later(b) {
            return Err(MetaCorruption::Gap { index }.into());
        }
    }
    let header = a.header;
    let starts_well = header.generation == 0
        || records
            .first()
            .is_some_and(|&(kind, _)| kind == Kind::Snapshot);
    if !starts_well {
        return Err(MetaCorruption::Snapshot {
            generation: header.generation,
        }
        .into());
    }
    Ok(canonical(header, records.into_iter()))
}

/// Whether `record` agrees with what the other copy has past its break at
/// the same index: nothing, or the same record among bytes that only look
/// like records.
fn agrees<'a>(record: (Kind, &[u8]), mut strays: impl Iterator<Item = (Kind, &'a [u8])>) -> bool {
    let mut any = false;
    let same = strays.any(|stray| {
        any = true;
        stray == record
    });
    same || !any
}

fn canonical<'a>(header: Header, records: impl Iterator<Item = (Kind, &'a [u8])>) -> Canonical {
    let mut bytes = Vec::new();
    header.encode(&mut bytes);
    let mut replay = Replay::default();
    for (index, (kind, payload)) in (header.first_index..).zip(records) {
        encode_record(index, kind, payload, &mut bytes);
        match kind {
            Kind::Snapshot => replay.snapshot = Some(payload.to_vec()),
            Kind::Entry => replay.entries.push(payload.to_vec()),
        }
    }
    Canonical {
        header,
        bytes,
        replay,
    }
}

/// What the log holds, from what the two copies hold.
fn recover(copies: &[Copy; 2]) -> Result<Canonical, MetaError> {
    match copies {
        [Copy::Absent, Copy::Absent] => Err(MetaError::Missing),
        [Copy::Valid(a), Copy::Valid(b)] => {
            // Compaction rewrites one copy, then the other, and nothing is
            // appended until both are rewritten: the newer copy holds only
            // its snapshot, and the older one everything that went into it.
            let (newer, older) = match a.header.generation.cmp(&b.header.generation) {
                Ordering::Equal => return together(a, b),
                Ordering::Greater => (a, b),
                Ordering::Less => (b, a),
            };
            alone(newer).or_else(|_| alone(older))
        }
        [Copy::Valid(a), Copy::Absent | Copy::Damaged { .. }]
        | [Copy::Absent | Copy::Damaged { .. }, Copy::Valid(a)] => alone(a),
        [Copy::Damaged { len }, _] => Err(MetaCorruption::Header {
            file: META_FILES[0],
            len: *len,
        }
        .into()),
        [Copy::Absent, Copy::Damaged { len }] => Err(MetaCorruption::Header {
            file: META_FILES[1],
            len: *len,
        }
        .into()),
    }
}

/// The node's metadata log, in two copies in one directory.
///
/// Every append is durable in both copies when it returns. A failed write
/// or sync poisons the log: it must be opened again, and recovery decides
/// what the copies hold.
#[derive(Debug)]
pub struct MetaLog<S: Fs> {
    fs: S,
    dir: PathBuf,
    files: [S::File; 2],
    header: Header,
    /// The index the next record gets.
    next_index: u64,
    /// Where the next record goes, the same in both copies.
    end: u64,
    /// Bytes of the snapshot record, or of the header when there is none.
    base_len: u64,
    buf: Vec<u8>,
    poisoned: bool,
}

impl<S: Fs> MetaLog<S> {
    /// Creates an empty log in `dir`, which must exist, durable when this
    /// returns.
    ///
    /// # Errors
    ///
    /// [`MetaError::Exists`] if `dir` holds a copy with records or one too
    /// damaged to tell; [`MetaError::Io`] if the file system fails.
    pub async fn create(fs: S, dir: impl AsRef<Path>) -> Result<Self, MetaError> {
        let dir = dir.as_ref().to_path_buf();
        let copies = read_copies(&fs, &dir).await?;
        if copies.iter().any(|copy| !matches!(copy, Copy::Absent)) {
            return Err(MetaError::Exists);
        }
        drop(copies);
        remove_temp_files(&fs, &dir).await?;
        let header = Header {
            generation: 0,
            first_index: 0,
        };
        let mut bytes = Vec::new();
        header.encode(&mut bytes);
        let files = write_copies(&fs, &dir, &bytes, [true, true]).await?;
        let len = bytes.len() as u64;
        Ok(Self::assemble(fs, dir, files, header, 0, len, len))
    }

    /// Opens the log in `dir` and returns what it holds, repairing a copy
    /// that is missing, damaged, behind the other, or torn by a crash.
    ///
    /// A record that only one copy holds whole is kept: the crash came after
    /// it was durable there and before its append returned. Files a crash
    /// left in the middle of a compaction are removed.
    ///
    /// # Errors
    ///
    /// [`MetaError::Missing`] if `dir` holds no log; [`MetaError::Corrupt`]
    /// if the copies cannot be read without guessing, in which case nothing
    /// was changed; [`MetaError::Io`] if the file system fails.
    ///
    /// # Panics
    ///
    /// Only if recovery's own accounting of the records is broken: a bug.
    pub async fn open(fs: S, dir: impl AsRef<Path>) -> Result<(Self, Replay), MetaError> {
        let dir = dir.as_ref().to_path_buf();
        let copies = read_copies(&fs, &dir).await?;
        let Canonical {
            header,
            bytes,
            mut replay,
        } = recover(&copies)?;
        let mut stale = [false; 2];
        for (stale, copy) in stale.iter_mut().zip(&copies) {
            *stale = match copy {
                Copy::Valid(parsed) => parsed.bytes != bytes,
                Copy::Absent | Copy::Damaged { .. } => true,
            };
        }
        drop(copies);
        remove_temp_files(&fs, &dir).await?;
        let files = write_copies(&fs, &dir, &bytes, stale).await?;
        replay.repaired = stale;
        let base_len = match header.generation {
            0 => META_HEADER_LEN as u64,
            _ => {
                (META_HEADER_LEN
                    + META_RECORD_HEADER_LEN
                    + replay.snapshot.as_ref().map_or(0, Vec::len)) as u64
            }
        };
        let records = u64::from(replay.snapshot.is_some()) + replay.entries.len() as u64;
        assert!(
            header.generation == 0 || replay.snapshot.is_some(),
            "a compacted log starts with its snapshot"
        );
        assert!(
            bytes.len() as u64 >= base_len,
            "the records follow the snapshot"
        );
        let log = Self::assemble(
            fs,
            dir,
            files,
            header,
            header.first_index + records,
            bytes.len() as u64,
            base_len,
        );
        Ok((log, replay))
    }

    fn assemble(
        fs: S,
        dir: PathBuf,
        files: [S::File; 2],
        header: Header,
        next_index: u64,
        end: u64,
        base_len: u64,
    ) -> Self {
        Self {
            fs,
            dir,
            files,
            header,
            next_index,
            end,
            base_len,
            buf: Vec::new(),
            poisoned: false,
        }
    }

    /// Appends a record, durable in both copies when this returns.
    ///
    /// # Errors
    ///
    /// [`MetaError::TooLarge`] or [`MetaError::Full`], and nothing was
    /// written; [`MetaError::Poisoned`] after an earlier failure;
    /// [`MetaError::Io`] if the file system fails, which poisons the log.
    pub async fn append(&mut self, record: &[u8]) -> Result<(), MetaError> {
        self.write(Kind::Entry, record).await
    }

    /// Replaces every record with `snapshot`, which must stand for all of
    /// them, and returns once both copies hold only it. Each copy is
    /// written under a temporary name and renamed over the old one, so a
    /// crash leaves each copy either before or after.
    ///
    /// # Errors
    ///
    /// As for [`append`](Self::append).
    pub async fn compact(&mut self, snapshot: &[u8]) -> Result<(), MetaError> {
        self.check(snapshot.len(), 0)?;
        let header = Header {
            generation: self.header.generation + 1,
            first_index: self.next_index,
        };
        let mut bytes = std::mem::take(&mut self.buf);
        bytes.clear();
        header.encode(&mut bytes);
        encode_record(header.first_index, Kind::Snapshot, snapshot, &mut bytes);
        self.poisoned = true;
        for copy in 0..2 {
            let file = replace_copy(&self.fs, &self.dir, copy, &bytes).await?;
            self.files[copy] = file;
        }
        self.poisoned = false;
        self.header = header;
        self.next_index += 1;
        self.end = bytes.len() as u64;
        self.base_len = self.end;
        self.buf = bytes;
        Ok(())
    }

    /// Whether the entries since the last snapshot outweigh it enough that
    /// the caller should [`compact`](Self::compact).
    #[must_use]
    pub fn needs_compaction(&self) -> bool {
        let entries = self.end - self.base_len;
        entries > COMPACT_AFTER_BYTES.max(self.base_len)
    }

    /// The length of each copy.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.end
    }

    /// Whether the log holds no record.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.next_index == 0
    }

    fn check(&self, len: usize, pos: u64) -> Result<(), MetaError> {
        if self.poisoned {
            return Err(MetaError::Poisoned);
        }
        if len > MAX_META_RECORD_BYTES {
            return Err(MetaError::TooLarge { len });
        }
        let end = pos + (META_RECORD_HEADER_LEN + len) as u64;
        if end > MAX_META_FILE_BYTES {
            return Err(MetaError::Full { len: self.end });
        }
        Ok(())
    }

    async fn write(&mut self, kind: Kind, payload: &[u8]) -> Result<(), MetaError> {
        self.check(payload.len(), self.end)?;
        let mut buf = std::mem::take(&mut self.buf);
        buf.clear();
        encode_record(self.next_index, kind, payload, &mut buf);
        assert_eq!(buf.len(), META_RECORD_HEADER_LEN + payload.len());
        // Poisoned until both copies hold the record: on any failure, what
        // each copy holds is unknown.
        self.poisoned = true;
        for file in &self.files {
            let (result, back) = deras_io::write_all_at(file, buf, self.end).await;
            buf = back;
            result.map_err(MetaError::io("write metadata log"))?;
            file.sync_data()
                .await
                .map_err(MetaError::io("sync metadata log"))?;
        }
        self.poisoned = false;
        self.end += buf.len() as u64;
        self.next_index += 1;
        self.buf = buf;
        Ok(())
    }
}

/// Reads both copies in `dir`.
async fn read_copies<S: Fs>(fs: &S, dir: &Path) -> Result<[Copy; 2], MetaError> {
    let mut copies = [Copy::Absent, Copy::Absent];
    for (copy, name) in copies.iter_mut().zip(META_FILES) {
        let bytes = match fs.open(&dir.join(name), OpenMode::Existing).await {
            Ok(file) => Some(read_whole(&file, name, MAX_META_FILE_BYTES).await?),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(MetaError::io("open metadata log")(e)),
        };
        *copy = parse(name, bytes)?;
    }
    Ok(copies)
}

/// Reads a whole copy, refusing one longer than `limit` bytes before
/// reading any of it.
async fn read_whole<F: File>(
    file: &F,
    name: &'static str,
    limit: u64,
) -> Result<Vec<u8>, MetaError> {
    let len = file
        .size()
        .await
        .map_err(MetaError::io("size metadata log"))?;
    if len > limit {
        return Err(MetaCorruption::TooLong { file: name, len }.into());
    }
    let mut bytes = Vec::new();
    let len = usize::try_from(len).map_err(|_| MetaCorruption::TooLong { file: name, len })?;
    if len > 0 {
        read_exact_at(file, &mut bytes, 0, len)
            .await
            .map_err(MetaError::io("read metadata log"))?;
    }
    Ok(bytes)
}

/// Opens both copies, first writing `bytes` over each one marked `stale`
/// and syncing it, and syncs `dir` if any was created.
async fn write_copies<S: Fs>(
    fs: &S,
    dir: &Path,
    bytes: &[u8],
    stale: [bool; 2],
) -> Result<[S::File; 2], MetaError> {
    let mut created = false;
    let mut files = Vec::with_capacity(2);
    for (name, stale) in META_FILES.into_iter().zip(stale) {
        let path = dir.join(name);
        let file = if stale {
            let file = match fs.open(&path, OpenMode::Existing).await {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    created = true;
                    fs.open(&path, OpenMode::CreateNew)
                        .await
                        .map_err(MetaError::io("create metadata log"))?
                }
                Err(e) => return Err(MetaError::io("open metadata log")(e)),
            };
            let (result, _) = deras_io::write_all_at(&file, bytes.to_vec(), 0).await;
            result.map_err(MetaError::io("write metadata log"))?;
            file.set_len(bytes.len() as u64)
                .await
                .map_err(MetaError::io("truncate metadata log"))?;
            file.sync_data()
                .await
                .map_err(MetaError::io("sync metadata log"))?;
            file
        } else {
            fs.open(&path, OpenMode::Existing)
                .await
                .map_err(MetaError::io("open metadata log"))?
        };
        files.push(file);
    }
    if created {
        fs.sync_dir(dir)
            .await
            .map_err(MetaError::io("sync metadata directory"))?;
    }
    let mut files = files.into_iter();
    match (files.next(), files.next()) {
        (Some(a), Some(b)) => Ok([a, b]),
        _ => unreachable!("two copies were opened"),
    }
}

/// Writes `bytes` as copy `copy` under its temporary name, syncs it,
/// renames it over the copy, and syncs `dir`.
async fn replace_copy<S: Fs>(
    fs: &S,
    dir: &Path,
    copy: usize,
    bytes: &[u8],
) -> Result<S::File, MetaError> {
    let temp = dir.join(TEMP_FILES[copy]);
    let path = dir.join(META_FILES[copy]);
    let file = fs
        .open(&temp, OpenMode::Create)
        .await
        .map_err(MetaError::io("create metadata snapshot"))?;
    let (result, _) = deras_io::write_all_at(&file, bytes.to_vec(), 0).await;
    result.map_err(MetaError::io("write metadata snapshot"))?;
    file.set_len(bytes.len() as u64)
        .await
        .map_err(MetaError::io("truncate metadata snapshot"))?;
    file.sync_data()
        .await
        .map_err(MetaError::io("sync metadata snapshot"))?;
    drop(file);
    fs.rename(&temp, &path)
        .await
        .map_err(MetaError::io("rename metadata snapshot"))?;
    fs.sync_dir(dir)
        .await
        .map_err(MetaError::io("sync metadata directory"))?;
    fs.open(&path, OpenMode::Existing)
        .await
        .map_err(MetaError::io("open metadata log"))
}

/// Removes what a compaction left unrenamed; such a file never holds the
/// only copy of anything.
async fn remove_temp_files<S: Fs>(fs: &S, dir: &Path) -> Result<(), MetaError> {
    let mut removed = false;
    for name in TEMP_FILES {
        match fs.remove(&dir.join(name)).await {
            Ok(()) => removed = true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(MetaError::io("remove metadata snapshot")(e)),
        }
    }
    if removed {
        fs.sync_dir(dir)
            .await
            .map_err(MetaError::io("sync metadata directory"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};

    use super::*;

    const DIR: &str = "meta";

    #[test]
    fn a_record_past_a_break_needs_the_other_copy_to_say_the_same_or_nothing() {
        let entry = |bytes: &'static [u8]| (Kind::Entry, bytes);
        let one = entry(b"one");
        assert!(agrees(one, [].into_iter()));
        assert!(agrees(one, [entry(b"two"), one].into_iter()));
        assert!(!agrees(one, [entry(b"two")].into_iter()));
    }

    #[test]
    fn a_copy_is_read_up_to_the_longest_there_may_be() {
        let fs = MemFs::new();
        block_on(async {
            let file = fs.open(Path::new("a"), OpenMode::Create).await.unwrap();
            file.write_at(vec![1; 8], 0).await.0.unwrap();
            assert_eq!(read_whole(&file, "a", 8).await.unwrap(), [1; 8]);
            let error = read_whole(&file, "a", 7).await.unwrap_err();
            assert!(
                matches!(
                    error,
                    MetaError::Corrupt(MetaCorruption::TooLong { file: "a", len: 8 })
                ),
                "{error}"
            );
        });
    }

    fn fs() -> MemFs {
        let fs = MemFs::new();
        block_on(async {
            fs.create_dir(Path::new(DIR)).await.unwrap();
            fs.sync_dir(Path::new("")).await.unwrap();
        });
        fs
    }

    fn record(i: usize) -> Vec<u8> {
        format!("record {i}").into_bytes()
    }

    fn open(fs: &MemFs) -> Result<(MetaLog<MemFs>, Replay), MetaError> {
        block_on(MetaLog::open(fs.clone(), DIR))
    }

    fn copy(fs: &MemFs, i: usize) -> Vec<u8> {
        block_on(async {
            let file = fs
                .open(&Path::new(DIR).join(META_FILES[i]), OpenMode::Existing)
                .await
                .unwrap();
            read_whole(&file, META_FILES[i], MAX_META_FILE_BYTES)
                .await
                .unwrap()
        })
    }

    fn put(fs: &MemFs, i: usize, bytes: &[u8]) {
        block_on(async {
            let file = fs
                .open(&Path::new(DIR).join(META_FILES[i]), OpenMode::Create)
                .await
                .unwrap();
            let (result, _) = deras_io::write_all_at(&file, bytes.to_vec(), 0).await;
            result.unwrap();
            file.set_len(bytes.len() as u64).await.unwrap();
            file.sync_data().await.unwrap();
        });
    }

    fn filled(fs: &MemFs, n: usize) {
        block_on(async {
            let mut log = MetaLog::create(fs.clone(), DIR).await.unwrap();
            for i in 0..n {
                log.append(&record(i)).await.unwrap();
            }
        });
    }

    fn entries(n: usize) -> Vec<Vec<u8>> {
        (0..n).map(record).collect()
    }

    /// Where record `i` of a log of `record(..)` entries starts.
    fn record_start(i: usize) -> usize {
        META_HEADER_LEN
            + (0..i)
                .map(|j| META_RECORD_HEADER_LEN + record(j).len())
                .sum::<usize>()
    }

    #[test]
    fn records_survive_a_crash_in_order() {
        let fs = fs();
        filled(&fs, 5);
        fs.crash();
        let (log, replay) = open(&fs).unwrap();
        assert_eq!(replay.entries, entries(5));
        assert_eq!(replay.snapshot, None);
        assert_eq!(replay.repaired, [false, false]);
        assert!(!log.is_empty());
        assert_eq!(copy(&fs, 0), copy(&fs, 1));
        assert_eq!(log.len(), copy(&fs, 0).len() as u64);
    }

    #[test]
    fn an_empty_log_opens_empty_and_a_second_create_is_refused() {
        let fs = fs();
        let log = block_on(MetaLog::create(fs.clone(), DIR)).unwrap();
        assert!(log.is_empty());
        assert!(matches!(
            block_on(MetaLog::create(fs.clone(), DIR)),
            Err(MetaError::Exists)
        ));
        fs.crash();
        let (log, replay) = open(&fs).unwrap();
        assert!(log.is_empty());
        assert_eq!(replay, Replay::default());
    }

    #[test]
    fn a_directory_without_a_log_is_missing() {
        let fs = fs();
        assert!(matches!(open(&fs), Err(MetaError::Missing)));
        // A create the crash cut before any header was durable.
        put(&fs, 0, &[0; 20]);
        put(&fs, 1, &[]);
        assert!(matches!(open(&fs), Err(MetaError::Missing)));
        // So it can be created again.
        block_on(MetaLog::create(fs.clone(), DIR)).unwrap();
        assert_eq!(open(&fs).unwrap().1.entries, entries(0));
    }

    #[test]
    fn a_damaged_record_is_read_from_the_other_copy_and_repaired() {
        let fs = fs();
        filled(&fs, 4);
        let good = copy(&fs, 0);
        for damaged in 0..2 {
            let mut bad = good.clone();
            bad[record_start(1) + META_RECORD_HEADER_LEN] ^= 0x40;
            put(&fs, damaged, &bad);
            let (_, replay) = open(&fs).unwrap();
            assert_eq!(replay.entries, entries(4));
            let mut repaired = [false, false];
            repaired[damaged] = true;
            assert_eq!(replay.repaired, repaired);
            assert_eq!(copy(&fs, 0), good);
            assert_eq!(copy(&fs, 1), good);
        }
    }

    #[test]
    fn damage_in_both_copies_at_different_records_is_repaired() {
        let fs = fs();
        filled(&fs, 4);
        let good = copy(&fs, 0);
        let mut a = good.clone();
        a[record_start(1) + 2] ^= 1;
        let mut b = good.clone();
        b[record_start(3) + META_RECORD_HEADER_LEN] ^= 1;
        put(&fs, 0, &a);
        put(&fs, 1, &b);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.entries, entries(4));
        assert_eq!(replay.repaired, [true, true]);
        assert_eq!((copy(&fs, 0), copy(&fs, 1)), (good.clone(), good));
    }

    #[test]
    fn a_record_lost_in_both_copies_is_corruption_not_the_end() {
        let fs = fs();
        filled(&fs, 4);
        let mut bad = copy(&fs, 0);
        bad[record_start(2) + META_RECORD_HEADER_LEN] ^= 1;
        put(&fs, 0, &bad);
        put(&fs, 1, &bad);
        let err = open(&fs).unwrap_err();
        assert!(
            matches!(err, MetaError::Corrupt(MetaCorruption::Gap { index: 2 })),
            "{err}"
        );
        // Nothing was rewritten.
        assert_eq!((copy(&fs, 0), copy(&fs, 1)), (bad.clone(), bad));
        // With one copy gone, the other alone is just as corrupt.
        block_on(fs.remove(&Path::new(DIR).join(META_FILES[1]))).unwrap();
        assert!(matches!(
            open(&fs),
            Err(MetaError::Corrupt(MetaCorruption::Gap { index: 2 }))
        ));
    }

    #[test]
    fn bytes_that_only_look_like_a_record_do_not_mislead_recovery() {
        // A record whose payload holds a whole record of its own, as a
        // stream name chosen to look like one could.
        let mut fake = Vec::new();
        encode_record(2, Kind::Entry, b"not record 2", &mut fake);
        let fs = fs_with(&[b"record 0".as_slice(), &fake, b"record 2"]);
        let good = copy(&fs, 0);
        let mut bad = good.clone();
        // Damage the record that carries the copy.
        bad[META_HEADER_LEN + META_RECORD_HEADER_LEN + 8 + 2] ^= 1;
        put(&fs, 0, &bad);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.entries[2], b"record 2");
        assert_eq!(copy(&fs, 0), good);
    }

    #[test]
    fn a_torn_last_record_is_cut() {
        let fs = fs();
        filled(&fs, 3);
        let good = copy(&fs, 0);
        let torn = &good[..good.len() - 3];
        put(&fs, 0, torn);
        put(&fs, 1, torn);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.entries, entries(2));
        assert_eq!(replay.repaired, [true, true]);
        assert_eq!(copy(&fs, 0), &good[..record_start(2)]);
    }

    #[test]
    fn a_record_only_one_copy_holds_is_kept_and_copied() {
        let fs = fs();
        filled(&fs, 3);
        let good = copy(&fs, 0);
        // The crash came after the first copy synced and before the second.
        put(&fs, 1, &good[..record_start(2)]);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.entries, entries(3));
        assert_eq!(replay.repaired, [false, true]);
        assert_eq!(copy(&fs, 1), good);
    }

    #[test]
    fn a_missing_or_damaged_copy_is_rebuilt() {
        let fs = fs();
        filled(&fs, 2);
        let good = copy(&fs, 0);
        block_on(fs.remove(&Path::new(DIR).join(META_FILES[0]))).unwrap();
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(
            (replay.entries, replay.repaired),
            (entries(2), [true, false])
        );
        assert_eq!(copy(&fs, 0), good);

        let mut bad = good.clone();
        bad[3] ^= 1;
        put(&fs, 1, &bad);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(
            (replay.entries, replay.repaired),
            (entries(2), [false, true])
        );
        assert_eq!(copy(&fs, 1), good);
    }

    #[test]
    fn headers_damaged_in_both_copies_are_corruption() {
        let fs = fs();
        filled(&fs, 2);
        let mut bad = copy(&fs, 0);
        bad[10] ^= 1;
        put(&fs, 0, &bad);
        put(&fs, 1, &bad);
        let err = open(&fs).unwrap_err();
        assert!(
            matches!(
                err,
                MetaError::Corrupt(MetaCorruption::Header { file: "meta.0", .. })
            ),
            "{err}"
        );
        assert!(matches!(
            block_on(MetaLog::create(fs.clone(), DIR)),
            Err(MetaError::Exists)
        ));
        put(&fs, 0, &[]);
        assert!(matches!(
            open(&fs),
            Err(MetaError::Corrupt(MetaCorruption::Header {
                file: "meta.1",
                ..
            }))
        ));
    }

    #[test]
    fn copies_that_disagree_are_corruption() {
        let fs = fs();
        filled(&fs, 2);
        let a = copy(&fs, 0);
        let other = fs_with(&[b"other".as_slice(), b"x"]);
        put(&fs, 1, &copy(&other, 0));
        let err = open(&fs).unwrap_err();
        assert!(
            matches!(
                err,
                MetaError::Corrupt(MetaCorruption::Disagree { index: 0 })
            ),
            "{err}"
        );
        assert_eq!(copy(&fs, 0), a);
    }

    fn fs_with(records: &[&[u8]]) -> MemFs {
        let fs = fs();
        block_on(async {
            let mut log = MetaLog::create(fs.clone(), DIR).await.unwrap();
            for r in records {
                log.append(r).await.unwrap();
            }
        });
        fs
    }

    #[test]
    fn a_newer_version_is_refused_and_left_alone() {
        let fs = fs();
        filled(&fs, 1);
        let mut newer = copy(&fs, 0);
        newer[at::VERSION] = 2;
        let crc = crc32c::crc32c(&newer[..at::HEADER_CRC]);
        newer[at::HEADER_CRC..META_HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
        put(&fs, 1, &newer);
        let err = open(&fs).unwrap_err();
        assert!(
            matches!(
                err,
                MetaError::Corrupt(MetaCorruption::Version {
                    file: "meta.1",
                    version: 2
                })
            ),
            "{err}"
        );
        assert_eq!(copy(&fs, 1), newer);
    }

    #[test]
    fn compaction_replaces_the_records_with_a_snapshot() {
        let fs = fs();
        block_on(async {
            let mut log = MetaLog::create(fs.clone(), DIR).await.unwrap();
            for i in 0..3 {
                log.append(&record(i)).await.unwrap();
            }
            log.compact(b"snapshot of 0..3").await.unwrap();
            log.append(&record(3)).await.unwrap();
        });
        fs.crash();
        let (mut log, replay) = open(&fs).unwrap();
        assert_eq!(replay.snapshot.as_deref(), Some(&b"snapshot of 0..3"[..]));
        assert_eq!(replay.entries, [record(3)]);
        assert_eq!(replay.repaired, [false, false]);
        block_on(log.compact(b"snapshot of 0..4")).unwrap();
        drop(log);
        fs.crash();
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.snapshot.as_deref(), Some(&b"snapshot of 0..4"[..]));
        assert_eq!(replay.entries, entries(0));
    }

    #[test]
    fn a_compaction_cut_between_copies_keeps_either_side() {
        let fs = fs();
        filled(&fs, 3);
        let old = copy(&fs, 0);
        // As if the first copy was replaced and the crash came before the
        // second.
        let mut newer = Vec::new();
        Header {
            generation: 1,
            first_index: 3,
        }
        .encode(&mut newer);
        encode_record(3, Kind::Snapshot, b"snap", &mut newer);
        put(&fs, 0, &newer);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.snapshot.as_deref(), Some(&b"snap"[..]));
        assert_eq!(replay.repaired, [false, true]);
        assert_eq!(copy(&fs, 1), newer);

        // A newer copy whose snapshot is damaged: the older copy stands in.
        let mut damaged = newer.clone();
        damaged[META_HEADER_LEN + META_RECORD_HEADER_LEN] ^= 1;
        put(&fs, 0, &damaged);
        put(&fs, 1, &old);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!((replay.snapshot, replay.entries), (None, entries(3)));
        assert_eq!(copy(&fs, 0), old);
    }

    #[test]
    fn leftover_temporary_files_are_removed() {
        let fs = fs();
        filled(&fs, 1);
        block_on(async {
            fs.open(&Path::new(DIR).join(TEMP_FILES[1]), OpenMode::Create)
                .await
                .unwrap();
        });
        open(&fs).unwrap();
        fs.crash();
        assert_eq!(
            block_on(fs.list(Path::new(DIR))).unwrap(),
            META_FILES.map(std::ffi::OsString::from)
        );
    }

    #[test]
    fn oversized_records_are_refused_without_writing() {
        let fs = fs();
        filled(&fs, 0);
        let (mut log, _) = open(&fs).unwrap();
        let big = vec![0; MAX_META_RECORD_BYTES + 1];
        assert!(matches!(
            block_on(log.append(&big)),
            Err(MetaError::TooLarge { len }) if len == MAX_META_RECORD_BYTES + 1
        ));
        assert!(matches!(
            block_on(log.compact(&big)),
            Err(MetaError::TooLarge { .. })
        ));
        block_on(log.append(b"fine")).unwrap();
        // A log near its limit refuses what would pass it.
        log.end = MAX_META_FILE_BYTES - 30;
        assert!(matches!(
            block_on(log.append(&[0; 7])),
            Err(MetaError::Full { .. })
        ));
    }

    #[test]
    fn a_failed_sync_poisons_the_log() {
        let fs = fs();
        filled(&fs, 1);
        let (mut log, _) = open(&fs).unwrap();
        fs.faults().fail_next_sync(io::ErrorKind::Other);
        assert!(matches!(
            block_on(log.append(b"x")),
            Err(MetaError::Io {
                op: "sync metadata log",
                ..
            })
        ));
        assert!(matches!(
            block_on(log.append(b"y")),
            Err(MetaError::Poisoned)
        ));
        assert!(matches!(
            block_on(log.compact(b"z")),
            Err(MetaError::Poisoned)
        ));
    }

    #[test]
    fn compaction_is_due_once_entries_outweigh_the_snapshot() {
        let fs = fs();
        filled(&fs, 0);
        let (mut log, _) = open(&fs).unwrap();
        assert!(!log.needs_compaction());
        let chunk = vec![7; 1 << 20];
        for _ in 0..3 {
            block_on(log.append(&chunk)).unwrap();
            // A small log is not worth rewriting, however small its snapshot.
            assert!(!log.needs_compaction());
        }
        block_on(log.append(&chunk)).unwrap();
        assert!(log.needs_compaction());
        block_on(log.compact(&chunk)).unwrap();
        assert!(!log.needs_compaction());
    }

    #[test]
    fn a_record_needs_its_magic_and_zeroed_spare_bytes_even_with_a_good_checksum() {
        let mut bytes = Vec::new();
        encode_record(5, Kind::Entry, b"payload", &mut bytes);
        assert!(record_at(&bytes, 0).is_some());
        let reseal = |bytes: &mut Vec<u8>| {
            let crc = record_crc(bytes);
            bytes[at::RECORD_CRC..at::RECORD_CRC + 4].copy_from_slice(&crc.to_le_bytes());
        };
        let mut wrong_magic = bytes.clone();
        wrong_magic[0] ^= 1;
        reseal(&mut wrong_magic);
        assert_eq!(record_at(&wrong_magic, 0), None);
        let mut spare = bytes.clone();
        spare[at::KIND + 1] = 1;
        reseal(&mut spare);
        assert_eq!(record_at(&spare, 0), None);
        let mut kind = bytes;
        kind[at::KIND] = 2;
        reseal(&mut kind);
        assert_eq!(record_at(&kind, 0), None);
    }

    #[test]
    fn a_record_longer_than_the_limit_is_not_a_record() {
        let mut bytes = Vec::new();
        encode_record(
            1,
            Kind::Entry,
            &vec![3; MAX_META_RECORD_BYTES + 1],
            &mut bytes,
        );
        assert_eq!(record_at(&bytes, 0), None);
        bytes.truncate(bytes.len() - 1);
        let len = u32::try_from(MAX_META_RECORD_BYTES).unwrap();
        bytes[at::LEN..at::LEN + 4].copy_from_slice(&len.to_le_bytes());
        let crc = record_crc(&bytes);
        bytes[at::RECORD_CRC..at::RECORD_CRC + 4].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            record_at(&bytes, 0).map(|found| found.end),
            Some(bytes.len())
        );
    }

    /// A copy as recovery would read it: a fresh header, then each piece.
    fn crafted(pieces: &[Piece]) -> Vec<u8> {
        let mut bytes = Vec::new();
        Header {
            generation: 0,
            first_index: 0,
        }
        .encode(&mut bytes);
        for piece in pieces {
            match *piece {
                Piece::Entry(index, payload) => {
                    encode_record(index, Kind::Entry, payload, &mut bytes);
                }
                Piece::Damaged(index, payload) => {
                    encode_record(index, Kind::Entry, payload, &mut bytes);
                    *bytes.last_mut().unwrap() ^= 1;
                }
            }
        }
        bytes
    }

    enum Piece {
        Entry(u64, &'static [u8]),
        /// A record whose checksum no longer matches.
        Damaged(u64, &'static [u8]),
    }

    fn opened(a: &[Piece], b: &[Piece]) -> Result<Replay, MetaError> {
        let fs = fs();
        put(&fs, 0, &crafted(a));
        put(&fs, 1, &crafted(b));
        open(&fs).map(|(_, replay)| replay)
    }

    #[test]
    fn a_readable_record_out_of_place_is_corruption_not_the_end() {
        use Piece::Entry;
        let copy = [Entry(0, b"a"), Entry(1, b"b"), Entry(3, b"d")];
        let err = opened(&copy, &copy).unwrap_err();
        assert!(
            matches!(err, MetaError::Corrupt(MetaCorruption::Gap { index: 2 })),
            "{err}"
        );
        let fs = fs();
        put(&fs, 0, &crafted(&copy));
        assert!(matches!(
            open(&fs),
            Err(MetaError::Corrupt(MetaCorruption::Gap { index: 2 }))
        ));
    }

    #[test]
    fn a_torn_record_that_holds_copies_of_older_records_is_only_torn() {
        let fs = fs();
        filled(&fs, 2);
        // The last append carried what reads as an earlier entry and as a
        // snapshot, and the crash tore its end off.
        let mut payload = Vec::new();
        encode_record(0, Kind::Entry, b"record 0", &mut payload);
        encode_record(2, Kind::Snapshot, b"snapshot", &mut payload);
        payload.extend_from_slice(b"end");
        let mut bytes = copy(&fs, 0);
        encode_record(2, Kind::Entry, &payload, &mut bytes);
        bytes.pop();
        put(&fs, 0, &bytes);
        put(&fs, 1, &bytes);
        let (_, replay) = open(&fs).unwrap();
        assert_eq!(replay.entries, entries(2));
        assert_eq!(replay.snapshot, None);
        assert_eq!(copy(&fs, 0), &bytes[..record_start(2)]);
    }

    #[test]
    fn past_a_break_in_both_copies_a_record_both_hold_wins() {
        use Piece::{Damaged, Entry};
        let replay = opened(
            &[
                Entry(0, b"a"),
                Damaged(1, b"x"),
                Entry(1, b"only in one"),
                Entry(1, b"in both"),
            ],
            &[Entry(0, b"a"), Damaged(1, b"y"), Entry(1, b"in both")],
        )
        .unwrap();
        assert_eq!(replay.entries, [b"a".as_slice(), b"in both"]);
    }

    #[test]
    fn past_a_break_in_both_copies_a_record_one_holds_twice_is_taken() {
        use Piece::{Damaged, Entry};
        let replay = opened(
            &[
                Entry(0, b"a"),
                Damaged(1, b"x"),
                Entry(1, b"b"),
                Entry(1, b"b"),
            ],
            &[Entry(0, b"a"), Damaged(1, b"x")],
        )
        .unwrap();
        assert_eq!(replay.entries, [b"a".as_slice(), b"b"]);
        let err = opened(
            &[
                Entry(0, b"a"),
                Damaged(1, b"x"),
                Entry(1, b"b"),
                Entry(1, b"c"),
            ],
            &[Entry(0, b"a"), Damaged(1, b"x")],
        )
        .unwrap_err();
        assert!(
            matches!(
                err,
                MetaError::Corrupt(MetaCorruption::Disagree { index: 1 })
            ),
            "{err}"
        );
    }

    #[test]
    fn a_record_lost_in_one_copy_past_the_end_of_the_other_is_corruption() {
        use Piece::{Damaged, Entry};
        let err = opened(
            &[Entry(0, b"a"), Damaged(1, b"b"), Entry(2, b"c")],
            &[Entry(0, b"a")],
        )
        .unwrap_err();
        assert!(
            matches!(err, MetaError::Corrupt(MetaCorruption::Gap { index: 1 })),
            "{err}"
        );
        let err = opened(
            &[Entry(0, b"a")],
            &[Entry(0, b"a"), Damaged(1, b"b"), Entry(2, b"c")],
        )
        .unwrap_err();
        assert!(
            matches!(err, MetaError::Corrupt(MetaCorruption::Gap { index: 1 })),
            "{err}"
        );
    }

    #[test]
    fn compaction_is_due_one_byte_past_the_threshold() {
        let fs = fs();
        filled(&fs, 0);
        let (mut log, _) = open(&fs).unwrap();
        let header = META_RECORD_HEADER_LEN as u64;
        let fill = |to: u64| vec![1; usize::try_from(to - header).unwrap()];
        block_on(log.append(&fill(COMPACT_AFTER_BYTES))).unwrap();
        assert!(!log.needs_compaction());
        block_on(log.append(b"")).unwrap();
        assert!(log.needs_compaction());

        // Past a snapshot bigger than the threshold, the entries must
        // outweigh the snapshot, and reopening counts it the same way.
        let snapshot = vec![2; 5 << 20];
        block_on(log.compact(&snapshot)).unwrap();
        let base = (META_HEADER_LEN + META_RECORD_HEADER_LEN + snapshot.len()) as u64;
        assert_eq!(log.base_len, base);
        drop(log);
        let (mut log, replay) = open(&fs).unwrap();
        assert_eq!(replay.snapshot.as_deref(), Some(snapshot.as_slice()));
        assert_eq!(log.base_len, base);
        block_on(log.append(&fill(base))).unwrap();
        assert!(!log.needs_compaction());
        block_on(log.append(b"")).unwrap();
        assert!(log.needs_compaction());
    }

    #[test]
    fn the_largest_record_that_fits_is_accepted() {
        let fs = fs();
        filled(&fs, 0);
        let (log, _) = open(&fs).unwrap();
        assert!(log.check(MAX_META_RECORD_BYTES, log.end).is_ok());
        let last = MAX_META_FILE_BYTES - (META_RECORD_HEADER_LEN + 7) as u64;
        assert!(log.check(7, last).is_ok());
        assert!(matches!(
            log.check(7, last + 1),
            Err(MetaError::Full { .. })
        ));
    }

    #[test]
    fn a_copy_longer_than_the_limit_is_refused_before_it_is_read() {
        let fs = fs();
        filled(&fs, 1);
        let len = copy(&fs, 0).len() as u64;
        block_on(async {
            let file = fs
                .open(&Path::new(DIR).join(META_FILES[0]), OpenMode::Existing)
                .await
                .unwrap();
            assert_eq!(
                read_whole(&file, META_FILES[0], len).await.unwrap().len() as u64,
                len
            );
            assert!(matches!(
                read_whole(&file, META_FILES[0], len - 1).await,
                Err(MetaError::Corrupt(MetaCorruption::TooLong { len: l, .. })) if l == len
            ));
        });
    }
}
