// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Producer state snapshots: what the partition remembers of its producers
//! as of one offset, in `snapshot/<offset>.producers` (ADR 0011).
//!
//! ```text
//! Header (48 bytes, little-endian)
//! offset  size  field
//!      0     4  magic            "DRPS"
//!      4     2  format_version   1
//!      6     2  header_len       48
//!      8     8  offset           the snapshot holds the batches below it
//!     16    16  partition_uid
//!     32     4  producer_count
//!     36     8  reserved         zero
//!     44     4  header_crc       CRC32C of bytes 0 to 43
//!
//! Producer (20 bytes, then its batches), by increasing producer_id
//!      0     8  producer_id
//!      8     2  producer_epoch
//!     10     1  batch_count      1 to 5
//!     11     1  reserved         zero
//!     12     8  idle_ms          how long it had been idle
//!
//! Batch (24 bytes), oldest first, each following the one before
//!      0     4  first_sequence
//!      4     4  last_sequence
//!      8     8  base_offset
//!     16     8  last_offset
//!
//! Trailer
//!      0     4  crc              CRC32C of every byte after the header
//! ```
//!
//! A snapshot is derived data: the log holds every batch it was built
//! from. A snapshot that cannot be read is passed over, and the state is
//! rebuilt from an older one or from the start of the log.

use core::time::Duration;
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};

use deras_io::{File, Fs, OpenMode};
use deras_proto::api::{ProducerEpoch, ProducerId, ProducerIdentity, Sequence};
use deras_proto::{Offset, PartitionUid};

use super::{BATCHES_PER_PRODUCER, MAX_PRODUCERS_LIMIT, ProducerEntry, WrittenBatch};

/// The directory of a partition that holds its snapshots (ADR 0006).
pub(crate) const SNAPSHOT_DIR: &str = "snapshot";
/// The first bytes of a producer state snapshot.
pub(crate) const PRODUCER_SNAPSHOT_MAGIC: [u8; 4] = *b"DRPS";
/// The snapshot format this build writes and reads.
pub(crate) const PRODUCER_SNAPSHOT_VERSION: u16 = 1;
/// Bytes of a snapshot's header.
pub(crate) const PRODUCER_SNAPSHOT_HEADER_LEN: usize = 48;
/// The header length as its field holds it.
const HEADER_LEN_FIELD: u16 = 48;
const _: () = assert!(HEADER_LEN_FIELD as usize == PRODUCER_SNAPSHOT_HEADER_LEN);

const ENTRY_LEN: usize = 20;
const BATCH_LEN: usize = 24;
const TRAILER_LEN: usize = 4;
const EXTENSION: &str = "producers";
const TEMP_EXTENSION: &str = "producers.tmp";
const NAME_DIGITS: usize = 20;
/// Snapshots kept: the newest, and one before it in case the newest
/// cannot be read.
pub(crate) const KEEP: usize = 2;

/// The longest snapshot: a full header, the most producers, each with
/// every batch, and the trailer.
const MAX_LEN: u64 = (PRODUCER_SNAPSHOT_HEADER_LEN
    + MAX_PRODUCERS_LIMIT as usize * (ENTRY_LEN + BATCHES_PER_PRODUCER * BATCH_LEN)
    + TRAILER_LEN) as u64;

/// A producer state snapshot, as read from its file.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerSnapshot {
    /// The snapshot holds the batches below this offset.
    pub offset: Offset,
    /// Its producers, by increasing ID.
    pub entries: Vec<ProducerEntry>,
}

impl ProducerSnapshot {
    /// The bytes of a snapshot of `entries` for `partition` as of `offset`.
    ///
    /// # Panics
    ///
    /// If `entries` is not what [`ProducerState::entries`] gives: more
    /// producers than [`MAX_PRODUCERS_LIMIT`], not by increasing ID, or a
    /// producer with no batch or more than [`BATCHES_PER_PRODUCER`].
    ///
    /// [`ProducerState::entries`]: super::ProducerState::entries
    #[must_use]
    pub fn encode(partition: PartitionUid, offset: Offset, entries: &[ProducerEntry]) -> Vec<u8> {
        encode(partition, offset, entries)
    }

    /// Reads the snapshot that `encode` wrote for `partition` at `offset`.
    ///
    /// # Errors
    ///
    /// [`SnapshotError`] for anything `encode` would not have written.
    pub fn decode(
        bytes: &[u8],
        partition: PartitionUid,
        offset: Offset,
    ) -> Result<Self, SnapshotError> {
        decode(bytes, partition, offset)
    }
}

/// The file name of the snapshot at `offset`.
pub(crate) fn file_name(offset: Offset) -> String {
    format!("{:0NAME_DIGITS$}.{EXTENSION}", offset.get())
}

/// What a name in the snapshot directory is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Name {
    Snapshot(Offset),
    Temporary,
}

pub(crate) fn parse_name(name: &str) -> Option<Name> {
    let (digits, extension) = name.split_once('.')?;
    if digits.len() != NAME_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let offset = Offset::new(digits.parse().ok()?);
    match extension {
        EXTENSION => Some(Name::Snapshot(offset)),
        TEMP_EXTENSION => Some(Name::Temporary),
        _ => None,
    }
}

/// Writes a snapshot of `entries` as of `offset`.
///
/// # Panics
///
/// If `entries` breaks what a snapshot holds: more producers than
/// [`MAX_PRODUCERS_LIMIT`], producers not by increasing ID, or a producer
/// with no batch or more than [`BATCHES_PER_PRODUCER`].
pub(crate) fn encode(
    partition: PartitionUid,
    offset: Offset,
    entries: &[ProducerEntry],
) -> Vec<u8> {
    let count = u32::try_from(entries.len()).unwrap_or(u32::MAX);
    assert!(
        count <= MAX_PRODUCERS_LIMIT,
        "a snapshot holds at most the producer limit"
    );
    let batches: usize = entries.iter().map(|e| e.batches.len()).sum();
    let mut out = Vec::with_capacity(
        PRODUCER_SNAPSHOT_HEADER_LEN
            + entries.len() * ENTRY_LEN
            + batches * BATCH_LEN
            + TRAILER_LEN,
    );
    out.extend_from_slice(&PRODUCER_SNAPSHOT_MAGIC);
    out.extend_from_slice(&PRODUCER_SNAPSHOT_VERSION.to_le_bytes());
    out.extend_from_slice(&HEADER_LEN_FIELD.to_le_bytes());
    out.extend_from_slice(&offset.get().to_le_bytes());
    out.extend_from_slice(&partition.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&[0; 8]);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    let mut previous = None;
    for entry in entries {
        let id = entry.producer.id;
        assert!(
            previous < Some(id),
            "snapshot producers are in increasing ID order"
        );
        previous = Some(id);
        let batch_count = u8::try_from(entry.batches.len()).unwrap_or(u8::MAX);
        assert!(
            (1..=BATCHES_PER_PRODUCER).contains(&usize::from(batch_count)),
            "a remembered producer has 1 to {BATCHES_PER_PRODUCER} batches"
        );
        out.extend_from_slice(&id.get().to_le_bytes());
        out.extend_from_slice(&entry.producer.epoch.get().to_le_bytes());
        out.push(batch_count);
        out.push(0);
        let idle_ms = u64::try_from(entry.idle.as_millis()).unwrap_or(u64::MAX);
        out.extend_from_slice(&idle_ms.to_le_bytes());
        for batch in &entry.batches {
            out.extend_from_slice(&batch.first.get().to_le_bytes());
            out.extend_from_slice(&batch.last.get().to_le_bytes());
            out.extend_from_slice(&batch.base_offset.get().to_le_bytes());
            out.extend_from_slice(&batch.last_offset.get().to_le_bytes());
        }
    }
    let crc = crc32c::crc32c(&out[PRODUCER_SNAPSHOT_HEADER_LEN..]);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// Why a snapshot cannot be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotError {
    /// The header is not a snapshot's, or fails its checksum.
    #[error("the snapshot header is damaged or not a producer snapshot")]
    Header,
    /// Written by a format version this build cannot read.
    #[error("producer snapshot format version {0} is not one this build reads")]
    Version(u16),
    /// The snapshot is of another partition or another offset than its name.
    #[error("the snapshot belongs to another partition or offset than its file name")]
    Misplaced,
    /// The body fails its checksum, or is cut short.
    #[error("the snapshot body is damaged or cut short")]
    Body,
    /// A field holds what a snapshot never holds.
    #[error("the snapshot holds an invalid {0}")]
    Invalid(&'static str),
}

/// Reads a snapshot [`encode`] wrote for `partition` at `offset`.
///
/// Decoding is strict: anything `encode` would not write is refused.
pub(crate) fn decode(
    bytes: &[u8],
    partition: PartitionUid,
    offset: Offset,
) -> Result<ProducerSnapshot, SnapshotError> {
    let header = bytes
        .first_chunk::<PRODUCER_SNAPSHOT_HEADER_LEN>()
        .ok_or(SnapshotError::Header)?;
    if header[..4] != PRODUCER_SNAPSHOT_MAGIC {
        return Err(SnapshotError::Header);
    }
    let stored = u32::from_le_bytes(take(header, 44));
    if stored != crc32c::crc32c(&header[..44]) {
        return Err(SnapshotError::Header);
    }
    let version = u16::from_le_bytes(take(header, 4));
    if version != PRODUCER_SNAPSHOT_VERSION {
        return Err(SnapshotError::Version(version));
    }
    if u16::from_le_bytes(take(header, 6)) != HEADER_LEN_FIELD || take::<8>(header, 36) != [0; 8] {
        return Err(SnapshotError::Invalid("header field"));
    }
    if Offset::new(u64::from_le_bytes(take(header, 8))) != offset
        || PartitionUid::from_le_bytes(take(header, 16)) != partition
    {
        return Err(SnapshotError::Misplaced);
    }
    let count = u32::from_le_bytes(take(header, 32));
    if count > MAX_PRODUCERS_LIMIT {
        return Err(SnapshotError::Invalid("producer count"));
    }
    let body = &bytes[PRODUCER_SNAPSHOT_HEADER_LEN..];
    let (body, trailer) = body
        .split_last_chunk::<TRAILER_LEN>()
        .ok_or(SnapshotError::Body)?;
    if u32::from_le_bytes(*trailer) != crc32c::crc32c(body) {
        return Err(SnapshotError::Body);
    }
    let mut r = body;
    // Each producer takes at least one entry and one batch, which bounds
    // the allocation by the bytes there are.
    let count = usize::try_from(count).unwrap_or(usize::MAX);
    if count > r.len() / (ENTRY_LEN + BATCH_LEN) {
        return Err(SnapshotError::Invalid("length"));
    }
    let mut entries = Vec::with_capacity(count);
    let mut previous = None;
    for _ in 0..count {
        let entry: &[u8; ENTRY_LEN] = next(&mut r)?;
        let id = ProducerId::new(u64::from_le_bytes(take(entry, 0)))
            .ok_or(SnapshotError::Invalid("producer id"))?;
        if previous >= Some(id) {
            return Err(SnapshotError::Invalid("producer order"));
        }
        previous = Some(id);
        let epoch = ProducerEpoch::new(u16::from_le_bytes(take(entry, 8)))
            .ok_or(SnapshotError::Invalid("producer epoch"))?;
        let batch_count = usize::from(entry[10]);
        if !(1..=BATCHES_PER_PRODUCER).contains(&batch_count) || entry[11] != 0 {
            return Err(SnapshotError::Invalid("batch count"));
        }
        let idle = Duration::from_millis(u64::from_le_bytes(take(entry, 12)));
        let mut batches = Vec::with_capacity(batch_count);
        for _ in 0..batch_count {
            let raw: &[u8; BATCH_LEN] = next(&mut r)?;
            let sequence = |at| {
                Sequence::new(u32::from_le_bytes(take(raw, at)))
                    .ok_or(SnapshotError::Invalid("sequence"))
            };
            let batch = WrittenBatch::new(
                sequence(0)?,
                sequence(4)?,
                Offset::new(u64::from_le_bytes(take(raw, 8))),
                Offset::new(u64::from_le_bytes(take(raw, 16))),
            );
            check_batch(&batch, batches.last(), offset)?;
            batches.push(batch);
        }
        entries.push(ProducerEntry::new(
            ProducerIdentity::new(id, epoch),
            idle,
            batches,
        ));
    }
    if !r.is_empty() {
        return Err(SnapshotError::Invalid("trailing bytes"));
    }
    Ok(ProducerSnapshot { offset, entries })
}

/// A batch spans as many offsets as sequences, lies below the snapshot's
/// offset, and follows the batch before it.
fn check_batch(
    batch: &WrittenBatch,
    before: Option<&WrittenBatch>,
    offset: Offset,
) -> Result<(), SnapshotError> {
    let span = batch.last_offset.get().checked_sub(batch.base_offset.get());
    let sequences = batch.last.get().wrapping_sub(batch.first.get()) & Sequence::MAX.get();
    if span != Some(u64::from(sequences)) || batch.last_offset >= offset {
        return Err(SnapshotError::Invalid("batch"));
    }
    if let Some(before) = before
        && (before.last.next() != batch.first || before.last_offset >= batch.base_offset)
    {
        return Err(SnapshotError::Invalid("batch order"));
    }
    Ok(())
}

fn take<const N: usize>(block: &[u8], at: usize) -> [u8; N] {
    let mut out = [0; N];
    if let Some(bytes) = block.get(at..at + N) {
        out.copy_from_slice(bytes);
    }
    out
}

fn next<'a, const N: usize>(r: &mut &'a [u8]) -> Result<&'a [u8; N], SnapshotError> {
    let (chunk, rest) = r.split_first_chunk::<N>().ok_or(SnapshotError::Body)?;
    *r = rest;
    Ok(chunk)
}

/// The snapshots in `partition_dir`, by increasing offset, and the
/// temporary files a crash left there. A partition with no snapshot
/// directory has neither.
pub(crate) async fn list<S: Fs>(
    fs: &S,
    partition_dir: &Path,
) -> io::Result<(Vec<Offset>, Vec<OsString>)> {
    let dir = partition_dir.join(SNAPSHOT_DIR);
    let names = match fs.list(&dir).await {
        Ok(names) => names,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), Vec::new())),
        Err(e) => return Err(e),
    };
    let mut offsets = Vec::new();
    let mut temporary = Vec::new();
    for name in names {
        // Files that are not snapshots belong to someone else.
        match name.to_str().and_then(parse_name) {
            Some(Name::Snapshot(offset)) => offsets.push(offset),
            Some(Name::Temporary) => temporary.push(name),
            None => {}
        }
    }
    offsets.sort_unstable();
    Ok((offsets, temporary))
}

/// Reads the snapshot at `offset`; `Ok(Err(_))` when it cannot be used.
pub(crate) async fn read<S: Fs>(
    fs: &S,
    partition_dir: &Path,
    partition: PartitionUid,
    offset: Offset,
) -> io::Result<Result<ProducerSnapshot, SnapshotError>> {
    read_up_to(fs, partition_dir, partition, offset, MAX_LEN).await
}

/// [`read`], refusing a file longer than `max_len` before reading it.
async fn read_up_to<S: Fs>(
    fs: &S,
    partition_dir: &Path,
    partition: PartitionUid,
    offset: Offset,
    max_len: u64,
) -> io::Result<Result<ProducerSnapshot, SnapshotError>> {
    let path = partition_dir.join(SNAPSHOT_DIR).join(file_name(offset));
    let file = fs.open(&path, OpenMode::Existing).await?;
    let len = file.size().await?;
    if len > max_len {
        return Ok(Err(SnapshotError::Invalid("length")));
    }
    let len = usize::try_from(len).map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
    let mut bytes = Vec::with_capacity(len);
    // Every pass reads at least one byte or stops.
    while bytes.len() < len {
        let pos = bytes.len() as u64;
        let (read, back) = file.read_at(bytes, pos).await;
        bytes = back;
        if read? == 0 {
            return Ok(Err(SnapshotError::Body));
        }
    }
    Ok(decode(&bytes, partition, offset))
}

/// Writes `bytes` as the snapshot at `offset`: under a temporary name,
/// synced, renamed into place, and the directory synced, so a crash leaves
/// the whole snapshot or none. Then removes all but the newest [`KEEP`]
/// snapshots, and any temporary file.
pub(crate) async fn write<S: Fs>(
    fs: &S,
    partition_dir: &Path,
    offset: Offset,
    bytes: Vec<u8>,
) -> io::Result<()> {
    let dir = partition_dir.join(SNAPSHOT_DIR);
    match fs.create_dir(&dir).await {
        Ok(()) => fs.sync_dir(partition_dir).await?,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let name = file_name(offset);
    let temp: PathBuf = dir.join(format!("{name}.tmp"));
    let len = bytes.len() as u64;
    let file = fs.open(&temp, OpenMode::Create).await?;
    let (written, _) = deras_io::write_all_at(&file, bytes, 0).await;
    written?;
    file.set_len(len).await?;
    file.sync_data().await?;
    drop(file);
    fs.rename(&temp, &dir.join(&name)).await?;
    fs.sync_dir(&dir).await?;
    prune(fs, partition_dir).await
}

/// Removes all but the newest [`KEEP`] snapshots, and temporary files.
pub(crate) async fn prune<S: Fs>(fs: &S, partition_dir: &Path) -> io::Result<()> {
    let (offsets, temporary) = list(fs, partition_dir).await?;
    let dir = partition_dir.join(SNAPSHOT_DIR);
    let old = offsets.len().saturating_sub(KEEP);
    let mut removed = false;
    for offset in &offsets[..old] {
        remove(fs, &dir.join(file_name(*offset))).await?;
        removed = true;
    }
    for name in &temporary {
        remove(fs, &dir.join(name)).await?;
        removed = true;
    }
    if removed {
        fs.sync_dir(&dir).await?;
    }
    Ok(())
}

/// Removes the snapshot at `offset`, which no longer fits the log.
pub(crate) async fn discard<S: Fs>(fs: &S, partition_dir: &Path, offset: Offset) -> io::Result<()> {
    let dir = partition_dir.join(SNAPSHOT_DIR);
    remove(fs, &dir.join(file_name(offset))).await?;
    fs.sync_dir(&dir).await
}

async fn remove<S: Fs>(fs: &S, path: &Path) -> io::Result<()> {
    match fs.remove(path).await {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};
    use proptest::prelude::*;

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(42);

    fn entry(id: u64, epoch: u16, first: u32, batches: u32, base: u64) -> ProducerEntry {
        let mut written = Vec::new();
        let mut sequence = Sequence::new(first).expect("a sequence");
        let mut offset = base;
        for _ in 0..batches {
            let last = sequence.add(1);
            written.push(WrittenBatch::new(
                sequence,
                last,
                Offset::new(offset),
                Offset::new(offset + 1),
            ));
            sequence = last.next();
            offset += 3;
        }
        ProducerEntry::new(
            ProducerIdentity::new(
                ProducerId::new(id).expect("an id"),
                ProducerEpoch::new(epoch).expect("an epoch"),
            ),
            Duration::from_millis(id.saturating_mul(1000)),
            written,
        )
    }

    fn sample() -> Vec<ProducerEntry> {
        vec![
            entry(1, 0, 0, 1, 0),
            entry(7, 3, 100, 5, 10),
            entry(9, 0, Sequence::MAX.get(), 2, 40),
        ]
    }

    #[test]
    fn a_snapshot_round_trips() {
        let entries = sample();
        let bytes = encode(PARTITION, Offset::new(100), &entries);
        let snapshot = decode(&bytes, PARTITION, Offset::new(100)).expect("valid");
        assert_eq!(snapshot.entries, entries);
        assert_eq!(snapshot.offset, Offset::new(100));
        let empty = encode(PARTITION, Offset::ZERO, &[]);
        assert_eq!(empty.len(), PRODUCER_SNAPSHOT_HEADER_LEN + TRAILER_LEN);
        assert_eq!(
            decode(&empty, PARTITION, Offset::ZERO)
                .expect("valid")
                .entries,
            []
        );
    }

    #[test]
    fn the_layout_matches_the_adr() {
        let bytes = encode(PARTITION, Offset::new(100), &sample()[..1]);
        assert_eq!(&bytes[..4], b"DRPS");
        assert_eq!(bytes[4..6], 1_u16.to_le_bytes());
        assert_eq!(bytes[6..8], 48_u16.to_le_bytes());
        assert_eq!(bytes[8..16], 100_u64.to_le_bytes());
        assert_eq!(bytes[16..32], PARTITION.to_le_bytes());
        assert_eq!(bytes[32..36], 1_u32.to_le_bytes());
        assert_eq!(bytes[48..56], 1_u64.to_le_bytes(), "producer id");
        assert_eq!(bytes[58], 1, "batch count");
        assert_eq!(bytes[60..68], 1000_u64.to_le_bytes(), "idle ms");
        assert_eq!(bytes.len(), 48 + 20 + 24 + 4);
    }

    #[test]
    fn a_snapshot_of_another_partition_or_offset_is_misplaced() {
        let bytes = encode(PARTITION, Offset::new(100), &sample());
        assert_eq!(
            decode(&bytes, PartitionUid::new(43), Offset::new(100)),
            Err(SnapshotError::Misplaced)
        );
        assert_eq!(
            decode(&bytes, PARTITION, Offset::new(99)),
            Err(SnapshotError::Misplaced)
        );
    }

    #[test]
    fn every_flipped_bit_and_every_cut_is_refused() {
        let bytes = encode(PARTITION, Offset::new(100), &sample());
        for at in 0..bytes.len() {
            for bit in 0..8 {
                let mut damaged = bytes.clone();
                damaged[at] ^= 1 << bit;
                assert!(
                    decode(&damaged, PARTITION, Offset::new(100)).is_err(),
                    "{at} {bit}"
                );
            }
        }
        for len in 0..bytes.len() {
            assert!(
                decode(&bytes[..len], PARTITION, Offset::new(100)).is_err(),
                "{len}"
            );
        }
    }

    #[test]
    fn an_unknown_version_is_named() {
        let mut bytes = encode(PARTITION, Offset::new(100), &sample());
        bytes[4..6].copy_from_slice(&2_u16.to_le_bytes());
        let crc = crc32c::crc32c(&bytes[..44]);
        bytes[44..48].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode(&bytes, PARTITION, Offset::new(100)),
            Err(SnapshotError::Version(2))
        );
    }

    /// Re-seals a body edited in a test, so only the edit is wrong.
    fn reseal(bytes: &mut [u8]) {
        let end = bytes.len() - TRAILER_LEN;
        let crc = crc32c::crc32c(&bytes[PRODUCER_SNAPSHOT_HEADER_LEN..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn fields_a_snapshot_never_holds_are_refused_even_with_good_checksums() {
        let good = encode(PARTITION, Offset::new(100), &sample());
        let cases: [(usize, &[u8], &str); 6] = [
            // The second producer's id below the first's.
            (48 + 44, &0_u64.to_le_bytes(), "producer order"),
            (48 + 8, &0x8000_u16.to_le_bytes(), "producer epoch"),
            (48 + 10, &[0], "batch count"),
            (48 + 11, &[1], "batch count"),
            // The first batch's last sequence no longer matches its span.
            (48 + 24, &5_u32.to_le_bytes(), "batch"),
            (48 + 20, &0x8000_0000_u32.to_le_bytes(), "sequence"),
        ];
        for (at, value, what) in cases {
            let mut bytes = good.clone();
            bytes[at..at + value.len()].copy_from_slice(value);
            reseal(&mut bytes);
            assert_eq!(
                decode(&bytes, PARTITION, Offset::new(100)),
                Err(SnapshotError::Invalid(what)),
                "{what} at {at}"
            );
        }
        // Batches at or past the snapshot's offset.
        let late = encode(PARTITION, Offset::new(40), &sample());
        assert_eq!(
            decode(&late, PARTITION, Offset::new(40)),
            Err(SnapshotError::Invalid("batch"))
        );
    }

    #[test]
    fn names_round_trip_and_others_are_ignored() {
        assert_eq!(
            file_name(Offset::new(4096)),
            "00000000000000004096.producers"
        );
        assert_eq!(
            parse_name(&file_name(Offset::new(7))),
            Some(Name::Snapshot(Offset::new(7)))
        );
        assert_eq!(
            parse_name("00000000000000000007.producers.tmp"),
            Some(Name::Temporary)
        );
        for other in [
            "7.producers",
            "0000000000000000000x.producers",
            "00000000000000000007.log",
            "notes",
        ] {
            assert_eq!(parse_name(other), None, "{other}");
        }
    }

    #[test]
    fn writes_keep_the_newest_two_and_clear_temporary_files() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            fs.create_dir(dir).await.expect("a directory");
            assert_eq!(list(&fs, dir).await.expect("listed"), (vec![], vec![]));
            for offset in [10, 20, 30] {
                let bytes = encode(PARTITION, Offset::new(offset), &[]);
                write(&fs, dir, Offset::new(offset), bytes)
                    .await
                    .expect("written");
            }
            let leftover = dir
                .join(SNAPSHOT_DIR)
                .join("00000000000000000040.producers.tmp");
            fs.open(&leftover, OpenMode::Create)
                .await
                .expect("a leftover");
            let (offsets, temporary) = list(&fs, dir).await.expect("listed");
            assert_eq!(offsets, [Offset::new(20), Offset::new(30)]);
            assert_eq!(temporary.len(), 1);
            prune(&fs, dir).await.expect("pruned");
            assert_eq!(
                list(&fs, dir).await.expect("listed").1,
                Vec::<OsString>::new()
            );
            let read_back = read(&fs, dir, PARTITION, Offset::new(30))
                .await
                .expect("read");
            assert_eq!(read_back.map(|s| s.offset), Ok(Offset::new(30)));
            discard(&fs, dir, Offset::new(30)).await.expect("removed");
            assert_eq!(list(&fs, dir).await.expect("listed").0, [Offset::new(20)]);
        });
    }

    #[test]
    fn the_longest_snapshot_holds_every_batch_of_the_most_producers() {
        // 48 B of header, 2^20 producers of 20 B with five batches of
        // 24 B each, and the 4 B trailer.
        assert_eq!(MAX_LEN, 48 + (1 << 20) * (20 + 5 * 24) + 4);
    }

    /// Writes `value` at `at` in the header and seals the header again.
    fn edit_header(bytes: &mut [u8], at: usize, value: &[u8]) {
        bytes[at..at + value.len()].copy_from_slice(value);
        let crc = crc32c::crc32c(&bytes[..44]);
        bytes[44..48].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn header_fields_a_snapshot_never_holds_are_refused() {
        let good = encode(PARTITION, Offset::new(100), &sample());
        let limit = MAX_PRODUCERS_LIMIT;
        let cases: [(usize, &[u8], SnapshotError); 5] = [
            (
                6,
                &47_u16.to_le_bytes(),
                SnapshotError::Invalid("header field"),
            ),
            (36, &[1], SnapshotError::Invalid("header field")),
            (
                32,
                &(limit + 1).to_le_bytes(),
                SnapshotError::Invalid("producer count"),
            ),
            // At the limit the count is allowed, but the body is far too
            // short for it.
            (32, &limit.to_le_bytes(), SnapshotError::Invalid("length")),
            // Three producers with eight batches: 252 B, room for at most
            // five producers of one batch each.
            (32, &6_u32.to_le_bytes(), SnapshotError::Invalid("length")),
        ];
        for (at, value, error) in cases {
            let mut bytes = good.clone();
            edit_header(&mut bytes, at, value);
            assert_eq!(
                decode(&bytes, PARTITION, Offset::new(100)),
                Err(error),
                "{value:?} at {at}"
            );
        }
    }

    #[test]
    fn batches_that_do_not_follow_each_other_are_refused() {
        let good = encode(PARTITION, Offset::new(100), &sample());
        // The second batch of producer 7: sequences 102..=103 at offsets
        // 13..=14, just after its first batch at 100..=101 and 10..=11.
        let second = 48 + (20 + 24) + 20 + 24;
        let cases: [(u32, u64); 2] = [
            // Its sequences follow, but it starts on the first's last offset.
            (102, 11),
            // Its offsets follow, but a sequence is skipped.
            (103, 13),
        ];
        for (first, base) in cases {
            let mut bytes = good.clone();
            bytes[second..second + 4].copy_from_slice(&first.to_le_bytes());
            bytes[second + 4..second + 8].copy_from_slice(&(first + 1).to_le_bytes());
            bytes[second + 8..second + 16].copy_from_slice(&base.to_le_bytes());
            bytes[second + 16..second + 24].copy_from_slice(&(base + 1).to_le_bytes());
            reseal(&mut bytes);
            assert_eq!(
                decode(&bytes, PARTITION, Offset::new(100)),
                Err(SnapshotError::Invalid("batch order")),
                "sequence {first} at offset {base}"
            );
        }
    }

    #[test]
    fn a_file_longer_than_the_limit_is_not_read() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            fs.create_dir(dir).await.expect("a directory");
            let bytes = encode(PARTITION, Offset::new(100), &sample());
            let len = bytes.len() as u64;
            write(&fs, dir, Offset::new(100), bytes)
                .await
                .expect("written");
            let at_limit = read_up_to(&fs, dir, PARTITION, Offset::new(100), len)
                .await
                .expect("read");
            assert_eq!(at_limit.map(|s| s.entries), Ok(sample()));
            let over = read_up_to(&fs, dir, PARTITION, Offset::new(100), len - 1)
                .await
                .expect("read");
            assert_eq!(over, Err(SnapshotError::Invalid("length")));
        });
    }

    #[test]
    fn removing_a_missing_snapshot_is_fine_but_other_failures_are_not() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            fs.create_dir(dir).await.expect("a directory");
            let bytes = encode(PARTITION, Offset::new(10), &[]);
            write(&fs, dir, Offset::new(10), bytes)
                .await
                .expect("written");
            discard(&fs, dir, Offset::new(20))
                .await
                .expect("nothing to remove");
            // A directory where the snapshot should be cannot be removed
            // as a file: that failure is reported.
            fs.create_dir(&dir.join(SNAPSHOT_DIR).join(file_name(Offset::new(30))))
                .await
                .expect("a directory");
            assert!(discard(&fs, dir, Offset::new(30)).await.is_err());
        });
    }

    fn entries() -> impl Strategy<Value = Vec<ProducerEntry>> {
        proptest::collection::btree_map(
            0..=ProducerId::MAX.get(),
            (0..=0x7fff_u16, 0..=Sequence::MAX.get(), 1..=5_u32),
            0..20,
        )
        .prop_map(|producers| {
            producers
                .into_iter()
                .map(|(id, (epoch, first, batches))| entry(id, epoch, first, batches, 0))
                .collect()
        })
    }

    proptest! {
        #[test]
        fn any_state_round_trips(entries in entries()) {
            let bytes = encode(PARTITION, Offset::new(1000), &entries);
            prop_assert_eq!(decode(&bytes, PARTITION, Offset::new(1000)).map(|s| s.entries), Ok(entries));
        }

        #[test]
        fn any_bytes_decode_or_are_refused_without_panicking(bytes in proptest::collection::vec(any::<u8>(), 0..300)) {
            let _ = decode(&bytes, PARTITION, Offset::new(1000));
        }
    }
}
