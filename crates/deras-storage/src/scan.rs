// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reading batches back from a segment file and checking them again.
//!
//! Every batch read is decoded in full: header and body checksums, partition,
//! limits. Consecutive batches must also follow each other: dense offsets and
//! an unbroken chain of links. A length is used only after the header that
//! holds it has passed its checksum.

use core::ops::ControlFlow;

use std::io;

use deras_io::File;
use deras_proto::batch::{
    Decoded, HEADER_LEN, HeaderInfo, Limits, Link, MAGIC, MIN_BATCH_LEN, decode, decode_header,
};
use deras_proto::{Offset, PartitionUid, Term};

use crate::error::{Corruption, Position, StorageError};
use crate::segment_cache::{SegmentCache, SegmentTag};

/// Bytes read at a time by a scan of a whole segment.
pub(crate) const SEQUENTIAL_CHUNK: usize = 64 * 1024;

static ZEROS: [u8; 4096] = [0; 4096];

/// Bytes read at a time by a scan from an index entry: the batches up to the
/// next entry, `interval` bytes, and most often the one batch that ends past it.
pub(crate) fn lookup_chunk(interval: u32) -> usize {
    (interval as usize)
        .saturating_add(4096)
        .min(SEQUENTIAL_CHUNK)
}

/// What a scan learned about one batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Meta {
    pub(crate) position: u32,
    pub(crate) len: u32,
    pub(crate) base_offset: Offset,
    pub(crate) last_offset: Offset,
    pub(crate) max_timestamp_ms: i64,
    pub(crate) link: Link,
    pub(crate) term: Term,
}

impl Meta {
    pub(crate) const fn end(&self) -> u32 {
        // Batches lie inside the segment, whose end fits in 32 bits.
        self.position + self.len
    }
}

/// What the first batch of a scan must be.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Expect {
    pub(crate) offset: Option<Offset>,
    pub(crate) link: Option<Link>,
}

/// Where a scan reads a segment's bytes from.
#[derive(Debug)]
pub(crate) enum Source<'a, F> {
    /// The segment's file, through the page cache.
    File(&'a F),
    /// The shard's segment cache, which reads `file` on a miss.
    Cached {
        file: &'a F,
        cache: &'a mut SegmentCache,
        tag: SegmentTag,
    },
}

impl<F: File> Source<'_, F> {
    /// Appends `len` bytes read at `pos`, all before `end`, to `buf`.
    async fn read_exact_at(
        &mut self,
        end: u32,
        buf: &mut Vec<u8>,
        pos: u64,
        len: usize,
    ) -> io::Result<()> {
        match self {
            Self::File(file) => crate::io::read_exact_at(*file, buf, pos, len).await,
            Self::Cached { file, cache, tag } => cache.read(*file, *tag, end, buf, pos, len).await,
        }
    }

    /// The same, but may stop early, after the first byte: where a cache
    /// that does not wait for the file ([`SegmentCache::only_memory`]) lacks
    /// the next block.
    async fn read_most_at(
        &mut self,
        end: u32,
        buf: &mut Vec<u8>,
        pos: u64,
        len: usize,
    ) -> io::Result<()> {
        let start = buf.len();
        match self.read_exact_at(end, buf, pos, len).await {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && buf.len() > start => Ok(()),
            read => read,
        }
    }
}

/// The source and the bounds a scan runs in.
#[derive(Debug)]
pub(crate) struct Bounds<'a, F> {
    pub(crate) source: Source<'a, F>,
    pub(crate) partition: PartitionUid,
    pub(crate) limits: Limits,
    /// Position just past the last batch that may be read.
    pub(crate) end: u32,
    /// Bytes to read at a time when the next batch is not buffered yet.
    pub(crate) chunk: usize,
}

/// How a scan ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Walked {
    /// The visitor stopped at this batch.
    Stopped(Meta),
    /// The scan reached `end`; this was the last batch, if there was one.
    Finished(Option<Meta>),
}

/// Checks a decoded batch against the one before it and describes it.
fn meta_of(
    view: &deras_proto::batch::BatchView<'_>,
    position: u64,
    used: usize,
    expect: Expect,
) -> Result<Meta, StorageError> {
    if let Some(expected) = expect.offset
        && view.base_offset() != expected
    {
        return Err(StorageError::corrupt(
            position,
            Corruption::OffsetGap {
                expected,
                found: view.base_offset(),
            },
        ));
    }
    if let Some(expected) = expect.link
        && view.prev_link() != expected
    {
        return Err(StorageError::corrupt(
            position,
            Corruption::ChainBroken {
                expected,
                found: view.prev_link(),
            },
        ));
    }
    let delta = view.last_offset_delta();
    let last_offset = u64::try_from(delta)
        .ok()
        .and_then(|delta| view.base_offset().get().checked_add(delta))
        .ok_or_else(|| {
            StorageError::corrupt(position, Corruption::NegativeOffsetDelta { delta })
        })?;
    Ok(Meta {
        position: u32::try_from(position)
            .unwrap_or_else(|_| unreachable!("scans stay below the 32-bit end of a segment")),
        len: u32::try_from(used)
            .unwrap_or_else(|_| unreachable!("a batch inside a segment is shorter than it")),
        base_offset: view.base_offset(),
        last_offset: Offset::new(last_offset),
        max_timestamp_ms: view.max_timestamp(),
        link: view.link(),
        term: view.term(),
    })
}

/// The batch after `meta` must start here and link to it.
fn after(meta: &Meta) -> Expect {
    Expect {
        offset: meta.last_offset.next(),
        link: Some(meta.link),
    }
}

/// The most steps a loop over the batches between `from` and `end` takes.
///
/// Every batch is at least [`MIN_BATCH_LEN`] bytes and costs at most three
/// steps (two reads and a decode), and one more step ends the loop. Loops are
/// bounded by this even on corrupt input; they end long before it.
pub(crate) const fn max_steps(from: u32, end: u32) -> u64 {
    3 * ((end - from) as u64 / MIN_BATCH_LEN as u64 + 1)
}

/// Scans batches from `from` towards `bounds.end`, calling `visit` on each,
/// until it breaks or the scan reaches the end.
pub(crate) async fn walk<F: File>(
    mut bounds: Bounds<'_, F>,
    from: u32,
    mut expect: Expect,
    scratch: &mut Vec<u8>,
    mut visit: impl FnMut(&Meta) -> ControlFlow<()>,
) -> Result<Walked, StorageError> {
    assert!(from <= bounds.end, "a scan starts inside the segment");
    let end = u64::from(bounds.end);
    scratch.clear();
    // File position of scratch[0], and how much of scratch is consumed.
    let mut base = u64::from(from);
    let mut cursor = 0;
    let mut last = None;
    let budget = max_steps(from, bounds.end);
    for _ in 0..budget {
        let position = base + cursor as u64;
        if position == end {
            return Ok(Walked::Finished(last));
        }
        match decode(&scratch[cursor..], bounds.partition, &bounds.limits) {
            Err(e) => return Err(StorageError::corrupt(position, e.into())),
            Ok(Decoded::Incomplete { needed }) => {
                let have = scratch.len() - cursor;
                let available = end - position;
                if needed as u64 > available {
                    return Err(StorageError::corrupt(
                        position,
                        Corruption::Truncated {
                            needed: needed as u64,
                            available,
                        },
                    ));
                }
                scratch.copy_within(cursor.., 0);
                scratch.truncate(have);
                base = position;
                cursor = 0;
                // available > have: the decoder needs more than is buffered,
                // and that much is left in the file.
                let rest = usize::try_from(available).unwrap_or(usize::MAX) - have;
                let want = (needed - have).max(bounds.chunk.min(rest));
                // A step that brings too little fails or brings more next time.
                bounds
                    .source
                    .read_most_at(bounds.end, scratch, base + have as u64, want)
                    .await
                    .map_err(StorageError::io("read segment"))?;
            }
            Ok(Decoded::Batch(view, used)) => {
                let meta = meta_of(&view, position, used, expect)?;
                cursor += used;
                expect = after(&meta);
                last = Some(meta);
                if visit(&meta).is_break() {
                    return Ok(Walked::Stopped(meta));
                }
            }
        }
    }
    unreachable!(
        "a scan of {} bytes ends within {budget} steps",
        end - u64::from(from)
    )
}

/// Finds the first valid batch that starts after `after` and before
/// `bounds.end`, holding offsets at or past `first`: where reading can go on
/// after a damaged batch at `after`.
///
/// Every position that holds the batch magic is tried, and a batch counts
/// only if it decodes in full, both checksums included, so a match inside
/// damaged bytes is not taken for a batch, and if `in_place` takes it.
/// Returns `None` if no batch follows the damage.
pub(crate) async fn resync<F: File>(
    mut bounds: Bounds<'_, F>,
    after: u32,
    first: Offset,
    in_place: impl Fn(&Meta) -> bool,
    scratch: &mut Vec<u8>,
) -> Result<Option<Meta>, StorageError> {
    let end = bounds.end;
    let mut from = after + 1;
    let overlap = MAGIC.len() - 1;
    // Each round moves `from` forward by at least one byte of the file.
    while u64::from(from) + MIN_BATCH_LEN as u64 <= u64::from(end) {
        let want = usize::try_from(end - from)
            .unwrap_or(usize::MAX)
            .min(SEQUENTIAL_CHUNK);
        scratch.clear();
        bounds
            .source
            .read_exact_at(end, scratch, u64::from(from), want)
            .await
            .map_err(StorageError::io("read segment"))?;
        let mut at = 0;
        while let Some(found) = memchr_magic(&scratch[at..]) {
            let position = from
                + u32::try_from(at + found)
                    .unwrap_or_else(|_| unreachable!("a chunk is shorter than a segment"));
            if let Some(meta) = batch_at(&mut bounds, position, first).await?
                && in_place(&meta)
            {
                return Ok(Some(meta));
            }
            at += found + 1;
        }
        let consumed = scratch.len().saturating_sub(overlap).max(1);
        from += u32::try_from(consumed)
            .unwrap_or_else(|_| unreachable!("a chunk is shorter than a segment"));
    }
    Ok(None)
}

/// What a chunk has in common with the next, so that one of them holds a
/// header whole: all of it but a byte.
const HEADER_OVERLAP: usize = HEADER_LEN - 1;

/// The batch with the highest offset past `first`, of those that start at
/// `from` or later and before `until`, whose header says that every batch before it was
/// durable when it was written, and where it was found.
///
/// The header is enough: it passes its checks only if it was written whole,
/// and what it says of the batches before it holds whatever became of its own
/// body. Offsets that `fits` refuses are none of the segment's.
pub(crate) async fn last_synced_before<F: File>(
    mut bounds: Bounds<'_, F>,
    mut from: u32,
    until: u32,
    first: Offset,
    fits: impl Fn(Offset) -> bool,
    scratch: &mut Vec<u8>,
) -> Result<Option<(u32, HeaderInfo)>, StorageError> {
    let mut last: Option<(u32, HeaderInfo)> = None;
    // Where a header that starts right before `until` ends.
    let end = u64::from(bounds.end).min(u64::from(until) + HEADER_OVERLAP as u64);
    // Each round moves `from` forward by at least one byte of the file.
    while u64::from(from) + HEADER_LEN as u64 <= end {
        let want = usize::try_from(end - u64::from(from))
            .unwrap_or(usize::MAX)
            .min(SEQUENTIAL_CHUNK);
        scratch.clear();
        bounds
            .source
            .read_exact_at(bounds.end, scratch, u64::from(from), want)
            .await
            .map_err(StorageError::io("read segment"))?;
        // Space that was never written is long, and quick to pass over.
        let unwritten = scratch.chunks(ZEROS.len()).all(|c| c == &ZEROS[..c.len()]);
        let mut at = if unwritten { scratch.len() } else { 0 };
        while let Some(found) = memchr_magic(&scratch[at..]) {
            let start = at + found;
            let position = from
                + u32::try_from(start)
                    .unwrap_or_else(|_| unreachable!("a chunk is shorter than a segment"));
            if let Some(header) = scratch[start..].first_chunk::<HEADER_LEN>()
                && let Ok(info) = decode_header(header, bounds.partition, &bounds.limits)
                && info.synced_before
                && info.base_offset > first
                && fits(info.base_offset)
                && last.is_none_or(|(_, best)| best.base_offset <= info.base_offset)
            {
                last = Some((position, info));
            }
            at = start + 1;
        }
        // A header the chunk cuts is read whole with the next.
        let consumed = scratch.len().saturating_sub(HEADER_OVERLAP).max(1);
        from += u32::try_from(consumed)
            .unwrap_or_else(|_| unreachable!("a chunk is shorter than a segment"));
    }
    Ok(last)
}

/// Where the batch magic first starts in `bytes`.
fn memchr_magic(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(MAGIC.len())
        .position(|window| window == MAGIC)
}

/// The batch at `position`, if one starts there that decodes in full and
/// holds offsets at or past `first`.
async fn batch_at<F: File>(
    bounds: &mut Bounds<'_, F>,
    position: u32,
    first: Offset,
) -> Result<Option<Meta>, StorageError> {
    let available = bounds.end - position;
    let mut bytes = Vec::new();
    let head = usize::try_from(available)
        .unwrap_or(usize::MAX)
        .min(MIN_BATCH_LEN.max(4096));
    bounds
        .source
        .read_exact_at(bounds.end, &mut bytes, u64::from(position), head)
        .await
        .map_err(StorageError::io("read segment"))?;
    loop {
        match decode(&bytes, bounds.partition, &bounds.limits) {
            Err(_) => return Ok(None),
            Ok(Decoded::Batch(view, used)) => {
                let meta = meta_of(&view, u64::from(position), used, Expect::default());
                return Ok(meta.ok().filter(|meta| meta.base_offset >= first));
            }
            Ok(Decoded::Incomplete { needed }) => {
                if needed as u64 > u64::from(available) || needed <= bytes.len() {
                    return Ok(None);
                }
                let have = bytes.len();
                bounds
                    .source
                    .read_exact_at(
                        bounds.end,
                        &mut bytes,
                        u64::from(position) + have as u64,
                        needed - have,
                    )
                    .await
                    .map_err(StorageError::io("read segment"))?;
            }
        }
    }
}

/// Batches a read returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReadBatches {
    /// Whole batches appended to the buffer.
    pub count: usize,
    /// Bytes appended to the buffer.
    pub bytes: usize,
    /// Position of the batch after the last one returned.
    pub next: Position,
    /// Offset of the last record of the last batch returned, if any was.
    pub last_offset: Option<Offset>,
}

/// Appends whole batches starting at `from` to `out`: as many as fit in
/// `max_bytes`, and always the first, whatever its size.
///
/// A batch after the first that fails a check ends the read: the batches
/// before it are returned, with where it starts and how it failed, so the
/// caller can record the damage. A first batch that fails is an error.
pub(crate) async fn read<F: File>(
    mut bounds: Bounds<'_, F>,
    from: u32,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<(ReadBatches, Option<(Position, Corruption)>), StorageError> {
    let start = out.len();
    let available = usize::try_from(bounds.end - from).unwrap_or(usize::MAX);
    let first = bounds
        .source
        .read_most_at(bounds.end, out, u64::from(from), max_bytes.min(available))
        .await;
    first.map_err(StorageError::io("read segment"))?;
    let mut cursor = start;
    let mut count = 0;
    let mut last_offset = None;
    let mut expect = Expect::default();
    let mut stopped = None;
    // Each step takes a batch or ends the read; one more reads the rest of
    // an oversized first batch.
    let budget = max_steps(from, bounds.end);
    for _ in 0..budget {
        let position = u64::from(from) + (cursor - start) as u64;
        let decoded = decode(&out[cursor..], bounds.partition, &bounds.limits)
            .map_err(|e| StorageError::corrupt(position, e.into()))
            .and_then(|decoded| match decoded {
                Decoded::Batch(view, used) => {
                    meta_of(&view, position, used, expect).map(|meta| Ok((meta, used)))
                }
                Decoded::Incomplete { needed } => Ok(Err(needed)),
            });
        match decoded {
            // The batches before a damaged one are served; the damaged one
            // is reported when a read starts at it.
            Err(StorageError::Corrupt {
                position,
                corruption,
            }) if count > 0 => {
                stopped = Some((position, corruption));
                break;
            }
            Err(e) => {
                out.truncate(start);
                return Err(e);
            }
            Ok(Ok((meta, used))) => {
                expect = after(&meta);
                cursor += used;
                count += 1;
                last_offset = Some(meta.last_offset);
            }
            Ok(Err(needed)) => {
                let have = out.len() - cursor;
                // No batch runs past the end: one that claims to is damage,
                // which ends the read after the first batch and fails it at
                // the first, however much of it was read.
                let left = u64::from(bounds.end) - position;
                if left > 0 && needed as u64 > left {
                    let truncated = Corruption::Truncated {
                        needed: needed as u64,
                        available: left,
                    };
                    if count == 0 {
                        out.truncate(start);
                        return Err(StorageError::corrupt(position, truncated));
                    }
                    let at = Position::new(u32::try_from(position).unwrap_or(u32::MAX));
                    stopped = Some((at, truncated));
                    break;
                }
                if count > 0 || have == available {
                    break;
                }
                // The first batch is larger than max_bytes: read all of it.
                let more = bounds
                    .source
                    .read_exact_at(bounds.end, out, position + have as u64, needed - have)
                    .await;
                if let Err(e) = more {
                    out.truncate(start);
                    return Err(StorageError::io("read segment")(e));
                }
            }
        }
    }
    out.truncate(cursor);
    let bytes = cursor - start;
    let read = ReadBatches {
        count,
        bytes,
        next: Position::new(
            from + u32::try_from(bytes)
                .unwrap_or_else(|_| unreachable!("a read stays inside the segment")),
        ),
        last_offset,
    };
    Ok((read, stopped))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use deras_io::mem::{MemFile, MemFs, block_on};
    use deras_io::{Fs, OpenMode};
    use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Record};

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(0x5c);

    /// A batch of one record of `value_len` bytes at `offset`.
    fn batch(offset: u64, value_len: usize) -> Vec<u8> {
        let value = vec![0x5a; value_len];
        let records = [Record {
            attributes: 0,
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(&value),
            headers: &[],
        }];
        let info = BatchInfo {
            base_offset: Offset::new(offset),
            term: Term::new(1),
            prev_link: Link::new(0),
            partition_uid: PARTITION,
            attributes: Attributes::default(),
            last_offset_delta: 0,
            base_timestamp: 0,
            max_timestamp: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
        };
        let mut out = Vec::new();
        BatchEncoder::new()
            .encode(&info, &records, &mut out)
            .unwrap();
        out
    }

    /// A file of zeros, `len` bytes long, holding `batch` at `at`.
    fn file_with(fs: &MemFs, len: usize, at: usize, batch: &[u8]) -> MemFile {
        let mut bytes = vec![0; len];
        let end = (at + batch.len()).min(len);
        bytes[at..end].copy_from_slice(&batch[..end - at]);
        block_on(async {
            let file = fs.open(Path::new("log"), OpenMode::Create).await.unwrap();
            file.write_at(bytes, 0).await.0.unwrap();
            file
        })
    }

    /// Where `resync` goes on after damage at `after`, and the reads it made.
    fn resync_after(fs: &MemFs, file: &MemFile, after: u32, end: u32) -> (Option<u32>, u64) {
        let bounds = Bounds {
            source: Source::File(file),
            partition: PARTITION,
            limits: Limits::DEFAULT,
            end,
            chunk: SEQUENTIAL_CHUNK,
        };
        let reads = fs.stats().reads;
        let mut scratch = Vec::new();
        let found = block_on(resync(bounds, after, Offset::ZERO, |_| true, &mut scratch)).unwrap();
        (found.map(|meta| meta.position), fs.stats().reads - reads)
    }

    #[test]
    fn resync_scans_chunk_after_chunk_to_a_far_batch() {
        let fs = MemFs::new();
        let batch = batch(7, 10);
        let at = 3 * SEQUENTIAL_CHUNK + 100;
        let len = at + batch.len();
        let file = file_with(&fs, len, at, &batch);
        let end = u32::try_from(len).unwrap();
        let (found, reads) = resync_after(&fs, &file, 0, end);
        assert_eq!(found, Some(u32::try_from(at).unwrap()));
        // Four chunks, then the batch.
        assert_eq!(reads, 5);
    }

    #[test]
    fn resync_rereads_only_what_a_magic_split_across_chunks_needs() {
        let fs = MemFs::new();
        // No batch at all, and an end one byte short of letting a batch
        // start after the first chunk's last whole-magic position.
        let after = 0;
        let chunk = u32::try_from(SEQUENTIAL_CHUNK).unwrap();
        let overlap = u32::try_from(MAGIC.len() - 1).unwrap();
        let end = after + 1 + chunk - overlap - 1 + u32::try_from(MIN_BATCH_LEN).unwrap();
        let file = file_with(&fs, usize::try_from(end).unwrap(), 0, &[]);
        let (found, reads) = resync_after(&fs, &file, after, end);
        assert_eq!((found, reads), (None, 1));
    }

    /// Only a header after the first offset is proof of what came before it,
    /// and only in the space searched.
    #[test]
    fn the_last_synced_header_is_past_the_first_offset_and_before_the_end() {
        let fs = MemFs::new();
        let mut batch = batch(7, 10);
        let header = batch.first_chunk_mut().unwrap();
        deras_proto::batch::set_synced_before(header, true);
        deras_proto::batch::set_position(header, Offset::new(7), Term::new(1), Link::new(3));
        // Its body is gone, and the header lies across two chunks.
        batch.truncate(HEADER_LEN);
        let at = 3 * SEQUENTIAL_CHUNK - 20;
        let len = 4 * SEQUENTIAL_CHUNK;
        let file = file_with(&fs, len, at, &batch);
        let find = |from: u32, until: u32, first: u64, fits: bool| {
            let bounds = Bounds {
                source: Source::File(&file),
                partition: PARTITION,
                limits: Limits::DEFAULT,
                end: u32::try_from(len).unwrap(),
                chunk: SEQUENTIAL_CHUNK,
            };
            let first = Offset::new(first);
            let mut scratch = Vec::new();
            let search = last_synced_before(bounds, from, until, first, |_| fits, &mut scratch);
            let found = block_on(search).unwrap();
            found.map(|(position, info)| (position, info.base_offset.get(), info.prev_link.get()))
        };
        let at = u32::try_from(at).unwrap();
        for from in [0, 1, at] {
            assert_eq!(find(from, at + 1, 6, true), Some((at, 7, 3)), "{from}");
        }
        assert_eq!(find(0, at + 1, 7, true), None, "nothing lies before it");
        assert_eq!(find(0, at + 1, 6, false), None);
        assert_eq!(find(0, at, 6, true), None);
        assert_eq!(find(at + 1, u32::MAX, 6, true), None);
    }

    #[test]
    fn resync_reads_only_up_to_the_end() {
        let fs = MemFs::new();
        let batch = batch(7, 10);
        // Damage far into the file, a batch just after it, and the file
        // ending where the batch does.
        let at = 40_100;
        let len = at + batch.len();
        let file = file_with(&fs, len, at, &batch);
        let end = u32::try_from(len).unwrap();
        let (found, reads) = resync_after(&fs, &file, 40_000, end);
        assert_eq!(found, Some(u32::try_from(at).unwrap()));
        assert_eq!(reads, 2, "one chunk, then the batch");
    }

    #[test]
    fn a_batch_longer_than_its_first_read_is_read_in_two() {
        let fs = MemFs::new();
        let batch = batch(7, 10_000);
        let at = 100;
        let len = at + batch.len();
        let file = file_with(&fs, len, at, &batch);
        // The batch ends just at the end, and at the end of the file.
        let end = u32::try_from(len).unwrap();
        let (found, reads) = resync_after(&fs, &file, 0, end);
        assert_eq!(found, Some(100));
        assert_eq!(reads, 3, "one chunk, then the batch's head and its rest");
    }

    #[test]
    fn a_first_batch_that_runs_past_the_end_is_an_error() {
        let fs = MemFs::new();
        let batch = batch(7, 10_000);
        let at = 100;
        let file = file_with(&fs, at + batch.len(), at, &batch);
        let end = u32::try_from(at + 6000).unwrap();
        // Whether or not the first read reaches the end.
        for max_bytes in [1, 6000, 1 << 20] {
            let bounds = Bounds {
                source: Source::File(&file),
                partition: PARTITION,
                limits: Limits::DEFAULT,
                end,
                chunk: SEQUENTIAL_CHUNK,
            };
            let mut out = vec![1, 2];
            let result = block_on(read(bounds, 100, max_bytes, &mut out));
            assert!(
                matches!(
                    result,
                    Err(StorageError::Corrupt {
                        position,
                        corruption: Corruption::Truncated { available: 6000, .. },
                    }) if position.get() == 100
                ),
                "max_bytes {max_bytes}: {result:?}"
            );
            assert_eq!(out, [1, 2], "a failed read adds nothing");
        }
    }

    #[test]
    fn a_batch_the_end_cuts_is_not_taken() {
        let fs = MemFs::new();
        let batch = batch(7, 10_000);
        let at = 100;
        let file = file_with(&fs, at + batch.len(), at, &batch);
        // The file holds the whole batch, but it runs past the end.
        let end = u32::try_from(at + 6000).unwrap();
        assert_eq!(resync_after(&fs, &file, 0, end).0, None);
    }

    #[test]
    fn loops_get_three_steps_per_smallest_batch_and_one_to_end() {
        let min = u32::try_from(MIN_BATCH_LEN).unwrap();
        assert_eq!(max_steps(4096, 4096), 3);
        assert_eq!(max_steps(4096, 4096 + min - 1), 3);
        assert_eq!(max_steps(4096, 4096 + min), 6);
        assert_eq!(max_steps(5000, 5000 + 10 * min + min - 1), 33);
        assert_eq!(
            max_steps(0, u32::MAX),
            3 * (u64::from(u32::MAX) / u64::from(min) + 1)
        );
    }

    #[test]
    fn chunks_cover_an_interval_and_a_batch_up_to_a_limit() {
        assert_eq!(SEQUENTIAL_CHUNK, 65_536);
        assert_eq!(lookup_chunk(1), 4097);
        assert_eq!(lookup_chunk(4096), 8192);
        assert_eq!(lookup_chunk(61_440), 65_536);
        assert_eq!(lookup_chunk(u32::MAX), 65_536);
    }
}
