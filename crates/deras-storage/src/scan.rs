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
use deras_proto::batch::{Decoded, Limits, Link, MIN_BATCH_LEN, decode};
use deras_proto::{Offset, PartitionUid, Term};

use crate::error::{Corruption, Position, StorageError};
use crate::segment_cache::{SegmentCache, SegmentTag};

/// Bytes read at a time by a scan of a whole segment.
pub(crate) const SEQUENTIAL_CHUNK: usize = 64 * 1024;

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
                bounds
                    .source
                    .read_exact_at(bounds.end, scratch, base + have as u64, want)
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
pub(crate) async fn read<F: File>(
    mut bounds: Bounds<'_, F>,
    from: u32,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<ReadBatches, StorageError> {
    let start = out.len();
    let available = usize::try_from(bounds.end - from).unwrap_or(usize::MAX);
    let first = bounds
        .source
        .read_exact_at(bounds.end, out, u64::from(from), max_bytes.min(available))
        .await;
    first.map_err(StorageError::io("read segment"))?;
    let mut cursor = start;
    let mut count = 0;
    let mut last_offset = None;
    let mut expect = Expect::default();
    // Each step takes a batch or ends the read; one more reads the rest of
    // an oversized first batch.
    let budget = max_steps(from, bounds.end);
    for _ in 0..budget {
        let position = u64::from(from) + (cursor - start) as u64;
        match decode(&out[cursor..], bounds.partition, &bounds.limits) {
            Err(e) => {
                out.truncate(start);
                return Err(StorageError::corrupt(position, e.into()));
            }
            Ok(Decoded::Batch(view, used)) => {
                let meta =
                    meta_of(&view, position, used, expect).inspect_err(|_| out.truncate(start))?;
                expect = after(&meta);
                cursor += used;
                count += 1;
                last_offset = Some(meta.last_offset);
            }
            Ok(Decoded::Incomplete { needed }) => {
                let have = out.len() - cursor;
                if count > 0 || have == available {
                    break;
                }
                // The first batch is larger than max_bytes: read all of it.
                if needed > available {
                    out.truncate(start);
                    return Err(StorageError::corrupt(
                        position,
                        Corruption::Truncated {
                            needed: needed as u64,
                            available: available as u64,
                        },
                    ));
                }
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
    Ok(ReadBatches {
        count,
        bytes,
        next: Position::new(
            from + u32::try_from(bytes)
                .unwrap_or_else(|_| unreachable!("a read stays inside the segment")),
        ),
        last_offset,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
