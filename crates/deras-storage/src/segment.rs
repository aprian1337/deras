// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Segments on files: the active segment that takes appends, and sealed
//! segments opened from disk.
//!
//! The pure parts (header, indexes, write buffer, append checks) do no I/O;
//! this module drives them through the [`deras_io`] file traits, so the same
//! code runs on the in-memory files of the simulator and on the real driver.

use core::ops::ControlFlow;
use std::path::Path;
use std::sync::Arc;

use deras_io::{File, Fs, OpenMode, is_no_space};
use deras_proto::batch::{HEADER_LEN, Link, MIN_BATCH_LEN};
use deras_proto::{Offset, PartitionUid};

use crate::config::SegmentConfig;
use crate::error::{Corruption, Position, StorageError};
use crate::header::{FileKind, SEGMENT_HEADER_LEN, SegmentHeader, file_name};
use crate::index::{
    DATA_START, IndexBuilder, IndexKind, IndexMark, IndexOwner, SparseIndex, TRAILER_LEN,
    check_file, decode_offsets, decode_times, encode_offsets, encode_times, trailer,
};
use crate::io::{read_exact_at, write_all_at};
use crate::scan::{self, Bounds, Expect, Meta, ReadBatches, Source, Walked};
use crate::seal::{SEAL_LEN, SealError, SealTrailer};
use crate::segment_cache::{SegmentCache, SegmentTag};
use crate::space::{DiskFull, FullCause};
use crate::stage::{Stage, Write};
use crate::state::{ActiveState, Appended, Tail};

/// Pending index bytes written to an active index file at once. Active index
/// files are rebuilt after a crash, so they are written lazily and unsynced.
const INDEX_WRITE_BYTES: usize = 4096;

/// Where a batch lies in a segment file, as a lookup found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct BatchLocation {
    /// Where the batch starts.
    pub position: Position,
    /// Its length in bytes.
    pub len: u32,
    /// Offset of its first record.
    pub base_offset: Offset,
    /// Offset of its last record.
    pub last_offset: Offset,
    /// Largest timestamp of its records, in milliseconds since the epoch.
    pub max_timestamp_ms: i64,
}

impl From<Meta> for BatchLocation {
    fn from(meta: Meta) -> Self {
        Self {
            position: Position::new(meta.position),
            len: meta.len,
            base_offset: meta.base_offset,
            last_offset: meta.last_offset,
            max_timestamp_ms: meta.max_timestamp_ms,
        }
    }
}

/// What recovering an active segment found at the end of its log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovered {
    /// End of the last valid batch: where the log now ends.
    pub end: Position,
    /// Bytes cut from the log after `end`: never-written preallocated space,
    /// or batches whose write a crash interrupted.
    pub cut_bytes: u64,
    /// Why the log after `end` could not be read as a batch, when it held
    /// bytes other than zeros there: a write the crash tore. `None` when the
    /// log ended cleanly at `end`, ran into unwritten space, or ended with a
    /// seal trailer.
    pub torn: Option<Corruption>,
    /// Whether the log ended with a seal trailer that agrees with its
    /// batches: the process stopped after sealing the segment and before
    /// the next one was created. The trailer is cut with the rest, and the
    /// segment is active again with every batch it held.
    pub sealed: bool,
}

/// What lookups and reads need, shared by active and sealed segments.
#[derive(Debug)]
struct Reader<F> {
    log: F,
    /// The log opened for direct reads, which reads through the segment
    /// cache use when the partition has opened it.
    direct: Option<F>,
    /// The segment's tag in the segment cache that read it last.
    tag: Option<SegmentTag>,
    header: SegmentHeader,
    config: SegmentConfig,
    scratch: Vec<u8>,
}

impl<F: File> Reader<F> {
    const fn new(log: F, header: SegmentHeader, config: SegmentConfig, scratch: Vec<u8>) -> Self {
        Self {
            log,
            direct: None,
            tag: None,
            header,
            config,
            scratch,
        }
    }

    /// Bounds of a scan from an index entry, through the file.
    fn bounds(&self, end: u32) -> Bounds<'_, F> {
        self.bounds_in(end, None)
    }

    /// Bounds of a scan from an index entry, through `cache` if given; the
    /// segment must have its tag in that cache ([`Self::tag_in`]).
    fn bounds_in<'a>(&'a self, end: u32, cache: Option<&'a mut SegmentCache>) -> Bounds<'a, F> {
        let source = match (cache, self.tag) {
            (None, _) => Source::File(&self.log),
            (Some(cache), Some(tag)) => Source::Cached {
                file: self.direct.as_ref().unwrap_or(&self.log),
                cache,
                tag,
            },
            (Some(_), None) => unreachable!("a segment is tagged before a cached read"),
        };
        Bounds {
            source,
            partition: self.header.partition_uid,
            limits: self.config.limits,
            end,
            chunk: scan::lookup_chunk(self.config.index_interval_bytes),
        }
    }

    /// Gives the segment its tag in `cache`, for reads through it.
    fn tag_in(&mut self, cache: &mut SegmentCache) {
        self.tag = Some(cache.tag(self.tag));
    }

    fn rel(&self, offset: Offset) -> Option<u32> {
        offset
            .get()
            .checked_sub(self.header.base_offset.get())
            .and_then(|rel| u32::try_from(rel).ok())
    }

    /// The batch holding `offset` among the batches before `visible`.
    async fn find_offset(
        &mut self,
        index: &SparseIndex,
        visible: Tail,
        offset: Offset,
        mut cache: Option<&mut SegmentCache>,
    ) -> Result<Option<BatchLocation>, StorageError> {
        if let Some(cache) = cache.as_deref_mut() {
            self.tag_in(cache);
        }
        if offset >= visible.next_offset {
            return Ok(None);
        }
        let Some(rel) = self.rel(offset) else {
            return Ok(None);
        };
        // An offset below the next one means at least one visible batch,
        // and so at least one visible index entry.
        let entry = index.floor(rel, visible.end).ok_or_else(|| {
            StorageError::corrupt(u64::from(DATA_START), Corruption::OffsetMissing { offset })
        })?;
        let start = Expect {
            offset: Some(self.at(entry.rel)),
            link: None,
        };
        let mut scratch = core::mem::take(&mut self.scratch);
        let walked = scan::walk(
            self.bounds_in(visible.end, cache),
            entry.position,
            start,
            &mut scratch,
            |meta| {
                if meta.last_offset >= offset {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            },
        )
        .await;
        self.scratch = scratch;
        match walked? {
            Walked::Stopped(meta) => {
                assert!(
                    meta.base_offset <= offset && offset <= meta.last_offset,
                    "the batch found holds the offset"
                );
                Ok(Some(meta.into()))
            }
            Walked::Finished(_) => Err(StorageError::corrupt(
                u64::from(visible.end),
                Corruption::OffsetMissing { offset },
            )),
        }
    }

    /// The first batch before `visible.end` whose largest timestamp is at
    /// or after `timestamp_ms`.
    async fn find_time(
        &mut self,
        index: &SparseIndex,
        visible: Tail,
        timestamp_ms: i64,
    ) -> Result<Option<BatchLocation>, StorageError> {
        let Some(span) = index.time_span(timestamp_ms, visible.end) else {
            return Ok(None);
        };
        let start = Expect {
            offset: Some(self.at(span.from.rel)),
            link: None,
        };
        let through = span.through.map(|rel| self.at(rel));
        let mut scratch = core::mem::take(&mut self.scratch);
        let walked = scan::walk(
            self.bounds(visible.end),
            span.from.position,
            start,
            &mut scratch,
            |meta| {
                let past = through.is_some_and(|through| meta.base_offset >= through);
                if meta.max_timestamp_ms >= timestamp_ms || past {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            },
        )
        .await;
        self.scratch = scratch;
        match (walked?, through) {
            (Walked::Stopped(meta), _) if meta.max_timestamp_ms >= timestamp_ms => {
                Ok(Some(meta.into()))
            }
            // The time index promised a batch by `through`, and the log has none.
            (Walked::Stopped(meta), Some(through)) => Err(StorageError::corrupt(
                u64::from(meta.position),
                Corruption::OffsetMissing { offset: through },
            )),
            (Walked::Finished(_), Some(through)) => Err(StorageError::corrupt(
                u64::from(visible.end),
                Corruption::OffsetMissing { offset: through },
            )),
            (Walked::Stopped(_) | Walked::Finished(_), None) => Ok(None),
        }
    }

    /// Reads through `cache` need the segment tagged in it
    /// ([`Self::tag_in`]).
    async fn read(
        &self,
        visible_end: u32,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
        mut cache: Option<&mut SegmentCache>,
    ) -> Result<ReadBatches, StorageError> {
        if from.get() < DATA_START || from.get() > visible_end {
            return Err(StorageError::OutOfRange {
                position: from,
                end: Position::new(visible_end),
            });
        }
        if from.get() == visible_end {
            return Ok(ReadBatches {
                count: 0,
                bytes: 0,
                next: from,
                last_offset: None,
            });
        }
        let bounds = self.bounds_in(visible_end, cache.as_deref_mut());
        let read = scan::read(bounds, from.get(), max_bytes, out).await?;
        // The consumer is given the whole batches read, not all the bytes
        // read to find where they end.
        if let (Some(cache), Some(tag)) = (cache, self.tag) {
            cache.given(tag, from.get(), read.bytes);
        }
        Ok(read)
    }

    /// Reads every batch from the start of the log up to `end`, checking each
    /// and its chain, until the first byte that is not the next valid batch.
    /// Returns the tail after the last valid batch, the indexes of the
    /// batches before it, and why reading stopped short of `end`, if it did.
    async fn scan_all(
        &mut self,
        end: u32,
    ) -> Result<(Tail, IndexBuilder, Option<Corruption>), StorageError> {
        let header = self.header;
        let base = header.base_offset.get();
        let start = Expect {
            offset: Some(header.base_offset),
            link: Some(header.prev_link),
        };
        let mut builder = IndexBuilder::new(self.config.index_interval_bytes);
        let mut last: Option<Meta> = None;
        let mut beyond = None;
        let mut scratch = core::mem::take(&mut self.scratch);
        let bounds = Bounds {
            chunk: scan::SEQUENTIAL_CHUNK,
            ..self.bounds(end)
        };
        let walked = scan::walk(bounds, DATA_START, start, &mut scratch, |meta| {
            // Appends keep every relative offset in 32 bits and never pass the
            // largest offset; a batch that does was not written by them.
            let rel = u32::try_from(meta.last_offset.get() - base)
                .ok()
                .zip(u32::try_from(meta.last_offset.get() - meta.base_offset.get()).ok());
            match rel {
                Some((rel_last, delta)) if meta.last_offset.next().is_some() => {
                    builder.observe(rel_last - delta, meta.position, meta.max_timestamp_ms);
                    last = Some(*meta);
                    ControlFlow::Continue(())
                }
                Some(_) | None => {
                    beyond = Some(Corruption::OffsetRange {
                        offset: meta.last_offset,
                    });
                    ControlFlow::Break(())
                }
            }
        })
        .await;
        self.scratch = scratch;
        let (stopped, at) = match walked {
            Ok(Walked::Finished(_)) => (None, end),
            Ok(Walked::Stopped(meta)) => (beyond, meta.position),
            Err(StorageError::Corrupt {
                corruption,
                position,
            }) => (Some(corruption), position.get()),
            Err(e) => return Err(e),
        };
        let tail = match last {
            None => Tail {
                next_offset: header.base_offset,
                last_link: header.prev_link,
                last_term: None,
                end: DATA_START,
            },
            Some(meta) => Tail {
                next_offset: meta
                    .last_offset
                    .next()
                    .unwrap_or_else(|| unreachable!("batches past the last offset are refused")),
                last_link: meta.link,
                last_term: Some(meta.term),
                end: meta.end(),
            },
        };
        assert_eq!(
            tail.end, at,
            "the scan stopped right after the last valid batch"
        );
        Ok((tail, builder, stopped))
    }

    /// Whether the log holds, at `tail.end` and short of `len`, a seal
    /// trailer that agrees with the batches before it.
    async fn sealed_at(&mut self, tail: Tail, len: u64) -> Result<bool, StorageError> {
        if u64::from(tail.end) + SEAL_LEN as u64 > len {
            return Ok(false);
        }
        self.scratch.clear();
        read_exact_at(&self.log, &mut self.scratch, u64::from(tail.end), SEAL_LEN)
            .await
            .map_err(StorageError::io("read log"))?;
        let block: &[u8; SEAL_LEN] = self
            .scratch
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exactly one trailer was read"));
        let header = self.header;
        Ok(SealTrailer::decode(
            block,
            header.partition_uid,
            header.base_offset,
            Position::new(tail.end),
        )
        .is_ok_and(|seal| seal.next_offset == tail.next_offset && seal.last_link == tail.last_link))
    }

    /// Whether the log holds only zeros in the first batch header's worth of
    /// bytes at `pos`, short of `len`.
    async fn zeros_at(&mut self, pos: u32, len: u64) -> Result<bool, StorageError> {
        let want = usize::try_from(len - u64::from(pos))
            .unwrap_or(usize::MAX)
            .min(HEADER_LEN);
        self.scratch.clear();
        read_exact_at(&self.log, &mut self.scratch, u64::from(pos), want)
            .await
            .map_err(StorageError::io("read log"))?;
        Ok(self.scratch.iter().all(|&byte| byte == 0))
    }

    fn at(&self, rel: u32) -> Offset {
        Offset::new(self.header.base_offset.get() + u64::from(rel))
    }
}

async fn open_file<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
    kind: FileKind,
    mode: OpenMode,
) -> Result<S::File, StorageError> {
    let op = match (kind, mode) {
        (FileKind::Log, OpenMode::CreateNew) => "create log",
        (FileKind::Log, _) => "open log",
        (FileKind::OffsetIndex, _) => "open offset index",
        (FileKind::TimeIndex, _) => "open time index",
    };
    fs.open(&dir.join(file_name(base, kind)), mode)
        .await
        .map_err(StorageError::io(op))
}

/// Opens an index file of an active segment and empties it: active indexes
/// are rebuilt from the log, so nothing in them is kept.
async fn open_index<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
    kind: FileKind,
) -> Result<S::File, StorageError> {
    let file = open_file(fs, dir, base, kind, OpenMode::Create).await?;
    file.set_len(0)
        .await
        .map_err(StorageError::io("truncate index"))?;
    Ok(file)
}

/// The longest a log file can be: batches up to `max_segment_bytes`, a seal
/// trailer, and a stage write that ends on a block boundary.
fn max_log_len(config: SegmentConfig) -> u64 {
    (u64::from(config.max_segment_bytes) + SEAL_LEN as u64)
        .next_multiple_of(u64::from(config.block_bytes))
}

/// Reads and checks the header of a log file `len` bytes long.
async fn read_header<F: File>(
    log: &F,
    len: u64,
    partition: PartitionUid,
    base_offset: Offset,
    config: SegmentConfig,
) -> Result<SegmentHeader, StorageError> {
    if len < u64::from(DATA_START) || len > max_log_len(config) {
        return Err(StorageError::corrupt(0, Corruption::FileSize { len }));
    }
    let mut scratch = Vec::with_capacity(SEGMENT_HEADER_LEN);
    read_exact_at(log, &mut scratch, 0, SEGMENT_HEADER_LEN)
        .await
        .map_err(StorageError::io("read segment header"))?;
    let block: &[u8; SEGMENT_HEADER_LEN] = scratch
        .as_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!("exactly one header was read"));
    SegmentHeader::decode(block, partition, base_offset)
        .map_err(|e| StorageError::corrupt(0, e.into()))
}

/// Whether the newest segment of a partition was being created when the
/// process stopped: its header was never made durable, and nothing after the
/// header was written. Such a segment holds no batch and can be created again.
///
/// # Errors
///
/// [`StorageError::Io`] if the log cannot be opened or read.
pub(crate) async fn is_unborn<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
    config: SegmentConfig,
) -> Result<bool, StorageError> {
    let log = open_file(fs, dir, base, FileKind::Log, OpenMode::Existing).await?;
    let len = log
        .size()
        .await
        .map_err(StorageError::io("read log size"))?;
    let max_len = max_log_len(config);
    if len > max_len {
        return Ok(false);
    }
    let mut buf = Vec::with_capacity(scan::SEQUENTIAL_CHUNK);
    // One step per chunk of a file no larger than a segment.
    for start in (u64::from(DATA_START)..len).step_by(scan::SEQUENTIAL_CHUNK) {
        let want = usize::try_from(len - start)
            .unwrap_or(usize::MAX)
            .min(scan::SEQUENTIAL_CHUNK);
        buf.clear();
        read_exact_at(&log, &mut buf, start, want)
            .await
            .map_err(StorageError::io("read log"))?;
        if buf.iter().any(|&byte| byte != 0) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Removes the three files of the segment starting at `base`, those that exist.
pub(crate) async fn remove_files<S: Fs>(
    fs: &S,
    dir: &Path,
    base: Offset,
) -> Result<(), StorageError> {
    for kind in [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex] {
        match fs.remove(&dir.join(file_name(base, kind))).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(StorageError::io("remove segment file")(e)),
        }
    }
    Ok(())
}

/// The segment that takes appends.
///
/// Appended batches are staged in an aligned buffer and written in whole
/// blocks. [`flush`](Self::flush) writes them and makes them visible to
/// lookups and reads; [`sync`](Self::sync) also makes them durable. Readers
/// never see part of a batch.
///
/// A write the file system refuses for lack of space
/// ([`deras_io::is_no_space`]) discards every batch appended since the last
/// flush: the log is cut back to the visible batches and synced, so none of
/// the discarded batches can come back after a crash, and the segment stays
/// usable with [`StorageError::DiskFull`] as the answer. Any other failed or
/// cancelled write or sync poisons the segment: what is on disk is then
/// unknown, and every later operation fails with [`StorageError::Poisoned`]
/// until the partition recovers it from disk.
#[derive(Debug)]
pub struct ActiveSegment<F> {
    reader: Reader<F>,
    idx: F,
    tix: F,
    /// The partition's directory, to name the disk when it is full.
    dir: Arc<Path>,
    state: ActiveState,
    /// The batches lookups and reads see: those written by the last flush.
    visible: Tail,
    /// Where the index stood at the last flush.
    visible_index: IndexMark,
    /// End of the batches made durable by the last sync.
    durable_end: u32,
    stage: Stage,
    /// Size the log file has been extended to.
    allocated: u64,
    idx_written: usize,
    tix_written: usize,
    poisoned: bool,
}

impl<F: File> ActiveSegment<F> {
    /// Creates the files of a new segment in `dir` and writes its header.
    ///
    /// The log is preallocated and its header synced, and so is `dir`, so the
    /// new files survive a crash; the index files start empty. `dir` must
    /// exist.
    ///
    /// # Errors
    ///
    /// [`StorageError::Config`] for unusable settings, and
    /// [`StorageError::Io`] if a file exists already or cannot be written.
    pub async fn create<S>(
        fs: &S,
        dir: &Path,
        header: SegmentHeader,
        config: SegmentConfig,
    ) -> Result<Self, StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let base = header.base_offset;
        let log = open_file(fs, dir, base, FileKind::Log, OpenMode::CreateNew).await?;
        let idx = open_file(fs, dir, base, FileKind::OffsetIndex, OpenMode::CreateNew).await?;
        let tix = open_file(fs, dir, base, FileKind::TimeIndex, OpenMode::CreateNew).await?;
        let block = config.block_bytes as usize;
        let (result, _) = write_all_at(&log, header.encode().to_vec(), 0, block).await;
        result.map_err(StorageError::io("write segment header"))?;
        // Never past the largest end, or the segment could not be opened again.
        let cap =
            u64::from(config.max_segment_bytes).next_multiple_of(u64::from(config.block_bytes));
        let allocated = u64::from(config.preallocate_bytes)
            .min(cap)
            .max(SEGMENT_HEADER_LEN as u64);
        log.set_len(allocated)
            .await
            .map_err(StorageError::io("preallocate log"))?;
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        // A new file survives a crash only once its directory is synced too
        // (ADR 0006); without it, a crash after a roll could drop the
        // segment and every batch acknowledged in it.
        fs.sync_dir(dir)
            .await
            .map_err(StorageError::io("sync partition directory"))?;
        let state = ActiveState::new(header, config);
        let visible = state.tail();
        Ok(Self {
            reader: Reader::new(log, header, config, Vec::new()),
            idx,
            tix,
            dir: Arc::from(dir),
            visible_index: state.index_mark(),
            state,
            visible,
            durable_end: DATA_START,
            stage: Stage::new(
                config.write_buffer_bytes as usize,
                block,
                u64::from(DATA_START),
            ),
            allocated,
            idx_written: 0,
            tix_written: 0,
            poisoned: false,
        })
    }

    /// Opens the newest segment of a partition after a stop or a crash, and
    /// makes it the active segment again.
    ///
    /// The header is checked, and so is `prev_link`, the link the segment
    /// must follow, when the caller knows it. Every batch is then read from
    /// the start and checked: checksums, partition, limits, dense offsets and
    /// the chain of links. Reading stops at the first byte that is not the
    /// next valid batch, which is where the batches written before the crash
    /// end: what follows is unwritten space or a write the crash tore. The
    /// log is cut there and synced, so every batch it keeps is durable before
    /// anyone reads it, and appends continue after the last batch. The index
    /// files are rebuilt from the batches as appends go on.
    ///
    /// A batch acknowledged after a sync was durable, so it lies before the
    /// first invalid byte and is kept. A checksum failure inside the synced
    /// part of the log cannot be told apart from a torn write here; finding
    /// it needs a durable record of where the synced part ends.
    ///
    /// # Errors
    ///
    /// [`StorageError::Corrupt`] at position 0 if the file is too short or
    /// too long, or the header fails a check or does not follow `prev_link`;
    /// [`StorageError::Io`] if a file cannot be opened, read, cut or synced.
    pub async fn recover<S>(
        fs: &S,
        dir: &Path,
        partition: PartitionUid,
        base_offset: Offset,
        prev_link: Option<Link>,
        config: SegmentConfig,
    ) -> Result<(Self, Recovered), StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let log = open_file(fs, dir, base_offset, FileKind::Log, OpenMode::Existing).await?;
        let len = log
            .size()
            .await
            .map_err(StorageError::io("read log size"))?;
        let header = read_header(&log, len, partition, base_offset, config).await?;
        if let Some(expected) = prev_link
            && header.prev_link != expected
        {
            return Err(StorageError::corrupt(
                0,
                Corruption::ChainBroken {
                    expected,
                    found: header.prev_link,
                },
            ));
        }
        // Preallocation may pass max_segment_bytes up to the next block, and
        // a seal trailer may end past it, but no batch does.
        let scan_end = u32::try_from(len.min(u64::from(config.max_segment_bytes)))
            .unwrap_or_else(|_| unreachable!("max_segment_bytes is a u32"));
        let mut reader = Reader::new(log, header, config, Vec::new());
        let (tail, index, stopped) = reader.scan_all(scan_end).await?;
        let end = tail.end;
        // Sealing writes the trailer before the next segment is created, so
        // a crash in between leaves the newest segment sealed: whole, with
        // nothing torn. The trailer may start past `scan_end` when the
        // batches fill the segment, so the scan does not stop at it.
        let sealed = reader.sealed_at(tail, len).await?;
        let torn = match stopped {
            Some(corruption) if !sealed && !reader.zeros_at(end, len).await? => Some(corruption),
            Some(_) | None => None,
        };
        let log = &reader.log;
        // Cut whatever follows the last batch: a torn write or preallocated
        // zeros. A file that ends there already is left as it is.
        log.set_len(u64::from(end))
            .await
            .map_err(StorageError::io("truncate log"))?;
        // Batches a process crash left in the page cache are on no disk yet:
        // make them durable before they count as written.
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        let block = config.block_bytes as usize;
        let partial = end as usize % block;
        let mut last_block = Vec::with_capacity(partial);
        read_exact_at(
            log,
            &mut last_block,
            u64::from(end) - partial as u64,
            partial,
        )
        .await
        .map_err(StorageError::io("read log"))?;
        let idx = open_index(fs, dir, base_offset, FileKind::OffsetIndex).await?;
        let tix = open_index(fs, dir, base_offset, FileKind::TimeIndex).await?;
        let state = ActiveState::resume(header, config, tail, index);
        let segment = Self {
            reader,
            idx,
            tix,
            dir: Arc::from(dir),
            visible: tail,
            visible_index: state.index_mark(),
            durable_end: end,
            stage: Stage::resume(
                config.write_buffer_bytes as usize,
                block,
                u64::from(end),
                &last_block,
            ),
            state,
            allocated: u64::from(end),
            idx_written: 0,
            tix_written: 0,
            poisoned: false,
        };
        let recovered = Recovered {
            end: Position::new(end),
            cut_bytes: len - u64::from(end),
            torn,
            sealed,
        };
        Ok((segment, recovered))
    }

    /// Appends whole batches starting at `from` to `out`, as
    /// [`read`](Self::read) does, but none past `end`, the end of a batch
    /// at or before the visible end.
    pub(crate) async fn read_to(
        &self,
        end: Position,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        self.check()?;
        assert!(
            end.get() <= self.visible.end,
            "reads stay inside the visible batches"
        );
        self.reader
            .read(end.get(), from, max_bytes, out, None)
            .await
    }

    /// [`read_to`](Self::read_to) through the shard's segment cache.
    pub(crate) async fn read_to_cached(
        &mut self,
        end: Position,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut SegmentCache,
    ) -> Result<ReadBatches, StorageError> {
        self.check()?;
        assert!(
            end.get() <= self.visible.end,
            "reads stay inside the visible batches"
        );
        self.reader.tag_in(cache);
        self.reader
            .read(end.get(), from, max_bytes, out, Some(cache))
            .await
    }

    /// [`find_offset`](Self::find_offset) through the shard's segment cache.
    pub(crate) async fn find_offset_cached(
        &mut self,
        offset: Offset,
        cache: &mut SegmentCache,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.check()?;
        self.reader
            .find_offset(self.state.index(), self.visible, offset, Some(cache))
            .await
    }

    /// Whether the log still needs a handle for direct reads.
    pub(crate) const fn wants_direct(&self) -> bool {
        self.reader.direct.is_none()
    }

    /// Gives the segment the handle for direct reads of its log.
    pub(crate) fn set_direct(&mut self, file: F) {
        self.reader.direct = Some(file);
    }

    /// The segment's header.
    #[must_use]
    pub const fn header(&self) -> &SegmentHeader {
        &self.reader.header
    }

    /// The offset the next batch must start at.
    #[must_use]
    pub const fn next_offset(&self) -> Offset {
        self.state.tail().next_offset
    }

    /// The link the next batch must store as `prev_link`.
    #[must_use]
    pub const fn last_link(&self) -> Link {
        self.state.tail().last_link
    }

    /// End of the appended batches, flushed or not.
    #[must_use]
    pub const fn end(&self) -> Position {
        Position::new(self.state.tail().end)
    }

    /// End of the batches lookups and reads see.
    #[must_use]
    pub const fn visible_end(&self) -> Position {
        Position::new(self.visible.end)
    }

    /// The offset after the last batch lookups and reads see.
    #[must_use]
    pub const fn visible_next_offset(&self) -> Offset {
        self.visible.next_offset
    }

    /// End of the batches made durable by the last sync.
    #[must_use]
    pub const fn durable_end(&self) -> Position {
        Position::new(self.durable_end)
    }

    /// Whether an earlier failure left the segment unusable.
    #[must_use]
    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Marks the segment unusable until the partition recovers it from
    /// disk: what the log does when a sync of its directory fails.
    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
    }

    const fn check(&self) -> Result<(), StorageError> {
        if self.poisoned {
            Err(StorageError::Poisoned)
        } else {
            Ok(())
        }
    }

    /// Appends one encoded batch.
    ///
    /// The batch is checked first (see [`AppendError`](crate::AppendError));
    /// a refused batch changes nothing. An accepted batch is staged and
    /// becomes visible at the next [`flush`](Self::flush). Whole buffers are
    /// written as they fill.
    ///
    /// # Errors
    ///
    /// [`StorageError::Append`] if the batch is refused, and
    /// [`StorageError::DiskFull`], [`StorageError::Io`] or
    /// [`StorageError::Poisoned`] as for [`flush`](Self::flush). On a full
    /// disk, `discarded_from` counts this batch too.
    ///
    /// # Panics
    ///
    /// Only if the segment's own accounting of staged bytes is broken: a bug.
    pub async fn append(&mut self, batch: &[u8]) -> Result<Appended, StorageError> {
        self.check()?;
        let appended = self.state.append(batch)?;
        self.stage_bytes(batch).await?;
        assert_eq!(
            self.stage.end(),
            u64::from(self.state.tail().end),
            "every appended byte is staged or written"
        );
        Ok(appended)
    }

    /// Writes the staged bytes and makes every appended batch visible.
    ///
    /// # Errors
    ///
    /// [`StorageError::DiskFull`] if the file system has no space for a
    /// write: every batch appended since the last flush is discarded, from
    /// `discarded_from` on, and the segment stays usable.
    /// [`StorageError::Io`] if a write fails otherwise, which poisons the
    /// segment, and [`StorageError::Poisoned`] after an earlier failure.
    pub async fn flush(&mut self) -> Result<(), StorageError> {
        self.check()?;
        if self.stage.is_dirty() {
            self.write_stage().await?;
        }
        self.visible = self.state.tail();
        self.visible_index = self.state.index_mark();
        self.write_index(IndexKind::Offsets, INDEX_WRITE_BYTES)
            .await?;
        self.write_index(IndexKind::Times, INDEX_WRITE_BYTES).await
    }

    /// Flushes and then makes every appended batch durable.
    ///
    /// # Errors
    ///
    /// As for [`flush`](Self::flush). A failed sync poisons the segment and
    /// is never retried: the kernel may have dropped the pages it failed to
    /// write.
    pub async fn sync(&mut self) -> Result<(), StorageError> {
        self.flush().await?;
        if self.durable_end == self.visible.end {
            return Ok(());
        }
        self.poisoned = true;
        self.reader
            .log
            .sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        self.poisoned = false;
        self.durable_end = self.visible.end;
        Ok(())
    }

    /// Stages `bytes` after those staged before, writing whole buffers as
    /// they fill.
    async fn stage_bytes(&mut self, bytes: &[u8]) -> Result<(), StorageError> {
        let mut rest = bytes;
        while !rest.is_empty() {
            // A stage is never left full, so it always takes some bytes.
            let taken = self.stage.push(rest);
            assert!(taken > 0, "a stage that is not full takes bytes");
            rest = &rest[taken..];
            if self.stage.is_full() {
                self.write_stage().await?;
            }
        }
        Ok(())
    }

    async fn write_stage(&mut self) -> Result<(), StorageError> {
        self.poisoned = true;
        let needed = self.stage.padded_end();
        if needed > self.allocated {
            let config = self.reader.config;
            let chunk = u64::from(config.preallocate_bytes);
            let cap =
                u64::from(config.max_segment_bytes).next_multiple_of(u64::from(config.block_bytes));
            let allocated = needed.next_multiple_of(chunk).min(cap).max(needed);
            match self.reader.log.set_len(allocated).await {
                Ok(()) => self.allocated = allocated,
                // Boxed, so the rare discard does not grow every write's future.
                Err(source) if is_no_space(&source) => {
                    return Box::pin(self.discard_unflushed(None)).await;
                }
                Err(source) => {
                    return Err(StorageError::Io {
                        op: "preallocate log",
                        source,
                    });
                }
            }
        }
        let Write { buf, pos, data_len } = self.stage.take();
        let block = self.reader.config.block_bytes as usize;
        let (result, buf) = write_all_at(&self.reader.log, buf, pos, block).await;
        match result {
            Ok(()) => {
                self.stage.restore(Write { buf, pos, data_len });
                self.poisoned = false;
                Ok(())
            }
            Err(source) if is_no_space(&source) => {
                Box::pin(self.discard_unflushed(Some(buf))).await
            }
            Err(source) => Err(StorageError::Io {
                op: "write log",
                source,
            }),
        }
    }

    /// After the file system refused a write for lack of space, discards
    /// everything appended or staged since the last flush, and always
    /// returns [`StorageError::DiskFull`] or the failure that kept it from
    /// discarding.
    ///
    /// The log is cut back to the visible batches and synced: a batch that
    /// was written whole before the refused write must not come back after a
    /// crash, or a producer told to retry would find it stored twice. The
    /// segment stays poisoned if the cut or the sync fails. `buf` is the
    /// stage's buffer back from the refused write, if it was handed out.
    async fn discard_unflushed(&mut self, buf: Option<Vec<u8>>) -> Result<(), StorageError> {
        let end = self.visible.end;
        let log = &self.reader.log;
        log.set_len(u64::from(end))
            .await
            .map_err(StorageError::io("truncate log"))?;
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        // The next write rewrites the last partial block, so its data is
        // staged again from the file, as after a recovery.
        let block = self.reader.config.block_bytes as usize;
        let partial = end as usize % block;
        let mut last_block = Vec::with_capacity(partial);
        read_exact_at(
            log,
            &mut last_block,
            u64::from(end) - partial as u64,
            partial,
        )
        .await
        .map_err(StorageError::io("read log"))?;
        self.stage.rewind(buf, u64::from(end), &last_block);
        let discarded = self.state.tail().next_offset > self.visible.next_offset;
        self.state.rewind(self.visible, self.visible_index);
        assert!(
            self.idx_written <= self.visible_index.offsets()
                && self.tix_written <= self.visible_index.times(),
            "index files hold only entries of flushed batches"
        );
        self.allocated = u64::from(end);
        self.durable_end = end;
        self.poisoned = false;
        Err(StorageError::DiskFull {
            full: DiskFull {
                path: Arc::clone(&self.dir),
                cause: FullCause::NoSpace,
            },
            discarded_from: discarded.then_some(self.visible.next_offset),
        })
    }

    /// Writes pending entries of one index once at least `min_bytes` wait.
    async fn write_index(&mut self, kind: IndexKind, min_bytes: usize) -> Result<(), StorageError> {
        let index = self.state.index();
        let (file, written, total) = match kind {
            IndexKind::Offsets => (&self.idx, self.idx_written, index.offsets().len()),
            IndexKind::Times => (&self.tix, self.tix_written, index.times().len()),
        };
        if (total - written) * kind.entry_len() < min_bytes.max(1) {
            return Ok(());
        }
        let mut bytes = Vec::with_capacity((total - written) * kind.entry_len());
        match kind {
            IndexKind::Offsets => encode_offsets(&index.offsets()[written..], &mut bytes),
            IndexKind::Times => encode_times(&index.times()[written..], &mut bytes),
        }
        let pos = (written * kind.entry_len()) as u64;
        self.poisoned = true;
        let (result, _) = write_all_at(file, bytes, pos, 1).await;
        match result {
            Ok(()) => self.poisoned = false,
            // The entries stay pending and are written again from the same
            // place later; nothing reads an active index file before a
            // crash, which rebuilds it from the log.
            Err(source) if is_no_space(&source) => {
                self.poisoned = false;
                return Ok(());
            }
            Err(source) => {
                return Err(StorageError::Io {
                    op: "write index",
                    source,
                });
            }
        }
        match kind {
            IndexKind::Offsets => self.idx_written = total,
            IndexKind::Times => self.tix_written = total,
        }
        Ok(())
    }

    /// The visible batch holding `offset`, if any.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails, and [`StorageError::Corrupt`] if
    /// the log does not hold what the segment wrote.
    pub async fn find_offset(
        &mut self,
        offset: Offset,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.check()?;
        self.reader
            .find_offset(self.state.index(), self.visible, offset, None)
            .await
    }

    /// The first visible batch whose largest timestamp is at or after
    /// `timestamp_ms`, if any.
    ///
    /// # Errors
    ///
    /// As for [`find_offset`](Self::find_offset).
    pub async fn find_time(
        &mut self,
        timestamp_ms: i64,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.check()?;
        self.reader
            .find_time(self.state.index(), self.visible, timestamp_ms)
            .await
    }

    /// Appends whole visible batches starting at `from` to `out`: as many
    /// as fit in `max_bytes`, and always the first. `from` is the position
    /// of a batch, from a [`BatchLocation`] or an earlier read.
    ///
    /// Every batch is checked again as it is read.
    ///
    /// # Errors
    ///
    /// [`StorageError::OutOfRange`] if `from` is not inside the visible
    /// batches, and otherwise as for [`find_offset`](Self::find_offset).
    pub async fn read(
        &self,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        self.check()?;
        self.reader
            .read(self.visible.end, from, max_bytes, out, None)
            .await
    }

    /// Seals the segment: writes every batch and, right after the last, the
    /// seal trailer that records where they end (ADR 0008); cuts the log
    /// after the trailer and syncs it; then writes both index files with
    /// their trailers.
    ///
    /// # Errors
    ///
    /// As for [`sync`](Self::sync); the segment is consumed either way, and
    /// after a failure the partition recovers it from disk.
    pub async fn seal(mut self) -> Result<SealedSegment<F>, StorageError> {
        self.write_seal().await?;
        Ok(self.into_sealed())
    }

    /// Does the writing of [`seal`](Self::seal), and keeps the segment: on
    /// [`StorageError::DiskFull`] it stays active and usable, with the
    /// trailer discarded, and batches too if the flush was refused. Index
    /// files a full disk keeps from being written are rebuilt when the
    /// segment is opened again.
    ///
    /// # Panics
    ///
    /// Only if the segment's own accounting of staged bytes is broken: a bug.
    pub(crate) async fn write_seal(&mut self) -> Result<(), StorageError> {
        self.flush().await?;
        let tail = self.visible;
        let header = self.reader.header;
        let seal = SealTrailer::new(
            header.partition_uid,
            header.base_offset,
            Position::new(tail.end),
            tail.next_offset,
            tail.last_link,
        );
        // Staged like a batch, the trailer is written in whole aligned blocks,
        // and the block it shares with the last batch keeps that batch's bytes.
        self.stage_bytes(&seal.encode()).await?;
        self.write_stage().await?;
        let end = u64::from(tail.end) + SEAL_LEN as u64;
        assert_eq!(self.stage.end(), end, "the trailer follows the last batch");
        self.poisoned = true;
        let log = &self.reader.log;
        log.set_len(end)
            .await
            .map_err(StorageError::io("truncate log"))?;
        log.sync_data()
            .await
            .map_err(StorageError::io("sync log"))?;
        let owner = IndexOwner {
            partition_uid: self.reader.header.partition_uid,
            base_offset: self.reader.header.base_offset,
        };
        let index = self.state.index();
        seal_index(
            &self.idx,
            IndexKind::Offsets,
            owner,
            index,
            self.idx_written,
        )
        .await?;
        seal_index(&self.tix, IndexKind::Times, owner, index, self.tix_written).await?;
        // Sealed, the segment takes no more appends: only `into_sealed`.
        self.durable_end = tail.end;
        Ok(())
    }

    /// The segment as sealed, after [`write_seal`](Self::write_seal).
    pub(crate) fn into_sealed(self) -> SealedSegment<F> {
        SealedSegment {
            reader: self.reader,
            tail: self.visible,
            index: self.state.into_index(),
            index_rebuilt: false,
        }
    }

    /// Seals the segment and creates the next one in `dir`, which starts at
    /// this one's next offset and links to its last batch.
    ///
    /// # Errors
    ///
    /// As for [`seal`](Self::seal) and [`create`](Self::create).
    pub async fn roll<S>(
        self,
        fs: &S,
        dir: &Path,
        created_at_ms: i64,
    ) -> Result<(SealedSegment<F>, Self), StorageError>
    where
        S: Fs<File = F>,
    {
        let config = self.reader.config;
        let sealed = self.seal().await?;
        let header = SegmentHeader::new(
            sealed.header().partition_uid,
            sealed.next_offset(),
            sealed.last_link(),
            created_at_ms,
        );
        let next = Self::create(fs, dir, header, config).await?;
        Ok((sealed, next))
    }
}

/// Writes the rest of an index file and its trailer, cuts it, and syncs it.
///
/// A full disk leaves the file without its trailer and is no error: the
/// indexes are in memory, and opening the segment again rebuilds the file.
async fn seal_index<F: File>(
    file: &F,
    kind: IndexKind,
    owner: IndexOwner,
    index: &SparseIndex,
    written: usize,
) -> Result<(), StorageError> {
    let mut bytes = Vec::new();
    match kind {
        IndexKind::Offsets => encode_offsets(index.offsets(), &mut bytes),
        IndexKind::Times => encode_times(index.times(), &mut bytes),
    }
    let tail = trailer(kind, owner, &bytes);
    let from = written * kind.entry_len();
    assert!(
        from <= bytes.len(),
        "no more entries are written than exist"
    );
    let mut rest = bytes.split_off(from);
    rest.extend_from_slice(&tail);
    let len = (from + rest.len()) as u64;
    let (result, _) = write_all_at(file, rest, from as u64, 1).await;
    match result {
        Ok(()) => {}
        Err(source) if is_no_space(&source) => return Ok(()),
        Err(source) => {
            return Err(StorageError::Io {
                op: "write index",
                source,
            });
        }
    }
    file.set_len(len)
        .await
        .map_err(StorageError::io("truncate index"))?;
    file.sync_data()
        .await
        .map_err(StorageError::io("sync index"))
}

/// A sealed segment: read-only, with its indexes in memory.
#[derive(Debug)]
pub struct SealedSegment<F> {
    reader: Reader<F>,
    tail: Tail,
    index: SparseIndex,
    index_rebuilt: bool,
}

impl<F: File> SealedSegment<F> {
    /// Opens the sealed segment of `partition` starting at `base_offset`.
    ///
    /// The header and the seal trailer are checked, and the index files are
    /// used if their trailers are valid and their entries agree with the log;
    /// the batches after the last index entry are read and checked. Otherwise
    /// the indexes are rebuilt from the log, checking every batch, and written
    /// back. Either way the last batch must be the one the seal trailer
    /// records, so a log cut short is refused, never read as a shorter one.
    ///
    /// # Errors
    ///
    /// [`StorageError::Corrupt`] if the header, the seal trailer or a batch
    /// fails a check, the log ends inside a batch, or the batches end other
    /// than the seal trailer records; [`StorageError::Io`] if a file cannot be
    /// opened, read or written.
    pub async fn open<S>(
        fs: &S,
        dir: &Path,
        partition: PartitionUid,
        base_offset: Offset,
        config: SegmentConfig,
    ) -> Result<Self, StorageError>
    where
        S: Fs<File = F>,
    {
        config.validate()?;
        let log = open_file(fs, dir, base_offset, FileKind::Log, OpenMode::Existing).await?;
        let len = log
            .size()
            .await
            .map_err(StorageError::io("read log size"))?;
        // The batches end where the seal trailer starts.
        let end = len
            .checked_sub(SEAL_LEN as u64)
            .and_then(|end| u32::try_from(end).ok())
            .filter(|&end| end >= DATA_START && end <= config.max_segment_bytes)
            .ok_or_else(|| StorageError::corrupt(0, Corruption::FileSize { len }))?;
        let mut scratch = Vec::with_capacity(SEGMENT_HEADER_LEN);
        read_exact_at(&log, &mut scratch, 0, SEGMENT_HEADER_LEN)
            .await
            .map_err(StorageError::io("read segment header"))?;
        let block: &[u8; SEGMENT_HEADER_LEN] = scratch
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exactly one header was read"));
        let header = SegmentHeader::decode(block, partition, base_offset)
            .map_err(|e| StorageError::corrupt(0, e.into()))?;
        scratch.clear();
        read_exact_at(&log, &mut scratch, u64::from(end), SEAL_LEN)
            .await
            .map_err(StorageError::io("read seal trailer"))?;
        let block: &[u8; SEAL_LEN] = scratch
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exactly one trailer was read"));
        let seal = SealTrailer::decode(block, partition, base_offset, Position::new(end))
            .map_err(|e| StorageError::corrupt(u64::from(end), e.into()))?;
        let idx = open_file(
            fs,
            dir,
            base_offset,
            FileKind::OffsetIndex,
            OpenMode::Create,
        )
        .await?;
        let tix = open_file(fs, dir, base_offset, FileKind::TimeIndex, OpenMode::Create).await?;
        let mut segment = Self {
            reader: Reader::new(log, header, config, scratch),
            tail: Tail {
                next_offset: base_offset,
                last_link: header.prev_link,
                last_term: None,
                end,
            },
            index: SparseIndex::default(),
            index_rebuilt: false,
        };
        let owner = IndexOwner {
            partition_uid: partition,
            base_offset,
        };
        // Each entry stands for a batch of its own, and a batch is at least
        // MIN_BATCH_LEN bytes; a larger file is not read.
        let max_entries = (end - DATA_START) as usize / MIN_BATCH_LEN;
        let offsets = load_index(&idx, IndexKind::Offsets, owner, max_entries).await?;
        let times = load_index(&tix, IndexKind::Times, owner, max_entries).await?;
        let loaded = offsets.zip(times).and_then(|(o, t)| {
            SparseIndex::from_entries(decode_offsets(&o), decode_times(&t), end)
        });
        if let Some(index) = loaded
            && segment.adopt(index).await?
        {
            segment.check_seal(&seal)?;
            return Ok(segment);
        }
        segment.rebuild().await?;
        segment.check_seal(&seal)?;
        segment.persist(&idx, &tix, owner).await?;
        Ok(segment)
    }

    /// Checks that the batches end as the seal trailer records.
    fn check_seal(&self, seal: &SealTrailer) -> Result<(), StorageError> {
        let at = u64::from(self.tail.end);
        if self.tail.next_offset != seal.next_offset {
            return Err(StorageError::corrupt(
                at,
                SealError::NextOffset {
                    sealed: seal.next_offset,
                    found: self.tail.next_offset,
                }
                .into(),
            ));
        }
        if self.tail.last_link != seal.last_link {
            return Err(StorageError::corrupt(
                at,
                SealError::LastLink {
                    sealed: seal.last_link,
                    found: self.tail.last_link,
                }
                .into(),
            ));
        }
        Ok(())
    }

    /// Uses `index` if the batches after its last entry agree with it, and
    /// finds the tail of the log. Returns whether it was used.
    async fn adopt(&mut self, index: SparseIndex) -> Result<bool, StorageError> {
        let end = self.tail.end;
        let Some(&last) = index.offsets().last() else {
            // No entries: right only for a log with no batches.
            if end == DATA_START {
                self.index = index;
                return Ok(true);
            }
            return Ok(false);
        };
        let interval = self.reader.config.index_interval_bytes;
        let start = Expect {
            offset: Some(self.reader.at(last.rel)),
            link: None,
        };
        let mut scratch = core::mem::take(&mut self.reader.scratch);
        // An entry is due once a batch starts `interval` past the last one;
        // a batch that late means the index is missing entries.
        let walked = scan::walk(
            self.reader.bounds(end),
            last.position,
            start,
            &mut scratch,
            |meta| {
                if meta.position - last.position >= interval {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            },
        )
        .await;
        self.reader.scratch = scratch;
        match walked {
            Ok(Walked::Finished(Some(meta))) if self.reader.rel(meta.last_offset).is_some() => {
                self.set_tail(&meta)?;
                self.index = index;
                Ok(true)
            }
            // A missing entry, or a batch the entry does not point to, is the
            // index's fault: the full rebuild finds any fault in the log.
            Ok(Walked::Finished(_) | Walked::Stopped(_)) | Err(StorageError::Corrupt { .. }) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Reads every batch from the start, checking each and its chain, and
    /// builds the indexes from them.
    async fn rebuild(&mut self) -> Result<(), StorageError> {
        let end = self.tail.end;
        let base = self.reader.header.base_offset.get();
        let start = Expect {
            offset: Some(self.reader.header.base_offset),
            link: Some(self.reader.header.prev_link),
        };
        let mut builder = IndexBuilder::new(self.reader.config.index_interval_bytes);
        let mut overflow = None;
        let mut scratch = core::mem::take(&mut self.reader.scratch);
        let bounds = Bounds {
            chunk: scan::SEQUENTIAL_CHUNK,
            ..self.reader.bounds(end)
        };
        let walked = scan::walk(bounds, DATA_START, start, &mut scratch, |meta| {
            if let Ok(rel_last) = u32::try_from(meta.last_offset.get() - base) {
                // The batch's offsets run from its base to its last.
                let delta = u32::try_from(meta.last_offset.get() - meta.base_offset.get())
                    .unwrap_or_else(|_| {
                        unreachable!("a batch spans fewer offsets than its last relative offset")
                    });
                let rel = rel_last - delta;
                builder.observe(rel, meta.position, meta.max_timestamp_ms);
                ControlFlow::Continue(())
            } else {
                overflow = Some((meta.position, meta.last_offset));
                ControlFlow::Break(())
            }
        })
        .await;
        self.reader.scratch = scratch;
        if let Some((position, offset)) = overflow {
            return Err(StorageError::corrupt(
                u64::from(position),
                Corruption::OffsetRange { offset },
            ));
        }
        if let Walked::Finished(Some(meta)) = walked? {
            self.set_tail(&meta)?;
        }
        self.index = builder.into_index();
        self.index_rebuilt = true;
        Ok(())
    }

    fn set_tail(&mut self, last: &Meta) -> Result<(), StorageError> {
        let next_offset = last.last_offset.next().ok_or_else(|| {
            StorageError::corrupt(
                u64::from(last.position),
                Corruption::OffsetRange {
                    offset: last.last_offset,
                },
            )
        })?;
        assert_eq!(last.end(), self.tail.end, "the last batch ends the log");
        self.tail = Tail {
            next_offset,
            last_link: last.link,
            last_term: Some(last.term),
            end: self.tail.end,
        };
        Ok(())
    }

    /// Writes rebuilt indexes over the index files.
    async fn persist(&self, idx: &F, tix: &F, owner: IndexOwner) -> Result<(), StorageError> {
        seal_index(idx, IndexKind::Offsets, owner, &self.index, 0).await?;
        seal_index(tix, IndexKind::Times, owner, &self.index, 0).await
    }

    /// The segment's header.
    #[must_use]
    pub const fn header(&self) -> &SegmentHeader {
        &self.reader.header
    }

    /// The offset after the segment's last batch.
    #[must_use]
    pub const fn next_offset(&self) -> Offset {
        self.tail.next_offset
    }

    /// The link of the segment's last batch, or its `prev_link` if it has none.
    #[must_use]
    pub const fn last_link(&self) -> Link {
        self.tail.last_link
    }

    /// End of the segment's last batch, where its seal trailer starts.
    #[must_use]
    pub const fn end(&self) -> Position {
        Position::new(self.tail.end)
    }

    /// Whether opening rebuilt the indexes because the files could not be used.
    #[must_use]
    pub const fn index_rebuilt(&self) -> bool {
        self.index_rebuilt
    }

    /// The largest record timestamp of the segment's batches, or `None` if
    /// it holds none: what retention by time goes by.
    ///
    /// The time index holds the largest timestamp up to its last entry,
    /// which sits on the last offset entry; only the batches from that entry
    /// on are read, at most `index_interval_bytes` and one batch, and each is
    /// checked.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails, and [`StorageError::Corrupt`] if
    /// a batch fails a check.
    pub async fn max_timestamp(&mut self) -> Result<Option<i64>, StorageError> {
        let Some(&last) = self.index.offsets().last() else {
            return Ok(None);
        };
        // A time entry is added at an offset entry whenever the largest
        // timestamp has grown, so the last one holds the largest timestamp
        // up to the last offset entry.
        let mut max = self
            .index
            .times()
            .last()
            .map_or(i64::MIN, |entry| entry.timestamp_ms);
        let start = Expect {
            offset: Some(self.reader.at(last.rel)),
            link: None,
        };
        let mut scratch = core::mem::take(&mut self.reader.scratch);
        let walked = scan::walk(
            self.reader.bounds(self.tail.end),
            last.position,
            start,
            &mut scratch,
            |meta| {
                max = max.max(meta.max_timestamp_ms);
                ControlFlow::Continue(())
            },
        )
        .await;
        self.reader.scratch = scratch;
        match walked? {
            Walked::Finished(Some(meta)) if meta.end() == self.tail.end => Ok(Some(max)),
            Walked::Finished(_) | Walked::Stopped(_) => Err(StorageError::corrupt(
                u64::from(last.position),
                Corruption::OffsetMissing {
                    offset: self.reader.at(last.rel),
                },
            )),
        }
    }

    /// The batch holding `offset`, if any.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if a read fails, and [`StorageError::Corrupt`] if
    /// a batch fails a check.
    pub async fn find_offset(
        &mut self,
        offset: Offset,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.reader
            .find_offset(&self.index, self.tail, offset, None)
            .await
    }

    /// [`find_offset`](Self::find_offset) through the shard's segment cache.
    pub(crate) async fn find_offset_cached(
        &mut self,
        offset: Offset,
        cache: &mut SegmentCache,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.reader
            .find_offset(&self.index, self.tail, offset, Some(cache))
            .await
    }

    /// [`read`](Self::read) through the shard's segment cache.
    pub(crate) async fn read_cached(
        &mut self,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
        cache: &mut SegmentCache,
    ) -> Result<ReadBatches, StorageError> {
        self.reader.tag_in(cache);
        self.reader
            .read(self.tail.end, from, max_bytes, out, Some(cache))
            .await
    }

    /// Whether the log still needs a handle for direct reads.
    pub(crate) const fn wants_direct(&self) -> bool {
        self.reader.direct.is_none()
    }

    /// Gives the segment the handle for direct reads of its log.
    pub(crate) fn set_direct(&mut self, file: F) {
        self.reader.direct = Some(file);
    }

    /// The first batch whose largest timestamp is at or after `timestamp_ms`,
    /// if any.
    ///
    /// # Errors
    ///
    /// As for [`find_offset`](Self::find_offset).
    pub async fn find_time(
        &mut self,
        timestamp_ms: i64,
    ) -> Result<Option<BatchLocation>, StorageError> {
        self.reader
            .find_time(&self.index, self.tail, timestamp_ms)
            .await
    }

    /// Appends whole batches starting at `from` to `out`, as
    /// [`ActiveSegment::read`] does.
    ///
    /// # Errors
    ///
    /// As for [`ActiveSegment::read`].
    pub async fn read(
        &self,
        from: Position,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        self.reader
            .read(self.tail.end, from, max_bytes, out, None)
            .await
    }
}

/// Reads a sealed index file, if it is no larger than `max_entries` entries
/// and its trailer is valid; returns the entries.
async fn load_index<F: File>(
    file: &F,
    kind: IndexKind,
    owner: IndexOwner,
    max_entries: usize,
) -> Result<Option<Vec<u8>>, StorageError> {
    let len = file
        .size()
        .await
        .map_err(StorageError::io("read index size"))?;
    let limit = max_entries * kind.entry_len() + TRAILER_LEN;
    let Some(len) = usize::try_from(len).ok().filter(|&len| len <= limit) else {
        return Ok(None);
    };
    let mut bytes = Vec::with_capacity(len);
    read_exact_at(file, &mut bytes, 0, len)
        .await
        .map_err(StorageError::io("read index"))?;
    let Some(entries) = check_file(&bytes, kind, owner) else {
        return Ok(None);
    };
    let n = entries.len();
    bytes.truncate(n);
    Ok(Some(bytes))
}
