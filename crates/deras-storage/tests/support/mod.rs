// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Batches, a model of what a segment holds, and checks against it.

#![allow(dead_code, reason = "each test binary uses part of the support code")]
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

pub(crate) mod faulty;

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    ActiveSegment, BatchLocation, Position, ReadBatches, SEAL_LEN, SEGMENT_HEADER_LEN, SealTrailer,
    SealedSegment, SegmentCache, SegmentCacheConfig, StorageError, TRAILER_LEN,
};

/// A memory file system holding the partition directories the tests use,
/// `p` and `q`, created durably as whoever places partitions creates them.
pub(crate) fn partition_fs() -> MemFs {
    let fs = MemFs::new();
    block_on(async {
        for dir in ["p", "q"] {
            fs.create_dir(Path::new(dir)).await.unwrap();
        }
        fs.sync_dir(Path::new("")).await.unwrap();
    });
    fs
}

pub(crate) const PARTITION: PartitionUid =
    PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_0000_0078);

/// A segment cache of `blocks` blocks of 4 KiB, small enough that tests
/// both hit and evict, with reads of up to 4 blocks and one read ahead.
pub(crate) fn segment_cache(blocks: usize) -> SegmentCache {
    let mut config = SegmentCacheConfig::default();
    config.capacity_bytes = blocks * 4096;
    config.block_bytes = 4096;
    config.read_bytes = 4 * 4096;
    config.read_ahead_bytes = 4096;
    SegmentCache::new(config).unwrap()
}

/// What a test wants in a batch.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Spec {
    pub(crate) records: usize,
    pub(crate) value_len: usize,
    pub(crate) max_timestamp_ms: i64,
    pub(crate) term: Term,
}

/// A batch the model expects in the segment.
#[derive(Clone, Debug)]
pub(crate) struct Written {
    pub(crate) position: u32,
    pub(crate) base: Offset,
    pub(crate) last: Offset,
    pub(crate) max_timestamp_ms: i64,
    pub(crate) bytes: Vec<u8>,
}

impl Written {
    pub(crate) fn matches(&self, found: &BatchLocation) -> bool {
        found.position == Position::new(self.position)
            && found.len as usize == self.bytes.len()
            && found.base_offset == self.base
            && found.last_offset == self.last
            && found.max_timestamp_ms == self.max_timestamp_ms
    }
}

/// Encodes the batches of one partition, each linked to the one before.
#[derive(Clone, Debug)]
pub(crate) struct Chain {
    pub(crate) next: Offset,
    pub(crate) link: Link,
    pub(crate) position: u32,
}

impl Chain {
    pub(crate) fn new(base: Offset, link: Link) -> Self {
        Self {
            next: base,
            link,
            position: u32::try_from(SEGMENT_HEADER_LEN).unwrap(),
        }
    }

    /// Encodes the next batch without moving the chain on.
    pub(crate) fn encode(&self, spec: Spec) -> Vec<u8> {
        self.encode_linked(spec).0
    }

    fn encode_linked(&self, spec: Spec) -> (Vec<u8>, Link) {
        assert!(spec.records > 0);
        let value: Vec<u8> = (0..spec.value_len)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        let records: Vec<Record<'_>> = (0..spec.records)
            .map(|i| Record {
                attributes: 0,
                timestamp_delta: 0,
                offset_delta: i32::try_from(i).unwrap(),
                key: Some(b"key"),
                value: Some(&value),
                headers: &[],
            })
            .collect();
        let info = BatchInfo {
            base_offset: self.next,
            term: spec.term,
            prev_link: self.link,
            partition_uid: PARTITION,
            attributes: Attributes::default(),
            last_offset_delta: i32::try_from(spec.records - 1).unwrap(),
            base_timestamp: spec.max_timestamp_ms,
            max_timestamp: spec.max_timestamp_ms,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
        };
        let mut out = Vec::new();
        let link = BatchEncoder::new()
            .encode(&info, &records, &mut out)
            .unwrap();
        (out, link)
    }

    /// Encodes the next batch and moves the chain past it.
    pub(crate) fn next(&mut self, spec: Spec) -> Written {
        let (bytes, link) = self.encode_linked(spec);
        let written = Written {
            position: self.position,
            base: self.next,
            last: Offset::new(self.next.get() + spec.records as u64 - 1),
            max_timestamp_ms: spec.max_timestamp_ms,
            bytes,
        };
        self.link = link;
        self.next = Offset::new(written.last.get() + 1);
        self.position += u32::try_from(written.bytes.len()).unwrap();
        written
    }
}

/// One record in a batch of `PARTITION` that claims `last_offset_delta`,
/// which only the server checks against the records. Returns its link.
pub(crate) fn raw_batch(
    base_offset: Offset,
    prev_link: Link,
    last_offset_delta: i32,
    max_timestamp_ms: i64,
) -> (Vec<u8>, Link) {
    let info = BatchInfo {
        base_offset,
        term: Term::new(1),
        prev_link,
        partition_uid: PARTITION,
        attributes: Attributes::default(),
        last_offset_delta,
        base_timestamp: max_timestamp_ms,
        max_timestamp: max_timestamp_ms,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };
    let records = [Record {
        attributes: 0,
        timestamp_delta: 0,
        offset_delta: 0,
        key: None,
        value: Some(b"v"),
        headers: &[],
    }];
    let mut out = Vec::new();
    let link = BatchEncoder::new()
        .encode(&info, &records, &mut out)
        .unwrap();
    (out, link)
}

/// A valid seal trailer of a `PARTITION` segment at `base` that records its
/// batches ending at `end`, before `next`, with `link`.
pub(crate) fn seal_trailer(base: Offset, end: u32, next: Offset, link: Link) -> [u8; SEAL_LEN] {
    SealTrailer::new(PARTITION, base, Position::new(end), next, link).encode()
}

/// Rewrites both checksums of a sealed index file's trailer after its
/// entries were changed, so the file passes every check but the ones on
/// what the entries say.
pub(crate) fn reseal_index(file: &mut [u8]) {
    let (entries, trailer) = file.split_at_mut(file.len() - TRAILER_LEN);
    trailer[12..16].copy_from_slice(&crc32c::crc32c(entries).to_le_bytes());
    let crc = crc32c::crc32c(&trailer[..60]);
    trailer[60..64].copy_from_slice(&crc.to_le_bytes());
}

/// The lookups active and sealed segments share.
pub(crate) trait Lookups {
    async fn find_offset(&mut self, offset: Offset) -> Result<Option<BatchLocation>, StorageError>;
    async fn find_time(&mut self, ts: i64) -> Result<Option<BatchLocation>, StorageError>;
    async fn read(
        &mut self,
        from: Position,
        max: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError>;
}

impl<F: File> Lookups for ActiveSegment<F> {
    async fn find_offset(&mut self, offset: Offset) -> Result<Option<BatchLocation>, StorageError> {
        ActiveSegment::find_offset(self, offset).await
    }
    async fn find_time(&mut self, ts: i64) -> Result<Option<BatchLocation>, StorageError> {
        ActiveSegment::find_time(self, ts).await
    }
    async fn read(
        &mut self,
        from: Position,
        max: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        ActiveSegment::read(self, from, max, out).await
    }
}

impl<F: File> Lookups for SealedSegment<F> {
    async fn find_offset(&mut self, offset: Offset) -> Result<Option<BatchLocation>, StorageError> {
        SealedSegment::find_offset(self, offset).await
    }
    async fn find_time(&mut self, ts: i64) -> Result<Option<BatchLocation>, StorageError> {
        SealedSegment::find_time(self, ts).await
    }
    async fn read(
        &mut self,
        from: Position,
        max: usize,
        out: &mut Vec<u8>,
    ) -> Result<ReadBatches, StorageError> {
        SealedSegment::read(self, from, max, out).await
    }
}

/// Checks every lookup a test can ask against a linear scan of `model`, and
/// that reads return exactly the model's bytes.
pub(crate) async fn check<L: Lookups>(segment: &mut L, base: Offset, model: &[Written]) {
    let next = model.last().map_or(base, |w| Offset::new(w.last.get() + 1));
    let first = base.get().saturating_sub(2);
    for offset in first..=next.get() + 2 {
        let offset = Offset::new(offset);
        let expected = model.iter().find(|w| w.base <= offset && offset <= w.last);
        let found = segment.find_offset(offset).await.unwrap();
        match (expected, found) {
            (None, None) => {}
            (Some(w), Some(found)) => {
                assert!(w.matches(&found), "offset {offset}: {found:?} vs {w:?}");
            }
            (e, f) => panic!("offset {offset}: expected {e:?}, found {f:?}"),
        }
    }
    let mut stamps: Vec<i64> = vec![i64::MIN, i64::MAX];
    for w in model {
        stamps.extend([
            w.max_timestamp_ms - 1,
            w.max_timestamp_ms,
            w.max_timestamp_ms + 1,
        ]);
    }
    for ts in stamps {
        let expected = model.iter().find(|w| w.max_timestamp_ms >= ts);
        let found = segment.find_time(ts).await.unwrap();
        match (expected, found) {
            (None, None) => {}
            (Some(w), Some(found)) => assert!(w.matches(&found), "time {ts}: {found:?} vs {w:?}"),
            (e, f) => panic!("time {ts}: expected {e:?}, found {f:?}"),
        }
    }
    let all: Vec<u8> = model.iter().flat_map(|w| w.bytes.iter().copied()).collect();
    let start = Position::new(u32::try_from(SEGMENT_HEADER_LEN).unwrap());
    let mut out = Vec::new();
    let read = segment.read(start, usize::MAX, &mut out).await.unwrap();
    assert_eq!(read.count, model.len());
    assert_eq!(out, all);
    // One batch at a time: a limit of one byte still returns a whole batch.
    let mut out = Vec::new();
    let mut from = start;
    for w in model {
        let read = segment.read(from, 1, &mut out).await.unwrap();
        assert_eq!((read.count, read.bytes), (1, w.bytes.len()));
        from = read.next;
    }
    assert_eq!(out, all);
    let read = segment.read(from, 1, &mut out).await.unwrap();
    assert_eq!(read.count, 0);
}

/// A batch as a producer sends it: no position, `records` records of
/// `value_len` bytes, the first at `first_ms` and each next `step_ms` later.
pub(crate) fn produced(records: usize, value_len: usize, first_ms: i64, step_ms: i64) -> Vec<u8> {
    produced_with(records, value_len, first_ms, step_ms, (-1, -1, -1))
}

/// As [`produced`], from a producer: its ID, epoch and first sequence.
pub(crate) fn produced_by(records: usize, value_len: usize, producer: (i64, i16, i32)) -> Vec<u8> {
    produced_with(records, value_len, 1_000, 1, producer)
}

fn produced_with(
    records: usize,
    value_len: usize,
    first_ms: i64,
    step_ms: i64,
    (producer_id, producer_epoch, base_sequence): (i64, i16, i32),
) -> Vec<u8> {
    assert!(records > 0);
    let value: Vec<u8> = (0..value_len)
        .map(|i| u8::try_from((i * 7 + records) % 251).unwrap())
        .collect();
    let records_vec: Vec<Record<'_>> = (0..records)
        .map(|i| Record {
            attributes: 0,
            timestamp_delta: step_ms * i64::try_from(i).unwrap(),
            offset_delta: i32::try_from(i).unwrap(),
            key: None,
            value: Some(&value),
            headers: &[],
        })
        .collect();
    let last = step_ms * i64::try_from(records - 1).unwrap();
    let info = BatchInfo {
        base_offset: Offset::ZERO,
        term: Term::ZERO,
        prev_link: Link::new(0),
        partition_uid: PARTITION,
        attributes: Attributes::default(),
        last_offset_delta: i32::try_from(records - 1).unwrap(),
        base_timestamp: first_ms,
        max_timestamp: first_ms + last.max(0),
        producer_id,
        producer_epoch,
        base_sequence,
    };
    let mut out = Vec::new();
    BatchEncoder::new()
        .encode(&info, &records_vec, &mut out)
        .unwrap();
    out
}
