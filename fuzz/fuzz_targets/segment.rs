// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Opens segments whose files hold arbitrary bytes, as after a crash or a
//! bad disk. Opening and every lookup and read must return an answer or an
//! error, never panic, and every answer must be one the segment really holds.
//!
//! The first byte picks a mode. In even modes the rest of the input becomes
//! the log and its two index files as they are, the log ending with a seal
//! trailer the harness writes or with none. In odd modes the input describes
//! batches, which a real active segment writes and seals; then some bytes of
//! the three files are changed, or the log is cut back to a batch boundary
//! and given a forged seal trailer, before the segment is opened again.
//! Every lookup that succeeds must then agree with what was written: a batch
//! that was written is never reported missing.

#![no_main]

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, OpenMode};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    ActiveSegment, BatchLocation, FileKind, Position, SEGMENT_HEADER_LEN, SealTrailer,
    SealedSegment, SegmentConfig, SegmentHeader, StorageError, file_name,
};
use libfuzzer_sys::fuzz_target;

const PARTITION: PartitionUid = PartitionUid::new(0x0078);
const DIR: &str = "p";
const KINDS: [FileKind; 3] = [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex];

/// Reads the input from the front; past its end every read is zero.
struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let Some((&first, rest)) = self.0.split_first() else {
            return 0;
        };
        self.0 = rest;
        first
    }

    fn u16(&mut self) -> u16 {
        u16::from_le_bytes([self.byte(), self.byte()])
    }

    fn u32(&mut self) -> u32 {
        u32::from_le_bytes([self.byte(), self.byte(), self.byte(), self.byte()])
    }

    fn u64(&mut self) -> u64 {
        u64::from(self.u32()) | u64::from(self.u32()) << 32
    }

    fn take(&mut self, len: usize) -> &[u8] {
        let (taken, rest) = self.0.split_at(len.min(self.0.len()));
        self.0 = rest;
        taken
    }
}

/// A batch as written, which a lookup may return.
struct Written {
    position: Position,
    base_offset: Offset,
    last_offset: Offset,
    max_timestamp_ms: i64,
    bytes: Vec<u8>,
}

impl Written {
    fn holds(&self, offset: u64) -> bool {
        self.base_offset.get() <= offset && offset <= self.last_offset.get()
    }

    fn is(&self, found: &BatchLocation) -> bool {
        found.position == self.position
            && found.len as usize == self.bytes.len()
            && found.base_offset == self.base_offset
            && found.last_offset == self.last_offset
            && found.max_timestamp_ms == self.max_timestamp_ms
    }
}

#[track_caller]
fn agree(found: Option<BatchLocation>, expected: Option<&Written>, what: &str) {
    match (found, expected) {
        (None, None) => {}
        (Some(found), Some(w)) => assert!(w.is(&found), "{what}: found {found:?}"),
        (found, expected) => panic!(
            "{what}: found {found:?}, expected {:?}",
            expected.map(|w| w.position)
        ),
    }
}

fn config(input: &mut Input<'_>) -> SegmentConfig {
    let mut config = SegmentConfig::DEFAULT;
    config.index_interval_bytes = 1 + u32::from(input.u16() % 8192);
    config.block_bytes = 512 << (input.byte() % 4);
    config.write_buffer_bytes = 4096 << (input.byte() % 4);
    config.preallocate_bytes = u32::from(input.u16()) * 16;
    config
}

async fn put(fs: &MemFs, kind: FileKind, offset: Offset, bytes: &[u8]) {
    let path = Path::new(DIR).join(file_name(offset, kind));
    let file = fs.open(&path, OpenMode::Create).await.unwrap();
    file.set_len(0).await.unwrap();
    if !bytes.is_empty() {
        file.write_at(bytes.to_vec(), 0).await.0.unwrap();
    }
}

async fn change(fs: &MemFs, kind: FileKind, offset: Offset, at: u32, xor: u8, cut: bool) {
    let path = Path::new(DIR).join(file_name(offset, kind));
    let file = fs.open(&path, OpenMode::Existing).await.unwrap();
    let len = file.size().await.unwrap();
    if len == 0 {
        return;
    }
    let at = u64::from(at) % len;
    if cut {
        file.set_len(at).await.unwrap();
        return;
    }
    let (read, buf) = file.read_at(Vec::with_capacity(1), at).await;
    assert_eq!(read.unwrap(), 1);
    file.write_at(vec![buf[0] ^ xor.max(1)], at)
        .await
        .0
        .unwrap();
}

/// Asks the segment everything a reader would ask, checking each answer
/// against `written` when it is known. Errors are allowed; wrong answers
/// and panics are not.
async fn ask<F: File>(segment: &mut SealedSegment<F>, written: Option<&[Written]>, base: Offset) {
    let next = segment.next_offset();
    let mut offsets = vec![0, base.get(), next.get(), u64::MAX];
    offsets.extend((0..64).map(|i| base.get().saturating_add(i)));
    for offset in offsets {
        let Ok(found) = segment.find_offset(Offset::new(offset)).await else {
            continue;
        };
        if let Some(written) = written {
            let expected = written.iter().find(|w| w.holds(offset));
            agree(found, expected, &format!("offset {offset}"));
        } else if let Some(found) = found {
            assert!(found.base_offset.get() <= offset && offset <= found.last_offset.get());
            assert!(found.last_offset < next);
        }
    }
    let mut stamps = vec![i64::MIN, -1, 0, 1, i64::MAX];
    if let Some(written) = written {
        stamps.extend(written.iter().flat_map(|w| {
            let t = w.max_timestamp_ms;
            [t.saturating_sub(1), t, t.saturating_add(1)]
        }));
    }
    for ts in stamps {
        let Ok(found) = segment.find_time(ts).await else {
            continue;
        };
        if let Some(written) = written {
            let expected = written.iter().find(|w| w.max_timestamp_ms >= ts);
            agree(found, expected, &format!("time {ts}"));
        } else if let Some(found) = found {
            assert!(found.max_timestamp_ms >= ts);
        }
    }
    let mut from = Position::new(u32::try_from(SEGMENT_HEADER_LEN).unwrap());
    let mut out = Vec::new();
    let mut count = 0;
    loop {
        let before = out.len();
        let Ok(read) = segment.read(from, 1, &mut out).await else {
            assert_eq!(out.len(), before, "a failed read adds nothing");
            return;
        };
        if read.count == 0 {
            break;
        }
        assert_eq!(
            read.count, 1,
            "a one-byte limit still returns one whole batch"
        );
        assert!(read.next > from);
        if let Some(written) = written {
            assert_eq!(out[before..], written[count].bytes);
        }
        count += 1;
        from = read.next;
    }
    if let Some(written) = written {
        assert_eq!(count, written.len());
    }
}

async fn raw(fs: &MemFs, mut input: Input<'_>) {
    let config = config(&mut input);
    let base = Offset::new(u64::from(input.byte()));
    let mut log = Vec::new();
    for kind in KINDS {
        let len = usize::from(input.u16());
        let bytes = input.take(len).to_vec();
        put(fs, kind, base, &bytes).await;
        if kind == FileKind::Log {
            log = bytes;
        }
    }
    // Read last, so inputs from before seal trailers keep their meaning.
    let seal = input.byte();
    if seal % 3 != 0 {
        // A valid trailer gets the bytes before it read as batches; one that
        // records no batch lets a log without any open.
        let (next, link) = if seal % 3 == 1 {
            (base, Link::genesis(PARTITION))
        } else {
            (Offset::new(input.u64()), Link::new(input.u64()))
        };
        let end = Position::new(u32::try_from(log.len()).unwrap());
        log.extend_from_slice(&SealTrailer::new(PARTITION, base, end, next, link).encode());
        put(fs, FileKind::Log, base, &log).await;
    }
    if let Ok(mut segment) = SealedSegment::open(fs, Path::new(DIR), PARTITION, base, config).await
    {
        ask(&mut segment, None, base).await;
    }
}

async fn written(fs: &MemFs, mut input: Input<'_>) -> Result<(), StorageError> {
    let config = config(&mut input);
    let base = Offset::new(u64::from(input.u32()));
    let header = SegmentHeader::new(PARTITION, base, Link::genesis(PARTITION), 1);
    let mut segment = ActiveSegment::create(fs, Path::new(DIR), header, config).await?;
    let mut written = Vec::new();
    let mut term = 1;
    let value = [0x5a_u8; 512];
    for _ in 0..usize::from(input.byte() % 48) {
        let shape = input.byte();
        let records = 1 + usize::from(shape % 8);
        term += u64::from(shape >> 7);
        let max_timestamp = i64::from(input.u16()) - 1000;
        let value = &value[..usize::from(input.u16()) % value.len()];
        let records: Vec<Record<'_>> = (0..records)
            .map(|i| Record {
                attributes: 0,
                timestamp_delta: 0,
                offset_delta: i32::try_from(i).unwrap(),
                key: None,
                value: Some(value),
                headers: &[],
            })
            .collect();
        let info = BatchInfo {
            base_offset: segment.next_offset(),
            term: Term::new(term),
            prev_link: segment.last_link(),
            partition_uid: PARTITION,
            attributes: Attributes::default(),
            last_offset_delta: i32::try_from(records.len() - 1).unwrap(),
            base_timestamp: max_timestamp,
            max_timestamp,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
        };
        let mut bytes = Vec::new();
        BatchEncoder::new()
            .encode(&info, &records, &mut bytes)
            .unwrap();
        let appended = segment.append(&bytes).await?;
        written.push(Written {
            position: appended.position,
            base_offset: appended.base_offset,
            last_offset: appended.last_offset,
            max_timestamp_ms: max_timestamp,
            bytes,
        });
        match shape & 0b11_0000 {
            0b01_0000 => segment.flush().await?,
            0b10_0000 => segment.sync().await?,
            _ => {}
        }
    }
    let mut sealed = segment.seal().await?;
    let (next, last_link) = (sealed.next_offset(), sealed.last_link());
    ask(&mut sealed, Some(&written), base).await;
    drop(sealed);

    let mut log_changed = false;
    for _ in 0..usize::from(input.byte() % 4) {
        let what = input.byte();
        let kind = KINDS[usize::from(what % 3)];
        log_changed |= kind == FileKind::Log;
        change(fs, kind, base, input.u32(), input.byte(), what & 0x80 != 0).await;
    }
    // Read last, so inputs from before this change keep their meaning.
    let cut = input.byte();
    if cut & 1 != 0 && !written.is_empty() {
        // The log cut back to where a batch starts, which once opened as a
        // shorter segment, and perhaps sealed again there by a forger who
        // knows how the segment really ended.
        log_changed = true;
        let at = written[usize::from(cut >> 2) % written.len()].position;
        let path = Path::new(DIR).join(file_name(base, FileKind::Log));
        let log = fs.open(&path, OpenMode::Existing).await.unwrap();
        log.set_len(u64::from(at.get())).await.unwrap();
        if cut & 2 != 0 {
            let trailer = SealTrailer::new(PARTITION, base, at, next, last_link);
            log.write_at(trailer.encode().to_vec(), u64::from(at.get()))
                .await
                .0
                .unwrap();
        }
    }
    match SealedSegment::open(fs, Path::new(DIR), PARTITION, base, config).await {
        Ok(mut sealed) => {
            // Batches are found by their checksums, so a changed log can
            // only make lookups fail, never give wrong answers.
            ask(&mut sealed, Some(&written), base).await;
        }
        Err(err) => assert!(
            log_changed,
            "only a changed log stops a segment opening: {err}"
        ),
    }
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let mut input = Input(data);
    let fs = MemFs::new();
    block_on(async {
        // Whoever places partitions creates their directories, durably.
        fs.create_dir(Path::new(DIR)).await.unwrap();
        fs.sync_dir(Path::new("")).await.unwrap();
        if input.byte() % 2 == 0 {
            raw(&fs, input).await;
        } else {
            // Settings the fuzzer picks can be refused, and big batches
            // can fill a small segment; neither is a failure.
            let _ = written(&fs, input).await;
        }
    });
});
