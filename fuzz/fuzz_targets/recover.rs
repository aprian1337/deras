// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Opens partition logs whose files hold arbitrary or damaged bytes, as
//! after a crash or a bad disk (issue #79). Opening, reading, and appending
//! must return an answer or an error, never panic, and every batch a read
//! returns must be one the log really holds.
//!
//! The first byte picks a mode. In even modes the rest of the input becomes
//! the files of up to three segments as they are. In odd modes the input
//! describes appends, commits, and a crash that keeps some writes, tears
//! others, and then changes some bytes; the log opened again must hold a
//! prefix of what was appended, and every read must agree with it. Along
//! the way the disk may fill up: a refused write must leave the log whole,
//! discard only uncommitted batches, and the log must still open after the
//! crash, on the full disk.

#![no_main]

use core::num::NonZeroU32;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, Instant, OpenMode};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    FileKind, FsyncPolicy, LogConfig, PartitionLog, SegmentCache, SegmentCacheConfig, StorageError,
    TailCache, file_name,
};
use libfuzzer_sys::fuzz_target;

const PARTITION: PartitionUid = PartitionUid::new(0x0079);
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

    fn take(&mut self, len: usize) -> &[u8] {
        let (taken, rest) = self.0.split_at(len.min(self.0.len()));
        self.0 = rest;
        taken
    }
}

fn config(input: &mut Input<'_>) -> LogConfig {
    let mut config = LogConfig::default();
    let block = 512 << (input.byte() % 4);
    config.segment.block_bytes = block;
    config.segment.index_interval_bytes = 1 + u32::from(input.u16() % 8192);
    config.segment.write_buffer_bytes = block * (1 + u32::from(input.byte() % 8));
    config.segment.preallocate_bytes = block * u32::from(input.byte() % 16);
    config.segment.limits.max_batch_len = 8 * 1024;
    config.segment.max_segment_bytes = 16 * 1024 << (input.byte() % 4);
    config.segment_ms = 1 + u64::from(input.u16());
    config.fsync = match input.byte() % 4 {
        0 => FsyncPolicy::None,
        1 => FsyncPolicy::Interval {
            interval_ms: NonZeroU32::MIN.saturating_add(u32::from(input.byte())),
        },
        _ => FsyncPolicy::PerBatch,
    };
    config
}

fn batch(records: usize, value_len: usize, first_ms: i64) -> Vec<u8> {
    let value = vec![0x5a_u8; value_len];
    let list: Vec<Record<'_>> = (0..records)
        .map(|i| Record {
            attributes: 0,
            timestamp_delta: i64::try_from(i).unwrap(),
            offset_delta: i32::try_from(i).unwrap(),
            key: None,
            value: Some(&value),
            headers: &[],
        })
        .collect();
    let last = i32::try_from(records - 1).unwrap();
    let info = BatchInfo {
        base_offset: Offset::ZERO,
        term: Term::ZERO,
        prev_link: Link::new(0),
        partition_uid: PARTITION,
        attributes: Attributes::default(),
        last_offset_delta: last,
        base_timestamp: first_ms,
        max_timestamp: first_ms + i64::from(last),
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };
    let mut out = Vec::new();
    BatchEncoder::new().encode(&info, &list, &mut out).unwrap();
    out
}

/// Reads the whole log in small steps. With `held`, every batch read must
/// be the held batch at that place; reads may fail on damaged files.
async fn read_all(log: &mut PartitionLog<MemFs>, cache: &mut TailCache, held: Option<&[Vec<u8>]>) {
    let committed = log.committed_offset();
    let mut from = log.start_offset();
    let mut out = Vec::new();
    let mut count = 0;
    // A small segment cache, so reads both hit and evict.
    let mut config = SegmentCacheConfig::default();
    config.capacity_bytes = 8 * 4096;
    config.block_bytes = 4096;
    config.read_bytes = 4 * 4096;
    config.read_ahead_bytes = 4096;
    let mut segments = SegmentCache::new(config).unwrap();
    while from < committed {
        let before = out.len();
        let Ok(read) = log.read(from, 1, &mut out, cache, &mut segments).await else {
            return;
        };
        assert_eq!(read.count, 1, "a one-byte limit returns one whole batch");
        assert!(read.next_offset > from && read.next_offset <= committed);
        if let Some(held) = held {
            assert_eq!(out[before..], held[count], "batch {count}");
        }
        count += 1;
        from = read.next_offset;
    }
    if let Some(held) = held {
        assert_eq!(count, held.len());
    }
    let past = log
        .read(Offset::new(committed.get() + 1), 1, &mut out, cache, &mut segments)
        .await;
    assert!(past.is_err(), "nothing is read past the committed offset");
    for ts in [i64::MIN, 0, 1_000, 1_100, i64::MAX] {
        if let Ok(Some(found)) = log.offset_for_time(ts).await {
            assert!(found < committed);
        }
    }
}

async fn raw(fs: &MemFs, mut input: Input<'_>) {
    let config = config(&mut input);
    let mut base = 0_u64;
    for _ in 0..1 + input.byte() % 3 {
        for kind in KINDS {
            let len = usize::from(input.u16());
            let bytes = input.take(len).to_vec();
            let path = Path::new(DIR).join(file_name(Offset::new(base), kind));
            let file = fs.open(&path, OpenMode::Create).await.unwrap();
            if !bytes.is_empty() {
                file.write_at(bytes, 0).await.0.unwrap();
            }
        }
        base += u64::from(input.byte());
    }
    let mut cache = TailCache::new(4096);
    if let Ok((mut log, _)) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await {
        read_all(&mut log, &mut cache, None).await;
        // An opened log takes appends that survive a crash after commit.
        let mut bytes = batch(2, 10, 5_000);
        if log.append(&mut bytes, Term::new(1), 0, &mut cache).await.is_ok()
            && log.commit(Instant::ZERO).await.is_ok()
            && log.close(&mut cache).await.is_ok()
        {
            fs.crash();
            let (log, _) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
            assert!(log.next_offset().get() >= 2);
        }
    }
}

/// A full disk refused a write: the log is still whole, and the batches it
/// discarded leave the model too.
fn discard(log: &PartitionLog<MemFs>, err: StorageError, held: &mut Vec<Vec<u8>>, counts: &mut Vec<u64>) {
    let StorageError::DiskFull { discarded_from, .. } = err else {
        panic!("a retryable error is a full disk: {err}");
    };
    assert!(!log.is_poisoned(), "a full disk never poisons the log");
    if let Some(from) = discarded_from {
        assert!(from >= log.committed_offset(), "nothing committed is discarded");
        let mut end = 0;
        let keep = counts
            .iter()
            .take_while(|&&records| {
                end += records;
                end <= from.get()
            })
            .count();
        held.truncate(keep);
        counts.truncate(keep);
        assert_eq!(counts.iter().sum::<u64>(), from.get(), "discarded at a batch boundary");
    }
    assert_eq!(log.next_offset().get(), counts.iter().sum::<u64>());
}

async fn written(fs: &MemFs, mut input: Input<'_>) {
    let config = config(&mut input);
    let mut cache = TailCache::new(usize::from(input.u16()));
    let Ok(mut log) = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await
    else {
        return;
    };
    let mut held = Vec::new();
    let mut counts = Vec::new();
    let mut durable = 0;
    let mut wall_ms = 0_i64;
    let mut first_ms = 1_000;
    let mut capacity = None;
    for _ in 0..input.byte() % 64 {
        let shape = input.byte();
        let records = 1 + usize::from(shape % 8);
        let mut bytes = batch(records, usize::from(input.u16()) % 1024, first_ms);
        first_ms += i64::try_from(records).unwrap();
        wall_ms += i64::from(input.byte());
        // Something else on the disk takes all but a few bytes, or
        // retention frees space (issue #81).
        match shape & 0b0110_0000 {
            0b0100_0000 => capacity = Some(fs.used_bytes() + u64::from(input.u16() % 4096)),
            0b0010_0000 => capacity = None,
            _ => {}
        }
        fs.set_capacity(capacity);
        match log.append(&mut bytes, Term::new(1), wall_ms, &mut cache).await {
            Ok(_) => {
                held.push(bytes);
                counts.push(u64::try_from(records).unwrap());
            }
            Err(err) if err.is_retryable() => discard(&log, err, &mut held, &mut counts),
            Err(_) => break,
        }
        if shape & 0x80 != 0 {
            let now = Instant::from_nanos(u64::try_from(wall_ms).unwrap() * 1_000_000);
            if let Err(err) = log.commit(now).await {
                assert!(err.is_retryable(), "only a full disk fails a commit here: {err}");
                discard(&log, err, &mut held, &mut counts);
            }
        }
        durable = log.durable_offset().get();
    }
    drop(log);

    // A crash keeps each changed block, and the new size, as the input says.
    let mut keep = input.u32();
    let mut bits = 32;
    let block = usize::try_from(config.segment.block_bytes).unwrap();
    fs.crash_with(block, || {
        if bits == 0 {
            keep = 0x9e37_79b9;
            bits = 32;
        }
        bits -= 1;
        keep >> bits & 1 == 1
    });

    // Then the disk may change some bytes of the newest segment's log,
    // which takes no space.
    fs.set_capacity(None);
    let mut flipped = false;
    let newest = fs.list(Path::new(DIR)).await.unwrap().into_iter().rev().find(|name| {
        name.to_str().is_some_and(|n| n.ends_with(".log"))
    });
    if let Some(newest) = newest {
        let file = fs.open(&Path::new(DIR).join(newest), OpenMode::Existing).await.unwrap();
        let len = file.size().await.unwrap();
        for _ in 0..input.byte() % 3 {
            if len == 0 {
                break;
            }
            let at = u64::from(input.u32()) % len;
            let xor = input.byte().max(1);
            let (read, buf) = file.read_at(Vec::with_capacity(1), at).await;
            assert_eq!(read.unwrap(), 1);
            file.write_at(vec![buf[0] ^ xor], at).await.0.unwrap();
            flipped = true;
        }
    }

    // The log opens on a disk that is still full.
    fs.set_capacity(capacity.map(|c| c.max(fs.used_bytes())));
    let Ok((mut log, _)) = PartitionLog::open(fs.clone(), DIR, PARTITION, config, wall_ms, &mut cache).await
    else {
        assert!(flipped, "an undamaged log always opens after a crash");
        return;
    };
    let next = log.next_offset().get();
    // The log holds a whole-batch prefix of what was appended; a flipped
    // byte in synced data may cut it shorter, nothing else may.
    let mut end = 0;
    let kept = counts
        .iter()
        .take_while(|&&records| {
            if end + records > next {
                return false;
            }
            end += records;
            true
        })
        .count();
    assert_eq!(end, next, "recovery ends where a batch ends");
    assert!(flipped || next >= durable, "synced batches survive: {next} < {durable}");
    held.truncate(kept);
    read_all(&mut log, &mut cache, Some(&held)).await;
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
            written(&fs, input).await;
        }
    });
});
