// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Errors of the file system that are no part of normal life, such as a file
//! the node may not touch: each is returned with what was being done, and
//! never taken for a file that is not there or a disk that is full.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use core::num::NonZeroU64;
use std::io::ErrorKind;
use std::path::Path;

use deras_io::mem::block_on;
use deras_io::{File, Fs, Instant, OpenMode};
use deras_proto::Term;
use deras_storage::{
    LogConfig, MetaError, MetaLog, Partition, PartitionConfig, PartitionError, PartitionLog,
    ProducerConfig, Retention, StorageError, TailCache,
};
use support::faulty::{Faulty, Op};
use support::{PARTITION, produced, segment_cache};

const DIR: &str = "p";
const DENIED: ErrorKind = ErrorKind::PermissionDenied;

/// Small segments, so a few batches roll.
fn small() -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.block_bytes = 512;
    config.segment.write_buffer_bytes = 1024;
    config.segment.preallocate_bytes = 2048;
    config.segment.max_segment_bytes = 8 * 1024;
    config.segment.limits.max_batch_len = 4096;
    config
}

/// A log of a few segments on `fs`, in `cache`.
async fn log(fs: &Faulty, cache: &mut TailCache) -> PartitionLog<Faulty> {
    let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, small(), 0, cache)
        .await
        .unwrap();
    while log.segment_count() < 3 {
        append(&mut log, cache).await.unwrap();
    }
    log
}

async fn append(log: &mut PartitionLog<Faulty>, cache: &mut TailCache) -> Result<(), StorageError> {
    let mut batch = produced(1, 1000, 0, 0);
    log.append(&mut batch, Term::new(1), 0, cache).await?;
    log.commit(Instant::ZERO).await?;
    Ok(())
}

/// The operation that failed, if its error is `DENIED`.
fn denied(error: &StorageError) -> &'static str {
    match error {
        StorageError::Io { op, source } if source.kind() == DENIED => op,
        other => panic!("{other}"),
    }
}

#[test]
fn a_segment_file_that_cannot_be_removed_is_an_error() {
    // The log file goes first: if it stays, so does the segment.
    for (extension, left) in [("log", 3), ("idx", 2), ("tix", 2)] {
        block_on(async {
            let fs = Faulty::default();
            let mut cache = TailCache::new(1 << 16);
            let mut log = log(&fs, &mut cache).await;
            fs.fail_as(Op::Remove, extension, DENIED);
            let mut budget = deras_storage::IoBudget::DEFAULT;
            let error = log
                .retain(
                    &Retention::new(None, NonZeroU64::new(1)),
                    0,
                    Instant::ZERO,
                    &mut budget,
                )
                .await
                .unwrap_err();
            assert_eq!(denied(&error), "remove segment file", "{extension}");
            assert_eq!(log.segment_count(), left, "{extension}");
        });
    }
}

#[test]
fn a_segment_that_cannot_be_created_is_no_full_disk() {
    block_on(async {
        let fs = Faulty::default();
        let mut cache = TailCache::new(1 << 16);
        let mut log = log(&fs, &mut cache).await;
        let error = loop {
            // Only a roll opens a log file.
            fs.fail_as(Op::Open, "log", DENIED);
            if let Err(error) = append(&mut log, &mut cache).await {
                break error;
            }
        };
        assert_eq!(denied(&error), "create log");
    });
}

#[test]
fn a_file_that_cannot_grow_for_lack_of_space_is_a_full_disk() {
    block_on(async {
        let fs = Faulty::default();
        let mut cache = TailCache::new(1 << 16);
        let mut log = log(&fs, &mut cache).await;
        let from = log.next_offset();
        let error = loop {
            fs.fail_as(Op::SetLen, "log", ErrorKind::StorageFull);
            if let Err(error) = append(&mut log, &mut cache).await {
                break error;
            }
            assert!(log.segment_count() < 5, "it grows once a segment");
        };
        let StorageError::DiskFull { discarded_from, .. } = &error else {
            panic!("{error}");
        };
        let next = log.next_offset();
        assert_eq!(*discarded_from, Some(next));
        assert!(next >= from);
        let said = format!("; batches from offset {next} on were discarded");
        assert!(error.to_string().ends_with(&said), "{error}");
        append(&mut log, &mut cache).await.unwrap();
        assert_eq!(log.next_offset(), next.next().unwrap());
    });
}

fn meta_denied(result: Result<impl Sized, MetaError>) -> &'static str {
    match result {
        Err(MetaError::Io { op, source }) if source.kind() == DENIED => op,
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("the error was passed over"),
    }
}

#[test]
fn a_metadata_copy_that_cannot_be_opened_is_not_a_missing_one() {
    block_on(async {
        for copy in ["0", "1"] {
            let fs = Faulty::default();
            let mut log = MetaLog::create(fs.clone(), DIR).await.unwrap();
            log.append(b"one").await.unwrap();
            drop(log);
            fs.fail(Op::Open, copy);
            let opened = MetaLog::open(fs.clone(), DIR).await;
            assert_eq!(meta_denied(opened), "open metadata log");
            let (_, replay) = MetaLog::open(fs, DIR).await.unwrap();
            assert_eq!(replay.entries, [b"one"]);
        }
    });
}

#[test]
fn a_stale_metadata_copy_that_cannot_be_opened_again_is_said() {
    block_on(async {
        let fs = Faulty::default();
        let mut log = MetaLog::create(fs.clone(), DIR).await.unwrap();
        log.append(b"one").await.unwrap();
        drop(log);
        // The second copy lost the record: it is opened once to be read and
        // again to be written.
        let copy = Path::new(DIR).join("meta.1");
        let file = fs.mem.open(&copy, OpenMode::Existing).await.unwrap();
        let len = file.size().await.unwrap();
        file.set_len(len - 1).await.unwrap();
        fs.fail(Op::Open, "1");
        fs.plan.borrow_mut().after = 1;
        let opened = MetaLog::open(fs.clone(), DIR).await;
        assert_eq!(meta_denied(opened), "open metadata log");
        let (_, replay) = MetaLog::open(fs, DIR).await.unwrap();
        assert_eq!(replay.entries, [b"one"]);
    });
}

#[test]
fn what_a_compaction_left_is_removed_or_said() {
    block_on(async {
        let fs = Faulty::default();
        drop(MetaLog::create(fs.clone(), DIR).await.unwrap());
        let left = Path::new(DIR).join("meta.1.tmp");
        fs.mem.open(&left, OpenMode::Create).await.unwrap();
        fs.fail_as(Op::Remove, "tmp", DENIED);
        let opened = MetaLog::open(fs.clone(), DIR).await;
        assert_eq!(meta_denied(opened), "remove metadata snapshot");
        drop(MetaLog::open(fs.clone(), DIR).await.unwrap());
        let names = fs.mem.list(Path::new(DIR)).await.unwrap();
        assert_eq!(names, ["meta.0", "meta.1"]);
    });
}

async fn open(fs: &Faulty, cache: &mut TailCache) -> Result<Partition<Faulty>, PartitionError> {
    let config = PartitionConfig::new(small(), ProducerConfig::DEFAULT);
    let now = Instant::ZERO;
    let mut segments = segment_cache(16);
    Partition::open(
        fs.clone(),
        DIR,
        PARTITION,
        config,
        0,
        now,
        cache,
        &mut segments,
    )
    .await
    .map(|(partition, _)| partition)
}

#[test]
fn a_snapshot_directory_that_cannot_be_read_or_created_is_an_error() {
    block_on(async {
        let fs = Faulty::default();
        let mut cache = TailCache::new(1 << 16);
        let config = PartitionConfig::new(small(), ProducerConfig::DEFAULT);
        let partition = Partition::create(fs.clone(), DIR, PARTITION, config, 0, &mut cache).await;
        // The last step of a close creates it.
        fs.fail_as(Op::CreateDir, "snapshot", DENIED);
        let closed = partition.unwrap().close(Instant::ZERO, &mut cache).await;
        let Err(PartitionError::Storage(error)) = closed else {
            panic!("{closed:?}");
        };
        assert_eq!(denied(&error), "write snapshot");
        let partition = open(&fs, &mut cache).await.unwrap();
        partition.close(Instant::ZERO, &mut cache).await.unwrap();
        fs.fail_as(Op::List, "snapshot", DENIED);
        let opened = open(&fs, &mut cache).await;
        let Err(PartitionError::Storage(error)) = opened else {
            panic!("{opened:?}");
        };
        assert_eq!(denied(&error), "list snapshots");
    });
}
