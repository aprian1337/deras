// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The same segment code on real files, through the compio driver: polling
//! everywhere, and `io_uring` on Linux.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

mod support;

use std::path::{Path, PathBuf};

use deras_io::compio::{CompioFs, Driver, runtime};
use deras_io::{File as _, Fs as _, Instant};
use deras_proto::batch::Link;
use deras_proto::{Offset, Term};
use deras_storage::{
    ActiveSegment, FileKind, LogConfig, PartitionLog, SEAL_LEN, SEAL_MAGIC, SealedSegment,
    SegmentCache, SegmentCacheConfig, SegmentConfig, SegmentHeader, TailCache, file_name,
};
use support::{Chain, PARTITION, Spec, check, produced};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("deras-storage-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Appends, flushes, syncs, seals, reopens and rolls a segment on `driver`,
/// checking lookups against a linear scan at each step.
fn round_trip(driver: Driver, name: &str) {
    let root = temp_dir(name);
    let rt = runtime(driver).unwrap();
    rt.block_on(async {
        let fs = CompioFs::new(&root);
        let mut config = SegmentConfig::default();
        config.write_buffer_bytes = 64 * 1024;
        config.preallocate_bytes = 256 * 1024;
        let base = Offset::new(1 << 33);
        let header = SegmentHeader::new(PARTITION, base, Link::genesis(PARTITION), 0);
        let mut segment = ActiveSegment::create(&fs, Path::new(""), header, config)
            .await
            .unwrap();
        let mut chain = Chain::new(base, Link::genesis(PARTITION));
        let mut model = Vec::new();
        for i in 0..400_i64 {
            let records = usize::try_from(1 + i % 7).unwrap();
            let value_len = usize::try_from((i * 37) % 3000).unwrap();
            let spec = Spec {
                records,
                value_len,
                max_timestamp_ms: 1_700_000_000_000 + i * 10 - (i % 5) * 25,
                term: Term::new(2),
            };
            let written = chain.next(spec);
            segment.append(&written.bytes).await.unwrap();
            model.push(written);
            if i % 50 == 49 {
                segment.sync().await.unwrap();
                check(&mut segment, base, &model).await;
            }
        }
        segment.sync().await.unwrap();
        let (mut sealed, next) = segment.roll(&fs, Path::new(""), 1).await.unwrap();
        check(&mut sealed, base, &model).await;
        assert_eq!(next.header().base_offset, chain.next);
        drop((sealed, next));
        let log = std::fs::read(root.join(file_name(base, FileKind::Log))).unwrap();
        let last = model.last().unwrap();
        let end = last.position as usize + last.bytes.len();
        assert_eq!(
            log.len(),
            end + SEAL_LEN,
            "sealing cuts the preallocated tail after the seal trailer"
        );
        assert_eq!(
            log[end..end + 4],
            SEAL_MAGIC,
            "the trailer follows the last batch"
        );
        let mut opened = SealedSegment::open(&fs, Path::new(""), PARTITION, base, config)
            .await
            .unwrap();
        assert!(!opened.index_rebuilt());
        check(&mut opened, base, &model).await;
    });
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn segments_work_on_the_polling_driver() {
    round_trip(Driver::Polling, "polling");
}

/// Runs where `io_uring` is available. CI sets `DERAS_REQUIRE_IO_URING=1` on
/// Linux so that a runner without `io_uring` fails instead of skipping.
#[cfg(target_os = "linux")]
#[test]
#[expect(
    clippy::print_stderr,
    reason = "the skip must be visible in the test output"
)]
fn segments_work_on_io_uring() {
    let required = std::env::var("DERAS_REQUIRE_IO_URING").is_ok_and(|v| v == "1");
    if let Err(e) = runtime(Driver::IoUring) {
        assert!(!required, "io_uring is required but unavailable: {e}");
        eprintln!("skipping: io_uring unavailable here ({e})");
        return;
    }
    round_trip(Driver::IoUring, "io-uring");
}

/// Runs a partition log on real files: appends that roll segments, group
/// commits, a reopen that reads every batch back, and recovery from a torn
/// write after the last batch (issue #79).
fn log_round_trip(driver: Driver, name: &str) {
    for buffered in [false, true] {
        log_round_trip_through(driver, name, buffered);
    }
}

fn log_round_trip_through(driver: Driver, name: &str, buffered: bool) {
    let root = temp_dir(name);
    let rt = runtime(driver).unwrap();
    rt.block_on(async {
        let mut fs = CompioFs::new(&root);
        if buffered {
            fs = fs.buffered();
        }
        // The partition's directory exists before its log is created.
        std::fs::create_dir(root.join("p")).unwrap();
        let mut config = LogConfig::default();
        config.segment.write_buffer_bytes = 64 * 1024;
        config.segment.preallocate_bytes = 128 * 1024;
        config.segment.max_segment_bytes = 256 * 1024;
        config.segment.limits.max_batch_len = 64 * 1024;
        let mut cache = TailCache::new(1 << 20);
        let mut log = PartitionLog::create(fs.clone(), "p", PARTITION, config, 0, &mut cache)
            .await
            .unwrap();
        let mut batches = Vec::new();
        for i in 0..600_usize {
            let mut batch = produced(
                1 + i % 5,
                (i * 53) % 2000,
                1_000 + 10 * i64::try_from(i).unwrap(),
                1,
            );
            log.append(&mut batch, Term::new(1), 0, &mut cache)
                .await
                .unwrap();
            batches.push(batch);
            if i % 8 == 7 {
                log.commit(Instant::ZERO).await.unwrap();
            }
        }
        log.commit(Instant::ZERO).await.unwrap();
        assert!(log.segment_count() > 3, "the appends rolled segments");
        // The file system says itself whether it has direct I/O.
        let name = file_name(log.start_offset(), FileKind::Log);
        let file = fs.open_direct(&Path::new("p").join(name)).await.unwrap();
        assert_eq!(log.writes_directly(), file.is_direct());
        assert!(!(buffered && file.is_direct()));
        let next = log.next_offset();
        log.close(&mut cache).await.unwrap();

        // Bytes of a write the crash tore, past the preallocated space.
        let mut logs: Vec<_> = std::fs::read_dir(root.join("p"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "log"))
            .collect();
        logs.sort();
        let newest = logs.last().unwrap();
        let mut bytes = std::fs::read(newest).unwrap();
        bytes.extend_from_slice(&[0xa5; 300]);
        std::fs::write(newest, bytes).unwrap();

        let (mut log, recovery) =
            PartitionLog::open(fs.clone(), "p", PARTITION, config, 0, &mut cache)
                .await
                .unwrap();
        // The preallocated zeros after the last batch go too.
        assert!(recovery.active.unwrap().cut_bytes >= 300);
        assert_eq!(log.next_offset(), next);
        // Read everything twice through a segment cache large enough for
        // the whole log: the first pass reads the files, the second only
        // memory. The log was reopened, so the tail cache holds nothing.
        let mut segments = SegmentCache::new(SegmentCacheConfig::default()).unwrap();
        for pass in 0..2 {
            let before = segments.stats();
            let mut out = Vec::new();
            let mut from = Offset::ZERO;
            while from < next {
                from = log
                    .read(from, 64 * 1024, &mut out, &mut cache, &mut segments)
                    .await
                    .unwrap()
                    .next_offset;
            }
            assert_eq!(out, batches.concat(), "pass {pass}");
            let after = segments.stats();
            if pass == 0 {
                assert!(after.reads > 0, "the first pass reads the files");
            } else {
                assert_eq!(
                    after.reads, before.reads,
                    "the second pass reads memory only"
                );
                assert!(after.hits > before.hits);
            }
        }
        assert_eq!(
            log.offset_for_time(1_005).await.unwrap(),
            Some(Offset::new(1))
        );
        log.close(&mut cache).await.unwrap();
    });
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn partition_logs_work_on_the_polling_driver() {
    log_round_trip(Driver::Polling, "log-polling");
}

/// Runs where `io_uring` is available, as for segments.
#[cfg(target_os = "linux")]
#[test]
#[expect(
    clippy::print_stderr,
    reason = "the skip must be visible in the test output"
)]
fn partition_logs_work_on_io_uring() {
    let required = std::env::var("DERAS_REQUIRE_IO_URING").is_ok_and(|v| v == "1");
    if let Err(e) = runtime(Driver::IoUring) {
        assert!(!required, "io_uring is required but unavailable: {e}");
        eprintln!("skipping: io_uring unavailable here ({e})");
        return;
    }
    log_round_trip(Driver::IoUring, "log-io-uring");
}
