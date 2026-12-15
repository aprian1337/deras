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
use deras_proto::batch::Link;
use deras_proto::{Offset, Term};
use deras_storage::{
    ActiveSegment, SEAL_LEN, SEAL_MAGIC, SealedSegment, SegmentConfig, SegmentHeader,
};
use support::{Chain, PARTITION, Spec, check};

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
        let log =
            std::fs::read(root.join(deras_storage::file_name(base, deras_storage::FileKind::Log)))
                .unwrap();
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
