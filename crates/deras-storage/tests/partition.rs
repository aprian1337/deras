// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition with idempotent producers: retries answered with the
//! offsets first written, the producer state kept across a clean stop and
//! a crash, and snapshots that are damaged or do not fit the log passed
//! over.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

mod support;

use core::time::Duration;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, Instant, OpenMode};
use deras_proto::api::{ProducerEpoch, ProducerId, ProducerIdentity, Sequence};
use deras_proto::batch::BatchError;
use deras_proto::error::ErrorCode;
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    AppendError, LogConfig, Partition, PartitionConfig, PartitionError, Produced, ProducerConfig,
    ProducerEntry, ProducerError, ProducerSnapshot, StorageError, TailCache, WrittenBatch,
    snapshot_dir,
};
use support::{PARTITION, partition_fs, produced, produced_by, segment_cache};

const DIR: &str = "p";
const T1: Term = Term::new(1);

/// Small segments, so a few batches roll.
fn small() -> LogConfig {
    let mut config = LogConfig::default();
    config.segment.index_interval_bytes = 300;
    config.segment.block_bytes = 512;
    config.segment.write_buffer_bytes = 1024;
    config.segment.preallocate_bytes = 2048;
    config.segment.max_segment_bytes = 12 * 1024;
    config.segment.limits.max_batch_len = 4096;
    config
}

fn at_ms(ms: u64) -> Instant {
    Instant::ZERO.saturating_add(Duration::from_millis(ms))
}

fn written(first: u32, last: u32, base: u64, last_offset: u64) -> WrittenBatch {
    WrittenBatch::new(
        Sequence::new(first).unwrap(),
        Sequence::new(last).unwrap(),
        Offset::new(base),
        Offset::new(last_offset),
    )
}

async fn create(fs: &MemFs, cache: &mut TailCache) -> Partition<MemFs> {
    Partition::create(
        fs.clone(),
        DIR,
        PARTITION,
        PartitionConfig::new(small(), ProducerConfig::DEFAULT),
        0,
        cache,
    )
    .await
    .unwrap()
}

async fn open(
    fs: &MemFs,
    cache: &mut TailCache,
) -> (Partition<MemFs>, deras_storage::PartitionRecovery) {
    Partition::open(
        fs.clone(),
        DIR,
        PARTITION,
        PartitionConfig::new(small(), ProducerConfig::DEFAULT),
        0,
        at_ms(0),
        cache,
        &mut segment_cache(16),
    )
    .await
    .unwrap()
}

/// Sends a batch of `records` from producer `id` at `epoch`, from `first`.
async fn send(
    partition: &mut Partition<MemFs>,
    cache: &mut TailCache,
    (id, epoch, first): (i64, i16, i32),
    records: usize,
) -> Result<Produced, PartitionError> {
    let mut batch = produced_by(records, 200, (id, epoch, first));
    partition.append(&mut batch, T1, 0, at_ms(0), cache).await
}

fn appended(produced: Produced) -> (u64, u64) {
    let Produced::Appended(appended) = produced else {
        panic!("not appended: {produced:?}");
    };
    (appended.base_offset.get(), appended.last_offset.get())
}

/// The producers a partition remembers and their batches, without the
/// idle times, which a restart resets.
fn remembered(partition: &Partition<MemFs>) -> Vec<(ProducerIdentity, Vec<WrittenBatch>)> {
    partition
        .producers()
        .entries(at_ms(0))
        .map(|entry| (entry.producer, entry.batches))
        .collect()
}

fn snapshots(fs: &MemFs) -> Vec<String> {
    block_on(async {
        let mut names: Vec<String> = match fs.list(&snapshot_dir(Path::new(DIR))).await {
            Ok(names) => names
                .into_iter()
                .map(|n| n.into_string().unwrap())
                .collect(),
            Err(_) => Vec::new(),
        };
        names.sort();
        names
    })
}

#[test]
fn a_retry_answers_with_the_first_offsets_and_appends_nothing() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        assert_eq!(
            appended(
                send(&mut partition, &mut cache, (7, 0, 0), 3)
                    .await
                    .unwrap()
            ),
            (0, 2)
        );
        let mut plain = produced(1, 10, 0, 0);
        let plain = partition
            .append(&mut plain, T1, 0, at_ms(0), &mut cache)
            .await
            .unwrap();
        assert_eq!(
            appended(plain),
            (3, 3),
            "a batch with no producer is appended as it is"
        );
        assert_eq!(
            appended(
                send(&mut partition, &mut cache, (7, 0, 3), 2)
                    .await
                    .unwrap()
            ),
            (4, 5)
        );
        let retry = send(&mut partition, &mut cache, (7, 0, 0), 3)
            .await
            .unwrap();
        assert_eq!(retry, Produced::Duplicate(written(0, 2, 0, 2)));
        assert_eq!(
            partition.log().next_offset(),
            Offset::new(6),
            "nothing appended"
        );
        assert_eq!(partition.producers().stats().duplicates, 1);
    });
}

#[test]
fn gaps_old_epochs_and_unknown_producers_are_refused_with_their_codes() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        send(&mut partition, &mut cache, (7, 1, 0), 3)
            .await
            .unwrap();
        let code = |result: Result<Produced, PartitionError>| match result {
            Err(PartitionError::Producer(error)) => error.code(),
            other => panic!("not refused by the producer check: {other:?}"),
        };
        let gap = send(&mut partition, &mut cache, (7, 1, 5), 1).await;
        assert_eq!(code(gap), ErrorCode::OUT_OF_ORDER_SEQUENCE);
        let fenced = send(&mut partition, &mut cache, (7, 0, 3), 1).await;
        assert_eq!(code(fenced), ErrorCode::PRODUCER_FENCED);
        let unknown = send(&mut partition, &mut cache, (8, 0, 4), 1).await;
        assert_eq!(code(unknown), ErrorCode::UNKNOWN_PRODUCER);
        assert_eq!(partition.log().next_offset(), Offset::new(3));
    });
}

#[test]
fn a_damaged_batch_is_never_taken_for_a_retry() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        send(&mut partition, &mut cache, (7, 0, 0), 3)
            .await
            .unwrap();
        let mut retry = produced_by(3, 200, (7, 0, 0));
        let last = retry.len() - 1;
        retry[last] ^= 1;
        let result = partition
            .append(&mut retry, T1, 0, at_ms(0), &mut cache)
            .await;
        assert!(
            matches!(
                result,
                Err(PartitionError::Storage(StorageError::Append(
                    AppendError::Batch(BatchError::BodyChecksum { .. })
                )))
            ),
            "{result:?}"
        );
        let mut retry = produced_by(3, 200, (7, 0, 0));
        let len = retry.len();
        retry.push(0);
        let result = partition
            .append(&mut retry, T1, 0, at_ms(0), &mut cache)
            .await;
        assert!(
            matches!(
                result,
                Err(PartitionError::Storage(StorageError::Append(
                    AppendError::NotOneBatch { len: got, batch_len }
                ))) if (got, batch_len) == (len + 1, len)
            ),
            "{result:?}"
        );
        let shown = format!("{partition:?}");
        assert!(shown.starts_with("Partition { dir: \"p\""), "{shown}");
        let mut fenced = produced_by(1, 200, (7, 0, 9));
        fenced.truncate(fenced.len() - 1);
        let result = partition
            .append(&mut fenced, T1, 0, at_ms(0), &mut cache)
            .await;
        assert!(
            matches!(result, Err(PartitionError::Storage(_))),
            "{result:?}"
        );
        let mut invalid = produced_by(1, 200, (7, -1, 0));
        let result = partition
            .append(&mut invalid, T1, 0, at_ms(0), &mut cache)
            .await;
        assert!(
            matches!(
                result,
                Err(PartitionError::Storage(StorageError::Append(
                    AppendError::Batch(BatchError::ProducerFields { .. })
                )))
            ),
            "{result:?}"
        );
    });
}

#[test]
fn producer_state_survives_a_clean_stop_with_nothing_to_replay() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        for seq in 0..4 {
            send(&mut partition, &mut cache, (7, 0, seq * 2), 2)
                .await
                .unwrap();
        }
        let before = remembered(&partition);
        partition.close(at_ms(0), &mut cache).await.unwrap();
        let (mut partition, recovery) = open(&fs, &mut cache).await;
        assert_eq!(recovery.snapshot, Some(Offset::new(8)));
        assert_eq!((recovery.batches_replayed, recovery.producers), (0, 1));
        assert_eq!(remembered(&partition), before);
        let retry = send(&mut partition, &mut cache, (7, 0, 6), 2)
            .await
            .unwrap();
        assert_eq!(retry, Produced::Duplicate(written(6, 7, 6, 7)));
        assert_eq!(
            appended(
                send(&mut partition, &mut cache, (7, 0, 8), 1)
                    .await
                    .unwrap()
            ),
            (8, 8)
        );
    });
}

/// Fills several segments from three producers, committing each batch.
async fn fill(partition: &mut Partition<MemFs>, cache: &mut TailCache, batches: i32) {
    for i in 0..batches {
        let id = i64::from(i % 3) + 1;
        let first = (i / 3) * 2;
        send(partition, cache, (id, 0, first), 2).await.unwrap();
        partition.log_mut().commit(at_ms(0)).await.unwrap();
    }
}

#[test]
fn after_a_crash_the_state_comes_from_the_last_roll_and_the_batches_after_it() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        fill(&mut partition, &mut cache, 150).await;
        assert!(partition.log().segment_count() > 3, "the test needs rolls");
        assert_eq!(
            partition.stats().snapshots,
            partition.log().segment_count() as u64 - 1
        );
        assert_eq!(snapshots(&fs).len(), 2, "the newest two are kept");
        let before = remembered(&partition);
        drop(partition);
        fs.crash();

        let (mut partition, recovery) = open(&fs, &mut cache).await;
        let newest = snapshots(&fs).pop().unwrap();
        assert_eq!(
            recovery
                .snapshot
                .map(|o| format!("{:020}.producers", o.get())),
            Some(newest)
        );
        assert!(recovery.batches_replayed > 0 && recovery.batches_replayed < 150);
        assert_eq!(remembered(&partition), before);
        // Every producer's last five batches are answered from the state.
        for id in 1..=3 {
            let last_first = ((150 - 1 - (id - 1)) / 3) * 2;
            for back in 0..5 {
                let first = i32::try_from(last_first - back * 2).unwrap();
                let retry = send(&mut partition, &mut cache, (id, 0, first), 2)
                    .await
                    .unwrap();
                assert!(
                    matches!(retry, Produced::Duplicate(_)),
                    "{id} {first}: {retry:?}"
                );
            }
        }
    });
}

/// The disk damaged a batch that the state would be rebuilt from: the
/// partition opens with what the others say, wherever the damage is.
#[test]
fn a_damaged_batch_does_not_keep_a_partition_from_opening() {
    // With the first batch in a snapshot or not.
    for (stopped, hit) in [(false, 0), (false, 1), (false, 2), (true, 1), (true, 2)] {
        let fs = partition_fs();
        let mut cache = TailCache::new(1 << 16);
        block_on(async {
            let mut partition = create(&fs, &mut cache).await;
            let mut len = 0;
            for id in 0..4 {
                if stopped && id == 1 {
                    partition.close(at_ms(0), &mut cache).await.unwrap();
                    partition = open(&fs, &mut cache).await.0;
                }
                let before = partition.log().size_bytes();
                send(&mut partition, &mut cache, (id, 0, 0), 1)
                    .await
                    .unwrap();
                partition.log_mut().commit(at_ms(0)).await.unwrap();
                len = partition.log().size_bytes() - before;
            }
            drop(partition);
            fs.crash();
            let log = Path::new(DIR).join("00000000000000000000.log");
            assert!(fs.faults().flip_bit(&log, 4096 + hit * len + len / 2, 1));

            let mut cache = TailCache::new(1 << 16);
            let (mut partition, recovery) = open(&fs, &mut cache).await;
            assert_eq!(partition.log().damages().len(), 1, "{stopped} {hit}");
            let known: Vec<u64> = remembered(&partition)
                .iter()
                .map(|(producer, _)| producer.id.get())
                .collect();
            let others: Vec<u64> = (0..4).filter(|&id| id != hit).collect();
            assert_eq!(known, others, "{stopped} {hit}");
            assert_eq!(recovery.batches_replayed, 3 - u64::from(stopped));
            assert_eq!(recovery.snapshot.is_some(), stopped);
            // A retry of one that is known is still one, and a new batch is
            // appended after all of them.
            let retry = send(&mut partition, &mut cache, (3, 0, 0), 1).await;
            assert!(matches!(retry, Ok(Produced::Duplicate(_))), "{retry:?}");
            let next = send(&mut partition, &mut cache, (3, 0, 1), 1).await;
            assert_eq!(appended(next.unwrap()), (4, 4));
        });
    }
}

#[test]
fn batches_without_a_producer_that_roll_the_log_still_snapshot_the_state() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        fill(&mut partition, &mut cache, 3).await;
        let before = remembered(&partition);
        let segments = partition.log().segment_count();
        while partition.log().segment_count() < segments + 3 {
            let mut plain = produced(2, 200, 0, 1);
            partition
                .append(&mut plain, T1, 0, at_ms(0), &mut cache)
                .await
                .unwrap();
            partition.log_mut().commit(at_ms(0)).await.unwrap();
        }
        assert_eq!(partition.stats().snapshots, 3, "one at every roll");
        let plain_batches = partition.log().next_offset().get() / 2 - 3;
        drop(partition);
        fs.crash();
        // The newest snapshot spares the replay all but the last segment.
        let (partition, recovery) = open(&fs, &mut cache).await;
        assert!(recovery.snapshot.is_some());
        assert!(
            recovery.batches_replayed < plain_batches / 2,
            "{recovery:?}"
        );
        assert_eq!(remembered(&partition), before);
    });
}

#[test]
fn a_snapshot_that_cannot_be_written_is_counted_and_the_append_still_goes_through() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        // A file where the snapshot directory belongs: no snapshot can be
        // written into it.
        fs.open(&Path::new(DIR).join("snapshot"), OpenMode::Create)
            .await
            .unwrap();
        fill(&mut partition, &mut cache, 150).await;
        let rolls = u64::try_from(partition.log().segment_count()).unwrap() - 1;
        assert!(rolls >= 2, "{rolls} rolls");
        let stats = partition.stats();
        assert_eq!((stats.snapshots, stats.snapshot_failures), (0, rolls));
        assert_eq!(partition.log().next_offset(), Offset::new(300));
    });
}

#[test]
fn the_state_rebuilt_from_snapshots_matches_the_one_rebuilt_from_the_log_alone() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        fill(&mut partition, &mut cache, 100).await;
        drop(partition);
        fs.crash();
        let (partition, _) = open(&fs, &mut cache).await;
        let from_snapshot = remembered(&partition);
        drop(partition);
        for name in snapshots(&fs) {
            fs.remove(&snapshot_dir(Path::new(DIR)).join(name))
                .await
                .unwrap();
        }
        let (partition, recovery) = open(&fs, &mut cache).await;
        assert_eq!((recovery.snapshot, recovery.batches_replayed), (None, 100));
        assert_eq!(remembered(&partition), from_snapshot);
    });
}

#[test]
fn a_damaged_snapshot_is_removed_and_an_older_one_used() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        fill(&mut partition, &mut cache, 150).await;
        let before = remembered(&partition);
        drop(partition);
        let names = snapshots(&fs);
        let newest = snapshot_dir(Path::new(DIR)).join(&names[1]);
        let file = fs.open(&newest, OpenMode::Existing).await.unwrap();
        let (result, _) = deras_io::write_all_at(&file, vec![0xff; 4], 60).await;
        result.unwrap();
        file.sync_data().await.unwrap();
        drop(file);

        let (partition, recovery) = open(&fs, &mut cache).await;
        assert_eq!(recovery.snapshots_discarded, 1);
        assert_eq!(
            recovery
                .snapshot
                .map(|o| format!("{:020}.producers", o.get())),
            Some(names[0].clone())
        );
        assert_eq!(remembered(&partition), before);
        assert_eq!(snapshots(&fs), [names[0].clone()]);
    });
}

async fn plant_snapshot(fs: &MemFs, offset: u64, entries: &[ProducerEntry]) {
    let dir = snapshot_dir(Path::new(DIR));
    if fs.create_dir(&dir).await.is_err() {
        // There already.
    }
    let path = dir.join(format!("{offset:020}.producers"));
    let file = fs.open(&path, OpenMode::Create).await.unwrap();
    let bytes = ProducerSnapshot::encode(PARTITION, Offset::new(offset), entries);
    let (result, _) = deras_io::write_all_at(&file, bytes, 0).await;
    result.unwrap();
    file.sync_data().await.unwrap();
    fs.sync_dir(&dir).await.unwrap();
}

fn stray_entry() -> ProducerEntry {
    let producer =
        ProducerIdentity::new(ProducerId::new(99).unwrap(), ProducerEpoch::new(0).unwrap());
    ProducerEntry::new(producer, Duration::ZERO, vec![written(0, 0, 0, 0)])
}

#[test]
fn snapshots_past_the_log_or_inside_a_batch_are_not_used() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let mut partition = create(&fs, &mut cache).await;
        send(&mut partition, &mut cache, (7, 0, 0), 3)
            .await
            .unwrap();
        partition.log_mut().commit(at_ms(0)).await.unwrap();
        let before = remembered(&partition);
        drop(partition);
        // Past the log, as after a crash lost the tail it described.
        plant_snapshot(&fs, 50, &[stray_entry()]).await;
        // Inside the only batch, which spans offsets 0 to 2.
        plant_snapshot(&fs, 1, &[stray_entry()]).await;

        let (partition, recovery) = open(&fs, &mut cache).await;
        assert_eq!(recovery.snapshots_discarded, 1, "the one past the log");
        assert_eq!((recovery.snapshot, recovery.batches_replayed), (None, 1));
        assert_eq!(
            remembered(&partition),
            before,
            "the stray producer is not restored"
        );
    });
}

#[test]
fn snapshots_of_another_partition_are_not_used() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let partition = create(&fs, &mut cache).await;
        drop(partition);
        let dir = snapshot_dir(Path::new(DIR));
        fs.create_dir(&dir).await.unwrap();
        let file = fs
            .open(&dir.join(format!("{:020}.producers", 0)), OpenMode::Create)
            .await
            .unwrap();
        let other = ProducerSnapshot::encode(PartitionUid::new(5), Offset::ZERO, &[]);
        let (result, _) = deras_io::write_all_at(&file, other, 0).await;
        result.unwrap();
        drop(file);
        let (partition, recovery) = open(&fs, &mut cache).await;
        assert_eq!((recovery.snapshot, recovery.snapshots_discarded), (None, 1));
        assert!(partition.producers().is_empty());
    });
}

#[test]
fn creating_a_partition_removes_snapshots_left_in_its_directory() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        plant_snapshot(&fs, 0, &[]).await;
        let partition = create(&fs, &mut cache).await;
        assert!(partition.producers().is_empty());
        assert_eq!(snapshots(&fs), Vec::<String>::new());
    });
}

#[test]
fn a_full_partition_refuses_a_new_producer_until_one_is_idle_long_enough() {
    let fs = partition_fs();
    let mut cache = TailCache::new(1 << 16);
    block_on(async {
        let config = ProducerConfig::DEFAULT
            .with_max_producers(1)
            .with_idle_limits(60_000, 1_000);
        let mut partition = Partition::create(
            fs.clone(),
            DIR,
            PARTITION,
            PartitionConfig::new(small(), config),
            0,
            &mut cache,
        )
        .await
        .unwrap();
        let mut first = produced_by(1, 10, (1, 0, 0));
        partition
            .append(&mut first, T1, 0, at_ms(0), &mut cache)
            .await
            .unwrap();
        let mut second = produced_by(1, 10, (2, 0, 0));
        let refused = partition
            .append(&mut second, T1, 0, at_ms(999), &mut cache)
            .await;
        assert!(
            matches!(
                refused,
                Err(PartitionError::Producer(ProducerError::Full { max: 1 }))
            ),
            "{refused:?}"
        );
        let mut second = produced_by(1, 10, (2, 0, 0));
        let produced = partition
            .append(&mut second, T1, 0, at_ms(1_000), &mut cache)
            .await;
        assert_eq!(appended(produced.unwrap()), (1, 1));
        assert_eq!(partition.producers().stats().evicted, 1);
        assert_eq!(partition.expire(at_ms(61_000)), 1);
        assert_eq!(partition.expire(at_ms(61_000)), 0, "it is forgotten");
    });
}
