// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node store keeps its streams across restarts and crashes, keeps the
//! partition directories in line with its log, and never deletes what its
//! log does not account for (issue #85). It issues producer IDs that are
//! never issued twice and fences older instances of a named producer, across
//! restarts and crashes (issue #86).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

use std::num::{NonZeroU16, NonZeroU32};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, OpenMode, Rng, SeededRng, write_all_at};
use deras_meta::{
    AlterStream, Catalog, CreateStream, ID_BLOCK, NodeStore, Outcome, PARTITION_META,
    PartitionFile, ProducerIdError, Recovery, StoreError, StoreOptions,
};
use deras_proto::api::ProducerIdentity;
use deras_proto::route::{Router, even_starts};
use deras_proto::{RequestToken, StreamUid};

const ROOT: &str = "node";
const WALL_MS: i64 = 1_700_000_000_000;

fn shards() -> NonZeroU16 {
    NonZeroU16::new(4).unwrap()
}

fn fs() -> MemFs {
    let fs = MemFs::new();
    block_on(async {
        fs.create_dir(Path::new(ROOT)).await.unwrap();
        fs.sync_dir(Path::new("")).await.unwrap();
    });
    fs
}

fn open(fs: &MemFs) -> Result<(NodeStore<MemFs>, Recovery), StoreError> {
    let mut options = StoreOptions::new(shards());
    // Small files keep the in-memory file system quick.
    options.log.segment.preallocate_bytes = 4096;
    options.log.segment.write_buffer_bytes = 4096;
    block_on(NodeStore::open(fs.clone(), ROOT, options))
}

/// A fresh source of ids for each request, as a node's would be.
fn rng() -> SeededRng {
    static SEED: AtomicU64 = AtomicU64::new(1);
    SeededRng::new(SEED.fetch_add(1, Ordering::Relaxed))
}

fn path(parts: &[&str]) -> PathBuf {
    parts
        .iter()
        .fold(PathBuf::from(ROOT), |p, part| p.join(part))
}

fn dirs(fs: &MemFs, at: &Path) -> Vec<String> {
    match block_on(fs.list_dirs(at)) {
        Ok(names) => names
            .into_iter()
            .map(|n| n.into_string().unwrap())
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("list {}: {e}", at.display()),
    }
}

fn token(n: u128) -> RequestToken {
    RequestToken::new(n)
}

fn create(store: &mut NodeStore<MemFs>, name: &str, subject: &str, partitions: u32) -> StreamUid {
    create_with(store, name, subject, partitions, &mut rng())
}

fn create_with(
    store: &mut NodeStore<MemFs>,
    name: &str,
    subject: &str,
    partitions: u32,
    rng: &mut SeededRng,
) -> StreamUid {
    let mut request = CreateStream::new(name, vec![subject]);
    request.partitions = partitions;
    block_on(store.create(&request, rng, WALL_MS))
        .unwrap()
        .stream()
}

/// That the directories hold exactly the live streams' partitions, each
/// with a `partition.meta` that names it.
fn assert_dirs_match(fs: &MemFs, catalog: &Catalog) {
    let mut expected: Vec<String> = catalog
        .streams()
        .filter(|s| s.is_live())
        .map(|s| s.uid.to_string())
        .collect();
    expected.sort();
    assert_eq!(dirs(fs, &path(&["streams"])), expected);
    for stream in catalog.streams() {
        let dir = path(&["streams", &stream.uid.to_string()]);
        let mut parts: Vec<String> = (0..stream.partitions.len())
            .map(|i| i.to_string())
            .collect();
        parts.sort();
        assert_eq!(dirs(fs, &dir), parts, "{}", stream.name.as_str());
        for partition in &stream.partitions {
            let dir = dir.join(partition.index.to_string());
            let file = block_on(PartitionFile::read(fs, &dir)).unwrap().unwrap();
            assert_eq!(
                (file.stream, file.partition, file.index),
                (stream.uid, partition.uid, partition.index)
            );
        }
    }
}

#[test]
fn streams_and_their_directories_survive_a_restart() {
    let fs = fs();
    let (mut store, recovery) = open(&fs).unwrap();
    assert_eq!(recovery, Recovery::default());
    let orders = create(&mut store, "orders", "orders.>", 3);
    create(&mut store, "audit", "audit.*", 1);
    let mut grow = AlterStream::new(orders, 1);
    grow.partitions = Some(5);
    grow.settings = vec![("retention_ms", Some("3600000"))];
    block_on(store.alter(&grow, &mut rng(), WALL_MS)).unwrap();
    assert_dirs_match(&fs, store.catalog());
    let before = store.shards().clone();
    let keys: Vec<u32> = {
        let stream = store.catalog().stream(orders).unwrap();
        let starts: Vec<u64> = even_starts(stream.partition_count()).collect();
        let router = Router::new(stream.hash_version, &starts).unwrap();
        (0..64_u32)
            .map(|k| router.partition_of_key(&k.to_le_bytes()))
            .collect()
    };
    let snapshot = store.catalog().snapshot();
    drop(store);

    fs.crash();
    let (store, recovery) = open(&fs).unwrap();
    assert_eq!(recovery, Recovery::default());
    assert_eq!(store.catalog().snapshot(), snapshot);
    // Placed again in creation order: the partitions added later sit with
    // their stream's first ones, still evenly.
    assert_eq!(store.shards().load(), before.load());
    assert_dirs_match(&fs, store.catalog());
    let stream = store.catalog().stream(orders).unwrap();
    assert_eq!(stream.partition_count(), NonZeroU32::new(5).unwrap());
    let starts: Vec<u64> = even_starts(stream.partition_count()).collect();
    let router = Router::new(stream.hash_version, &starts).unwrap();
    let again: Vec<u32> = (0..64_u32)
        .map(|k| router.partition_of_key(&k.to_le_bytes()))
        .collect();
    assert_eq!(again, keys, "keys route the same after a restart");
}

#[test]
fn partitions_spread_evenly_over_shards() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    for (i, partitions) in [3, 1, 6, 2, 5, 1, 7].into_iter().enumerate() {
        create(&mut store, &format!("s{i}"), &format!("s{i}.>"), partitions);
        let load = store.shards().load();
        let (min, max) = (load.iter().min().unwrap(), load.iter().max().unwrap());
        assert!(max - min <= 1, "{load:?}");
        for stream in store.catalog().streams() {
            for partition in &stream.partitions {
                assert!(store.shards().shard(partition.uid).is_some());
            }
        }
    }
    assert_eq!(store.shards().load().iter().sum::<u32>(), 25);
}

#[test]
fn a_deleted_stream_leaves_nothing_and_its_name_is_free() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 2);
    let outcome = block_on(store.delete(uid, 1, token(9))).unwrap();
    assert_eq!(outcome, Outcome::Changed(uid));
    assert_eq!(
        block_on(store.delete(uid, 1, token(9))).unwrap(),
        Outcome::Unchanged(uid),
        "a retry is answered without acting again"
    );
    assert_eq!(dirs(&fs, &path(&["streams"])), Vec::<String>::new());
    assert_eq!(store.shards().load().iter().sum::<u32>(), 0);
    let again = create(&mut store, "orders", "orders.>", 1);
    assert_ne!(again, uid);
    drop(store);
    let (store, _) = open(&fs).unwrap();
    assert_dirs_match(&fs, store.catalog());
}

#[test]
fn directories_the_log_does_not_know_are_moved_aside_not_deleted() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 1);
    drop(store);
    let stranger = path(&["streams", &StreamUid::new(42).to_string()]);
    let extra = path(&["streams", &uid.to_string(), "7"]);
    let odd = path(&["streams", "not-a-stream"]);
    block_on(async {
        for dir in [&stranger, &extra, &odd] {
            fs.create_dir(dir).await.unwrap();
        }
        let file = fs
            .open(&stranger.join("data"), OpenMode::Create)
            .await
            .unwrap();
        write_all_at(&file, b"keep me".to_vec(), 0).await.0.unwrap();
        file.sync_data().await.unwrap();
    });
    let (store, recovery) = open(&fs).unwrap();
    let mut moved = recovery.quarantined.clone();
    moved.sort();
    let mut expected = vec![stranger.clone(), extra, odd];
    expected.sort();
    assert_eq!(moved, expected);
    assert_dirs_match(&fs, store.catalog());
    let aside = dirs(&fs, &path(&["quarantine"]));
    assert_eq!(aside.len(), 3, "{aside:?}");
    // Each is numbered in the order it was moved.
    let mut numbers: Vec<&str> = aside.iter().map(|n| n.split('-').next().unwrap()).collect();
    numbers.sort_unstable();
    assert_eq!(numbers, ["0", "1", "2"]);
    let kept = aside
        .iter()
        .find(|n| n.ends_with(&StreamUid::new(42).to_string()))
        .unwrap();
    let bytes = block_on(async {
        let file = fs
            .open(&path(&["quarantine", kept, "data"]), OpenMode::Existing)
            .await
            .unwrap();
        let (result, buf) = file.read_at(Vec::with_capacity(16), 0).await;
        result.unwrap();
        buf
    });
    assert_eq!(bytes, b"keep me");
    drop(store);
    // A second stray with the same name lands beside the first.
    block_on(fs.create_dir(&stranger)).unwrap();
    let (_, recovery) = open(&fs).unwrap();
    assert_eq!(recovery.quarantined, [stranger]);
    assert_eq!(dirs(&fs, &path(&["quarantine"])).len(), 4);
}

#[test]
fn streams_without_a_metadata_log_refuse_to_start_and_keep_their_data() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 1);
    drop(store);
    block_on(async {
        for name in ["meta.0", "meta.1"] {
            fs.remove(&path(&["meta", name])).await.unwrap();
        }
    });
    let err = open(&fs).err().unwrap();
    assert!(
        matches!(err, StoreError::NoMetadata { count: 1, .. }),
        "{err}"
    );
    assert_eq!(dirs(&fs, &path(&["streams"])), [uid.to_string()]);
    assert_eq!(dirs(&fs, &path(&["streams", &uid.to_string()])), ["0"]);
}

#[test]
fn a_missing_partition_refuses_to_start() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 2);
    drop(store);
    let gone = path(&["streams", &uid.to_string(), "1"]);
    block_on(async {
        for file in fs.list(&gone).await.unwrap() {
            fs.remove(&gone.join(file)).await.unwrap();
        }
        fs.remove_dir(&gone).await.unwrap();
    });
    let err = open(&fs).err().unwrap();
    assert!(
        matches!(&err, StoreError::PartitionMissing { index: 1, .. }),
        "{err}"
    );
    assert!(err.to_string().contains("orders"), "{err}");
}

#[test]
fn a_damaged_partition_file_is_written_again_and_a_foreign_one_refuses() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 2);
    let other = create(&mut store, "audit", "audit.>", 1);
    drop(store);
    let file = path(&["streams", &uid.to_string(), "0", PARTITION_META]);
    block_on(async {
        let f = fs.open(&file, OpenMode::Existing).await.unwrap();
        write_all_at(&f, b"XXXX".to_vec(), 0).await.0.unwrap();
        f.sync_data().await.unwrap();
    });
    let (store, recovery) = open(&fs).unwrap();
    assert_eq!(recovery.rewritten, [file.parent().unwrap().to_path_buf()]);
    assert_dirs_match(&fs, store.catalog());
    let foreign = block_on(PartitionFile::read(
        &fs,
        &path(&["streams", &other.to_string(), "0"]),
    ))
    .unwrap()
    .unwrap();
    drop(store);
    block_on(foreign.write(&fs, &path(&["streams", &uid.to_string(), "1"]))).unwrap();
    let err = open(&fs).err().unwrap();
    assert!(matches!(err, StoreError::PartitionMismatch { .. }), "{err}");
}

#[test]
fn a_failed_write_refuses_changes_until_the_store_is_opened_again() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    let request = CreateStream::new("orders", vec!["orders.>"]);
    assert!(block_on(store.create(&request, &mut SeededRng::new(1), WALL_MS)).is_err());
    assert!(matches!(
        block_on(store.create(&request, &mut SeededRng::new(1), WALL_MS)),
        Err(StoreError::Poisoned)
    ));
    drop(store);
    fs.crash();
    let (mut store, _) = open(&fs).unwrap();
    assert_dirs_match(&fs, store.catalog());
    create(&mut store, "orders", "orders.>", 1);
}

#[test]
fn the_log_compacts_and_reopens_to_the_same_streams() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let meta0 = path(&["meta", "meta.0"]);
    let size = |fs: &MemFs| {
        block_on(async {
            let file = fs.open(&meta0, OpenMode::Existing).await.unwrap();
            file.size().await.unwrap()
        })
    };
    // Streams with long names and many subjects make large records.
    let name = "n".repeat(250);
    let patterns: Vec<String> = (0..64)
        .map(|i| format!("{i:02}.{}", "s".repeat(240)))
        .collect();
    let subjects: Vec<&str> = patterns.iter().map(String::as_str).collect();
    let named = init(&mut store, Some("app:orders"), None).unwrap();
    let unnamed = init(&mut store, None, None).unwrap();
    let mut largest = 0;
    for i in 0..1000_u128 {
        let mut request = CreateStream::new(&name, subjects.clone());
        request.token = token(i + 1);
        let uid = block_on(store.create(&request, &mut rng(), WALL_MS))
            .unwrap()
            .stream();
        if i % 2 == 0 {
            block_on(store.delete(uid, 1, token(10_000 + i))).unwrap();
        } else {
            let mut alter = AlterStream::new(uid, 1);
            alter.settings = vec![("retention_ms", Some("1000"))];
            block_on(store.alter(&alter, &mut rng(), WALL_MS)).unwrap();
            block_on(store.delete(uid, 2, token(10_000 + i))).unwrap();
        }
        let now = size(&fs);
        largest = largest.max(now);
        if now < largest / 2 {
            break;
        }
    }
    assert!(
        size(&fs) < largest / 2,
        "the log compacted at {largest} bytes"
    );
    let snapshot = store.catalog().snapshot();
    // Tokens survive compaction: the first request is still answered.
    let mut first = CreateStream::new(&name, subjects.clone());
    first.token = token(1);
    assert!(matches!(
        block_on(store.create(&first, &mut rng(), WALL_MS)),
        Ok(Outcome::Unchanged(_))
    ));
    drop(store);
    fs.crash();
    let (mut store, _) = open(&fs).unwrap();
    assert_eq!(store.catalog().snapshot(), snapshot);
    // So do producer IDs: the name keeps its ID, and no ID is issued twice.
    let again = init(&mut store, Some("app:orders"), Some(named)).unwrap();
    assert_eq!((again.id, again.epoch.get()), (named.id, 1));
    let fresh = init(&mut store, None, None).unwrap();
    assert!(fresh.id > unnamed.id && fresh.id != named.id, "{fresh:?}");
}

fn init(
    store: &mut NodeStore<MemFs>,
    name: Option<&str>,
    current: Option<ProducerIdentity>,
) -> Result<ProducerIdentity, StoreError> {
    block_on(store.init_producer(name, current, WALL_MS))
}

#[test]
fn producer_ids_are_never_issued_twice_across_restarts_and_crashes() {
    let fs = fs();
    let mut seen = std::collections::BTreeSet::new();
    for round in 0..4 {
        let (mut store, _) = open(&fs).unwrap();
        for _ in 0..(ID_BLOCK + 7) {
            let producer = init(&mut store, None, None).unwrap();
            assert_eq!(producer.epoch.get(), 0);
            assert!(seen.insert(producer.id), "{producer:?} issued twice");
        }
        drop(store);
        if round % 2 == 0 {
            fs.crash();
        }
    }
    // A restart skips the rest of the block it was in, and no more.
    let last = seen.last().unwrap().get();
    assert!(last < 8 * ID_BLOCK, "issued up to {last}");
}

#[test]
fn a_named_producer_keeps_its_id_and_fences_older_instances_after_a_crash() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let first = init(&mut store, Some("app:orders"), None).unwrap();
    let second = init(&mut store, Some("app:orders"), Some(first)).unwrap();
    assert_eq!((second.id, second.epoch.get()), (first.id, 1));
    drop(store);
    fs.crash();

    let (mut store, _) = open(&fs).unwrap();
    // The client that bumped lost the answer and asks again: same answer.
    assert_eq!(
        init(&mut store, Some("app:orders"), Some(first)).unwrap(),
        second
    );
    // A new instance starts without the identity and takes the name over.
    let third = init(&mut store, Some("app:orders"), None).unwrap();
    assert_eq!((third.id, third.epoch.get()), (first.id, 2));
    drop(store);
    fs.crash();

    let (mut store, _) = open(&fs).unwrap();
    for stale in [first, second] {
        let err = init(&mut store, Some("app:orders"), Some(stale)).unwrap_err();
        assert!(
            matches!(err, StoreError::Producer(ProducerIdError::Fenced { .. })),
            "{stale:?}: {err}"
        );
    }
    // A refusal changes nothing and does not stop the store.
    let fourth = init(&mut store, Some("app:orders"), Some(third)).unwrap();
    assert_eq!((fourth.id, fourth.epoch.get()), (first.id, 3));
    let other = init(&mut store, Some("app:audit"), None).unwrap();
    assert_ne!(other.id, first.id);
    let err = init(&mut store, Some("has space"), None).unwrap_err();
    assert!(
        matches!(err, StoreError::Producer(ProducerIdError::Name(_))),
        "{err}"
    );
}

#[test]
fn a_failed_producer_write_refuses_changes_until_the_store_is_opened_again() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let before = init(&mut store, None, None).unwrap();
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    assert!(init(&mut store, Some("app"), None).is_err());
    assert!(matches!(
        init(&mut store, None, None),
        Err(StoreError::Poisoned)
    ));
    drop(store);
    fs.crash();
    let (mut store, _) = open(&fs).unwrap();
    let after = init(&mut store, None, None).unwrap();
    assert!(after.id > before.id);
}

/// For every point a crash can come while a producer ID is issued or a
/// name is bumped, the store reopens to the state before or after, and
/// never issues an ID it issued before the crash.
#[test]
fn a_crash_while_issuing_producer_ids_never_issues_one_twice() {
    let base = || {
        let fs = fs();
        let (mut store, _) = open(&fs).unwrap();
        let named = init(&mut store, Some("app"), None).unwrap();
        // Use up the first block, so the next ID reserves another.
        for _ in 1..ID_BLOCK {
            init(&mut store, None, None).unwrap();
        }
        (fs, named)
    };
    for bump in [false, true] {
        let step = |store: &mut NodeStore<MemFs>, named| {
            if bump {
                init(store, Some("app"), Some(named))
            } else {
                init(store, None, None)
            }
        };
        let (fs, named) = base();
        let (mut store, _) = open(&fs).unwrap();
        let before = store.producer_ids().snapshot();
        let issued = step(&mut store, named).unwrap();
        let after = store.producer_ids().snapshot();
        drop(store);
        let mut points = 0;
        for halt in 0.. {
            assert!(halt < 100, "never finished");
            let (fs, named) = base();
            let (mut store, _) = open(&fs).unwrap();
            fs.faults().halt_after(halt);
            if step(&mut store, named).is_ok() {
                break;
            }
            points += 1;
            drop(store);
            fs.crash();
            let (mut store, _) = open(&fs).unwrap();
            let now = store.producer_ids().snapshot();
            assert!(now == before || now == after, "bump {bump} at {halt}");
            let again = step(&mut store, named).unwrap();
            if bump {
                // The client asks again and gets the bumped epoch either way.
                assert_eq!(again, issued, "at {halt}");
            } else {
                assert!(
                    again.id >= issued.id,
                    "at {halt}: {again:?} after {issued:?}"
                );
            }
        }
        assert!(points >= 2, "bump {bump}: crashed at {points} points");
    }
}

/// A step that changes the streams, retried with the same token after a
/// crash.
#[derive(Clone, Copy, Debug)]
enum Step {
    Create,
    Grow,
    Settings,
    Delete,
}

/// Runs `step` against the base state: two streams, `orders` with 2
/// partitions.
fn run(store: &mut NodeStore<MemFs>, step: Step) -> Result<Outcome, StoreError> {
    let orders = orders();
    let mut rng = SeededRng::new(77);
    block_on(async {
        match step {
            Step::Create => {
                let mut request = CreateStream::new("payments", vec!["payments.>"]);
                request.partitions = 3;
                request.token = token(5);
                store.create(&request, &mut rng, WALL_MS).await
            }
            Step::Grow => {
                let mut request = AlterStream::new(orders, 1);
                request.partitions = Some(4);
                request.settings = vec![("fsync", Some("none"))];
                request.token = token(6);
                store.alter(&request, &mut rng, WALL_MS).await
            }
            Step::Settings => {
                let mut request = AlterStream::new(orders, 1);
                request.settings = vec![("retention_bytes", Some("1048576"))];
                request.token = token(7);
                store.alter(&request, &mut rng, WALL_MS).await
            }
            Step::Delete => store.delete(orders, 1, token(8)).await,
        }
    })
}

/// The id `orders` gets in the base state.
fn orders() -> StreamUid {
    let (store, _) = open(&base()).unwrap();
    store.catalog().named("orders").unwrap().uid
}

fn base() -> MemFs {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    // The same ids every time, so states from different runs compare.
    let mut rng = SeededRng::new(11);
    create_with(&mut store, "orders", "orders.>", 2, &mut rng);
    create_with(&mut store, "audit", "audit.>", 1, &mut rng);
    fs
}

/// For every point a crash can come during each step, the store reopens
/// to the state before the step or after it, with directories to match,
/// and the step retried with the same token ends in the state after it,
/// done once.
#[test]
fn a_crash_at_any_point_leaves_the_streams_before_or_after() {
    for step in [Step::Create, Step::Grow, Step::Settings, Step::Delete] {
        let fs = base();
        let (mut store, _) = open(&fs).unwrap();
        let before = store.catalog().snapshot();
        run(&mut store, step).unwrap();
        let after = store.catalog().snapshot();
        assert_ne!(before, after);
        drop(store);

        let mut keep = SeededRng::new(3);
        let mut points = 0;
        for halt in 0.. {
            assert!(halt < 1000, "{step:?} never finished");
            let fs = base();
            let (mut store, _) = open(&fs).unwrap();
            fs.faults().halt_after(halt);
            if run(&mut store, step).is_ok() {
                break;
            }
            points += 1;
            drop(store);
            for torn in [false, true] {
                let fs = if torn {
                    base_halted(step, halt)
                } else {
                    fs.clone()
                };
                if torn {
                    fs.crash_with(512, || keep.below(2) == 0);
                } else {
                    fs.crash();
                }
                let (store, recovery) =
                    open(&fs).unwrap_or_else(|e| panic!("{step:?} at {halt}, torn {torn}: {e}"));
                assert!(recovery.quarantined.is_empty(), "{recovery:?}");
                let now = store.catalog().snapshot();
                assert!(
                    now == before || now == after,
                    "{step:?} at {halt}, torn {torn}: neither before nor after"
                );
                assert_dirs_match(&fs, store.catalog());
                // What the open finished or undid is durable: power lost
                // right after it changes nothing.
                drop(store);
                fs.crash();
                let (mut store, recovery) = open(&fs).unwrap();
                assert!(
                    recovery.quarantined.is_empty() && recovery.undone.is_empty(),
                    "{step:?} at {halt}, torn {torn}: {recovery:?}"
                );
                assert_eq!(store.catalog().snapshot(), now);
                assert_dirs_match(&fs, store.catalog());
                let outcome = run(&mut store, step).unwrap();
                assert_eq!(
                    matches!(outcome, Outcome::Unchanged(_)),
                    now == after,
                    "{step:?} at {halt}: a retry acts only if the step did not land"
                );
                assert_eq!(store.catalog().snapshot(), after, "{step:?} at {halt}");
                assert_dirs_match(&fs, store.catalog());
                drop(store);
                fs.crash();
                let (store, _) = open(&fs).unwrap();
                assert_eq!(store.catalog().snapshot(), after);
            }
        }
        // Even a settings change writes and syncs both copies of the log.
        assert!(points >= 4, "{step:?} crashed at {points} points");
    }
}

/// The base state with `step` halted after `halt` changes.
fn base_halted(step: Step, halt: u64) -> MemFs {
    let fs = base();
    let (mut store, _) = open(&fs).unwrap();
    fs.faults().halt_after(halt);
    assert!(run(&mut store, step).is_err());
    fs
}

#[test]
fn a_crash_while_opening_is_finished_by_the_next_open() {
    let fs = base();
    let (mut store, _) = open(&fs).unwrap();
    fs.faults().halt_after(4);
    assert!(run(&mut store, Step::Delete).is_err());
    drop(store);
    fs.crash();
    // Opening finishes the deletion; a crash during that open is finished
    // by the next.
    let reference = base();
    let (mut finished, _) = open(&reference).unwrap();
    run(&mut finished, Step::Delete).unwrap();
    let after = finished.catalog().snapshot();
    for halt in 0..32 {
        let copy = clone_fs(&fs);
        copy.faults().halt_after(halt);
        if open(&copy).is_ok() {
            break;
        }
        copy.crash();
        let (store, _) = open(&copy).unwrap();
        assert_eq!(store.catalog().snapshot(), after);
        assert_dirs_match(&copy, store.catalog());
    }
}

/// A copy of everything durable in `fs`.
fn clone_fs(fs: &MemFs) -> MemFs {
    let copy = MemFs::new();
    block_on(async {
        let mut pending = vec![PathBuf::new()];
        while let Some(dir) = pending.pop() {
            for name in fs.list(&dir).await.unwrap() {
                let from = fs.open(&dir.join(&name), OpenMode::Existing).await.unwrap();
                let len = usize::try_from(from.size().await.unwrap()).unwrap();
                let (result, bytes) = from.read_at(Vec::with_capacity(len), 0).await;
                result.unwrap();
                let to = copy
                    .open(&dir.join(&name), OpenMode::CreateNew)
                    .await
                    .unwrap();
                write_all_at(&to, bytes, 0).await.0.unwrap();
                to.sync_data().await.unwrap();
            }
            for name in fs.list_dirs(&dir).await.unwrap() {
                copy.create_dir(&dir.join(&name)).await.unwrap();
                pending.push(dir.join(name));
            }
            copy.sync_dir(&dir).await.unwrap();
        }
    });
    copy
}

#[test]
fn shards_follow_the_streams_on_every_start() {
    let fs = base();
    let (store, _) = open(&fs).unwrap();
    let first = store.shards().clone();
    drop(store);
    let (store, _) = open(&fs).unwrap();
    assert_eq!(store.shards(), &first);
}

#[test]
fn names_that_only_look_like_the_logs_are_moved_aside() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 2);
    drop(store);
    let shouting = path(&["streams", &uid.to_string().to_uppercase()]);
    let strays = [
        shouting.clone(),
        path(&["streams", &uid.to_string(), "2"]),
        path(&["streams", &uid.to_string(), "01"]),
        path(&["streams", &uid.to_string(), "+1"]),
    ];
    block_on(async {
        for dir in &strays {
            fs.create_dir(dir).await.unwrap();
        }
    });
    let (store, recovery) = open(&fs).unwrap();
    let mut moved = recovery.quarantined.clone();
    moved.sort();
    let mut expected = strays.to_vec();
    expected.sort();
    assert_eq!(moved, expected);
    assert_dirs_match(&fs, store.catalog());
}

#[test]
fn streams_without_a_metadata_directory_refuse_to_start() {
    let fs = fs();
    let (mut store, _) = open(&fs).unwrap();
    let uid = create(&mut store, "orders", "orders.>", 1);
    drop(store);
    block_on(async {
        let meta = path(&["meta"]);
        for name in fs.list(&meta).await.unwrap() {
            fs.remove(&meta.join(name)).await.unwrap();
        }
        fs.remove_dir(&meta).await.unwrap();
    });
    let err = open(&fs).err().unwrap();
    assert!(
        matches!(err, StoreError::NoMetadata { count: 1, .. }),
        "{err}"
    );
    assert_eq!(dirs(&fs, &path(&["streams"])), [uid.to_string()]);
}
