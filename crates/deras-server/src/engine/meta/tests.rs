// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use core::num::NonZeroU16;

use deras_io::SeededRng;
use deras_io::mem::{MemFs, block_on};
use deras_proto::api::{
    AlterStreamRequest, ConfigChange, ConfigEntry, CreateStreamRequest, DeleteStreamRequest, List,
};
use deras_proto::error::ErrorCode;
use deras_proto::{RequestToken, ShardId};

use super::*;

fn open(fs: &MemFs) -> Meta<MemFs> {
    let _ = block_on(deras_io::Fs::create_dir(fs, std::path::Path::new("data")));
    let options = StoreOptions::new(NonZeroU16::new(2).unwrap());
    block_on(Meta::open(fs.clone(), "data", MetaConfig::new(options)))
        .unwrap()
        .0
}

fn create<'a>(
    name: &'a str,
    subjects: &'a [&'a str],
    partitions: u32,
    configs: &'a [ConfigEntry<'a>],
    token: u128,
) -> CreateStreamRequest<'a> {
    CreateStreamRequest::new(
        name,
        List::new(subjects),
        partitions,
        List::new(configs),
        RequestToken::new(token),
    )
}

#[test]
fn a_new_stream_opens_its_partitions_on_their_shards_and_shows_in_the_view() {
    let fs = MemFs::new();
    let mut meta = open(&fs);
    assert_eq!(meta.view().streams().len(), 0);
    let first_version = meta.view().version;
    let mut rng = SeededRng::new(1);
    let request = create("orders", &["orders.>"], 3, &[], 1);
    let changed = block_on(meta.create(&request, &mut rng, 1)).unwrap();
    assert_eq!(changed.open.len(), 3);
    assert!(changed.reopen.is_empty());
    assert!(changed.view.version > first_version);
    let stream = changed.view.stream(changed.stream).unwrap();
    assert_eq!(stream.name, "orders");
    let shards: Vec<ShardId> = stream.partitions.iter().map(|p| p.shard).collect();
    assert!(shards.contains(&ShardId::new(0)) && shards.contains(&ShardId::new(1)));
    for (shard, open) in &changed.open {
        assert_eq!(
            *shard,
            stream.partitions[open
                .stream
                .partitions
                .iter()
                .position(|p| p.uid == open.uid)
                .unwrap()]
            .shard
        );
        assert!(open.dir.starts_with("data"));
        assert_eq!(open.stream.uid, changed.stream);
    }
    // A retry with the same token changes nothing.
    let again = block_on(meta.create(&request, &mut rng, 2)).unwrap();
    assert_eq!(again.stream, changed.stream);
    assert!(again.open.is_empty());
    // Another stream with the name is refused.
    let request = create("orders", &["other.>"], 1, &[], 2);
    let refused = block_on(meta.create(&request, &mut rng, 3)).unwrap_err();
    assert_eq!(refused.code, ErrorCode::STREAM_EXISTS);
    let request = create("more", &["orders.eu.>"], 1, &[], 3);
    let overlap = block_on(meta.create(&request, &mut rng, 3)).unwrap_err();
    assert_eq!(overlap.code, ErrorCode::SUBJECT_OVERLAP);
    let setting = [ConfigEntry::new("nope", "1")];
    let request = create("x", &["x.>"], 1, &setting, 4);
    let bad = block_on(meta.create(&request, &mut rng, 3)).unwrap_err();
    assert_eq!(bad.code, ErrorCode::INVALID_CONFIG);
    // The store lists every partition to open at the next start.
    assert_eq!(meta.partitions().len(), 3);
    assert!(format!("{meta:?}").contains("Meta"));
}

const FSYNC: &[ConfigChange<'static>] = &[ConfigChange::new("fsync", Some("none"))];
const SIZE: &[ConfigChange<'static>] = &[ConfigChange::new("max_message_bytes", Some("2048"))];

#[test]
fn growing_opens_the_new_partitions_and_a_new_fsync_reopens_the_old() {
    let fs = MemFs::new();
    let mut meta = open(&fs);
    let mut rng = SeededRng::new(2);
    let request = create("orders", &["orders.>"], 1, &[], 1);
    let created = block_on(meta.create(&request, &mut rng, 1)).unwrap();
    let uid = created.stream;
    let alter = |epoch, changes: &'static [ConfigChange<'static>], count, token| {
        AlterStreamRequest::new(
            uid,
            epoch,
            List::new(changes),
            count,
            RequestToken::new(token),
        )
    };
    let grown = block_on(meta.alter(&alter(1, &[], Some(3), 2), &mut rng, 2)).unwrap();
    assert_eq!(grown.open.len(), 2);
    assert!(grown.reopen.is_empty());
    let altered = block_on(meta.alter(&alter(2, FSYNC, None, 3), &mut rng, 3)).unwrap();
    assert!(altered.open.is_empty());
    assert_eq!(
        altered.reopen.len(),
        3,
        "every partition takes the new policy"
    );
    assert_eq!(
        altered.reopen[0].1.log.fsync,
        deras_storage::FsyncPolicy::None
    );
    // Another setting changes nothing on disk.
    let altered = block_on(meta.alter(&alter(3, SIZE, None, 4), &mut rng, 4)).unwrap();
    assert!(altered.reopen.is_empty());
    let stream = altered.view.stream(uid).unwrap();
    assert_eq!(stream.settings.max_message_bytes.get(), 2048);
    // A stale epoch is refused.
    let stale = block_on(meta.alter(&alter(1, &[], Some(9), 5), &mut rng, 5)).unwrap_err();
    assert_eq!(stale.code, ErrorCode::INVALID_REQUEST);
}

#[test]
fn a_delete_closes_the_partitions_first_and_then_forgets_the_stream() {
    let fs = MemFs::new();
    let mut meta = open(&fs);
    let mut rng = SeededRng::new(3);
    let request = create("orders", &["orders.>"], 2, &[], 1);
    let created = block_on(meta.create(&request, &mut rng, 1)).unwrap();
    let delete = DeleteStreamRequest::new(created.stream, 1, RequestToken::new(9));
    let Removal::Close(close) = meta.plan_delete(&delete).unwrap() else {
        panic!("a live stream has partitions to close");
    };
    assert_eq!(close.len(), 2);
    let deleted = block_on(meta.delete(&delete)).unwrap();
    assert!(deleted.view.stream(created.stream).is_none());
    assert!(deleted.view.route(close[0].0).is_none());
    assert_eq!(
        meta.plan_delete(&delete).unwrap(),
        Removal::Unchanged,
        "a retry"
    );
    let other = DeleteStreamRequest::new(created.stream, 1, RequestToken::new(10));
    assert_eq!(
        meta.plan_delete(&other).unwrap_err().code,
        ErrorCode::UNKNOWN_STREAM
    );
    assert!(meta.partitions().is_empty());
}

#[test]
fn a_delete_keeps_the_offsets_of_every_other_stream() {
    let fs = MemFs::new();
    let mut meta = open(&fs);
    let mut rng = SeededRng::new(4);
    let orders =
        block_on(meta.create(&create("orders", &["orders.>"], 1, &[], 1), &mut rng, 1)).unwrap();
    let audit =
        block_on(meta.create(&create("audit", &["audit.>"], 1, &[], 2), &mut rng, 1)).unwrap();
    let kept = audit.view.stream(audit.stream).unwrap().partitions[0].clone();
    let delete = DeleteStreamRequest::new(orders.stream, 1, RequestToken::new(9));
    let deleted = block_on(meta.delete(&delete)).unwrap();
    let after = deleted.view.stream(audit.stream).unwrap();
    assert!(
        Arc::ptr_eq(&after.partitions[0].offsets, &kept.offsets),
        "the shard publishes into the same offsets as before"
    );
}

#[test]
fn producer_ids_survive_a_restart_and_names_fence_older_instances() {
    let fs = MemFs::new();
    let mut meta = open(&fs);
    let first = block_on(meta.init_producer(None, None, 1)).unwrap();
    let named = block_on(meta.init_producer(Some("billing"), None, 1)).unwrap();
    let bumped = block_on(meta.init_producer(Some("billing"), None, 2)).unwrap();
    assert_eq!(named.id, bumped.id);
    assert!(bumped.epoch > named.epoch);
    let bad = block_on(meta.init_producer(Some(""), None, 3)).unwrap_err();
    assert_eq!(bad.code, ErrorCode::INVALID_REQUEST);
    drop(meta);
    let mut meta = open(&fs);
    let after = block_on(meta.init_producer(None, None, 4)).unwrap();
    assert!(after.id > first.id, "never issued twice");
    let fenced = block_on(meta.init_producer(Some("billing"), Some(named), 5)).unwrap_err();
    assert_eq!(fenced.code, ErrorCode::PRODUCER_FENCED);
    assert_eq!(
        fenced.retry_after_ms, None,
        "a fenced producer never retries"
    );
}

#[test]
fn a_restart_builds_the_same_view() {
    let fs = MemFs::new();
    let mut meta = open(&fs);
    let mut rng = SeededRng::new(4);
    block_on(meta.create(&create("a", &["a.>"], 2, &[], 1), &mut rng, 1)).unwrap();
    block_on(meta.create(&create("b", &["b.>"], 1, &[], 2), &mut rng, 1)).unwrap();
    let routes = |meta: &Meta<MemFs>| {
        let mut routes: Vec<_> = meta
            .view()
            .streams()
            .flat_map(|s| s.partitions.iter().map(|p| (p.uid, p.shard)))
            .collect();
        routes.sort();
        routes
    };
    let before = routes(&meta);
    drop(meta);
    let meta = open(&fs);
    assert_eq!(routes(&meta), before);
}

/// Whoever runs the node reads why it stopped taking changes, once.
#[test]
fn a_change_that_failed_is_logged_and_the_refusals_after_it_are_not() {
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    crate::log::redirect(Arc::new(move |line| {
        sink.lock().unwrap().push(line.to_owned());
    }));
    let failed = StoreError::Io {
        op: "create",
        path: "streams/x".into(),
        source: std::io::Error::other("the disk is gone"),
    };
    for error in [failed, StoreError::Poisoned, StoreError::Poisoned] {
        assert_eq!(store_failure(&error).code, ErrorCode::STORAGE_ERROR);
    }
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("warning: the node could not write the change: cannot create")
            && lines[0].contains("the disk is gone"),
        "{lines:?}"
    );
}
