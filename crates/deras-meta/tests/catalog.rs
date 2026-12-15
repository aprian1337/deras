// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The catalog checks requests, changes only by the changes it plans, and
//! rebuilds itself exactly from them (issue #85).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

use std::num::NonZeroU32;

use deras_io::SeededRng;
use deras_meta::codec::{decode_change, decode_snapshot, encode_change, encode_snapshot};
use deras_meta::{
    AlterStream, Catalog, CatalogError, Change, CreateStream, Limits, Plan, REMEMBERED_TOKENS,
    Source, StreamMeta,
};
use deras_proto::error::ErrorCode;
use deras_proto::subject::Subject;
use deras_proto::{RequestToken, StreamUid};

/// Plans and applies a change, as the store does, and checks that it reads
/// back the same from the log.
fn commit(catalog: &mut Catalog, plan: Plan) -> StreamUid {
    match plan {
        Plan::Write(change) => {
            let mut bytes = Vec::new();
            encode_change(&change, &mut bytes);
            assert_eq!(decode_change(&bytes).unwrap(), change);
            catalog.apply(&change).unwrap();
            let uid = change.stream();
            if matches!(change, Change::Create { .. } | Change::Grow { .. }) {
                catalog.apply(&Change::Commit { uid }).unwrap();
            }
            if matches!(change, Change::Delete { .. }) {
                catalog.apply(&Change::Purge { uid }).unwrap();
            }
            uid
        }
        Plan::Unchanged(uid) => uid,
        other => unreachable!("a plan this version does not make: {other:?}"),
    }
}

fn create(catalog: &mut Catalog, rng: &mut SeededRng, name: &str, subjects: &[&str]) -> StreamUid {
    let request = CreateStream::new(name, subjects.to_vec());
    let plan = catalog.plan_create(&request, rng).unwrap();
    commit(catalog, plan)
}

fn refused(result: Result<Plan, CatalogError>) -> CatalogError {
    result.expect_err("the request is refused")
}

#[test]
fn a_created_stream_is_described_with_its_settings_and_subjects() {
    let mut rng = SeededRng::new(1);
    let mut catalog = Catalog::new(Limits::default());
    let mut request = CreateStream::new("orders", vec!["orders.>"]);
    request.partitions = 3;
    request.settings = vec![("retention_ms", "60000"), ("fsync", "none")];
    let plan = catalog.plan_create(&request, &mut rng).unwrap();
    let Plan::Write(Change::Create { stream }) = &plan else {
        panic!("{plan:?}")
    };
    assert!(!stream.is_live(), "invisible until committed");
    let uid = commit(&mut catalog, plan);
    let stream = catalog.named("orders").unwrap();
    assert_eq!(stream.uid, uid);
    assert_eq!(stream.epoch, 1);
    assert_eq!(stream.partitions.len(), 3);
    assert_eq!(
        stream
            .partitions
            .iter()
            .map(|p| p.index)
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let effective: Vec<_> = stream.settings.effective().collect();
    assert!(effective.contains(&("retention_ms", "60000", Source::Stream)));
    assert!(effective.contains(&("fsync", "none", Source::Stream)));
    assert!(effective.contains(&("max_message_bytes", "1048576", Source::Default)));
    let captured = catalog.capture(Subject::new("orders.eu.created").unwrap());
    assert_eq!(captured.map(|s| s.uid), Some(uid));
    assert!(catalog.capture(Subject::new("payments").unwrap()).is_none());
}

#[test]
fn requests_that_cannot_work_are_refused_with_the_right_code() {
    let mut rng = SeededRng::new(2);
    let mut catalog = Catalog::new(Limits::default());
    create(&mut catalog, &mut rng, "orders", &["orders.>"]);
    let cases: Vec<(CreateStream<'_>, ErrorCode, &str)> = vec![
        (
            CreateStream::new("orders", vec!["x"]),
            ErrorCode::STREAM_EXISTS,
            "a stream named orders exists",
        ),
        (
            CreateStream::new("bad name", vec!["x"]),
            ErrorCode::INVALID_REQUEST,
            "byte 3",
        ),
        (
            CreateStream::new("eu", vec!["orders.eu"]),
            ErrorCode::SUBJECT_OVERLAP,
            "overlaps orders.>, which stream orders captures",
        ),
        (
            CreateStream::new("eu", vec!["orders..x"]),
            ErrorCode::INVALID_SUBJECT,
            "orders..x",
        ),
        (
            CreateStream::new("eu", vec![]),
            ErrorCode::INVALID_SUBJECT,
            "at least one subject",
        ),
        (
            {
                let mut r = CreateStream::new("eu", vec!["eu"]);
                r.settings = vec![("retention_ms", "soon")];
                r
            },
            ErrorCode::INVALID_CONFIG,
            "`retention_ms` cannot be `soon`",
        ),
        (
            {
                let mut r = CreateStream::new("eu", vec!["eu"]);
                r.partitions = 4097;
                r
            },
            ErrorCode::INVALID_CONFIG,
            "over the limit of 4096",
        ),
    ];
    for (request, code, text) in cases {
        let error = refused(catalog.plan_create(&request, &mut rng));
        assert_eq!(error.code(), code, "{error}");
        assert!(error.to_string().contains(text), "{error}");
    }
}

#[test]
fn alter_checks_the_epoch_and_partitions_only_grow() {
    let mut rng = SeededRng::new(3);
    let mut catalog = Catalog::new(Limits::default());
    let uid = create(&mut catalog, &mut rng, "orders", &["orders.>"]);
    let first = catalog.live(uid).unwrap().partitions.clone();

    let stale = AlterStream::new(uid, 7);
    let error = refused(catalog.plan_alter(&stale, &mut rng));
    assert_eq!(error.code(), ErrorCode::INVALID_REQUEST);
    assert!(error.to_string().contains("epoch 1, not 7"), "{error}");

    let mut grow = AlterStream::new(uid, 1);
    grow.partitions = Some(4);
    grow.settings = vec![("timestamp_type", Some("append"))];
    let plan = catalog.plan_alter(&grow, &mut rng).unwrap();
    commit(&mut catalog, plan);
    let stream = catalog.live(uid).unwrap();
    assert_eq!(stream.epoch, 2);
    assert_eq!(stream.partitions.len(), 4);
    assert_eq!(stream.partitions[..1], first[..], "old partitions stay");
    assert_eq!(stream.settings.get("timestamp_type"), Some("append"));

    let mut shrink = AlterStream::new(uid, 2);
    shrink.partitions = Some(2);
    let error = refused(catalog.plan_alter(&shrink, &mut rng));
    assert!(error.to_string().contains("cannot shrink to 2"), "{error}");

    let mut reset = AlterStream::new(uid, 2);
    reset.settings = vec![("timestamp_type", None)];
    let plan = catalog.plan_alter(&reset, &mut rng).unwrap();
    assert!(matches!(plan, Plan::Write(Change::Alter { epoch: 3, .. })));
    commit(&mut catalog, plan);
    assert!(catalog.live(uid).unwrap().settings.is_empty());

    let nothing = AlterStream::new(uid, 3);
    assert_eq!(
        catalog.plan_alter(&nothing, &mut rng).unwrap(),
        Plan::Unchanged(uid)
    );
}

#[test]
fn delete_frees_the_name_and_subjects_at_once() {
    let mut rng = SeededRng::new(4);
    let mut catalog = Catalog::new(Limits::default());
    let uid = create(&mut catalog, &mut rng, "orders", &["orders.>"]);
    let Plan::Write(delete) = catalog.plan_delete(uid, 1, RequestToken::new(0)).unwrap() else {
        panic!("a delete is written")
    };
    catalog.apply(&delete).unwrap();
    assert!(catalog.live(uid).is_none());
    assert!(catalog.stream(uid).unwrap().deleting, "kept until purged");
    let again = create(&mut catalog, &mut rng, "orders", &["orders.>"]);
    assert_ne!(again, uid, "a stream made again gets a new id");
    catalog.apply(&Change::Purge { uid }).unwrap();
    assert!(catalog.stream(uid).is_none());
    assert_eq!(catalog.named("orders").map(|s| s.uid), Some(again));
}

#[test]
fn a_retried_request_acts_once_and_a_reused_token_is_refused() {
    let mut rng = SeededRng::new(5);
    let mut catalog = Catalog::new(Limits::default());
    let mut request = CreateStream::new("orders", vec!["orders.>"]);
    request.token = RequestToken::new(42);
    let plan = catalog.plan_create(&request, &mut rng).unwrap();
    let uid = commit(&mut catalog, plan);
    assert_eq!(
        catalog.plan_create(&request, &mut rng).unwrap(),
        Plan::Unchanged(uid),
        "a retry answers with the stream it made"
    );
    let mut alter = AlterStream::new(uid, 1);
    alter.token = RequestToken::new(42);
    let error = refused(catalog.plan_alter(&alter, &mut rng));
    assert!(matches!(error, CatalogError::TokenReused { .. }), "{error}");
    let mut other = CreateStream::new("payments", vec!["payments.>"]);
    other.token = RequestToken::new(42);
    let error = refused(catalog.plan_create(&other, &mut rng));
    assert!(matches!(error, CatalogError::TokenReused { .. }), "{error}");

    for i in 0..=REMEMBERED_TOKENS as u128 {
        let mut alter = AlterStream::new(uid, catalog.live(uid).unwrap().epoch);
        alter.token = RequestToken::new(1000 + i);
        alter.settings = vec![(
            "retention_ms",
            Some(if i % 2 == 0 { "1000" } else { "2000" }),
        )];
        let plan = catalog.plan_alter(&alter, &mut rng).unwrap();
        commit(&mut catalog, plan);
    }
    assert_eq!(catalog.tokens().len(), REMEMBERED_TOKENS);
    let oldest = catalog.tokens().next().unwrap().token;
    assert_eq!(oldest, RequestToken::new(1001), "the oldest are forgotten");
}

#[test]
fn an_aborted_create_leaves_nothing_behind_not_even_its_token() {
    let mut rng = SeededRng::new(6);
    let mut catalog = Catalog::new(Limits::default());
    let mut request = CreateStream::new("orders", vec!["orders.>"]);
    request.token = RequestToken::new(9);
    let Plan::Write(change) = catalog.plan_create(&request, &mut rng).unwrap() else {
        panic!("a create is written")
    };
    let before = catalog.snapshot();
    catalog.apply(&change).unwrap();
    assert!(catalog.named("orders").is_none(), "pending is invisible");
    catalog
        .apply(&Change::Abort {
            uid: change.stream(),
        })
        .unwrap();
    assert_eq!(catalog.snapshot(), before);
    assert!(matches!(
        catalog.plan_create(&request, &mut rng).unwrap(),
        Plan::Write(_)
    ));
}

#[test]
fn changes_that_do_not_fit_are_refused_and_change_nothing() {
    let mut rng = SeededRng::new(7);
    let mut catalog = Catalog::new(Limits::default());
    let uid = create(&mut catalog, &mut rng, "orders", &["orders.>"]);
    let before = catalog.snapshot();
    let stranger = StreamUid::new(99);
    for change in [
        Change::Commit { uid },
        Change::Abort { uid },
        Change::Purge { uid },
        Change::Commit { uid: stranger },
        Change::Delete {
            uid,
            epoch: 5,
            token: None,
        },
    ] {
        assert!(catalog.apply(&change).is_err(), "{change:?}");
        assert_eq!(catalog.snapshot(), before);
    }
}

#[test]
fn a_snapshot_rebuilds_the_same_catalog() {
    let mut rng = SeededRng::new(8);
    let mut catalog = Catalog::new(Limits::default());
    let a = create(&mut catalog, &mut rng, "a", &["a.>"]);
    create(&mut catalog, &mut rng, "b", &["b", "b.*.c"]);
    let Plan::Write(delete) = catalog.plan_delete(a, 1, RequestToken::new(3)).unwrap() else {
        panic!("a delete is written")
    };
    catalog.apply(&delete).unwrap();
    let mut grow = AlterStream::new(catalog.named("b").unwrap().uid, 1);
    grow.partitions = Some(5);
    let Plan::Write(grow) = catalog.plan_alter(&grow, &mut rng).unwrap() else {
        panic!("a grow is written")
    };
    catalog.apply(&grow).unwrap();

    let mut bytes = Vec::new();
    encode_snapshot(&catalog.snapshot(), &mut bytes);
    let snapshot = decode_snapshot(&bytes).unwrap();
    let restored = Catalog::restore(Limits::default(), snapshot).unwrap();
    assert_eq!(restored, catalog);
    let names: Vec<&str> = restored.streams().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["a", "b"], "in creation order");
    assert!(restored.named("a").is_none());
    assert!(restored.capture(Subject::new("b.x.c").unwrap()).is_some());
}

#[test]
fn the_node_default_and_the_stream_limit_apply() {
    let mut rng = SeededRng::new(9);
    let mut limits = Limits::default();
    limits.default_partitions = NonZeroU32::new(6).unwrap();
    limits.max_streams = 2;
    let mut catalog = Catalog::new(limits);
    let uid = create(&mut catalog, &mut rng, "a", &["a"]);
    assert_eq!(
        catalog.live(uid).map(StreamMeta::partition_count),
        NonZeroU32::new(6)
    );
    create(&mut catalog, &mut rng, "b", &["b"]);
    let error = refused(catalog.plan_create(&CreateStream::new("c", vec!["c"]), &mut rng));
    assert!(error.to_string().contains("holds 2 streams"), "{error}");
}

/// Hands out the given numbers, in order, as random bits.
struct Script(std::collections::VecDeque<u64>);

impl Script {
    fn new(numbers: &[u64]) -> Self {
        Self(numbers.iter().copied().collect())
    }
}

impl deras_io::Rng for Script {
    fn next_u64(&mut self) -> u64 {
        self.0.pop_front().expect("the script has a number left")
    }
}

fn created(plan: Plan) -> StreamMeta {
    match plan {
        Plan::Write(Change::Create { stream, .. }) => stream,
        other => panic!("not a create: {other:?}"),
    }
}

#[test]
fn ids_take_128_bits_and_never_repeat_a_partition() {
    let mut catalog = Catalog::new(Limits::default());
    let mut request = CreateStream::new("a", vec!["a"]);
    request.partitions = 2;
    // The high half comes first. The second partition draws 5 again and
    // takes the next id.
    let plan = catalog
        .plan_create(&request, &mut Script::new(&[1, 2, 0, 5, 0, 5, 0, 6]))
        .unwrap();
    let stream = created(plan.clone());
    assert_eq!(stream.uid, StreamUid::new((1 << 64) | 2));
    let ids: Vec<u128> = stream.partitions.iter().map(|p| p.uid.get()).collect();
    assert_eq!(ids, [5, 6]);
    commit(&mut catalog, plan);

    // Another stream never takes an id one of the first stream's holds.
    let mut request = CreateStream::new("b", vec!["b"]);
    request.partitions = 1;
    let stream = created(
        catalog
            .plan_create(&request, &mut Script::new(&[0, 3, 0, 6, 0, 7]))
            .unwrap(),
    );
    let ids: Vec<u128> = stream.partitions.iter().map(|p| p.uid.get()).collect();
    assert_eq!(ids, [7]);
}

#[test]
fn a_create_must_be_pending_and_numbered_from_zero() {
    let mut rng = SeededRng::new(10);
    let stream = created(
        Catalog::new(Limits::default())
            .plan_create(&CreateStream::new("a", vec!["a"]), &mut rng)
            .unwrap(),
    );
    let mut deleting = stream.clone();
    deleting.deleting = true;
    let mut unnumbered = stream.clone();
    unnumbered.partitions.clear();
    let mut late = stream;
    late.partitions[0].index = 1;
    for bad in [deleting, unnumbered, late] {
        let mut catalog = Catalog::new(Limits::default());
        assert!(
            catalog
                .apply(&Change::Create {
                    stream: bad.clone()
                })
                .is_err(),
            "{bad:?}"
        );
        assert_eq!(catalog, Catalog::new(Limits::default()));
    }
}

#[test]
fn a_stream_may_have_exactly_the_most_partitions() {
    let mut rng = SeededRng::new(11);
    let mut limits = Limits::default();
    limits.max_partitions = NonZeroU32::new(3).unwrap();
    let catalog = Catalog::new(limits);
    let mut request = CreateStream::new("a", vec!["a"]);
    request.partitions = 3;
    assert!(catalog.plan_create(&request, &mut rng).is_ok());
    request.partitions = 4;
    let error = refused(catalog.plan_create(&request, &mut rng));
    assert!(
        matches!(error, CatalogError::TooManyPartitions { .. }),
        "{error}"
    );
}

/// A catalog with streams `a` and `b`, `b` growing, and a remembered token.
fn growing() -> Catalog {
    let mut rng = SeededRng::new(12);
    let mut catalog = Catalog::new(Limits::default());
    let mut request = CreateStream::new("a", vec!["a"]);
    request.token = RequestToken::new(9);
    let plan = catalog.plan_create(&request, &mut rng).unwrap();
    commit(&mut catalog, plan);
    let b = create(&mut catalog, &mut rng, "b", &["b"]);
    let mut grow = AlterStream::new(b, 1);
    grow.partitions = Some(3);
    let Plan::Write(grow) = catalog.plan_alter(&grow, &mut rng).unwrap() else {
        panic!("a grow is written")
    };
    catalog.apply(&grow).unwrap();
    catalog
}

#[test]
fn catalogs_differ_by_stream_order_and_by_tokens() {
    let catalog = growing();
    let snapshot = catalog.snapshot();
    assert_eq!(snapshot.tokens.len(), 1);
    assert_ne!(Catalog::new(Limits::default()), catalog);

    let mut reordered = snapshot.clone();
    reordered.streams.reverse();
    let reordered = Catalog::restore(Limits::default(), reordered).unwrap();
    assert_ne!(reordered, catalog);

    let mut forgetful = snapshot;
    forgetful.tokens.clear();
    let forgetful = Catalog::restore(Limits::default(), forgetful).unwrap();
    assert_ne!(forgetful, catalog);
}

#[test]
fn a_snapshot_a_catalog_never_writes_is_refused() {
    let snapshot = growing().snapshot();
    let done = snapshot.tokens[0];

    let mut full = snapshot.clone();
    full.tokens = vec![done; REMEMBERED_TOKENS];
    assert!(Catalog::restore(Limits::default(), full.clone()).is_ok());
    full.tokens.push(done);
    assert!(Catalog::restore(Limits::default(), full).is_err());

    let mut unnumbered = snapshot.clone();
    unnumbered.streams[0].partitions.clear();
    let mut empty_grow = snapshot.clone();
    match &mut empty_grow.streams[1].pending {
        Some(deras_meta::Pending::Grow { added, .. }) => added.clear(),
        other => panic!("b is growing, not {other:?}"),
    }
    for bad in [unnumbered, empty_grow] {
        assert!(
            Catalog::restore(Limits::default(), bad.clone()).is_err(),
            "{bad:?}"
        );
    }
}

#[test]
fn a_grow_must_add_partitions_after_the_last() {
    let mut rng = SeededRng::new(13);
    let mut catalog = Catalog::new(Limits::default());
    let uid = create(&mut catalog, &mut rng, "a", &["a"]);
    let mut request = AlterStream::new(uid, 1);
    request.partitions = Some(3);
    let Plan::Write(Change::Grow {
        epoch,
        settings,
        added,
        token,
        ..
    }) = catalog.plan_alter(&request, &mut rng).unwrap()
    else {
        panic!("a grow is written")
    };
    let before = catalog.snapshot();
    let mut skipped = added.clone();
    skipped.remove(0);
    for bad in [Vec::new(), skipped] {
        let change = Change::Grow {
            uid,
            epoch,
            settings: settings.clone(),
            added: bad.clone(),
            token,
        };
        assert!(catalog.apply(&change).is_err(), "{bad:?}");
        assert_eq!(catalog.snapshot(), before);
    }
}
