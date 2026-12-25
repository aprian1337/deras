// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subscriptions live and die with their stream, change by epochs as
//! streams do, and survive restarts and crashes with the dead-letter stream
//! they need (issue #198).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

use std::num::NonZeroU16;
use std::path::Path;

use deras_core::share::Mode;
use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, SeededRng};
use deras_meta::{
    AlterSubscription, Catalog, Change, CreateStream, Limits, NodeStore, Outcome, Start,
    StoreError, StoreOptions, Subscribe, SubscriptionMeta, SubscriptionName,
};
use deras_proto::error::ErrorCode;
use deras_proto::{RequestToken, StreamUid, SubscriptionUid};

const WALL_MS: i64 = 1_700_000_000_000;

struct Node {
    fs: MemFs,
    store: NodeStore<MemFs>,
    rng: SeededRng,
    orders: StreamUid,
}

fn open(fs: &MemFs) -> NodeStore<MemFs> {
    let mut options = StoreOptions::new(NonZeroU16::MIN);
    options.log.segment.preallocate_bytes = 4096;
    options.log.segment.write_buffer_bytes = 4096;
    options.limits.max_subscriptions = 3;
    options.limits.max_streams = 3;
    block_on(NodeStore::open(fs.clone(), "node", options))
        .unwrap()
        .0
}

fn node() -> Node {
    let fs = MemFs::new();
    block_on(async {
        fs.create_dir(Path::new("node")).await.unwrap();
        fs.sync_dir(Path::new("")).await.unwrap();
    });
    let mut store = open(&fs);
    let mut rng = SeededRng::new(5);
    let request = CreateStream::new("orders", vec!["orders.>"]);
    let orders = block_on(store.create(&request, &mut rng, WALL_MS))
        .unwrap()
        .stream();
    Node {
        fs,
        store,
        rng,
        orders,
    }
}

impl Node {
    fn subscribe(
        &mut self,
        request: &Subscribe<'_>,
    ) -> Result<(Outcome, Option<StreamUid>), StoreError> {
        block_on(self.store.subscribe(request, &mut self.rng, WALL_MS))
            .map(|done| (done.outcome, done.dead_letter))
    }

    fn alter(
        &mut self,
        request: &AlterSubscription<'_>,
    ) -> Result<(Outcome, Option<StreamUid>), StoreError> {
        block_on(
            self.store
                .alter_subscription(request, &mut self.rng, WALL_MS),
        )
        .map(|done| (done.outcome, done.dead_letter))
    }

    fn unsubscribe(&mut self, name: &str, token: u128) -> Result<Outcome, StoreError> {
        block_on(
            self.store
                .unsubscribe(self.orders, name, RequestToken::new(token)),
        )
    }

    fn get(&self, name: &str) -> Option<&SubscriptionMeta> {
        self.store
            .catalog()
            .live(self.orders)
            .unwrap()
            .subscription(name)
    }

    fn streams(&self) -> Vec<String> {
        let streams = self.store.catalog().streams();
        streams.map(|s| s.name.to_string()).collect()
    }

    fn reopen(&mut self) {
        self.fs.crash();
        self.store = open(&self.fs);
    }
}

/// The code and message of a refusal, which leaves the store in use.
fn refused<T: std::fmt::Debug>(result: Result<T, StoreError>) -> (ErrorCode, String) {
    match result.unwrap_err() {
        StoreError::Refused(error) => (error.code(), error.to_string()),
        other => panic!("{other}"),
    }
}

#[test]
fn a_subscription_is_made_with_its_dead_letter_stream_and_kept() {
    let mut node = node();
    let mut request = Subscribe::new(node.orders, "billing");
    request.mode = Mode::KeyShared;
    request.filter = "orders.eu.>, orders.us.>";
    request.start = Start::Earliest;
    request.settings = vec![("max_deliveries", "3")];
    let (outcome, dead_letter) = node.subscribe(&request).unwrap();
    assert_eq!(outcome, Outcome::Changed(node.orders));
    assert_eq!(node.streams(), ["orders", "orders.dlq"]);
    let dlq = node.store.catalog().named("orders.dlq").unwrap();
    assert_eq!(dead_letter, Some(dlq.uid));
    assert_eq!((dlq.partitions.len(), dlq.subjects.len()), (1, 0));
    assert_eq!(dlq.settings.get("retention_ms"), Some("-1"));
    assert_eq!(dlq.settings.get("keep_unread"), Some("false"));

    // The next one finds the stream there.
    let shared = Subscribe::new(node.orders, "shipping");
    assert_eq!(node.subscribe(&shared).unwrap().1, None);
    for _ in 0..2 {
        let made = node.get("billing").unwrap();
        assert_eq!((made.epoch, made.mode), (1, Mode::KeyShared));
        assert_eq!(made.start, Start::Earliest);
        assert_eq!(made.config().max_deliveries, 3);
        let filter = made.filter.as_ref().unwrap().patterns();
        let filter: Vec<String> = filter.iter().map(ToString::to_string).collect();
        assert_eq!(filter, ["orders.eu.>", "orders.us.>"]);
        assert_eq!(node.get("shipping").unwrap().filter, None);
        assert_ne!(made.uid, node.get("shipping").unwrap().uid);
        node.reopen();
    }
}

#[test]
fn a_subscription_that_drops_its_dead_letters_needs_no_stream_for_them() {
    let mut node = node();
    let mut request = Subscribe::new(node.orders, "metrics");
    request.settings = vec![("dead_letter", "false")];
    assert_eq!(node.subscribe(&request).unwrap().1, None);
    assert_eq!(node.streams(), ["orders"]);

    let mut keep = AlterSubscription::new(node.orders, "metrics", 1);
    keep.settings = vec![("dead_letter", None)];
    let (outcome, dead_letter) = node.alter(&keep).unwrap();
    assert_eq!(outcome, Outcome::Changed(node.orders));
    assert!(dead_letter.is_some(), "it needs one from here on");
    assert_eq!(node.streams(), ["orders", "orders.dlq"]);
}

#[test]
fn a_change_needs_the_newest_epoch_and_keeps_what_it_does_not_name() {
    let mut node = node();
    let mut request = Subscribe::new(node.orders, "billing");
    request.filter = "orders.eu.>";
    request.settings = vec![("max_deliveries", "3")];
    node.subscribe(&request).unwrap();
    let uid = node.get("billing").unwrap().uid;

    let mut pause = AlterSubscription::new(node.orders, "billing", 1);
    pause.settings = vec![("paused", Some("true"))];
    node.alter(&pause).unwrap();
    let now = node.get("billing").unwrap();
    assert_eq!((now.uid, now.epoch), (uid, 2));
    assert!(now.config().paused && now.config().max_deliveries == 3);
    assert!(now.filter.is_some());

    let (code, message) = refused(node.alter(&pause));
    assert_eq!(code, ErrorCode::INVALID_REQUEST);
    assert!(message.contains("billing"), "{message}");
    pause.expected_epoch = 2;
    let same = node.alter(&pause).unwrap();
    assert_eq!(same, (Outcome::Unchanged(node.orders), None));
    let mut all = AlterSubscription::new(node.orders, "billing", 2);
    all.filter = Some("");
    node.alter(&all).unwrap();
    let now = node.get("billing").unwrap();
    assert_eq!((now.epoch, &now.filter), (3, &None));
    assert!(now.config().paused);
}

#[test]
fn requests_that_cannot_work_are_refused_with_the_right_code() {
    let mut node = node();
    let orders = node.orders;
    node.subscribe(&Subscribe::new(orders, "billing")).unwrap();
    let made = node.store.catalog().snapshot();

    let mut bad_filter = Subscribe::new(orders, "eu");
    bad_filter.filter = "orders..eu";
    let mut bad_setting = Subscribe::new(orders, "eu");
    bad_setting.settings = vec![("max_delivery", "3")];
    let stranger = StreamUid::new(9);
    for (request, code, says) in [
        (
            Subscribe::new(orders, "billing"),
            ErrorCode::SUBSCRIPTION_EXISTS,
            "billing",
        ),
        (
            Subscribe::new(orders, "bad name"),
            ErrorCode::INVALID_REQUEST,
            "byte 3 of the name",
        ),
        (bad_filter, ErrorCode::INVALID_SUBJECT, "byte 7"),
        (bad_setting, ErrorCode::INVALID_CONFIG, "max_deliveries"),
        (
            Subscribe::new(stranger, "eu"),
            ErrorCode::UNKNOWN_STREAM,
            "",
        ),
    ] {
        let (found, message) = refused(node.subscribe(&request));
        assert_eq!(found, code, "{message}");
        assert!(message.contains(says), "{message}");
    }
    let unknown = AlterSubscription::new(orders, "nobody", 1);
    let (code, message) = refused(node.alter(&unknown));
    assert_eq!(code, ErrorCode::UNKNOWN_SUBSCRIPTION, "{message}");
    let (code, _) = refused(node.unsubscribe("nobody", 0));
    assert_eq!(code, ErrorCode::UNKNOWN_SUBSCRIPTION);
    assert_eq!(node.store.catalog().snapshot(), made, "nothing changed");

    for name in ["b", "c"] {
        node.subscribe(&Subscribe::new(orders, name)).unwrap();
    }
    let (code, message) = refused(node.subscribe(&Subscribe::new(orders, "d")));
    assert_eq!(code, ErrorCode::INVALID_REQUEST, "{message}");
    assert!(message.contains('3'), "{message}");
}

/// The limits on streams and names hold for dead-letter streams too, and the
/// subscription is not made without the one it needs.
#[test]
fn a_dead_letter_stream_that_cannot_be_made_refuses_the_subscription() {
    let mut node = node();
    let long = "a".repeat(deras_meta::MAX_NAME_LEN - 2);
    let request = CreateStream::new(&long, vec!["long"]);
    let long = block_on(node.store.create(&request, &mut node.rng, WALL_MS))
        .unwrap()
        .stream();
    let (_, message) = refused(node.subscribe(&Subscribe::new(long, "s")));
    assert!(message.contains(".dlq"), "{message}");

    let request = CreateStream::new("third", vec!["third"]);
    block_on(node.store.create(&request, &mut node.rng, WALL_MS)).unwrap();
    let (code, _) = refused(node.subscribe(&Subscribe::new(node.orders, "s")));
    assert_eq!(code, ErrorCode::INVALID_REQUEST);
    assert!(node.get("s").is_none());
    let mut without = Subscribe::new(node.orders, "s");
    without.settings = vec![("dead_letter", "false")];
    node.subscribe(&without).unwrap();
}

#[test]
fn a_retry_with_the_same_token_acts_once() {
    let mut node = node();
    let mut request = Subscribe::new(node.orders, "billing");
    request.token = RequestToken::new(1);
    node.subscribe(&request).unwrap();
    let uid = node.get("billing").unwrap().uid;
    let again = (Outcome::Unchanged(node.orders), None);
    assert_eq!(node.subscribe(&request).unwrap(), again);
    assert_eq!(node.get("billing").unwrap().uid, uid);

    let mut pause = AlterSubscription::new(node.orders, "billing", 1);
    pause.settings = vec![("paused", Some("true"))];
    pause.token = RequestToken::new(2);
    node.alter(&pause).unwrap();
    let retried = node.alter(&pause).unwrap().0;
    assert_eq!(retried, Outcome::Unchanged(node.orders));
    assert_eq!(node.get("billing").unwrap().epoch, 2);

    // A token is for one request: another kind, or another name, is refused.
    pause.token = RequestToken::new(1);
    let (code, _) = refused(node.alter(&pause));
    assert_eq!(code, ErrorCode::INVALID_REQUEST);
    let mut other = Subscribe::new(node.orders, "shipping");
    other.token = RequestToken::new(1);
    let (code, _) = refused(node.subscribe(&other));
    assert_eq!(code, ErrorCode::UNKNOWN_SUBSCRIPTION);

    for expected in [
        Outcome::Changed(node.orders),
        Outcome::Unchanged(node.orders),
    ] {
        assert_eq!(node.unsubscribe("billing", 3).unwrap(), expected);
        assert!(node.get("billing").is_none());
        node.reopen();
    }
    node.subscribe(&Subscribe::new(node.orders, "billing"))
        .unwrap();
    assert_ne!(node.get("billing").unwrap().uid, uid, "a new one");
}

#[test]
fn changes_that_do_not_fit_are_refused_and_change_nothing() {
    let mut node = node();
    node.subscribe(&Subscribe::new(node.orders, "billing"))
        .unwrap();
    let before = node.store.catalog().snapshot();
    let mut catalog = Catalog::restore(Limits::default(), before.clone()).unwrap();
    let uid = node.orders;
    let token = None;
    let made = node.get("billing").unwrap().clone();
    let with = |change: fn(&mut SubscriptionMeta)| {
        let mut subscription = made.clone();
        subscription.epoch = 2;
        change(&mut subscription);
        subscription
    };
    let subscribe = |subscription| Change::Subscribe {
        uid,
        subscription,
        token,
    };
    let alter = |subscription| Change::AlterSubscription {
        uid,
        subscription,
        token,
    };
    let other = SubscriptionUid::new(77);
    for change in [
        subscribe(with(|s| s.epoch = 1)),
        subscribe(with(|s| (s.epoch, s.uid) = (1, SubscriptionUid::new(77)))),
        alter(with(|s| s.epoch = 1)),
        alter(with(|s| s.epoch = 3)),
        alter(with(|s| s.uid = SubscriptionUid::new(77))),
        alter(with(|s| s.mode = Mode::Exclusive)),
        alter(with(|s| s.start = Start::Earliest)),
        Change::Unsubscribe {
            uid,
            subscription: other,
            token,
        },
        Change::Unsubscribe {
            uid: StreamUid::new(9),
            subscription: made.uid,
            token,
        },
    ] {
        assert!(catalog.apply(&change).is_err(), "{change:?}");
        assert_eq!(catalog.snapshot(), before);
    }
    catalog.apply(&alter(with(|_| {}))).unwrap();
}

#[test]
fn a_snapshot_with_a_subscription_twice_is_refused() {
    let mut node = node();
    node.subscribe(&Subscribe::new(node.orders, "billing"))
        .unwrap();
    let whole = node.store.catalog().snapshot();
    let with = |uid: Option<u128>, name: &str| {
        let mut snapshot = whole.clone();
        let mut streams = snapshot.streams.iter_mut();
        let has = streams.find(|s| !s.subscriptions.is_empty()).unwrap();
        let subscriptions = &mut has.subscriptions;
        let mut second = subscriptions[0].clone();
        second.uid = uid.map_or(second.uid, SubscriptionUid::new);
        second.name = SubscriptionName::new(name).unwrap();
        subscriptions.push(second);
        Catalog::restore(Limits::default(), snapshot)
    };
    assert!(with(Some(77), "shipping").is_ok());
    assert!(with(Some(77), "billing").is_err(), "the same name");
    assert!(with(None, "shipping").is_err(), "the same ID");
}

/// Wherever a crash comes, the subscription is there with its dead-letter
/// stream or not at all, and a retry makes it.
#[test]
fn a_crash_while_subscribing_never_leaves_one_without_its_dead_letters() {
    let mut points = 0;
    for halt in 0.. {
        assert!(halt < 1000, "it never finished");
        let mut node = node();
        let mut request = Subscribe::new(node.orders, "billing");
        request.token = RequestToken::new(1);
        node.fs.faults().halt_after(halt);
        let done = node.subscribe(&request).is_ok();
        if !done {
            assert!(
                matches!(node.unsubscribe("billing", 0), Err(StoreError::Poisoned)),
                "no change until it is opened again"
            );
        }
        node.reopen();
        let made = node.get("billing").is_some();
        let dead_letters = node.streams().contains(&"orders.dlq".to_owned());
        assert!(dead_letters || !made, "at {halt}");
        assert!(made || !done, "at {halt}");
        node.subscribe(&request).unwrap();
        assert_eq!(node.streams(), ["orders", "orders.dlq"], "at {halt}");
        assert_eq!(node.get("billing").unwrap().epoch, 1);
        if done {
            break;
        }
        points += 1;
    }
    assert!(points >= 6, "crashed at {points} points");
}
