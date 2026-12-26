// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Catalog and producer changes and snapshots read back as written, and a payload has one
//! meaning: whatever decodes encodes back to the same bytes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

use deras_core::share::Mode;
use deras_io::{Rng, SeededRng};
use deras_meta::codec::{
    DecodeError, Record, decode_change, decode_record, decode_snapshot, encode_change,
    encode_producer_change, encode_snapshot,
};
use deras_meta::{
    AlterStream, AlterSubscription, Catalog, Change, CreateStream, Limits, Plan, ProducerChange,
    ProducerIdLimits, ProducerIdSnapshot, ProducerIds, Start, Subscribe,
};
use deras_proto::RequestToken;
use deras_proto::api::ProducerId;
use proptest::prelude::*;

const NAMES: [&str; 6] = ["a", "b", "orders", "orders.eu", "x-1", "Y_2"];
const SUBJECTS: [&str; 6] = ["a.>", "b.*", "orders.>", "eu.*.created", "x", "y.z"];
const SETTINGS: [(&str, &str); 6] = [
    ("fsync", "interval:250"),
    ("fsync", "none"),
    ("retention_ms", "-1"),
    ("retention_bytes", "1073741824"),
    ("max_message_bytes", "2048"),
    ("timestamp_type", "append"),
];

/// Every change a random run of requests writes, each applied as the store
/// applies it, with the catalog it leaves.
fn changes(seed: u64) -> (Vec<Change>, Catalog) {
    let mut rng = SeededRng::new(seed);
    let mut catalog = Catalog::new(Limits::default());
    let mut written = Vec::new();
    for step in 0..40 {
        let token = if rng.chance(1, 2) {
            RequestToken::new(u128::from(rng.next_u64()) | 1)
        } else {
            RequestToken::new(0)
        };
        let live: Vec<_> = catalog
            .streams()
            .filter(|s| s.is_live())
            .map(|s| (s.uid, s.epoch, s.partitions.len()))
            .collect();
        let plan = match (rng.below(6), live.is_empty()) {
            (0, _) | (_, true) => {
                let name = NAMES[index(&mut rng, NAMES.len())];
                let subject = SUBJECTS[index(&mut rng, SUBJECTS.len())];
                let mut request = CreateStream::new(name, vec![subject]);
                request.partitions = u32::try_from(rng.below(5)).unwrap();
                request.settings = vec![SETTINGS[index(&mut rng, SETTINGS.len())]];
                request.token = token;
                catalog.plan_create(&request, &mut rng)
            }
            (1, false) => {
                let (uid, epoch, count) = live[index(&mut rng, live.len())];
                let mut request = AlterStream::new(uid, epoch);
                let (name, value) = SETTINGS[index(&mut rng, SETTINGS.len())];
                request.settings = vec![(name, rng.chance(3, 4).then_some(value))];
                if rng.chance(1, 2) {
                    request.partitions = Some(u32::try_from(count).unwrap() + 1);
                }
                request.token = token;
                catalog.plan_alter(&request, &mut rng)
            }
            (2, false) => {
                let (uid, epoch, _) = live[index(&mut rng, live.len())];
                catalog.plan_delete(uid, epoch, token)
            }
            (kind, false) => {
                let (uid, ..) = live[index(&mut rng, live.len())];
                let name = NAMES[index(&mut rng, 2)];
                let (setting, value) = [
                    ("retry", "schedule:1,2"),
                    ("max_deliveries", "-1"),
                    ("paused", "true"),
                ][index(&mut rng, 3)];
                let filter = ["", "a.b", "a.>, x"][index(&mut rng, 3)];
                let current = catalog.stream(uid).and_then(|s| s.subscription(name));
                match (kind, current.map(|s| s.epoch)) {
                    (3, _) | (_, None) => {
                        let mut request = Subscribe::new(uid, name);
                        request.mode = Mode::ALL[index(&mut rng, Mode::ALL.len())];
                        request.start = [Start::Earliest, Start::Latest, Start::Timestamp(-5)]
                            [index(&mut rng, 3)];
                        request.filter = filter;
                        request.settings = vec![(setting, value)];
                        request.token = token;
                        catalog.plan_subscribe(&request, &mut rng)
                    }
                    (4, Some(epoch)) => {
                        let mut request = AlterSubscription::new(uid, name, epoch);
                        request.filter = rng.chance(1, 2).then_some(filter);
                        request.settings = vec![(setting, rng.chance(3, 4).then_some(value))];
                        request.token = token;
                        catalog.plan_alter_subscription(&request)
                    }
                    _ => catalog.plan_unsubscribe(uid, name, token),
                }
            }
        };
        let Ok(Plan::Write(change)) = plan else {
            continue;
        };
        catalog.apply(&change).unwrap();
        let uid = change.stream();
        let follow = match change {
            Change::Create { .. } | Change::Grow { .. } if step % 7 == 3 => {
                Some(Change::Abort { uid })
            }
            Change::Create { .. } | Change::Grow { .. } => Some(Change::Commit { uid }),
            Change::Delete { .. } if step % 5 != 0 => Some(Change::Purge { uid }),
            _ => None,
        };
        written.push(change);
        if let Some(follow) = follow {
            catalog.apply(&follow).unwrap();
            written.push(follow);
        }
    }
    (written, catalog)
}

fn index(rng: &mut SeededRng, len: usize) -> usize {
    usize::try_from(rng.below(len as u64)).unwrap()
}

#[test]
fn every_kind_of_change_reads_back_and_replays_to_the_same_catalog() {
    // Tags 8 and 9 are of the producer IDs.
    let mut kinds = [false; 12];
    kinds[7..9].fill(true);
    for seed in 0..64 {
        let (written, catalog) = changes(seed);
        let mut replayed = Catalog::new(Limits::default());
        for change in &written {
            let mut bytes = Vec::new();
            encode_change(change, &mut bytes);
            let read = decode_change(&bytes).unwrap();
            assert_eq!(&read, change);
            replayed.apply(&read).unwrap();
            kinds[usize::from(bytes[1]) - 1] = true;
        }
        assert_eq!(replayed, catalog, "seed {seed}");
        let mut bytes = Vec::new();
        encode_snapshot(&catalog.snapshot(), &mut bytes);
        let restored = Catalog::restore(Limits::default(), decode_snapshot(&bytes).unwrap());
        assert_eq!(restored.unwrap(), catalog, "seed {seed}");
    }
    assert_eq!(kinds, [true; 12], "the runs write every kind of change");
}

#[test]
fn unknown_versions_and_short_or_long_payloads_are_refused() {
    let (written, catalog) = changes(1);
    let mut bytes = Vec::new();
    encode_change(&written[0], &mut bytes);
    bytes[0] = 2;
    assert_eq!(decode_change(&bytes), Err(DecodeError::Version(2)));
    bytes[0] = 1;
    for len in 0..bytes.len() {
        assert!(decode_change(&bytes[..len]).is_err(), "cut at {len}");
    }
    bytes.push(0);
    assert!(matches!(
        decode_change(&bytes),
        Err(DecodeError::Trailing(_))
    ));
    let mut snapshot = Vec::new();
    encode_snapshot(&catalog.snapshot(), &mut snapshot);
    for len in 0..snapshot.len() {
        assert!(decode_snapshot(&snapshot[..len]).is_err(), "cut at {len}");
    }
    // A count that claims more than the bytes hold allocates nothing.
    assert!(decode_snapshot(&[1, 0x53, 0xff, 0xff, 0xff, 0xff]).is_err());
}

proptest! {
    /// Bytes changed anywhere either fail to decode or decode to something
    /// that encodes back to exactly those bytes.
    #[test]
    fn a_payload_has_one_meaning(seed in 0u64..64, pick in any::<usize>(), flips in prop::collection::vec((any::<usize>(), any::<u8>()), 1..4)) {
        let (written, catalog) = changes(seed);
        let mut bytes = Vec::new();
        if pick % 4 == 0 {
            encode_snapshot(&catalog.snapshot(), &mut bytes);
        } else {
            encode_change(&written[pick % written.len()], &mut bytes);
        }
        for (at, value) in flips {
            let len = bytes.len();
            bytes[at % len] = value;
        }
        if let Ok(change) = decode_change(&bytes) {
            let mut again = Vec::new();
            encode_change(&change, &mut again);
            prop_assert_eq!(again, bytes.clone());
        }
        if let Ok(snapshot) = decode_snapshot(&bytes) {
            let mut again = Vec::new();
            encode_snapshot(&snapshot, &mut again);
            prop_assert_eq!(again, bytes);
        }
    }
}

proptest! {
    /// Changes read from a damaged log either apply or are refused with
    /// the catalog left as it was, as a node replaying its log needs, and
    /// whatever results survives a snapshot. The `catalog` fuzz target
    /// checks the same on arbitrary bytes.
    #[test]
    fn damaged_changes_apply_whole_or_not_at_all(seed in 0u64..64, flips in prop::collection::vec((any::<usize>(), any::<usize>(), any::<u8>()), 0..6), skip in any::<u64>()) {
        let (written, _) = changes(seed);
        let mut records: Vec<Vec<u8>> = written
            .iter()
            .map(|change| {
                let mut bytes = Vec::new();
                encode_change(change, &mut bytes);
                bytes
            })
            .collect();
        for (which, at, value) in flips {
            let record = &mut records[which % written.len()];
            let len = record.len();
            record[at % len] = value;
        }
        let mut catalog = Catalog::new(Limits::default());
        for (i, record) in records.iter().enumerate() {
            // Now and then a record goes missing altogether.
            if (skip >> (i % 64)) & 1 == 1 && i % 3 == 0 {
                continue;
            }
            if let Ok(change) = decode_change(record) {
                let before = catalog.snapshot();
                if catalog.apply(&change).is_err() {
                    prop_assert_eq!(catalog.snapshot(), before);
                }
            }
        }
        let mut bytes = Vec::new();
        encode_snapshot(&catalog.snapshot(), &mut bytes);
        let restored = Catalog::restore(Limits::default(), decode_snapshot(&bytes).unwrap()).unwrap();
        prop_assert_eq!(restored, catalog);
    }
}

#[test]
fn a_token_count_the_bytes_cannot_hold_is_refused_where_it_stands() {
    // A snapshot with no streams and 33 tokens claimed, 32 present: each
    // token is 33 bytes, so the count is refused before any token is read.
    let mut bytes = vec![1, 0x53];
    bytes.extend_from_slice(&0u32.to_le_bytes());
    let at = bytes.len();
    bytes.extend_from_slice(&33u32.to_le_bytes());
    for n in 1..=32u128 {
        bytes.extend_from_slice(&n.to_le_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&n.to_le_bytes());
    }
    assert_eq!(decode_snapshot(&bytes), Err(DecodeError::Short(at)));
    bytes[at] = 32;
    assert_eq!(decode_snapshot(&bytes).map(|s| s.tokens.len()), Ok(32));
}

/// Producer changes of every kind, and a snapshot that holds them.
fn producer_records() -> (Vec<ProducerChange>, ProducerIdSnapshot) {
    let mut ids = ProducerIds::new(
        ProducerIdLimits::DEFAULT
            .with_max_named(2)
            .with_forget_after_ms(10),
    );
    let mut written = Vec::new();
    let mut init = |ids: &mut ProducerIds, name, current, wall_ms| {
        let plan = ids.plan_init(name, current, wall_ms).unwrap();
        for change in &plan.changes {
            ids.apply(change).unwrap();
            written.push(change.clone());
        }
        if let Some(id) = plan.issued {
            ids.issued(id);
        }
        plan.producer
    };
    init(&mut ids, None, None, 0);
    let a = init(&mut ids, Some("app:orders/1"), None, 1);
    init(&mut ids, Some("app:orders/1"), Some(a), 2);
    init(&mut ids, Some("b"), None, 3);
    init(&mut ids, Some("c"), None, 20);
    (written, ids.snapshot())
}

#[test]
fn producer_changes_and_snapshots_read_back_as_written() {
    let (written, producers) = producer_records();
    let kinds: Vec<_> = written
        .iter()
        .map(|change| match change {
            ProducerChange::Reserve { .. } => "reserve",
            ProducerChange::Named { forget: None, .. } => "named",
            ProducerChange::Named {
                forget: Some(_), ..
            } => "named, forgetting",
            _ => "other",
        })
        .collect();
    assert_eq!(
        kinds,
        ["reserve", "named", "named", "named", "named, forgetting"]
    );
    for change in &written {
        let mut bytes = Vec::new();
        encode_producer_change(change, &mut bytes);
        assert_eq!(decode_record(&bytes), Ok(Record::Producer(change.clone())));
        assert!(decode_change(&bytes).is_err(), "not a stream change");
        for len in 0..bytes.len() {
            assert!(decode_record(&bytes[..len]).is_err(), "cut at {len}");
        }
    }
    let (_, catalog) = changes(3);
    let mut snapshot = catalog.snapshot();
    snapshot.producers = producers;
    let mut bytes = Vec::new();
    encode_snapshot(&snapshot, &mut bytes);
    assert_eq!(decode_snapshot(&bytes).as_ref(), Ok(&snapshot));
    // Cut anywhere in the producer section, or right after the tokens, it
    // no longer reads as written.
    let mut plain = Vec::new();
    encode_snapshot(&catalog.snapshot(), &mut plain);
    for len in plain.len()..bytes.len() {
        assert_ne!(
            decode_snapshot(&bytes[..len]).as_ref(),
            Ok(&snapshot),
            "cut at {len}"
        );
    }
    // An empty producer section is never written, so it is never read.
    let mut empty = plain.clone();
    empty.extend_from_slice(&[0; 12]);
    assert!(decode_snapshot(&empty).is_err());
}

proptest! {
    /// Producer records changed anywhere either fail to decode or decode
    /// to something that encodes back to exactly those bytes.
    #[test]
    fn a_producer_payload_has_one_meaning(pick in any::<usize>(), flips in prop::collection::vec((any::<usize>(), any::<u8>()), 1..4)) {
        let (written, producers) = producer_records();
        let mut bytes = Vec::new();
        if pick % 4 == 0 {
            let mut snapshot = Catalog::new(Limits::default()).snapshot();
            snapshot.producers = producers;
            encode_snapshot(&snapshot, &mut bytes);
        } else {
            encode_producer_change(&written[pick % written.len()], &mut bytes);
        }
        for (at, value) in flips {
            let len = bytes.len();
            bytes[at % len] = value;
        }
        if let Ok(Record::Producer(change)) = decode_record(&bytes) {
            let mut again = Vec::new();
            encode_producer_change(&change, &mut again);
            prop_assert_eq!(again, bytes.clone());
        }
        if let Ok(snapshot) = decode_snapshot(&bytes) {
            let mut again = Vec::new();
            encode_snapshot(&snapshot, &mut again);
            prop_assert_eq!(again, bytes);
        }
    }
}

#[test]
fn producer_ids_up_to_the_last_are_read_and_none_past_it() {
    let end_of_ids = ProducerId::MAX.get() + 1;
    let reserve = ProducerChange::Reserve { end: end_of_ids };
    let mut bytes = Vec::new();
    encode_producer_change(&reserve, &mut bytes);
    assert_eq!(decode_record(&bytes), Ok(Record::Producer(reserve)));
    let n = bytes.len();
    bytes[n - 8..].copy_from_slice(&(end_of_ids + 1).to_le_bytes());
    assert_eq!(
        decode_record(&bytes),
        Err(DecodeError::Invalid {
            what: "producer id",
            at: n - 8
        })
    );

    let mut plain = Vec::new();
    let mut snapshot = Catalog::new(Limits::default()).snapshot();
    encode_snapshot(&snapshot, &mut plain);
    snapshot.producers.reserved_end = end_of_ids;
    let mut bytes = Vec::new();
    encode_snapshot(&snapshot, &mut bytes);
    assert_eq!(decode_snapshot(&bytes).as_ref(), Ok(&snapshot));
    let at = plain.len();
    bytes[at..at + 8].copy_from_slice(&(end_of_ids + 1).to_le_bytes());
    assert_eq!(
        decode_snapshot(&bytes),
        Err(DecodeError::Invalid {
            what: "producer id",
            at
        })
    );
}

#[test]
fn a_named_producer_count_the_bytes_cannot_hold_is_refused_where_it_stands() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let plan = ids.plan_init(Some("a"), None, 0).unwrap();
    for change in &plan.changes {
        ids.apply(change).unwrap();
    }
    let mut snapshot = Catalog::new(Limits::default()).snapshot();
    let mut without_producers = Vec::new();
    encode_snapshot(&snapshot, &mut without_producers);
    snapshot.producers = ids.snapshot();
    let mut bytes = Vec::new();
    encode_snapshot(&snapshot, &mut bytes);
    // The section: the end of the reserved IDs, a count of one, and the
    // shortest entry there is: 2 + 1 bytes of name, the ID, the epoch,
    // no previous epoch, and the time.
    let at = without_producers.len() + 8;
    assert_eq!(bytes[at..at + 4], 1_u32.to_le_bytes());
    assert_eq!(bytes.len() - at - 4, 2 + 1 + 8 + 2 + 1 + 8);
    // One byte short of it, the count is refused before the entry is read.
    bytes.pop();
    assert_eq!(decode_snapshot(&bytes), Err(DecodeError::Short(at)));
}
