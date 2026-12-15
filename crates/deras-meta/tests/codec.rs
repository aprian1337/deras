// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Catalog changes and snapshots read back as written, and a payload has one
//! meaning: whatever decodes encodes back to the same bytes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail loudly, as clippy.toml lets tests do"
)]

use deras_io::{Rng, SeededRng};
use deras_meta::codec::{
    DecodeError, decode_change, decode_snapshot, encode_change, encode_snapshot,
};
use deras_meta::{AlterStream, Catalog, Change, CreateStream, Limits, Plan};
use deras_proto::RequestToken;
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
        let plan = match (rng.below(3), live.is_empty()) {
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
            _ => {
                let (uid, epoch, _) = live[index(&mut rng, live.len())];
                catalog.plan_delete(uid, epoch, token)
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
    let mut kinds = [false; 7];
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
    assert_eq!(kinds, [true; 7], "the runs write every kind of change");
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
