// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads stream catalog and producer ID records made of arbitrary bytes, as
//! a damaged or hand-edited metadata log could hold (issues #85, #86).
//! Decoding must return a change or an error, never panic, and a record
//! that decodes must encode back to the same bytes, so every record has one
//! meaning.
//!
//! The first byte picks a mode. In even modes the rest is one change and
//! one snapshot. In odd modes the rest is a run of changes, each behind a
//! two-byte length, applied in order to an empty catalog as a node does at
//! startup: each must apply or be refused without a trace, and the catalog
//! and producer IDs that result must survive a snapshot unchanged.

#![no_main]

use deras_meta::codec::{
    Record, decode_record, decode_snapshot, encode_change, encode_producer_change, encode_snapshot,
};
use deras_meta::{Catalog, Limits, ProducerIdLimits, ProducerIds};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    if mode % 2 == 0 {
        if let Ok(record) = decode_record(rest) {
            let mut again = Vec::new();
            match &record {
                Record::Stream(change) => encode_change(change, &mut again),
                Record::Producer(change) => encode_producer_change(change, &mut again),
                _ => unreachable!("a record decodes to a kind this target knows"),
            }
            assert_eq!(again, rest, "a change reads back as other bytes");
        }
        if let Ok(snapshot) = decode_snapshot(rest) {
            let mut again = Vec::new();
            encode_snapshot(&snapshot, &mut again);
            assert_eq!(again, rest, "a snapshot reads back as other bytes");
            let _ = ProducerIds::restore(ProducerIdLimits::DEFAULT, snapshot.producers.clone());
            let _ = Catalog::restore(Limits::DEFAULT, snapshot);
        }
        return;
    }
    let mut catalog = Catalog::new(Limits::DEFAULT);
    // A small limit, so runs of records reach it.
    let limits = ProducerIdLimits::DEFAULT.with_max_named(4);
    let mut producers = ProducerIds::new(limits);
    let mut rest = rest;
    while let Some((len, tail)) = rest.split_first_chunk::<2>() {
        let len = usize::from(u16::from_le_bytes(*len)).min(tail.len());
        let (record, tail) = tail.split_at(len);
        rest = tail;
        match decode_record(record) {
            Ok(Record::Stream(change)) => {
                let before = catalog.snapshot();
                if catalog.apply(&change).is_err() {
                    assert_eq!(
                        catalog.snapshot(),
                        before,
                        "a refused change changed the catalog"
                    );
                }
            }
            Ok(Record::Producer(change)) => {
                let before = producers.snapshot();
                if producers.apply(&change).is_err() {
                    assert_eq!(
                        producers.snapshot(),
                        before,
                        "a refused change changed the IDs"
                    );
                }
            }
            Ok(_) | Err(_) => {}
        }
    }
    let mut snapshot = catalog.snapshot();
    snapshot.producers = producers.snapshot();
    let mut bytes = Vec::new();
    encode_snapshot(&snapshot, &mut bytes);
    let decoded = decode_snapshot(&bytes).unwrap();
    let restored_ids = ProducerIds::restore(limits, decoded.producers.clone()).unwrap();
    assert_eq!(
        restored_ids.snapshot(),
        producers.snapshot(),
        "the IDs changed across a snapshot"
    );
    let restored = Catalog::restore(Limits::DEFAULT, decoded).unwrap();
    assert_eq!(restored, catalog, "the catalog changed across a snapshot");
});
