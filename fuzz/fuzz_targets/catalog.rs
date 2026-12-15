// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads stream catalog records made of arbitrary bytes, as a damaged or
//! hand-edited metadata log could hold (issue #85). Decoding must return a
//! change or an error, never panic, and a record that decodes must encode
//! back to the same bytes, so every record has one meaning.
//!
//! The first byte picks a mode. In even modes the rest is one change and
//! one snapshot. In odd modes the rest is a run of changes, each behind a
//! two-byte length, applied in order to an empty catalog as a node does at
//! startup: each must apply or be refused, and the catalog that results
//! must survive a snapshot unchanged.

#![no_main]

use deras_meta::codec::{decode_change, decode_snapshot, encode_change, encode_snapshot};
use deras_meta::{Catalog, Limits};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    if mode % 2 == 0 {
        if let Ok(change) = decode_change(rest) {
            let mut again = Vec::new();
            encode_change(&change, &mut again);
            assert_eq!(again, rest, "a change reads back as other bytes");
        }
        if let Ok(snapshot) = decode_snapshot(rest) {
            let mut again = Vec::new();
            encode_snapshot(&snapshot, &mut again);
            assert_eq!(again, rest, "a snapshot reads back as other bytes");
            let _ = Catalog::restore(Limits::DEFAULT, snapshot);
        }
        return;
    }
    let mut catalog = Catalog::new(Limits::DEFAULT);
    let mut rest = rest;
    while let Some((len, tail)) = rest.split_first_chunk::<2>() {
        let len = usize::from(u16::from_le_bytes(*len)).min(tail.len());
        let (record, tail) = tail.split_at(len);
        rest = tail;
        if let Ok(change) = decode_change(record) {
            let before = catalog.snapshot();
            if catalog.apply(&change).is_err() {
                assert_eq!(catalog.snapshot(), before, "a refused change changed the catalog");
            }
        }
    }
    let mut bytes = Vec::new();
    encode_snapshot(&catalog.snapshot(), &mut bytes);
    let restored = Catalog::restore(Limits::DEFAULT, decode_snapshot(&bytes).unwrap()).unwrap();
    assert_eq!(restored, catalog, "the catalog changed across a snapshot");
});
