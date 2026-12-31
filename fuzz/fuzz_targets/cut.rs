// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads what a partition keeps from arbitrary bytes, as after a bad disk
//! (ADR 0020), and goes on with it. Reading must return a cut or an error,
//! never panic. A cut that is read must hold up whatever is done with it, only
//! ever move up, and read back as it is written.

#![no_main]

use deras_core::cut::Cut;
use deras_proto::subject::{Pattern, Subject};
use libfuzzer_sys::fuzz_target;

const NAMES: [&str; 4] = ["a", "a.b", "b", "c.d"];
const PATTERNS: [&str; 3] = ["a", "a.>", "*"];

fn encoded(cut: &Cut) -> Vec<u8> {
    let mut bytes = Vec::new();
    cut.encode(&mut bytes);
    bytes
}

fuzz_target!(|data: &[u8]| {
    // The first bytes say what is done, the rest is the file.
    let (steps, file) = data.split_at(data.len().min(8));
    let Ok(mut cut) = Cut::decode(file) else {
        return;
    };
    for (at, step) in steps.iter().enumerate() {
        let start = cut.start();
        let next = cut.next();
        let part = u64::from(step >> 3);
        match step & 7 {
            0 => cut.trim(None),
            1 => cut.trim(Some(next.saturating_sub(part))),
            2 => {
                let _ = cut.purge(next.saturating_sub(part), None);
            }
            3 => {
                let pattern = PATTERNS[at % PATTERNS.len()];
                let pattern = Pattern::new(pattern).ok();
                let _ = cut.purge(next.saturating_sub(part), pattern.as_ref());
            }
            4 => cut.release(next.saturating_sub(part)),
            5 => {
                cut.sweep(i64::from(*step) << 40, 1 + at);
            }
            _ if next < u64::MAX / 2 => {
                cut.append(next, 1 + part, 100);
                let name = NAMES[at % NAMES.len()];
                if let Ok(subject) = Subject::new(name)
                    && cut.limits().reads_subjects()
                {
                    for offset in next..=next + part {
                        cut.record(subject, offset, 0, 10);
                    }
                }
            }
            _ => {}
        }
        assert!(cut.start() >= start, "it moved down");
        assert!(cut.start() <= cut.next());
    }
    let bytes = encoded(&cut);
    let again = Cut::decode(&bytes).expect("it reads what it wrote");
    assert_eq!(encoded(&again), bytes);
});
