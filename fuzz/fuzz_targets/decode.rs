// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to the frame decoder as if they came off a socket.
//! It must never panic, every frame it returns must re-encode to the exact
//! bytes it came from, and a short buffer must ask for more than it has.

#![no_main]

use deras_proto::frame::{Decoded, HEADER_LEN, decode};
use libfuzzer_sys::fuzz_target;

/// Small enough that the fuzzer reaches the limit check often.
const MAX_LEN: u32 = 4096;

fuzz_target!(|data: &[u8]| {
    let mut rest = data;
    loop {
        match decode(rest, MAX_LEN) {
            Ok(Decoded::Frame(frame, used)) => {
                assert!((HEADER_LEN..=rest.len()).contains(&used));
                let mut wire = Vec::new();
                frame.encode(&mut wire).unwrap();
                assert_eq!(wire, rest[..used]);
                rest = &rest[used..];
            }
            Ok(Decoded::Incomplete { needed }) => {
                assert!(needed > rest.len());
                break;
            }
            Err(_) => break,
        }
    }
});
