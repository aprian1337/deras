// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to the frame decoder as if they came off a socket.
//! It must never panic, a short buffer must ask for more than it has, and
//! every frame it returns must re-encode to the bytes it came from. Each
//! frame's message and batches then go through their own decoders, which
//! must not panic either.

#![no_main]

use deras_fuzz::check_message;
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
                let header = frame
                    .header
                    .encode(frame.meta.len(), frame.data.len())
                    .unwrap();
                let sections = HEADER_LEN + frame.meta.len() + frame.data.len();
                let wire = &rest[..used];
                if used == sections {
                    assert_eq!(header, wire[..HEADER_LEN]);
                } else {
                    // A longer header: only its first 24 bytes are known.
                    assert!(used > sections);
                    assert_eq!(header[4..6], wire[4..6]);
                    assert_eq!(header[8..], wire[8..HEADER_LEN]);
                }
                let (before, data) = wire.split_at(used - frame.data.len());
                assert_eq!(frame.data, data);
                assert_eq!(frame.meta, &before[before.len() - frame.meta.len()..]);

                let mut covered = 0;
                for batch in frame.batches() {
                    match batch {
                        Ok(batch) => covered += batch.len(),
                        Err(_) => break,
                    }
                }
                assert!(covered <= frame.data.len());

                check_message(
                    frame.header.kind,
                    frame.header.api_key,
                    frame.header.api_version,
                    frame.meta,
                );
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
