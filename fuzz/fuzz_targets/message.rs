// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to the message decoders of every API. The first
//! byte picks the API and the second the kind; the rest is the message.
//! Decoding must never panic, and whatever decodes must re-encode to a
//! canonical form that decodes to the same message.

#![no_main]

use deras_fuzz::check_message;
use deras_proto::api::ApiKey;
use deras_proto::frame::Kind;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let [api, kind, meta @ ..] = data else { return };
    // Kinds 1 to 3 carry a message; the fuzzer reaches them by mod 3.
    let Some(kind) = Kind::from_u8(kind % 3 + 1) else {
        return;
    };
    // Keys 0 to 15 cover every M1 API and a few that do not exist.
    check_message(kind, ApiKey::new(u16::from(api % 16)), 0, meta);
});
