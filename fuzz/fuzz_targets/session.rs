// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to a native protocol connection, as a client would
//! send them, after no handshake, a preamble, or a preamble and Hello. The
//! answers must not depend on how the bytes are cut into reads, every
//! answer must be a whole response to a request, and a closed or drained
//! connection must stay closed. The checks live in
//! `deras_server::fuzzing`, where the tests run them on stable Rust too.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| deras_server::fuzzing::session(data));
