// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to the Rust SDK, as a server would send them. The
//! frames must not depend on how the bytes are cut into reads, and every
//! record read must lie inside its batch. The checks live in
//! `deras::fuzzing`, where the tests run them on stable Rust too.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| deras::fuzzing::client(data));
