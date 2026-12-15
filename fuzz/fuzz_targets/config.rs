// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Loads node configurations built from arbitrary bytes: a TOML file, either
//! raw or made of lines that are mostly well formed, `DERAS_*` variables,
//! option flags, a command line, and a CPU count. Every input must either
//! load or come back with problems that each have a fix, a loaded
//! configuration must take every value from the right source, and what
//! `config show` prints must load back to the same values. The checks live
//! in `deras_server::fuzzing`, where the tests run them on stable Rust too.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| deras_server::fuzzing::config(data));
