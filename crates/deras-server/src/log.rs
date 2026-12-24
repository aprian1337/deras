// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Minimal structured-enough logging to stderr until tracing arrives in M1.

use std::io::Write;

/// Writes one line to stderr, prefixed with the thread name. Errors are ignored:
/// a node must not stop because its log pipe closed.
pub(crate) fn line(message: &str) {
    let thread = std::thread::current();
    let name = thread.name().unwrap_or("main");
    let _ = writeln!(std::io::stderr().lock(), "[{name}] {message}");
}

/// Writes one warning line to stderr, as [`line`] does, marked so that it
/// stands out from progress lines.
pub(crate) fn warn(message: &str) {
    line(&format!("warning: {message}"));
}
