// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Minimal structured-enough logging to stderr until tracing arrives in M1.

use std::cell::RefCell;
use std::io::Write;
use std::sync::Arc;

/// Takes the log lines of a node that runs inside another program.
pub(crate) type Sink = Arc<dyn Fn(&str) + Send + Sync>;

thread_local! {
    /// Where the lines of this thread go; stderr if not set. A shard logs
    /// only from its own thread, so each embedded node keeps its own.
    static SINK: RefCell<Option<Sink>> = const { RefCell::new(None) };
}

/// Sends the lines of this thread to `sink` from now on.
pub(crate) fn redirect(sink: Sink) {
    SINK.with_borrow_mut(|slot| *slot = Some(sink));
}

/// Writes one line to stderr, prefixed with the thread name, or to where this
/// thread's lines go instead. Errors are ignored: a node must not stop
/// because its log pipe closed.
pub(crate) fn line(message: &str) {
    if let Some(sink) = SINK.with_borrow(Clone::clone) {
        sink(message);
        return;
    }
    let thread = std::thread::current();
    let name = thread.name().unwrap_or("main");
    let _ = writeln!(std::io::stderr().lock(), "[{name}] {message}");
}

/// Writes one warning line to stderr, as [`line`] does, marked so that it
/// stands out from progress lines.
pub(crate) fn warn(message: &str) {
    line(&format!("warning: {message}"));
}
