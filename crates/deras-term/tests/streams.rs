// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `write_stdout` and `write_stderr` reach the real streams. The test runs
//! its own binary again as the child that writes, since the test harness
//! only captures `print!`, not direct writes.

use std::process::Command;

/// Set in the child's environment to make `child_writes` write.
const CHILD: &str = "DERAS_TERM_STREAMS_CHILD";

/// Writes to both streams when run as the child; otherwise does nothing.
#[test]
fn child_writes() {
    if std::env::var_os(CHILD).is_some() {
        deras_term::write_stderr("to stderr\n");
        deras_term::write_stdout("to stdout\n").unwrap();
    }
}

#[test]
fn writes_reach_the_streams() {
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_writes", "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stdout}{stderr}");
    // The harness writes its own words on the same line, so match the end.
    assert!(stdout.contains("to stdout\n"), "{stdout}");
    assert!(!stdout.contains("to stderr"), "{stdout}");
    assert!(stderr.contains("to stderr\n"), "{stderr}");
    assert!(!stderr.contains("to stdout"), "{stderr}");
}
