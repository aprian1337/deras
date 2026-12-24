// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The crash tester end to end: a short kill run on the file system the
//! tests run on, and the exit statuses CI goes by.

use std::path::Path;
use std::process::{Command, Output};

#[allow(
    clippy::expect_used,
    reason = "a test cannot continue without the binary"
)]
fn run(work: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_deras-crash"))
        .args(["run", "--work"])
        .arg(work)
        .args(["--seed", "121", "--driver", "polling"])
        .args(extra)
        .output()
        .expect("the crash tester runs")
}

#[test]
fn a_short_kill_run_passes_and_says_what_it_did() {
    let dir = std::env::temp_dir().join(format!("deras-crash-test-{}", std::process::id()));
    let out = run(&dir, &["--cycles", "20"]);
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{text}");
    assert!(text.contains("20 cycles passed"), "{text}");
    assert!(dir.join("acks.log").is_file());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_run_that_cannot_start_exits_2_and_a_proof_that_finds_nothing_exits_1() {
    let dir = std::env::temp_dir().join(format!("deras-crash-proof-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("left-over"), b"x").unwrap();
    let out = run(&dir, &["--cycles", "1"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("is not empty"));
    std::fs::remove_dir_all(&dir).unwrap();

    // A kill keeps what the kernel was given, so without a power loss a
    // missing data sync loses nothing: the proof needs LazyFS.
    let out = run(
        &dir,
        &["--cycles", "3", "--drop-data-sync", "--expect-loss"],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("expected to lose acknowledged data"));
    std::fs::remove_dir_all(&dir).unwrap();
}
