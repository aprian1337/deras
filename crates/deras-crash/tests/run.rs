// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The crash tester end to end: short kill runs on the file system the tests
//! run on, and the exit statuses CI goes by.

use std::path::PathBuf;
use std::process::{Command, Output};

/// A directory of its own for a run, gone at the end of the test.
struct Work(PathBuf);

impl Work {
    fn new(name: &str) -> Self {
        Self(std::env::temp_dir().join(format!("deras-crash-{name}-{}", std::process::id())))
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        let _removed = std::fs::remove_dir_all(&self.0);
    }
}

#[allow(
    clippy::expect_used,
    reason = "a test cannot continue without the binary"
)]
fn run(target: &str, work: &Work, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_deras-crash"))
        .args([target, "--work"])
        .arg(&work.0)
        .args(["--seed", "121", "--driver", "polling"])
        .args(extra)
        .output()
        .expect("the crash tester runs")
}

#[test]
fn a_short_kill_run_passes_and_says_what_it_did() {
    let work = Work::new("log");
    let out = run("run", &work, &["--cycles", "20"]);
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{text}");
    assert!(text.contains("20 cycles passed"), "{text}");
    assert!(work.0.join("acks.log").is_file());
}

#[test]
fn a_node_keeps_what_it_acknowledged_through_kills() {
    let work = Work::new("server");
    let out = run("server", &work, &["--cycles", "8"]);
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{text}");
    assert!(text.contains("8 cycles passed"), "{text}");
    assert!(
        text.contains("every record published is there once"),
        "{text}"
    );
    assert!(work.0.join("server.log").is_file());
}

#[test]
fn a_node_that_does_not_come_back_fails_the_run() {
    let work = Work::new("broken");
    let out = run("server", &work, &["--cycles", "2", "--server", "false"]);
    let text = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{text}");
    assert!(text.contains("does not start"), "{text}");
}

#[test]
fn a_run_that_cannot_start_exits_2_and_a_proof_that_finds_nothing_exits_1() {
    let work = Work::new("proof");
    std::fs::create_dir_all(&work.0).unwrap();
    std::fs::write(work.0.join("left-over"), b"x").unwrap();
    let out = run("run", &work, &["--cycles", "1"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("is not empty"));
    std::fs::remove_dir_all(&work.0).unwrap();

    // A kill keeps what the kernel was given, so without a power loss a
    // missing data sync loses nothing: the proof needs LazyFS.
    let args = ["--cycles", "3", "--drop-data-sync", "--expect-loss"];
    let out = run("run", &work, &args);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("expected to lose acknowledged data"));
}
