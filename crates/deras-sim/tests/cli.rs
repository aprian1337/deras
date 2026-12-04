// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The `deras-sim` binary reports results and errors through its exit status.

use std::process::{Command, Output};

#[allow(
    clippy::expect_used,
    reason = "a test cannot continue without the binary"
)]
fn deras_sim(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_deras-sim"))
        .args(args)
        .output()
        .expect("deras-sim runs")
}

#[test]
fn one_seed_prints_its_trace_and_succeeds() {
    let output = deras_sim(&["--seed", "7"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(stdout.starts_with("seed 7: "), "{stdout}");
    assert!(stdout.contains("all invariants held"), "{stdout}");
}

#[test]
fn a_range_of_seeds_prints_a_summary() {
    let output = deras_sim(&["--seeds", "3", "--from", "10"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(stdout.contains("3 seeds"), "{stdout}");
    assert!(stdout.contains("0 failed"), "{stdout}");
}

#[test]
fn an_unknown_argument_is_named_and_fails() {
    let output = deras_sim(&["--bogus"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(stderr.starts_with("unknown argument `--bogus`"), "{stderr}");
    assert!(stderr.contains("usage: deras-sim"), "{stderr}");
}
