// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What the server binary says about itself. Unlike the tests in `config.rs`,
//! these need nothing from Unix, so they also run where a contributor builds
//! on Windows.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] functions; a failure should stop the test"
)]

use std::process::{Command, Output};

/// Runs the binary with `args`. The data directory is one it cannot create,
/// so a node that starts by mistake fails instead of running on.
fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_deras-server"))
        .env(
            "DERAS_DATA_DIR",
            concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml/data"),
        )
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn help_prints_usage_on_stdout_and_exits_zero() {
    for flag in ["--help", "-h"] {
        let output = run(&[flag]);
        assert!(output.status.success(), "{flag}: {output:?}");
        assert!(output.stderr.is_empty(), "{flag}: {output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            stdout.starts_with("Runs a Deras node, "),
            "{flag}: {stdout}"
        );
        for listed in ["-h, --help", "-V, --version"] {
            assert!(stdout.contains(listed), "{flag} lists {listed}: {stdout}");
        }
    }
}

#[test]
fn version_prints_the_package_version_on_stdout_and_exits_zero() {
    for flag in ["--version", "-V"] {
        let output = run(&[flag]);
        assert!(output.status.success(), "{flag}: {output:?}");
        assert!(output.stderr.is_empty(), "{flag}: {output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(stdout, format!("deras {}\n", env!("CARGO_PKG_VERSION")));
    }
}

#[test]
fn an_unknown_flag_fails_and_points_at_the_help() {
    let output = run(&["--bogus", "1"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("unknown option `--bogus`"), "{stderr}");
    assert!(stderr.contains("--help"), "{stderr}");
}
