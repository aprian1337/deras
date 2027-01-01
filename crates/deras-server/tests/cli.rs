// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! CLI behaviour of the server binary.

use std::process::Command;

const SERVER: &str = env!("CARGO_BIN_EXE_deras-server");

#[test]
fn help_prints_usage_on_stdout_and_exits_zero() {
    for flag in ["--help", "-h"] {
        let output = Command::new(SERVER).arg(flag).output().unwrap();
        assert!(output.status.success(), "{flag}: {output:?}");
        assert!(output.stderr.is_empty(), "{flag}: unexpected error line");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(stdout.starts_with("usage: deras-server"));
        assert!(!stdout.contains("needs a value"));
    }
}

#[test]
fn version_prints_the_package_version_on_stdout_and_exits_zero() {
    for flag in ["--version", "-V"] {
        let output = Command::new(SERVER).arg(flag).output().unwrap();
        assert!(output.status.success(), "{flag}: {output:?}");
        assert!(output.stderr.is_empty(), "{flag}: unexpected error line");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            stdout,
            format!("deras-server {}\n", env!("CARGO_PKG_VERSION"))
        );
    }
}

#[test]
fn unknown_flags_still_fail_with_error_and_usage() {
    let output = Command::new(SERVER)
        .args(["--bogus", "1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("unknown option `--bogus`"));
    assert!(stderr.contains("usage: deras-server"));
    assert_eq!(output.stdout, Vec::<u8>::new());
}
