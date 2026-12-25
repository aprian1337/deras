// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The real `deras-release` tool: what it prints where, and how it exits.

#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::process::Command;

use deras_release::SigningKey;

#[test]
fn the_private_key_goes_to_stdout_alone() {
    let run = |args: &[&str]| {
        let mut tool = Command::new(env!("CARGO_BIN_EXE_deras-release"));
        let output = tool.args(args).env_clear().output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (
            output.status.success(),
            text(output.stdout),
            text(output.stderr),
        )
    };
    let (done, private, said) = run(&["key"]);
    assert!(done);
    let key = SigningKey::from_hex(private.trim()).unwrap();
    assert_eq!(said.lines().last(), Some(key.public().to_hex().as_str()));

    let (done, printed, said) = run(&[]);
    assert_eq!((done, printed.as_str()), (false, ""));
    assert!(said.starts_with("error: usage: "), "{said}");
}

/// A list that is there and cannot be read must not be taken for a new one.
#[test]
fn a_list_that_cannot_be_read_is_not_a_missing_one() {
    let (_, seed) = SigningKey::generate().unwrap();
    let sign = |list: &str| {
        let mut tool = Command::new(env!("CARGO_BIN_EXE_deras-release"));
        let tool = tool.args(["sign", list]).env("DERAS_RELEASE_KEYS", &*seed);
        let output = tool.output().unwrap();
        assert!(!output.status.success());
        String::from_utf8(output.stderr).unwrap()
    };
    assert!(sign("not-there").contains("not-there is not there"));
    let here = sign(env!("CARGO_MANIFEST_DIR"));
    assert!(!here.contains("is not there"), "{here}");
}
