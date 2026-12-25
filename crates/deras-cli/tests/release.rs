// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The real `deras` program with a release list of its own: `version
//! --check`, `upgrade`, and the notice that only a person at a terminal
//! sees.

#![cfg(unix)]
#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::fs::File;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use deras_release::{Artifact, Manifest, Release, Severity, SigningKey, sha256};
use jiff::{Timestamp, ToSpan as _};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use tempfile::TempDir;

/// This program, as the installer left it, beside a release list.
struct Installed {
    home: TempDir,
}

impl Installed {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(home.path().join(".config/deras-cli")).unwrap();
        let installed = Self { home };
        let prefix = Path::new(env!("CARGO_BIN_EXE_deras")).parent().unwrap();
        let receipt = serde_json::json!({ "install_prefix": prefix });
        std::fs::write(installed.receipt(), receipt.to_string()).unwrap();
        installed
    }

    fn receipt(&self) -> PathBuf {
        let config = self.home.path().join(".config/deras-cli");
        config.join("deras-cli-receipt.json")
    }

    /// Lists `releases` for as many days as this from now on.
    fn list(&self, serial: u64, days: i64, releases: Vec<Release>) {
        let manifest = Manifest {
            serial,
            expires: Timestamp::now() + (days * 24).hours(),
            releases,
        };
        let text = manifest.sign(&[&key()]);
        std::fs::write(self.home.path().join("releases.json"), text).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_deras"));
        command
            .args(args)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.home.path())
            .env("DERAS_UPDATE_URL", self.home.path().join("releases.json"))
            .env("DERAS_TEST_RELEASE_KEYS", key().public().to_hex())
            .stdin(Stdio::null());
        command
    }

    fn json(&self, args: &[&str]) -> serde_json::Value {
        let mut command = self.command(args);
        let output = command.args(["--output", "json"]).output().unwrap();
        let said = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{said}");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn fails(&self, args: &[&str]) -> String {
        failed(&mut self.command(args))
    }
}

fn failed(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    String::from_utf8(output.stderr).unwrap()
}

fn key() -> SigningKey {
    SigningKey::from_hex(&"07".repeat(32)).unwrap()
}

fn release(version: &str, upgrade_from: &str) -> Release {
    Release {
        version: version.parse().unwrap(),
        channel: "stable".into(),
        date: "2027-01-31".into(),
        supported_until: None,
        severity: Severity::Bugfix,
        advisories: Vec::new(),
        upgrade_from: upgrade_from.parse().unwrap(),
        feature_levels: Vec::new(),
        summary: "Fixes.".into(),
        notes: format!("https://example.com/{version}"),
        artifacts: Vec::new(),
    }
}

/// What a command prints when a person runs it at a terminal and types
/// `answer`.
fn at_a_terminal(command: &mut Command, answer: &str) -> String {
    let person = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&person).unwrap();
    unlockpt(&person).unwrap();
    let name = ptsname(&person, Vec::new()).unwrap();
    let mut options = File::options();
    let terminal = options.read(true).write(true).open(name.to_str().unwrap());
    let terminal = terminal.unwrap();
    let mut person = File::from(person);
    person.write_all(answer.as_bytes()).unwrap();
    let mut child = command
        .stdin(terminal.try_clone().unwrap())
        .stdout(terminal.try_clone().unwrap())
        .stderr(terminal)
        .spawn()
        .unwrap();
    // The command still holds the other side of the terminal.
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut said = Vec::new();
    // The end of a terminal is an error on Linux.
    let _ = person.read_to_end(&mut said);
    child.wait().unwrap();
    String::from_utf8(said).unwrap().replace("\r\n", "\n")
}

#[test]
fn a_check_reads_the_list_and_remembers_it() {
    let here = Installed::new();
    let own = |until: &str| Release {
        supported_until: Some(until.into()),
        ..release(env!("CARGO_PKG_VERSION"), "0.0.1")
    };
    here.list(5, 30, vec![own("2999-01-01")]);
    let answer = here.json(&["version", "--check"]);
    assert_eq!(answer["update_available"], false);
    assert_eq!(answer["supported"], true);

    here.list(6, 30, vec![own("2020-01-01"), release("9.0.0", "0.0.1")]);
    let answer = here.json(&["version", "--check"]);
    assert_eq!(answer["latest"], "9.0.0");
    assert_eq!(answer["supported"], false);

    here.list(5, 30, vec![]);
    for command in [&["version", "--check"][..], &["upgrade"]] {
        assert!(here.fails(command).contains("holding releases back"));
    }
}

#[test]
fn a_list_that_ran_out_is_used_with_a_warning() {
    let here = Installed::new();
    for (days, warned) in [(-1, true), (1, false)] {
        here.list(5, days, vec![]);
        for command in [&["version", "--check"][..], &["upgrade"]] {
            let output = here.command(command).output().unwrap();
            assert!(output.status.success());
            let said = String::from_utf8(output.stderr).unwrap();
            assert_eq!(said.contains("newer releases may be missing"), warned);
        }
    }
}

#[test]
fn a_build_without_keys_uses_no_list() {
    let here = Installed::new();
    here.list(5, 30, vec![]);
    let mut command = here.command(&["version", "--check"]);
    let said = failed(command.env("DERAS_TEST_RELEASE_KEYS", ""));
    assert!(said.contains("fix: install a release"), "{said}");
}

#[test]
fn an_upgrade_runs_the_installer_of_the_newest_release() {
    let here = Installed::new();
    let own = env!("CARGO_PKG_VERSION");
    here.list(5, 30, vec![release(own, "0.0.1")]);
    let answer = here.json(&["upgrade"]);
    assert_eq!(
        (&answer["to"], &answer["done"]),
        (&().into(), &false.into())
    );

    let script = format!("touch {}/ran", here.home.path().display()).into_bytes();
    let mut newest = release("9.0.0", own);
    newest.artifacts.push(Artifact {
        name: "deras-cli-installer.sh".into(),
        url: "https://example.invalid/deras-cli-installer.sh".into(),
        sha256: sha256(&script),
        size: script.len() as u64,
    });
    here.list(6, 30, vec![release(own, "0.0.1"), newest]);
    let files = here.home.path().join("v9.0.0");
    std::fs::create_dir(&files).unwrap();
    std::fs::write(files.join("deras-cli-installer.sh"), script).unwrap();
    let ran = here.home.path().join("ran");

    let answer = here.json(&["upgrade", "--dry-run"]);
    assert_eq!(
        (&answer["to"], &answer["done"]),
        (&"9.0.0".into(), &false.into())
    );
    assert!(!ran.exists());
    let answer = here.json(&["upgrade"]);
    assert_eq!(
        (&answer["to"], &answer["done"]),
        (&"9.0.0".into(), &true.into())
    );
    assert!(ran.exists());

    here.list(7, 30, vec![release("9.0.0", "8.0.0")]);
    assert!(here.fails(&["upgrade"]).contains("install 8.0.0 first"));
}

#[test]
fn a_program_that_something_else_installed_is_left_alone() {
    let here = Installed::new();
    here.list(5, 30, vec![release("9.0.0", "0.0.1")]);
    let mut command = here.command(&["upgrade"]);
    assert!(failed(command.env("DERAS_CONTAINER", "1")).contains("run `docker pull"));
    std::fs::remove_file(here.receipt()).unwrap();
    assert!(here.fails(&["upgrade"]).contains("nothing here says how"));
}

#[test]
fn a_person_hears_of_a_newer_release_once_a_command_is_done() {
    const NOTICE: &str = "deras 9.0.0 is available";
    let here = Installed::new();
    here.list(5, 30, vec![release("9.0.0", "0.0.1")]);
    let root = here.home.path().to_str().unwrap();
    let tune = ["tune", "--revert", "--root", root];
    let said = |command: &mut Command| at_a_terminal(command, "");

    let looked = here.home.path().join(".local/state/deras/updates.json");
    let output = here.command(&tune).output().unwrap();
    assert!(
        output.stderr.is_ascii() && !looked.exists(),
        "nobody reads it"
    );
    for quiet in [&["--quiet"][..], &["--output", "json"]] {
        assert!(!said(here.command(&tune).args(quiet)).contains(NOTICE));
    }
    assert!(!said(&mut here.command(&["version"])).contains(NOTICE));
    let mut build = here.command(&tune);
    assert!(!said(build.env("CI", "true")).contains(NOTICE));
    let mut without_keys = here.command(&tune);
    assert!(!said(without_keys.env("DERAS_TEST_RELEASE_KEYS", "")).contains(NOTICE));
    assert!(!looked.exists(), "none of them looked for one");

    let first = said(&mut here.command(&tune));
    assert!(first.contains(NOTICE), "{first}");
    assert!(looked.exists());
    // For a day it goes by what it found.
    std::fs::remove_file(here.home.path().join("releases.json")).unwrap();
    assert!(said(&mut here.command(&tune)).contains(NOTICE));
    for quiet in [&["--quiet"][..], &["--output", "json"]] {
        assert!(!said(here.command(&tune).args(quiet)).contains(NOTICE));
    }
    assert!(!said(&mut here.command(&["version"])).contains(NOTICE));
}

#[test]
fn a_stream_is_deleted_only_by_its_name() {
    let here = Installed::new();
    // Nothing listens there: the answer is checked before anything else.
    let mut command = here.command(&[
        "stream",
        "delete",
        "orders",
        "--server",
        "deras://127.0.0.1:1",
    ]);
    let said = at_a_terminal(&mut command, "order\n");
    assert!(said.contains("nothing was deleted"), "{said}");
    let said = at_a_terminal(&mut command, "orders\n");
    assert!(!said.contains("nothing was deleted"), "{said}");
    assert!(said.contains("127.0.0.1:1"), "{said}");
}
