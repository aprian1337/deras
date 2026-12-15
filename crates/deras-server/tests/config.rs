// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The configuration commands of the real binary, and the promise that an
//! invalid configuration stops the node before it touches the data directory.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] functions; a failure should stop the test"
)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// A scratch working directory, removed when the test ends.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("deras-config-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.0.join(name), text).unwrap();
    }

    /// Runs the binary in this directory with only `env` in its environment.
    fn run(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_deras-server"))
            .current_dir(&self.0)
            .env_clear()
            .envs(env.iter().copied())
            .args(args)
            .output()
            .unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn validate_accepts_a_good_file() {
    let dir = Scratch::new("valid");
    dir.write("deras.toml", "data_dir = \"data\"\n[runtime]\nshards = 2\n");
    let out = dir.run(&["config", "validate", "--config", "deras.toml"], &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "the configuration is valid\n");
    assert_eq!(text(&out.stderr), "");
    assert_eq!(
        entries(&dir.0),
        ["deras.toml"],
        "validate must not create the data directory"
    );
}

#[test]
fn validate_reads_the_file_named_by_deras_config() {
    let dir = Scratch::new("env-file");
    dir.write("node.toml", "[runtime]\nshards = 0\n");
    let out = dir.run(&["config", "validate"], &[("DERAS_CONFIG", "node.toml")]);
    assert_eq!(out.status.code(), Some(78));
    assert!(text(&out.stderr).contains("runtime.shards (node.toml:2): `0` is not accepted"));
    // The flag wins over the variable.
    dir.write("good.toml", "");
    let out = dir.run(
        &["config", "validate", "--config", "good.toml"],
        &[("DERAS_CONFIG", "node.toml")],
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
}

#[test]
fn every_problem_is_listed_and_nothing_is_touched() {
    let dir = Scratch::new("invalid");
    std::fs::create_dir(dir.0.join("data")).unwrap();
    dir.write(
        "deras.toml",
        "data_dir = \"data\"\n[runtime]\nshards = \"many\"\ndrain = 5\n",
    );
    let env = [("DERAS_RUNTIME_DRIVER", "uring"), ("DERAS_LISTEN", "x")];
    let start = dir.run(&["--config", "deras.toml"], &env);
    let validate = dir.run(&["config", "validate", "--config", "deras.toml"], &env);
    for out in [&start, &validate] {
        assert_eq!(out.status.code(), Some(78));
        assert_eq!(text(&out.stdout), "");
    }
    // Starting and validating judge a configuration the same way.
    assert_eq!(text(&start.stderr), text(&validate.stderr));
    insta::assert_snapshot!(text(&start.stderr), @r#"
    warning: DERAS_LISTEN is not a configuration option, so it is ignored; did you mean DERAS_LISTEN_NATIVE?
    error: runtime.shards (deras.toml:3): `many` is not accepted
      fix: set it to "auto" or a whole number from 1 to 1024
    error: runtime.drain (deras.toml:4): unknown option
      fix: rename it to `runtime.drain_timeout_ms`, or remove it
    error: runtime.driver (environment variable DERAS_RUNTIME_DRIVER): `uring` is not accepted
      fix: set it to "auto", "io_uring", or "polling"
    the configuration is invalid (3 problems); nothing was started and the data directory was not touched
    "#);
    assert!(
        entries(&dir.0.join("data")).is_empty(),
        "the data directory was touched"
    );
}

#[test]
fn an_invalid_configuration_does_not_create_the_data_directory() {
    let dir = Scratch::new("no-create");
    let out = dir.run(&["--data-dir", "data", "--shards", "0"], &[]);
    assert_eq!(out.status.code(), Some(78));
    insta::assert_snapshot!(text(&out.stderr), @r#"
    error: runtime.shards (flag --shards): `0` is not accepted
      fix: set it to "auto" or a whole number from 1 to 1024
    the configuration is invalid (1 problem); nothing was started and the data directory was not touched
    "#);
    assert_eq!(entries(&dir.0), Vec::<String>::new());
}

#[test]
fn a_missing_file_is_a_configuration_problem() {
    let dir = Scratch::new("missing");
    let out = dir.run(&["--config", "nope.toml", "--data-dir", "data"], &[]);
    assert_eq!(out.status.code(), Some(78));
    let stderr = text(&out.stderr);
    assert!(
        stderr.starts_with("error: nope.toml: cannot open the configuration file: "),
        "{stderr}"
    );
    assert!(
        stderr.contains("\n  fix: check the path given with --config or DERAS_CONFIG\n"),
        "{stderr}"
    );
    assert_eq!(entries(&dir.0), Vec::<String>::new());
}

#[test]
fn show_effective_names_every_source() {
    let dir = Scratch::new("show");
    dir.write(
        "deras.toml",
        "data_dir = \"/srv/deras\"\n\n[runtime]\nshards = 3\ndriver = \"io_uring\"\n",
    );
    let out = dir.run(
        &[
            "config",
            "show",
            "--effective",
            "--config",
            "deras.toml",
            "--drain-timeout",
            "250",
        ],
        &[("DERAS_RUNTIME_DRIVER", "polling")],
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    insta::assert_snapshot!(text(&out.stdout), @r#"
    # Effective configuration, with configuration file deras.toml.
    # Each comment says where the value came from.
    data_dir = "/srv/deras"  # deras.toml:1

    [listen]
    native = "127.0.0.1:7400"  # default

    [runtime]
    shards = 3  # deras.toml:4
    control_plane_cores = 2  # default
    driver = "polling"  # environment variable DERAS_RUNTIME_DRIVER
    drain_timeout_ms = 250  # flag --drain-timeout
    "#);

    let out = dir.run(&["config", "show", "--config", "deras.toml"], &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    insta::assert_snapshot!(text(&out.stdout), @r#"
    # Options set by configuration file deras.toml, the environment, or flags.
    # Each comment says where the value came from.
    data_dir = "/srv/deras"  # deras.toml:1

    [runtime]
    shards = 3  # deras.toml:4
    driver = "io_uring"  # deras.toml:5
    "#);
}

#[test]
fn the_effective_shard_count_is_resolved() {
    let dir = Scratch::new("auto");
    let out = dir.run(&["config", "show", "--effective"], &[]);
    let stdout = text(&out.stdout);
    let line = stdout.lines().find(|l| l.starts_with("shards = ")).unwrap();
    let cores = std::thread::available_parallelism().unwrap().get();
    let shards = if cores <= 4 { cores } else { cores - 2 };
    assert!(
        line.starts_with(&format!("shards = {shards}  # auto: {cores} CPUs")),
        "{line}"
    );
}

#[test]
fn help_version_and_reference_need_no_configuration() {
    let dir = Scratch::new("help");
    // A broken environment does not matter to commands that read no configuration.
    let env = [("DERAS_RUNTIME_SHARDS", "0")];
    let out = dir.run(&["--help"], &env);
    assert!(out.status.success());
    assert!(text(&out.stdout).starts_with("usage: deras-server [options]\n"));
    let out = dir.run(&["--version"], &env);
    assert!(out.status.success());
    assert_eq!(
        text(&out.stdout),
        format!("deras-server {}\n", env!("CARGO_PKG_VERSION"))
    );
    let out = dir.run(&["config", "reference"], &env);
    assert!(out.status.success());
    assert!(text(&out.stdout).starts_with("+++\ntitle = \"Configuration\"\n"));
    assert!(text(&out.stdout).ends_with(" bytes.\n"));
}

#[test]
fn a_bad_command_line_exits_two_with_usage() {
    let dir = Scratch::new("usage");
    let out = dir.run(&["--shards"], &[]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = text(&out.stderr);
    assert!(
        stderr.starts_with("--shards needs a value\n\nusage: deras-server"),
        "{stderr}"
    );
    assert_eq!(text(&out.stdout), "");
}

#[cfg(unix)]
#[test]
fn an_argument_that_is_not_utf8_is_a_bad_command_line() {
    use std::os::unix::ffi::OsStrExt as _;

    let dir = Scratch::new("not-utf8");
    let out = Command::new(env!("CARGO_BIN_EXE_deras-server"))
        .current_dir(&dir.0)
        .env_clear()
        .args(["--data-dir".as_ref(), std::ffi::OsStr::from_bytes(b"d\xff")])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = text(&out.stderr);
    assert!(
        stderr.starts_with("argument `d\u{FFFD}` is not valid UTF-8\n\nusage: deras-server"),
        "{stderr}"
    );
    assert_eq!(entries(&dir.0), Vec::<String>::new());
}

#[test]
fn a_closed_stdout_is_a_failure() {
    let dir = Scratch::new("closed");
    let out = Command::new(env!("CARGO_BIN_EXE_deras-server"))
        .current_dir(&dir.0)
        .env_clear()
        .args(["config", "reference"])
        .stdout(
            std::fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .unwrap(),
        )
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
}
