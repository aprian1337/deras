// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The configuration commands of the real binary, and the promise that an
//! invalid configuration stops the node before it touches the data directory.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions; a failure should stop the test"
)]

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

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
        let mut command = Command::new(env!("CARGO_BIN_EXE_deras-server"));
        command
            .current_dir(&self.0)
            .env_clear()
            .envs(env.iter().copied())
            .args(args);
        finish(command)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// How long a command may take. Every command these tests run exits on its
/// own; one that starts the node by mistake would otherwise hang the test.
const DEADLINE: Duration = Duration::from_secs(20);

/// Runs `command` to the end, or kills it and fails at [`DEADLINE`].
fn finish(mut command: Command) -> Output {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Read both pipes while waiting, so a full pipe cannot stall the child.
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let stdout = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).map(|_| bytes)
    });
    let stderr = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).map(|_| bytes)
    });
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > DEADLINE {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{command:?} did not exit within {DEADLINE:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    Output {
        status,
        stdout: stdout.join().unwrap().unwrap(),
        stderr: stderr.join().unwrap().unwrap(),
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
    warning: DERAS_LISTEN is not a configuration option, so it is ignored
      fix: rename it to DERAS_LISTEN_NATIVE, or unset it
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
        &[
            ("DERAS_RUNTIME_DRIVER", "polling"),
            ("DERAS_STORAGE_CACHE_BYTES", "268435456"),
        ],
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

    [storage]
    disk_reserve_percent = 5  # default
    disk_check_interval_ms = 1000  # default
    cache_bytes = 268435456  # environment variable DERAS_STORAGE_CACHE_BYTES
    scrub_bytes_per_sec = 8388608  # default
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
    assert!(text(&out.stdout).starts_with("Runs a Deras node, "));
    let out = dir.run(&["--version"], &env);
    assert!(out.status.success());
    assert_eq!(
        text(&out.stdout),
        format!("deras {}\n", env!("CARGO_PKG_VERSION"))
    );
    let out = dir.run(&["config", "reference"], &env);
    assert!(out.status.success());
    assert!(text(&out.stdout).starts_with("+++\ntitle = \"Configuration\"\n"));
    assert!(text(&out.stdout).ends_with(" bytes.\n"));
}

#[test]
fn a_bad_command_line_exits_two_with_a_fix() {
    let dir = Scratch::new("usage");
    let out = dir.run(&["--shards"], &[]);
    assert_eq!(out.status.code(), Some(2));
    insta::assert_snapshot!(text(&out.stderr), @"
    error: --shards needs a value
      fix: write `--shards N` or `--shards=N`
    ");
    assert_eq!(text(&out.stdout), "");
    // Asking for help on a broken line still gets the help.
    let out = dir.run(&["--shards", "--bogus", "-h"], &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).starts_with("Runs a Deras node, "));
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
    insta::assert_snapshot!(text(&out.stderr), @"
    error: argument `d�` is not valid UTF-8
      fix: pass paths and values as UTF-8 text
    ");
    assert_eq!(entries(&dir.0), Vec::<String>::new());
}

#[test]
fn a_closed_stdout_is_a_failure() {
    // Output piped into a reader that has already quit.
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let dir = Scratch::new("closed");
    let out = Command::new(env!("CARGO_BIN_EXE_deras-server"))
        .current_dir(&dir.0)
        .env_clear()
        .args(["config", "reference"])
        .stdout(writer)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
}

/// `text` with each escape character shown as `\e`, so a snapshot shows
/// where color starts and stops.
fn visible(bytes: &[u8]) -> String {
    text(bytes).replace('\u{1b}', "\\e")
}

#[test]
fn color_follows_the_flag_then_the_environment() {
    let dir = Scratch::new("color");
    let args = ["config", "validate", "--shards", "0", "--color"];
    let run = |when: &str, env: &[(&str, &str)]| {
        let mut args = args.to_vec();
        args.push(when);
        let out = dir.run(&args, env);
        assert_eq!(out.status.code(), Some(78));
        visible(&out.stderr)
    };
    // The tests pipe stderr, so `auto` means no color.
    let plain = run("auto", &[("TERM", "xterm-256color")]);
    assert!(!plain.contains("\\e"), "{plain}");
    let colored = run("always", &[]);
    insta::assert_snapshot!(colored, @r#"
    \e[1;31merror\e[0m: runtime.shards (flag --shards): `0` is not accepted
      \e[1;36mfix\e[0m: set it to "auto" or a whole number from 1 to 1024
    \e[1mthe configuration is invalid (1 problem); nothing was started and the data directory was not touched\e[0m
    "#);
    // The flag wins over the environment, both ways.
    assert_eq!(run("always", &[("NO_COLOR", "1")]), colored);
    assert_eq!(run("never", &[("CLICOLOR_FORCE", "1")]), plain);
    // Without the flag, NO_COLOR wins over CLICOLOR_FORCE, which forces
    // color on a pipe. An empty value counts as unset.
    assert_eq!(run("auto", &[("CLICOLOR_FORCE", "1")]), colored);
    assert_eq!(
        run("auto", &[("CLICOLOR_FORCE", "1"), ("NO_COLOR", "1")]),
        plain
    );
    assert_eq!(
        run("auto", &[("CLICOLOR_FORCE", "1"), ("NO_COLOR", "")]),
        colored
    );
    // Without the colors, the text is the same.
    assert_eq!(
        colored
            .replace("\\e[1;31m", "")
            .replace("\\e[1;36m", "")
            .replace("\\e[1m", "")
            .replace("\\e[0m", ""),
        plain
    );
    // A bad command line is colored as asked, too.
    let out = dir.run(&["--bogus", "--color=always"], &[]);
    assert_eq!(out.status.code(), Some(2));
    insta::assert_snapshot!(visible(&out.stderr), @r"
    \e[1;31merror\e[0m: unknown option `--bogus`
      \e[1;36mfix\e[0m: run `deras start --help` to see every command and option
    ");
}

fn json(bytes: &[u8]) -> serde_json::Value {
    let stdout = text(bytes);
    assert_eq!(stdout.lines().count(), 1, "one line of JSON: {stdout}");
    serde_json::from_str(&stdout).unwrap()
}

#[test]
fn validate_prints_json_on_request() {
    let dir = Scratch::new("validate-json");
    dir.write("deras.toml", "[runtime]\nshards = 2\n");
    let out = dir.run(
        &[
            "config",
            "validate",
            "--config",
            "deras.toml",
            "--output",
            "json",
        ],
        &[("DERAS_LISTEN", "x")],
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    // The warning is in the document, so nothing is left for stderr.
    assert_eq!(text(&out.stderr), "");
    insta::assert_snapshot!(text(&out.stdout), @r#"{"kind":"config_validation","schema":1,"valid":true,"file":"deras.toml","errors":[],"warnings":[{"option":null,"source":null,"message":"DERAS_LISTEN is not a configuration option, so it is ignored","fix":"rename it to DERAS_LISTEN_NATIVE, or unset it"}]}"#);
    let doc = json(&out.stdout);
    assert_eq!(doc["valid"], true);

    dir.write("bad.toml", "data_dir = \"d\"\n\n[runtime]\nshards = 0\n");
    let out = dir.run(
        &[
            "config", "validate", "--config", "bad.toml", "--output", "json",
        ],
        &[("DERAS_RUNTIME_DRIVER", "uring")],
    );
    assert_eq!(out.status.code(), Some(78));
    assert_eq!(text(&out.stderr), "");
    let doc = json(&out.stdout);
    assert_eq!(doc["kind"], "config_validation");
    assert_eq!(doc["schema"], 1);
    assert_eq!(doc["valid"], false);
    assert_eq!(doc["errors"].as_array().unwrap().len(), 2);
    assert_eq!(doc["errors"][0]["option"], "runtime.shards");
    assert_eq!(doc["errors"][0]["source"]["line"], 4);
    assert_eq!(doc["errors"][1]["source"]["type"], "environment");
    assert_eq!(doc["errors"][1]["source"]["name"], "DERAS_RUNTIME_DRIVER");

    // A file that cannot be read is reported the same way.
    let out = dir.run(
        &[
            "config",
            "validate",
            "--config",
            "nope.toml",
            "--output",
            "json",
        ],
        &[],
    );
    assert_eq!(out.status.code(), Some(78));
    let doc = json(&out.stdout);
    assert_eq!(doc["file"], "nope.toml");
    assert_eq!(doc["errors"][0]["option"], serde_json::Value::Null);
    assert_eq!(doc["errors"][0]["source"], serde_json::Value::Null);
    assert_eq!(entries(&dir.0), ["bad.toml", "deras.toml"]);
}

#[test]
fn show_prints_json_on_request() {
    let dir = Scratch::new("show-json");
    dir.write(
        "deras.toml",
        "data_dir = \"/srv/deras\"\n[runtime]\nshards = 3\n",
    );
    let out = dir.run(
        &[
            "config",
            "show",
            "--config",
            "deras.toml",
            "--output",
            "json",
            "--driver",
            "polling",
        ],
        &[("DERAS_LISTEN", "x")],
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    insta::assert_snapshot!(text(&out.stdout), @r#"{"kind":"config","schema":1,"file":"deras.toml","effective":false,"options":[{"key":"data_dir","value":"/srv/deras","source":{"type":"file","path":"deras.toml","line":1},"note":null},{"key":"runtime.shards","value":3,"source":{"type":"file","path":"deras.toml","line":3},"note":null},{"key":"runtime.driver","value":"polling","source":{"type":"flag","name":"--driver"},"note":null}]}"#);
    // Warnings go to stderr, which leaves stdout pure JSON.
    insta::assert_snapshot!(text(&out.stderr), @"
    warning: DERAS_LISTEN is not a configuration option, so it is ignored
      fix: rename it to DERAS_LISTEN_NATIVE, or unset it
    ");

    let out = dir.run(&["config", "show", "--effective", "--output=json"], &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let doc = json(&out.stdout);
    assert_eq!(doc["kind"], "config");
    assert_eq!(doc["effective"], true);
    assert_eq!(doc["file"], serde_json::Value::Null);
    let options = doc["options"].as_array().unwrap();
    assert_eq!(options.len(), 10);
    let shards = &options[2];
    assert_eq!(shards["key"], "runtime.shards");
    assert!(shards["value"].is_u64(), "{shards}");
    assert!(
        shards["note"].as_str().unwrap().starts_with("auto: "),
        "{shards}"
    );
    assert_eq!(shards["source"]["type"], "default");

    // An invalid configuration prints the validation document instead.
    let out = dir.run(
        &["config", "show", "--shards", "0", "--output", "json"],
        &[],
    );
    assert_eq!(out.status.code(), Some(78));
    assert_eq!(json(&out.stdout)["kind"], "config_validation");
}

#[test]
fn quiet_validate_prints_only_problems() {
    let dir = Scratch::new("quiet");
    let out = dir.run(&["config", "validate", "-q"], &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "");
    assert_eq!(text(&out.stderr), "");
    let out = dir.run(&["config", "validate", "--quiet", "--shards", "0"], &[]);
    assert_eq!(out.status.code(), Some(78));
    assert_eq!(text(&out.stdout), "");
    assert!(text(&out.stderr).starts_with("error: runtime.shards (flag --shards): "));
}
