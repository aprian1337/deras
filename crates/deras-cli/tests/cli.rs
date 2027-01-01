// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The real `deras` program: its help, its output for people and for
//! scripts, and a whole session against `deras dev`.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

/// `deras` with nothing of this machine's environment in it.
fn deras(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_deras"));
    command.args(args).env_clear().stdin(Stdio::null());
    command
}

/// What a run printed and how it ended, without color.
#[derive(Debug, PartialEq, Eq)]
struct Ran {
    stdout: String,
    stderr: String,
    status: i32,
}

impl From<Output> for Ran {
    fn from(output: Output) -> Self {
        Self {
            stdout: String::from_utf8(output.stdout).unwrap(),
            stderr: String::from_utf8(output.stderr).unwrap(),
            status: output.status.code().unwrap(),
        }
    }
}

fn run(args: &[&str]) -> Ran {
    deras(args).output().unwrap().into()
}

/// The problem a wrong command line is answered with.
fn wrong(args: &[&str]) -> String {
    let ran = run(args);
    assert_eq!((ran.stdout.as_str(), ran.status), ("", 2), "{}", ran.stderr);
    ran.stderr
}

/// A node that `deras dev` runs.
struct Dev {
    child: Child,
    url: String,
}

impl Dev {
    fn start(more: &[&str]) -> Self {
        let mut args = vec!["dev", "--listen", "127.0.0.1:0", "--output", "json"];
        args.extend_from_slice(more);
        let mut child = deras(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        stdout.read_line(&mut line).unwrap();
        let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(
            (&ready["kind"], &ready["schema"]),
            (&"dev_node".into(), &1.into())
        );
        let sample = (!more.contains(&"--no-sample")).then_some("sample");
        assert_eq!(ready["sample_stream"].as_str(), sample);
        Self {
            child,
            url: ready["url"].as_str().unwrap().to_owned(),
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = deras(args);
        command.env("DERAS_SERVERS", &self.url);
        command
    }

    /// Runs a command against the node that has to succeed, and returns
    /// what it printed.
    fn run(&self, args: &[&str]) -> (String, String) {
        let ran = Ran::from(self.command(args).output().unwrap());
        assert_eq!(ran.status, 0, "{args:?}: {}", ran.stderr);
        (ran.stdout, ran.stderr)
    }

    /// Runs a command that fails, and returns the problem it reports.
    fn fails(&self, args: &[&str]) -> String {
        let ran = Ran::from(self.command(args).output().unwrap());
        assert_eq!((ran.stdout.as_str(), ran.status), ("", 1), "{args:?}");
        ran.stderr
    }

    /// Runs a command with this as its standard input.
    fn feed(&self, args: &[&str], input: &[u8]) -> Ran {
        let mut child = self
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        child.wait_with_output().unwrap().into()
    }
}

impl Drop for Dev {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Replaces what differs from run to run.
fn steady(text: &str) -> String {
    let mut text = text.to_owned();
    for (field, value) in [
        ("\"id\":\"", "ID"),
        ("\"member\":\"", "ID"),
        ("timestamp_ms\":", "0"),
    ] {
        let mut from = 0;
        while let Some(at) = text[from..].find(field) {
            let start = from + at + field.len();
            let len = text[start..].find([',', '"', '}']).unwrap();
            if &text[start..start + len] != "null" {
                text.replace_range(start..start + len, value);
            }
            from = start;
        }
    }
    text
}

/// Issue #185: snapshot tests of help text.
#[test]
fn every_command_explains_itself() {
    let mut commands = vec![vec![]];
    commands.extend(
        [
            "dev", "stream", "produce", "consume", "tail", "tune", "version", "upgrade",
        ]
        .map(|command| vec![command]),
    );
    commands.extend(
        ["create", "list", "describe", "alter", "purge", "delete"]
            .map(|command| vec!["stream", command]),
    );
    for command in commands {
        let mut args = command.clone();
        args.push("--help");
        let help = run(&args);
        assert_eq!((help.stderr.as_str(), help.status), ("", 0));
        args.pop();
        args.push("-h");
        assert_eq!(run(&args), help);
        let name = format!(
            "help_{}",
            if command.is_empty() {
                "deras".into()
            } else {
                command.join("_")
            }
        );
        insta::assert_snapshot!(name, help.stdout);
    }
    assert_eq!(run(&[]), run(&["--help"]), "alone it says what it can do");
}

#[test]
fn the_version_is_one_line_or_one_document() {
    let version = env!("CARGO_PKG_VERSION");
    let line = format!("deras {version}\n");
    for args in [["--version"], ["-V"], ["version"]] {
        assert_eq!(run(&args).stdout, line);
    }
    let json = run(&["version", "--output", "json"]).stdout;
    assert_eq!(
        json,
        format!("{{\"kind\":\"version\",\"schema\":1,\"version\":\"{version}\"}}\n")
    );
    assert_eq!(run(&["start", "--version"]).stdout, line);
}

#[test]
fn a_wrong_command_line_gets_one_problem_and_its_fix() {
    insta::assert_snapshot!(wrong(&["strem"]), @"
    error: unknown command `deras strem`
      fix: did you mean `deras start`?
    ");
    insta::assert_snapshot!(wrong(&["stream"]), @"
    error: `deras stream` needs a command
      fix: use one of `deras stream create`, `deras stream list`, `deras stream describe`, `deras stream alter`, `deras stream purge`, `deras stream delete`
    ");
    insta::assert_snapshot!(wrong(&["stream", "remove", "x"]), @"
    error: unknown command `deras stream remove`
      fix: run `deras stream --help` to see what it takes
    ");
    insta::assert_snapshot!(wrong(&["stream", "create"]), @"
    error: STREAM is missing
      fix: write `deras stream create STREAM [options]`
    ");
    insta::assert_snapshot!(wrong(&["stream", "create", "a", "b"]), @"
    error: unexpected argument `b`
      fix: run `deras stream create --help` to see what it takes
    ");
    insta::assert_snapshot!(wrong(&["stream", "create", "a", "--partitons", "3"]), @"
    error: unknown option `--partitons`
      fix: did you mean `--partitions`?
    ");
    insta::assert_snapshot!(wrong(&["stream", "create", "a", "--partitions", "x"]), @"
    error: --partitions N: `x` is not accepted
      fix: use a whole number
    ");
    insta::assert_snapshot!(wrong(&["stream", "create", "a", "--partitions"]), @"
    error: --partitions needs a value
      fix: write `--partitions N`
    ");
    insta::assert_snapshot!(wrong(&["stream", "create", "a", "--partitions", "5000000000"]), @"
    error: --partitions N: `5000000000` is not accepted
      fix: use a whole number from 0 to 4294967295
    ");
    insta::assert_snapshot!(wrong(&["dev", "--listen", "localhost"]), @"
    error: --listen ADDRESS: `localhost` is not accepted
      fix: write it as IP:PORT, such as 127.0.0.1:7400
    ");
    insta::assert_snapshot!(wrong(&["stream", "create", "a", "--set", "fsync"]), @"
    error: --set NAME=VALUE: `fsync` is not accepted
      fix: write it as NAME=VALUE
    ");
    insta::assert_snapshot!(wrong(&["stream", "alter", "a"]), @"
    error: one of --partitions N, --set NAME=VALUE, --reset NAME is missing
      fix: write `deras stream alter STREAM [options]`
    ");
    insta::assert_snapshot!(wrong(&["stream", "delete", "a"]), @"
    error: deleting stream `a` removes every record in it, and nobody is there to ask
      fix: add --yes to do it without asking
    ");
    insta::assert_snapshot!(wrong(&["produce", "a", "b", "--file", "x"]), @"
    error: VALUE and --file PATH cannot be used together
      fix: remove one of them
    ");
    insta::assert_snapshot!(wrong(&["consume", "a", "--from", "yesterday"]), @"
    error: --from WHERE: `yesterday` is not accepted
      fix: use earliest, latest, an offset such as 1200, a time such as 2026-01-31T09:00:00Z, or how long ago, such as 15m
    ");
    insta::assert_snapshot!(wrong(&["consume", "a", "-n", "1", "-n", "2"]), @"
    error: --limit N is given more than once
      fix: give it once
    ");
    insta::assert_snapshot!(wrong(&["--output", "yaml", "version"]), @"
    error: --output FORMAT: `yaml` is not accepted
      fix: set it to `text` or `json`
    ");
    insta::assert_snapshot!(wrong(&["--color", "sometimes", "dev"]), @"
    error: --color WHEN: `sometimes` is not accepted
      fix: set it to `auto`, `always`, or `never`
    ");
    #[cfg(target_os = "linux")] // Elsewhere it says that it is for Linux.
    insta::assert_snapshot!(wrong(&["tune", "--user", "a b"]), @"
    error: --user is not the name of a user
      fix: use the name the node runs as, such as deras
    ");
    insta::assert_snapshot!(wrong(&["start", "--shard", "2"]), @"
    error: unknown option `--shard`
      fix: did you mean `--shards`?
    ");
    insta::assert_snapshot!(wrong(&["start", "config", "show"]), @"
    error: unexpected argument `config`
      fix: put `config` first, as in `deras config validate --config deras.toml`
    ");
    let colored = wrong(&["strem", "--color", "always"]);
    assert!(
        colored.starts_with("\u{1b}[1;31merror\u{1b}[0m: "),
        "{colored:?}"
    );
}

#[test]
fn a_node_that_is_not_there_is_named_with_what_to_do() {
    let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = gone.local_addr().unwrap().to_string();
    drop(gone);
    let ran = run(&["stream", "list", "--server", &address]);
    assert_eq!((ran.stdout.as_str(), ran.status), ("", 1));
    let said = ran.stderr.replace(&address, "ADDRESS");
    // Each system has its own number for it.
    let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
    assert!(said.to_lowercase().contains(&refused.to_string()), "{said}");
    let (_, fix) = said.split_once('\n').unwrap();
    assert_eq!(
        fix,
        "  fix: check that a node runs there, or start one to try with `deras dev`; \
         --server names another address\n"
    );
    // Without a server it is the one on this machine, whether or not one runs.
    let ran = run(&["stream", "list"]);
    assert_ne!(ran.status, 78, "{}", ran.stderr);
    let ran = run(&["stream", "list", "--server", "http://localhost"]);
    assert_eq!(ran.status, 78);
    insta::assert_snapshot!(ran.stderr, @"
    error: invalid configuration: `servers` start with `http://`; use deras://host:port, the only scheme there is
      fix: correct the client's options: they come from --server, --client-config, and DERAS_* variables
    ");
}

/// `start` and `config` are the node's own commands.
#[test]
fn a_node_is_configured_and_run_through_the_same_program() {
    let ran = run(&["config", "show", "--effective", "--shards", "2"]);
    assert!(ran.stdout.contains("shards = 2"), "{}", ran.stdout);
    let last = run(&[
        "--color",
        "never",
        "config",
        "show",
        "--effective",
        "--shards",
        "2",
    ]);
    assert_eq!(last, ran);
    let json = run(&["--output=json", "config", "validate"]).stdout;
    assert!(
        json.starts_with("{\"kind\":\"config_validation\""),
        "{json}"
    );
    assert_eq!(run(&["start", "--shards", "0"]).status, 78);

    let data = tempfile::tempdir().unwrap();
    let profile = "format = 1\ndisk = \"sda\"\nmeasured = \"2027-01-31\"\nsync_us = 90\n\
        [read]\nbytes_per_second = 5000000\niops = 700\n\
        [write]\nbytes_per_second = 4000000\niops = 600\n";
    std::fs::write(data.path().join("io-profile.toml"), profile).unwrap();
    let mut node = deras(&["start", "--listen", "127.0.0.1:0", "--shards", "1"])
        .arg("--data-dir")
        .arg(data.path())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(node.stderr.take().unwrap());
    let mut log = String::new();
    while !log.ends_with("ready\n") {
        assert_ne!(stderr.read_line(&mut log).unwrap(), 0, "{log}");
    }
    let hello = format!("deras {} starting 1 shards", env!("CARGO_PKG_VERSION"));
    assert!(log.contains(&hello), "{log}");
    let disk = "I/O profile sda, measured 2027-01-31: reads 5 MB/s and 700 IOPS";
    assert!(log.contains(disk), "{log}");
    node.kill().unwrap();
    node.wait().unwrap();
}

/// Issue #185: `deras dev`, create a stream, produce, consume.
#[test]
fn a_session_from_dev_to_consume() {
    let dev = Dev::start(&[]);
    let (sample, _) = dev.run(&["consume", "sample"]);
    assert_eq!(sample.lines().count(), 3, "{sample}");

    let (_, said) = dev.run(&["stream", "create", "orders", "--partitions", "2"]);
    assert_eq!(said, "created stream orders with 2 partitions\n");
    let (_, said) = dev.run(&[
        "produce",
        "orders",
        "first",
        "--key",
        "a",
        "--partition",
        "1",
    ]);
    assert_eq!(said, "wrote 1 record to orders\n");
    let ran = dev.feed(
        &["produce", "orders", "--partition", "1"],
        b"second\r\n\nfourth",
    );
    assert_eq!(ran.stderr, "wrote 3 records to orders\n");
    let (read, said) = dev.run(&["consume", "orders"]);
    assert_eq!(read, "first\nsecond\n\nfourth\n");
    assert_eq!(said, "read 4 records from orders\n");
    let (read, said) = dev.run(&[
        "consume",
        "orders",
        "--quiet",
        "--from",
        "2",
        "--partition",
        "1",
    ]);
    assert_eq!((read.as_str(), said.as_str()), ("\nfourth\n", ""));
    let (read, _) = dev.run(&["consume", "orders", "-n", "1"]);
    assert_eq!(read, "first\n");
    let (read, _) = dev.run(&["consume", "orders", "--from", "latest"]);
    assert_eq!(read, "");
    let (read, _) = dev.run(&["consume", "orders", "--from", "1h", "-v", "-n", "1"]);
    assert!(
        read.starts_with("1/0 20") && read.ends_with("Z orders key=a  first\n"),
        "{read}"
    );

    let (_, _) = dev.run(&["stream", "delete", "orders", "--yes"]);
    insta::assert_snapshot!(dev.fails(&["consume", "orders"]), @"
    error: the server refused Metadata: there is no stream orders; create it first (unknown_stream (20))
      fix: `deras stream list` shows the streams there are; `deras stream create` makes one
    ");
}

#[test]
fn records_are_written_from_lines_files_and_whole_inputs() {
    let dev = Dev::start(&["--no-sample"]);
    let create = ["stream", "create", "log", "--subjects", "log.>,log"];
    dev.run(&create);
    let ran = dev.feed(
        &["produce", "log", "--key-separator", "::"],
        b"k1::v::1\nk2::\n",
    );
    assert_eq!(ran.status, 0, "{}", ran.stderr);
    let ran = dev.feed(
        &["produce", "log", "--key-separator", ":"],
        b"a:1\nnothing\nb:2\n",
    );
    insta::assert_snapshot!(ran.stderr, @"
    error: `nothing` has no `:` to end its key
      fix: write each line as a key, the separator, and a value
    ");
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("whole.bin");
    std::fs::write(&file, b"two\nlines\xff\n").unwrap();
    let path = file.to_str().unwrap();
    dev.run(&[
        "produce",
        "log",
        "--whole",
        "--file",
        path,
        "--subject",
        "log.eu",
        "--header",
        "a=b=c",
    ]);
    let (read, _) = dev.run(&["consume", "log", "--output", "json"]);
    insta::assert_snapshot!(steady(&read), @r#"
    {"kind":"record","schema":1,"stream":"log","partition":0,"offset":0,"timestamp_ms":0,"subject":"log","key":"k1","key_base64":null,"value":"v::1","value_base64":null,"headers":[]}
    {"kind":"record","schema":1,"stream":"log","partition":0,"offset":1,"timestamp_ms":0,"subject":"log","key":"k2","key_base64":null,"value":"","value_base64":null,"headers":[]}
    {"kind":"record","schema":1,"stream":"log","partition":0,"offset":2,"timestamp_ms":0,"subject":"log","key":"a","key_base64":null,"value":"1","value_base64":null,"headers":[]}
    {"kind":"record","schema":1,"stream":"log","partition":0,"offset":3,"timestamp_ms":0,"subject":"log.eu","key":null,"key_base64":null,"value":null,"value_base64":"dHdvCmxpbmVz/wo=","headers":[{"name":"a","value":"b=c","value_base64":null}]}
    "#);
    // The bytes of a record reach a pipe as they are.
    let read = dev
        .command(&["consume", "log", "--filter", "log.*"])
        .output();
    assert_eq!(read.unwrap().stdout, b"two\nlines\xff\n\n");
    // It ends though the last record is not among those asked for.
    let (read, _) = dev.run(&["consume", "log", "--filter", "log"]);
    assert_eq!(read, "v::1\n\n1\n");
    let one = ["consume", "log", "--follow", "--filter", "log.*", "-n", "1"];
    let read = dev.command(&one).output();
    assert_eq!(read.unwrap().stdout, b"two\nlines\xff\n\n");

    let missing = directory.path().join("none").to_str().unwrap().to_owned();
    let error = dev.fails(&["produce", "log", "--file", &missing]);
    assert!(error.contains("No such file"), "{error}");
    insta::assert_snapshot!(dev.fails(&["produce", "log", "x", "--subject", "other"]), @"
    error: stream log does not capture subject other; it captures log.>, log
      fix: use a subject the stream captures; `deras stream describe` lists them
    ");
    let error = dev.fails(&["consume", "log", "--from", "99"]);
    insta::assert_snapshot!(error, @"
    error: offset 99 of partition 0 of stream log is outside what it holds, 0 to 4; start from one of these, or from Start::Earliest
      fix: start inside that range, or use `--from earliest` or `--from latest`
    ");
    insta::assert_snapshot!(dev.fails(&["consume", "log", "--partition", "4"]), @"
    error: stream log has no partition 4; it has 1
      fix: use a partition the stream has; `deras stream describe` lists them
    ");
}

/// Issue #185: snapshot tests of JSON output.
#[test]
fn scripts_get_one_document_a_line() {
    let dev = Dev::start(&["--no-sample"]);
    let json = |args: &[&str]| {
        let mut args = args.to_vec();
        args.extend(["--output", "json"]);
        let (stdout, stderr) = dev.run(&args);
        assert_eq!(stderr, "");
        for line in stdout.lines() {
            let document: serde_json::Value = serde_json::from_str(line).unwrap();
            assert!(document["kind"].is_string() && document["schema"] == 1);
        }
        steady(&stdout)
    };
    insta::assert_snapshot!(json(&["stream", "list"]), @r#"{"kind":"stream_list","schema":1,"streams":[]}"#);
    insta::assert_snapshot!(json(&["stream", "create", "a", "--set", "retention_ms=1000"]), @r#"{"kind":"stream","schema":1,"name":"a","id":"ID","subjects":["a","a.>"],"settings":[{"name":"delete_acked","value":"false","source":"default"},{"name":"fsync","value":"per-batch","source":"default"},{"name":"keep_unread","value":"true","source":"default"},{"name":"max_bytes","value":"-1","source":"default"},{"name":"max_message_bytes","value":"1048576","source":"default"},{"name":"max_messages","value":"-1","source":"default"},{"name":"overflow","value":"auto","source":"default"},{"name":"retention_bytes","value":"-1","source":"default"},{"name":"retention_ms","value":"1000","source":"stream"},{"name":"subject_index","value":"false","source":"default"},{"name":"subject_limits","value":"","source":"default"},{"name":"timestamp_type","value":"create","source":"default"}],"partitions":[{"partition":0,"start_offset":0,"end_offset":0}]}"#);
    insta::assert_snapshot!(json(&["stream", "alter", "a", "--partitions", "2", "--reset", "retention_ms"]), @r#"{"kind":"stream","schema":1,"name":"a","id":"ID","subjects":["a","a.>"],"settings":[{"name":"delete_acked","value":"false","source":"default"},{"name":"fsync","value":"per-batch","source":"default"},{"name":"keep_unread","value":"true","source":"default"},{"name":"max_bytes","value":"-1","source":"default"},{"name":"max_message_bytes","value":"1048576","source":"default"},{"name":"max_messages","value":"-1","source":"default"},{"name":"overflow","value":"auto","source":"default"},{"name":"retention_bytes","value":"-1","source":"default"},{"name":"retention_ms","value":"604800000","source":"default"},{"name":"subject_index","value":"false","source":"default"},{"name":"subject_limits","value":"","source":"default"},{"name":"timestamp_type","value":"create","source":"default"}],"partitions":[{"partition":0,"start_offset":0,"end_offset":0},{"partition":1,"start_offset":0,"end_offset":0}]}"#);
    insta::assert_snapshot!(json(&["produce", "a", "x", "y", "--partition", "1"]), @r#"{"kind":"produced","schema":1,"stream":"a","records":2,"partitions":[{"partition":1,"records":2,"first_offset":0,"last_offset":1}]}"#);
    insta::assert_snapshot!(json(&["stream", "describe", "a"]), @r#"{"kind":"stream","schema":1,"name":"a","id":"ID","subjects":["a","a.>"],"settings":[{"name":"delete_acked","value":"false","source":"default"},{"name":"fsync","value":"per-batch","source":"default"},{"name":"keep_unread","value":"true","source":"default"},{"name":"max_bytes","value":"-1","source":"default"},{"name":"max_message_bytes","value":"1048576","source":"default"},{"name":"max_messages","value":"-1","source":"default"},{"name":"overflow","value":"auto","source":"default"},{"name":"retention_bytes","value":"-1","source":"default"},{"name":"retention_ms","value":"604800000","source":"default"},{"name":"subject_index","value":"false","source":"default"},{"name":"subject_limits","value":"","source":"default"},{"name":"timestamp_type","value":"create","source":"default"}],"partitions":[{"partition":0,"start_offset":0,"end_offset":0},{"partition":1,"start_offset":0,"end_offset":2}]}"#);
    insta::assert_snapshot!(json(&["stream", "list"]), @r#"{"kind":"stream_list","schema":1,"streams":[{"name":"a","id":"ID","partitions":2,"subjects":["a","a.>"]}]}"#);
    insta::assert_snapshot!(json(&["consume", "a", "-n", "1"]), @r#"{"kind":"record","schema":1,"stream":"a","partition":1,"offset":0,"timestamp_ms":0,"subject":"a","key":null,"key_base64":null,"value":"x","value_base64":null,"headers":[]}"#);
    insta::assert_snapshot!(json(&["stream", "delete", "a", "--yes"]), @r#"{"kind":"stream_deleted","schema":1,"name":"a"}"#);
    if cfg!(target_os = "linux") {
        let tuned = run(&["tune", "--output", "json"]).stdout;
        assert!(
            tuned.starts_with("{\"kind\":\"tune\",\"schema\":1,\"improve\":"),
            "{tuned}"
        );
    }
}

#[test]
fn people_get_tables() {
    let dev = Dev::start(&["--no-sample"]);
    let (stdout, stderr) = dev.run(&["stream", "list"]);
    assert_eq!(stdout, "");
    insta::assert_snapshot!(stderr, @"there are no streams; deras stream create NAME makes one");
    dev.run(&[
        "stream",
        "create",
        "orders",
        "--partitions",
        "2",
        "--set",
        "retention_ms=1000",
    ]);
    dev.run(&["produce", "orders", "x", "--partition", "1"]);
    insta::assert_snapshot!(dev.run(&["stream", "list"]).0, @"
    stream  partitions  subjects
    orders  2           orders, orders.>
    ");
    let (described, _) = dev.run(&["stream", "describe", "orders"]);
    let id = described
        .lines()
        .nth(1)
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    insta::assert_snapshot!(described.replace(id, "ID"), @"
    stream    orders
    id        ID
    subjects  orders, orders.>

    Settings:
      delete_acked       false      default
      fsync              per-batch  default
      keep_unread        true       default
      max_bytes          -1         default
      max_message_bytes  1048576    default
      max_messages       -1         default
      overflow           auto       default
      retention_bytes    -1         default
      retention_ms       1000       stream
      subject_index      false      default
      subject_limits     none       default
      timestamp_type     create     default

    Partitions:
      partition  first offset  next offset  records
      0          0             0            0
      1          0             1            1
    ");
}

/// `tail` shows what is there and then what arrives, as it arrives.
#[test]
#[cfg(unix)]
fn tail_follows_a_stream_until_it_is_stopped() {
    let dev = Dev::start(&["--no-sample"]);
    dev.run(&["stream", "create", "orders"]);
    dev.run(&["produce", "orders", "1", "2", "3"]);
    let mut tail = dev
        .command(&["tail", "orders", "--last", "2"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(tail.stdout.take().unwrap());
    let mut next = || {
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        line
    };
    assert_eq!([next(), next()], ["2\n", "3\n"]);
    dev.run(&["produce", "orders", "4"]);
    assert_eq!(next(), "4\n");
    let interrupt = Command::new("kill")
        .args(["-INT", &tail.id().to_string()])
        .status();
    assert!(interrupt.unwrap().success());
    assert_eq!(
        tail.wait().unwrap().code(),
        Some(0),
        "stopping it is no failure"
    );
    let mut stderr = String::new();
    tail.stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert_eq!(stderr, "watching orders; Ctrl-C stops\n");
}

#[test]
#[cfg(unix)]
fn dev_says_what_it_is_for_and_keeps_data_only_where_it_is_told() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().to_str().unwrap();
    let start = || {
        let mut child = deras(&["dev", "--listen", "127.0.0.1:0", "--data-dir", path])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut said = String::new();
        while !said.contains("  write:") {
            assert_ne!(stderr.read_line(&mut said).unwrap(), 0, "{said}");
        }
        let url = said
            .split_whitespace()
            .find(|word| word.starts_with("deras://"));
        let url = url.unwrap().trim_end_matches(';').to_owned();
        (child, stderr, said, url)
    };
    let (mut child, mut stderr, said, url) = start();
    insta::assert_snapshot!(said.replace(&url, "URL"), @"
    warning: this node is for development: anyone who can reach it can read and change everything
      fix: use `deras start` for data you need
    ready on URL; Ctrl-C stops it
      read:   deras tail sample --server URL
      write:  deras produce sample hello --server URL
    ");
    let wrote = run(&["produce", "sample", "kept", "--server", &url]);
    assert_eq!(wrote.status, 0, "{}", wrote.stderr);
    let stop = Command::new("kill").arg(child.id().to_string()).status();
    assert!(stop.unwrap().success());
    assert_eq!(child.wait().unwrap().code(), Some(0));
    let mut rest = String::new();
    stderr.read_to_string(&mut rest).unwrap();
    assert_eq!(rest, "stopping\n");
    assert!(Path::new(path).join("streams").is_dir());

    let (mut child, _stderr, _, url) = start();
    let read = run(&["consume", "sample", "--server", &url, "--quiet"]).stdout;
    assert_eq!(read.lines().count(), 4, "{read}");
    assert!(read.ends_with("kept\n"), "the sample was not written again");
    let address = url.trim_start_matches("deras://");
    let taken = run(&["dev", "--listen", address]);
    assert_eq!(taken.status, 1);
    assert!(
        taken.stderr.contains("pick another with --listen"),
        "{}",
        taken.stderr
    );
    child.kill().unwrap();
    child.wait().unwrap();
}

/// A consumer that nobody reads from stops instead of running on.
#[test]
#[cfg(unix)]
fn a_closed_pipe_ends_the_command() {
    let dev = Dev::start(&[]);
    let mut consume = dev
        .command(&["consume", "sample", "--follow"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(consume.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    drop(stdout);
    std::thread::sleep(Duration::from_millis(50));
    dev.run(&["produce", "sample", "more"]);
    assert_eq!(consume.wait().unwrap().code(), Some(1));
}

/// A consumer group from the terminal: a member reads, stops, and the group
/// goes on where it stopped or where it is told to.
#[test]
fn a_session_with_a_consumer_group() {
    let dev = Dev::start(&["--no-sample"]);
    dev.run(&["stream", "create", "orders", "--partitions", "2"]);
    assert_eq!(
        dev.run(&["group", "list", "orders"]).1,
        "stream orders has no consumer groups; deras consume STREAM --group NAME joins one\n"
    );
    dev.run(&["produce", "orders", "1", "2", "3", "--key", "a"]);

    let join = [
        "consume", "orders", "--group", "billing", "--from", "earliest",
    ];
    let more = ["--instance", "till-1", "-n", "2"];
    let (printed, said) = dev.run(&[&join[..], &more].concat());
    assert_eq!(printed, "1\n2\n");
    insta::assert_snapshot!(said, @"
    joined group billing of orders; Ctrl-C stops
    got partitions 0, 1
    gave up partitions 0, 1
    ");
    let mut member = dev
        .command(&[&join[..], &more[..2]].concat())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut next = String::new();
    let mut stdout = BufReader::new(member.stdout.take().unwrap());
    stdout.read_line(&mut next).unwrap();
    assert_eq!(next, "3\n", "the group goes on after what was committed");
    let shown = until(|| {
        let (shown, _) = dev.run(&["group", "describe", "orders", "billing"]);
        // The commit follows what was printed.
        shown
            .lines()
            .any(|line| line.starts_with("lag") && line.ends_with(" 0"))
            .then_some(shown)
    });
    insta::assert_snapshot!(steady_table(&shown), @"
    group    billing
    stream   orders
    id       ID
    filter   >
    members  1
    lag      0

    Members:
      member    instance  partitions
      MEMBERID  till-1    0, 1

    Partitions:
      partition  committed  end  lag  member
      0          0          0    0    till-1
      1          3          3    0    till-1
    ");
    let refused = dev.fails(&["group", "reset", "orders", "billing", "--to", "earliest"]);
    insta::assert_snapshot!(refused, @"
    error: the server refused SeekSubscription: consumer group billing has a member that reads this partition; stop its members first (subscription_in_use (62))
      fix: stop the consumer it has, or use a subscription that several can share
    ");
    let interrupt = Command::new("kill")
        .args(["-INT", &member.id().to_string()])
        .status();
    assert!(interrupt.unwrap().success());
    assert_eq!(member.wait().unwrap().code(), Some(0));

    let start = ["group", "reset", "orders", "billing", "--to", "earliest"];
    let (shown, said) = dev.run(&[&start[..], &["--dry-run"]].concat());
    insta::assert_snapshot!(shown, @"
    partition  from  to  records
    0          0     0   none
    1          3     0   3 again
    ");
    assert_eq!(
        said,
        "nothing changed; leave out --dry-run to move billing\n"
    );
    let (listed, _) = dev.run(&["group", "list", "orders"]);
    insta::assert_snapshot!(listed, @"
    group    members  lag
    billing  1        0
    ");
    dev.run(&start);
    // Another member would wait until the one with a name is given up.
    let (printed, _) = dev.run(&[&join[..], &more[..2], &["-n", "3"]].concat());
    assert_eq!(printed, "1\n2\n3\n");

    dev.run(&["subscription", "create", "orders", "work"]);
    let other = dev.fails(&["group", "describe", "orders", "work"]);
    insta::assert_snapshot!(other, @"
    error: work is a subscription with the mode shared, not a consumer group
      fix: use `deras subscription` for it
    ");
    let json = ["group", "describe", "orders", "billing", "--output", "json"];
    let (json, _) = dev.run(&json);
    insta::assert_snapshot!(steady(&json), @r#"{"kind":"group","schema":1,"stream":"orders","name":"billing","id":"ID","filter":null,"lag":0,"members":[{"id":"ID","instance_id":"till-1"}],"partitions":[{"partition":0,"committed_offset":0,"end_offset":0,"lag":0,"member":"ID"},{"partition":1,"committed_offset":3,"end_offset":3,"lag":0,"member":"ID"}]}"#);
    let deleted = dev.run(&["group", "delete", "orders", "billing", "--yes"]);
    assert_eq!(deleted.1, "deleted group billing\n");
}

/// A stream that keeps the newest value of each subject, publishes that go by
/// what was read, and a purge.
#[test]
fn a_session_with_limits() {
    let dev = Dev::start(&["--no-sample"]);
    let create = ["stream", "create", "homes", "--subjects", "homes.>"];
    let limits = ["--set", "subject_limits=homes.*.temperature messages=1"];
    let index = ["--set", "subject_index=true"];
    dev.run(&[&create[..], &limits, &index].concat());
    for value in ["20.5", "21.0", "21.5"] {
        dev.run(&[
            "produce",
            "homes",
            value,
            "--subject",
            "homes.1.temperature",
        ]);
    }
    let log = ["produce", "homes", "--subject", "homes.1.log"];
    dev.run(&[&log[..], &["on", "--expect-last-of-subject", "none"]].concat());
    assert_eq!(dev.run(&["consume", "homes"]).0, "21.5\non\n");
    let off = |last| {
        dev.command(&[&log[..], &["off", "--expect-last", last]].concat())
            .output()
    };
    let lost = Ran::from(off("2").unwrap());
    assert_eq!(lost.status, 1);
    insta::assert_snapshot!(lost.stderr, @"
    error: the message was not written to partition 0 of stream homes: the last message is at offset 3, not where it expects it (records written before it: 0)
      fix: read what came since, and decide again; `deras stream describe` shows the next offset
    ");
    assert_eq!(Ran::from(off("3").unwrap()).status, 0);
    let two = ["produce", "homes", "a", "b", "--expect-last", "3"];
    insta::assert_snapshot!(wrong(&two), @"
    error: only one record can expect an offset, since it is the last one after that
      fix: give one VALUE, or --whole to send the input as one record
    ");

    let purge = ["stream", "purge", "homes", "--before", "3"];
    insta::assert_snapshot!(wrong(&purge), @"
    error: --before is an offset, and each partition has its own
      fix: add --partition N, or give a time
    ");
    let yes = ["--partition", "0", "--yes"];
    let (_, said) = dev.run(&[&purge[..], &yes].concat());
    insta::assert_snapshot!(said, @"
    purged stream homes
      partition 0: 1 record removed
    ");
    let rest = [
        "stream",
        "purge",
        "homes",
        "--subject",
        "homes.*.log",
        "--yes",
    ];
    let (_, said) = dev.run(&rest);
    insta::assert_snapshot!(said, @"
    purged stream homes
      partition 0: removed those before offset 5
    ");
    let (json, _) = dev.run(&["stream", "purge", "homes", "--yes", "--output", "json"]);
    insta::assert_snapshot!(json, @r#"{"kind":"stream_purged","schema":1,"name":"homes","partitions":[{"partition":0,"before":5,"start_offset":5}]}"#);
    assert_eq!(dev.run(&["consume", "homes"]).0, "");
}

/// A queue from the terminal: made, watched, worked on, and its dead letters
/// given back.
#[test]
fn a_session_with_a_queue() {
    let dev = Dev::start(&["--no-sample"]);
    let made = dev.run(&["queue", "create", "jobs", "--set", "max_deliveries=1"]);
    assert_eq!(
        made,
        (
            String::new(),
            "created queue jobs with 1 partition\n".into()
        )
    );
    let (_, said) = dev.run(&["queue", "consume", "jobs"]);
    assert_eq!(said, "took 0 messages from jobs\n");
    dev.run(&["produce", "jobs", "a", "b", "c", "d"]);
    let (printed, said) = dev.run(&["queue", "consume", "jobs", "-n", "1"]);
    assert_eq!(
        (printed.as_str(), said.as_str()),
        ("a\n", "took 1 message from jobs\n")
    );

    let (shown, _) = dev.run(&["queue", "describe", "jobs"]);
    insta::assert_snapshot!(steady_table(&shown), @"
    subscription  jobs
    stream        jobs
    id            ID
    mode          shared
    filter        >
    consumers     0
    not done      3
    oldest        AGO

    Settings:
      dead_letter                 true                     default
      dead_letter_expired         false                    default
      expire_after_ms             604800000                default
      lock_max_ms                 43200000                 default
      lock_min_ms                 1000                     default
      max_consumers               -1                       default
      max_deliveries              1                        subscription
      max_in_flight               2000                     default
      max_in_flight_per_consumer  1000                     default
      pause_at_failures           -1                       default
      paused                      false                    default
      rebalance_timeout_ms        60000                    default
      retry                       exponential:1000:300000  default
      session_timeout_ms          30000                    default

    Partitions:
      partition  ready  in flight  waiting  dying  oldest offset  oldest
      0          3      0          0        0      1              AGO
    ");
    let paused = dev.run(&["queue", "pause", "jobs"]).1;
    assert_eq!(paused, "paused jobs\n");
    assert_eq!(dev.run(&["queue", "consume", "jobs"]).0, "");
    assert_eq!(dev.run(&["queue", "resume", "jobs"]).1, "resumed jobs\n");
    let printed = dev.run(&["queue", "consume", "jobs", "-n", "2"]).0;
    assert_eq!(printed, "b\nc\n");

    let refused = deras(&["queue", "purge", "jobs", "--server", &dev.url]).output();
    let refused = Ran::from(refused.unwrap());
    assert_eq!(refused.status, 2);
    insta::assert_snapshot!(refused.stderr, @"
    error: purging `jobs` drops messages that nobody handled, and nobody is there to ask
      fix: add --yes to do it without asking
    ");
    let kept = dev
        .run(&["queue", "purge", "jobs", "--yes", "--before", "1h"])
        .1;
    assert_eq!(kept, "dropped 0 messages from jobs\n");
    let purged = dev.run(&["queue", "purge", "jobs", "--yes"]).1;
    assert_eq!(purged, "dropped 1 message from jobs\n");
    assert_eq!(
        dev.run(&["queue", "dead-letters", "jobs"]).1,
        "jobs gave up on no message\n"
    );
    assert_eq!(
        dev.run(&["queue", "redrive", "jobs"]).1,
        "published 0 messages to jobs again\n"
    );

    dev.run(&["produce", "jobs", "e", "f", "g"]);
    let no = ["queue", "consume", "jobs", "-n", "2", "--reject", "no\nway"];
    assert_eq!(dev.run(&no).0, "e\nf\n");
    let letters = until(|| {
        let letters = dev.run(&["queue", "dead-letters", "jobs"]).0;
        (letters.lines().count() == 3).then_some(letters)
    });
    let rows: Vec<_> = letters.lines().skip(1).collect();
    let row = |line: &str| {
        line.split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    for (row, (at, value)) in rows
        .iter()
        .map(|line| row(line))
        .zip([("0/4", "e"), ("0/5", "f")])
    {
        assert_eq!((row[0].as_str(), row[2].as_str()), (at, "1"));
        assert_eq!(row[3..], ["rejected:", "no…", value]);
    }
    let one = ["queue", "dead-letters", "jobs", "-n", "1"];
    assert_eq!(dev.run(&one).1, "there may be more; -n N shows them\n");
    let mut json = one.to_vec();
    json.extend(["--output", "json"]);
    insta::assert_snapshot!(steady(&dev.run(&json).0), @r#"{"kind":"dead_letter","schema":1,"stream":"jobs.dlq","partition":0,"offset":0,"timestamp_ms":0,"subject":"jobs","key":null,"key_base64":null,"value":"e","value_base64":null,"headers":[{"name":"x-deras-origin-stream","value":"jobs","value_base64":null},{"name":"x-deras-origin-partition","value":"0","value_base64":null},{"name":"x-deras-origin-offset","value":"4","value_base64":null},{"name":"x-deras-origin-subscription","value":"jobs","value_base64":null},{"name":"x-deras-origin-deliveries","value":"1","value_base64":null},{"name":"x-deras-origin-reason","value":"rejected","value_base64":null},{"name":"x-deras-origin-reason-text","value":"no\nway","value_base64":null}],"origin":{"stream":"jobs","partition":0,"offset":4,"subscription":"jobs","deliveries":1,"reason":"rejected","reason_text":"no\nway"}}"#);
    redrive(&dev);
}

/// Gives the two dead letters back, one after the other.
fn redrive(dev: &Dev) {
    let some = dev.run(&["queue", "redrive", "jobs", "-n", "1"]).1;
    assert_eq!(some, "published 1 message to jobs again\n");
    let rest = dev.run(&["queue", "redrive", "jobs", "--output", "json"]).0;
    insta::assert_snapshot!(rest, @r#"{"kind":"redriven","schema":1,"stream":"jobs","subscription":"jobs","messages":1}"#);
    assert_eq!(dev.run(&["queue", "consume", "jobs"]).0, "g\ne\nf\n");
}

#[test]
fn a_session_with_subscriptions() {
    let dev = Dev::start(&["--no-sample"]);
    dev.run(&["stream", "create", "orders", "--partitions", "2"]);
    let none = dev.run(&["subscription", "list", "orders"]).1;
    insta::assert_snapshot!(none, @"stream orders has no subscriptions; deras subscription create STREAM NAME makes one");
    let made = dev.run(&[
        "subscription",
        "create",
        "orders",
        "eu",
        "--mode",
        "key-shared",
        "--filter",
        "orders.eu.>",
        "--from",
        "latest",
    ]);
    assert_eq!(made.1, "created subscription eu of stream orders\n");
    dev.run(&["subscription", "create", "orders", "all"]);
    dev.run(&["produce", "orders", "x", "--partition", "1"]);
    insta::assert_snapshot!(dev.run(&["subscription", "list", "orders"]).0, @"
    subscription  mode        not done  in flight
    eu            key-shared  1         0
    all           shared      1         0
    ");
    let changed = dev.run(&[
        "subscription",
        "alter",
        "orders",
        "eu",
        "--set",
        "max_deliveries=3",
        "--filter",
        ">",
    ]);
    insta::assert_snapshot!(steady_table(&changed.0), @"
    subscription  eu
    stream        orders
    id            ID
    mode          key-shared
    filter        >
    consumers     0
    not done      1
    oldest        AGO

    Settings:
      dead_letter                 true                     default
      dead_letter_expired         false                    default
      expire_after_ms             604800000                default
      lock_max_ms                 43200000                 default
      lock_min_ms                 1000                     default
      max_consumers               -1                       default
      max_deliveries              3                        subscription
      max_in_flight               2000                     default
      max_in_flight_per_consumer  1000                     default
      pause_at_failures           -1                       default
      paused                      false                    default
      rebalance_timeout_ms        60000                    default
      retry                       exponential:1000:300000  default
      session_timeout_ms          30000                    default

    Partitions:
      partition  ready  in flight  waiting  dying  oldest offset  oldest
      0          0      0          0        0      0              -
      1          1      0          0        0      0              AGO
    ");
    let purged = dev
        .run(&["subscription", "purge", "orders", "all", "--yes"])
        .1;
    assert_eq!(purged, "dropped 1 message from all\n");
    let deleted = dev
        .run(&["subscription", "delete", "orders", "all", "--yes"])
        .1;
    assert_eq!(deleted, "deleted subscription all\n");
    let json = |args: &[&str]| {
        let mut args = args.to_vec();
        args.extend(["--output", "json"]);
        steady(&dev.run(&args).0)
    };
    insta::assert_snapshot!(json(&["subscription", "describe", "orders", "eu"]), @r#"{"kind":"subscription","schema":1,"stream":"orders","name":"eu","id":"ID","mode":"key-shared","filter":null,"consumers":0,"backlog":1,"oldest_timestamp_ms":0,"settings":[{"name":"dead_letter","value":"true","source":"default"},{"name":"dead_letter_expired","value":"false","source":"default"},{"name":"expire_after_ms","value":"604800000","source":"default"},{"name":"lock_max_ms","value":"43200000","source":"default"},{"name":"lock_min_ms","value":"1000","source":"default"},{"name":"max_consumers","value":"-1","source":"default"},{"name":"max_deliveries","value":"3","source":"subscription"},{"name":"max_in_flight","value":"2000","source":"default"},{"name":"max_in_flight_per_consumer","value":"1000","source":"default"},{"name":"pause_at_failures","value":"-1","source":"default"},{"name":"paused","value":"false","source":"default"},{"name":"rebalance_timeout_ms","value":"60000","source":"default"},{"name":"retry","value":"exponential:1000:300000","source":"default"},{"name":"session_timeout_ms","value":"30000","source":"default"}],"partitions":[{"partition":0,"backlog":0,"ready":0,"in_flight":0,"waiting":0,"dying":0,"dead_letter_error":null,"dead_letters_refused":0,"rests_until_ms":null,"oldest_offset":0,"oldest_timestamp_ms":null},{"partition":1,"backlog":1,"ready":1,"in_flight":0,"waiting":0,"dying":0,"dead_letter_error":null,"dead_letters_refused":0,"rests_until_ms":null,"oldest_offset":0,"oldest_timestamp_ms":0}]}"#);
    insta::assert_snapshot!(json(&["subscription", "list", "orders"]), @r#"{"kind":"subscription_list","schema":1,"stream":"orders","subscriptions":[{"name":"eu","id":"ID","mode":"key-shared","backlog":1,"in_flight":0}]}"#);
    insta::assert_snapshot!(json(&["subscription", "purge", "orders", "eu", "--yes"]), @r#"{"kind":"purged","schema":1,"stream":"orders","subscription":"eu","messages":1}"#);
    insta::assert_snapshot!(json(&["subscription", "delete", "orders", "eu", "--yes"]), @r#"{"kind":"subscription_deleted","schema":1,"stream":"orders","name":"eu"}"#);
}

/// What `look` finds, once it does.
fn until<T>(mut look: impl FnMut() -> Option<T>) -> T {
    for _ in 0..200 {
        if let Some(found) = look() {
            return found;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("it never came");
}

/// The tables of `describe` without what differs from run to run.
fn steady_table(text: &str) -> String {
    let id = text
        .lines()
        .find_map(|line| line.strip_prefix("id "))
        .unwrap()
        .trim();
    let text = text.replace(id, "ID");
    // The first digits of the IDs of members, below the header.
    let members = text.lines().skip_while(|line| *line != "Members:");
    let members = members.skip(2).take_while(|line| !line.is_empty());
    let members = members.filter_map(|line| line.split_whitespace().next());
    let members: Vec<_> = members.map(ToOwned::to_owned).collect();
    let hide = |text: String, member: &String| text.replace(member, "MEMBERID");
    let text = members.iter().fold(text, hide);
    (0..60).rev().fold(text, |text, seconds| {
        text.replace(&format!("{seconds}s ago"), "AGO")
    })
}
