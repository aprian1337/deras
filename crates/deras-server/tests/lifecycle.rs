// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Starts the real binary and checks its lifecycle: ready, serve, SIGTERM
//! drain with exit 0, a crash record on panic, and the toy counter
//! converging across shards.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions; a failure should stop the test"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(20);

struct Server {
    child: Child,
    lines: mpsc::Receiver<String>,
    log: Vec<String>,
    addrs: Vec<SocketAddr>,
}

impl Server {
    fn start(name: &str, shards: usize, env: &[(&str, &str)]) -> (Self, PathBuf) {
        let dir = std::env::temp_dir().join(format!("deras-server-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut child = Command::new(env!("CARGO_BIN_EXE_deras-server"))
            .args([
                "--listen",
                "127.0.0.1:0",
                "--shards",
                &shards.to_string(),
                "--drain-timeout",
                "2000",
            ])
            .arg("--data-dir")
            .arg(&dir)
            .envs(env.iter().copied())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut server = Self {
            child,
            lines,
            log: Vec::new(),
            addrs: Vec::new(),
        };
        server.wait_for("ready");
        (server, dir)
    }

    /// Reads log lines until one ends with `suffix`, collecting shard addresses.
    fn wait_for(&mut self, suffix: &str) {
        let end = Instant::now() + DEADLINE;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no `{suffix}` in {:#?}", self.log));
            if let Some(rest) = line.split("listening on ").nth(1) {
                self.addrs
                    .push(rest.split(',').next().unwrap().parse().unwrap());
            }
            let done = line.ends_with(suffix);
            self.log.push(line);
            if done {
                return;
            }
        }
    }

    fn sigterm(&self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn wait(&mut self) -> ExitStatus {
        let end = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                while let Ok(line) = self.lines.recv_timeout(Duration::from_millis(200)) {
                    self.log.push(line);
                }
                return status;
            }
            assert!(Instant::now() < end, "server did not exit: {:#?}", self.log);
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn request(stream: &mut TcpStream, line: &str) -> String {
    stream.write_all(format!("{line}\n").as_bytes()).unwrap();
    let mut reply = Vec::new();
    let mut byte = [0];
    while reply.last() != Some(&b'\n') {
        assert_eq!(stream.read(&mut byte).unwrap(), 1, "connection closed");
        reply.push(byte[0]);
    }
    String::from_utf8(reply).unwrap().trim_end().to_owned()
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    stream
}

#[test]
fn sigterm_drains_and_exits_zero() {
    let (mut server, dir) = Server::start("drain", 2, &[]);
    assert_eq!(server.addrs.len(), 2);
    assert!(
        server
            .log
            .iter()
            .any(|l| l.contains(env!("CARGO_PKG_VERSION")))
    );
    assert!(
        server
            .log
            .iter()
            .any(|l| l.contains("driver io_uring") || l.contains("driver polling"))
    );

    let mut idle = connect(server.addrs[1]);
    assert_eq!(request(&mut idle, "ping"), "pong");

    server.sigterm();
    let status = server.wait();
    assert!(status.success(), "{status}: {:#?}", server.log);
    assert!(server.log.iter().any(|l| l.ends_with("stopped")));

    // The drained connection was closed by the server.
    let mut rest = Vec::new();
    assert_eq!(idle.read_to_end(&mut rest).unwrap(), 0);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn counter_converges_across_shards() {
    let (mut server, dir) = Server::start("counter", 2, &[]);
    let mut a = connect(server.addrs[0]);
    let mut b = connect(server.addrs[1]);
    assert_eq!(request(&mut a, "inc 3"), "ok 3");
    assert_eq!(request(&mut b, "inc 4"), "ok 4");
    assert_eq!(request(&mut a, "inc nope"), "error `nope` is not a count");

    // Each shard learns the other's increments through gossip.
    let end = Instant::now() + DEADLINE;
    for stream in [&mut a, &mut b] {
        while request(stream, "get") != "value 7" {
            assert!(
                Instant::now() < end,
                "shards did not converge: {:#?}",
                server.log
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    server.sigterm();
    assert!(server.wait().success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn panic_writes_a_crash_record() {
    let (mut server, dir) = Server::start("crash", 1, &[("DERAS_FAULT", "panic-after-ready")]);
    let status = server.wait();
    assert!(!status.success());
    let record = crash_record(&dir);
    for field in [
        "version: ",
        "thread: main",
        "location: ",
        "message: fault injected",
    ] {
        assert!(record.contains(field), "missing `{field}` in:\n{record}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn crash_record(dir: &Path) -> String {
    let entry = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("crash-"))
        })
        .expect("no crash record");
    std::fs::read_to_string(entry).unwrap()
}
