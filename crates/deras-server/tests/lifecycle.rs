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
    /// Starts a node with `shards` shards in a fresh data directory.
    fn start(name: &str, shards: usize, env: &[(&str, &str)]) -> (Self, PathBuf) {
        let dir = temp_dir(name);
        Self::start_in(&dir, shards, env)
    }

    /// Starts a node with `shards` shards in `dir`, as it is.
    fn start_in(dir: &Path, shards: usize, env: &[(&str, &str)]) -> (Self, PathBuf) {
        let server = Self::launch(dir, &["--shards", &shards.to_string()], env);
        (server, dir.to_owned())
    }

    /// Starts a node in `dir` with `args` and waits until it is ready.
    fn launch(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_deras-server"))
            .args(["--listen", "127.0.0.1:0", "--drain-timeout", "2000"])
            .args(args)
            .arg("--data-dir")
            .arg(dir)
            // Hermetic even when the tests themselves run under systemd.
            .env_remove("NOTIFY_SOCKET")
            .env_remove("WATCHDOG_USEC")
            .env_remove("WATCHDOG_PID")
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
        server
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

    /// Collects the log lines that arrived so far.
    #[cfg(target_os = "linux")]
    fn drain_log(&mut self) {
        while let Ok(line) = self.lines.try_recv() {
            self.log.push(line);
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
fn a_failed_shard_stops_the_node_with_a_failure() {
    let (mut server, dir) = Server::start(
        "shard-error",
        2,
        &[("DERAS_FAULT", "shard-error-after-ready")],
    );
    // The node stops by itself, without waiting for a signal.
    let status = server.wait();
    assert!(!status.success(), "{status}: {:#?}", server.log);
    assert!(
        server
            .log
            .iter()
            .any(|l| l.ends_with("shard 0 failed, stopping the node")),
        "{:#?}",
        server.log
    );
    assert!(!server.log.iter().any(|l| l.ends_with("stopped")));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_stuck_connection_is_closed_at_the_drain_deadline() {
    let (mut server, dir) = Server::start("stuck", 1, &[]);
    // Send requests without reading replies until the server blocks writing
    // to us, so the connection cannot notice the shutdown by itself.
    let stream = connect(server.addrs[0]);
    let mut writer = stream.try_clone().unwrap();
    thread::spawn(move || {
        // Unknown requests are echoed back, so long lines fill the buffers fast.
        let line = format!("{}\n", "x".repeat(2_000));
        let lines = line.repeat(256);
        while writer.write_all(lines.as_bytes()).is_ok() {}
    });
    thread::sleep(Duration::from_secs(2));

    let started = Instant::now();
    server.sigterm();
    let status = server.wait();
    let took = started.elapsed();
    assert!(status.success(), "{status}: {:#?}", server.log);
    assert!(
        server
            .log
            .iter()
            .any(|l| l.contains("draining 1 connections")),
        "{:#?}",
        server.log
    );
    assert!(
        server
            .log
            .iter()
            .any(|l| l.contains("drain deadline passed, closing 1 connections")),
        "{:#?}",
        server.log
    );
    // The drain timeout is 2 s: the server waits for it, and not much longer.
    assert!(
        took >= Duration::from_millis(1_900),
        "exited after {took:?}"
    );
    assert!(took < Duration::from_secs(10), "exited after {took:?}");
    drop(stream);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn idle_connections_drain_without_waiting_for_the_deadline() {
    let (mut server, dir) = Server::start("idle", 1, &[]);
    let mut idle = connect(server.addrs[0]);
    assert_eq!(request(&mut idle, "ping"), "pong");
    let started = Instant::now();
    server.sigterm();
    assert!(server.wait().success(), "{:#?}", server.log);
    assert!(
        started.elapsed() < Duration::from_millis(1_500),
        "{:?}",
        started.elapsed()
    );
    assert!(
        !server.log.iter().any(|l| l.contains("deadline passed")),
        "{:#?}",
        server.log
    );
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
fn panic_writes_a_crash_record_that_the_next_start_reports() {
    let (mut server, dir) = Server::start("crash", 1, &[("DERAS_FAULT", "panic-after-ready")]);
    let status = server.wait();
    assert!(!status.success());
    let (path, record) = crash_record(&dir);
    for field in [
        "deras-server crash record\nformat: 1\n",
        &format!("version: {}\n", env!("CARGO_PKG_VERSION")),
        "time_unix_ms: ",
        &format!("pid: {}\n", server.child.id()),
        "thread: main\n",
        "location: crates/deras-server/src/main.rs:",
        "message: fault injected by DERAS_FAULT=panic-after-ready\n",
        "backtrace:\n",
    ] {
        assert!(record.contains(field), "missing `{field}` in:\n{record}");
    }
    // The panic happened on the main thread, which serves no shard.
    assert!(!record.contains("shard: "), "{record}");

    let (mut again, _) = Server::start_in(&dir, 1, &[]);
    let reported = path.with_extension("reported.txt");
    let expected = "previous run crashed: fault injected by DERAS_FAULT=panic-after-ready (at \
         crates/deras-server/src/main.rs:";
    assert!(
        again.log.iter().any(|l| l.contains(expected)
            && l.ends_with(&format!(
                "thread main, version {}); record {}",
                env!("CARGO_PKG_VERSION"),
                path.display()
            ))),
        "{:#?}",
        again.log
    );
    assert!(!path.exists());
    assert!(reported.exists());
    again.sigterm();
    assert!(again.wait().success(), "{:#?}", again.log);
    // Reported once: a third start says nothing about it.
    let (mut third, _) = Server::start_in(&dir, 1, &[]);
    assert!(
        !third.log.iter().any(|l| l.contains("previous run crashed")),
        "{:#?}",
        third.log
    );
    third.sigterm();
    assert!(third.wait().success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn auto_shards_explains_its_count() {
    let dir = temp_dir("auto");
    let mut server = Server::launch(&dir, &[], &[]);
    let starting = server
        .log
        .iter()
        .find(|l| l.contains(" starting "))
        .unwrap();
    assert!(starting.contains(" shards (auto: "), "{starting}");
    server.sigterm();
    assert!(server.wait().success(), "{:#?}", server.log);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A notification socket like the one systemd passes in `NOTIFY_SOCKET`.
#[cfg(target_os = "linux")]
struct NotifySocket {
    socket: std::os::unix::net::UnixDatagram,
    path: PathBuf,
}

#[cfg(target_os = "linux")]
impl NotifySocket {
    fn bind(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("deras-notify-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let socket = std::os::unix::net::UnixDatagram::bind(&path).unwrap();
        socket.set_read_timeout(Some(DEADLINE)).unwrap();
        Self { socket, path }
    }

    fn var(&self) -> &str {
        self.path.to_str().unwrap()
    }

    /// The next message, waiting up to `timeout`, or `None` if none came.
    fn next_within(&self, timeout: Duration) -> Option<String> {
        self.socket.set_read_timeout(Some(timeout)).unwrap();
        let mut buf = [0; 1024];
        match self.socket.recv(&mut buf) {
            Ok(n) => Some(String::from_utf8(buf[..n].to_vec()).unwrap()),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                None
            }
            Err(e) => panic!("cannot read the notification socket: {e}"),
        }
    }

    fn next(&self) -> String {
        self.next_within(DEADLINE).expect("no notification arrived")
    }
}

#[cfg(target_os = "linux")]
impl Drop for NotifySocket {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_hears_ready_watchdog_pings_and_stopping() {
    let notify = NotifySocket::bind("ready");
    let (mut server, dir) = Server::start(
        "notify",
        2,
        // Checks every 250 ms and beats twice as often: a shard would have to
        // be late by a whole check period to be reported stalled.
        &[("NOTIFY_SOCKET", notify.var()), ("WATCHDOG_USEC", "500000")],
    );
    assert!(
        server
            .log
            .iter()
            .any(|l| l
                .ends_with("systemd watchdog every 500 ms, fed while every shard makes progress")),
        "{:#?}",
        server.log
    );
    // Sent before the "ready" line, so it is already waiting.
    assert_eq!(
        notify.next_within(Duration::from_millis(1)),
        Some(String::from("READY=1\nSTATUS=serving on 2 shards"))
    );
    for _ in 0..3 {
        assert_eq!(notify.next(), "WATCHDOG=1");
    }
    server.drain_log();
    assert!(
        !server
            .log
            .iter()
            .any(|l| l.contains("made no progress") || l.contains("making progress again")),
        "healthy shards were reported stalled or recovered: {:#?}",
        server.log
    );

    server.sigterm();
    let status = server.wait();
    assert!(status.success(), "{status}: {:#?}", server.log);
    // Pings may still arrive while the drain starts; then comes STOPPING=1,
    // asking for the 2 s drain timeout plus 5 s to exit.
    let stopping = loop {
        let message = notify
            .next_within(Duration::from_millis(500))
            .unwrap_or_else(|| panic!("no STOPPING=1: {:#?}", server.log));
        if message != "WATCHDOG=1" {
            break message;
        }
    };
    assert_eq!(
        stopping,
        "STOPPING=1\nSTATUS=draining connections\nEXTEND_TIMEOUT_USEC=7000000"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn a_stuck_shard_stops_the_watchdog_pings() {
    let notify = NotifySocket::bind("stall");
    let (mut server, dir) = Server::start(
        "stall",
        2,
        &[
            ("NOTIFY_SOCKET", notify.var()),
            ("WATCHDOG_USEC", "200000"),
            ("DERAS_FAULT", "stall-after-ready"),
        ],
    );
    assert_eq!(notify.next(), "READY=1\nSTATUS=serving on 2 shards");
    server.wait_for("made no progress since the last check; withholding the systemd watchdog ping");
    assert!(
        server
            .log
            .iter()
            .any(|l| l.contains("[main] shard 0 made no progress")),
        "{:#?}",
        server.log
    );
    // Shard 0 never beat, so no ping was ever sent, and none comes later:
    // systemd would kill the node once its interval passes.
    assert_eq!(notify.next_within(Duration::from_millis(600)), None);
    // Said once, not at every check.
    server.drain_log();
    let said = server
        .log
        .iter()
        .filter(|l| l.contains("made no progress"))
        .count();
    assert_eq!(said, 1, "{:#?}", server.log);

    // A blocked shard cannot drain, so SIGTERM would hang; kill it instead.
    server.child.kill().unwrap();
    server.wait();
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn a_shard_that_finished_draining_does_not_stop_the_watchdog_pings() {
    let notify = NotifySocket::bind("drained");
    let (mut server, dir) = Server::start(
        "drained",
        2,
        &[("NOTIFY_SOCKET", notify.var()), ("WATCHDOG_USEC", "200000")],
    );
    assert_eq!(notify.next(), "READY=1\nSTATUS=serving on 2 shards");
    // Keep shard 1 draining until the 2 s deadline, as in
    // `a_stuck_connection_is_closed_at_the_drain_deadline`; shard 0 has
    // nothing to drain and stops at once.
    let stream = connect(server.addrs[1]);
    let mut writer = stream.try_clone().unwrap();
    thread::spawn(move || {
        let line = format!("{}\n", "x".repeat(2_000));
        let lines = line.repeat(256);
        while writer.write_all(lines.as_bytes()).is_ok() {}
    });
    thread::sleep(Duration::from_secs(1));

    server.sigterm();
    loop {
        let message = notify
            .next_within(Duration::from_millis(500))
            .unwrap_or_else(|| panic!("no STOPPING=1: {:#?}", server.log));
        if message.starts_with("STOPPING=1") {
            break;
        }
    }
    // The node is still draining shard 1 and every live shard beats, so
    // systemd keeps hearing from it until it exits.
    let mut pings = 0;
    while let Some(message) = notify.next_within(Duration::from_millis(500)) {
        assert_eq!(message, "WATCHDOG=1");
        pings += 1;
    }
    let status = server.wait();
    assert!(status.success(), "{status}: {:#?}", server.log);
    assert!(
        server
            .log
            .iter()
            .any(|l| l.contains("drain deadline passed, closing 1 connections")),
        "{:#?}",
        server.log
    );
    assert!(
        !server.log.iter().any(|l| l.contains("made no progress")),
        "a stopped shard was reported stalled: {:#?}",
        server.log
    );
    // About 1.5 s of drain at one check per 100 ms.
    assert!(
        pings >= 8,
        "{pings} pings during the drain: {:#?}",
        server.log
    );
    drop(stream);
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn an_unusable_notify_socket_is_logged_and_the_node_runs_anyway() {
    let (mut server, dir) = Server::start(
        "bad-notify",
        1,
        &[
            ("NOTIFY_SOCKET", "relative/notify"),
            ("WATCHDOG_USEC", "30s"),
        ],
    );
    for expected in [
        "[main] not notifying systemd: NOTIFY_SOCKET `relative/notify` is neither an absolute path",
        "[main] not feeding the systemd watchdog: WATCHDOG_USEC `30s` is not a whole number",
    ] {
        assert!(
            server.log.iter().any(|l| l.starts_with(expected)),
            "missing `{expected}`: {:#?}",
            server.log
        );
    }
    let mut stream = connect(server.addrs[0]);
    assert_eq!(request(&mut stream, "ping"), "pong");
    server.sigterm();
    assert!(server.wait().success(), "{:#?}", server.log);
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn a_watchdog_without_a_notify_socket_is_not_fed() {
    let (mut server, dir) = Server::start("no-socket", 1, &[("WATCHDOG_USEC", "200000")]);
    assert!(
        !server.log.iter().any(|l| l.contains("watchdog")),
        "{:#?}",
        server.log
    );
    server.sigterm();
    assert!(server.wait().success(), "{:#?}", server.log);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A fresh, empty path for a data directory.
fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("deras-server-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The newest crash record in `dir` that has not been reported.
fn crash_record(dir: &Path) -> (PathBuf, String) {
    let entry = std::fs::read_dir(dir.join("crashes"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("crash-") && !n.ends_with(".reported.txt"))
        })
        .expect("no crash record");
    let record = std::fs::read_to_string(&entry).unwrap();
    (entry, record)
}
