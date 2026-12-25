// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node under test: a real `deras start` in a process of its own, and
//! what the system says it uses.

use std::fs;
use std::io::{BufRead as _, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use crate::cpus::Cpus;

/// How long a node may take to start.
const START: Duration = Duration::from_secs(30);
/// Ports a node needs in a row: the shared one and one for each shard.
const PORTS: u16 = 65;

/// How to start the node.
#[derive(Clone, Debug)]
pub(crate) struct Setup {
    /// The `deras` program.
    pub(crate) program: PathBuf,
    /// The node makes its data directory here.
    pub(crate) root: PathBuf,
    /// The CPUs it may use.
    pub(crate) cpus: Cpus,
    pub(crate) driver: String,
}

/// What the node has used since it started, and what it holds.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Usage {
    /// CPU time in milliseconds.
    pub(crate) cpu_ms: u64,
    /// Bytes it had the system write to disk.
    pub(crate) written_bytes: u64,
    /// Resident memory in KiB, now and at most.
    pub(crate) rss_kib: u64,
    pub(crate) peak_rss_kib: u64,
}

/// A running node. It is killed, and its data removed, when this drops.
#[derive(Debug)]
pub(crate) struct Node {
    child: Child,
    pub(crate) url: String,
    /// The lines it logged until it was ready.
    pub(crate) log: Vec<String>,
    data: tempfile::TempDir,
}

impl Node {
    pub(crate) fn start(setup: &Setup) -> Result<Self, String> {
        let data = tempfile::Builder::new()
            .prefix("deras-bench-")
            .tempdir_in(&setup.root)
            .map_err(|e| format!("cannot use {}: {e}", setup.root.display()))?;
        let address = format!("127.0.0.1:{}", free_ports()?);
        let mut command = Command::new(&setup.program);
        command
            .args(["start", "--listen", &address, "--driver", &setup.driver])
            .arg("--data-dir")
            .arg(data.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        // It inherits the CPUs of the thread that starts it.
        let child = setup.cpus.with(|| command.spawn())?;
        let child = child.map_err(|e| format!("cannot run {}: {e}", setup.program.display()))?;
        let mut node = Self {
            child,
            url: format!("deras://{address}"),
            log: Vec::new(),
            data,
        };
        node.wait_until_ready()?;
        Ok(node)
    }

    fn wait_until_ready(&mut self) -> Result<(), String> {
        let stderr = self.child.stderr.take();
        let stderr = stderr.ok_or("the node has no log")?;
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            // Reads on for as long as the node lives, so that it never waits
            // for somebody to take its log.
            let mut ready = false;
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if ready {
                    // Such as a full disk, which explains the result.
                    eprintln!("the node says: {line}");
                    continue;
                }
                ready = line.ends_with("ready");
                let _ = sender.send(line);
            }
        });
        loop {
            match lines.recv_timeout(START) {
                Ok(line) => {
                    let ready = line.ends_with("ready");
                    self.log.push(line);
                    if ready {
                        return Ok(());
                    }
                }
                Err(_) => {
                    return Err(format!("the node did not start:\n{}", self.log.join("\n")));
                }
            }
        }
    }

    pub(crate) fn data_dir(&self) -> &Path {
        self.data.path()
    }

    /// A closure that reads what the node uses, for another thread.
    pub(crate) fn usage(&self) -> impl Fn() -> Usage + Send + use<> {
        let proc = PathBuf::from(format!("/proc/{}", self.child.id()));
        move || Usage::read(&proc)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The first of [`PORTS`] ports nobody listens on.
fn free_ports() -> Result<u16, String> {
    for _ in 0..100 {
        let first = fastrand::u16(20_000..32_000);
        if (first..first + PORTS).all(|port| TcpListener::bind(("127.0.0.1", port)).is_ok()) {
            return Ok(first);
        }
    }
    Err("cannot find free ports for the node".into())
}

impl Usage {
    /// Reads the files of a process below `/proc`. What the system does not
    /// say, or not to this user, is 0.
    fn read(proc: &Path) -> Self {
        let read = |file: &str| fs::read_to_string(proc.join(file)).unwrap_or_default();
        let status = read("status");
        Self {
            cpu_ms: cpu_ms(&read("stat"), ticks_per_second()),
            written_bytes: field(&read("io"), "write_bytes"),
            rss_kib: field(&status, "VmRSS"),
            peak_rss_kib: field(&status, "VmHWM"),
        }
    }
}

/// The number after `name:` in a file with a field on each line.
fn field(text: &str, name: &str) -> u64 {
    let value = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'));
    let number = value.and_then(|value| value.split_whitespace().next()?.parse().ok());
    number.unwrap_or_default()
}

/// The user and system time in `/proc/PID/stat`.
fn cpu_ms(stat: &str, ticks: u64) -> u64 {
    // The program's name, in brackets, may hold anything.
    let fields = stat.rsplit_once(')').map_or("", |(_, fields)| fields);
    let time = fields.split_whitespace().skip(11).take(2);
    let spent: u64 = time.filter_map(|t| t.parse::<u64>().ok()).sum();
    spent * 1000 / ticks.max(1)
}

#[cfg(target_os = "linux")]
fn ticks_per_second() -> u64 {
    rustix::param::clock_ticks_per_second()
}

#[cfg(not(target_os = "linux"))]
fn ticks_per_second() -> u64 {
    100
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_is_read_as_linux_writes_it() {
        let stat = "42 (a (b) c) S 1 42 42 0 -1 4194304 99 0 0 0 250 50 0 0 20 0 9 0 1 2 3";
        assert_eq!(cpu_ms(stat, 100), 3000);
        assert_eq!(cpu_ms("", 100), 0);
        let io = "rchar: 5\nread_bytes: 6\nwrite_bytes: 4096\ncancelled_write_bytes: 1\n";
        assert_eq!(field(io, "write_bytes"), 4096);
        assert_eq!(field("VmHWM:\t  3404 kB\n", "VmHWM"), 3404);
        assert_eq!(field("VmHWMx: 1", "VmHWM"), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn this_process_uses_something() {
        let usage = Usage::read(Path::new("/proc/self"));
        assert!(usage.rss_kib > 0 && usage.peak_rss_kib >= usage.rss_kib);
    }
}
