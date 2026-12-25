// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node a run starts, kills and starts again.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};

use crate::args::driver_name;
use crate::plan::{CYCLE_TIMEOUT, Failure, Options};
use crate::power::Power;

/// Shards of the node: more than one, so that requests are forwarded
/// between them.
const SHARDS: usize = 2;
/// Lines of the node's log shown when it stops by itself.
const LAST_LINES: usize = 3;

/// How to start the node: the same way every time.
pub(crate) struct Nodes {
    program: PathBuf,
    args: Vec<String>,
    pub(crate) address: SocketAddr,
    log: PathBuf,
}

impl Nodes {
    pub(crate) fn new(options: &Options, power: Option<&Power>) -> Result<Self, String> {
        let address = free_address()?;
        let data = power.map_or_else(|| options.work.join("data"), |p| p.data().to_owned());
        let data = data.display().to_string();
        let mut args = Vec::new();
        let program = if let Some(server) = &options.server {
            server.clone()
        } else {
            args.extend(["serve".to_owned(), "--data".to_owned(), data.clone()]);
            for (on, flag) in [
                (options.drop_data_sync, "--drop-data-sync"),
                (options.drop_dir_sync, "--drop-dir-sync"),
                (power.is_some(), "--buffered-reads"),
            ] {
                if on {
                    args.push(flag.to_owned());
                }
            }
            if let Some(power) = power {
                args.extend([
                    "--journal".to_owned(),
                    power.journal().display().to_string(),
                ]);
            }
            args.push("--".to_owned());
            std::env::current_exe().map_err(|e| format!("this program cannot find itself: {e}"))?
        };
        for (name, value) in [
            ("--data-dir", data),
            ("--listen", address.to_string()),
            ("--shards", SHARDS.to_string()),
            ("--driver", driver_name(options.driver).to_owned()),
        ] {
            args.extend([name.to_owned(), value]);
        }
        Ok(Self {
            program,
            args,
            address,
            log: options.work.join("server.log"),
        })
    }

    pub(crate) fn start(&self) -> Result<Node, Failure> {
        let mut log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .map_err(|e| format!("{} cannot be opened: {e}", self.log.display()))?;
        writeln!(log, "--- start").map_err(|e| format!("the server log is gone: {e}"))?;
        let mut child = Command::new(&self.program)
            .args(&self.args)
            // The run's file system is small, and full disks are not what
            // it is about.
            .env("DERAS_STORAGE_DISK_RESERVE_PERCENT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("{} does not start: {e}", self.program.display()))?;
        let Some(err) = child.stderr.take() else {
            return Err(Failure::Harness("the node has no output".to_owned()));
        };
        let (tx, ready) = mpsc::channel();
        let reader = thread::spawn(move || copy_log(err, log, &tx));
        Ok(Node {
            child,
            ready,
            reader: Some(reader),
        })
    }
}

/// An address whose port, and those after it for the shards, nobody uses.
fn free_address() -> Result<SocketAddr, String> {
    let bind = |port| TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port));
    for _ in 0..100 {
        let shared = bind(0).map_err(|e| format!("no port: {e}"))?;
        let address = shared.local_addr().map_err(|e| format!("no port: {e}"))?;
        let mut shards = (1..).map(|i| address.port().checked_add(i));
        if shards
            .by_ref()
            .take(SHARDS)
            .all(|p| p.is_some_and(|p| bind(p).is_ok()))
        {
            return Ok(address);
        }
    }
    Err("no run of free ports was found".to_owned())
}

/// Copies the node's log to `log`, says when it is ready, and returns its
/// last lines.
fn copy_log(err: impl Read, mut log: File, ready: &mpsc::Sender<()>) -> Vec<String> {
    let mut last = Vec::new();
    for line in BufReader::new(err).lines().map_while(Result::ok) {
        // A full disk must not stop the node on a closed pipe.
        let _written = writeln!(log, "{line}");
        if line.ends_with("] ready") {
            // Nobody waits any more if this cycle kills it while it starts.
            let _sent = ready.send(());
        }
        if last.len() == LAST_LINES {
            last.remove(0);
        }
        last.push(line);
    }
    last
}

/// A running node.
pub(crate) struct Node {
    child: Child,
    ready: Receiver<()>,
    reader: Option<JoinHandle<Vec<String>>>,
}

impl Node {
    /// Waits until the node serves.
    pub(crate) fn wait_ready(&mut self) -> Result<(), Failure> {
        match self.ready.recv_timeout(CYCLE_TIMEOUT) {
            Ok(()) => Ok(()),
            Err(RecvTimeoutError::Timeout) => {
                self.kill()?;
                Err(Failure::Check(format!(
                    "the node does not come back in {CYCLE_TIMEOUT:?}: {}",
                    self.last_words()
                )))
            }
            Err(RecvTimeoutError::Disconnected) => {
                let status = self.kill()?;
                Err(Failure::Check(format!(
                    "the node does not start ({status}): {}",
                    self.last_words()
                )))
            }
        }
    }

    /// Whether it said that it serves.
    pub(crate) fn is_ready(&self) -> bool {
        self.ready.try_recv().is_ok()
    }

    /// The exit status, if it stopped by itself.
    pub(crate) fn exited(&mut self) -> Result<Option<ExitStatus>, String> {
        self.child
            .try_wait()
            .map_err(|e| format!("the node cannot be waited on: {e}"))
    }

    /// Kills it with `SIGKILL`, unless it already stopped.
    pub(crate) fn kill(&mut self) -> Result<ExitStatus, String> {
        // It may have stopped already; the wait below says how.
        let _killed = self.child.kill();
        self.child
            .wait()
            .map_err(|e| format!("the node cannot be waited on: {e}"))
    }

    /// Asks it to stop with `SIGTERM`, and waits until it has.
    pub(crate) fn stop(&mut self) -> Result<(), Failure> {
        let pid = i32::try_from(self.child.id()).ok().and_then(Pid::from_raw);
        let pid = pid.ok_or_else(|| "the node has no process ID".to_owned())?;
        kill_process(pid, Signal::TERM).map_err(|e| format!("the node takes no signal: {e}"))?;
        let started = Instant::now();
        while started.elapsed() < CYCLE_TIMEOUT {
            match self.exited()? {
                Some(status) if status.success() => return Ok(()),
                Some(status) => {
                    return Err(Failure::Check(format!(
                        "the node did not stop cleanly ({status}): {}",
                        self.last_words()
                    )));
                }
                None => thread::sleep(Duration::from_millis(5)),
            }
        }
        self.kill()?;
        Err(Failure::Check(format!(
            "the node did not stop in {CYCLE_TIMEOUT:?}: {}",
            self.last_words()
        )))
    }

    /// The end of its log on one line, once it stopped.
    pub(crate) fn last_words(&mut self) -> String {
        let lines = self.reader.take().and_then(|r| r.join().ok());
        lines.unwrap_or_default().join(" | ")
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // The run is over; there is nothing left to say about it.
        let _killed = self.kill();
    }
}
