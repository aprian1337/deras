// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The Deras node.
//!
//! Starts one shard per core, each a single-threaded compio runtime pinned to
//! its core (ADR 0003). Until partitions arrive in M1, every shard hosts the
//! toy counter from `deras-core` behind a line protocol, gossiping between
//! shards, so the runtime, the driver, and the process lifecycle can be
//! exercised end to end.
//!
//! The configuration is checked in full before anything else happens
//! (PLAN 5.15). Stopping is crashing (PLAN 16.2): SIGTERM drains and exits 0;
//! a panic writes a crash record and aborts, and the next start reports it.
//!
//! Under systemd the node reports readiness, feeds the watchdog while every
//! shard makes progress, and announces a drain (PLAN 5.16).

mod args;
mod config;
mod counter;
mod crash;
mod log;
mod notify;
mod shard;
mod shutdown;
mod watchdog;

use std::io::Write as _;
use std::num::NonZeroUsize;
use std::process::ExitCode;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use args::{Args, Command};
use config::{Inputs, Loaded, Node};
use notify::Notifier;
use shard::Event;
use watchdog::{Heartbeats, Watchdog};

/// Exit status for an invalid configuration (`EX_CONFIG` in sysexits.h), so
/// a supervisor can tell it from a crash and stop restarting.
const EXIT_CONFIG: u8 = 78;
/// Exit status for a command line that cannot be parsed.
const EXIT_USAGE: u8 = 2;
/// Time asked of systemd for exiting after the drain deadline passed.
const EXIT_MARGIN: Duration = Duration::from_secs(5);

fn main() -> ExitCode {
    // `env::args` would panic on an argument that is not UTF-8.
    let parsed = std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|arg| format!("argument `{}` is not valid UTF-8", arg.display()))
        })
        .collect::<Result<Vec<_>, _>>()
        .and_then(Args::parse);
    let args = match parsed {
        Ok(args) => args,
        Err(message) => {
            stderr(&format!("{message}\n\n{}", args::usage()));
            return ExitCode::from(EXIT_USAGE);
        }
    };
    match args.command {
        Command::Help => stdout(&args::usage()),
        Command::Version => stdout(&format!("deras-server {}", env!("CARGO_PKG_VERSION"))),
        Command::Reference => stdout(config::reference().trim_end()),
        Command::Validate => with_config(&args, |_| stdout("the configuration is valid")),
        Command::Show { effective } => with_config(&args, |loaded| {
            stdout(config::show(loaded, effective).trim_end())
        }),
        Command::Run => with_config(&args, |loaded| run(&loaded.node, loaded)),
    }
}

/// Loads the configuration and hands it to `then`, or reports every problem
/// and exits with [`EXIT_CONFIG`] before anything touches the data directory.
fn with_config(args: &Args, then: impl FnOnce(&Loaded) -> ExitCode) -> ExitCode {
    // Read once, before any shard thread is pinned (PLAN 5.20).
    let cores = thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    let env: Vec<_> = std::env::vars_os().collect();
    let path = args
        .config
        .clone()
        .or_else(|| std::env::var_os("DERAS_CONFIG").map(Into::into));
    let file = match path.as_deref().map(config::read_file).transpose() {
        Ok(file) => file,
        Err(problem) => return invalid(&[problem], &[]),
    };
    let inputs = Inputs {
        file: file.as_ref(),
        env: &env,
        flags: &args.flags,
        cores,
    };
    match config::load(&inputs) {
        Ok(loaded) => {
            for warning in &loaded.warnings {
                stderr(&format!("warning: {warning}"));
            }
            then(&loaded)
        }
        Err(rejected) => invalid(&rejected.problems, &rejected.warnings),
    }
}

fn invalid(problems: &[config::Problem], warnings: &[String]) -> ExitCode {
    for warning in warnings {
        stderr(&format!("warning: {warning}"));
    }
    for problem in problems {
        stderr(&format!("error: {problem}"));
    }
    stderr(&format!(
        "the configuration is invalid ({} {}); nothing was started and the data directory \
         was not touched",
        problems.len(),
        if problems.len() == 1 {
            "problem"
        } else {
            "problems"
        }
    ));
    ExitCode::from(EXIT_CONFIG)
}

/// Writes one line to stdout. A closed stdout is a failure: whoever asked
/// for the output did not get it.
fn stdout(text: &str) -> ExitCode {
    let mut out = std::io::stdout().lock();
    match writeln!(out, "{text}").and_then(|()| out.flush()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

/// Writes one line to stderr without a thread prefix, for command output.
fn stderr(text: &str) {
    let _ = writeln!(std::io::stderr().lock(), "{text}");
}

/// Runs the node until SIGTERM or a failed shard.
fn run(node: &Node, loaded: &Loaded) -> ExitCode {
    let crashes = node.data_dir.join(crash::DIR);
    if let Err(e) = std::fs::create_dir_all(&crashes) {
        log::line(&format!(
            "cannot create data directory {}: {e}",
            node.data_dir.display()
        ));
        return ExitCode::FAILURE;
    }
    crash::install_hook(crashes.clone());
    for line in crash::report_previous(&crashes) {
        log::line(&line);
    }

    let shards = match loaded.config.shards.value {
        config::Shards::Auto => format!(
            "{} shards ({})",
            node.shards,
            config::shards_reason(&loaded.config, node.cores)
        ),
        config::Shards::Count(_) => format!("{} shards", node.shards),
    };
    log::line(&format!(
        "deras-server {} starting {shards}, data directory {}",
        env!("CARGO_PKG_VERSION"),
        node.data_dir.display()
    ));
    let supervisor = Supervisor::from_env(node);
    start_shards(node, &supervisor)
}

/// The service manager this node reports to, if any.
#[derive(Debug)]
struct Supervisor {
    notifier: Option<Notifier>,
    /// Only set together with `notifier`: pings need somewhere to go.
    watchdog: Option<Watchdog>,
    drain_timeout: Duration,
}

impl Supervisor {
    /// Reads `NOTIFY_SOCKET` and the watchdog variables. A value that cannot
    /// be used is logged and ignored: the node runs the same without systemd.
    fn from_env(node: &Node) -> Self {
        let notifier = Notifier::from_env(std::env::var_os(notify::SOCKET_VAR).as_deref())
            .unwrap_or_else(|message| {
                log::line(&format!("not notifying systemd: {message}"));
                None
            });
        let watchdog = Watchdog::from_env(
            std::env::var_os(watchdog::USEC_VAR).as_deref(),
            std::env::var_os(watchdog::PID_VAR).as_deref(),
            std::process::id(),
        )
        .unwrap_or_else(|message| {
            log::line(&format!("not feeding the systemd watchdog: {message}"));
            None
        })
        .filter(|_| notifier.is_some());
        if let Some(watchdog) = watchdog {
            log::line(&format!(
                "systemd watchdog every {} ms, fed while every shard makes progress",
                watchdog.interval().as_millis()
            ));
        }
        Self {
            notifier,
            watchdog,
            drain_timeout: node.drain_timeout,
        }
    }

    /// Sends `message` if systemd listens, logging a failure: the node runs
    /// on either way, and systemd acts on what it did not hear.
    fn notify(&self, message: &str) {
        if let Some(notifier) = &self.notifier
            && let Err(e) = notifier.send(message)
        {
            let first = message.lines().next().unwrap_or(message);
            log::line(&format!("cannot send {first} to systemd: {e}"));
        }
    }

    fn stopping(&self) {
        let extend = self.drain_timeout.saturating_add(EXIT_MARGIN);
        self.notify(&format!(
            "STOPPING=1\nSTATUS=draining connections\nEXTEND_TIMEOUT_USEC={}",
            extend.as_micros()
        ));
    }
}

fn start_shards(node: &Node, supervisor: &Supervisor) -> ExitCode {
    let heartbeats = Heartbeats::new(node.shards);
    let (bound_tx, bound_rx) = mpsc::channel();
    let (events_tx, events_rx) = mpsc::channel();
    for (index, mailbox) in counter::mailboxes(node.shards).into_iter().enumerate() {
        let pulse = supervisor
            .watchdog
            .map(|watchdog| heartbeats.pulse(index, watchdog.beat_every()));
        let config = shard::Config::new(node, index, pulse);
        let bound = bound_tx.clone();
        let events = events_tx.clone();
        let exit = ExitNotice {
            index,
            clean: false,
            events: events_tx.clone(),
        };
        let spawned = thread::Builder::new()
            .name(format!("shard-{index}"))
            .spawn(move || {
                // Bind the whole notice, so it moves into the thread and drops there.
                let mut exit = exit;
                exit.clean = shard::run(&config, mailbox, &bound, &events).is_ok();
            });
        if let Err(e) = spawned {
            log::line(&format!("cannot start shard {index}: {e}"));
            return ExitCode::FAILURE;
        }
    }
    drop(bound_tx);
    drop(events_tx);

    let mut ready = 0;
    while ready < node.shards {
        match bound_rx.recv() {
            Ok(Ok(())) => ready += 1,
            Ok(Err(message)) => {
                log::line(&message);
                return ExitCode::FAILURE;
            }
            Err(_) => break,
        }
    }
    if ready == node.shards {
        // Before the log line, so whoever waits for "ready" finds systemd told.
        supervisor.notify(&format!(
            "READY=1\nSTATUS=serving on {} shards",
            node.shards
        ));
        log::line("ready");
        inject_fault();
    }
    supervise(&events_rx, supervisor, &heartbeats, node.shards)
}

/// Waits for the shards to stop, feeding the watchdog meanwhile.
///
/// Shards stop together on SIGTERM. One that stops on its own has failed,
/// and the node stops with it rather than run with a shard missing
/// (crash-only, PLAN 16.2). Returning from main ends the other shards.
/// A shard that never became ready has also reported itself as failed.
fn supervise(
    events: &mpsc::Receiver<Event>,
    supervisor: &Supervisor,
    heartbeats: &Heartbeats,
    shards: usize,
) -> ExitCode {
    let mut next_check = supervisor
        .watchdog
        .map(|watchdog| watchdog.next_check(Instant::now()));
    // `None` once a shard has stopped cleanly while draining: it no longer
    // beats, and the shards still draining keep the watchdog fed.
    let mut seen = vec![Some(0); shards];
    let mut stalled = false;
    let mut stopping = false;
    loop {
        let event = match next_check {
            Some(at) => events.recv_timeout(at.saturating_duration_since(Instant::now())),
            None => events
                .recv()
                .map_err(|mpsc::RecvError| mpsc::RecvTimeoutError::Disconnected),
        };
        match event {
            Ok(Event::Stopping) => {
                if !stopping {
                    stopping = true;
                    supervisor.stopping();
                }
            }
            Ok(Event::Exited { index, clean }) => {
                if !clean {
                    log::line(&format!("shard {index} failed, stopping the node"));
                    return ExitCode::FAILURE;
                }
                if let Some(seen) = seen.get_mut(index) {
                    *seen = None;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // A deadline, moved only here, so a busy channel cannot
                // postpone a check.
                if let (Some(at), Some(watchdog)) = (next_check.as_mut(), supervisor.watchdog) {
                    *at = watchdog.next_check(Instant::now());
                }
                match heartbeats.stalled(&mut seen) {
                    None => {
                        if stalled {
                            stalled = false;
                            log::line("every shard is making progress again");
                        }
                        supervisor.notify("WATCHDOG=1");
                    }
                    Some(index) => {
                        if !stalled {
                            stalled = true;
                            log::line(&format!(
                                "shard {index} made no progress since the last check; \
                                 withholding the systemd watchdog ping"
                            ));
                        }
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    log::line("stopped");
    ExitCode::SUCCESS
}

/// Tells the main thread that a shard thread ended, and whether cleanly. It
/// is sent on drop, so a shard that panics is reported as failed.
struct ExitNotice {
    index: usize,
    clean: bool,
    events: mpsc::Sender<Event>,
}

impl Drop for ExitNotice {
    fn drop(&mut self) {
        let _ = self.events.send(Event::Exited {
            index: self.index,
            clean: self.clean,
        });
    }
}

/// Whether `DERAS_FAULT` asks for `name`. The integration tests set it to
/// check the failure paths of a real process.
pub(crate) fn fault_requested(name: &str) -> bool {
    std::env::var("DERAS_FAULT").is_ok_and(|v| v == name)
}

/// Lets the integration tests check the crash path of a real process.
#[expect(
    clippy::panic,
    clippy::manual_assert,
    reason = "the fault exists to exercise the panic hook"
)]
fn inject_fault() {
    if fault_requested("panic-after-ready") {
        panic!("fault injected by DERAS_FAULT=panic-after-ready");
    }
}
