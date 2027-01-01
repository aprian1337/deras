// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The Deras node.
//!
//! Starts one shard per core, each a single-threaded compio runtime pinned to
//! its core (ADR 0003). Every shard serves the native protocol (ADR 0007) on
//! a port all shards share and on a port of its own, for clients that route
//! to the shard that owns a partition. Shard 0 also keeps the node's
//! streams; a request for a partition on another shard is forwarded to it
//! over the rings between shards, once (ADR 0012).
//!
//! The configuration is checked in full before anything else happens
//! (PLAN 5.15). Stopping is crashing (PLAN 16.2): SIGTERM drains and exits 0;
//! a panic writes a crash record and aborts, and the next start reports it.
//!
//! Under systemd the node reports readiness, feeds the watchdog while every
//! shard makes progress, and announces a drain (PLAN 5.16).
//!
//! The binary is a single call to [`main`]. Everything lives in this library
//! so that tests and fuzz targets can reach the configuration and the
//! command line without starting a process.

mod ahead;
mod args;
mod config;
#[doc(hidden)]
pub mod conn;
mod cpus;
mod crash;
#[doc(hidden)]
pub mod embed;
#[doc(hidden)]
pub mod engine;
#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod fuzzing;
#[doc(hidden)]
pub mod io_profile;
mod listen;
mod log;
mod memory;
mod notify;
#[cfg(target_os = "linux")]
mod open_files;
mod ring;
mod shard;
mod shutdown;
mod watchdog;

use std::ffi::OsString;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use ahead::Ahead;
use args::{Args, Command, Rejected};
use config::{Inputs, Loaded, Node, Problem};
use deras_term::{
    ColorChoice, ColorEnv, Diagnostic, Exit, Format, Painter, Report, Terminal, write_stderr,
};
use notify::Notifier;
use shard::Event;
#[doc(hidden)]
pub use shard::{Direct, Disk};
use watchdog::{Heartbeats, Watchdog};

/// Time asked of systemd for closing the partitions and exiting after the
/// drain deadline passed.
const EXIT_MARGIN: Duration = Duration::from_secs(5).saturating_add(shard::CLOSE_TIMEOUT);

/// Runs `deras-server` with the arguments and environment of this process.
pub fn main() -> ExitCode {
    // `env::args` would panic on an argument that is not UTF-8.
    main_on(std::env::args_os().skip(1), Direct)
}

/// Runs `deras-server` with `args`, on the file system `disk` makes of the
/// data directory: for the crash tests, which run the whole node over a file
/// system that leaves syncs out.
#[doc(hidden)]
pub fn main_on<D: Disk>(
    args: impl Iterator<Item = OsString>,
    disk: impl FnOnce(PathBuf) -> D,
) -> ExitCode {
    let env = ColorEnv::from_process();
    let parsed = args
        .map(|arg| {
            arg.into_string().map_err(|arg| Rejected {
                problem: Diagnostic::error(
                    format!("argument `{}` is not valid UTF-8", arg.display()),
                    "pass paths and values as UTF-8 text",
                ),
                color: ColorChoice::Auto,
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .and_then(Args::parse);
    let args = match parsed {
        Ok(args) => args,
        Err(rejected) => {
            let terminal = Terminal::detect(rejected.color, &env);
            write_stderr(&rejected.problem.render(terminal.stderr));
            return Exit::Usage.into();
        }
    };
    let terminal = Terminal::detect(args.color, &env);
    match args.command {
        Command::Help => stdout(&args::usage(terminal.stdout)),
        Command::Version => stdout(&format!("deras {}\n", env!("CARGO_PKG_VERSION"))),
        Command::Reference => stdout(&line(&config::reference())),
        Command::Validate => {
            with_config(&args, terminal, |loaded| match (args.output, args.quiet) {
                (Format::Json, _) => stdout(&config::validation_json(
                    loaded.file.as_deref(),
                    &[],
                    &loaded.warnings,
                )),
                (Format::Text, true) => Exit::Success.into(),
                (Format::Text, false) => stdout("the configuration is valid\n"),
            })
        }
        Command::Show { effective } => with_config(&args, terminal, |loaded| match args.output {
            Format::Json => stdout(&config::show_json(loaded, effective)),
            Format::Text => stdout(&line(&config::show(loaded, effective, terminal.stdout))),
        }),
        Command::Run => with_config(&args, terminal, |loaded| {
            run(&loaded.node, loaded, &disk(loaded.node.data_dir.clone()))
        }),
    }
}

/// Loads the configuration and hands it to `then`, or reports every problem
/// and exits with [`Exit::Config`] before anything touches the data
/// directory.
///
/// Warnings go to stderr, except from `config validate --output json`,
/// whose document holds them.
fn with_config(
    args: &Args,
    terminal: Terminal,
    then: impl FnOnce(&Loaded) -> ExitCode,
) -> ExitCode {
    // Read once, before any shard thread is pinned (PLAN 5.20).
    let cores = thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    let env: Vec<_> = std::env::vars_os().collect();
    let path = args
        .config
        .clone()
        .or_else(|| std::env::var_os("DERAS_CONFIG").map(Into::into));
    let json = args.output == Format::Json;
    let file = match path.as_deref().map(config::read_file).transpose() {
        Ok(file) => file,
        Err(problem) => return invalid(path.as_deref(), &[problem], &[], json, terminal.stderr),
    };
    let inputs = Inputs {
        file: file.as_ref(),
        env: &env,
        flags: &args.flags,
        cores,
        memory: memory::available(),
    };
    match config::load(&inputs) {
        Ok(loaded) => {
            if !(json && args.command == Command::Validate) {
                let warnings: Report = loaded.warnings.iter().map(Problem::warning).collect();
                write_stderr(&warnings.render(terminal.stderr));
            }
            then(&loaded)
        }
        Err(rejected) => invalid(
            path.as_deref(),
            &rejected.problems,
            &rejected.warnings,
            json,
            terminal.stderr,
        ),
    }
}

/// Reports an invalid configuration: as a `config_validation` document on
/// stdout with `--output json`, otherwise on stderr, warnings first and the
/// summary last.
fn invalid(
    file: Option<&Path>,
    problems: &[Problem],
    warnings: &[Problem],
    json: bool,
    painter: Painter,
) -> ExitCode {
    if json {
        // The exit status says it is invalid even if stdout is closed.
        let _ = stdout(&config::validation_json(file, problems, warnings));
        return Exit::Config.into();
    }
    let count = match problems.len() {
        1 => String::from("1 problem"),
        n => format!("{n} problems"),
    };
    let report = warnings
        .iter()
        .map(Problem::warning)
        .chain(problems.iter().map(Problem::error))
        .collect::<Report>()
        .summary(format!(
            "the configuration is invalid ({count}); nothing was started and the data \
             directory was not touched"
        ));
    write_stderr(&report.render(painter));
    Exit::Config.into()
}

/// `text` ending in exactly one newline.
fn line(text: &str) -> String {
    format!("{}\n", text.trim_end())
}

/// Writes command output to stdout. A closed stdout is a failure: whoever
/// asked for the output did not get it.
fn stdout(text: &str) -> ExitCode {
    match deras_term::write_stdout(text) {
        Ok(()) => Exit::Success.into(),
        Err(_) => Exit::Failure.into(),
    }
}

/// Runs the node until SIGTERM or a failed shard.
fn run(node: &Node, loaded: &Loaded, disk: &impl Disk) -> ExitCode {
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
        "deras {} starting {shards}, data directory {}",
        env!("CARGO_PKG_VERSION"),
        node.data_dir.display()
    ));
    let each = node.data().memory_bytes() >> 20;
    let caches = match loaded.config.cache.value {
        config::CacheSize::Auto => format!(" ({})", config::cache_reason(node)),
        config::CacheSize::Bytes(_) => String::new(),
    };
    log::line(&format!(
        "caches hold up to {} MiB of messages{caches}",
        node.cache_bytes >> 20
    ));
    log::line(&format!(
        "caches and buffers take up to {} MiB, {each} MiB on each shard",
        each * node.shards
    ));
    #[cfg(target_os = "linux")]
    open_files::raise();
    io_profile::report(&node.data_dir);
    let supervisor = Supervisor::from_env(node);
    start_shards(node, disk, &supervisor)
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

fn start_shards(node: &Node, disk: &impl Disk, supervisor: &Supervisor) -> ExitCode {
    let bound = match listen::bind(node.listen, node.shards) {
        Ok(bound) => bound,
        Err(message) => {
            log::line(&message);
            return ExitCode::FAILURE;
        }
    };
    log::line(&bound.describe());
    let heartbeats = Heartbeats::new(node.shards);
    let (bound_tx, bound_rx) = mpsc::channel();
    let (events_tx, events_rx) = mpsc::channel();
    // One clock for every shard: work that moves between them keeps its
    // deadlines.
    let epoch = Instant::now();
    let ahead = Arc::new(Ahead::new(Duration::ZERO, node.shards));
    let stops = shard::Stops::new(node.shards);
    let rings = ring::ports(node.shards, ring::capacity_for(node.shards));
    let wiring = bound
        .shards
        .into_iter()
        .zip(rings)
        .zip(shard::boots(node.shards));
    for (index, ((listeners, ring), boot)) in wiring.enumerate() {
        let pulse = supervisor
            .watchdog
            .map(|watchdog| heartbeats.pulse(index, watchdog.beat_every()));
        let config = shard::Config::new(
            node,
            index,
            shard::Wiring {
                listeners,
                port: bound.shared.port(),
                ports: bound.ports.clone(),
                pulse,
                epoch,
                ahead: Arc::clone(&ahead),
                ring,
                boot,
                stops: Arc::clone(&stops),
            },
        );
        let ready = bound_tx.clone();
        let events = events_tx.clone();
        let exit = ExitNotice {
            index,
            clean: false,
            events: events_tx.clone(),
        };
        let disk = disk.clone();
        let spawned = thread::Builder::new()
            .name(format!("shard-{index}"))
            .spawn(move || {
                // Bind the whole notice, so it moves into the thread and drops there.
                let mut exit = exit;
                exit.clean = shard::run(config, &disk, &ready, &events).is_ok();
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
