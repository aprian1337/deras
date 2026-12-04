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
//! Stopping is crashing (PLAN 16.2): SIGTERM drains and exits 0; a panic
//! writes a crash record and aborts.

mod args;
mod counter;
mod crash;
mod log;
mod shard;
mod shutdown;

use std::io::Write;
use std::process::ExitCode;
use std::sync::mpsc;
use std::thread;

use args::{Action, Args};

fn main() -> ExitCode {
    let action = match Args::parse(std::env::args().skip(1)) {
        Ok(action) => action,
        Err(message) => {
            log::line(&format!("{message}\n\n{}", args::USAGE));
            return ExitCode::from(2);
        }
    };
    if let Some(text) = action.stdout_text() {
        let _ = std::io::stdout().write_all(text.as_bytes());
        return ExitCode::SUCCESS;
    }
    let Action::Run(args) = action else {
        return ExitCode::FAILURE;
    };
    if let Err(e) = std::fs::create_dir_all(&args.data_dir) {
        log::line(&format!(
            "cannot create data directory {}: {e}",
            args.data_dir.display()
        ));
        return ExitCode::FAILURE;
    }
    crash::install_hook(args.data_dir.clone());

    log::line(&format!(
        "deras-server {} starting {} shards, data directory {}",
        env!("CARGO_PKG_VERSION"),
        args.shards,
        args.data_dir.display()
    ));

    let (bound_tx, bound_rx) = mpsc::channel();
    let mut handles = Vec::with_capacity(args.shards);
    for (index, mailbox) in counter::mailboxes(args.shards).into_iter().enumerate() {
        let config = shard::Config::new(&args, index);
        let bound = bound_tx.clone();
        let spawned = thread::Builder::new()
            .name(format!("shard-{index}"))
            .spawn(move || shard::run(&config, mailbox, &bound));
        match spawned {
            Ok(handle) => handles.push(handle),
            Err(e) => {
                log::line(&format!("cannot start shard {index}: {e}"));
                return ExitCode::FAILURE;
            }
        }
    }
    drop(bound_tx);

    let mut ready = 0;
    while ready < args.shards {
        match bound_rx.recv() {
            Ok(Ok(())) => ready += 1,
            Ok(Err(message)) => {
                log::line(&message);
                return ExitCode::FAILURE;
            }
            Err(_) => break,
        }
    }
    if ready == args.shards {
        log::line("ready");
        inject_fault();
    }

    let mut clean = ready == args.shards;
    for handle in handles {
        clean &= matches!(handle.join(), Ok(Ok(())));
    }
    if clean {
        log::line("stopped");
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Lets the integration tests check the crash path of a real process.
#[expect(
    clippy::panic,
    clippy::manual_assert,
    reason = "the fault exists to exercise the panic hook"
)]
fn inject_fault() {
    if std::env::var("DERAS_FAULT").is_ok_and(|v| v == "panic-after-ready") {
        panic!("fault injected by DERAS_FAULT=panic-after-ready");
    }
}
