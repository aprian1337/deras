// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras-crash`: kill-and-recover and power-loss runs on a real file system
//! (issues #121 and #184, PLAN 5.18 items 1 and 10).
//!
//! The simulator checks recovery against an in-memory file system; these
//! runs check the system calls themselves. There are two kinds. `run` starts
//! a writer that appends to one partition log and acknowledges every
//! committed batch. `server` starts a whole node, with clients of the Rust
//! SDK that publish through every crash. Each cycle kills the process with
//! `SIGKILL` at a seeded point, recovers as a restart would, and checks that
//! everything acknowledged is there and that nothing else is.
//!
//! ```text
//! deras-crash run    --work DIR [--cycles N] [--seed S] [--driver io_uring|polling]
//!                    [--lazyfs PATH-TO-LAZYFS]
//!                    [--drop-data-sync | --drop-dir-sync] [--expect-loss]
//! deras-crash server the same, and [--server PATH-TO-DERAS-SERVER]
//! ```
//!
//! `server` crashes the binary it is given, or without one, a node this
//! program runs itself, which every setting below needs.
//!
//! With `--lazyfs`, the data lives on LazyFS and every kill is a power loss:
//! unsynced writes are dropped, some cycles tear a write, and changes to
//! directories that no sync covered are taken back. With `--drop-data-sync`
//! or `--drop-dir-sync`, those syncs do nothing, and a power-loss run must
//! fail: that shows it sees a missing sync. `--expect-loss` turns that around
//! for CI: the run passes on the first cycle that finds lost data, and fails
//! if none does.
//!
//! Exit status: 0 when every cycle passed, 1 when a check failed (the seed,
//! the kill point and a replay command are printed, and the data is kept),
//! 2 when the run could not go on.

mod args;
mod dirs;
mod lazyfs;
mod plan;
mod power;
mod run;
mod server;
mod sync;
mod workload;
mod writer;

use std::io::Write;
use std::process::ExitCode;

const USAGE: &str = "usage: deras-crash run|server --work DIR [--cycles N] [--seed S] \
[--driver io_uring|polling|auto] [--lazyfs PATH] [--drop-data-sync|--drop-dir-sync] \
[--expect-loss]; server also takes [--server PATH]";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (command, rest) = args
        .split_first()
        .map_or(("", &[][..]), |(c, r)| (c.as_str(), r));
    let result = match command {
        "run" => run::main(rest),
        "server" => server::main(rest),
        // The processes the two of them start and kill.
        "serve" => match server::serve::main(rest) {
            Ok(code) => return code,
            Err(message) => Err(plan::Failure::Harness(message)),
        },
        "write" => writer::main(rest).map_err(plan::Failure::Check),
        _ => Err(plan::Failure::Harness(USAGE.to_owned())),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            let (code, message) = match failure {
                plan::Failure::Check(m) => (1, m),
                plan::Failure::Harness(m) => (2, m),
            };
            // Standard error may be gone; the exit status still tells.
            let _written = writeln!(std::io::stderr().lock(), "deras-crash: {message}");
            ExitCode::from(code)
        }
    }
}
