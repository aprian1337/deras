// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras-crash`: kill-and-recover and power-loss runs of the partition log
//! on a real file system (issue #121, PLAN 5.18 items 1 and 10).
//!
//! The simulator checks recovery against an in-memory file system; these
//! runs check the system calls themselves. Each cycle starts a writer that
//! appends with `per-batch` fsync and acknowledges every committed batch,
//! kills it with `SIGKILL` at a seeded point, recovers the log as a restart
//! would, and checks that every acknowledged batch is there and that every
//! batch read back is the one written at its offset.
//!
//! ```text
//! deras-crash run --work DIR [--cycles N] [--seed S] [--driver io_uring|polling]
//!                 [--lazyfs PATH-TO-LAZYFS] [--drop-data-sync [--expect-loss]]
//! ```
//!
//! With `--lazyfs`, the log lives on LazyFS and every kill is a power loss:
//! unsynced writes are dropped, and some cycles tear a write. With
//! `--drop-data-sync`, the writer's data syncs do nothing, and a
//! power-loss run must fail: that shows it sees a missing sync.
//! `--expect-loss` turns that around for CI: the run passes on the first
//! cycle that finds lost data, and fails if none does.
//!
//! Exit status: 0 when every cycle passed, 1 when a check failed (the seed,
//! the kill point and a replay command are printed, and the log is kept),
//! 2 when the run could not go on.

mod args;
mod lazyfs;
mod run;
mod sync;
mod workload;
mod writer;

use std::io::Write;
use std::process::ExitCode;

const USAGE: &str = "usage: deras-crash run --work DIR [--cycles N] [--seed S] \
[--driver io_uring|polling|auto] [--lazyfs PATH] [--drop-data-sync [--expect-loss]]";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (command, rest) = args
        .split_first()
        .map_or(("", &[][..]), |(c, r)| (c.as_str(), r));
    let result = match command {
        "run" => run::main(rest),
        "write" => writer::main(rest).map_err(run::Failure::Check),
        _ => Err(run::Failure::Harness(USAGE.to_owned())),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            let (code, message) = match failure {
                run::Failure::Check(m) => (1, m),
                run::Failure::Harness(m) => (2, m),
            };
            // Standard error may be gone; the exit status still tells.
            let _written = writeln!(std::io::stderr().lock(), "deras-crash: {message}");
            ExitCode::from(code)
        }
    }
}
