// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras-compare`: puts Deras and other brokers under the same load, one
//! after the other on the same machine. `cargo xtask compare` builds
//! everything and calls it.

#![forbid(unsafe_code)]

mod chart;
#[path = "../../crates/deras-bench/src/cpus.rs"]
#[allow(dead_code, reason = "`deras-bench` also splits them")]
mod cpus;
mod figures;
mod load;
mod plan;
mod queues;
#[path = "../../crates/deras-bench/src/record.rs"]
#[allow(dead_code, reason = "`deras-bench` also looks at each second")]
mod record;
mod report;
mod rest;
mod results;
mod series;
mod server;
mod systems;
mod trials;
#[path = "../../crates/deras-bench/src/work.rs"]
mod work;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use cpus::Cpus;
use plan::{Done, Id, Shape, WORKLOADS};
use rest::Disk;
use results::{Results, Which};
use server::Place;

#[derive(Debug, Parser)]
#[command(
    name = "deras-compare",
    about = "Measures Deras and other brokers under the same load"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run what is not in the results yet. Needs Docker, and 40 GB of disk
    Run(RunArgs),
    /// Print the results in a directory
    Show { directory: PathBuf },
    /// Show the results in a directory in the documentation and the README
    Publish {
        directory: PathBuf,
        /// The repository to write them into
        #[arg(long, value_name = "DIR", default_value = ".")]
        repository: PathBuf,
    },
}

#[derive(Debug, Args)]
struct RunArgs {
    /// Systems to run, such as deras or kafka (default: all)
    #[arg(value_name = "SYSTEM", value_parser = system)]
    systems: Vec<Id>,
    /// The `deras` program to measure
    #[arg(long, value_name = "PATH")]
    deras: PathBuf,
    /// Where servers keep their data: the disk to measure
    #[arg(long, value_name = "DIR", default_value = ".")]
    data_root: PathBuf,
    /// CPUs of the servers
    #[arg(long, value_name = "LIST", default_value = "0,1")]
    server_cpus: String,
    /// CPUs of the load
    #[arg(long, value_name = "LIST", default_value = "2,3")]
    load_cpus: String,
    /// Memory of a server, page cache included
    #[arg(long, value_name = "SIZE", default_value = "8g")]
    memory: String,
    /// Compare them as work queues, not as streams
    #[arg(long)]
    queues: bool,
    /// Only what takes more than a steady load: rising rates, a backlog, and
    /// a server that is killed. Without it, only the others
    #[arg(long)]
    trials: bool,
    /// Only this workload
    #[arg(long, value_name = "NAME")]
    workload: Option<String>,
    /// Seconds of load before measuring
    #[arg(long, value_name = "SECONDS", default_value_t = 10)]
    warm_up: u64,
    /// Seconds measured
    #[arg(long, value_name = "SECONDS", default_value_t = 15)]
    window: u64,
    /// Runs of each
    #[arg(long, value_name = "N", default_value_t = 3)]
    runs: usize,
    /// What a reader has to know, such as what machine it was
    #[arg(long, value_name = "TEXT")]
    note: Option<String>,
    /// Where the results go
    /// (default: target/compare, or target/compare-queues)
    #[arg(long, value_name = "DIR")]
    out: Option<PathBuf>,
}

fn system(name: &str) -> Result<Id, String> {
    serde_json::from_value(name.into()).map_err(|e| e.to_string())
}

fn main() -> ExitCode {
    let done = match Cli::parse().command {
        Command::Run(args) => run(args),
        Command::Show { directory } => Results::read(&directory).map(|results| {
            for run in &results.runs {
                println!("{run}");
            }
        }),
        Command::Publish {
            directory,
            repository,
        } => match Results::read(&directory) {
            Ok(results) if queues::is(&results) => {
                queues::publish(&results, &directory, &repository)
            }
            _ => report::publish(&directory, &repository),
        },
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(problem) => {
            eprintln!("{problem}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: RunArgs) -> Result<(), String> {
    let name = if args.queues {
        "target/compare-queues"
    } else {
        "target/compare"
    };
    let out = args.out.unwrap_or_else(|| name.into());
    Cpus::parse(&args.load_cpus)?.confine()?;
    // The load has CPUs of its own, and this many threads fit them.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    std::fs::create_dir_all(&out)
        .and_then(|()| std::fs::create_dir_all(&args.data_root))
        .map_err(|e| format!("cannot use {}: {e}", out.display()))?;
    let data_root = args.data_root.canonicalize().map_err(|e| e.to_string())?;
    let mut disk = Disk::under(&data_root);
    let mut results = Results::open(&out, &args.deras, &data_root)?;
    results.server_cpus.clone_from(&args.server_cpus);
    results.load_cpus.clone_from(&args.load_cpus);
    results.memory.clone_from(&args.memory);
    results.warm_up_s = args.warm_up;
    results.window_s = args.window;
    if args.note.is_some() {
        results.note.clone_from(&args.note);
    }
    let shape = Shape {
        place: Place {
            root: data_root,
            cpus: args.server_cpus,
            memory: args.memory,
        },
        deras: args.deras,
        warm_up: Duration::from_secs(args.warm_up),
        window: Duration::from_secs(args.window),
    };
    let mut failed = 0;
    // Everything once, then again: whatever else the machine does then hits
    // all of them alike.
    for number in 1..=args.runs {
        for workload in WORKLOADS {
            if workload.queue != args.queues || workload.is_trial() != args.trials {
                continue;
            }
            if args.workload.as_ref().is_some_and(|id| id != workload.id) {
                continue;
            }
            // Another one goes first in each round.
            let mut setups: Vec<_> = workload.setups().iter().collect();
            let first = (number - 1) % setups.len();
            setups.rotate_left(first);
            for setup in setups {
                let wanted = args.systems.is_empty() || args.systems.contains(&setup.id);
                if !wanted
                    || !workload.suits(setup.mode)
                    || results.has(setup.id, setup.mode, workload.id, number)
                {
                    continue;
                }
                disk.rest()?;
                let done = runtime.block_on(plan::once(setup.id, setup.mode, workload, &shape));
                match done {
                    Ok(done) => {
                        let which = Which::new(setup, workload, number);
                        match done {
                            Done::Steady(outcome) => results.add_steady(&out, &which, &outcome)?,
                            Done::CaughtUp(done) => results.add_caught_up(&out, which, &done)?,
                            Done::Restarted(done) => results.add_restarted(&out, which, &done)?,
                        }
                        results.write(&out)?;
                    }
                    Err(problem) => {
                        failed += 1;
                        eprintln!(
                            "{} {:?} {}: {problem}",
                            setup.id.name(),
                            setup.mode,
                            workload.id
                        );
                    }
                }
            }
        }
    }
    if failed > 0 {
        return Err(format!("{failed} runs failed; run it again for those"));
    }
    Ok(())
}
