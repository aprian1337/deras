// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras-compare`: puts Deras and other brokers under the same load, one
//! after the other on the same machine. `cargo xtask compare` builds
//! everything and calls it.

#![forbid(unsafe_code)]

#[path = "../../crates/deras-bench/src/cpus.rs"]
#[allow(dead_code, reason = "`deras-bench` also splits them")]
mod cpus;
mod load;
mod plan;
#[path = "../../crates/deras-bench/src/record.rs"]
#[allow(dead_code, reason = "`deras-bench` also looks at each second")]
mod record;
mod report;
mod results;
mod server;
mod systems;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use cpus::Cpus;
use plan::{Id, SETUPS, Shape, WORKLOADS};
use results::{Results, Run, write_histograms};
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
    #[arg(long, value_name = "DIR", default_value = "target/compare")]
    out: PathBuf,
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
        } => report::publish(&directory, &repository),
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
    Cpus::parse(&args.load_cpus)?.confine()?;
    // The load has CPUs of its own, and this many threads fit them.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    std::fs::create_dir_all(&args.out)
        .and_then(|()| std::fs::create_dir_all(&args.data_root))
        .map_err(|e| format!("cannot use {}: {e}", args.out.display()))?;
    let data_root = args.data_root.canonicalize().map_err(|e| e.to_string())?;
    let mut results = Results::open(&args.out, &args.deras, &data_root)?;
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
            if args.workload.as_ref().is_some_and(|id| id != workload.id) {
                continue;
            }
            for setup in &SETUPS {
                let wanted = args.systems.is_empty() || args.systems.contains(&setup.id);
                if !wanted || results.has(setup.id, setup.mode, workload.id, number) {
                    continue;
                }
                let done = runtime.block_on(plan::once(setup.id, setup.mode, workload, &shape));
                match done {
                    Ok(outcome) => {
                        let run = Run::new(setup, workload, number, shape.window, &outcome);
                        eprintln!("{run}");
                        write_histograms(&args.out, &run, &outcome)?;
                        results.runs.push(run);
                        results.write(&args.out)?;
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
