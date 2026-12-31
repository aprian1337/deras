// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras-bench`: puts a node under a fixed load and measures what comes of
//! it (PLAN 9). `cargo xtask bench` builds everything and calls it.

#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "it reports to the terminal"
)]

mod cpus;
mod later;
mod load;
mod machine;
mod node;
mod queue;
mod record;
mod report;
mod results;
mod run;
mod work;
mod workload;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use cpus::Cpus;
use node::Setup;
use run::Plan;
use workload::{Shape, Workload};

#[derive(Debug, Parser)]
#[command(
    name = "deras-bench",
    version,
    about = "Measures a Deras node under load"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run workloads against a node that it starts, and keep the results
    Run(Box<RunArgs>),
    /// Print the results in a directory
    Show {
        /// The directory `run` wrote
        directory: PathBuf,
    },
    /// Show the results in a directory in the documentation and the README
    Publish {
        /// The directory `run` wrote
        directory: PathBuf,
        /// The repository to write them into
        #[arg(long, value_name = "DIR", default_value = ".")]
        repository: PathBuf,
    },
}

#[derive(Debug, Args)]
struct RunArgs {
    /// W1 (maximum throughput), W2 (latency at fixed rates), W3 (100-byte
    /// records), W6 (a work queue), W7 (messages scheduled over an hour)
    #[arg(value_name = "WORKLOAD", default_values = ["W1", "W2", "W3"], value_parser = workload)]
    workloads: Vec<Workload>,
    /// The `deras` program to measure
    #[arg(long, value_name = "PATH")]
    deras: PathBuf,
    /// Where the node keeps its data: the disk to measure
    #[arg(long, value_name = "DIR", default_value = ".")]
    data_root: PathBuf,
    /// How long and how often: reference, laptop, or smoke
    #[arg(long, value_name = "NAME", default_value = "laptop", value_parser = shape)]
    profile: Shape,
    /// Seconds of load before measuring, instead of the profile's
    #[arg(long, value_name = "SECONDS")]
    warm_up: Option<u64>,
    /// Seconds measured, instead of the profile's
    #[arg(long, value_name = "SECONDS")]
    window: Option<u64>,
    /// Runs of each rate, instead of the profile's
    #[arg(long, value_name = "N")]
    runs: Option<usize>,
    /// Run at these rates in MB/s instead of the workload's own
    #[arg(long = "rate", value_name = "MB/S", value_delimiter = ',')]
    rates: Vec<u64>,
    /// The I/O drivers of the node to measure
    #[arg(
        long = "driver",
        value_name = "NAME",
        value_delimiter = ',',
        default_value = "auto"
    )]
    drivers: Vec<String>,
    /// CPUs of the node, such as 0-3 (default: half of them)
    #[arg(long, value_name = "LIST", value_parser = Cpus::parse, requires = "load_cpus")]
    node_cpus: Option<Cpus>,
    /// CPUs of the load (default: the other half)
    #[arg(long, value_name = "LIST", value_parser = Cpus::parse, requires = "node_cpus")]
    load_cpus: Option<Cpus>,
    /// Bytes each partition keeps, so that the node deletes segments as it
    /// runs (default: everything)
    #[arg(long, value_name = "BYTES")]
    retention_bytes: Option<u64>,
    /// Do not measure the disk first; the results cannot be judged without
    #[arg(long)]
    skip_disk: bool,
    /// Fail if the node took more memory than it says its caches and buffers
    /// take, plus a tenth
    #[arg(long)]
    check_memory: bool,
    /// Add to the results that are in the directory already
    #[arg(long)]
    add: bool,
    /// What a reader of the results has to know, such as what machine it was
    #[arg(long, value_name = "TEXT")]
    note: Option<String>,
    /// Where the results go
    #[arg(long, value_name = "DIR", default_value = "target/bench")]
    out: PathBuf,
}

fn workload(id: &str) -> Result<Workload, String> {
    Workload::find(id).ok_or_else(|| "use W1, W2, W3, W6, or W7".to_owned())
}

fn shape(name: &str) -> Result<Shape, String> {
    Shape::find(name).ok_or_else(|| "use reference, laptop, or smoke".to_owned())
}

impl RunArgs {
    fn plan(self) -> Plan {
        let mut shape = self.profile;
        if let Some(seconds) = self.warm_up {
            shape.warm_up = Duration::from_secs(seconds);
        }
        if let Some(seconds) = self.window {
            shape.window = Duration::from_secs(seconds.max(1));
            shape.later = shape.window;
        }
        shape.runs = self.runs.unwrap_or(shape.runs).max(1);
        let (node_cpus, load_cpus) = match (self.node_cpus, self.load_cpus) {
            (Some(node), Some(load)) => (node, load),
            _ => Cpus::available().split(),
        };
        Plan {
            workloads: self.workloads,
            rates: self.rates,
            shape,
            drivers: self.drivers,
            setup: Setup {
                program: self.deras,
                root: self.data_root,
                cpus: node_cpus,
                driver: String::new(),
            },
            load_cpus,
            retention_bytes: self.retention_bytes,
            skip_disk: self.skip_disk,
            add: self.add,
            note: self.note,
            out: self.out,
        }
    }
}

fn main() -> ExitCode {
    let done = match Cli::parse().command {
        Command::Run(args) => {
            let check_memory = args.check_memory;
            measure(args.plan()).and_then(|results| {
                if check_memory {
                    results.check_memory()
                } else {
                    Ok(())
                }
            })
        }
        Command::Publish {
            directory,
            repository,
        } => report::publish(&directory, &repository),
        Command::Show { directory } => results::Results::read(&directory).map(|results| {
            for run in &results.runs {
                println!("{}", run::describe(run));
            }
        }),
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(problem) => {
            eprintln!("error: {problem}");
            ExitCode::FAILURE
        }
    }
}

fn measure(plan: Plan) -> Result<results::Results, String> {
    // Every thread of the load inherits this.
    plan.load_cpus.confine()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(plan.load_cpus.count())
        .enable_all()
        .build()
        .map_err(|e| format!("cannot start: {e}"))?;
    let out = plan.out.clone();
    let results = runtime.block_on(run::run(plan))?;
    println!("the results are in {}", out.display());
    Ok(results)
}
