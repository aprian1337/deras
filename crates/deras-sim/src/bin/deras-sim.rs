// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Runs every simulation scenario over many seeds. Usually started through `cargo xtask sim`.

#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command-line tool that reports to the terminal"
)]

use std::env;
use std::process::ExitCode;

use deras_sim::scenario;

const USAGE: &str = "usage: deras-sim [--seeds N] [--from S] | --seed S

  --seeds N   run N seeds (default 1000)
  --from S    first seed of the range (default 0)
  --seed S    run one seed and print its full outcome";

enum Mode {
    One(u64),
    Range { from: u64, count: u64 },
}

fn parse(args: &[String]) -> Result<Mode, String> {
    let mut from = 0;
    let mut count = 1_000;
    let mut one = None;
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let mut value = || -> Result<u64, String> {
            let raw = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
            raw.parse()
                .map_err(|_| format!("{flag}: `{raw}` is not a number"))
        };
        match flag.as_str() {
            "--seed" => one = Some(value()?),
            "--seeds" => count = value()?,
            "--from" => from = value()?,
            "-h" | "--help" => return Err(String::new()),
            other => return Err(format!("unknown argument `{other}`")),
        }
    }
    Ok(one.map_or(Mode::Range { from, count }, Mode::One))
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let mode = match parse(&args) {
        Ok(mode) => mode,
        Err(message) => {
            if !message.is_empty() {
                eprintln!("{message}\n");
            }
            eprintln!("{USAGE}");
            return ExitCode::FAILURE;
        }
    };
    match mode {
        Mode::One(seed) => {
            let counter = scenario::counter(seed);
            let log = scenario::partition_log(seed).outcome;
            let mut failed = false;
            for (name, outcome) in [("counter", counter), ("partition log", log)] {
                println!(
                    "seed {seed}: {name}: {} steps, trace {}",
                    outcome.steps, outcome.trace
                );
                if let Err(violation) = outcome.result {
                    println!("FAILED {name} {violation}");
                    failed = true;
                }
            }
            if failed {
                return ExitCode::FAILURE;
            }
            println!("all invariants held");
            ExitCode::SUCCESS
        }
        Mode::Range { from, count } => {
            let mut failures = Vec::new();
            let mut steps = 0_u64;
            for seed in from..from.saturating_add(count) {
                let counter = scenario::counter(seed);
                let log = scenario::partition_log(seed).outcome;
                let mut failed = false;
                for (name, outcome) in [("counter", counter), ("partition log", log)] {
                    steps = steps.saturating_add(outcome.steps);
                    if let Err(violation) = outcome.result {
                        println!("seed {seed} FAILED {name} {violation}");
                        failed = true;
                    }
                }
                if failed {
                    failures.push(seed);
                }
            }
            println!("{count} seeds, {steps} steps, {} failed", failures.len());
            if let Some(first) = failures.first() {
                println!("replay with: cargo xtask sim --seed {first}");
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
    }
}
