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

use deras_sim::scenario::{self, Outcome};
use deras_term::{ColorChoice, ColorEnv, Diagnostic, Exit, Terminal, write_stderr};

const HELP: &str = "Runs the simulation scenarios over many seeds. Usually started through \
`cargo xtask sim`.

Usage:
  deras-sim [--seeds N] [--from S]
  deras-sim --seed S

Options:
  --seeds N   run N seeds (default 1000)
  --from S    first seed of the range (default 0)
  --seed S    run one seed and print its full outcome
  -h, --help  print this text

Exit status:
  0   every seed held every invariant
  1   a seed broke an invariant; the output names it
  2   the command line is wrong; nothing was run
";

#[derive(Debug, PartialEq, Eq)]
enum Mode {
    One(u64),
    Range { from: u64, count: u64 },
    Help,
}

fn parse(args: &[String]) -> Result<Mode, Diagnostic> {
    let mut from = 0;
    let mut count = 1_000;
    let mut one = None;
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let mut value = || -> Result<u64, Diagnostic> {
            let raw = it.next().ok_or_else(|| {
                Diagnostic::error(
                    format!("{flag} needs a value"),
                    format!("write `{flag} N`, as in `deras-sim {flag} 42`"),
                )
            })?;
            raw.parse().map_err(|_| {
                Diagnostic::error(
                    format!("{flag} `{raw}` is not accepted"),
                    "give a whole number from 0 to 18446744073709551615",
                )
            })
        };
        match flag.as_str() {
            "--seed" => one = Some(value()?),
            "--seeds" => count = value()?,
            "--from" => from = value()?,
            "-h" | "--help" => return Ok(Mode::Help),
            other => {
                return Err(Diagnostic::error(
                    format!("unknown argument `{other}`"),
                    "run `deras-sim --help` to see every option",
                ));
            }
        }
    }
    Ok(one.map_or(Mode::Range { from, count }, Mode::One))
}

/// Every scenario's run for `seed`, by name. The storage fault scenario
/// runs with the fault the seed picks, so every fault gets a fifth of the
/// seeds and a seed costs one run of it.
fn runs(seed: u64) -> [(String, Outcome); 12] {
    let faults = scenario::storage_faults(seed);
    [
        ("counter".to_owned(), scenario::counter(seed)),
        (
            "partition log".to_owned(),
            scenario::partition_log(seed).outcome,
        ),
        ("retention".to_owned(), scenario::retention(seed).outcome),
        ("disk full".to_owned(), scenario::disk_full(seed).outcome),
        (
            "stream catalog".to_owned(),
            scenario::stream_catalog(seed).outcome,
        ),
        ("cold reads".to_owned(), scenario::cold_reads(seed).outcome),
        (
            "idempotent producer".to_owned(),
            scenario::idempotent_producer(seed).outcome,
        ),
        ("serving".to_owned(), scenario::serving(seed).outcome),
        (
            "share groups".to_owned(),
            scenario::share_groups(seed).outcome,
        ),
        (
            "consumer groups".to_owned(),
            scenario::consumer_groups(seed).outcome,
        ),
        (
            "stream limits".to_owned(),
            scenario::stream_limits(seed).outcome,
        ),
        (format!("storage faults ({})", faults.fault), faults.outcome),
    ]
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let mode = match parse(&args) {
        Ok(Mode::Help) => {
            print!("{HELP}");
            return ExitCode::SUCCESS;
        }
        Ok(mode) => mode,
        Err(problem) => {
            let terminal = Terminal::detect(ColorChoice::Auto, &ColorEnv::from_process());
            write_stderr(&problem.render(terminal.stderr));
            return Exit::Usage.into();
        }
    };
    match mode {
        Mode::One(seed) => {
            let mut failed = false;
            for (name, outcome) in runs(seed) {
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
                let mut failed = false;
                for (name, outcome) in runs(seed) {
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
        Mode::Help => ExitCode::SUCCESS,
    }
}

#[cfg(test)]
mod tests {
    use deras_term::Painter;

    use super::*;

    fn parse(args: &[&str]) -> Result<Mode, String> {
        let args: Vec<String> = args.iter().map(|&s| s.to_owned()).collect();
        super::parse(&args).map_err(|problem| problem.render(Painter::PLAIN))
    }

    #[test]
    fn parses_seeds() {
        assert_eq!(
            parse(&[]),
            Ok(Mode::Range {
                from: 0,
                count: 1_000
            })
        );
        assert_eq!(
            parse(&["--seeds", "5", "--from", "7"]),
            Ok(Mode::Range { from: 7, count: 5 })
        );
        assert_eq!(parse(&["--seed", "3"]), Ok(Mode::One(3)));
        assert!(parse(&["--seeds", "x", "-h"]).is_err());
        assert_eq!(parse(&["-h"]), Ok(Mode::Help));
    }

    #[test]
    fn rejects_bad_command_lines_with_a_fix() {
        insta::assert_snapshot!(parse(&["--seed"]).unwrap_err(), @"
        error: --seed needs a value
          fix: write `--seed N`, as in `deras-sim --seed 42`
        ");
        insta::assert_snapshot!(parse(&["--seeds", "many"]).unwrap_err(), @"
        error: --seeds `many` is not accepted
          fix: give a whole number from 0 to 18446744073709551615
        ");
        insta::assert_snapshot!(parse(&["run"]).unwrap_err(), @"
        error: unknown argument `run`
          fix: run `deras-sim --help` to see every option
        ");
    }
}
