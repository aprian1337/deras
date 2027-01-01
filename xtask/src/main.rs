// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Workspace automation. Run `cargo xtask help` for the list of tasks.

#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "xtask is a CLI that reports to the terminal"
)]

#[cfg(target_os = "linux")]
mod budgets;
mod checks;
mod skills;

use std::env;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

/// One step of a task: a description and the cargo arguments it runs.
struct Step {
    name: &'static str,
    args: &'static [&'static str],
}

const CI_STEPS: &[Step] = &[
    Step {
        name: "format",
        args: &["fmt", "--all", "--check"],
    },
    Step {
        name: "lint",
        args: &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--locked",
            "--",
            "-D",
            "warnings",
        ],
    },
    Step {
        name: "test",
        args: &["test", "--workspace", "--all-targets", "--locked"],
    },
    Step {
        name: "doc tests",
        args: &["test", "--workspace", "--doc", "--locked"],
    },
];

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("ci") => run_steps(CI_STEPS),
        Some("sim") => sim(&args[1..]),
        Some("lints") => report(checks::lints()),
        Some("pure-rust") => report(checks::pure_rust()),
        Some("sans-io") => report(checks::sans_io()),
        Some("skills") => match args.get(1).map(String::as_str) {
            None => report(skills::check()),
            Some("update") => report(skills::update()),
            Some(other) => report(Err(format!("unknown command `skills {other}`"))),
        },
        Some("site") => site(&args[1..]),
        Some("budgets") => budgets(&args[1..]),
        Some("bench") => bench(&args[1..]),
        Some("compare") => compare(&args[1..]),
        Some("help") | None => {
            print_help();
            ExitCode::SUCCESS
        }
        Some(other) => {
            eprintln!("unknown task `{other}`");
            print_help();
            ExitCode::FAILURE
        }
    }
}

fn print_help() {
    println!(
        "usage: cargo xtask <task>\n\ntasks:\n  ci    format check, clippy, tests, and doc tests, as CI runs them\n  sim   run simulation seeds: sim [--seeds N] [--from S] | sim --seed S\n  lints      check that every crate inherits the workspace lints\n  pure-rust  check that no C or C++ is built, except the crypto provider\n  sans-io    check that state machine crates reach no runtime or simulator\n  skills     check that AGENTS.md, .claude/skills and skills-lock.json name the same skills\n  skills update  bring the skills to their newest versions and show what changed (needs Node.js)\n  budgets    check the release node's time to ready and memory (Linux)\n  bench      measure a release node under load: bench run [W1] [W2] [W3] [W6] [W7] | bench show DIR | bench publish DIR\n  compare    measure a release node and other brokers under the same load (needs Docker): compare run [--queues] [SYSTEM] | compare show DIR | compare publish DIR\n  site       build the documentation site into site/dist (needs Node.js)\n  site serve run the site locally with live reload (search needs a full build)\n  site check test the landing page's model, build the site, and check its links\n  help  show this message"
    );
}

/// Runs the simulator in release mode, passing the arguments through.
fn sim(args: &[String]) -> ExitCode {
    let cargo = env::var("CARGO").unwrap_or_else(|_| String::from("cargo"));
    let status = Command::new(cargo)
        .args([
            "run",
            "--quiet",
            "--release",
            "--locked",
            "--package",
            "deras-sim",
            "--bin",
            "deras-sim",
            "--",
        ])
        .args(args)
        .status();
    match status {
        Ok(status) if status.success() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("could not start the simulator: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Builds a release node and `deras-bench`, and passes the arguments to the latter.
fn bench(args: &[String]) -> ExitCode {
    let root = root();
    if !release(&root, &["-p", "deras-cli", "-p", "deras-bench"]) {
        return ExitCode::FAILURE;
    }
    let program = target(&root).join("release/deras-bench");
    measure(&program, args, &root)
}

/// Builds a release node and `bench/`, which measures it and other brokers, and passes the
/// arguments to the latter.
fn compare(args: &[String]) -> ExitCode {
    let root = root();
    let bench = root.join("bench");
    let manifest = bench.join("Cargo.toml");
    let manifest = manifest.to_string_lossy();
    if !release(&root, &["-p", "deras-cli"]) || !release(&root, &["--manifest-path", &manifest]) {
        return ExitCode::FAILURE;
    }
    let program = target(&bench).join("release/deras-compare");
    measure(&program, args, &root)
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

fn target(workspace: &Path) -> PathBuf {
    env::var_os("CARGO_TARGET_DIR").map_or_else(|| workspace.join("target"), Into::into)
}

fn release(root: &Path, what: &[&str]) -> bool {
    let cargo = env::var("CARGO").unwrap_or_else(|_| String::from("cargo"));
    let build = Command::new(cargo)
        .args(["build", "--release", "--locked"])
        .args(what)
        .env("DERAS_BENCH_COMMIT", commit(root))
        .current_dir(root)
        .status();
    build
        .inspect_err(|error| eprintln!("could not run cargo: {error}"))
        .is_ok_and(|status| status.success())
}

/// Runs a program that measures the node just built.
fn measure(program: &Path, args: &[String], root: &Path) -> ExitCode {
    let mut run = Command::new(program);
    run.args(args);
    if args.first().is_some_and(|task| task == "run") {
        run.arg("--deras").arg(target(root).join("release/deras"));
    }
    match run.status() {
        Ok(status) if status.success() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("could not start {}: {error}", program.display());
            ExitCode::FAILURE
        }
    }
}

/// The commit of the working tree, marked if files differ from it.
fn commit(root: &Path) -> String {
    let git = |args: &[&str]| {
        let output = Command::new("git").args(args).current_dir(root).output();
        output
            .ok()
            .filter(|output| output.status.success())
            .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
    };
    let Some(commit) = git(&["rev-parse", "HEAD"]) else {
        return String::from("unknown");
    };
    match git(&["status", "--porcelain", "--untracked-files=no"]) {
        Some(changes) if changes.is_empty() => commit,
        _ => format!("{commit}, changed"),
    }
}

/// Measures the release node against its resource budgets.
#[cfg(target_os = "linux")]
fn budgets(args: &[String]) -> ExitCode {
    budgets::run(args)
}

/// The budgets are read from `/proc`, which only Linux has.
#[cfg(not(target_os = "linux"))]
fn budgets(_args: &[String]) -> ExitCode {
    eprintln!("cargo xtask budgets runs on Linux only: it reads memory from /proc");
    ExitCode::from(2)
}

/// Builds, serves, or checks the documentation site in `site/`.
fn site(args: &[String]) -> ExitCode {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../site");
    let install: (&str, &[&str]) = ("npm", &["ci", "--no-audit", "--no-fund"]);
    let steps: Vec<(&str, &[&str])> = match args.first().map(String::as_str) {
        None => vec![("./build.sh", &[])],
        Some("serve") => vec![install, ("npm", &["run", "dev"])],
        Some("check") => vec![install, ("npm", &["test"]), ("npm", &["run", "build"])],
        Some(other) => {
            eprintln!("unknown site task `{other}`; use `site`, `site serve`, or `site check`");
            return ExitCode::FAILURE;
        }
    };
    for (program, program_args) in steps {
        match Command::new(program)
            .args(program_args)
            .current_dir(&dir)
            .status()
        {
            Ok(status) if status.success() => {}
            Ok(_) => return ExitCode::FAILURE,
            Err(error) => {
                eprintln!(
                    "could not run `{program}` in site/: {error}; install Node.js {NODE_VERSION} or later"
                );
                return ExitCode::FAILURE;
            }
        }
    }
    ExitCode::SUCCESS
}

/// The oldest Node.js release the site's build supports (Astro's `engines`).
const NODE_VERSION: &str = "22.23.4";

fn report(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn run_steps(steps: &[Step]) -> ExitCode {
    let cargo = env::var("CARGO").unwrap_or_else(|_| String::from("cargo"));
    for step in steps {
        eprintln!("==> {}: cargo {}", step.name, step.args.join(" "));
        let status = Command::new(&cargo).args(step.args).status();
        match status {
            Ok(status) if status.success() => {}
            Ok(status) => {
                eprintln!("==> {} failed ({status})", step.name);
                return ExitCode::FAILURE;
            }
            Err(error) => {
                eprintln!("==> {} could not start: {error}", step.name);
                return ExitCode::FAILURE;
            }
        }
    }
    for (name, check) in [
        ("lints", checks::lints as fn() -> Result<(), String>),
        ("pure Rust", checks::pure_rust),
        ("sans-I/O", checks::sans_io),
        ("agent skills", skills::check),
    ] {
        eprintln!("==> {name}");
        if let Err(message) = check() {
            eprintln!("{message}\n==> {name} failed");
            return ExitCode::FAILURE;
        }
    }
    eprintln!("==> all checks passed");
    ExitCode::SUCCESS
}
