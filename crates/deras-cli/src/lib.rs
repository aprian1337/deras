// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The `deras` command (PLAN 4.7).
//!
//! `start` and `config` are the node's own (`deras-server`). Every other
//! command talks to a node through the Rust SDK, so what the command does,
//! an application can do the same way. Output follows
//! `docs/terminal-output.md`.

mod cli;
mod connect;
mod consume;
mod dev;
mod group;
mod help;
mod out;
mod produce;
mod queue;
mod reference;
mod stream;
mod subscription;
mod time;
mod tune;
mod update;

use std::process::ExitCode;

use clap::{CommandFactory as _, FromArgMatches as _};
use deras_term::{ColorChoice, ColorEnv, Diagnostic, Exit, Terminal, write_stderr, write_stdout};

use cli::{Cli, Command};
use out::{Failed, Out, Outcome};

/// Runs `deras` with the arguments of this process.
pub fn main() -> ExitCode {
    let mut args = Vec::new();
    for arg in std::env::args_os().skip(1) {
        match arg.into_string() {
            Ok(arg) => args.push(arg),
            Err(arg) => {
                let problem = Diagnostic::error(
                    format!("argument `{}` is not valid UTF-8", arg.display()),
                    "pass names and values as UTF-8 text",
                );
                return usage_error(&problem, &args);
            }
        }
    }
    if let Some(args) = node_command(&args) {
        let args = args.into_iter().map(Into::into);
        return deras_server::main_on(args, deras_server::Direct);
    }
    match parse(&args) {
        Ok(cli) => {
            let out = Out::new(cli.global);
            let notice = update::Notice::start(&cli.command, out);
            let exit = out.end(run(cli.command, out));
            notice.finish(out);
            exit.into()
        }
        Err(Stop::Said(exit)) => exit.into(),
        Err(Stop::Wrong(problem)) => usage_error(&problem, &args),
    }
}

/// Why there is nothing to run.
enum Stop {
    /// Help or the version was asked for, and printed.
    Said(Exit),
    Wrong(Diagnostic),
}

fn parse(args: &[String]) -> Result<Cli, Stop> {
    let definition = cli::definition();
    let (command, path) = help::find(&definition, args);
    let before_values = || args.iter().take_while(|arg| *arg != "--");
    if args.is_empty() || before_values().any(|arg| arg == "--help" || arg == "-h") {
        let text = help::render(command, &path, terminal(args).stdout);
        return Err(Stop::Said(say(&text)));
    }
    if matches!(args, [arg] if arg == "--version" || arg == "-V") {
        return Err(Stop::Said(say(&version())));
    }
    Cli::command()
        .try_get_matches_from(std::iter::once("deras").chain(args.iter().map(String::as_str)))
        .and_then(|matches| Cli::from_arg_matches(&matches))
        .map_err(|error| Stop::Wrong(help::explain(&error, command, &path)))
}

fn run(command: Command, out: Out) -> Outcome {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| Failed::new(format!("cannot start threads: {e}"), "stop other programs"))?;
    let outcome = runtime.block_on(async {
        match command {
            Command::Dev(args) => dev::run(&args, out).await,
            Command::Stream(command) => stream::run(command, out).await,
            Command::Queue(command) => queue::run(command, out).await,
            Command::Subscription(command) => subscription::run(command, out).await,
            Command::Group(command) => group::run(command, out).await,
            Command::Produce(args) => produce::run(args, out).await,
            Command::Consume(args) => consume::consume(args, out).await,
            Command::Tail(args) => consume::tail(args, out).await,
            Command::Version(args) => update::version(&args, out),
            Command::Upgrade(args) => update::upgrade(&args, out),
            Command::Tune(args) => tune::run(&args, out),
            Command::Reference => out.result(&reference::page()),
            // `node_command` took these before the line was parsed.
            Command::Start(_) | Command::Config(_) => Ok(()),
        }
    });
    // A thread may still wait for standard input, which nobody closes.
    runtime.shutdown_background();
    outcome
}

fn version() -> String {
    format!("deras {}\n", env!("CARGO_PKG_VERSION"))
}

fn say(text: &str) -> Exit {
    write_stdout(text).map_or(Exit::Failure, |()| Exit::Success)
}

fn usage_error(problem: &Diagnostic, args: &[String]) -> ExitCode {
    write_stderr(&problem.render(terminal(args).stderr));
    Exit::Usage.into()
}

/// The colors a command line asks for, though it may be wrong otherwise.
fn terminal(args: &[String]) -> Terminal {
    let mut given = args.iter().zip(args.iter().skip(1).map(Some).chain([None]));
    let choice = given
        .find_map(|(arg, next)| match arg.strip_prefix("--color")? {
            "" => ColorChoice::parse(next?),
            value => ColorChoice::parse(value.strip_prefix('=')?),
        })
        .unwrap_or_default();
    Terminal::detect(choice, &ColorEnv::from_process())
}

/// The arguments for the node if this is one of its commands, `start` or
/// `config`, with the command first and options given before it at the end.
fn node_command(args: &[String]) -> Option<Vec<String>> {
    let mut at = 0;
    loop {
        match args.get(at)?.as_str() {
            "--color" | "--output" => at += 2,
            "start" | "config" => break,
            option if option.starts_with('-') => at += 1,
            _ => return None,
        }
    }
    let (before, rest) = args.split_at(at);
    Some(rest.iter().chain(before).cloned().collect())
}

#[cfg(test)]
mod tests {
    use super::node_command;

    #[test]
    fn the_node_gets_its_own_commands_only() {
        let given = |line: &str| {
            let args: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
            node_command(&args).map(|args| args.join(" "))
        };
        let own = |line: &str, args: &str| assert_eq!(given(line).as_deref(), Some(args));
        own("start --shards 2", "start --shards 2");
        own("--output json config show", "config show --output json");
        own("-q --color never start", "start -q --color never");
        for other in ["", "stream list", "produce start", "--output start", "-q"] {
            assert_eq!(given(other), None, "{other}");
        }
    }
}
