// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The command line. Option flags come from the configuration table, so the
//! usage text lists exactly the flags the parser accepts.

use std::fmt::Write as _;
use std::path::PathBuf;

use crate::config::{OPTIONS, Spec, by_flag};

/// What the process was asked to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// Run the node.
    Run,
    /// Check the configuration and exit.
    Validate,
    /// Print the configuration: the options that are set, or with
    /// `effective`, every option and where its value came from.
    Show {
        effective: bool,
    },
    /// Print the configuration reference in Markdown.
    Reference,
    Help,
    Version,
}

/// A parsed command line.
#[derive(Clone, Debug)]
pub(crate) struct Args {
    pub(crate) command: Command,
    /// `--config PATH`.
    pub(crate) config: Option<PathBuf>,
    /// Option flags in the order given.
    pub(crate) flags: Vec<(&'static Spec, String)>,
}

impl Args {
    pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut args = args.into_iter().peekable();
        let mut command = if args.peek().map(String::as_str) == Some("config") {
            args.next();
            match args.next().as_deref() {
                Some("validate") => Command::Validate,
                Some("show") => Command::Show { effective: false },
                Some("reference") => Command::Reference,
                Some(other) => {
                    return Err(format!(
                        "unknown command `config {other}`; use validate, show, or reference"
                    ));
                }
                None => return Err(String::from("`config` needs validate, show, or reference")),
            }
        } else {
            Command::Run
        };
        let mut parsed = Self {
            command,
            config: None,
            flags: Vec::new(),
        };
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => return Ok(parsed.into(Command::Help)),
                "-V" | "--version" => return Ok(parsed.into(Command::Version)),
                "--effective" => match &mut command {
                    Command::Show { effective } => *effective = true,
                    Command::Run
                    | Command::Validate
                    | Command::Reference
                    | Command::Help
                    | Command::Version => {
                        return Err(String::from("--effective goes with `config show`"));
                    }
                },
                _ if arg.starts_with("--") => parsed.flag(&arg, &mut args)?,
                _ => return Err(format!("unexpected argument `{arg}`")),
            }
        }
        parsed.command = command;
        if command == Command::Reference && (parsed.config.is_some() || !parsed.flags.is_empty()) {
            return Err(String::from("`config reference` takes no options"));
        }
        Ok(parsed)
    }

    fn into(self, command: Command) -> Self {
        Self { command, ..self }
    }

    /// Takes one `--flag VALUE` or `--flag=VALUE`.
    fn flag(&mut self, arg: &str, rest: &mut impl Iterator<Item = String>) -> Result<(), String> {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_owned())),
            None => (arg, None),
        };
        let spec = match flag {
            "--config" => None,
            _ => Some(by_flag(flag).ok_or_else(|| format!("unknown option `{flag}`"))?),
        };
        let given_twice = match spec {
            None => self.config.is_some(),
            Some(spec) => self.flags.iter().any(|(s, _)| s.key == spec.key),
        };
        if given_twice {
            return Err(format!("{flag} is given more than once"));
        }
        let value = inline
            .or_else(|| rest.next())
            .ok_or_else(|| format!("{flag} needs a value"))?;
        match spec {
            None => self.config = Some(PathBuf::from(value)),
            Some(spec) => self.flags.push((spec, value)),
        }
        Ok(())
    }
}

/// The usage text, with one line per option flag from the configuration table.
pub(crate) fn usage() -> String {
    let mut out = String::from(
        "usage: deras-server [options]
       deras-server config validate [options]
       deras-server config show [--effective] [options]
       deras-server config reference

Runs a Deras node. `config validate` checks the configuration without starting
the node. `config show` prints the options that are set; with --effective, every
option, the shard count for this machine, and where each value came from.
`config reference` prints the reference of every option in Markdown.

options:
  --config PATH          TOML configuration file (also DERAS_CONFIG)
",
    );
    for spec in &OPTIONS {
        if let Some(flag) = spec.flag {
            let flag = format!("{flag} {}", spec.metavar);
            let _ = writeln!(out, "  {flag:<22} sets {}", spec.key);
        }
    }
    out.push_str(
        "  -h, --help             print this text
  -V, --version          print the version

Every option can also be set in the file and by a DERAS_* environment variable.
A flag overrides the environment, which overrides the file.

exit status: 0 success, 1 the node failed, 2 bad command line,
78 invalid configuration (nothing in the data directory was touched)",
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, String> {
        Args::parse(args.iter().map(|s| (*s).to_owned()))
    }

    fn flags(args: &Args) -> Vec<(&'static str, &str)> {
        args.flags
            .iter()
            .map(|(s, v)| (s.key, v.as_str()))
            .collect()
    }

    #[test]
    fn runs_the_node_by_default() {
        let args = parse(&[]).unwrap();
        assert_eq!(args.command, Command::Run);
        assert_eq!(args.config, None);
        assert!(args.flags.is_empty());
    }

    #[test]
    fn takes_every_flag_in_both_forms() {
        let args = parse(&[
            "--listen",
            "0.0.0.0:9000",
            "--shards=3",
            "--driver",
            "polling",
            "--drain-timeout=250",
            "--data-dir",
            "/srv/deras",
            "--config",
            "deras.toml",
        ])
        .unwrap();
        assert_eq!(
            flags(&args),
            [
                ("listen.native", "0.0.0.0:9000"),
                ("runtime.shards", "3"),
                ("runtime.driver", "polling"),
                ("runtime.drain_timeout_ms", "250"),
                ("data_dir", "/srv/deras"),
            ]
        );
        assert_eq!(args.config, Some(PathBuf::from("deras.toml")));
        // Values are checked with the rest of the configuration, not here.
        assert_eq!(
            flags(&parse(&["--shards", "zero"]).unwrap()),
            [("runtime.shards", "zero")]
        );
        assert_eq!(
            flags(&parse(&["--data-dir=a=b"]).unwrap()),
            [("data_dir", "a=b")]
        );
    }

    #[test]
    fn config_commands() {
        let command = |args: &[&str]| parse(args).map(|a| a.command);
        assert_eq!(command(&["config", "validate"]), Ok(Command::Validate));
        assert_eq!(
            command(&["config", "show"]),
            Ok(Command::Show { effective: false })
        );
        assert_eq!(
            command(&["config", "show", "--shards", "2", "--effective"]),
            Ok(Command::Show { effective: true })
        );
        assert_eq!(command(&["config", "reference"]), Ok(Command::Reference));
        assert_eq!(command(&["--help"]), Ok(Command::Help));
        assert_eq!(command(&["config", "show", "-h"]), Ok(Command::Help));
        assert_eq!(command(&["-V"]), Ok(Command::Version));
        assert_eq!(
            command(&["--shards", "2", "--version"]),
            Ok(Command::Version)
        );
        let validate = parse(&["config", "validate", "--config", "x.toml"]).unwrap();
        assert_eq!(validate.config, Some(PathBuf::from("x.toml")));
    }

    #[test]
    fn rejects_bad_command_lines() {
        let error = |args: &[&str]| parse(args).unwrap_err();
        assert_eq!(error(&["--shards"]), "--shards needs a value");
        assert_eq!(error(&["--config"]), "--config needs a value");
        assert_eq!(error(&["--bogus", "1"]), "unknown option `--bogus`");
        assert_eq!(error(&["--bogus=1"]), "unknown option `--bogus`");
        assert_eq!(error(&["serve"]), "unexpected argument `serve`");
        assert_eq!(
            error(&["--shards", "1", "--shards=2"]),
            "--shards is given more than once"
        );
        assert_eq!(
            error(&["--config", "a", "--config", "b"]),
            "--config is given more than once"
        );
        assert_eq!(
            error(&["--effective"]),
            "--effective goes with `config show`"
        );
        assert_eq!(
            error(&["config", "validate", "--effective"]),
            "--effective goes with `config show`"
        );
        assert_eq!(
            error(&["config", "reference", "--effective"]),
            "--effective goes with `config show`"
        );
        assert_eq!(
            error(&["config"]),
            "`config` needs validate, show, or reference"
        );
        assert_eq!(
            error(&["config", "edit"]),
            "unknown command `config edit`; use validate, show, or reference"
        );
        assert_eq!(
            error(&["config", "reference", "--shards", "2"]),
            "`config reference` takes no options"
        );
        assert_eq!(
            error(&["config", "reference", "--config", "x"]),
            "`config reference` takes no options"
        );
        // `config` is a command only in first place.
        assert_eq!(
            error(&["--shards", "2", "config"]),
            "unexpected argument `config`"
        );
    }

    #[test]
    fn usage_lists_every_flag() {
        insta::assert_snapshot!(usage(), @r"
        usage: deras-server [options]
               deras-server config validate [options]
               deras-server config show [--effective] [options]
               deras-server config reference

        Runs a Deras node. `config validate` checks the configuration without starting
        the node. `config show` prints the options that are set; with --effective, every
        option, the shard count for this machine, and where each value came from.
        `config reference` prints the reference of every option in Markdown.

        options:
          --config PATH          TOML configuration file (also DERAS_CONFIG)
          --data-dir PATH        sets data_dir
          --listen ADDR          sets listen.native
          --shards N             sets runtime.shards
          --driver NAME          sets runtime.driver
          --drain-timeout MS     sets runtime.drain_timeout_ms
          -h, --help             print this text
          -V, --version          print the version

        Every option can also be set in the file and by a DERAS_* environment variable.
        A flag overrides the environment, which overrides the file.

        exit status: 0 success, 1 the node failed, 2 bad command line,
        78 invalid configuration (nothing in the data directory was touched)
        ");
    }
}
