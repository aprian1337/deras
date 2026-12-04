// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use deras_io::compio::Driver;

pub(crate) const USAGE: &str = "usage: deras-server [options]

  --listen ADDR        address of shard 0; shard i listens on port + i, or on any
                       free port when the port is 0 (default 127.0.0.1:7400)
  --shards N           number of shards (default: one per core)
  --data-dir PATH      data and crash records (default ./deras-data)
  --driver NAME        auto, io_uring, or polling (default auto)
  --drain-timeout MS   how long SIGTERM waits for connections (default 5000)";

#[derive(Clone, Debug)]
pub(crate) struct Args {
    pub(crate) listen: SocketAddr,
    pub(crate) shards: usize,
    pub(crate) data_dir: PathBuf,
    pub(crate) driver: Driver,
    pub(crate) drain_timeout: Duration,
}

/// What the caller asked the process to do. Help and version are handled before
/// any data directory or shard is touched.
#[derive(Clone, Debug)]
pub(crate) enum Action {
    Run(Args),
    Help,
    Version,
}

impl Action {
    /// Text to write to standard output instead of starting the node.
    pub(crate) fn stdout_text(&self) -> Option<String> {
        match self {
            Self::Run(_) => None,
            Self::Help => Some(format!("{USAGE}\n")),
            Self::Version => Some(format!("deras-server {}\n", env!("CARGO_PKG_VERSION"))),
        }
    }
}

impl Args {
    pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Action, String> {
        let mut parsed = Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 7400)),
            shards: std::thread::available_parallelism().map_or(1, usize::from),
            data_dir: PathBuf::from("deras-data"),
            driver: Driver::Auto,
            drain_timeout: Duration::from_secs(5),
        };
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            match flag.as_str() {
                "--help" | "-h" => return Ok(Action::Help),
                "--version" | "-V" => return Ok(Action::Version),
                _ => {}
            }
            let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
            let bad = |what: &str| format!("{flag}: `{value}` is not {what}");
            match flag.as_str() {
                "--listen" => parsed.listen = value.parse().map_err(|_| bad("an address"))?,
                "--shards" => {
                    parsed.shards = value.parse().map_err(|_| bad("a number"))?;
                    if parsed.shards == 0 {
                        return Err(String::from("--shards must be at least 1"));
                    }
                }
                "--data-dir" => parsed.data_dir = PathBuf::from(value),
                "--driver" => {
                    parsed.driver = match value.as_str() {
                        "auto" => Driver::Auto,
                        "io_uring" => Driver::IoUring,
                        "polling" => Driver::Polling,
                        _ => return Err(bad("auto, io_uring, or polling")),
                    };
                }
                "--drain-timeout" => {
                    let ms = value.parse().map_err(|_| bad("a number of milliseconds"))?;
                    parsed.drain_timeout = Duration::from_millis(ms);
                }
                _ => return Err(format!("unknown option `{flag}`")),
            }
        }
        let port = parsed.listen.port();
        if port != 0
            && port
                .checked_add(u16::try_from(parsed.shards - 1).unwrap_or(u16::MAX))
                .is_none()
        {
            return Err(String::from("--listen port plus --shards exceeds 65535"));
        }
        Ok(Action::Run(parsed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Action, String> {
        Args::parse(args.iter().map(|s| (*s).to_owned()))
    }

    fn run(args: &[&str]) -> Args {
        match parse(args).unwrap() {
            Action::Run(args) => args,
            other => panic!("expected the node to run, got {other:?}"),
        }
    }

    #[test]
    fn parses_every_option() {
        let args = run(&[
            "--listen",
            "0.0.0.0:9000",
            "--shards",
            "3",
            "--driver",
            "polling",
            "--drain-timeout",
            "250",
        ]);
        assert_eq!(args.listen, "0.0.0.0:9000".parse().unwrap());
        assert_eq!(args.shards, 3);
        assert_eq!(args.driver, Driver::Polling);
        assert_eq!(args.drain_timeout, Duration::from_millis(250));
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse(&["--shards", "0"]).is_err());
        assert!(parse(&["--shards"]).is_err());
        assert!(parse(&["--driver", "epoll"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:65535", "--shards", "2"]).is_err());
        assert!(parse(&["--bogus", "1"]).is_err());
    }

    #[test]
    fn parses_every_driver() {
        let driver = |name| parse(&["--driver", name]).map(|a| a.driver);
        assert_eq!(driver("auto"), Ok(Driver::Auto));
        assert_eq!(driver("io_uring"), Ok(Driver::IoUring));
        assert_eq!(driver("polling"), Ok(Driver::Polling));
    }

    #[test]
    fn the_last_shard_may_use_the_last_port() {
        assert!(parse(&["--listen", "127.0.0.1:65534", "--shards", "2"]).is_ok());
        assert!(parse(&["--listen", "127.0.0.1:65533", "--shards", "3"]).is_ok());
        assert!(parse(&["--listen", "127.0.0.1:65534", "--shards", "3"]).is_err());
    }

    #[test]
    fn port_zero_allows_any_shard_count() {
        assert_eq!(
            run(&["--listen", "127.0.0.1:0", "--shards", "70000"])
                .listen
                .port(),
            0
        );
    }

    #[test]
    fn help_and_version_are_actions_not_errors() {
        for flag in ["--help", "-h"] {
            let action = parse(&[flag]).unwrap();
            assert!(matches!(action, Action::Help));
            let help = action.stdout_text().unwrap();
            assert!(help.starts_with("usage: deras-server"));
            assert!(!help.contains("needs a value"));
        }
        for flag in ["--version", "-V"] {
            let action = parse(&[flag]).unwrap();
            assert!(matches!(action, Action::Version));
            assert_eq!(
                action.stdout_text().unwrap(),
                format!("deras-server {}\n", env!("CARGO_PKG_VERSION"))
            );
        }
        assert!(parse(&["--bogus", "1"]).is_err());
    }

    #[test]
    fn help_wins_after_other_flags_and_never_needs_a_value() {
        assert!(matches!(
            parse(&["--shards", "2", "--help"]),
            Ok(Action::Help)
        ));
        assert!(matches!(parse(&["-h"]), Ok(Action::Help)));
        assert!(matches!(parse(&["-V"]), Ok(Action::Version)));
        assert!(parse(&["--shards"]).unwrap_err().contains("needs a value"));
    }

    #[test]
    fn running_the_node_has_no_standard_output_text() {
        let action = parse(&[]).unwrap();
        assert!(matches!(action, Action::Run(_)));
        assert_eq!(action.stdout_text(), None);
    }
}
