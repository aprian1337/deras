// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The command line. Option flags come from the configuration table, so the
//! help text lists exactly the flags the parser accepts.

use std::fmt::Write as _;
use std::path::PathBuf;

use deras_term::{ColorChoice, Diagnostic, Exit, Format, Painter, Style, Table};

use crate::config::{OPTIONS, Spec, by_flag, quote_back, suggest};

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

impl Command {
    /// The words that name the command, for messages.
    const fn name(self) -> &'static str {
        match self {
            Self::Run => "start",
            Self::Validate => "config validate",
            Self::Show { .. } => "config show",
            Self::Reference => "config reference",
            Self::Help => "--help",
            Self::Version => "--version",
        }
    }
}

/// A parsed command line.
#[derive(Clone, Debug)]
pub(crate) struct Args {
    pub(crate) command: Command,
    /// `--config PATH`.
    pub(crate) config: Option<PathBuf>,
    /// Option flags in the order given.
    pub(crate) flags: Vec<(&'static Spec, String)>,
    /// `--color WHEN`.
    pub(crate) color: ColorChoice,
    /// `--output FORMAT`, for `config validate` and `config show`.
    pub(crate) output: Format,
    /// `-q`, `--quiet`, for `config validate`.
    pub(crate) quiet: bool,
}

/// A command line that cannot be run, with the `--color` it asked for, so
/// the error is shown the way the user wanted.
#[derive(Debug)]
pub(crate) struct Rejected {
    pub(crate) problem: Diagnostic,
    pub(crate) color: ColorChoice,
}

/// Flags that take no value.
const SWITCHES: [&str; 7] = [
    "--effective",
    "-q",
    "--quiet",
    "-h",
    "--help",
    "-V",
    "--version",
];

/// Flags that are not configuration options.
const OTHER_FLAGS: [&str; 7] = [
    "--config",
    "--color",
    "--output",
    "--effective",
    "--quiet",
    "--help",
    "--version",
];

/// Points at the help text, for fixes that cannot be more specific.
const SEE_HELP: &str = "run `deras start --help` to see every command and option";

/// The config commands, for messages and suggestions.
const CONFIG_COMMANDS: [&str; 3] = ["validate", "show", "reference"];

/// The fix for a missing or unknown config command.
const USE_CONFIG: &str = "use `config validate`, `config show`, or `config reference`";

impl Args {
    /// Parses the arguments after the program name: `start`, which may be
    /// left out, or `config` and its command, then options.
    ///
    /// `--help` and `--version` win over anything else on the line, so asking
    /// for help with a broken command line still shows the help. Otherwise
    /// the first problem is reported, with the `--color` given anywhere on
    /// the line.
    pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, Rejected> {
        let mut parser = Parser::default();
        let mut args = args.into_iter().peekable();
        let mut command = Command::Run;
        if args.peek().map(String::as_str) == Some("start") {
            args.next();
        } else if args.peek().map(String::as_str) == Some("config") {
            args.next();
            match args.next().as_deref() {
                Some("validate") => command = Command::Validate,
                Some("show") => command = Command::Show { effective: false },
                Some("reference") => command = Command::Reference,
                Some(other) => {
                    let fix = suggest(other, CONFIG_COMMANDS.into_iter()).map_or_else(
                        || USE_CONFIG.to_owned(),
                        |known| format!("did you mean `config {known}`?"),
                    );
                    parser.fail(format!("unknown command `config {}`", quoted(other)), fix);
                }
                None => parser.fail("`config` needs a command", USE_CONFIG),
            }
        }
        while let Some(arg) = args.next() {
            parser.arg(&arg, &mut args);
        }
        parser.finish(command)
    }
}

/// What the command line has said so far.
#[derive(Default)]
struct Parser {
    config: Option<PathBuf>,
    flags: Vec<(&'static Spec, String)>,
    color: Option<ColorChoice>,
    output: Option<Format>,
    effective: bool,
    quiet: bool,
    /// `Help` or `Version`, which win over anything else on the line.
    info: Option<Command>,
    /// Every flag given, by its long name, to catch one given twice.
    seen: Vec<&'static str>,
    /// The first problem, if any. Later ones are left out: they are often
    /// caused by the first, such as a value read as an argument.
    problem: Option<Diagnostic>,
}

impl Parser {
    fn fail(&mut self, what: impl Into<String>, fix: impl Into<String>) {
        if self.problem.is_none() {
            self.problem = Some(Diagnostic::error(what, fix));
        }
    }

    /// Takes one argument, and its value from `rest` when it needs one.
    fn arg(&mut self, arg: &str, rest: &mut impl Iterator<Item = String>) {
        if !arg.starts_with('-') || arg == "-" {
            let fix = if arg == "config" {
                "put `config` first, as in `deras config validate --config deras.toml`"
            } else {
                SEE_HELP
            };
            self.fail(format!("unexpected argument `{}`", quoted(arg)), fix);
            return;
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag, Some(value)),
            None => (arg, None),
        };
        let Some(name) = long_name(flag) else {
            let flags = OPTIONS
                .iter()
                .filter_map(|spec| spec.flag)
                .chain(OTHER_FLAGS);
            let fix = suggest(flag, flags).map_or_else(
                || SEE_HELP.to_owned(),
                |known| format!("did you mean `{known}`?"),
            );
            self.fail(format!("unknown option `{}`", quoted(flag)), fix);
            return;
        };
        let repeatable = matches!(name, "--help" | "--version");
        if self.seen.contains(&name) && !repeatable {
            self.fail(format!("{name} is given more than once"), "give it once");
            return;
        }
        self.seen.push(name);
        if SWITCHES.contains(&flag) {
            if inline.is_some() {
                self.fail(
                    format!("{flag} takes no value"),
                    format!("write `{flag}` alone"),
                );
                return;
            }
            match name {
                "--effective" => self.effective = true,
                "--quiet" => self.quiet = true,
                "--help" => self.info = Some(Command::Help),
                _ => {
                    self.info.get_or_insert(Command::Version);
                }
            }
            return;
        }
        let Some(value) = inline.map(str::to_owned).or_else(|| rest.next()) else {
            let metavar = match name {
                "--config" => "PATH",
                "--color" => "WHEN",
                "--output" => "FORMAT",
                _ => by_flag(name).map_or("VALUE", |spec| spec.metavar),
            };
            self.fail(
                format!("{flag} needs a value"),
                format!("write `{flag} {metavar}` or `{flag}={metavar}`"),
            );
            return;
        };
        match name {
            "--config" => self.config = Some(PathBuf::from(value)),
            "--color" => match ColorChoice::parse(&value) {
                Some(choice) => self.color = Some(choice),
                None => self.fail(
                    format!("--color `{}` is not accepted", quoted(&value)),
                    format!("set it to {}", ColorChoice::EXPECTED),
                ),
            },
            "--output" => match Format::parse(&value) {
                Some(format) => self.output = Some(format),
                None => self.fail(
                    format!("--output `{}` is not accepted", quoted(&value)),
                    format!("set it to {}", Format::EXPECTED),
                ),
            },
            // Option values are checked with the rest of the configuration.
            _ => {
                if let Some(spec) = by_flag(name) {
                    self.flags.push((spec, value));
                }
            }
        }
    }

    fn finish(self, command: Command) -> Result<Args, Rejected> {
        let color = self.color.unwrap_or_default();
        let command = if let Some(info) = self.info {
            info
        } else if let Command::Show { .. } = command {
            Command::Show {
                effective: self.effective,
            }
        } else {
            command
        };
        let args = Args {
            command,
            config: self.config,
            flags: self.flags,
            color,
            output: self.output.unwrap_or_default(),
            quiet: self.quiet,
        };
        if matches!(command, Command::Help | Command::Version) {
            return Ok(args);
        }
        let problem = self
            .problem
            .or_else(|| check(&args, self.effective, self.output.is_some()));
        match problem {
            Some(problem) => Err(Rejected { problem, color }),
            None => Ok(args),
        }
    }
}

/// The long name of a known flag, or `None` for an unknown one.
fn long_name(flag: &str) -> Option<&'static str> {
    match flag {
        "-q" => Some("--quiet"),
        "-h" => Some("--help"),
        "-V" => Some("--version"),
        _ => OTHER_FLAGS
            .into_iter()
            .find(|known| *known == flag)
            .or_else(|| by_flag(flag).and_then(|spec| spec.flag)),
    }
}

/// Checks that each flag goes with the command it was given to.
fn check(args: &Args, effective: bool, output: bool) -> Option<Diagnostic> {
    let command = args.command;
    let misplaced = |flag: &str, belongs: &str, fix: &str| {
        Some(Diagnostic::error(
            format!("{flag} goes with {belongs}, not `{}`", command.name()),
            fix,
        ))
    };
    if effective && !matches!(command, Command::Show { .. }) {
        return misplaced(
            "--effective",
            "`config show`",
            "remove it, or run `deras config show --effective`",
        );
    }
    if output && !matches!(command, Command::Validate | Command::Show { .. }) {
        return misplaced(
            "--output",
            "`config validate` and `config show`",
            "remove it",
        );
    }
    if args.quiet && command != Command::Validate {
        return misplaced("--quiet", "`config validate`", "remove it");
    }
    if args.quiet && args.output == Format::Json {
        return Some(Diagnostic::error(
            "--quiet and --output json cannot be used together",
            "remove --quiet: JSON output holds only the result",
        ));
    }
    if command == Command::Reference && (args.config.is_some() || !args.flags.is_empty()) {
        return Some(Diagnostic::error(
            "`config reference` takes no configuration options",
            "remove them: the reference is the same for every configuration",
        ));
    }
    None
}

/// `text` cut to 60 characters, for quoting a user's input back, with its
/// control characters escaped so the message stays on one line.
fn quoted(text: &str) -> String {
    quote_back(text, 60)
}

/// The help text, with one line per option flag from the configuration table.
pub(crate) fn usage(painter: Painter) -> String {
    let heading = |text| painter.paint(Style::Heading, text);
    let mut out = String::from(
        "Runs a Deras node, or checks and prints its configuration without starting it.\n\n",
    );
    let _ = writeln!(out, "{}", heading("Usage:"));
    let mut forms = Table::new().style(0, Style::Literal);
    for form in [
        "deras start [options]",
        "deras config validate [options]",
        "deras config show [--effective] [options]",
        "deras config reference",
    ] {
        forms.row([form]);
    }
    out.push_str(&forms.render(painter, 2));

    let _ = writeln!(out, "\n{}", heading("Examples:"));
    let mut examples = Table::new().style(0, Style::Literal);
    for (command, what) in [
        ("deras start --data-dir /var/lib/deras", "start a node"),
        (
            "deras config validate --config deras.toml",
            "check without starting",
        ),
        ("deras config show --effective", "list values and sources"),
    ] {
        examples.row([command, what]);
    }
    out.push_str(&examples.render(painter, 2));

    let _ = writeln!(out, "\n{}", heading("Options:"));
    let mut options = Table::new().style(0, Style::Literal);
    options.row([
        "--config PATH",
        "TOML configuration file (also DERAS_CONFIG)",
    ]);
    for spec in &OPTIONS {
        if let Some(flag) = spec.flag {
            options.row([
                format!("{flag} {}", spec.metavar),
                format!("{} ({})", spec.help, spec.key),
            ]);
        }
    }
    for (flag, what) in [
        (
            "--effective",
            "with config show: every option and its source",
        ),
        (
            "--output FORMAT",
            "text or json, for config validate and show",
        ),
        (
            "-q, --quiet",
            "with config validate: print nothing when valid",
        ),
        ("--color WHEN", "auto, always, or never (default auto)"),
        ("-h, --help", "print this text"),
        ("-V, --version", "print the version"),
    ] {
        options.row([flag, what]);
    }
    out.push_str(&options.render(painter, 2));
    out.push_str(
        "\nEvery option can also be set in the file and by a DERAS_* environment variable.\n\
         A flag overrides the environment, which overrides the file.\n\
         Color is off when NO_COLOR is set or output is not a terminal.\n",
    );

    let _ = writeln!(out, "\n{}", heading("Exit status:"));
    let mut statuses = Table::new();
    for exit in Exit::ALL {
        statuses.row([exit.code().to_string(), exit.meaning().to_owned()]);
    }
    out.push_str(&statuses.render(painter, 2));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, Rejected> {
        Args::parse(args.iter().map(|s| (*s).to_owned()))
    }

    fn flags(args: &Args) -> Vec<(&'static str, &str)> {
        args.flags
            .iter()
            .map(|(s, v)| (s.key, v.as_str()))
            .collect()
    }

    fn command(args: &[&str]) -> Command {
        match parse(args) {
            Ok(args) => args.command,
            Err(rejected) => panic!("rejected: {rejected:?}"),
        }
    }

    /// The problem as the user sees it, without color.
    fn error(args: &[&str]) -> String {
        match parse(args) {
            Ok(args) => panic!("parsed: {args:?}"),
            Err(rejected) => rejected.problem.render(Painter::PLAIN),
        }
    }

    #[test]
    fn runs_the_node_by_default() {
        let args = parse(&[]).unwrap();
        assert_eq!(args.command, Command::Run);
        assert_eq!(command(&["start"]), Command::Run);
        assert!(error(&["start", "start"]).contains("unexpected argument `start`"));
        assert_eq!(args.config, None);
        assert!(args.flags.is_empty());
        assert_eq!(args.color, ColorChoice::Auto);
        assert_eq!(args.output, Format::Text);
        assert!(!args.quiet);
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
            "--color=never",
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
        assert_eq!(args.color, ColorChoice::Never);
        // Values are checked with the rest of the configuration, not here.
        assert_eq!(
            flags(&parse(&["--shards", "zero"]).unwrap()),
            [("runtime.shards", "zero")]
        );
        assert_eq!(
            flags(&parse(&["--data-dir=a=b"]).unwrap()),
            [("data_dir", "a=b")]
        );
        // A value may look like a flag.
        assert_eq!(
            flags(&parse(&["--data-dir", "--help"]).unwrap()),
            [("data_dir", "--help")]
        );
    }

    #[test]
    fn config_commands() {
        assert_eq!(command(&["config", "validate"]), Command::Validate);
        assert_eq!(
            command(&["config", "show"]),
            Command::Show { effective: false }
        );
        assert_eq!(
            command(&["config", "show", "--shards", "2", "--effective"]),
            Command::Show { effective: true }
        );
        assert_eq!(command(&["config", "reference"]), Command::Reference);
        assert_eq!(
            command(&["config", "reference", "--color", "always"]),
            Command::Reference
        );
        let validate = parse(&["config", "validate", "--config", "x.toml"]).unwrap();
        assert_eq!(validate.config, Some(PathBuf::from("x.toml")));
    }

    #[test]
    fn output_and_quiet() {
        let args = parse(&["config", "validate", "--output", "json"]).unwrap();
        assert_eq!(args.output, Format::Json);
        let args = parse(&["config", "show", "--effective", "--output=json"]).unwrap();
        assert_eq!(args.output, Format::Json);
        assert_eq!(args.command, Command::Show { effective: true });
        assert!(parse(&["config", "validate", "-q"]).unwrap().quiet);
        let args = parse(&["config", "validate", "--quiet", "--output", "text"]).unwrap();
        assert!(args.quiet);
    }

    #[test]
    fn help_and_version_win_over_a_broken_line() {
        assert_eq!(command(&["--help"]), Command::Help);
        assert_eq!(command(&["config", "show", "-h"]), Command::Help);
        assert_eq!(command(&["-V"]), Command::Version);
        assert_eq!(command(&["--shards", "2", "--version"]), Command::Version);
        assert_eq!(command(&["--bogus", "--help"]), Command::Help);
        assert_eq!(command(&["config", "edit", "-h"]), Command::Help);
        assert_eq!(command(&["--version", "--shards"]), Command::Version);
        assert_eq!(command(&["--help", "--help"]), Command::Help);
        assert_eq!(command(&["-V", "-h"]), Command::Help);
    }

    #[test]
    fn color_is_kept_for_the_error() {
        let rejected = parse(&["--bogus", "--color", "always"]).unwrap_err();
        assert_eq!(rejected.color, ColorChoice::Always);
        let rejected = parse(&["--color", "never", "serve"]).unwrap_err();
        assert_eq!(rejected.color, ColorChoice::Never);
        let rejected = parse(&["--color", "sometimes"]).unwrap_err();
        assert_eq!(rejected.color, ColorChoice::Auto);
    }

    #[test]
    fn rejects_bad_command_lines_with_a_fix() {
        insta::assert_snapshot!(error(&["--shards"]), @"
        error: --shards needs a value
          fix: write `--shards N` or `--shards=N`
        ");
        insta::assert_snapshot!(error(&["--config"]), @"
        error: --config needs a value
          fix: write `--config PATH` or `--config=PATH`
        ");
        insta::assert_snapshot!(error(&["--color"]), @"
        error: --color needs a value
          fix: write `--color WHEN` or `--color=WHEN`
        ");
        insta::assert_snapshot!(error(&["config", "show", "--output"]), @"
        error: --output needs a value
          fix: write `--output FORMAT` or `--output=FORMAT`
        ");
        insta::assert_snapshot!(error(&["--shrads", "4"]), @"
        error: unknown option `--shrads`
          fix: did you mean `--shards`?
        ");
        insta::assert_snapshot!(error(&["--bogus=1"]), @"
        error: unknown option `--bogus`
          fix: run `deras start --help` to see every command and option
        ");
        insta::assert_snapshot!(error(&["-x"]), @"
        error: unknown option `-x`
          fix: run `deras start --help` to see every command and option
        ");
        insta::assert_snapshot!(error(&["serve"]), @"
        error: unexpected argument `serve`
          fix: run `deras start --help` to see every command and option
        ");
        insta::assert_snapshot!(error(&["--shards", "1", "--shards=2"]), @"
        error: --shards is given more than once
          fix: give it once
        ");
        insta::assert_snapshot!(error(&["--config", "a", "--config", "b"]), @"
        error: --config is given more than once
          fix: give it once
        ");
        insta::assert_snapshot!(error(&["-q", "--quiet"]), @"
        error: --quiet is given more than once
          fix: give it once
        ");
        insta::assert_snapshot!(error(&["--effective"]), @"
        error: --effective goes with `config show`, not `start`
          fix: remove it, or run `deras config show --effective`
        ");
        insta::assert_snapshot!(error(&["config", "validate", "--effective"]), @"
        error: --effective goes with `config show`, not `config validate`
          fix: remove it, or run `deras config show --effective`
        ");
        insta::assert_snapshot!(error(&["config"]), @"
        error: `config` needs a command
          fix: use `config validate`, `config show`, or `config reference`
        ");
        insta::assert_snapshot!(error(&["config", "shwo"]), @"
        error: unknown command `config shwo`
          fix: did you mean `config show`?
        ");
        insta::assert_snapshot!(error(&["config", "edit"]), @"
        error: unknown command `config edit`
          fix: use `config validate`, `config show`, or `config reference`
        ");
        insta::assert_snapshot!(error(&["config", "reference", "--shards", "2"]), @"
        error: `config reference` takes no configuration options
          fix: remove them: the reference is the same for every configuration
        ");
        insta::assert_snapshot!(error(&["config", "reference", "--config", "x"]), @"
        error: `config reference` takes no configuration options
          fix: remove them: the reference is the same for every configuration
        ");
        insta::assert_snapshot!(error(&["--shards", "2", "config"]), @"
        error: unexpected argument `config`
          fix: put `config` first, as in `deras config validate --config deras.toml`
        ");
        insta::assert_snapshot!(error(&["--output", "json"]), @"
        error: --output goes with `config validate` and `config show`, not `start`
          fix: remove it
        ");
        insta::assert_snapshot!(error(&["config", "show", "--output", "yaml"]), @"
        error: --output `yaml` is not accepted
          fix: set it to `text` or `json`
        ");
        insta::assert_snapshot!(error(&["--color", "yes"]), @"
        error: --color `yes` is not accepted
          fix: set it to `auto`, `always`, or `never`
        ");
        insta::assert_snapshot!(error(&["config", "show", "-q"]), @"
        error: --quiet goes with `config validate`, not `config show`
          fix: remove it
        ");
        insta::assert_snapshot!(error(&["config", "validate", "-q", "--output", "json"]), @"
        error: --quiet and --output json cannot be used together
          fix: remove --quiet: JSON output holds only the result
        ");
        insta::assert_snapshot!(error(&["config", "show", "--effective=yes"]), @"
        error: --effective takes no value
          fix: write `--effective` alone
        ");
    }

    #[test]
    fn the_first_problem_is_reported() {
        insta::assert_snapshot!(error(&["--bogus", "1", "serve"]), @"
        error: unknown option `--bogus`
          fix: run `deras start --help` to see every command and option
        ");
    }

    #[test]
    fn long_input_is_cut_when_quoted() {
        let long = format!("--{}", "x".repeat(200));
        let text = error(&[&long]);
        let start = format!("error: unknown option `--{}...`", "x".repeat(58));
        assert!(text.starts_with(&start), "{text}");
    }

    /// #137, found by the `config` fuzz target: an argument with a line
    /// break or an escape sequence is quoted back on one line.
    #[test]
    fn quoted_input_stays_on_one_line() {
        let text = error(&["--x\n\u{1b}[2Jy"]);
        assert_eq!(
            text.lines().next(),
            Some("error: unknown option `--x\\n\\u{1b}[2Jy`")
        );
        let text = error(&["--color", &"\u{1b}".repeat(20)]);
        assert!(
            text.starts_with(&format!(
                "error: --color `{}...` is not accepted",
                "\\u{1b}".repeat(10)
            )),
            "{text}"
        );
    }

    #[test]
    fn usage_lists_every_flag() {
        insta::assert_snapshot!(usage(Painter::PLAIN), @"
        Runs a Deras node, or checks and prints its configuration without starting it.

        Usage:
          deras start [options]
          deras config validate [options]
          deras config show [--effective] [options]
          deras config reference

        Examples:
          deras start --data-dir /var/lib/deras      start a node
          deras config validate --config deras.toml  check without starting
          deras config show --effective              list values and sources

        Options:
          --config PATH       TOML configuration file (also DERAS_CONFIG)
          --data-dir PATH     directory for the node's data (data_dir)
          --listen ADDR       native protocol address every shard shares (listen.native)
          --shards N          number of shards, or auto (runtime.shards)
          --driver NAME       I/O driver: auto, io_uring, or polling (runtime.driver)
          --drain-timeout MS  SIGTERM drain time (runtime.drain_timeout_ms)
          --effective         with config show: every option and its source
          --output FORMAT     text or json, for config validate and show
          -q, --quiet         with config validate: print nothing when valid
          --color WHEN        auto, always, or never (default auto)
          -h, --help          print this text
          -V, --version       print the version

        Every option can also be set in the file and by a DERAS_* environment variable.
        A flag overrides the environment, which overrides the file.
        Color is off when NO_COLOR is set or output is not a terminal.

        Exit status:
          0   success
          1   the command or the node failed; stderr says why
          2   the command line is wrong; nothing was done
          78  the configuration is invalid; nothing was started and no data was touched
        ");
    }

    #[test]
    fn usage_in_color_only_adds_codes() {
        let colored = usage(Painter::new(true));
        assert!(colored.contains("\u{1b}[1;4mUsage:\u{1b}[0m"), "{colored}");
        assert!(
            colored.contains("\u{1b}[1m--shards N\u{1b}[0m"),
            "{colored}"
        );
        let mut plain = colored.clone();
        for code in ["\u{1b}[1;4m", "\u{1b}[1m", "\u{1b}[0m"] {
            plain = plain.replace(code, "");
        }
        assert_eq!(plain, usage(Painter::PLAIN));
    }
}
