// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How every Deras command talks to a terminal.
//!
//! The rules are written down in `docs/terminal-output.md`; this crate is
//! the one implementation of them, so `deras-server`, the `deras` CLI,
//! `deras-bench`, `deras tune`, and `deras upgrade` look and behave like one
//! product:
//!
//! - Results go to stdout; progress, warnings, and errors go to stderr. With
//!   [`Format::Json`], stdout holds one JSON document per line and nothing else.
//! - Color is decided per stream by [`ColorEnv::wants_color`]: only on a
//!   terminal, never with `NO_COLOR`, `TERM=dumb`, or `--color never`. Color
//!   is never the only signal: every styled word reads the same without it.
//! - Problems are [`Diagnostic`]s, laid out by [`Report`] as `error: what`
//!   then `  fix: what to do`, warnings before errors, the summary last.
//! - Exit statuses come from one table, [`Exit`].
//! - Text from outside the program (paths, names, values) is shown with
//!   control characters escaped, so it cannot move the cursor, recolor the
//!   terminal, or forge a line of output.
//!
//! Nothing here allocates more than the text it writes, and nothing reads the
//! environment or the terminal except [`ColorEnv::from_process`] and
//! [`Terminal::detect`], which a command calls once at start.

mod color;
mod exit;
pub mod json;
mod reference;
mod report;
mod style;
mod table;

use std::io::{self, IsTerminal as _, Write as _};

pub use color::{ColorChoice, ColorEnv};
pub use exit::Exit;
pub use reference::page as reference_page;
pub use report::{Diagnostic, Report, Severity};
pub use style::{Painted, Painter, Style, sanitize};
pub use table::Table;

/// How a command writes its result to stdout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Format {
    /// Text for people. Its layout may change between releases.
    #[default]
    Text,
    /// One JSON document per line, with stable field names and a `schema`
    /// version. For scripts.
    Json,
}

impl Format {
    /// The values `--output` accepts, completing "set it to ...".
    pub const EXPECTED: &'static str = "`text` or `json`";

    /// Parses the value of `--output`.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "text" => Some(Self::Text),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

/// The painters for stdout and stderr, each decided on its own: output piped
/// into a file keeps no escape codes while errors on the terminal stay colored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Terminal {
    /// Paints what goes to stdout.
    pub stdout: Painter,
    /// Paints what goes to stderr.
    pub stderr: Painter,
}

impl Terminal {
    /// Neither stream colored.
    pub const PLAIN: Self = Self {
        stdout: Painter::PLAIN,
        stderr: Painter::PLAIN,
    };

    /// Decides color for both streams of this process.
    #[must_use]
    pub fn detect(choice: ColorChoice, env: &ColorEnv) -> Self {
        Self {
            stdout: Painter::new(env.wants_color(choice, io::stdout().is_terminal())),
            stderr: Painter::new(env.wants_color(choice, io::stderr().is_terminal())),
        }
    }
}

/// Writes `text` to stdout in one locked write and flushes it.
///
/// # Errors
///
/// A closed or full stdout is an error: whoever asked for the output did not
/// get it, so the command should exit with [`Exit::Failure`].
pub fn write_stdout(text: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(text.as_bytes())?;
    out.flush()
}

/// Writes `text` to stderr in one locked write. Errors are ignored: there is
/// nowhere left to report them.
pub fn write_stderr(text: &str) {
    let mut err = io::stderr().lock();
    let _ = err.write_all(text.as_bytes());
    let _ = err.flush();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        assert_eq!(Format::parse("text"), Some(Format::Text));
        assert_eq!(Format::parse("json"), Some(Format::Json));
        assert_eq!(Format::parse("JSON"), None);
        assert_eq!(Format::parse(""), None);
        assert_eq!(Format::default(), Format::Text);
    }

    #[test]
    fn plain_terminal_paints_nothing() {
        assert!(!Terminal::PLAIN.stdout.color());
        assert!(!Terminal::PLAIN.stderr.color());
    }

    #[test]
    fn never_colors_when_asked_not_to() {
        let env = ColorEnv::from_lookup(|_| None);
        assert_eq!(Terminal::detect(ColorChoice::Never, &env), Terminal::PLAIN);
    }
}
