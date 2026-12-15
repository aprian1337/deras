// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Problems and how they are laid out.

use std::fmt::Write as _;

use crate::style::{Painter, Style};

/// How bad a problem is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Severity {
    /// Worth fixing; the command went on.
    Warning,
    /// The command could not do what it was asked.
    Error,
}

impl Severity {
    /// The label a line starts with.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }

    const fn style(self) -> Style {
        match self {
            Self::Warning => Style::Warning,
            Self::Error => Style::Error,
        }
    }
}

/// One problem: what happened, and what to do about it.
///
/// `what` names the thing at fault and the value or limit involved, such as
/// "runtime.shards (flag --shards): `0` is not accepted". `fix` says what to
/// change, such as "set it to `auto` or a whole number from 1 to 1024". Every
/// problem has a fix, because a problem without one leaves the reader stuck.
/// Neither ever holds secrets or payload data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diagnostic {
    /// How bad it is.
    pub severity: Severity,
    /// What happened.
    pub what: String,
    /// What to do about it.
    pub fix: String,
}

impl Diagnostic {
    /// An error.
    #[must_use]
    pub fn error(what: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            severity: Severity::Error,
            what: what.into(),
            fix: fix.into(),
        }
    }

    /// A warning.
    #[must_use]
    pub fn warning(what: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            severity: Severity::Warning,
            what: what.into(),
            fix: fix.into(),
        }
    }

    /// The problem as text, ending in a line break:
    ///
    /// ```text
    /// error: runtime.shards (flag --shards): `0` is not accepted
    ///   fix: set it to `auto` or a whole number from 1 to 1024
    /// ```
    ///
    /// A line break inside `what` or `fix` starts a new line, indented so it
    /// lines up with the text above it.
    #[must_use]
    pub fn render(&self, painter: Painter) -> String {
        let mut out = String::with_capacity(self.what.len() + self.fix.len() + 32);
        self.write(&mut out, painter);
        out
    }

    fn write(&self, out: &mut String, painter: Painter) {
        let label = self.severity.label();
        let _ = write!(out, "{}: ", painter.paint(self.severity.style(), label));
        lines(out, painter, &self.what, label.len() + 2);
        let _ = write!(out, "  {}: ", painter.paint(Style::Fix, "fix"));
        lines(out, painter, &self.fix, "  fix: ".len());
    }
}

/// Writes `text` line by line, every line after the first indented by
/// `indent` spaces, each line escaped.
fn lines(out: &mut String, painter: Painter, text: &str, indent: usize) {
    for (i, line) in text.split('\n').enumerate() {
        if i > 0 {
            let _ = write!(out, "{:indent$}", "");
        }
        let _ = writeln!(out, "{}", painter.plain(line));
    }
}

/// Every problem a command found, and one closing line.
///
/// Warnings come first and errors last, so the most important problem is
/// next to the prompt when the command ends; within each, problems keep the
/// order they were found in. The summary says what the command did about
/// them, such as "the configuration is invalid (2 problems); nothing was
/// started".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    problems: Vec<Diagnostic>,
    summary: Option<String>,
}

impl Report {
    /// An empty report.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            problems: Vec::new(),
            summary: None,
        }
    }

    /// Adds a problem.
    pub fn push(&mut self, problem: Diagnostic) {
        self.problems.push(problem);
    }

    /// Sets the closing line.
    #[must_use]
    pub fn summary(mut self, summary: impl Into<String>) -> Self {
        self.summary = Some(summary.into());
        self
    }

    /// Whether any problem is an error.
    #[must_use]
    pub fn has_errors(&self) -> bool {
        self.problems
            .iter()
            .any(|problem| problem.severity == Severity::Error)
    }

    /// How many problems are errors.
    #[must_use]
    pub fn errors(&self) -> usize {
        self.problems
            .iter()
            .filter(|problem| problem.severity == Severity::Error)
            .count()
    }

    /// Whether there is nothing to show.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.problems.is_empty() && self.summary.is_none()
    }

    /// The report as text, ending in a line break, or empty.
    #[must_use]
    pub fn render(&self, painter: Painter) -> String {
        let mut out = String::new();
        for severity in [Severity::Warning, Severity::Error] {
            for problem in self.problems.iter().filter(|p| p.severity == severity) {
                problem.write(&mut out, painter);
            }
        }
        if let Some(summary) = &self.summary {
            let _ = writeln!(out, "{}", painter.paint(Style::Literal, summary));
        }
        out
    }
}

impl FromIterator<Diagnostic> for Report {
    fn from_iter<I: IntoIterator<Item = Diagnostic>>(iter: I) -> Self {
        Self {
            problems: iter.into_iter().collect(),
            summary: None,
        }
    }
}

impl Extend<Diagnostic> for Report {
    fn extend<I: IntoIterator<Item = Diagnostic>>(&mut self, iter: I) {
        self.problems.extend(iter);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const COLOR: Painter = Painter::new(true);

    fn sample() -> Report {
        let mut report: Report = [
            Diagnostic::error(
                "runtime.shards (deras.toml:3): `many` is not accepted",
                "set it to `auto` or a whole number from 1 to 1024",
            ),
            Diagnostic::warning(
                "DERAS_LISTEN is not a configuration option, so it is ignored",
                "rename it to DERAS_LISTEN_NATIVE, or unset it",
            ),
        ]
        .into_iter()
        .collect();
        report.push(Diagnostic::error(
            "runtime.driver (environment variable DERAS_RUNTIME_DRIVER): `uring` is not accepted",
            "set it to `auto`, `io_uring`, or `polling`",
        ));
        report.summary("the configuration is invalid (2 problems); nothing was started")
    }

    #[test]
    fn plain_report_puts_warnings_first_and_the_summary_last() {
        let report = sample();
        assert!(report.has_errors());
        assert_eq!(report.errors(), 2);
        insta::assert_snapshot!(report.render(Painter::PLAIN), @"
        warning: DERAS_LISTEN is not a configuration option, so it is ignored
          fix: rename it to DERAS_LISTEN_NATIVE, or unset it
        error: runtime.shards (deras.toml:3): `many` is not accepted
          fix: set it to `auto` or a whole number from 1 to 1024
        error: runtime.driver (environment variable DERAS_RUNTIME_DRIVER): `uring` is not accepted
          fix: set it to `auto`, `io_uring`, or `polling`
        the configuration is invalid (2 problems); nothing was started
        ");
    }

    #[test]
    fn colored_report_only_adds_codes() {
        let colored = sample().render(COLOR);
        insta::assert_snapshot!(colored.replace('\x1b', "\\e"), @r"
        \e[1;33mwarning\e[0m: DERAS_LISTEN is not a configuration option, so it is ignored
          \e[1;36mfix\e[0m: rename it to DERAS_LISTEN_NATIVE, or unset it
        \e[1;31merror\e[0m: runtime.shards (deras.toml:3): `many` is not accepted
          \e[1;36mfix\e[0m: set it to `auto` or a whole number from 1 to 1024
        \e[1;31merror\e[0m: runtime.driver (environment variable DERAS_RUNTIME_DRIVER): `uring` is not accepted
          \e[1;36mfix\e[0m: set it to `auto`, `io_uring`, or `polling`
        \e[1mthe configuration is invalid (2 problems); nothing was started\e[0m
        ");
        // Without the codes it is the plain report, word for word.
        let stripped = colored
            .replace("\x1b[0m", "")
            .replace("\x1b[1;33m", "")
            .replace("\x1b[1;36m", "")
            .replace("\x1b[1;31m", "")
            .replace("\x1b[1m", "");
        assert_eq!(stripped, sample().render(Painter::PLAIN));
    }

    #[test]
    fn line_breaks_are_indented_under_the_text() {
        let problem = Diagnostic::error("first\nsecond", "do this\nthen that");
        insta::assert_snapshot!(problem.render(Painter::PLAIN), @"
        error: first
               second
          fix: do this
               then that
        ");
        let warning = Diagnostic::warning("first\nsecond", "fix it");
        assert_eq!(
            warning.render(Painter::PLAIN),
            "warning: first\n         second\n  fix: fix it\n"
        );
    }

    #[test]
    fn outside_text_cannot_inject_codes_or_lines() {
        let problem = Diagnostic::error("cannot open \x1b[2Jevil\r", "check \u{202e}it");
        assert_eq!(
            problem.render(COLOR),
            "\x1b[1;31merror\x1b[0m: cannot open \\u{1b}[2Jevil\\r\n  \x1b[1;36mfix\x1b[0m: \
             check \\u{202e}it\n"
        );
    }

    #[test]
    fn empty_report_renders_nothing() {
        let report = Report::new();
        assert!(report.is_empty());
        assert!(!report.has_errors());
        assert_eq!(report.render(COLOR), "");
        let only_warning: Report = [Diagnostic::warning("w", "f")].into_iter().collect();
        assert!(!only_warning.has_errors());
        assert!(!only_warning.is_empty());
        assert!(!Report::new().summary("done").is_empty());
    }

    #[test]
    fn extend_keeps_order_within_a_severity() {
        let mut report = Report::new();
        report.extend([
            Diagnostic::error("b", "f"),
            Diagnostic::warning("a", "f"),
            Diagnostic::error("c", "f"),
        ]);
        let text = report.render(Painter::PLAIN);
        let firsts: Vec<_> = text.lines().filter(|l| !l.starts_with(' ')).collect();
        assert_eq!(firsts, ["warning: a", "error: b", "error: c"]);
    }

    #[test]
    fn severity_order_and_labels() {
        assert!(Severity::Warning < Severity::Error);
        assert_eq!(Severity::Warning.label(), "warning");
        assert_eq!(Severity::Error.label(), "error");
    }
}
