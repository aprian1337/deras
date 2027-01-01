// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Where a command's output goes (docs/terminal-output.md).

use deras_term::{
    ColorEnv, Diagnostic, Exit, Format, Painter, Terminal, write_stderr, write_stdout,
};

use crate::cli::Global;

/// Writes results to stdout and everything else to stderr.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Out {
    pub(crate) terminal: Terminal,
    pub(crate) format: Format,
    quiet: bool,
}

/// How a command ends when it does not end well.
#[derive(Debug)]
pub(crate) enum Failed {
    /// Something to tell the person, and the exit status.
    Problem(Diagnostic, Exit),
    /// Everything was said already.
    Silent(Exit),
}

/// What a command gives back.
pub(crate) type Outcome = Result<(), Failed>;

impl Failed {
    pub(crate) fn new(what: impl Into<String>, fix: impl Into<String>) -> Self {
        Self::Problem(Diagnostic::error(what, fix), Exit::Failure)
    }

    pub(crate) fn usage(what: impl Into<String>, fix: impl Into<String>) -> Self {
        Self::Problem(Diagnostic::error(what, fix), Exit::Usage)
    }
}

impl Out {
    pub(crate) fn new(global: Global) -> Self {
        Self {
            terminal: Terminal::detect(global.color, &ColorEnv::from_process()),
            format: global.output,
            quiet: global.quiet,
        }
    }

    pub(crate) fn is_json(self) -> bool {
        self.format == Format::Json
    }

    pub(crate) const fn is_quiet(self) -> bool {
        self.quiet
    }

    /// How to write text to stdout.
    pub(crate) const fn painter(self) -> Painter {
        self.terminal.stdout
    }

    /// The result of the command.
    #[expect(clippy::unused_self, reason = "every output goes through here")]
    pub(crate) fn result(self, text: &str) -> Outcome {
        write_stdout(text).map_err(|_| Failed::Silent(Exit::Failure))
    }

    /// What helps a person and not a script: how it went, and what to run
    /// next.
    pub(crate) fn note(self, text: impl FnOnce(Painter) -> String) {
        if !self.quiet && !self.is_json() {
            write_stderr(&text(self.terminal.stderr));
        }
    }

    pub(crate) fn warn(self, warning: &Diagnostic) {
        write_stderr(&warning.render(self.terminal.stderr));
    }

    /// Reports how the command ended.
    pub(crate) fn end(self, outcome: Outcome) -> Exit {
        match outcome {
            Ok(()) => Exit::Success,
            Err(Failed::Silent(exit)) => exit,
            Err(Failed::Problem(problem, exit)) => {
                write_stderr(&problem.render(self.terminal.stderr));
                exit
            }
        }
    }
}
