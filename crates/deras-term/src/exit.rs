// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The exit statuses every Deras binary uses.

use std::process::ExitCode;

/// Why a Deras command exited. One table for every binary, so a script or a
/// supervisor can act on the status without knowing which command ran.
///
/// A status is never reused or renumbered. A new one gets the next free code
/// that does not clash with sysexits.h, with shells (126 and up), or with
/// the existing ones, and a line in the generated reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Exit {
    /// It did what it was asked.
    Success,
    /// It failed; stderr says why.
    Failure,
    /// The command line could not be parsed. Nothing was done.
    Usage,
    /// The configuration is invalid (`EX_CONFIG` in sysexits.h). Nothing was
    /// started and no data was touched, so a supervisor can tell it from a
    /// crash and stop restarting.
    Config,
}

impl Exit {
    /// Every status, in the order of their codes.
    pub const ALL: [Self; 4] = [Self::Success, Self::Failure, Self::Usage, Self::Config];

    /// The status code.
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Success => 0,
            Self::Failure => 1,
            Self::Usage => 2,
            Self::Config => 78,
        }
    }

    /// What the status means, as the reference and help text say it.
    #[must_use]
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "the command or the node failed; stderr says why",
            Self::Usage => "the command line is wrong; nothing was done",
            Self::Config => {
                "the configuration is invalid; nothing was started and no data was touched"
            }
        }
    }
}

impl From<Exit> for ExitCode {
    fn from(exit: Exit) -> Self {
        Self::from(exit.code())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_fixed() {
        let codes: Vec<u8> = Exit::ALL.iter().map(|e| e.code()).collect();
        assert_eq!(codes, [0, 1, 2, 78]);
    }

    #[test]
    fn every_status_is_listed_once_in_order_with_a_meaning() {
        for pair in Exit::ALL.windows(2) {
            assert!(pair[0].code() < pair[1].code());
        }
        for exit in Exit::ALL {
            assert_ne!(exit.meaning(), "");
            // Shells use 126 and up for their own failures and signals.
            assert!(exit.code() < 126);
            assert_eq!(ExitCode::from(exit), ExitCode::from(exit.code()));
        }
    }
}
