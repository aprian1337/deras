// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! When to color.
//!
//! The order follows no-color.org, which says a per-invocation flag overrides
//! `NO_COLOR`, and the `CLICOLOR` convention that cargo, ripgrep, and gh
//! honor, read through the `anstyle-query` rules: `CLICOLOR_FORCE` forces
//! color on, `CLICOLOR=0` turns it off. Where the two conventions disagree,
//! the person who opted out wins: `NO_COLOR` beats `CLICOLOR_FORCE`.

use std::ffi::{OsStr, OsString};

/// The `--color` flag.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ColorChoice {
    /// Color when the stream is a terminal and the environment allows it.
    #[default]
    Auto,
    /// Color even when piped, for example into `less -R`.
    Always,
    /// No color at all.
    Never,
}

impl ColorChoice {
    /// The values `--color` accepts, completing "set it to ...".
    pub const EXPECTED: &'static str = "`auto`, `always`, or `never`";

    /// Parses the value of `--color`.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "auto" => Some(Self::Auto),
            "always" => Some(Self::Always),
            "never" => Some(Self::Never),
            _ => None,
        }
    }
}

/// What the environment says about color, read once at start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColorEnv {
    verdict: Verdict,
}

/// The environment's answer, before the flag and the terminal are known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// `NO_COLOR`, `CLICOLOR=0`, or a `TERM` without escape codes.
    Off,
    /// `CLICOLOR_FORCE`: color even when piped.
    On,
    /// Color if the stream is a terminal.
    IfTerminal,
}

impl ColorEnv {
    /// Reads the variables of this process.
    #[must_use]
    pub fn from_process() -> Self {
        Self::from_lookup(|name| std::env::var_os(name))
    }

    /// Reads the variables through `lookup`, which returns a variable's value
    /// or `None` when it is not set. Tests pass a fixed environment here.
    ///
    /// In order: `NO_COLOR` set and not empty turns color off;
    /// `CLICOLOR_FORCE` set, not empty, and not `0` turns it on even when
    /// piped; `CLICOLOR=0` and a `TERM` that is unset, empty, or `dumb` turn
    /// it off; otherwise color follows the terminal.
    #[must_use]
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<OsString>) -> Self {
        let set = |name: &str| lookup(name).filter(|value| !value.is_empty());
        let verdict = if set("NO_COLOR").is_some() {
            Verdict::Off
        } else if set("CLICOLOR_FORCE").is_some_and(|value| value != OsStr::new("0")) {
            Verdict::On
        } else if lookup("CLICOLOR").is_some_and(|value| value == OsStr::new("0"))
            || set("TERM").is_none_or(|value| value == OsStr::new("dumb"))
        {
            Verdict::Off
        } else {
            Verdict::IfTerminal
        };
        Self { verdict }
    }

    /// Whether to color a stream, given the `--color` flag and whether that
    /// stream is a terminal. A flag other than `auto` wins over the
    /// environment, as no-color.org asks.
    #[must_use]
    pub const fn wants_color(&self, choice: ColorChoice, is_terminal: bool) -> bool {
        match (choice, self.verdict) {
            (ColorChoice::Always, _) | (ColorChoice::Auto, Verdict::On) => true,
            (ColorChoice::Never, _) | (ColorChoice::Auto, Verdict::Off) => false,
            (ColorChoice::Auto, Verdict::IfTerminal) => is_terminal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(vars: &[(&str, &str)]) -> ColorEnv {
        let vars: Vec<(String, OsString)> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).into()))
            .collect();
        ColorEnv::from_lookup(|name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone()))
    }

    const XTERM: (&str, &str) = ("TERM", "xterm-256color");

    #[test]
    fn auto_colors_a_terminal_only() {
        let env = env(&[XTERM]);
        assert!(env.wants_color(ColorChoice::Auto, true));
        assert!(!env.wants_color(ColorChoice::Auto, false));
    }

    #[test]
    fn the_flag_wins_over_everything() {
        for vars in [
            &[XTERM][..],
            &[("NO_COLOR", "1")],
            &[("TERM", "dumb")],
            &[("CLICOLOR_FORCE", "1")],
            &[],
        ] {
            let env = env(vars);
            for terminal in [true, false] {
                assert!(env.wants_color(ColorChoice::Always, terminal), "{vars:?}");
                assert!(!env.wants_color(ColorChoice::Never, terminal), "{vars:?}");
            }
        }
    }

    #[test]
    fn no_color_turns_auto_off_when_not_empty() {
        assert!(!env(&[XTERM, ("NO_COLOR", "1")]).wants_color(ColorChoice::Auto, true));
        // "Regardless of its value": even 0 and false mean no color.
        assert!(!env(&[XTERM, ("NO_COLOR", "0")]).wants_color(ColorChoice::Auto, true));
        assert!(!env(&[XTERM, ("NO_COLOR", "false")]).wants_color(ColorChoice::Auto, true));
        // An empty value is the same as unset.
        assert!(env(&[XTERM, ("NO_COLOR", "")]).wants_color(ColorChoice::Auto, true));
    }

    #[test]
    fn no_color_beats_clicolor_force() {
        let env = env(&[XTERM, ("NO_COLOR", "1"), ("CLICOLOR_FORCE", "1")]);
        assert!(!env.wants_color(ColorChoice::Auto, true));
    }

    #[test]
    fn clicolor_force_colors_a_pipe() {
        assert!(env(&[("CLICOLOR_FORCE", "1")]).wants_color(ColorChoice::Auto, false));
        assert!(
            env(&[("CLICOLOR_FORCE", "yes"), ("TERM", "dumb")])
                .wants_color(ColorChoice::Auto, false)
        );
        assert!(!env(&[("CLICOLOR_FORCE", "0")]).wants_color(ColorChoice::Auto, false));
        assert!(!env(&[("CLICOLOR_FORCE", "")]).wants_color(ColorChoice::Auto, false));
    }

    #[test]
    fn clicolor_zero_and_dumb_terminals_turn_auto_off() {
        assert!(!env(&[XTERM, ("CLICOLOR", "0")]).wants_color(ColorChoice::Auto, true));
        assert!(env(&[XTERM, ("CLICOLOR", "1")]).wants_color(ColorChoice::Auto, true));
        assert!(!env(&[("TERM", "dumb")]).wants_color(ColorChoice::Auto, true));
        assert!(!env(&[("TERM", "")]).wants_color(ColorChoice::Auto, true));
        assert!(!env(&[]).wants_color(ColorChoice::Auto, true));
    }

    #[test]
    fn parses_the_flag() {
        assert_eq!(ColorChoice::parse("auto"), Some(ColorChoice::Auto));
        assert_eq!(ColorChoice::parse("always"), Some(ColorChoice::Always));
        assert_eq!(ColorChoice::parse("never"), Some(ColorChoice::Never));
        assert_eq!(ColorChoice::parse("yes"), None);
        assert_eq!(ColorChoice::parse("Always"), None);
        assert_eq!(ColorChoice::default(), ColorChoice::Auto);
    }
}
