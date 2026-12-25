// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Newer releases (PLAN 18.3, ADR 0015): `deras version --check`,
//! `deras upgrade`, and the one line a person sees after a command.
//!
//! The only request is a `GET` of the release list, with the version of this
//! program as the `User-Agent` and nothing else about the machine or the
//! person. `DERAS_NO_UPDATE_CHECK=1` turns it off, and `DERAS_UPDATE_URL`
//! names a mirror or a file.

mod fetch;
mod install;
mod notice;
mod state;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;

use deras_release::{Age, Manifest, ManifestError, Release, Severity, Trust, Version};
use deras_term::json::document;
use deras_term::{Diagnostic, Exit, Painter, Style};
use jiff::Timestamp;

pub(crate) use install::upgrade;
pub(crate) use notice::Notice;

use crate::cli;
use crate::out::{Failed, Out, Outcome};
use fetch::Source;
use state::State;

/// Where the list is, unless `DERAS_UPDATE_URL` names another place.
const HOME: &str = "https://deras.aprian1337.dev/releases.json";
/// The channel this program follows.
const CHANNEL: &str = "stable";

/// The keys this build trusts. The tests bring their own, which a release
/// does not listen to.
fn trust() -> Trust {
    let keys = include_str!("../../release-keys.txt");
    let test = std::env::var("DERAS_TEST_RELEASE_KEYS").ok();
    let test = test.filter(|_| cfg!(debug_assertions));
    Trust::from_lines(test.as_deref().unwrap_or(keys)).unwrap_or_default()
}

/// The version of this program.
fn current() -> Version {
    env!("CARGO_PKG_VERSION")
        .parse()
        .unwrap_or_else(|_| unreachable_version())
}

/// Cargo's versions have three numbers, and this workspace's no more.
fn unreachable_version() -> Version {
    // Older than any release, so a check still offers the newest.
    match "0.0.0".parse() {
        Ok(version) => version,
        Err(_) => unreachable_version(),
    }
}

/// What the release list says to this program.
#[derive(Debug)]
struct Checked {
    manifest: Manifest,
    age: Age,
}

/// Gets the list, and checks its signature and that it is not older than
/// one seen before.
fn check(
    source: &Source,
    trust: &Trust,
    state: &mut State,
    now: Timestamp,
) -> Result<Checked, Failed> {
    let text = source.manifest().map_err(|message| {
        Failed::new(
            format!("cannot get the release list from {source}: {message}"),
            "check the connection, or name a mirror with DERAS_UPDATE_URL",
        )
    })?;
    let refuse = |error: &ManifestError| {
        let fix = match error {
            ManifestError::NoKeys => {
                "install a release: https://deras.aprian1337.dev/docs/get-started/self-hosting/"
            }
            ManifestError::Rollback { .. } => {
                "whoever serves the list may be holding releases back; try again later, or name \
                 another place with DERAS_UPDATE_URL"
            }
            _ => "check that DERAS_UPDATE_URL names a Deras release list, or unset it",
        };
        Failed::new(
            format!("the release list from {source} is not used: {error}"),
            fix,
        )
    };
    let manifest = deras_release::open(&text, trust).map_err(|e| refuse(&e))?;
    let age = manifest
        .check_age(state.serial, now)
        .map_err(|e| refuse(&e))?;
    state.saw(&manifest, current(), now);
    Ok(Checked { manifest, age })
}

/// `deras version`.
pub(crate) fn version(args: &cli::Version, out: Out) -> Outcome {
    if !args.check {
        if out.is_json() {
            return out.result(&document("version", 1, |doc| {
                doc.str("version", env!("CARGO_PKG_VERSION"));
            }));
        }
        return out.result(&format!("deras {}\n", env!("CARGO_PKG_VERSION")));
    }
    let mut state = State::load();
    let checked = check(&Source::from_env(), &trust(), &mut state, Timestamp::now())?;
    state.save();
    if checked.age == Age::Expired {
        out.warn(&expired(&checked.manifest));
    }
    let report = Answer::new(&checked.manifest, current(), &today());
    out.result(&if out.is_json() {
        report.json()
    } else {
        report.text(out.painter())
    })
}

fn expired(manifest: &Manifest) -> Diagnostic {
    Diagnostic::warning(
        format!(
            "the release list should have been replaced by {}; newer releases may be missing \
             from it",
            manifest.expires.strftime("%Y-%m-%d")
        ),
        "check https://github.com/aprian1337/deras/releases, or name another place with \
         DERAS_UPDATE_URL",
    )
}

/// Today in UTC, as the manifest writes days.
fn today() -> String {
    Timestamp::now().strftime("%Y-%m-%d").to_string()
}

/// How this version stands against the newest one.
#[derive(Debug)]
struct Answer<'a> {
    current: Version,
    latest: Option<&'a Release>,
    /// What the releases since matter, if there are any.
    severity: Option<Severity>,
    /// The last day of support for this version, if it is known.
    supported_until: Option<&'a str>,
    /// Whether that day has passed; `None` if the version is not a release.
    supported: Option<bool>,
}

impl<'a> Answer<'a> {
    fn new(manifest: &'a Manifest, current: Version, today: &str) -> Self {
        let own = manifest.release(current);
        let until = own.and_then(|release| release.supported_until.as_deref());
        Self {
            current,
            latest: manifest.latest(CHANNEL),
            severity: manifest.severity_since(current, CHANNEL),
            supported_until: until,
            // Days are written so that text sorts like time.
            supported: own.map(|_| until.is_none_or(|until| today <= until)),
        }
    }

    fn json(&self) -> String {
        document("version_check", 1, |doc| {
            doc.str("version", &self.current.to_string());
            let latest = self.latest.map(|release| release.version.to_string());
            doc.opt_str("latest", latest.as_deref());
            doc.bool("update_available", self.severity.is_some());
            doc.opt_str("severity", self.severity.map(Severity::name));
            match self.supported {
                Some(supported) => doc.bool("supported", supported),
                None => doc.null("supported"),
            }
            doc.opt_str("supported_until", self.supported_until);
            doc.opt_str("summary", self.latest.map(|r| r.summary.as_str()));
            doc.opt_str("notes", self.latest.map(|r| r.notes.as_str()));
        })
    }

    fn text(&self, painter: Painter) -> String {
        let support = match (self.supported, self.supported_until) {
            (Some(true), Some(until)) => format!(", supported until {}", painter.plain(until)),
            (Some(false), Some(until)) => {
                let late = format!("no longer supported since {until}");
                format!(", {}", painter.paint(Style::Warning, &late))
            }
            (Some(_), None) => String::new(),
            (None, _) => ", which is not a release".to_owned(),
        };
        let mut text = format!("deras {}{support}\n", self.current);
        let (Some(severity), Some(latest)) = (self.severity, self.latest) else {
            text.push_str("there is no newer release\n");
            return text;
        };
        let _ = writeln!(
            text,
            "{} is available{}: {}\n  {} installs it; what changed: {}",
            painter.paint(Style::Literal, &format!("deras {}", latest.version)),
            kind(severity),
            painter.plain(&latest.summary),
            painter.paint(Style::Literal, "deras upgrade"),
            painter.plain(&latest.notes)
        );
        text
    }
}

/// What a person should know about an update before its summary.
const fn kind(severity: Severity) -> &'static str {
    match severity {
        Severity::Security => " (security fix)",
        Severity::DataLoss => " (fixes data loss)",
        _ => "",
    }
}

/// A failure that already said everything, for commands that only wrap
/// another program.
const fn silent() -> Failed {
    Failed::Silent(Exit::Failure)
}
