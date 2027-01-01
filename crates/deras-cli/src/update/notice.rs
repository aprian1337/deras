// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The line that tells a person at a terminal of a newer release, after the
//! command they ran.

use std::io::IsTerminal as _;
use std::sync::mpsc::{Receiver, sync_channel};
use std::thread;
use std::time::Duration;

use deras_term::{Painter, Style};
use jiff::Timestamp;

use super::fetch::Source;
use super::state::State;
use super::{check, current, kind, trust};
use crate::cli::Command;
use crate::out::Out;

/// How long a command that is done waits for a check that is not.
const PATIENCE: Duration = Duration::from_millis(500);
/// Turns the check off.
const OFF: &str = "DERAS_NO_UPDATE_CHECK";

/// A check that runs beside a command, or what the last one found.
#[derive(Debug)]
pub(crate) enum Notice {
    /// Nobody would read it.
    Unwanted,
    Known(State),
    Checking(Receiver<State>),
}

impl Notice {
    /// Starts looking, if a person is there to tell and it is a day since
    /// the last look.
    pub(crate) fn start(command: &Command, out: Out) -> Self {
        let own = matches!(
            command,
            Command::Version(_) | Command::Upgrade(_) | Command::Reference
        );
        let terminals = [
            std::io::stdout().is_terminal(),
            std::io::stderr().is_terminal(),
        ];
        let person = terminals == [true; 2] && !own && !out.is_quiet() && !out.is_json();
        if !person || !allowed(|name| std::env::var(name).ok()) || trust().is_empty() {
            return Self::Unwanted;
        }
        let state = State::load();
        if !state.is_due(Timestamp::now()) {
            return Self::Known(state);
        }
        let (found, checking) = sync_channel(1);
        let spawned = thread::Builder::new()
            .name("update-check".into())
            .spawn(move || {
                let mut state = state;
                // Whatever is wrong with the list, this is not the time to
                // say so: `deras version --check` does.
                if check(&Source::from_env(), &trust(), &mut state, Timestamp::now()).is_ok() {
                    state.save();
                }
                let _ = found.send(state);
            });
        spawned.map_or(Self::Unwanted, |_| Self::Checking(checking))
    }

    /// Says what was found.
    pub(crate) fn finish(self, out: Out) {
        let state = match self {
            Self::Unwanted => return,
            Self::Known(state) => state,
            Self::Checking(checking) => match checking.recv_timeout(PATIENCE) {
                Ok(state) => state,
                // The next command asks again.
                Err(_) => return,
            },
        };
        out.note(|painter| line(&state, painter));
    }
}

/// Whether the person has not turned checks off, and this is no CI run.
pub(super) fn allowed(var: impl Fn(&str) -> Option<String>) -> bool {
    let set = |name| var(name).is_some_and(|value| !value.is_empty() && value != "0");
    !set(OFF) && !set("CI")
}

/// The notice, or nothing if there is no newer release.
pub(super) fn line(state: &State, painter: Painter) -> String {
    // What was found before an upgrade may not be newer any more.
    let newer = state.newer.as_ref().filter(|n| n.version > current());
    newer.map_or_else(String::new, |newer| {
        format!(
            "deras {} is available{}. Run {} to update, or read the release notes: {}\n",
            newer.version,
            kind(newer.severity),
            painter.paint(Style::Literal, "deras upgrade"),
            painter.plain(&newer.notes)
        )
    })
}
