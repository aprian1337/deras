// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What this program remembers between two checks, in the user's state
//! directory. Losing it does no harm: the next check starts afresh.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::Duration;

use deras_release::{Manifest, Severity, Version};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

/// How often a command looks for a newer release by itself.
const EVERY: Duration = Duration::from_hours(24);

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct State {
    /// The highest serial of a release list seen: an older one is refused.
    #[serde(default)]
    pub(super) serial: u64,
    #[serde(default)]
    pub(super) checked_at: Option<Timestamp>,
    /// The newest release, if it is newer than what runs.
    #[serde(default)]
    pub(super) newer: Option<Newer>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Newer {
    pub(super) version: Version,
    pub(super) severity: Severity,
    pub(super) notes: String,
}

impl State {
    pub(super) fn load() -> Self {
        path(|name| std::env::var_os(name))
            .and_then(|path| std::fs::read(path).ok())
            .and_then(|text| serde_json::from_slice(&text).ok())
            .unwrap_or_default()
    }

    /// Written to a new file that takes the old one's place, so two commands
    /// at once leave one of the two.
    pub(super) fn save(&self) {
        let Some(path) = path(|name| std::env::var_os(name)) else {
            return;
        };
        let save = || -> std::io::Result<()> {
            let directory = path.parent().unwrap_or(&path);
            std::fs::create_dir_all(directory)?;
            let mut file = tempfile::NamedTempFile::new_in(directory)?;
            serde_json::to_writer(&mut file, self)?;
            file.persist(&path)?;
            Ok(())
        };
        // A read-only home only means that the next command checks again.
        let _ = save();
    }

    pub(super) fn is_due(&self, now: Timestamp) -> bool {
        self.checked_at.is_none_or(|at| {
            // A clock that was set back does not stop checks for long.
            let since = now.duration_since(at);
            since.is_negative() || since.unsigned_abs() >= EVERY
        })
    }

    pub(super) fn saw(&mut self, manifest: &Manifest, current: Version, now: Timestamp) {
        self.serial = self.serial.max(manifest.serial);
        self.checked_at = Some(now);
        let severity = manifest.severity_since(current, super::CHANNEL);
        self.newer = manifest
            .latest(super::CHANNEL)
            .zip(severity)
            .map(|(latest, severity)| Newer {
                version: latest.version,
                severity,
                notes: latest.notes.clone(),
            });
    }
}

/// `deras/updates.json` in the XDG state directory.
pub(super) fn path(var: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let state = var("XDG_STATE_HOME").map(PathBuf::from);
    let state = state
        .filter(|path| path.is_absolute())
        .or_else(|| Some(PathBuf::from(var("HOME")?).join(".local/state")))?;
    Some(state.join("deras/updates.json"))
}
