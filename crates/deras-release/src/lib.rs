// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The release manifest (PLAN 18.2, ADR 0015): the one file every tool
//! learns about releases from.
//!
//! ```json
//! {
//!   "format": "deras-releases-1",
//!   "payload": "{\"serial\":12,\"expires\":\"2027-02-01T00:00:00Z\",\"releases\":[...]}",
//!   "signatures": [{"key": "5f1c…", "ed25519": "…"}]
//! }
//! ```
//!
//! The payload is JSON inside a string, so what is signed is exactly the
//! bytes that are read, with no rules on how to write JSON the same way
//! twice. [`open`] checks the signature before it looks inside, and
//! [`Manifest::check_age`] the rest: a list older than one seen before is
//! refused, and an expired one is reported.
//!
//! Nothing here reads a clock, a file or the network.

mod keys;
mod version;

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

pub use keys::{KeyError, PublicKey, SigningKey, Trust};
pub use version::Version;

/// Names the format, so a reader of another one says so.
const FORMAT: &str = "deras-releases-1";
/// The largest manifest anyone reads. Thousands of releases fit.
pub const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

/// Why a manifest is not used.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ManifestError {
    /// It is not a manifest, or one of a newer format.
    #[error("it is not a release list this version can read: {0}")]
    Format(String),
    /// No key this program trusts signed it.
    #[error("no key this program trusts signed it")]
    Signature,
    /// This program trusts no key at all.
    #[error("this build trusts no release key; only released builds do")]
    NoKeys,
    /// It is older than one seen before.
    #[error("it is older than the one seen before: number {serial}, after {seen}")]
    Rollback {
        /// Its serial number.
        serial: u64,
        /// The highest one seen.
        seen: u64,
    },
}

#[derive(Debug, Deserialize, Serialize)]
struct Envelope {
    format: String,
    payload: String,
    signatures: Vec<Signature>,
}

#[derive(Debug, Deserialize, Serialize)]
struct Signature {
    /// The ID of the key, to find it again.
    key: String,
    ed25519: String,
}

/// Every release, and until when the list counts as current.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Manifest {
    /// Goes up every time the list is signed.
    pub serial: u64,
    /// When it should have been replaced, by a newer list or by the same
    /// one signed again.
    pub expires: Timestamp,
    /// The releases, in no particular order.
    pub releases: Vec<Release>,
}

/// How much a release matters to someone who runs an older one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum Severity {
    /// Something new.
    Feature,
    /// Fixes a bug.
    Bugfix,
    /// Fixes a bug that can lose or damage data.
    DataLoss,
    /// Fixes a vulnerability.
    Security,
}

impl Severity {
    /// As the manifest and JSON output write it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Feature => "feature",
            Self::Bugfix => "bugfix",
            Self::DataLoss => "data-loss",
            Self::Security => "security",
        }
    }
}

/// One release.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Release {
    /// Its version.
    pub version: Version,
    /// Who it is for: `stable`, or a channel that people choose.
    pub channel: String,
    /// The day it came out, such as `2027-01-31`.
    pub date: String,
    /// The last day it gets fixes, if that is decided.
    #[serde(default)]
    pub supported_until: Option<String>,
    /// How much it matters.
    pub severity: Severity,
    /// The advisories it answers, such as `CVE-2027-1234`.
    #[serde(default)]
    pub advisories: Vec<String>,
    /// The oldest version that can be upgraded to it in one step.
    pub upgrade_from: Version,
    /// The feature levels it introduces.
    #[serde(default)]
    pub feature_levels: Vec<u32>,
    /// What it brings, in one line.
    pub summary: String,
    /// The release notes.
    pub notes: String,
    /// The files of the release.
    pub artifacts: Vec<Artifact>,
}

/// A file of a release.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Artifact {
    /// Its name.
    pub name: String,
    /// Where it is.
    pub url: String,
    /// Its SHA-256 digest, as 64 hexadecimal digits.
    pub sha256: String,
    /// Its length in bytes.
    pub size: u64,
}

impl Artifact {
    /// Whether `bytes` are the file that was released.
    #[must_use]
    pub fn matches(&self, bytes: &[u8]) -> bool {
        self.size == bytes.len() as u64 && self.sha256 == sha256(bytes)
    }
}

/// The SHA-256 digest of `bytes`, as 64 hexadecimal digits.
#[must_use]
pub fn sha256(bytes: &[u8]) -> String {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes);
    keys::hex(digest.as_ref())
}

/// Reads a manifest that a trusted key signed.
///
/// # Errors
///
/// [`ManifestError`]; nothing in the text is used unless its signature is
/// right.
pub fn open(text: &[u8], trust: &Trust) -> Result<Manifest, ManifestError> {
    if trust.is_empty() {
        return Err(ManifestError::NoKeys);
    }
    let wrong = |e: serde_json::Error| ManifestError::Format(e.to_string());
    if text.len() > MAX_MANIFEST_BYTES {
        return Err(ManifestError::Format("it is too large".into()));
    }
    let envelope: Envelope = serde_json::from_slice(text).map_err(wrong)?;
    if envelope.format != FORMAT {
        return Err(ManifestError::Format(format!(
            "its format is `{}`, and this version reads `{FORMAT}`",
            envelope.format.chars().take(40).collect::<String>()
        )));
    }
    let signed = envelope.signatures.iter().any(|signature| {
        BASE64_STANDARD
            .decode(&signature.ed25519)
            .is_ok_and(|bytes| trust.verifies(&signature.key, envelope.payload.as_bytes(), &bytes))
    });
    if !signed {
        return Err(ManifestError::Signature);
    }
    serde_json::from_str(&envelope.payload).map_err(wrong)
}

/// What a list's age says about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Age {
    /// It is current.
    Current,
    /// It should have been replaced: whoever serves it may be holding newer
    /// ones back.
    Expired,
}

impl Manifest {
    /// Signs the manifest, for the release workflow.
    ///
    /// # Panics
    ///
    /// Never: the types hold nothing that JSON cannot.
    #[must_use]
    pub fn sign(&self, keys: &[&SigningKey]) -> String {
        let payload = serde_json::to_string(self).unwrap_or_default();
        let signatures = keys
            .iter()
            .map(|key| Signature {
                key: key.public().id(),
                ed25519: BASE64_STANDARD.encode(key.sign(payload.as_bytes())),
            })
            .collect();
        let envelope = Envelope {
            format: FORMAT.to_owned(),
            payload,
            signatures,
        };
        let mut text = serde_json::to_string_pretty(&envelope).unwrap_or_default();
        text.push('\n');
        text
    }

    /// Refuses a list older than the newest `seen`, and says whether it is
    /// still current at `now`.
    ///
    /// # Errors
    ///
    /// [`ManifestError::Rollback`].
    pub fn check_age(&self, seen: u64, now: Timestamp) -> Result<Age, ManifestError> {
        if self.serial < seen {
            return Err(ManifestError::Rollback {
                serial: self.serial,
                seen,
            });
        }
        Ok(if now < self.expires {
            Age::Current
        } else {
            Age::Expired
        })
    }

    /// The newest release of `channel`.
    #[must_use]
    pub fn latest(&self, channel: &str) -> Option<&Release> {
        self.releases
            .iter()
            .filter(|release| release.channel == channel)
            .max_by_key(|release| release.version)
    }

    /// The release with this version.
    #[must_use]
    pub fn release(&self, version: Version) -> Option<&Release> {
        self.releases
            .iter()
            .find(|release| release.version == version)
    }

    /// How much it matters to go from `current` to the newest release of
    /// `channel`: as much as the most important release in between.
    #[must_use]
    pub fn severity_since(&self, current: Version, channel: &str) -> Option<Severity> {
        self.releases
            .iter()
            .filter(|release| release.channel == channel && release.version > current)
            .map(|release| release.severity)
            .max()
    }
}

#[cfg(test)]
mod tests;
