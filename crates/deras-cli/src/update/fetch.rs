// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The one place this program makes a request that a user did not address
//! to a node: over HTTPS, bounded in size and time, and with nothing in it
//! but the version.

use std::fmt;
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use deras_release::{Artifact, MAX_MANIFEST_BYTES, Release};
use ureq::Agent;
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};

/// Names another place for the release list.
const URL_VARIABLE: &str = "DERAS_UPDATE_URL";
/// How long the list may take, and a file of a release.
const LIST_TIMEOUT: Duration = Duration::from_secs(10);
const FILE_TIMEOUT: Duration = Duration::from_mins(10);
/// The largest installer script anyone downloads, 4 MiB.
const MAX_SCRIPT_BYTES: usize = 4_194_304;

/// Where the release list is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Source {
    /// The project's own site: files are where the list says.
    Home,
    /// Another server: files are next to the list, in a directory for each
    /// version.
    Mirror(String),
    /// A file, with the same layout around it.
    File(PathBuf),
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Home => f.write_str(super::HOME),
            Self::Mirror(url) => f.write_str(url),
            Self::File(path) => write!(f, "{}", path.display()),
        }
    }
}

impl Source {
    pub(super) fn from_env() -> Self {
        Self::named(std::env::var(URL_VARIABLE).ok().as_deref())
    }

    pub(super) fn named(place: Option<&str>) -> Self {
        match place.map(str::trim) {
            None | Some("" | super::HOME) => Self::Home,
            Some(url) if url.starts_with("https://") || url.starts_with("http://") => {
                Self::Mirror(url.to_owned())
            }
            Some(path) => Self::File(path.strip_prefix("file://").unwrap_or(path).into()),
        }
    }

    /// The list as it is served, not checked in any way.
    pub(super) fn manifest(&self) -> Result<Vec<u8>, String> {
        match self {
            Self::Home => get(super::HOME, MAX_MANIFEST_BYTES, LIST_TIMEOUT),
            Self::Mirror(url) => get(url, MAX_MANIFEST_BYTES, LIST_TIMEOUT),
            Self::File(path) => read(path, MAX_MANIFEST_BYTES),
        }
    }

    /// Where the files of `release` are, if not where the list says.
    pub(super) fn files_of(&self, release: &Release) -> Option<String> {
        let version = format!("v{}", release.version);
        match self {
            Self::Home => None,
            Self::Mirror(url) => {
                let base = url.rsplit_once('/').map_or(url.as_str(), |(base, _)| base);
                Some(format!("{base}/{version}"))
            }
            Self::File(path) => {
                let base = path.parent().unwrap_or(path).join(version);
                Some(format!("file://{}", base.display()))
            }
        }
    }

    /// A script of a release, checked against the list.
    pub(super) fn script(&self, release: &Release, file: &Artifact) -> Result<Vec<u8>, String> {
        let bytes = match (self, self.files_of(release)) {
            (Self::File(path), _) => {
                let base = path.parent().unwrap_or(path);
                let name = format!("v{}/{}", release.version, file.name);
                read(&base.join(name), MAX_SCRIPT_BYTES)
            }
            (_, Some(base)) => get(
                &format!("{base}/{}", file.name),
                MAX_SCRIPT_BYTES,
                FILE_TIMEOUT,
            ),
            (_, None) => get(&file.url, MAX_SCRIPT_BYTES, FILE_TIMEOUT),
        }?;
        if !file.matches(&bytes) {
            return Err("it is not the file that was released: its checksum is wrong".into());
        }
        Ok(bytes)
    }
}

fn read(path: &std::path::Path, max: usize) -> Result<Vec<u8>, String> {
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    bounded(file, max)
}

fn bounded(from: impl std::io::Read, max: usize) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let limit = u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1);
    from.take(limit)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > max {
        return Err(format!("it is over {max} bytes"));
    }
    Ok(bytes)
}

/// Whether `url` stays on this machine, where a mirror needs no TLS.
fn is_local(url: &str) -> bool {
    let host = url.strip_prefix("http://").unwrap_or_default();
    let host = host.split('/').next().unwrap_or_default();
    ["localhost", "127.0.0.1", "[::1]"]
        .into_iter()
        .any(|local| {
            host.strip_prefix(local)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(':'))
        })
}

fn get(url: &str, max: usize, time: Duration) -> Result<Vec<u8>, String> {
    let local = is_local(url);
    if !local && !url.starts_with("https://") {
        return Err("it has to start with https://".into());
    }
    let tls = TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .root_certs(RootCerts::PlatformVerifier)
        .build();
    let agent: Agent = Agent::config_builder()
        .https_only(!local)
        .max_redirects(5)
        .timeout_global(Some(time))
        .user_agent(concat!("deras/", env!("CARGO_PKG_VERSION")))
        .accept("")
        .tls_config(tls)
        .build()
        .into();
    let mut answer = agent.get(url).call().map_err(|e| e.to_string())?;
    bounded(answer.body_mut().as_reader(), max)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_too_long_is_not_kept() {
        assert_eq!(bounded(&b"list"[..], 4).unwrap(), b"list");
        assert_eq!(bounded(&b"lists"[..], 4).unwrap_err(), "it is over 4 bytes");
    }
}
