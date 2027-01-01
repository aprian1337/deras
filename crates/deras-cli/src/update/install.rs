// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras upgrade`: replaces this program, if it was installed by the Deras
//! installer, and otherwise says how the tool that installed it does.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use deras_release::{Age, Release};
use deras_term::Style;
use deras_term::json::document;
use jiff::Timestamp;
use serde::Deserialize;

use super::fetch::Source;
use super::state::State;
use super::{CHANNEL, check, current, expired, silent, trust};
use crate::cli::Upgrade;
use crate::out::{Failed, Out, Outcome};

/// The installer in a release, which `dist` builds.
const INSTALLER: &str = "deras-cli-installer.sh";

/// Who put this program where it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Installed {
    /// The Deras installer, into this prefix.
    Installer { prefix: String },
    /// Something else, which upgrades with this command.
    By(&'static str),
    /// Nobody that can be recognized.
    Unknown,
}

/// What the installer notes about an installation.
#[derive(Debug, Deserialize)]
struct Receipt {
    install_prefix: String,
}

/// Finds out who installed the program at `exe`.
pub(super) fn installed(
    exe: &Path,
    prefix: Option<&str>,
    exists: impl Fn(&str) -> bool,
    container: bool,
) -> Installed {
    if container {
        return Installed::By("docker pull ghcr.io/aprian1337/deras:latest");
    }
    let text = exe.to_string_lossy();
    if text.contains("/Cellar/") || text.contains("/homebrew/") || text.contains("/linuxbrew/") {
        return Installed::By("brew upgrade aprian1337/tap/deras");
    }
    if exe.starts_with("/usr/bin") {
        if exists("/var/lib/dpkg/info/deras.list") {
            return Installed::By("sudo apt update && sudo apt install --only-upgrade deras");
        }
        if exists("/usr/lib/sysimage/rpm") || exists("/var/lib/rpm") {
            return Installed::By("sudo dnf upgrade deras");
        }
    }
    match prefix {
        Some(prefix)
            if Path::new(prefix)
                .canonicalize()
                .is_ok_and(|p| exe.starts_with(p)) =>
        {
            Installed::Installer {
                prefix: prefix.to_owned(),
            }
        }
        _ if text.contains("/.cargo/bin/") => {
            Installed::By("cargo binstall --git https://github.com/aprian1337/deras deras-cli")
        }
        _ => Installed::Unknown,
    }
}

fn detect() -> Result<Installed, Failed> {
    let exe = std::env::current_exe()
        .and_then(|exe| exe.canonicalize())
        .map_err(|e| {
            Failed::new(
                format!("cannot find where this program is: {e}"),
                "run it by its full path",
            )
        })?;
    let config = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from);
    let config = config.or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".config")));
    let receipt = config
        .map(|config| config.join("deras-cli/deras-cli-receipt.json"))
        .and_then(|path| std::fs::read(path).ok())
        .and_then(|text| serde_json::from_slice::<Receipt>(&text).ok());
    Ok(installed(
        &exe,
        receipt
            .as_ref()
            .map(|receipt| receipt.install_prefix.as_str()),
        |path| Path::new(path).exists(),
        std::env::var_os("DERAS_CONTAINER").is_some(),
    ))
}

pub(crate) fn upgrade(args: &Upgrade, out: Out) -> Outcome {
    let mut state = State::load();
    let source = Source::from_env();
    let checked = check(&source, &trust(), &mut state, Timestamp::now())?;
    state.save();
    if checked.age == Age::Expired {
        out.warn(&expired(&checked.manifest));
    }
    let newest = checked
        .manifest
        .latest(CHANNEL)
        .filter(|release| release.version > current());
    let Some(release) = newest else {
        return report(None, None, out);
    };
    if current() < release.upgrade_from {
        return Err(Failed::new(
            format!(
                "{} can only be reached from {} on, and this is {}",
                release.version,
                release.upgrade_from,
                current()
            ),
            format!(
                "install {} first; its release notes say how",
                release.upgrade_from
            ),
        ));
    }
    match detect()? {
        Installed::Installer { prefix } if args.dry_run => {
            report(Some(release), Some(&format!("into {prefix}")), out)
        }
        Installed::Installer { prefix } => {
            install(&source, release, &prefix)?;
            report(Some(release), None, out)
        }
        Installed::By(command) => Err(Failed::new(
            format!(
                "deras {} is available, and this program was not installed by the Deras \
                 installer, so it does not replace itself",
                release.version
            ),
            format!("run `{command}`"),
        )),
        Installed::Unknown => Err(Failed::new(
            format!(
                "deras {} is available, and nothing here says how this program was installed",
                release.version
            ),
            format!(
                "install it the way you did before; {} has every file",
                release.notes
            ),
        )),
    }
}

/// Runs the installer of `release` once its checksum was found right in the
/// signed list. The installer checks the archive it downloads against the
/// checksum it was built with, so the signature covers that too.
pub(super) fn install(source: &Source, release: &Release, prefix: &str) -> Outcome {
    let failed = |what: String| {
        Failed::new(
            format!("{what}; nothing was changed"),
            "try again, or install it by hand from the release notes",
        )
    };
    let file = release
        .artifacts
        .iter()
        .find(|artifact| artifact.name == INSTALLER)
        .ok_or_else(|| failed(format!("deras {} has no installer", release.version)))?;
    let script = source.script(release, file).map_err(|e| {
        failed(format!(
            "cannot use {INSTALLER} of {}: {e}",
            release.version
        ))
    })?;
    let directory =
        tempfile::tempdir().map_err(|e| failed(format!("cannot make a temporary file: {e}")))?;
    let path = directory.path().join(INSTALLER);
    std::fs::write(&path, script).map_err(|e| failed(format!("cannot write a file: {e}")))?;
    let mut installer = Command::new("sh");
    installer
        .arg(&path)
        .env("DERAS_CLI_INSTALL_DIR", prefix)
        .env("DERAS_CLI_NO_MODIFY_PATH", "1")
        .stdin(Stdio::null())
        // What it prints is progress: stdout is for the result.
        .stdout(std::io::stderr());
    if let Some(files) = source.files_of(release) {
        installer.env("INSTALLER_DOWNLOAD_URL", files);
    }
    match installer.status() {
        Ok(status) if status.success() => Ok(()),
        // It said why.
        Ok(_) => Err(silent()),
        Err(e) => Err(failed(format!("cannot run the installer: {e}"))),
    }
}

/// `planned` says where a release would go; without it, it is there.
fn report(release: Option<&Release>, planned: Option<&str>, out: Out) -> Outcome {
    let version = release.map(|release| release.version.to_string());
    if out.is_json() {
        return out.result(&document("upgrade", 1, |doc| {
            doc.str("from", &current().to_string());
            doc.opt_str("to", version.as_deref());
            doc.bool("done", release.is_some() && planned.is_none());
        }));
    }
    out.note(|p| match (&version, planned) {
        (None, _) => format!("deras {} is the newest release\n", current()),
        (Some(version), Some(place)) => format!(
            "deras {version} would be installed {}; run it without {} to do that\n",
            p.plain(place),
            p.paint(Style::Literal, "--dry-run")
        ),
        (Some(version), None) => format!(
            "upgraded from deras {} to {version}; a node that runs keeps the old one until it \
             is restarted\n",
            current()
        ),
    });
    Ok(())
}
