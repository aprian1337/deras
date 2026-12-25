// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Keeps the signed release list: makes the keys, adds a release, and signs
//! the list again. `.github/workflows/release-manifest.yml` runs it; no
//! release ships it.

#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command that reports to the terminal"
)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use deras_release::{
    Artifact, Manifest, Release, Severity, SigningKey, Trust, Version, open, sha256,
};
use jiff::{Timestamp, ToSpan as _};

/// Holds the private keys, one or two of them with a space between.
const KEYS_VARIABLE: &str = "DERAS_RELEASE_KEYS";
/// How long a list counts as current. It is signed again every week, so
/// three of those can fail before anyone is warned.
const VALID_DAYS: i64 = 30;

const USAGE: &str = "usage: cargo run -p deras-release -- COMMAND

commands:
  key           make a key pair: the private half goes to stdout, the public one to stderr
  sign LIST     sign LIST again, so that it does not expire
  add LIST ...  add a release to LIST, or replace it there, and sign LIST

options of add:
  --version X.Y.Z       the release
  --files DIR           its files; each is listed with its checksum
  --url URL             where they are downloaded from
  --notes URL           its release notes
  --changelog PATH      its part of the changelog, which says how much it matters and what it brings
  --severity NAME       feature, bugfix, data-loss, or security, instead
  --summary TEXT        one line, instead
  --advisory ID         an advisory it answers; can be given more than once
  --upgrade-from X.Y.Z  the oldest version that can be upgraded to it (default: the oldest release)
  --supported-until D   the last day it gets fixes, such as 2027-06-30

The private keys come from DERAS_RELEASE_KEYS, one or two with a space between. LIST is made
when it is not there; otherwise one of the keys has to have signed it.";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let keys = std::env::var(KEYS_VARIABLE).unwrap_or_default();
    match run(&args, &keys, Timestamp::now()) {
        Ok(said) => {
            eprintln!("{said}");
            ExitCode::SUCCESS
        }
        Err(problem) => {
            eprintln!("error: {problem}");
            ExitCode::FAILURE
        }
    }
}

/// Does what `args` ask for, and returns what to tell the maintainer.
fn run(args: &[String], keys: &str, now: Timestamp) -> Result<String, String> {
    match args {
        [command] if command == "key" => {
            let (key, seed) = SigningKey::generate().map_err(|e| e.to_string())?;
            println!("{seed}");
            Ok(format!(
                "the private key is on stdout: put it in the secret RELEASE_MANIFEST_KEYS\n\
                 the public key goes in crates/deras-cli/release-keys.txt:\n{}",
                key.public().to_hex()
            ))
        }
        [command, list] if command == "sign" => {
            let keys = signing(keys)?;
            let manifest = read(list.as_ref(), &keys)?
                .ok_or_else(|| format!("{list} is not there; `add` makes one"))?;
            write(list.as_ref(), manifest, &keys, now)
        }
        [command, list, options @ ..] if command == "add" => {
            let keys = signing(keys)?;
            let mut manifest = read(list.as_ref(), &keys)?.unwrap_or(Manifest {
                serial: 0,
                expires: now,
                releases: Vec::new(),
            });
            let oldest = manifest.releases.iter().map(|r| r.version).min();
            let mut release = Options::parse(options)?.release(oldest, now)?;
            // Listing it again does not make it newer.
            if let Some(listed) = manifest.release(release.version) {
                release.date.clone_from(&listed.date);
            }
            manifest.releases.retain(|r| r.version != release.version);
            manifest.releases.push(release);
            manifest
                .releases
                .sort_by_key(|r| std::cmp::Reverse(r.version));
            write(list.as_ref(), manifest, &keys, now)
        }
        _ => Err(USAGE.to_owned()),
    }
}

fn signing(keys: &str) -> Result<Vec<SigningKey>, String> {
    let keys: Vec<_> = keys
        .split_whitespace()
        .map(SigningKey::from_hex)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{KEYS_VARIABLE}: {e}"))?;
    if keys.is_empty() {
        return Err(format!("{KEYS_VARIABLE} holds no key"));
    }
    Ok(keys)
}

/// The list as it is. It has to have a right signature: whoever can write
/// to the place it is kept in must not get theirs signed.
fn read(list: &Path, keys: &[SigningKey]) -> Result<Option<Manifest>, String> {
    let named = |e: &dyn std::fmt::Display| format!("{}: {e}", list.display());
    let text = match fs::read(list) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(named(&e)),
    };
    let trust = Trust::new(keys.iter().map(SigningKey::public).collect());
    open(&text, &trust).map(Some).map_err(|e| named(&e))
}

fn write(
    list: &Path,
    mut manifest: Manifest,
    keys: &[SigningKey],
    now: Timestamp,
) -> Result<String, String> {
    manifest.serial += 1;
    manifest.expires = now
        .checked_add((VALID_DAYS * 24).hours())
        .map_err(|e| e.to_string())?;
    let keys: Vec<_> = keys.iter().collect();
    fs::write(list, manifest.sign(&keys)).map_err(|e| format!("{}: {e}", list.display()))?;
    let count = manifest.releases.len();
    Ok(format!(
        "signed {}: number {}, {count} release{}, current until {}",
        list.display(),
        manifest.serial,
        if count == 1 { "" } else { "s" },
        manifest.expires
    ))
}

/// What `add` is given.
#[derive(Debug, Default)]
struct Options {
    version: Option<Version>,
    files: Option<PathBuf>,
    url: Option<String>,
    notes: Option<String>,
    changelog: Option<PathBuf>,
    severity: Option<Severity>,
    summary: Option<String>,
    advisories: Vec<String>,
    upgrade_from: Option<Version>,
    supported_until: Option<String>,
}

impl Options {
    /// An option with an empty value is as good as none: a workflow passes
    /// its inputs on whether they are filled in or not.
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut options = Self::default();
        let (pairs, rest) = args.as_chunks::<2>();
        if let [alone, ..] = rest {
            return Err(format!("{alone} needs a value\n\n{USAGE}"));
        }
        for [name, value] in pairs {
            let text = Some(value.clone()).filter(|value| !value.is_empty());
            match name.as_str() {
                "--version" => options.version = text.map(|t| t.parse()).transpose()?,
                "--files" => options.files = text.map(PathBuf::from),
                "--url" => options.url = text,
                "--notes" => options.notes = text,
                "--changelog" => options.changelog = text.map(PathBuf::from),
                "--severity" => options.severity = text.map(|t| severity(&t)).transpose()?,
                "--summary" => options.summary = text,
                "--advisory" => options.advisories.extend(text),
                "--upgrade-from" => options.upgrade_from = text.map(|t| t.parse()).transpose()?,
                "--supported-until" => options.supported_until = text.map(day).transpose()?,
                _ => return Err(format!("unknown option {name}\n\n{USAGE}")),
            }
        }
        Ok(options)
    }

    fn release(self, oldest: Option<Version>, now: Timestamp) -> Result<Release, String> {
        let needs = |name: &str| format!("add needs {name}\n\n{USAGE}");
        let version = self.version.ok_or_else(|| needs("--version"))?;
        let url = self.url.ok_or_else(|| needs("--url"))?;
        let changelog = match &self.changelog {
            Some(path) => {
                fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?
            }
            None => String::new(),
        };
        let changes = Changes::count(&changelog);
        let severity = self.severity.or_else(|| changes.severity());
        let summary = self.summary.or_else(|| changes.summary());
        Ok(Release {
            version,
            channel: "stable".into(),
            date: now.strftime("%Y-%m-%d").to_string(),
            supported_until: self.supported_until,
            severity: severity.ok_or_else(|| needs("--severity, or a --changelog with changes"))?,
            advisories: self.advisories,
            upgrade_from: self.upgrade_from.or(oldest).unwrap_or(version),
            feature_levels: Vec::new(),
            summary: summary.ok_or_else(|| needs("--summary, or a --changelog with changes"))?,
            notes: self.notes.ok_or_else(|| needs("--notes"))?,
            artifacts: artifacts(&self.files.ok_or_else(|| needs("--files"))?, &url)?,
        })
    }
}

fn severity(name: &str) -> Result<Severity, String> {
    [
        Severity::Feature,
        Severity::Bugfix,
        Severity::DataLoss,
        Severity::Security,
    ]
    .into_iter()
    .find(|severity| severity.name() == name)
    .ok_or_else(|| format!("--severity: `{name}` is none of feature, bugfix, data-loss, security"))
}

fn day(text: String) -> Result<String, String> {
    match text.parse::<jiff::civil::Date>() {
        Ok(day) if day.to_string() == text => Ok(text),
        _ => Err(format!(
            "--supported-until: `{text}` is not a day such as 2027-06-30"
        )),
    }
}

/// How many entries the changelog has under each heading that matters here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Changes {
    added: usize,
    fixed: usize,
    other: usize,
}

impl Changes {
    fn count(changelog: &str) -> Self {
        let mut changes = Self::default();
        let mut heading = "";
        for line in changelog.lines() {
            if let Some(name) = line.strip_prefix("### ") {
                heading = name.trim();
            } else if line.starts_with('#') {
                // What follows is no list of changes, such as how to install.
                heading = "";
            } else if line.starts_with("- ") {
                match heading {
                    "" => {}
                    "Added" => changes.added += 1,
                    "Fixed" => changes.fixed += 1,
                    _ => changes.other += 1,
                }
            }
        }
        changes
    }

    /// Whether it fixes a data loss or a vulnerability is for a person to
    /// say.
    const fn severity(self) -> Option<Severity> {
        match self {
            Self {
                added: 0,
                fixed: 0,
                other: 0,
            } => None,
            Self { added: 0, .. } => Some(Severity::Bugfix),
            _ => Some(Severity::Feature),
        }
    }

    fn summary(self) -> Option<String> {
        let counted = [
            (self.added, "new feature", "new features"),
            (self.fixed, "fix", "fixes"),
            (self.other, "other change", "other changes"),
        ];
        let parts: Vec<_> = counted
            .into_iter()
            .filter(|(count, ..)| *count > 0)
            .map(|(count, one, more)| format!("{count} {}", if count == 1 { one } else { more }))
            .collect();
        match parts.as_slice() {
            [] => None,
            [one] => Some(one.clone()),
            [first @ .., last] => Some(format!("{} and {last}", first.join(", "))),
        }
    }
}

/// The files in `directory`, without their signatures, which are for people
/// who check one by hand.
fn artifacts(directory: &Path, url: &str) -> Result<Vec<Artifact>, String> {
    let named = |e: std::io::Error| format!("{}: {e}", directory.display());
    let mut artifacts = Vec::new();
    for entry in fs::read_dir(directory).map_err(named)? {
        let path = entry.map_err(named)?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if name.ends_with(".sigstore.json") || name.ends_with(".sha256") {
            continue;
        }
        let bytes = fs::read(&path).map_err(named)?;
        artifacts.push(Artifact {
            url: format!("{}/{name}", url.trim_end_matches('/')),
            sha256: sha256(&bytes),
            size: bytes.len() as u64,
            name: name.into_owned(),
        });
    }
    if artifacts.is_empty() {
        return Err(format!("{} holds no files", directory.display()));
    }
    artifacts.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(artifacts)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0101010101010101010101010101010101010101010101010101010101010101";
    const OTHER: &str = "0202020202020202020202020202020202020202020202020202020202020202";
    const NOTES: &str = "\
### Added

- the CLI
- *(sdk)* a producer

### Fixed

- a leak

Deras is in development.

## Install

- not a change
";

    fn now() -> Timestamp {
        "2027-01-31T09:00:00Z".parse().unwrap()
    }

    fn on(directory: &Path, args: &[&str], keys: &str) -> Result<String, String> {
        let args: Vec<_> = args
            .iter()
            .map(|arg| arg.replace("DIR", directory.to_str().unwrap()))
            .collect();
        let said = run(&args, keys, now());
        said.map(|text| text.replace(directory.to_str().unwrap(), "DIR"))
    }

    /// A directory with the files of a release and its changelog.
    fn released() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        let files = directory.path().join("files");
        fs::create_dir(&files).unwrap();
        for name in [
            "b.tar.xz",
            "b.tar.xz.sha256",
            "b.tar.xz.sigstore.json",
            "a.sh",
        ] {
            fs::write(files.join(name), name).unwrap();
        }
        fs::write(directory.path().join("notes.md"), NOTES).unwrap();
        directory
    }

    fn add<'a>(version: &'a str, more: &[&'a str]) -> Vec<&'a str> {
        let mut args = vec!["add", "DIR/releases.json", "--version", version];
        args.extend(["--files", "DIR/files", "--url", "https://example.com/v/"]);
        args.extend(["--notes", "https://example.com/notes"]);
        args.extend(["--changelog", "DIR/notes.md"]);
        args.extend(more);
        args
    }

    fn list(directory: &Path, key: &str) -> Manifest {
        let text = fs::read(directory.join("releases.json")).unwrap();
        let key = SigningKey::from_hex(key).unwrap();
        open(&text, &Trust::new(vec![key.public()])).unwrap()
    }

    #[test]
    fn a_release_is_added_and_the_list_is_signed_again() {
        let directory = released();
        let at = directory.path();
        insta::assert_snapshot!(on(at, &add("0.0.2", &["--severity", ""]), KEY).unwrap(), @"signed DIR/releases.json: number 1, 1 release, current until 2027-03-02T09:00:00Z");
        insta::assert_debug_snapshot!(list(at, KEY), @r#"
        Manifest {
            serial: 1,
            expires: 2027-03-02T09:00:00Z,
            releases: [
                Release {
                    version: Version {
                        major: 0,
                        minor: 0,
                        patch: 2,
                    },
                    channel: "stable",
                    date: "2027-01-31",
                    supported_until: None,
                    severity: Feature,
                    advisories: [],
                    upgrade_from: Version {
                        major: 0,
                        minor: 0,
                        patch: 2,
                    },
                    feature_levels: [],
                    summary: "2 new features and 1 fix",
                    notes: "https://example.com/notes",
                    artifacts: [
                        Artifact {
                            name: "a.sh",
                            url: "https://example.com/v/a.sh",
                            sha256: "36477ea265eafe923930d4967d718203c440cc57c29ff57ef0a7c5e76fcaf307",
                            size: 4,
                        },
                        Artifact {
                            name: "b.tar.xz",
                            url: "https://example.com/v/b.tar.xz",
                            sha256: "274d55047726c69cf0ad5e80889238061e804d330db665cdc49a5f27afe6b28a",
                            size: 8,
                        },
                    ],
                },
            ],
        }
        "#);

        let fix = [
            "--severity",
            "security",
            "--summary",
            "Fixes it.",
            "--advisory",
            "CVE-1",
        ];
        on(at, &add("0.0.10", &fix), KEY).unwrap();
        on(
            at,
            &add(
                "0.0.10",
                &[fix.as_slice(), &["--supported-until", "2027-06-30"]].concat(),
            ),
            KEY,
        )
        .unwrap();
        let both = format!("{KEY} {OTHER}");
        let said = on(at, &["sign", "DIR/releases.json"], &both).unwrap();
        assert!(said.contains("number 4, 2 releases"), "{said}");
        let manifest = list(at, OTHER);
        assert_eq!(manifest, list(at, KEY));
        let [newest, first] = manifest.releases.as_slice() else {
            panic!("{manifest:?}");
        };
        assert_eq!(first.version.to_string(), "0.0.2");
        assert_eq!(newest.upgrade_from, first.version);
        assert_eq!(
            (newest.severity, newest.summary.as_str()),
            (Severity::Security, "Fixes it.")
        );
        assert_eq!(newest.advisories, ["CVE-1"]);
        assert_eq!(newest.supported_until.as_deref(), Some("2027-06-30"));
        on(at, &add("0.1.0", &["--upgrade-from", "0.0.10"]), KEY).unwrap();
        assert_eq!(list(at, KEY).releases[0].upgrade_from, newest.version);
    }

    #[test]
    fn a_release_listed_again_keeps_its_day() {
        let directory = released();
        let at = directory.path();
        on(at, &add("0.0.2", &[]), KEY).unwrap();
        let args = add("0.0.2", &["--summary", "New words."]);
        let args: Vec<_> = args
            .iter()
            .map(|arg| arg.replace("DIR", at.to_str().unwrap()))
            .collect();
        let later = now().checked_add(48.hours()).unwrap();
        run(&args, KEY, later).unwrap();
        let [release] = list(at, KEY).releases.try_into().unwrap();
        assert_eq!(
            (release.date.as_str(), release.summary.as_str()),
            ("2027-01-31", "New words.")
        );
    }

    #[test]
    fn a_list_that_someone_else_signed_is_left_alone() {
        let directory = released();
        let at = directory.path();
        on(at, &add("0.0.2", &[]), OTHER).unwrap();
        let before = list(at, OTHER);
        for args in [vec!["sign", "DIR/releases.json"], add("0.0.3", &[])] {
            let error = on(at, &args, KEY).unwrap_err();
            assert!(
                error.contains("no key this program trusts signed it"),
                "{error}"
            );
        }
        assert_eq!(list(at, OTHER), before);
    }

    #[test]
    fn a_list_that_cannot_be_read_is_not_started_afresh() {
        let directory = released();
        let at = directory.path();
        fs::create_dir(at.join("releases.json")).unwrap();
        let error = on(at, &add("0.0.2", &[]), KEY).unwrap_err();
        assert!(error.contains("releases.json: "), "{error}");
    }

    #[test]
    fn a_day_is_written_one_way_and_other_commands_are_refused() {
        assert_eq!(day("2027-06-30".into()).unwrap(), "2027-06-30");
        assert!(day("20270630".into()).is_err());
        for args in [&["keys"][..], &["remove", "DIR/releases.json"]] {
            assert_eq!(on(Path::new("/tmp"), args, KEY).unwrap_err(), USAGE);
        }
    }

    #[test]
    fn what_is_missing_is_named() {
        let directory = released();
        let at = directory.path();
        let first = |args: &[&str], keys| {
            let error = on(at, args, keys).unwrap_err();
            error
                .replace(at.to_str().unwrap(), "DIR")
                .lines()
                .next()
                .unwrap()
                .to_owned()
        };
        assert_eq!(
            first(&["sign", "DIR/releases.json"], ""),
            "DERAS_RELEASE_KEYS holds no key"
        );
        assert!(first(&["sign", "x"], "12").starts_with("DERAS_RELEASE_KEYS: a key is 32"));
        assert_eq!(
            first(&["sign", "DIR/none"], KEY),
            "DIR/none is not there; `add` makes one"
        );
        assert_eq!(first(&["add", "DIR/list"], KEY), "add needs --version");
        assert_eq!(
            first(&["add", "DIR/list", "--what", "x"], KEY),
            "unknown option --what"
        );
        assert_eq!(
            first(&["add", "DIR/list", "--url"], KEY),
            "--url needs a value"
        );
        assert!(first(&add("0.2", &[]), KEY).contains("not a version"));
        assert!(first(&add("0.0.2", &["--severity", "bad"]), KEY).contains("`bad` is none of"));
        assert!(first(&add("0.0.2", &["--supported-until", "June"]), KEY).contains("not a day"));
        assert!(first(&add("0.0.2", &["--files", "DIR/none"]), KEY).starts_with("DIR/none: "));
        assert!(
            first(&add("0.0.2", &["--changelog", ""]), KEY).starts_with("add needs --severity")
        );
        let empty = at.join("empty");
        fs::create_dir(&empty).unwrap();
        assert_eq!(
            first(&add("0.0.2", &["--files", "DIR/empty"]), KEY),
            "DIR/empty holds no files"
        );
        assert!(first(&[], KEY).starts_with("usage: "));
        assert!(!at.join("list").exists() && !at.join("releases.json").exists());
    }

    #[test]
    fn the_changelog_says_what_a_release_is() {
        let changes = |added, fixed, other| Changes {
            added,
            fixed,
            other,
        };
        assert_eq!(Changes::count(NOTES), changes(2, 1, 0));
        assert_eq!(Changes::count("### Performance\n- x\n"), changes(0, 0, 1));
        for (changes, severity, summary) in [
            (changes(0, 0, 0), None, None),
            (
                changes(1, 0, 0),
                Some(Severity::Feature),
                Some("1 new feature"),
            ),
            (
                changes(0, 2, 1),
                Some(Severity::Bugfix),
                Some("2 fixes and 1 other change"),
            ),
            (
                changes(0, 0, 2),
                Some(Severity::Bugfix),
                Some("2 other changes"),
            ),
            (
                changes(3, 1, 2),
                Some(Severity::Feature),
                Some("3 new features, 1 fix and 2 other changes"),
            ),
        ] {
            assert_eq!(changes.severity(), severity);
            assert_eq!(changes.summary().as_deref(), summary);
        }
    }

    #[test]
    fn a_new_key_is_told_where_it_goes() {
        let said = on(Path::new("/tmp"), &["key"], "").unwrap();
        assert!(said.contains("crates/deras-cli/release-keys.txt"), "{said}");
        let public = said.lines().last().unwrap();
        assert!(deras_release::PublicKey::from_hex(public).is_ok());
    }
}
