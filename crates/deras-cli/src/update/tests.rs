// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, channel};

use deras_release::{Artifact, SigningKey, sha256};
use insta::assert_snapshot;

use super::install::{Installed, install, installed};
use super::notice::{allowed, line};
use super::state::path;
use super::*;

const DAY: i64 = 24 * 60 * 60;

fn key() -> SigningKey {
    SigningKey::from_hex(&"07".repeat(32)).unwrap()
}

fn trusted() -> Trust {
    Trust::new(vec![key().public()])
}

fn now() -> Timestamp {
    "2027-02-01T12:00:00Z".parse().unwrap()
}

fn release(version: &str, severity: Severity, artifacts: Vec<Artifact>) -> Release {
    Release {
        version: version.parse().unwrap(),
        channel: CHANNEL.into(),
        date: "2027-01-31".into(),
        supported_until: None,
        severity,
        advisories: Vec::new(),
        upgrade_from: "0.0.1".parse().unwrap(),
        feature_levels: Vec::new(),
        summary: "Queues.".into(),
        notes: format!("https://example.com/notes/{version}"),
        artifacts,
    }
}

fn manifest(releases: Vec<Release>) -> Manifest {
    Manifest {
        serial: 5,
        expires: "2027-02-14T00:00:00Z".parse().unwrap(),
        releases,
    }
}

/// A mirror on this machine, and every request it gets.
fn mirror(files: BTreeMap<String, Vec<u8>>) -> (Source, Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (seen, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.ends_with(b"\r\n\r\n") {
                match stream.read(&mut buffer).unwrap() {
                    0 => break,
                    read => request.extend_from_slice(&buffer[..read]),
                }
            }
            let request = String::from_utf8(request).unwrap();
            let path = request.split(' ').nth(1).unwrap_or_default();
            let (status, body) = match files.get(path) {
                Some(body) => ("200 OK", body.as_slice()),
                None => ("404 Not Found", b"".as_slice()),
            };
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
            if seen.send(request).is_err() {
                return;
            }
        }
    });
    let url = format!("http://{address}/deras/releases.json");
    (Source::named(Some(&url)), requests)
}

fn listed(manifest: &Manifest) -> BTreeMap<String, Vec<u8>> {
    let text = manifest.sign(&[&key()]);
    BTreeMap::from([("/deras/releases.json".to_owned(), text.into_bytes())])
}

fn problem(failed: Failed) -> String {
    match failed {
        Failed::Problem(problem, _) => problem.render(Painter::PLAIN),
        Failed::Silent(exit) => panic!("it said nothing and exited {}", exit.code()),
    }
}

/// Issue #185: the check sends no identifiers, only a `User-Agent` with the
/// version.
#[test]
fn a_check_sends_the_version_and_nothing_else() {
    let newer = manifest(vec![release("9.0.0", Severity::Security, vec![])]);
    let (source, requests) = mirror(listed(&newer));
    let mut state = State::default();
    let checked = check(&source, &trusted(), &mut state, now()).unwrap();
    assert_eq!((checked.manifest, checked.age), (newer, Age::Current));

    let request = requests.recv().unwrap();
    let mut lines: Vec<_> = request.trim_end().split("\r\n").collect();
    assert_eq!(lines.remove(0), "GET /deras/releases.json HTTP/1.1");
    lines.retain(|line| !line.to_ascii_lowercase().starts_with("host: 127.0.0.1:"));
    let agent = format!("user-agent: deras/{}", env!("CARGO_PKG_VERSION"));
    assert_eq!(lines, [agent]);

    assert_eq!((state.serial, state.checked_at), (5, Some(now())));
    assert_eq!(state.newer.unwrap().severity, Severity::Security);
}

/// Issue #185: a tampered manifest is rejected, and so is an old one.
#[test]
fn a_list_that_was_changed_or_rolled_back_is_not_used() {
    let list = manifest(vec![release("9.0.0", Severity::Feature, vec![])]);
    let mut files = listed(&list);
    let text = files.get_mut("/deras/releases.json").unwrap();
    *text = String::from_utf8(text.clone())
        .unwrap()
        .replace("9.0.0", "9.0.1")
        .into_bytes();
    let refused = |source: &Source, state: &mut State| {
        let before = state.clone();
        let error = problem(check(source, &trusted(), state, now()).unwrap_err());
        assert_eq!(*state, before, "nothing is learned from it");
        error.replace(&source.to_string(), "URL")
    };
    let (source, _requests) = mirror(files);
    assert_snapshot!(refused(&source, &mut State::default()), @"
    error: the release list from URL is not used: no key this program trusts signed it
      fix: check that DERAS_UPDATE_URL names a Deras release list, or unset it
    ");
    let (source, _requests) = mirror(listed(&list));
    let mut seen = State {
        serial: 6,
        ..State::default()
    };
    assert_snapshot!(refused(&source, &mut seen), @"
    error: the release list from URL is not used: it is older than the one seen before: number 5, after 6
      fix: whoever serves the list may be holding releases back; try again later, or name another place with DERAS_UPDATE_URL
    ");
    let (source, _requests) = mirror(BTreeMap::new());
    assert_snapshot!(refused(&source, &mut State::default()), @"
    error: cannot get the release list from URL: http status: 404
      fix: check the connection, or name a mirror with DERAS_UPDATE_URL
    ");
    let error = check(&source, &Trust::default(), &mut State::default(), now());
    assert!(problem(error.unwrap_err()).contains("cannot get"));
}

#[test]
fn places_are_a_url_or_a_file() {
    assert_eq!(Source::named(None), Source::Home);
    assert_eq!(Source::named(Some(" ")), Source::Home);
    assert_eq!(Source::named(Some(HOME)), Source::Home);
    let file = Source::File("/srv/deras/releases.json".into());
    assert_eq!(Source::named(Some("/srv/deras/releases.json")), file);
    assert_eq!(Source::named(Some("file:///srv/deras/releases.json")), file);
    let release = release("1.2.3", Severity::Feature, vec![]);
    assert_eq!(Source::Home.files_of(&release), None);
    assert_eq!(file.files_of(&release).unwrap(), "file:///srv/deras/v1.2.3");
    let mirror = Source::named(Some("https://mirror.example/deras/releases.json"));
    assert_eq!(
        mirror.files_of(&release).unwrap(),
        "https://mirror.example/deras/v1.2.3"
    );
    // Without TLS only on this machine, whatever the host looks like.
    for wrong in [
        "http://example.com/r.json",
        "http://localhost.example.com/r.json",
    ] {
        let error = Source::named(Some(wrong)).manifest().unwrap_err();
        assert_eq!(error, "it has to start with https://");
    }
}

fn script(body: &str) -> (Release, Vec<u8>) {
    let script = format!("#!/bin/sh\n{body}\n").into_bytes();
    let artifact = Artifact {
        name: "deras-cli-installer.sh".into(),
        url: "https://example.invalid/deras-cli-installer.sh".into(),
        sha256: sha256(&script),
        size: script.len() as u64,
    };
    (release("9.0.0", Severity::Feature, vec![artifact]), script)
}

/// Issue #185: a tampered archive is rejected. The installer checks the
/// archive (release-build.yml proves that); this checks the installer.
#[test]
fn only_the_installer_that_was_released_runs() {
    let place = tempfile::tempdir().unwrap();
    let prefix = place.path().to_str().unwrap();
    let mark = "echo \"$DERAS_CLI_INSTALL_DIR $DERAS_CLI_NO_MODIFY_PATH $INSTALLER_DOWNLOAD_URL\" \
                > \"$DERAS_CLI_INSTALL_DIR/ran\"";
    let (release, mut body) = script(mark);
    let path = "/deras/v9.0.0/deras-cli-installer.sh".to_owned();
    let (source, _requests) = mirror(BTreeMap::from([(path.clone(), body.clone())]));
    install(&source, &release, prefix).unwrap();
    let ran = std::fs::read_to_string(place.path().join("ran")).unwrap();
    let files = source.files_of(&release).unwrap();
    assert_eq!(ran, format!("{prefix} 1 {files}\n"));

    std::fs::remove_file(place.path().join("ran")).unwrap();
    body[12] ^= 1;
    let (source, _requests) = mirror(BTreeMap::from([(path, body)]));
    let error = problem(install(&source, &release, prefix).unwrap_err());
    assert_snapshot!(error, @"
    error: cannot use deras-cli-installer.sh of 9.0.0: it is not the file that was released: its checksum is wrong; nothing was changed
      fix: try again, or install it by hand from the release notes
    ");
    assert!(!place.path().join("ran").exists());

    let (failing, body) = script("exit 3");
    let directory = place.path().join("v9.0.0");
    std::fs::create_dir(&directory).unwrap();
    std::fs::write(directory.join("deras-cli-installer.sh"), body).unwrap();
    let source = Source::File(place.path().join("releases.json"));
    let failed = install(&source, &failing, prefix).unwrap_err();
    assert!(matches!(failed, Failed::Silent(Exit::Failure)));
    let none = self::release("9.0.0", Severity::Feature, vec![]);
    let error = problem(install(&source, &none, prefix).unwrap_err());
    assert!(error.contains("deras 9.0.0 has no installer"), "{error}");
}

#[test]
fn whoever_installed_the_program_upgrades_it() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path().canonicalize().unwrap();
    let prefix = home.to_str().unwrap();
    let nothing = |_: &str| false;
    let by = |exe: &str, exists: &dyn Fn(&str) -> bool| match installed(
        Path::new(exe),
        None,
        exists,
        false,
    ) {
        Installed::By(command) => command,
        other => panic!("{exe}: {other:?}"),
    };
    let own = Installed::Installer {
        prefix: prefix.to_owned(),
    };
    let exe = home.join("bin/deras");
    assert_eq!(installed(&exe, Some(prefix), nothing, false), own);
    let elsewhere = PathBuf::from("/opt/deras");
    let unknown = installed(&elsewhere, Some(prefix), nothing, false);
    assert_eq!(unknown, Installed::Unknown);
    assert!(matches!(
        installed(&exe, Some(prefix), nothing, true),
        Installed::By(command) if command.starts_with("docker pull")
    ));
    for exe in [
        "/opt/homebrew/Cellar/deras/0.0.1/bin/deras",
        "/usr/local/Cellar/deras/0.0.1/bin/deras",
        "/opt/homebrew/bin/deras",
        "/home/linuxbrew/.linuxbrew/bin/deras",
    ] {
        assert!(by(exe, &nothing).starts_with("brew upgrade"));
    }
    let debian = |path: &str| path == "/var/lib/dpkg/info/deras.list";
    assert!(by("/usr/bin/deras", &debian).contains("apt install"));
    let fedora = |path: &str| path == "/usr/lib/sysimage/rpm";
    assert!(by("/usr/bin/deras", &fedora).contains("dnf upgrade"));
    assert!(by("/root/.cargo/bin/deras", &nothing).starts_with("cargo binstall"));
    let copied = installed(Path::new("/usr/bin/deras"), None, nothing, false);
    assert_eq!(copied, Installed::Unknown);
}

#[test]
fn an_answer_says_what_is_newer_and_what_is_supported() {
    let mut own = release("0.0.1", Severity::Feature, vec![]);
    own.supported_until = Some("2027-03-01".into());
    let fix = release("0.0.2", Severity::Security, vec![]);
    let newest = release("0.0.3", Severity::Feature, vec![]);
    let list = manifest(vec![own, fix, newest]);
    let version = |text: &str| text.parse::<Version>().unwrap();
    let text =
        |from: &str, today: &str| Answer::new(&list, version(from), today).text(Painter::PLAIN);
    assert_snapshot!(text("0.0.1", "2027-03-01"), @"
    deras 0.0.1, supported until 2027-03-01
    deras 0.0.3 is available (security fix): Queues.
      deras upgrade installs it; what changed: https://example.com/notes/0.0.3
    ");
    assert_snapshot!(text("0.0.1", "2027-03-02"), @"
    deras 0.0.1, no longer supported since 2027-03-01
    deras 0.0.3 is available (security fix): Queues.
      deras upgrade installs it; what changed: https://example.com/notes/0.0.3
    ");
    assert_snapshot!(text("0.0.3", "2027-03-02"), @"
    deras 0.0.3
    there is no newer release
    ");
    assert_snapshot!(text("0.1.0", "2027-03-02"), @"
    deras 0.1.0, which is not a release
    there is no newer release
    ");
    let json = |from: &str| Answer::new(&list, version(from), "2027-03-01").json();
    assert_snapshot!(json("0.0.1"), @r#"{"kind":"version_check","schema":1,"version":"0.0.1","latest":"0.0.3","update_available":true,"severity":"security","supported":true,"supported_until":"2027-03-01","summary":"Queues.","notes":"https://example.com/notes/0.0.3"}"#);
    assert_snapshot!(json("0.0.9"), @r#"{"kind":"version_check","schema":1,"version":"0.0.9","latest":"0.0.3","update_available":false,"severity":null,"supported":null,"supported_until":null,"summary":"Queues.","notes":"https://example.com/notes/0.0.3"}"#);
    assert_snapshot!(expired(&list).render(Painter::PLAIN), @"
    warning: the release list should have been replaced by 2027-02-14; newer releases may be missing from it
      fix: check https://github.com/aprian1337/deras/releases, or name another place with DERAS_UPDATE_URL
    ");
}

#[test]
fn a_check_runs_once_a_day_and_only_where_it_is_wanted() {
    let later = |seconds: i64| Timestamp::from_second(now().as_second() + seconds).unwrap();
    let mut state = State::default();
    assert!(state.is_due(now()));
    state.checked_at = Some(now());
    assert!(!state.is_due(later(DAY - 1)));
    assert!(state.is_due(later(DAY)));
    assert!(state.is_due(later(-1)), "the clock was set back");

    let set = |name: &'static str, value: &'static str| {
        allowed(move |asked: &str| (asked == name).then(|| value.to_owned()))
    };
    assert!(set("HOME", "/root"));
    assert!(!set("DERAS_NO_UPDATE_CHECK", "1") && !set("CI", "true"));
    assert!(set("DERAS_NO_UPDATE_CHECK", "0") && set("CI", ""));
}

#[test]
fn the_notice_names_a_release_newer_than_this_one() {
    let mut state = State::default();
    assert_eq!(line(&state, Painter::PLAIN), "");
    let list = manifest(vec![release("9.0.0", Severity::DataLoss, vec![])]);
    state.saw(&list, current(), now());
    assert_snapshot!(line(&state, Painter::PLAIN), @"deras 9.0.0 is available (fixes data loss). Run deras upgrade to update, or read the release notes: https://example.com/notes/9.0.0");
    // Found by an older version of this program.
    if let Some(newer) = &mut state.newer {
        newer.version = current();
    }
    assert_eq!(line(&state, Painter::PLAIN), "");
    state.saw(&manifest(vec![]), current(), now());
    assert_eq!((state.serial, state.newer), (5, None));
}

#[test]
fn the_state_is_kept_where_the_system_keeps_it() {
    let place = |state: Option<&'static str>, home: Option<&'static str>| {
        path(move |name| match name {
            "XDG_STATE_HOME" => state.map(Into::into),
            "HOME" => home.map(Into::into),
            _ => None,
        })
    };
    let under = |path: &str| Some(PathBuf::from(path));
    assert_eq!(
        place(Some("/s"), Some("/h")),
        under("/s/deras/updates.json")
    );
    let own = under("/h/.local/state/deras/updates.json");
    assert_eq!(place(Some("relative"), Some("/h")), own);
    assert_eq!(place(None, Some("/h")), own);
    assert_eq!(place(None, None), None);
}
