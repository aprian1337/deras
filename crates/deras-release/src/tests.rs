// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use proptest::prelude::*;

use super::*;

fn key(seed: u8) -> SigningKey {
    SigningKey::from_hex(&format!("{seed:02x}").repeat(32)).unwrap()
}

fn trust(keys: &[&SigningKey]) -> Trust {
    Trust::new(keys.iter().map(|key| key.public()).collect())
}

fn release(version: &str, channel: &str, severity: Severity) -> Release {
    Release {
        version: version.parse().unwrap(),
        channel: channel.into(),
        date: "2027-01-31".into(),
        supported_until: None,
        severity,
        advisories: Vec::new(),
        upgrade_from: "0.0.1".parse().unwrap(),
        feature_levels: Vec::new(),
        summary: "Better.".into(),
        notes: format!("https://example.com/{version}"),
        artifacts: vec![Artifact {
            name: "deras.tar.xz".into(),
            url: "https://example.com/deras.tar.xz".into(),
            sha256: sha256(b"deras"),
            size: 5,
        }],
    }
}

fn manifest() -> Manifest {
    Manifest {
        serial: 12,
        expires: "2027-02-14T00:00:00Z".parse().unwrap(),
        releases: vec![
            release("0.0.10", "stable", Severity::Bugfix),
            release("0.0.9", "stable", Severity::Security),
            release("0.0.2", "stable", Severity::Feature),
            release("0.1.0", "next", Severity::Feature),
        ],
    }
}

#[test]
fn a_manifest_signed_by_either_key_is_read() {
    let (old, new) = (key(1), key(2));
    let both = trust(&[&old, &new]);
    for keys in [
        vec![&old],
        vec![&new],
        vec![&old, &new],
        vec![&key(3), &new],
    ] {
        let text = manifest().sign(&keys);
        assert_eq!(open(text.as_bytes(), &both), Ok(manifest()));
    }
}

#[test]
fn a_manifest_nobody_trusted_signed_is_refused() {
    let (one, other) = (key(1), key(2));
    let text = manifest().sign(&[&one]);
    let refused = |text: &str, trust: &Trust| open(text.as_bytes(), trust).unwrap_err();
    assert_eq!(refused(&text, &trust(&[&other])), ManifestError::Signature);
    assert_eq!(refused(&text, &Trust::default()), ManifestError::NoKeys);
    assert_eq!(
        refused(&manifest().sign(&[]), &trust(&[&one])),
        ManifestError::Signature
    );
    // Any change to what was signed.
    let changed = text.replace("0.0.10", "0.0.11");
    assert_ne!(changed, text);
    assert_eq!(refused(&changed, &trust(&[&one])), ManifestError::Signature);
    // A signature under the name of a trusted key.
    let forged = manifest()
        .sign(&[&other])
        .replace(&other.public().id(), &one.public().id());
    assert_eq!(refused(&forged, &trust(&[&one])), ManifestError::Signature);
}

#[test]
fn what_is_not_a_manifest_says_so() {
    let trust = trust(&[&key(1)]);
    let refused = |text: &str| open(text.as_bytes(), &trust).unwrap_err().to_string();
    assert!(refused("<html>").contains("expected value"));
    assert!(
        refused(r#"{"format":"deras-releases-2","payload":"","signatures":[]}"#)
            .contains("its format is `deras-releases-2`, and this version reads")
    );
    assert!(refused(&" ".repeat(MAX_MANIFEST_BYTES + 1)).contains("too large"));
}

#[test]
fn a_list_has_a_largest_size() {
    let key = key(1);
    let mut text = manifest().sign(&[&key]).into_bytes();
    text.resize(MAX_MANIFEST_BYTES, b' ');
    assert_eq!(open(&text, &trust(&[&key])), Ok(manifest()));
    text.push(b' ');
    let error = open(&text, &trust(&[&key])).unwrap_err();
    assert_eq!(error, ManifestError::Format("it is too large".into()));
}

#[test]
fn an_older_list_is_refused_and_an_expired_one_reported() {
    let manifest = manifest();
    let at = |text: &str| text.parse::<Timestamp>().unwrap();
    let before = at("2027-02-13T23:59:59Z");
    assert_eq!(manifest.check_age(0, before), Ok(Age::Current));
    assert_eq!(manifest.check_age(12, before), Ok(Age::Current));
    assert_eq!(manifest.check_age(12, manifest.expires), Ok(Age::Expired));
    assert_eq!(
        manifest.check_age(13, before),
        Err(ManifestError::Rollback {
            serial: 12,
            seen: 13
        })
    );
}

#[test]
fn the_newest_release_is_the_highest_version_of_its_channel() {
    let manifest = manifest();
    let version = |text: &str| text.parse::<Version>().unwrap();
    let latest = |channel| manifest.latest(channel).map(|release| release.version);
    assert_eq!(latest("stable"), Some(version("0.0.10")));
    assert_eq!(latest("next"), Some(version("0.1.0")));
    assert_eq!(latest("other"), None);
    assert!(manifest.release(version("0.0.9")).is_some());
    assert!(manifest.release(version("0.0.3")).is_none());
    // A security fix on the way counts, though the newest is not one.
    let since = |from| manifest.severity_since(version(from), "stable");
    assert_eq!(since("0.0.2"), Some(Severity::Security));
    assert_eq!(since("0.0.9"), Some(Severity::Bugfix));
    assert_eq!(since("0.0.10"), None);
}

#[test]
fn a_file_has_to_be_the_one_released() {
    let artifact = &manifest().releases[0].artifacts[0];
    assert!(artifact.matches(b"deras"));
    assert!(!artifact.matches(b"Deras"));
    assert!(!artifact.matches(b"deras "));
    let shorter = Artifact {
        size: 4,
        ..artifact.clone()
    };
    assert!(!shorter.matches(b"deras"));
}

#[test]
fn versions_are_three_plain_numbers() {
    assert!("0.0.9".parse::<Version>() < "0.0.10".parse());
    assert_eq!("1.20.3".parse::<Version>().unwrap().to_string(), "1.20.3");
    for wrong in [
        "", "1", "1.2", "1.2.3.4", "1.2.x", "v1.2.3", "01.2.3", "1.2.+3", "1..3",
    ] {
        assert!(wrong.parse::<Version>().is_err(), "{wrong}");
    }
}

#[test]
fn keys_are_written_as_digits() {
    let (new, seed) = SigningKey::generate().unwrap();
    assert_eq!(SigningKey::from_hex(&seed).unwrap().public(), new.public());
    let public = new.public().to_hex();
    assert_eq!(PublicKey::from_hex(&public), Ok(new.public()));
    assert!(public.starts_with(&new.public().id()) && new.public().id().len() == 16);
    assert_eq!(
        format!("{new:?}"),
        format!("SigningKey({:?})", new.public().id())
    );
    for wrong in ["", "ab", &"g".repeat(64), &"é".repeat(32)] {
        assert_eq!(PublicKey::from_hex(wrong), Err(KeyError));
    }
    let file = format!("# two keys\n{public}  # 2027\n\n{public}\n");
    let trust = Trust::from_lines(&file).unwrap();
    assert_eq!(trust, Trust::new(vec![new.public(); 2]));
    assert!(!trust.is_empty() && Trust::from_lines("# none\n").unwrap().is_empty());
    assert!(Trust::from_lines("nonsense").is_err());
    // RFC 8032, 7.1, test 1.
    let key =
        SigningKey::from_hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
            .unwrap();
    assert_eq!(
        key.public().to_hex(),
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
    );
}

#[test]
fn severities_are_named_as_in_the_manifest() {
    for severity in [
        Severity::Feature,
        Severity::Bugfix,
        Severity::DataLoss,
        Severity::Security,
    ] {
        let written = serde_json::to_string(&severity).unwrap();
        assert_eq!(written, format!("\"{}\"", severity.name()));
    }
}

proptest! {
    /// Nothing a server could send makes the reader panic.
    #[test]
    fn any_bytes_are_read_or_refused(bytes in prop::collection::vec(any::<u8>(), 0..400)) {
        prop_assert!(open(&bytes, &trust(&[&key(1)])).is_err());
    }
}
