// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The fuzz checks on stable Rust: every seed of the `config` fuzz target,
//! then random inputs.

use proptest::prelude::*;

use super::config;

/// Every input in `fuzz/corpus/config`, the fuzz target's seeds and the
/// inputs that once found a bug.
#[test]
fn every_seed_passes() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fuzz/corpus/config");
    let mut seeds = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        config(&std::fs::read(&path).unwrap());
        seeds += 1;
    }
    assert!(seeds > 0, "no seeds in {dir}");
}

/// Configuration files from the reference page and the tests, as inputs
/// that load each one as the file, with no command line, environment, or
/// flags, on 6 CPUs.
const SEEDS: [(&str, &str); 6] = [
    (
        "reference-defaults",
        "data_dir = \"deras-data\"\n\n[listen]\nnative = \"127.0.0.1:7400\"\n\n\
         [runtime]\nshards = \"auto\"\ncontrol_plane_cores = 2\ndriver = \"auto\"\n\
         drain_timeout_ms = 5000\n",
    ),
    (
        "reference-invalid",
        "data_dir = \"d\"\n[runtime]\nshards = 0\n",
    ),
    (
        "tests-valid",
        "data_dir = \"data\"\n[runtime]\nshards = 2\n",
    ),
    (
        "tests-every-problem",
        "data_dir = \"data\"\n[runtime]\nshards = \"many\"\ndrain = 5\n",
    ),
    (
        "tests-show",
        "data_dir = \"/srv/deras\"\n\n[runtime]\nshards = 3\ndriver = \"io_uring\"\n",
    ),
    (
        "quoted-dotted-key",
        "\"runtime.shards\" = 3\n[runtime]\nshards = 2\n",
    ),
];

/// The input that loads `text` as the configuration file.
fn seed(text: &str) -> Vec<u8> {
    let len = u16::try_from(text.len()).unwrap();
    // No arguments, no option flags, `deras-server` alone; 6 CPUs; a raw
    // file of `len` bytes at `deras.toml`; no environment; no flags.
    let mut bytes = vec![0, 0, 0, 0, 4, 1];
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(text.as_bytes());
    bytes.extend_from_slice(&[0, 0, 0]);
    bytes
}

/// The seeds in `fuzz/corpus/config` match [`SEEDS`]. Write them again with
/// `DERAS_WRITE_SEEDS=1 cargo test -p deras-server seeds_are_current`.
#[test]
fn seeds_are_current() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fuzz/corpus/config");
    let write = std::env::var_os("DERAS_WRITE_SEEDS").is_some();
    for (name, text) in SEEDS {
        let path = format!("{dir}/{name}");
        let bytes = seed(text);
        if write {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(&path).ok(),
            Some(bytes),
            "{path} is out of date; run `DERAS_WRITE_SEEDS=1 cargo test -p deras-server \
             seeds_are_current`"
        );
    }
}

/// A seed stands for what it says: the file loads as written.
#[test]
fn seeds_decode_to_their_file() {
    for (_, text) in SEEDS {
        let bytes = seed(text);
        let mut input = super::Input(&bytes);
        super::command_line(&mut input);
        assert_eq!(super::cores(&mut input).get(), 6);
        let file = super::file(&mut input).unwrap();
        assert_eq!(file.text, text);
        assert_eq!(file.path.to_str(), Some("deras.toml"));
        assert_eq!(super::environment(&mut input), []);
        assert!(super::flags(&mut input).is_empty());
    }
}

proptest! {
    // An input that fails belongs in fuzz/corpus/config under a name that
    // says what it found, not in a proptest-regressions file; a failure
    // prints the input to copy there.
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn random_inputs_pass(data in proptest::collection::vec(any::<u8>(), 0..2048)) {
        config(&data);
    }
}
