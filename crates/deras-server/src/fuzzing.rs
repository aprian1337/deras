// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Checks of the configuration and the command line, for the `config` fuzz
//! target and for the tests here, which run the same checks on every pull
//! request without nightly Rust. The checks of a protocol session, for the
//! `session` target, are in [`session()`].
//!
//! `config` turns bytes into a configuration file, `DERAS_*` variables,
//! flags, and a CPU count, then holds the result to these rules:
//!
//! - Nothing panics, and the same inputs always give the same outcome.
//! - A configuration either loads or is invalid with at least one problem.
//!   Every problem, error or warning, says what happened on one line of a
//!   bounded length and has a fix, and its rendered text and JSON hold no
//!   raw control characters.
//! - A loaded value comes from the highest source that sets it (flag, then
//!   environment, then file, then default), and a value from the file is the
//!   one TOML puts at that option's key, read here independently of the
//!   loader.
//! - `config show`, with and without `--effective`, prints TOML that loads
//!   back to the same values, and `--output json` prints valid JSON with
//!   those values.
//! - A command line built from option flags parses back to exactly those
//!   flags, in both the `--flag value` and the `--flag=value` form, and an
//!   arbitrary command line either parses or gives one problem with a fix.
//!
//! Inputs are read from the bytes front to back; past the end every byte
//! reads as zero, so every input means something. With `DERAS_FUZZ_DEBUG`
//! set, `config` prints the configuration an input stands for, as in
//! `DERAS_FUZZ_DEBUG=1 cargo +nightly fuzz run config <input>`.

#![expect(
    clippy::panic,
    clippy::print_stderr,
    reason = "a broken rule must panic for the fuzzer to report it, and the debug output goes \
              to stderr"
)]

use std::ffi::OsString;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use deras_term::Painter;
use toml::de::{DeTable, DeValue};

use crate::args::{Args, Command};
use crate::config::{
    self, Config, ConfigFile, Inputs, Invalid, Loaded, MAX_SHARDS, OPTIONS, Problem, Source, Spec,
    Value, quote, show, show_json, validation_json,
};

/// Longest message a problem may have. The longest are about a path: the
/// file's path and the data directory, each quoted back in at most 200
/// characters, an unknown key or a value in at most 80, and the words
/// around them. A longer one means something from the input was quoted
/// back without being cut.
const MAX_HEADLINE_CHARS: usize = 800;

/// Runs every check on the inputs `data` describes. Panics if one fails.
pub fn config(data: &[u8]) {
    let mut input = Input(data);
    command_line(&mut input);

    let cores = cores(&mut input);
    let file = file(&mut input);
    let env = environment(&mut input);
    let flags = flags(&mut input);
    let inputs = Inputs {
        file: file.as_ref(),
        env: &env,
        flags: &flags,
        cores,
        memory: None,
    };
    if std::env::var_os("DERAS_FUZZ_DEBUG").is_some() {
        let flags: Vec<_> = flags
            .iter()
            .map(|(spec, value)| (spec.key, value))
            .collect();
        eprintln!("file: {file:?}\nenvironment: {env:?}\nflags: {flags:?}\ncores: {cores}");
    }
    let outcome = config::load(&inputs);
    let again = config::load(&inputs);
    assert_eq!(
        format!("{outcome:?}"),
        format!("{again:?}"),
        "the same inputs loaded twice gave different outcomes"
    );
    match outcome {
        Ok(loaded) => check_loaded(&loaded, &inputs),
        Err(invalid) => check_invalid(&invalid, file.as_ref()),
    }
}

/// Reads the input from the front; past its end every read is zero.
struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let Some((&first, rest)) = self.0.split_first() else {
            return 0;
        };
        self.0 = rest;
        first
    }

    fn u16(&mut self) -> u16 {
        u16::from_le_bytes([self.byte(), self.byte()])
    }

    /// A number below `n`, which must not be zero.
    fn below(&mut self, n: usize) -> usize {
        usize::from(self.byte()) % n
    }

    fn pick<'t, T>(&mut self, items: &'t [T]) -> &'t T {
        &items[self.below(items.len())]
    }

    fn take(&mut self, len: usize) -> &[u8] {
        let (taken, rest) = self.0.split_at(len.min(self.0.len()));
        self.0 = rest;
        taken
    }

    /// Up to `max` bytes as text, invalid UTF-8 replaced.
    fn text(&mut self, max: usize) -> String {
        let len = self.below(max + 1);
        String::from_utf8_lossy(self.take(len)).into_owned()
    }

    /// A value for an option: one that options take or nearly take, one
    /// that tests the messages, or arbitrary text.
    fn value(&mut self) -> String {
        const VALUES: [&str; 48] = [
            "auto",
            "Auto",
            "0",
            "1",
            "2",
            "3",
            "4",
            "64",
            "65",
            "1024",
            "1025",
            "4096",
            "65535",
            "65536",
            "-1",
            "+1",
            "01",
            "1_000",
            "0x10",
            "1e3",
            "1.5",
            " 1",
            "1 ",
            "600000",
            "600001",
            "18446744073709551615",
            "18446744073709551616",
            "io_uring",
            "polling",
            "epoll",
            "",
            "127.0.0.1:7400",
            "0.0.0.0:0",
            "[::]:65535",
            "[::1]:64512",
            "127.0.0.1:65535",
            "localhost:7400",
            "127.0.0.1",
            "deras-data",
            "/",
            "/dev/null",
            "data\0dir",
            "dir/../data",
            "\u{1b}[31mred\u{1b}[0m",
            "line\nbreak",
            "\u{202e}txt.exe",
            "café/東京",
            "\u{7f}\u{9b}",
        ];
        match self.below(4) {
            0 => self.text(120),
            1 => (u64::from(self.u16()) * u64::from(self.byte())).to_string(),
            _ => (*self.pick(&VALUES)).to_owned(),
        }
    }
}

/// Parses an arbitrary command line, then one built from option flags.
fn command_line(input: &mut Input<'_>) {
    const WORDS: [&str; 36] = [
        "config",
        "validate",
        "show",
        "reference",
        "run",
        "--config",
        "--config=deras.toml",
        "--color",
        "--color=never",
        "--color=always",
        "--color=sometimes",
        "--output",
        "--output=json",
        "--output=text",
        "--output=yaml",
        "--effective",
        "--effective=yes",
        "-q",
        "--quiet",
        "-h",
        "--help",
        "-V",
        "--version",
        "--shards",
        "--shards=0",
        "--listen",
        "--data-dir",
        "--driver=epoll",
        "--drain-timeout",
        "--unknown",
        "-",
        "--",
        "--shards=",
        "-x",
        "--Shards",
        "--shrads",
    ];
    let count = input.below(8);
    let mut words = Vec::with_capacity(count);
    for _ in 0..count {
        words.push(match input.below(3) {
            0 => input.value(),
            _ => (*input.pick(&WORDS)).to_owned(),
        });
    }
    match Args::parse(words.clone()) {
        Ok(_) => {}
        Err(rejected) => check_problem(&rejected.problem.what, &rejected.problem.fix, &words),
    }

    // Every option flag at most once, in an order the input picks.
    let mut flagged: Vec<&'static Spec> = OPTIONS.iter().filter(|s| s.flag.is_some()).collect();
    let mut chosen = Vec::new();
    while !flagged.is_empty() && input.below(3) != 0 {
        let spec = flagged.remove(input.below(flagged.len()));
        chosen.push((spec, input.value()));
    }
    let (mut argv, command) = match input.below(4) {
        0 => (vec![], Command::Run),
        1 => (vec!["config", "validate"], Command::Validate),
        2 => (vec!["config", "show"], Command::Show { effective: false }),
        _ => (
            vec!["config", "show", "--effective"],
            Command::Show { effective: true },
        ),
    };
    let mut argv: Vec<String> = argv.drain(..).map(str::to_owned).collect();
    for (spec, value) in &chosen {
        let Some(flag) = spec.flag else { continue };
        if input.below(2) == 0 {
            argv.push(format!("{flag}={value}"));
        } else {
            argv.push(flag.to_owned());
            argv.push(value.clone());
        }
    }
    match Args::parse(argv.clone()) {
        Ok(parsed_args) => {
            assert_eq!(parsed_args.command, command, "{argv:?}");
            let parsed: Vec<_> = parsed_args
                .flags
                .iter()
                .map(|(s, v)| (s.key, v.as_str()))
                .collect();
            let given: Vec<_> = chosen.iter().map(|(s, v)| (s.key, v.as_str())).collect();
            assert_eq!(parsed, given, "{argv:?}");
        }
        Err(rejected) => panic!(
            "{argv:?} sets each option flag once but was rejected: {:?}",
            rejected.problem
        ),
    }
}

fn cores(input: &mut Input<'_>) -> NonZeroUsize {
    const CORES: [usize; 10] = [1, 2, 4, 5, 6, 8, 64, 1024, 1026, 4096];
    let cores = match input.below(2) {
        0 => *input.pick(&CORES),
        _ => usize::from(input.u16()),
    };
    NonZeroUsize::new(cores).unwrap_or(NonZeroUsize::MIN)
}

fn file(input: &mut Input<'_>) -> Option<ConfigFile> {
    const PATHS: [&str; 3] = [
        "deras.toml",
        "/etc/deras/deras.toml",
        "dir\nwith\u{1b}[2J control.toml",
    ];
    let text = match input.below(4) {
        0 => return None,
        1 => {
            let len = usize::from(input.u16());
            String::from_utf8_lossy(input.take(len)).into_owned()
        }
        _ => toml_text(input),
    };
    Some(ConfigFile {
        path: PathBuf::from(*input.pick(&PATHS)),
        text,
    })
}

/// A TOML document made of lines that are mostly well formed: section
/// headers, keys of every kind, and values of every TOML type.
fn toml_text(input: &mut Input<'_>) -> String {
    const SECTIONS: [&str; 10] = [
        "[runtime]",
        "[listen]",
        "[Runtime]",
        "[runtime.shards]",
        "[data_dir]",
        "[\"runtime\"]",
        "[ runtime . extra ]",
        "[[runtime]]",
        "[listen.native]",
        "[]",
    ];
    const OTHERS: [&str; 12] = [
        "true",
        "1.5",
        "inf",
        "nan",
        "1979-05-27",
        "07:32:00",
        "[1, 2]",
        "[]",
        "{ shards = 1 }",
        "{}",
        "\"\"\"multi\nline\"\"\"",
        "'''raw'''",
    ];
    let lines = input.below(12);
    let mut text = String::new();
    for _ in 0..lines {
        match input.below(8) {
            0 => text.push_str(input.pick(&SECTIONS)),
            1 => text.push_str(&input.text(40)),
            _ => {
                let key = key(input);
                let value = match input.below(6) {
                    0 => (*input.pick(&OTHERS)).to_owned(),
                    1 => literal_integer(input),
                    _ => literal_string(input),
                };
                text.push_str(&key);
                text.push_str(" = ");
                text.push_str(&value);
            }
        }
        text.push_str(if input.below(8) == 0 { "\r\n" } else { "\n" });
    }
    text
}

/// A key: an option's dotted key or its name in its table, a near miss, or
/// a quoted key holding anything.
fn key(input: &mut Input<'_>) -> String {
    const NEAR: [&str; 8] = [
        "runtime.shard",
        "Runtime.shards",
        "data-dir",
        "runtime.drain_timeout",
        "listen.native.port",
        "runtime",
        "\"runtime\".\"shards\"",
        "runtime . shards",
    ];
    let spec = input.pick(&OPTIONS);
    match input.below(6) {
        0 | 1 => spec.key.to_owned(),
        2 => spec.name().to_owned(),
        3 => (*input.pick(&NEAR)).to_owned(),
        // A quoted key holding a dot names one key with a dot in it.
        4 => quote(spec.key),
        _ => quote(&input.value()),
    }
}

/// A TOML integer, written in decimal, hexadecimal, octal, or binary.
fn literal_integer(input: &mut Input<'_>) -> String {
    let n = u64::from(input.u16()) * u64::from(input.byte());
    match input.below(6) {
        0 => format!("0x{n:x}"),
        1 => format!("0o{n:o}"),
        2 => format!("0b{n:b}"),
        3 => format!("+{n}"),
        4 => format!("-{n}"),
        _ => n.to_string(),
    }
}

/// A value written as a TOML string of one of the four kinds, or bare.
fn literal_string(input: &mut Input<'_>) -> String {
    let value = input.value();
    let plain = !value.contains(|c: char| c == '\'' || c.is_control());
    match input.below(5) {
        0 if plain => format!("'{value}'"),
        1 if plain => format!("'''{value}'''"),
        2 => format!("\"\"\"{}\"\"\"", quote(&value).trim_matches('"')),
        3 => value,
        _ => quote(&value),
    }
}

fn environment(input: &mut Input<'_>) -> Vec<(OsString, OsString)> {
    const NAMES: [&str; 8] = [
        "DERAS_CONFIG",
        "DERAS_FAULT",
        "DERAS_RUNTIME_SHARD",
        "DERAS_",
        "deras_runtime_shards",
        "DERAS_\u{1b}[31m",
        "DERAS_DATA\nDIR",
        "PATH",
    ];
    let count = input.below(6);
    let mut env = Vec::with_capacity(count);
    for _ in 0..count {
        let name = match input.below(5) {
            0 | 1 => input.pick(&OPTIONS).env.to_owned(),
            2 => (*input.pick(&NAMES)).to_owned(),
            3 => format!("DERAS_{}", input.text(100)),
            _ => input.text(20),
        };
        let value = match input.below(8) {
            0 => not_utf8(input),
            _ => OsString::from(input.value()),
        };
        // A process has each variable once.
        let name = OsString::from(name);
        if !env.iter().any(|(known, _)| *known == name) {
            env.push((name, value));
        }
    }
    env
}

#[cfg(unix)]
fn not_utf8(input: &mut Input<'_>) -> OsString {
    use std::os::unix::ffi::OsStringExt as _;
    let mut bytes = input.take(4).to_vec();
    bytes.push(0xff);
    OsString::from_vec(bytes)
}

#[cfg(not(unix))]
fn not_utf8(input: &mut Input<'_>) -> OsString {
    OsString::from(input.value())
}

/// Option flags as the command line hands them over, repeats included:
/// the parser rejects a repeated flag, but the loader must not rely on that.
fn flags(input: &mut Input<'_>) -> Vec<(&'static Spec, String)> {
    let flagged: Vec<&'static Spec> = OPTIONS.iter().filter(|s| s.flag.is_some()).collect();
    let count = input.below(5);
    (0..count)
        .map(|_| (*input.pick(&flagged), input.value()))
        .collect()
}

/// A problem says what happened, on one line of bounded length, and what
/// to do, and stays free of raw control characters when rendered.
fn check_problem(what: &str, fix: &str, context: &dyn std::fmt::Debug) {
    assert!(
        !what.trim().is_empty(),
        "a problem without words: {context:?}"
    );
    assert!(!fix.trim().is_empty(), "`{what}` has no fix: {context:?}");
    for (part, text) in [("message", what), ("fix", fix)] {
        assert!(
            !text.contains(['\n', '\r']),
            "the {part} `{text}` breaks the line: {context:?}"
        );
        assert!(
            text.chars().count() <= MAX_HEADLINE_CHARS,
            "the {part} is {} characters long: {context:?}",
            text.chars().count()
        );
    }
    let rendered = deras_term::Diagnostic::error(what, fix).render(Painter::PLAIN);
    assert!(
        !rendered.contains(|c: char| c.is_control() && c != '\n'),
        "{rendered:?}"
    );
}

fn check_problems(problems: &[Problem], file: Option<&ConfigFile>) {
    for problem in problems {
        check_problem(&problem.headline(), &problem.fix, problem);
        if let (Some(Source::File { line, .. }), Some(file)) = (&problem.source, file) {
            // A file ending without a line break still has its last line.
            let lines = file.text.split('\n').count();
            assert!(
                (1..=lines).contains(line),
                "line {line} of a file of {lines} lines: {problem:?}"
            );
        }
    }
}

fn check_invalid(invalid: &Invalid, file: Option<&ConfigFile>) {
    assert!(!invalid.problems.is_empty(), "invalid without a problem");
    check_problems(&invalid.problems, file);
    check_problems(&invalid.warnings, file);
    let path = file.map(|f| f.path.as_path());
    let doc = validation_json(path, &invalid.problems, &invalid.warnings);
    let json = parse_json(&doc);
    assert_eq!(json["kind"], "config_validation");
    assert_eq!(json["valid"], false);
    assert_eq!(
        json["errors"].as_array().map(Vec::len),
        Some(invalid.problems.len())
    );
    assert_eq!(
        json["warnings"].as_array().map(Vec::len),
        Some(invalid.warnings.len())
    );
}

fn check_loaded(loaded: &Loaded, inputs: &Inputs<'_>) {
    check_problems(&loaded.warnings, inputs.file);
    let node = &loaded.node;
    assert!(
        (1..=MAX_SHARDS).contains(&node.shards),
        "{} shards",
        node.shards
    );
    let port = usize::from(node.listen.port());
    assert!(
        port == 0 || u16::try_from(port + node.shards - 1).is_ok(),
        "shard ports run past 65535: {node:?}"
    );
    let file_values = inputs.file.map(file_oracle);
    for spec in &OPTIONS {
        let (value, source) = (spec.get)(&loaded.config);
        let flag = inputs.flags.iter().rev().find(|(s, _)| s.key == spec.key);
        let env = inputs
            .env
            .iter()
            .rev()
            .find(|(name, _)| name.to_str() == Some(spec.env));
        let from_file = file_values
            .as_ref()
            .and_then(|values| values.iter().find(|(key, _)| *key == spec.key));
        match (flag, env, from_file) {
            (Some((_, text)), _, _) => {
                assert!(
                    matches!(source, Source::Flag(_)),
                    "{}: {source:?}",
                    spec.key
                );
                assert_eq!(value, parsed(spec, text), "{}", spec.key);
            }
            (None, Some((_, text)), _) => {
                assert_eq!(*source, Source::Env(spec.env), "{}", spec.key);
                let text = text.to_str().unwrap_or_default();
                assert_eq!(value, parsed(spec, text), "{}", spec.key);
            }
            (None, None, Some((_, text))) => {
                assert!(
                    matches!(source, Source::File { .. }),
                    "{} is set in the file but comes from {source:?}",
                    spec.key
                );
                assert_eq!(value, parsed(spec, text), "{}", spec.key);
            }
            (None, None, None) => {
                assert_eq!(*source, Source::Default, "{}", spec.key);
            }
        }
    }
    round_trip(loaded, inputs, false);
    round_trip(loaded, inputs, true);
}

/// The value `spec` takes from `text`, which the loader accepted.
fn parsed(spec: &Spec, text: &str) -> Value {
    let mut config = Config::default();
    assert!(
        (spec.set)(&mut config, text, Source::Default).is_ok(),
        "{} took `{text}` from one source but not another",
        spec.key
    );
    (spec.get)(&config).0
}

/// The text of each option the file sets, found the way TOML defines keys:
/// `runtime.shards` is the key `shards` in the table `runtime`, while the
/// quoted key `"runtime.shards"` is a different key with a dot in its name.
fn file_oracle(file: &ConfigFile) -> Vec<(&'static str, String)> {
    let Ok(root) = DeTable::parse(&file.text) else {
        return Vec::new();
    };
    let root = root.into_inner();
    let mut found = Vec::new();
    for spec in &OPTIONS {
        let value = match spec.section() {
            None => lookup(&root, spec.key),
            Some(section) => match lookup(&root, section) {
                Some(DeValue::Table(table)) => lookup(table, spec.name()),
                _ => None,
            },
        };
        let text = match value {
            Some(DeValue::String(text)) => text.to_string(),
            Some(DeValue::Integer(int)) => match i128::from_str_radix(int.as_str(), int.radix()) {
                Ok(n) => n.to_string(),
                Err(_) => continue,
            },
            _ => continue,
        };
        found.push((spec.key, text));
    }
    found
}

fn lookup<'t, 'i>(table: &'t DeTable<'i>, key: &str) -> Option<&'t DeValue<'i>> {
    table
        .iter()
        .find(|(k, _)| k.get_ref().as_ref() == key)
        .map(|(_, v)| v.get_ref())
}

/// `config show` loads back to the same values, and its JSON form is valid
/// and holds them too.
fn round_trip(loaded: &Loaded, inputs: &Inputs<'_>, effective: bool) {
    let text = show(loaded, effective, Painter::PLAIN);
    assert!(
        !text.contains(|c: char| c.is_control() && c != '\n'),
        "{text:?}"
    );
    let shown = ConfigFile {
        path: PathBuf::from("shown.toml"),
        text,
    };
    let reloaded = match config::load(&Inputs {
        file: Some(&shown),
        env: &[],
        flags: &[],
        cores: inputs.cores,
        memory: inputs.memory,
    }) {
        Ok(reloaded) => reloaded,
        Err(invalid) => panic!(
            "`config show` printed a configuration that does not load:\n{}\n{:?}",
            shown.text, invalid.problems
        ),
    };
    assert_eq!(reloaded.node, loaded.node, "{}", shown.text);
    let json = parse_json(&show_json(loaded, effective));
    assert_eq!(json["kind"], "config");
    assert_eq!(json["effective"], effective);
    let listed = json["options"].as_array().cloned().unwrap_or_default();
    let mut rows = listed.iter();
    for spec in &OPTIONS {
        let (mut value, source) = (spec.get)(&loaded.config);
        if effective && spec.key == config::SHARDS {
            value = Value::Integer(u64::try_from(loaded.node.shards).unwrap_or(u64::MAX));
        }
        if effective && spec.key == config::CACHE_BYTES {
            value = Value::Integer(loaded.node.cache_bytes);
        }
        let (again, again_source) = (spec.get)(&reloaded.config);
        let is_shown = effective || *source != Source::Default;
        if is_shown {
            assert_eq!(again, value, "{}:\n{}", spec.key, shown.text);
            assert!(
                matches!(again_source, Source::File { .. }),
                "{} is shown but did not load from the file:\n{}",
                spec.key,
                shown.text
            );
            let row = rows.next().cloned().unwrap_or_default();
            assert_eq!(row["key"], spec.key);
            match &value {
                Value::String(text) => assert_eq!(row["value"], text.as_str()),
                Value::Integer(n) => assert_eq!(row["value"], *n),
            }
        } else {
            assert_eq!(*again_source, Source::Default, "{}", spec.key);
            assert_eq!(again, value, "{}", spec.key);
        }
    }
    assert!(rows.next().is_none(), "JSON lists more options than shown");
}

fn parse_json(doc: &str) -> serde_json::Value {
    assert!(
        doc.ends_with('\n') && doc.trim_end().lines().count() == 1,
        "not one line: {doc:?}"
    );
    match serde_json::from_str(doc) {
        Ok(value) => value,
        Err(e) => panic!("not JSON ({e}): {doc}"),
    }
}

mod session;

pub use session::{hello, new_session, session};

#[cfg(test)]
mod tests;
