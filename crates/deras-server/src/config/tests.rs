// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::os::unix::ffi::OsStringExt as _;

use super::*;

/// What the process may use: 16 GiB.
const MEMORY: u64 = 16 << 30;

fn cores(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn env(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect()
}

fn file(text: &str) -> ConfigFile {
    ConfigFile {
        path: PathBuf::from("deras.toml"),
        text: text.to_owned(),
    }
}

fn run(
    file: Option<&ConfigFile>,
    env: &[(&str, &str)],
    flags: &[(&str, &str)],
) -> Result<Loaded, Invalid> {
    let env = super::tests::env(env);
    let flags: Vec<_> = flags
        .iter()
        .map(|(flag, value)| (by_flag(flag).unwrap(), (*value).to_owned()))
        .collect();
    load(&Inputs {
        file,
        env: &env,
        flags: &flags,
        cores: cores(8),
        memory: Some(MEMORY),
    })
}

/// A problem as text: its headline and its fix.
fn text(problem: &Problem) -> String {
    format!("{}\n  fix: {}", problem.headline(), problem.fix)
}

fn problems(result: Result<Loaded, Invalid>) -> String {
    let invalid = result.unwrap_err();
    invalid
        .problems
        .iter()
        .map(text)
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn defaults_need_no_input() {
    let loaded = run(None, &[], &[]).unwrap();
    assert_eq!(loaded.config, Config::default());
    assert_eq!(
        loaded.node,
        Node {
            data_dir: PathBuf::from("deras-data"),
            listen: "127.0.0.1:7400".parse().unwrap(),
            shards: 6,
            cores: cores(8),
            driver: Driver::Auto,
            drain_timeout: Duration::from_secs(5),
            space: deras_storage::SpaceConfig::DEFAULT,
            memory: Some(MEMORY),
            cache_bytes: MEMORY / 4,
            scrub_bytes_per_sec: 8 << 20,
        }
    );
    assert!(loaded.warnings.is_empty(), "{:?}", loaded.warnings);
    assert_eq!(loaded.file, None);
}

#[test]
fn flags_beat_the_environment_which_beats_the_file() {
    let toml = file(
        "data_dir = \"/srv/file\"\n[runtime]\nshards = 2\ndriver = \"io_uring\"\n\
         drain_timeout_ms = 100\n",
    );
    let loaded = run(
        Some(&toml),
        &[
            ("DERAS_RUNTIME_SHARDS", "3"),
            ("DERAS_RUNTIME_DRIVER", "polling"),
        ],
        &[("--shards", "4")],
    )
    .unwrap();
    let c = &loaded.config;
    let at = |line| Source::File {
        path: PathBuf::from("deras.toml"),
        line,
    };
    assert_eq!(c.data_dir.source, at(1));
    assert_eq!(
        c.drain_timeout,
        Setting {
            value: Duration::from_millis(100),
            source: at(5)
        }
    );
    assert_eq!(c.driver.source, Source::Env("DERAS_RUNTIME_DRIVER"));
    assert_eq!(c.shards.source, Source::Flag("--shards"));
    assert_eq!(loaded.node.shards, 4);
    assert_eq!(loaded.node.data_dir, PathBuf::from("/srv/file"));
    assert_eq!(loaded.node.driver, Driver::Polling);
    assert_eq!(loaded.node.drain_timeout, Duration::from_millis(100));
    assert_eq!(loaded.file, Some(PathBuf::from("deras.toml")));
}

#[test]
fn every_problem_is_reported_at_once() {
    let toml = file("[runtime]\nshards = 0\nshard = 2\ndriver = 1\n[tls]\ncert = \"x\"\n");
    let text = problems(run(
        Some(&toml),
        &[("DERAS_RUNTIME_DRAIN_TIMEOUT_MS", "soon")],
        &[("--listen", "localhost")],
    ));
    insta::assert_snapshot!(text, @r#"
    runtime.shards (deras.toml:2): `0` is not accepted
      fix: set it to "auto" or a whole number from 1 to 1024
    runtime.shard (deras.toml:3): unknown option
      fix: rename it to `runtime.shards`, or remove it
    runtime.driver (deras.toml:4): expected a string, found an integer
      fix: set it to "auto", "io_uring", or "polling"
    tls (deras.toml:5): unknown option
      fix: remove it; `deras config reference` lists every option
    runtime.drain_timeout_ms (environment variable DERAS_RUNTIME_DRAIN_TIMEOUT_MS): `soon` is not accepted
      fix: set it to a whole number of milliseconds from 0 to 600000
    listen.native (flag --listen): `localhost` is not accepted
      fix: set it to an IP address and port, such as "0.0.0.0:7400" or "[::]:7400"
    "#);
}

#[test]
fn toml_syntax_errors_point_at_their_line() {
    let toml = file("data_dir = \"/srv\"\n[runtime\nshards = 2\n");
    let problems = run(Some(&toml), &[], &[]).unwrap_err().problems;
    assert_eq!(problems.len(), 1);
    let problem = &problems[0];
    assert_eq!(problem.option, None);
    assert_eq!(
        problem.source,
        Some(Source::File {
            path: PathBuf::from("deras.toml"),
            line: 2
        })
    );
    assert!(
        problem.what.starts_with("the file is not valid TOML: "),
        "{problem:?}"
    );
    assert_eq!(problem.fix, "correct the TOML syntax at that line");
}

#[test]
fn file_values_must_have_the_right_type() {
    let cases = [
        ("data_dir = 1", "expected a string, found an integer"),
        (
            "[runtime]\ndrain_timeout_ms = \"5\"",
            "expected a integer, found a string",
        ),
        (
            "[runtime]\nshards = 1.0",
            "expected a integer or \"auto\", found a float",
        ),
        ("[runtime]\nshards = true", "found a boolean"),
        ("[runtime]\nshards = 1979-05-27", "found a date or time"),
        ("[runtime]\nshards = [1]", "found an array"),
        ("[runtime]\nshards = { n = 1 }", "found a table"),
        (
            "[runtime]\nshards = 999999999999999999999999999999999999999999",
            "an integer that does not fit",
        ),
    ];
    for (text, expected) in cases {
        let text = problems(run(Some(&file(text)), &[], &[]));
        assert!(text.contains(expected), "{text}");
    }
}

#[test]
fn file_integers_may_use_any_toml_form() {
    let cases = [
        ("0x10", 16),
        ("0o20", 16),
        ("0b10000", 16),
        ("1_6", 16),
        ("+16", 16),
    ];
    for (literal, shards) in cases {
        let toml = file(&format!("[runtime]\nshards = {literal}\n"));
        let loaded = run(Some(&toml), &[], &[]).unwrap();
        assert_eq!(loaded.node.shards, shards, "{literal}");
    }
    let toml = file("[runtime]\nshards = -1\n");
    assert!(problems(run(Some(&toml), &[], &[])).contains("`-1` is not accepted"));
    let toml = file("[runtime]\nshards = \"auto\"\n");
    assert_eq!(run(Some(&toml), &[], &[]).unwrap().node.shards, 6);
}

#[test]
fn dotted_keys_and_inline_tables_work_like_sections() {
    let toml = file("runtime.shards = 3\nlisten = { native = \"0.0.0.0:9000\" }\n");
    let loaded = run(Some(&toml), &[], &[]).unwrap();
    assert_eq!(loaded.node.shards, 3);
    assert_eq!(loaded.node.listen, "0.0.0.0:9000".parse().unwrap());
}

#[test]
fn only_known_tables_are_opened() {
    // `data_dir` is a top-level option, not a table; `runtime.x.y` is too deep.
    let toml = file("[data_dir]\npath = \"/srv\"\n[runtime.extra]\nshards = 1\n");
    let text = problems(run(Some(&toml), &[], &[]));
    assert!(
        text.contains("data_dir (deras.toml:1): expected a string, found a table"),
        "{text}"
    );
    assert!(
        text.contains("runtime.extra (deras.toml:3): unknown option"),
        "{text}"
    );
}

#[test]
fn unknown_environment_variables_are_warnings() {
    let loaded = run(
        None,
        &[
            ("DERAS_RUNTIME_SHRADS", "4"),
            ("DERAS_SOMETHING_ELSE", "1"),
            ("DERAS_CONFIG", "x.toml"),
            ("DERAS_CONTAINER", "1"),
            ("DERAS_FAULT", "none"),
            ("DERAS_SERVERS", "deras://a:7400"),
            ("PATH", "/bin"),
        ],
        &[],
    )
    .unwrap();
    let warnings: Vec<_> = loaded.warnings.iter().map(text).collect();
    insta::assert_snapshot!(warnings.join("\n"), @"
    DERAS_RUNTIME_SHRADS is not a configuration option, so it is ignored
      fix: rename it to DERAS_RUNTIME_SHARDS, or unset it
    DERAS_SOMETHING_ELSE is not a configuration option, so it is ignored
      fix: unset it; `deras config reference` lists every option
    ");
    assert_eq!(loaded.config, Config::default());
}

#[test]
fn environment_values_must_be_utf8() {
    let env = vec![(
        OsString::from("DERAS_DATA_DIR"),
        OsString::from_vec(vec![b'/', 0xff]),
    )];
    let problems = load(&Inputs {
        file: None,
        env: &env,
        flags: &[],
        cores: cores(1),
        memory: Some(MEMORY),
    })
    .unwrap_err()
    .problems;
    assert_eq!(
        text(&problems[0]),
        "data_dir (environment variable DERAS_DATA_DIR): the value is not valid UTF-8\n  fix: set \
         it to the path of a directory"
    );
    // A variable whose name is not UTF-8 is not ours.
    let env = vec![(OsString::from_vec(vec![b'D', 0xff]), OsString::from("1"))];
    assert!(
        load(&Inputs {
            file: None,
            env: &env,
            flags: &[],
            cores: cores(1),
            memory: Some(MEMORY),
        })
        .is_ok()
    );
}

#[test]
fn the_last_shard_must_have_a_port() {
    let flags =
        |port: &str, shards: &str| run(None, &[], &[("--listen", port), ("--shards", shards)]);
    assert!(flags("127.0.0.1:65533", "2").is_ok());
    assert!(flags("127.0.0.1:65534", "1").is_ok());
    assert!(flags("127.0.0.1:0", "1024").is_ok());
    assert!(flags("127.0.0.1:65535", "1").is_err());
    insta::assert_snapshot!(problems(flags("127.0.0.1:65534", "3")), @"
    listen.native (flag --listen): port 65534 and a port for each of 3 shards need ports up to 65537, past the last port, 65535
      fix: use a port of at most 65532, fewer shards, or port 0 for any free ports
    ");
}

#[test]
fn cross_checks_wait_for_the_options_to_be_valid() {
    // The bad driver is reported alone, not with a port clash computed from it.
    let text = problems(run(
        None,
        &[("DERAS_RUNTIME_DRIVER", "x")],
        &[("--listen", "127.0.0.1:65535"), ("--shards", "2")],
    ));
    assert!(text.starts_with("runtime.driver"), "{text}");
    assert!(!text.contains("listen.native"), "{text}");
}

#[test]
fn the_data_directory_may_be_missing_but_not_a_file() {
    let dir = std::env::temp_dir().join(format!("deras-config-dir-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let not_a_dir = dir.join("file");
    std::fs::write(&not_a_dir, b"").unwrap();

    let missing = dir.join("missing");
    let under_a_file = not_a_dir.join("data");
    let ok = |path: &Path| run(None, &[], &[("--data-dir", path.to_str().unwrap())]);
    assert!(ok(&dir).is_ok());
    assert!(ok(&missing).is_ok());
    assert!(!missing.exists(), "loading must not create the directory");
    let text = problems(ok(&not_a_dir));
    assert_eq!(
        text,
        format!(
            "data_dir (flag --data-dir): {} exists and is not a directory\n  fix: point it at a \
             directory, or at a path that does not exist yet",
            not_a_dir.display()
        )
    );
    let text = problems(ok(&under_a_file));
    assert!(
        text.starts_with(&format!(
            "data_dir (flag --data-dir): {} cannot be checked: ",
            under_a_file.display()
        )),
        "{text}"
    );
    assert!(
        text.ends_with("\n  fix: point it at a directory the node can reach"),
        "{text}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn caches_take_a_quarter_of_the_memory() {
    let mut config = Config::default();
    assert_eq!(config.cache_bytes(6, Some(MEMORY)), 4 << 30);
    // Each shard needs a little, and not every system says what it has.
    assert_eq!(config.cache_bytes(6, Some(256 << 20)), 96 << 20);
    assert_eq!(config.cache_bytes(3, None), 384 << 20);
    config.cache.value = CacheSize::Bytes(7);
    assert_eq!(config.cache_bytes(6, Some(MEMORY)), 7);
}

#[test]
fn a_shard_gets_its_part_of_the_caches() {
    let env = [("DERAS_STORAGE_CACHE_BYTES", "2147483648")];
    let data = run(None, &env, &[]).unwrap().node.data();
    // Of 6 shards on 8 CPUs, and the newest batches get most of it.
    let each = (2 << 30) / 6;
    assert_eq!(data.segment_cache.capacity_bytes, each / 4);
    assert_eq!(data.tail_cache_bytes, each - each / 4);
    assert_eq!(data.memory_bytes() >> 30, 0);
}

#[test]
fn caches_that_cannot_work_are_refused() {
    let problem = |bytes: &str| {
        let env = [("DERAS_STORAGE_CACHE_BYTES", bytes)];
        problems(run(None, &env, &[]))
    };
    // The least it may be for 6 shards.
    let least = [("DERAS_STORAGE_CACHE_BYTES", "100663296")];
    assert!(run(None, &least, &[]).is_ok());
    insta::assert_snapshot!(problem("1000000"), @"
    storage.cache_bytes (environment variable DERAS_STORAGE_CACHE_BYTES): 1000000 bytes are too few for the caches of 6 shards
      fix: use at least 100663296, 16 MiB for each shard, or fewer shards
    ");
    insta::assert_snapshot!(problem("17179869184"), @r#"
    storage.cache_bytes (environment variable DERAS_STORAGE_CACHE_BYTES): 17179869184 bytes are all of the 17179869184 bytes of memory the node may use
      fix: use 8589934592 or less, half of it, or "auto"
    "#);
    insta::assert_snapshot!(problem("2GiB"), @r#"
    storage.cache_bytes (environment variable DERAS_STORAGE_CACHE_BYTES): `2GiB` is not accepted
      fix: set it to "auto" or a whole number of bytes, at least 16 MiB for each shard
    "#);
}

#[test]
fn auto_sizing_follows_plan_5_20() {
    let count = |shards: Shards, reserved: usize, n: usize| {
        let mut config = Config::default();
        config.shards.value = shards;
        config.control_plane_cores.value = reserved;
        config.shard_count(cores(n))
    };
    // Up to 4 CPUs, the control plane shares cores with the shards.
    assert_eq!(count(Shards::Auto, 2, 1), 1);
    assert_eq!(count(Shards::Auto, 2, 4), 4);
    assert_eq!(count(Shards::Auto, 2, 5), 3);
    assert_eq!(count(Shards::Auto, 2, 64), 62);
    assert_eq!(count(Shards::Auto, 0, 64), 64);
    assert_eq!(count(Shards::Auto, 6, 6), 1);
    assert_eq!(count(Shards::Auto, 64, 8), 1);
    assert_eq!(count(Shards::Auto, 2, 5000), MAX_SHARDS);
    let three = Shards::Count(NonZeroUsize::new(3).unwrap());
    assert_eq!(count(three, 2, 64), 3);
    assert_eq!(count(three, 2, 1), 3);
}

#[test]
fn problems_display_what_they_know() {
    let problem = |option: Option<&str>, source: Option<Source>| Problem {
        option: option.map(str::to_owned),
        source,
        what: String::from("bad"),
        fix: String::from("fix it"),
    };
    assert_eq!(text(&problem(None, None)), "bad\n  fix: fix it");
    assert_eq!(text(&problem(Some("a.b"), None)), "a.b: bad\n  fix: fix it");
    assert_eq!(
        text(&problem(None, Some(Source::Default))),
        "default: bad\n  fix: fix it"
    );
    assert_eq!(
        text(&problem(Some("a.b"), Some(Source::Flag("--x")))),
        "a.b (flag --x): bad\n  fix: fix it"
    );
}

#[test]
fn read_file_is_bounded_and_checked() {
    let dir = std::env::temp_dir().join(format!("deras-config-read-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("deras.toml");

    std::fs::write(&path, b"data_dir = \"/srv\"\n").unwrap();
    let read = read_file(&path).unwrap();
    assert_eq!(read.path, path);
    assert_eq!(read.text, "data_dir = \"/srv\"\n");

    let exact = usize::try_from(MAX_FILE_BYTES).unwrap();
    std::fs::write(&path, vec![b'#'; exact]).unwrap();
    assert_eq!(read_file(&path).unwrap().text.len(), exact);
    std::fs::write(&path, vec![b'#'; exact + 1]).unwrap();
    let problem = read_file(&path).unwrap_err();
    assert!(
        problem.what.ends_with("is larger than 1048576 bytes"),
        "{problem:?}"
    );

    std::fs::write(&path, b"ok = 1\n\xff").unwrap();
    let problem = read_file(&path).unwrap_err();
    assert!(
        problem.what.ends_with("is not UTF-8 (at byte 7)"),
        "{problem:?}"
    );
    assert_eq!(problem.fix, "save it as UTF-8, as TOML requires");

    let problem = read_file(&dir.join("missing.toml")).unwrap_err();
    assert!(
        problem.what.contains("cannot open the configuration file"),
        "{problem:?}"
    );
    assert_eq!(problem.option, None);

    // A directory opens on Linux but cannot be read.
    let problem = read_file(&dir).unwrap_err();
    assert!(
        problem.what.contains("cannot read the configuration file"),
        "{problem:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn suggestions_are_for_typos_only() {
    let keys = ["runtime.shards", "runtime.driver", "data_dir"];
    assert_eq!(
        suggest("runtime.shard", keys.into_iter()),
        Some("runtime.shards")
    );
    assert_eq!(
        suggest("RUNTIME.DRIVRE", keys.into_iter()),
        Some("runtime.driver")
    );
    assert_eq!(suggest("datadir", keys.into_iter()), Some("data_dir"));
    assert_eq!(suggest("tls", keys.into_iter()), None);
    assert_eq!(suggest("runtime.cpus", keys.into_iter()), None);
    // A key cut short points at the only option it starts.
    let keys = ["runtime.driver", "runtime.drain_timeout_ms"];
    assert_eq!(
        suggest("runtime.drain", keys.into_iter()),
        Some("runtime.drain_timeout_ms")
    );
    // Two options start with it, so the closest one wins.
    assert_eq!(
        suggest("runtime.dr", keys.into_iter()),
        Some("runtime.driver")
    );
    assert_eq!(
        suggest("runtime.drive", keys.into_iter()),
        Some("runtime.driver")
    );
}

#[test]
fn distance_counts_edits_and_swaps() {
    assert_eq!(distance("", ""), 0);
    assert_eq!(distance("abc", ""), 3);
    assert_eq!(distance("", "abc"), 3);
    assert_eq!(distance("kitten", "sitting"), 3);
    assert_eq!(distance("flaw", "lawn"), 2);
    // Deletions and insertions inside the strings, not only at the ends.
    assert_eq!(distance("abcd", "a"), 3);
    assert_eq!(distance("a", "abcd"), 3);
    assert_eq!(distance("abxcd", "abcd"), 1);
    assert_eq!(distance("abcd", "abxcd"), 1);
    assert_eq!(distance("Shards", "shards"), 0);
    assert_eq!(distance("shwo", "show"), 1);
    assert_eq!(distance("xy", "yx"), 1);
    assert_eq!(distance("abc", "ca"), 3);
    assert_eq!(distance("shards", "shrads"), 1);
    assert_eq!(distance(&"a".repeat(65), "a"), usize::MAX);
    assert_eq!(distance("a", &"a".repeat(65)), usize::MAX);
    assert_eq!(distance(&"a".repeat(64), &"a".repeat(64)), 0);
}

#[test]
fn long_values_are_shortened() {
    assert_eq!(shorten("short"), "short");
    let exact = "é".repeat(MAX_QUOTED);
    assert_eq!(shorten(&exact), exact);
    let long = "é".repeat(MAX_QUOTED + 1);
    assert_eq!(shorten(&long), format!("{exact}..."));
    // Control characters cannot break up or recolour the output.
    assert_eq!(shorten("a\nb\t\u{1b}[31m\"c\""), "a\\nb\\t\\u{1b}[31m\"c\"");
}

#[test]
fn sources_display() {
    assert_eq!(Source::Default.to_string(), "default");
    assert_eq!(
        Source::File {
            path: PathBuf::from("/etc/deras.toml"),
            line: 7
        }
        .to_string(),
        "/etc/deras.toml:7"
    );
    assert_eq!(
        Source::Env("DERAS_X").to_string(),
        "environment variable DERAS_X"
    );
    assert_eq!(Source::Flag("--x").to_string(), "flag --x");
}

#[test]
fn escapes_count_toward_the_cut() {
    // Each escape takes several characters; the quoted piece stays within
    // the limit and no escape is cut in half.
    let quoted = shorten(&"\u{1b}".repeat(MAX_QUOTED));
    assert_eq!(quoted, format!("{}...", "\\u{1b}".repeat(MAX_QUOTED / 6)));
    assert_eq!(shorten("ab\u{202e}cd"), "ab\\u{202e}cd");
    assert_eq!(quote_back("abcdef", 3), "abc...");
    assert_eq!(quote_back("abc", 3), "abc");
    assert_eq!(quote_back("a\nb", 2), "a...");
}

/// #136, found by the `config` fuzz target: a quoted key with a dot is one
/// key, so it is not the option, and a file cannot set an option twice.
#[test]
fn a_quoted_key_with_a_dot_is_not_an_option() {
    let toml = file("\"runtime.shards\" = 3\n[runtime]\nshards = 2\n");
    insta::assert_snapshot!(problems(run(Some(&toml), &[], &[])), @r#"
    runtime.shards (deras.toml:1): a quoted key with a dot names no option
      fix: remove the quotes, as in `runtime.shards`, or write `shards` under `[runtime]`
    "#);
    let toml = file("\"data_dir.x\" = \"d\"\n\"data_dir\" = \"d\"\n");
    insta::assert_snapshot!(problems(run(Some(&toml), &[], &[])), @r#"
    data_dir.x (deras.toml:1): a quoted key with a dot names no option
      fix: remove it; `deras config reference` lists every option
    "#);
    // Quoting each part is the same as writing it bare.
    let toml = file("\"runtime\".\"shards\" = 2\n\"data_dir\" = \"d\"\n");
    let loaded = run(Some(&toml), &[], &[]).unwrap();
    assert_eq!(loaded.node.shards, 2);
    assert_eq!(loaded.node.data_dir, PathBuf::from("d"));
}

/// #137, found by the `config` fuzz target: names and paths from outside
/// are escaped and cut, so every problem stays on one short line.
#[test]
fn names_and_paths_from_outside_stay_on_one_line() {
    let name = format!("DERAS_X\n\u{1b}[2J{}", "Y".repeat(500));
    let loaded = run(None, &[(&name, "1")], &[]).unwrap();
    let what = &loaded.warnings[0].what;
    assert!(what.starts_with("DERAS_X\\n\\u{1b}[2JYYY"), "{what}");
    assert!(
        what.contains("YYY... is not a configuration option"),
        "{what}"
    );
    assert!(what.chars().count() < 150, "{what}");

    let key = format!("\"a\\nb{}\" = 1\n", "c".repeat(500));
    let invalid = run(Some(&file(&key)), &[], &[]).unwrap_err();
    let headline = invalid.problems[0].headline();
    assert!(headline.starts_with("a\\nbccc"), "{headline}");
    assert!(
        headline.ends_with("c... (deras.toml:1): unknown option"),
        "{headline}"
    );
    // The JSON output keeps the key as written, cut to the same length.
    let option = invalid.problems[0].option.as_deref().unwrap();
    assert!(
        option.starts_with("a\nbccc") && option.ends_with("c..."),
        "{option}"
    );

    let toml = ConfigFile {
        path: PathBuf::from("bad\nname.toml"),
        text: String::from("shards = 1\n"),
    };
    let invalid = run(Some(&toml), &[], &[]).unwrap_err();
    assert_eq!(
        invalid.problems[0].headline(),
        "shards (bad\\nname.toml:1): unknown option"
    );

    // A name too long for the file system cannot be checked.
    let dir = format!("{}\n", "d".repeat(300));
    let invalid = run(None, &[], &[("--data-dir", &dir)]).unwrap_err();
    let headline = invalid.problems[0].headline();
    assert!(
        headline.starts_with(&format!(
            "data_dir (flag --data-dir): {}...",
            "d".repeat(200)
        )),
        "{headline}"
    );
    assert!(headline.contains("... cannot be checked: "), "{headline}");
    let data_dir = std::env::temp_dir().join("deras-config-test-file\nname");
    std::fs::write(&data_dir, b"").unwrap();
    let path = data_dir.to_str().unwrap();
    let invalid = run(None, &[], &[("--data-dir", path)]).unwrap_err();
    std::fs::remove_file(&data_dir).unwrap();
    let headline = invalid.problems[0].headline();
    assert!(!headline.contains('\n'), "{headline}");
    assert!(
        headline.contains("file\\nname exists and is not a directory"),
        "{headline}"
    );
}

#[test]
fn the_disk_reserve_is_checked_by_the_storage_layer() {
    let error = run(None, &[("DERAS_STORAGE_DISK_RESERVE_PERCENT", "60")], &[]).unwrap_err();
    let expected = deras_storage::ConfigError::ReservePercent { found: 60 }.to_string();
    let problem = &error.problems[0];
    assert_eq!(
        problem.option.as_deref(),
        Some("storage.disk_reserve_percent")
    );
    assert_eq!(problem.what, expected);
    assert_eq!(
        problem.fix,
        "set it to a whole number of percent from 0 to 50"
    );

    let error = run(None, &[("DERAS_STORAGE_DISK_CHECK_INTERVAL_MS", "0")], &[]).unwrap_err();
    let expected = deras_storage::ConfigError::CheckInterval.to_string();
    assert_eq!(error.problems[0].what, expected);
    assert_eq!(
        error.problems[0].option.as_deref(),
        Some("storage.disk_check_interval_ms")
    );

    let loaded = run(
        None,
        &[
            ("DERAS_STORAGE_DISK_RESERVE_PERCENT", "10"),
            ("DERAS_STORAGE_DISK_CHECK_INTERVAL_MS", "250"),
            ("DERAS_STORAGE_SCRUB_BYTES_PER_SEC", "1048576"),
        ],
        &[],
    )
    .unwrap();
    assert_eq!(loaded.node.space.reserve_percent, 10);
    assert_eq!(loaded.node.space.check_interval, Duration::from_millis(250));
    assert_eq!(loaded.node.scrub_bytes_per_sec, 1 << 20);
}
