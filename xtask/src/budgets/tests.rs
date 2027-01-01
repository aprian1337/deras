// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::unwrap_used, reason = "tests")]

use std::path::Path;

use super::*;

const VALID: &str = r#"
[method]
runs = 5
settle_ms = 5000

[idle_memory]
limit_mib = 100
reason = "small machines"
notable_percent = 10
notable_min_kib = 1024

[partition_memory]
partitions = 10_000
limit_bytes = 8192
reason = "many streams"
notable_percent = 10
notable_min_bytes = 512

[time_to_ready]
limit_ms = 200
reason = "fast restarts"
notable_percent = 25
notable_min_ms = 5
"#;

fn budgets() -> Budgets {
    Budgets::parse(VALID).unwrap()
}

fn series(role: Role, driver: &str, samples: &[(u64, u64)]) -> Series {
    Series {
        role,
        driver: driver.to_owned(),
        samples: samples
            .iter()
            .map(|&(ready_us, rss_kib)| Sample {
                ready_us,
                rss_kib,
                hwm_kib: rss_kib + 8,
            })
            .collect(),
        partitions: Some(Partitions {
            count: 1000,
            before_kib: 8000,
            after_kib: 12_000,
        }),
        status: Some("serving on 4 shards".to_owned()),
        failure: None,
    }
}

#[test]
fn the_budgets_file_in_the_repository_parses() {
    let text = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join(BUDGETS_FILE),
    )
    .unwrap();
    let budgets = Budgets::parse(&text).unwrap();
    assert_eq!(budgets.idle_memory.limit, 100 * 1024);
    assert_eq!(budgets.time_to_ready.limit, 200_000);
    assert!(budgets.runs >= 3, "a median needs at least three starts");
}

#[test]
fn budgets_are_converted_to_kib_and_microseconds() {
    let budgets = budgets();
    assert_eq!(
        budgets.idle_memory,
        Budget {
            limit: 102_400,
            reason: "small machines".to_owned(),
            notable_percent: 10,
            notable_min: 1024,
        }
    );
    assert_eq!(
        budgets.time_to_ready,
        Budget {
            limit: 200_000,
            reason: "fast restarts".to_owned(),
            notable_percent: 25,
            notable_min: 5000,
        }
    );
    assert_eq!((budgets.runs, budgets.settle_ms), (5, 5000));
    assert_eq!(budgets.partitions, 10_000);
    assert_eq!(budgets.partition_memory.limit, 8192);
}

#[test]
fn a_bad_budgets_file_says_what_is_wrong() {
    let cases = [
        (
            "limit_mib = 100",
            "limit_mib = 0",
            "`idle_memory.limit_mib` must be a whole number above 0",
        ),
        (
            "limit_ms = 200",
            "limit_ms = -1",
            "`time_to_ready.limit_ms` must be a whole number above 0",
        ),
        (
            "limit_ms = 200",
            "limit_ms = \"200\"",
            "`time_to_ready.limit_ms` must be a whole number above 0",
        ),
        (
            "runs = 5",
            "",
            "`method.runs` must be a whole number above 0",
        ),
        (
            "reason = \"fast restarts\"",
            "reason = \"  \"",
            "`time_to_ready.reason` must say why",
        ),
        ("[method]", "[methods]", "missing the `[method]` table"),
    ];
    for (from, to, expected) in cases {
        let error = Budgets::parse(&VALID.replacen(from, to, 1)).unwrap_err();
        assert!(error.contains(expected), "{to:?}: {error}");
    }
    assert!(
        Budgets::parse("[method")
            .unwrap_err()
            .starts_with("not valid TOML")
    );
    let huge = VALID.replacen("limit_mib = 100", "limit_mib = 9223372036854775807", 1);
    assert!(Budgets::parse(&huge).unwrap_err().contains("too large"));
}

#[test]
fn memory_is_read_from_proc_status() {
    let status = "Name:\tderas-server\nVmPeak:\t  200000 kB\nVmHWM:\t    3404 kB\nVmRSS:\t    3364 kB\nRssAnon:\t 1000 kB\n";
    assert_eq!(status_kib(status, "VmRSS"), Some(3364));
    assert_eq!(status_kib(status, "VmHWM"), Some(3404));
    assert_eq!(status_kib(status, "VmSwap"), None);
    // A key is matched whole, not as a prefix of a longer one.
    assert_eq!(status_kib("VmRSSx:\t 1 kB\n", "VmRSS"), None);
    assert_eq!(status_kib("VmRSS:\t lots kB\n", "VmRSS"), None);
}

#[test]
fn the_nodes_address_is_read_from_its_log() {
    let line = "[shard-1] listening on 127.0.0.1:28802 and the shared port, driver polling";
    assert_eq!(address(line), Some("127.0.0.1:28802"));
    assert_eq!(
        address("listening on [::1]:7400, driver x"),
        Some("[::1]:7400")
    );
    assert_eq!(address("[main] ready"), None);
}

#[test]
fn the_open_files_limit_is_the_hard_one() {
    let limits = "Limit                     Soft Limit           Hard Limit           Units\n\
                  Max processes             1                    2                    processes\n\
                  Max open files            1024                 20000                files\n";
    assert_eq!(open_files(limits), Some(20_000));
    assert_eq!(open_files("Max open files  1024  unlimited  files\n"), None);
    assert_eq!(open_files(""), None);
}

#[test]
fn ready_and_status_come_from_the_notification() {
    assert_eq!(
        notification("READY=1\nSTATUS=serving on 4 shards"),
        (true, Some("serving on 4 shards".to_owned()))
    );
    assert_eq!(
        notification("STATUS=starting"),
        (false, Some("starting".to_owned()))
    );
    assert_eq!(notification("READY=0\nWATCHDOG=1"), (false, None));
}

#[test]
fn the_median_is_a_measured_value() {
    assert_eq!(
        Spread::of([7, 3, 5]),
        Some(Spread {
            min: 3,
            median: 5,
            max: 7
        })
    );
    assert_eq!(
        Spread::of([4, 1, 9, 2]),
        Some(Spread {
            min: 1,
            median: 2,
            max: 9
        })
    );
    assert_eq!(Spread::of([]), None);
}

#[test]
fn the_binaries_take_turns_going_first() {
    assert_eq!(order(0), [Role::Candidate, Role::Baseline]);
    assert_eq!(order(1), [Role::Baseline, Role::Candidate]);
    assert_eq!(order(2), order(0));
}

#[test]
fn options_default_to_both_drivers() {
    let options = Options::parse(&[]).unwrap();
    assert_eq!(options.drivers, ["io_uring", "polling"]);
    assert_eq!((options.runs, options.settle_ms), (None, None));
}

#[test]
fn options_are_read_and_checked() {
    let args: Vec<String> = [
        "--server",
        "a",
        "--baseline",
        "b",
        "--driver",
        "polling",
        "--driver",
        "polling",
        "--runs",
        "3",
        "--partitions",
        "20",
        "--settle-ms",
        "100",
        "--report",
        "r.json",
        "--summary",
        "s.md",
    ]
    .map(str::to_owned)
    .into();
    let options = Options::parse(&args).unwrap();
    assert_eq!(
        options,
        Options {
            server: Some("a".into()),
            baseline: Some("b".into()),
            drivers: vec!["polling".to_owned()],
            runs: Some(3),
            partitions: Some(20),
            settle_ms: Some(100),
            report: Some("r.json".into()),
            summary: Some("s.md".into()),
        }
    );
    let error = |args: &[&str]| {
        let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
        Options::parse(&args).unwrap_err()
    };
    assert_eq!(
        error(&["--driver", "epoll"]),
        "unknown driver `epoll`; use io_uring or polling"
    );
    assert_eq!(error(&["--runs"]), "--runs needs a value");
    assert_eq!(error(&["--server", ""]), "--server needs a value");
    assert_eq!(
        error(&["--runs", "0"]),
        "--runs needs a whole number above 0, not `0`"
    );
    assert_eq!(
        error(&["--settle-ms", "-5"]),
        "--settle-ms needs a whole number above 0, not `-5`"
    );
    assert_eq!(error(&["--fast"]), "unknown argument `--fast`");
}

#[test]
fn numbers_are_shown_rounded_to_a_tenth() {
    assert_eq!(millis(7_049), "7.0 ms");
    assert_eq!(millis(7_050), "7.1 ms");
    assert_eq!(millis(200_000), "200.0 ms");
    assert_eq!(mebibytes(3_364), "3.3 MiB");
    assert_eq!(mebibytes(102_400), "100.0 MiB");
    assert_eq!(limit(200_000, millis), "200 ms");
    assert_eq!(limit(2_500, millis), "2.5 ms");
}

#[test]
fn only_the_measured_binary_can_fail_the_check() {
    let budgets = budgets();
    let fine = series(Role::Candidate, "polling", &[(7_000, 3_000)]);
    let slow_main = series(Role::Baseline, "polling", &[(900_000, 900_000)]);
    assert_eq!(problems(&[fine, slow_main], &budgets), Vec::<String>::new());

    let at_limit = series(Role::Candidate, "polling", &[(200_000, 102_400)]);
    assert_eq!(
        problems(&[at_limit], &budgets),
        Vec::<String>::new(),
        "the limit itself is allowed"
    );

    let mut heavy = series(Role::Candidate, "polling", &[(1, 1)]);
    let mut crowded = |after_kib| {
        heavy.partitions = Some(Partitions {
            count: 1000,
            before_kib: 1000,
            after_kib,
        });
        problems(std::slice::from_ref(&heavy), &budgets)
    };
    assert_eq!(crowded(9000), Vec::<String>::new());
    assert_eq!(
        crowded(9200),
        ["polling driver: memory per empty partition 8.2 KiB is over the budget of 8.0 KiB"]
    );

    let over = series(
        Role::Candidate,
        "io_uring",
        &[(200_001, 102_401), (1, 1), (300_000, 200_000)],
    );
    assert_eq!(
        problems(&[over], &budgets),
        [
            "io_uring driver: time to ready 200.0 ms is over the budget of 200.0 ms",
            "io_uring driver: idle memory 100.0 MiB is over the budget of 100.0 MiB",
        ]
    );

    let mut broken = series(Role::Candidate, "polling", &[]);
    broken.failure = Some(Failure {
        message: "the node exited (exit status: 78) before it was ready".to_owned(),
        log: vec!["[main] invalid configuration".to_owned()],
    });
    assert_eq!(
        problems(&[broken], &budgets),
        ["polling driver: the node exited (exit status: 78) before it was ready"]
    );
}

#[test]
fn the_report_carries_budgets_samples_and_failures() {
    let budgets = budgets();
    let mut failed = series(Role::Baseline, "polling", &[]);
    failed.failure = Some(Failure {
        message: "no".to_owned(),
        log: vec!["a".to_owned(), "b".to_owned()],
    });
    let report = report(
        &[
            series(
                Role::Candidate,
                "polling",
                &[(3_000, 10), (1_000, 30), (2_000, 20)],
            ),
            failed,
        ],
        &budgets,
    );
    assert_eq!(report["schema"], 1);
    assert_eq!(report["runs"], 5);
    assert_eq!(report["budgets"]["idle_memory"]["limit"], 102_400);
    assert_eq!(report["budgets"]["time_to_ready"]["notable_min"], 5_000);
    let candidate = &report["series"][0];
    assert_eq!(candidate["role"], "candidate");
    assert_eq!(candidate["status"], "serving on 4 shards");
    assert_eq!(candidate["error"], Value::Null);
    assert_eq!(
        candidate["time_to_ready_us"],
        json!({"min": 1000, "median": 2000, "max": 3000})
    );
    assert_eq!(candidate["peak_rss_kib"]["median"], 28);
    assert_eq!(candidate["partition_memory_bytes"]["median"], 4096);
    assert_eq!(candidate["partitions"]["count"], 1000);
    assert_eq!(candidate["samples"].as_array().unwrap().len(), 3);
    let baseline = &report["series"][1];
    assert_eq!(baseline["error"], json!({"message": "no", "log": "a\nb"}));
    assert_eq!(baseline["time_to_ready_us"], Value::Null);
}

#[test]
fn the_tables_show_the_baseline_only_when_there_is_one() {
    let budgets = budgets();
    let alone = [series(
        Role::Candidate,
        "polling",
        &[(2_000, 3_000), (3_000, 3_100)],
    )];
    let text = table(&alone, &budgets, false);
    assert!(
        text.contains("the node reported \"serving on 4 shards\""),
        "{text}"
    );
    assert!(!text.contains("baseline"), "{text}");
    let row: Vec<&str> = text
        .lines()
        .find(|line| line.contains("time to ready"))
        .unwrap()
        .split("  ")
        .map(str::trim)
        .filter(|cell| !cell.is_empty())
        .collect();
    assert_eq!(
        row,
        [
            "polling",
            "time to ready",
            "2.0 ms (2.0 ms to 3.0 ms)",
            "200 ms"
        ]
    );

    let mut failed = series(Role::Baseline, "polling", &[]);
    failed.failure = Some(Failure {
        message: "no".to_owned(),
        log: Vec::new(),
    });
    let both = [
        series(Role::Candidate, "polling", &[(2_000, 3_000)]),
        failed,
    ];
    let text = markdown(&both, &budgets, true);
    assert!(
        text.contains("| polling | idle memory | 2.9 MiB | did not start | 100 MiB |"),
        "{text}"
    );
    assert!(
        text.contains("| polling | each empty partition | 4.0 KiB | did not start | 8 KiB |"),
        "{text}"
    );
    assert!(text.contains("with 1000 of them"), "{text}");
    assert!(
        text.contains("| polling | peak memory | 2.9 MiB | did not start |  |"),
        "{text}"
    );
}
