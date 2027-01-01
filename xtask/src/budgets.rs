// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `cargo xtask budgets`: holds a release node against the resource budgets in
//! `docs/quality/budgets.toml`.
//!
//! The node starts with default settings on an empty data directory, once per I/O driver
//! and several times each. Time to ready runs from exec to the node's `READY=1` on the
//! service manager socket, which this task provides; idle memory is read from
//! `/proc/<pid>/status` after a settle time. Once per driver, thousands of empty partitions
//! are created on it to see what each costs. With `--baseline`, a second binary (CI passes
//! the base branch's) runs interleaved with the first on the same machine, so both see the
//! same noise. Medians are held against the budgets here; how a difference from the
//! baseline is graded is decided by `.github/scripts/collect.py`, from the JSON report.
//!
//! Linux only: memory comes from `/proc`, and CI runs it on Linux.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::{Value, json};
use toml::de::{DeTable, DeValue};

/// Where the budgets live, relative to the workspace root.
const BUDGETS_FILE: &str = "docs/quality/budgets.toml";

/// The I/O drivers measured when `--driver` is not given (architecture rule 9).
const DRIVERS: &[&str] = &["io_uring", "polling"];

/// Version of the JSON report, so a reader can tell an older layout apart.
const REPORT_SCHEMA: u64 = 1;

/// One budget: a limit, the reason for it, and the smallest change from the
/// baseline worth reporting. `limit` and `notable_min` share the budget's unit.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Budget {
    limit: u64,
    reason: String,
    notable_percent: u64,
    notable_min: u64,
}

/// Everything `docs/quality/budgets.toml` says.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Budgets {
    /// Resident memory in KiB.
    idle_memory: Budget,
    /// Resident memory in bytes that each empty partition adds.
    partition_memory: Budget,
    /// How many of them to create.
    partitions: u64,
    /// Microseconds from exec to ready.
    time_to_ready: Budget,
    runs: usize,
    settle_ms: u64,
}

impl Budgets {
    fn parse(text: &str) -> Result<Self, String> {
        let root = DeTable::parse(text).map_err(|e| format!("not valid TOML: {e}"))?;
        let root = &DeValue::Table(root.into_inner());
        let method = section(root, "method")?;
        let memory = section(root, "idle_memory")?;
        let partition = section(root, "partition_memory")?;
        let ready = section(root, "time_to_ready")?;
        let runs = positive(method, "method", "runs")?;
        Ok(Self {
            idle_memory: Budget {
                limit: mul(positive(memory, "idle_memory", "limit_mib")?, 1024)?,
                reason: reason(memory, "idle_memory")?,
                notable_percent: positive(memory, "idle_memory", "notable_percent")?,
                notable_min: positive(memory, "idle_memory", "notable_min_kib")?,
            },
            partition_memory: Budget {
                limit: positive(partition, "partition_memory", "limit_bytes")?,
                reason: reason(partition, "partition_memory")?,
                notable_percent: positive(partition, "partition_memory", "notable_percent")?,
                notable_min: positive(partition, "partition_memory", "notable_min_bytes")?,
            },
            partitions: positive(partition, "partition_memory", "partitions")?,
            time_to_ready: Budget {
                limit: mul(positive(ready, "time_to_ready", "limit_ms")?, 1000)?,
                reason: reason(ready, "time_to_ready")?,
                notable_percent: positive(ready, "time_to_ready", "notable_percent")?,
                notable_min: mul(positive(ready, "time_to_ready", "notable_min_ms")?, 1000)?,
            },
            runs: usize::try_from(runs).map_err(|_| "`method.runs` is too large".to_owned())?,
            settle_ms: positive(method, "method", "settle_ms")?,
        })
    }

    fn to_json(&self) -> Value {
        let budget = |b: &Budget, unit: &str| {
            json!({
                "limit": b.limit,
                "unit": unit,
                "reason": b.reason,
                "notable_percent": b.notable_percent,
                "notable_min": b.notable_min,
            })
        };
        json!({
            "idle_memory": budget(&self.idle_memory, "KiB"),
            "partition_memory": budget(&self.partition_memory, "bytes"),
            "time_to_ready": budget(&self.time_to_ready, "us"),
        })
    }
}

fn section<'a, 'i>(root: &'a DeValue<'i>, name: &str) -> Result<&'a DeValue<'i>, String> {
    root.get(name)
        .map(toml::Spanned::get_ref)
        .filter(|value| value.as_table().is_some())
        .ok_or_else(|| format!("missing the `[{name}]` table"))
}

fn positive(table: &DeValue<'_>, section: &str, key: &str) -> Result<u64, String> {
    table
        .get(key)
        .and_then(|value| value.get_ref().as_integer())
        .and_then(|n| u64::from_str_radix(&n.as_str().replace('_', ""), n.radix()).ok())
        .filter(|n| *n > 0)
        .ok_or_else(|| format!("`{section}.{key}` must be a whole number above 0"))
}

fn reason(table: &DeValue<'_>, section: &str) -> Result<String, String> {
    table
        .get("reason")
        .and_then(|value| value.get_ref().as_str())
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| format!("`{section}.reason` must say why the budget is what it is"))
}

fn mul(value: u64, factor: u64) -> Result<u64, String> {
    value
        .checked_mul(factor)
        .ok_or_else(|| format!("{value} is too large"))
}

/// One start of the node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Sample {
    ready_us: u64,
    rss_kib: u64,
    hwm_kib: u64,
}

/// What empty partitions cost one node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Partitions {
    count: u64,
    /// Resident memory without them, and with them.
    before_kib: u64,
    after_kib: u64,
}

impl Partitions {
    /// Bytes that each of them takes.
    fn each(self) -> u64 {
        self.after_kib.saturating_sub(self.before_kib) * 1024 / self.count.max(1)
    }
}

/// Why a series stopped: what went wrong and the end of the node's log.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Failure {
    message: String,
    log: Vec<String>,
}

/// The runs of one binary on one driver.
#[derive(Debug)]
struct Series {
    role: Role,
    driver: String,
    samples: Vec<Sample>,
    partitions: Option<Partitions>,
    status: Option<String>,
    failure: Option<Failure>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Candidate,
    Baseline,
}

impl Role {
    fn as_str(self) -> &'static str {
        match self {
            Self::Candidate => "candidate",
            Self::Baseline => "baseline",
        }
    }
}

/// Minimum, median, and maximum of some samples.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Spread {
    min: u64,
    median: u64,
    max: u64,
}

impl Spread {
    /// `None` for no values. The median of an even count is the lower middle
    /// value, so it is always a value that was measured.
    fn of(values: impl IntoIterator<Item = u64>) -> Option<Self> {
        let mut values: Vec<u64> = values.into_iter().collect();
        values.sort_unstable();
        let (first, last) = (values.first()?, values.last()?);
        Some(Self {
            min: *first,
            median: values[(values.len() - 1) / 2],
            max: *last,
        })
    }

    fn to_json(self) -> Value {
        json!({ "min": self.min, "median": self.median, "max": self.max })
    }
}

impl Series {
    fn spread(&self, metric: fn(&Sample) -> u64) -> Option<Spread> {
        Spread::of(self.samples.iter().map(metric))
    }

    /// What each empty partition takes, measured once.
    fn each(&self) -> Option<Spread> {
        Spread::of(self.partitions.map(Partitions::each))
    }

    fn to_json(&self) -> Value {
        let spread = |metric| self.spread(metric).map(Spread::to_json);
        json!({
            "role": self.role.as_str(),
            "driver": self.driver,
            "status": self.status,
            "error": self.failure.as_ref().map(|f| json!({
                "message": f.message,
                "log": f.log.join("\n"),
            })),
            "samples": self.samples.iter().map(|s| json!({
                "ready_us": s.ready_us,
                "rss_kib": s.rss_kib,
                "hwm_kib": s.hwm_kib,
            })).collect::<Vec<_>>(),
            "partitions": self.partitions.map(|p| json!({
                "count": p.count,
                "before_kib": p.before_kib,
                "after_kib": p.after_kib,
            })),
            "partition_memory_bytes": self.each().map(Spread::to_json),
            "time_to_ready_us": spread(|s| s.ready_us),
            "idle_rss_kib": spread(|s| s.rss_kib),
            "peak_rss_kib": spread(|s| s.hwm_kib),
        })
    }
}

/// What the command line asked for.
#[derive(Debug, Default, PartialEq, Eq)]
struct Options {
    server: Option<PathBuf>,
    baseline: Option<PathBuf>,
    drivers: Vec<String>,
    runs: Option<usize>,
    partitions: Option<u64>,
    settle_ms: Option<u64>,
    report: Option<PathBuf>,
    summary: Option<PathBuf>,
}

const USAGE: &str =
    "usage: cargo xtask budgets [--server PATH] [--baseline PATH] [--driver io_uring|polling]... \
[--runs N] [--partitions N] [--settle-ms MS] [--report PATH] [--summary PATH]

Starts `deras start` with default settings on an empty data directory and holds its time to
ready and its memory, idle and with empty partitions, against docs/quality/budgets.toml. Linux only (reads /proc).

  --server PATH    the binary to measure (default: build the release deras)
  --baseline PATH  another binary to compare with, run interleaved on this machine
  --driver NAME    an I/O driver to run, repeatable (default: io_uring and polling)
  --runs N         starts per binary and driver (default: method.runs in the budgets)
  --partitions N   empty partitions to create (default: partition_memory.partitions)
  --settle-ms MS   wait after ready before reading memory (default: method.settle_ms)
  --report PATH    write the measurements as JSON, for CI
  --summary PATH   append a Markdown table, such as $GITHUB_STEP_SUMMARY

Exits 1 when the measured binary fails to start or is over a budget, 2 on bad arguments.";

impl Options {
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut options = Self::default();
        let mut args = args.iter();
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| format!("{flag} needs a value"))
            };
            match flag.as_str() {
                "--server" => options.server = Some(value()?.into()),
                "--baseline" => options.baseline = Some(value()?.into()),
                "--driver" => {
                    let driver = value()?;
                    if !DRIVERS.contains(&driver.as_str()) {
                        return Err(format!(
                            "unknown driver `{driver}`; use {}",
                            DRIVERS.join(" or ")
                        ));
                    }
                    if !options.drivers.contains(driver) {
                        options.drivers.push(driver.clone());
                    }
                }
                "--runs" => options.runs = Some(whole(flag, value()?)?),
                "--partitions" => options.partitions = Some(whole(flag, value()?)?),
                "--settle-ms" => options.settle_ms = Some(whole(flag, value()?)?),
                "--report" => options.report = Some(value()?.into()),
                "--summary" => options.summary = Some(value()?.into()),
                other => return Err(format!("unknown argument `{other}`")),
            }
        }
        if options.drivers.is_empty() {
            options.drivers = DRIVERS.iter().map(|d| (*d).to_owned()).collect();
        }
        Ok(options)
    }
}

fn whole<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .ok()
        .filter(|_| value != "0")
        .ok_or_else(|| format!("{flag} needs a whole number above 0, not `{value}`"))
}

/// Runs the task.
pub(crate) fn run(args: &[String]) -> ExitCode {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let options = match Options::parse(args) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let budgets = std::fs::read_to_string(root.join(BUDGETS_FILE))
        .map_err(|e| e.to_string())
        .and_then(|text| Budgets::parse(&text));
    let mut budgets = match budgets {
        Ok(budgets) => budgets,
        Err(message) => {
            eprintln!("{BUDGETS_FILE}: {message}");
            return ExitCode::from(2);
        }
    };
    budgets.runs = options.runs.unwrap_or(budgets.runs);
    budgets.partitions = options.partitions.unwrap_or(budgets.partitions);
    budgets.settle_ms = options.settle_ms.unwrap_or(budgets.settle_ms);
    if let Some(report) = &options.report {
        // A report left from an earlier run must not pass for this one.
        let _ = std::fs::remove_file(report);
    }
    let server = match &options.server {
        Some(server) => server.clone(),
        None => match build_server(&root) {
            Ok(server) => server,
            Err(message) => {
                eprintln!("{message}");
                return ExitCode::FAILURE;
            }
        },
    };
    let series = match measure::all(
        &server,
        options.baseline.as_deref(),
        &options.drivers,
        &budgets,
    ) {
        Ok(series) => series,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(2);
        }
    };
    let problems = problems(&series, &budgets);
    print!("{}", table(&series, &budgets, options.baseline.is_some()));
    for problem in &problems {
        println!("{problem}");
    }
    if let Some(path) = &options.report {
        let report = report(&series, &budgets);
        let text = serde_json::to_string_pretty(&report).unwrap_or_default();
        if let Err(e) = std::fs::write(path, text + "\n") {
            eprintln!("cannot write {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    }
    if let Some(path) = &options.summary
        && let Err(e) = append(
            path,
            &markdown(&series, &budgets, options.baseline.is_some()),
        )
    {
        eprintln!("cannot write {}: {e}", path.display());
        return ExitCode::FAILURE;
    }
    if problems.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn append(path: &Path, text: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(text.as_bytes())
}

/// Builds the release binary and returns its path.
fn build_server(root: &Path) -> Result<PathBuf, String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| String::from("cargo"));
    eprintln!("==> cargo build --release --locked -p deras-cli");
    let status = std::process::Command::new(cargo)
        .args(["build", "--release", "--locked", "-p", "deras-cli"])
        .current_dir(root)
        .status()
        .map_err(|e| format!("could not run cargo: {e}"))?;
    if !status.success() {
        return Err(format!("building deras failed ({status})"));
    }
    let target =
        std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| root.join("target"), PathBuf::from);
    Ok(target.join("release").join("deras"))
}

/// What makes the measured binary fail the check: it did not start, or a median is over its budget.
fn problems(series: &[Series], budgets: &Budgets) -> Vec<String> {
    let mut found = Vec::new();
    for s in series.iter().filter(|s| s.role == Role::Candidate) {
        if let Some(failure) = &s.failure {
            found.push(format!("{} driver: {}", s.driver, failure.message));
            continue;
        }
        if let Some(ready) = s.spread(|s| s.ready_us)
            && ready.median > budgets.time_to_ready.limit
        {
            found.push(format!(
                "{} driver: time to ready {} is over the budget of {}",
                s.driver,
                millis(ready.median),
                millis(budgets.time_to_ready.limit)
            ));
        }
        if let Some(rss) = s.spread(|s| s.rss_kib)
            && rss.median > budgets.idle_memory.limit
        {
            found.push(format!(
                "{} driver: idle memory {} is over the budget of {}",
                s.driver,
                mebibytes(rss.median),
                mebibytes(budgets.idle_memory.limit)
            ));
        }
        if let Some(each) = s.each()
            && each.median > budgets.partition_memory.limit
        {
            found.push(format!(
                "{} driver: memory per empty partition {} is over the budget of {}",
                s.driver,
                kibibytes(each.median),
                kibibytes(budgets.partition_memory.limit)
            ));
        }
    }
    found
}

fn report(series: &[Series], budgets: &Budgets) -> Value {
    json!({
        "schema": REPORT_SCHEMA,
        "budgets_file": BUDGETS_FILE,
        "runs": budgets.runs,
        "settle_ms": budgets.settle_ms,
        "budgets": budgets.to_json(),
        "series": series.iter().map(Series::to_json).collect::<Vec<_>>(),
    })
}

/// Microseconds as milliseconds with one decimal, rounded to the nearest.
fn millis(us: u64) -> String {
    tenths(us.saturating_add(50) / 100, "ms")
}

/// KiB as MiB with one decimal, rounded to the nearest.
fn mebibytes(kib: u64) -> String {
    tenths(kib.saturating_mul(10).saturating_add(512) / 1024, "MiB")
}

/// Bytes as KiB with one decimal, rounded to the nearest.
fn kibibytes(bytes: u64) -> String {
    tenths(bytes.saturating_mul(10).saturating_add(512) / 1024, "KiB")
}

/// A budget: as written in the budgets file when it is whole, such as `200 ms`.
fn limit(value: u64, show: fn(u64) -> String) -> String {
    let shown = show(value);
    shown.replacen(".0 ", " ", 1)
}

fn tenths(tenths: u64, unit: &str) -> String {
    format!("{}.{} {unit}", tenths / 10, tenths % 10)
}

/// One row per driver and measure: the candidate's median and range, the baseline's, and the budget.
fn rows(series: &[Series], budgets: &Budgets) -> Vec<[String; 5]> {
    type Metric = (
        &'static str,
        fn(&Series) -> Option<Spread>,
        fn(u64) -> String,
        Option<u64>,
    );
    let metrics: [Metric; 4] = [
        (
            "time to ready",
            |s| s.spread(|s| s.ready_us),
            millis,
            Some(budgets.time_to_ready.limit),
        ),
        (
            "idle memory",
            |s| s.spread(|s| s.rss_kib),
            mebibytes,
            Some(budgets.idle_memory.limit),
        ),
        ("peak memory", |s| s.spread(|s| s.hwm_kib), mebibytes, None),
        (
            "each empty partition",
            Series::each,
            kibibytes,
            Some(budgets.partition_memory.limit),
        ),
    ];
    let mut drivers: Vec<&str> = Vec::new();
    for s in series {
        if !drivers.contains(&s.driver.as_str()) {
            drivers.push(&s.driver);
        }
    }
    let cell = |s: Option<&Series>,
                metric: fn(&Series) -> Option<Spread>,
                show: fn(u64) -> String| match s {
        None => String::new(),
        Some(s) if s.failure.is_some() => "did not start".to_owned(),
        Some(s) => metric(s).map_or_else(String::new, |spread| {
            let (median, min, max) = (show(spread.median), show(spread.min), show(spread.max));
            if min == max {
                median
            } else {
                format!("{median} ({min} to {max})")
            }
        }),
    };
    let mut rows = Vec::new();
    for driver in drivers {
        let find = |role| series.iter().find(|s| s.driver == driver && s.role == role);
        for (name, metric, show, budget) in metrics {
            rows.push([
                driver.to_owned(),
                name.to_owned(),
                cell(find(Role::Candidate), metric, show),
                cell(find(Role::Baseline), metric, show),
                budget.map_or_else(String::new, |value| limit(value, show)),
            ]);
        }
    }
    rows
}

fn table(series: &[Series], budgets: &Budgets, baseline: bool) -> String {
    let keep = |row: [String; 5]| -> Vec<String> {
        row.into_iter()
            .enumerate()
            .filter(|(i, _)| baseline || *i != 3)
            .map(|(_, cell)| cell)
            .collect()
    };
    let header = keep(["driver", "measure", "this build", "baseline", "budget"].map(str::to_owned));
    let rows: Vec<Vec<String>> = rows(series, budgets).into_iter().map(keep).collect();
    let mut widths = vec![0; header.len()];
    for row in std::iter::once(&header).chain(&rows) {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut out = format!(
        "\nResource budgets ({BUDGETS_FILE})\n{}\n\n",
        heading(series, budgets)
    );
    for row in std::iter::once(&header).chain(&rows) {
        let mut line = String::new();
        for (cell, width) in row.iter().zip(&widths) {
            let _ = write!(line, "{cell:<width$}  ");
        }
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out.push('\n');
    out
}

/// One sentence on how the numbers were taken.
fn heading(series: &[Series], budgets: &Budgets) -> String {
    let starts = if budgets.runs == 1 { "start" } else { "starts" };
    let mut text = format!(
        "Median of {} {starts} per driver, with the range; memory read {} ms after ready",
        budgets.runs, budgets.settle_ms
    );
    if let Some(status) = shards(series) {
        let _ = write!(text, "; the node reported \"{status}\"");
    }
    if let Some(partitions) = series.iter().find_map(|s| s.partitions) {
        let _ = write!(
            text,
            "; empty partitions measured once, with {} of them",
            partitions.count
        );
    }
    text.push('.');
    text
}

fn markdown(series: &[Series], budgets: &Budgets, baseline: bool) -> String {
    let mut out = format!(
        "### Resource budgets\n\n{} Budgets and their reasons: `{BUDGETS_FILE}`.\n\n",
        heading(series, budgets)
    );
    out.push_str(if baseline {
        "| Driver | Measure | This pull request | Base branch | Budget |\n| --- | --- | --- | --- | --- |\n"
    } else {
        "| Driver | Measure | This build | Budget |\n| --- | --- | --- | --- |\n"
    });
    for row in rows(series, budgets) {
        let cells: Vec<&str> = row
            .iter()
            .enumerate()
            .filter(|(i, _)| baseline || *i != 3)
            .map(|(_, c)| c.as_str())
            .collect();
        let _ = writeln!(out, "| {} |", cells.join(" | "));
    }
    out.push('\n');
    out
}

/// What the measured node said it serves on, such as `serving on 4 shards`, so a reader
/// knows the shard count that the defaults chose on this machine.
fn shards(series: &[Series]) -> Option<&str> {
    series
        .iter()
        .filter(|s| s.role == Role::Candidate)
        .find_map(|s| s.status.as_deref())
}

/// The value of `key` in the `/proc/<pid>/status` text, in KiB.
fn status_kib(status: &str, key: &str) -> Option<u64> {
    status.lines().find_map(|line| {
        let rest = line.strip_prefix(key)?.strip_prefix(':')?;
        let number = rest.trim().strip_suffix("kB")?.trim();
        number.parse().ok()
    })
}

/// The address in a log line that says where a shard listens.
fn address(line: &str) -> Option<&str> {
    let (_, rest) = line.split_once("listening on ")?;
    rest.split([' ', ',']).next()
}

/// How many files a process may open, from `/proc/<pid>/limits`: a node raises the soft
/// limit to the hard one. `None` when there is no limit.
fn open_files(limits: &str) -> Option<u64> {
    let line = limits
        .lines()
        .find(|line| line.starts_with("Max open files"))?;
    line.split_whitespace().nth(4)?.parse().ok()
}

/// The service manager messages in one datagram: whether it says ready, and its status text.
fn notification(datagram: &str) -> (bool, Option<String>) {
    let mut ready = false;
    let mut status = None;
    for line in datagram.lines() {
        if line == "READY=1" {
            ready = true;
        } else if let Some(text) = line.strip_prefix("STATUS=") {
            status = Some(text.to_owned());
        }
    }
    (ready, status)
}

/// Which binary goes first in run `run`: alternating, so neither always starts on a cold machine.
fn order(run: usize) -> [Role; 2] {
    if run.is_multiple_of(2) {
        [Role::Candidate, Role::Baseline]
    } else {
        [Role::Baseline, Role::Candidate]
    }
}

mod measure {
    //! Starting the node and reading what it uses.

    use std::collections::VecDeque;
    use std::io::{BufRead as _, BufReader, ErrorKind};
    use std::os::unix::net::UnixDatagram;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::mpsc::{self, Receiver};
    use std::thread::{self, JoinHandle};
    use std::time::{Duration, Instant};

    use super::{
        Budgets, Failure, Partitions, Role, Sample, Series, address, notification, open_files,
        order, status_kib,
    };

    /// How long a node may take to report ready before it counts as not starting.
    const READY_TIMEOUT: Duration = Duration::from_secs(10);
    /// How often a wait checks whether the node has exited.
    const POLL: Duration = Duration::from_millis(5);
    /// How often the idle wait checks that the node is still running.
    const IDLE_POLL: Duration = Duration::from_millis(50);
    /// Lines of the node's log kept for a failure report.
    const LOG_LINES: usize = 40;

    /// Measures every binary on every driver, `budgets.runs` times, interleaved.
    pub(super) fn all(
        server: &Path,
        baseline: Option<&Path>,
        drivers: &[String],
        budgets: &Budgets,
    ) -> Result<Vec<Series>, String> {
        for binary in std::iter::once(server).chain(baseline) {
            if !binary.is_file() {
                return Err(format!("{} is not a file", binary.display()));
            }
        }
        let scratch = Scratch::new()?;
        let settle = Duration::from_millis(budgets.settle_ms);
        let mut series = Vec::new();
        for driver in drivers {
            series.push(Series::new(Role::Candidate, driver));
            if baseline.is_some() {
                series.push(Series::new(Role::Baseline, driver));
            }
        }
        for run in 0..budgets.runs {
            for driver in drivers {
                for role in order(run) {
                    let binary = match role {
                        Role::Candidate => server,
                        Role::Baseline => match baseline {
                            Some(binary) => binary,
                            None => continue,
                        },
                    };
                    let Some(entry) = series
                        .iter_mut()
                        .find(|s| s.role == role && s.driver == *driver && s.failure.is_none())
                    else {
                        continue;
                    };
                    let dir = scratch.run_dir(run, driver, role)?;
                    match once(binary, driver, &dir, settle) {
                        Ok((sample, status)) => {
                            eprintln!(
                                "{driver} run {}/{}, {}: ready in {}, {} idle, {} peak",
                                run + 1,
                                budgets.runs,
                                role.as_str(),
                                super::millis(sample.ready_us),
                                super::mebibytes(sample.rss_kib),
                                super::mebibytes(sample.hwm_kib),
                            );
                            entry.samples.push(sample);
                            entry.status = entry.status.take().or(status);
                        }
                        Err(failure) => {
                            eprintln!(
                                "{driver} run {}, {}: {}",
                                run + 1,
                                role.as_str(),
                                failure.message
                            );
                            for line in &failure.log {
                                eprintln!("    {line}");
                            }
                            entry.failure = Some(failure);
                        }
                    }
                }
            }
        }
        for entry in series.iter_mut().filter(|s| s.failure.is_none()) {
            let binary = match entry.role {
                Role::Candidate => server,
                Role::Baseline => baseline.unwrap_or(server),
            };
            let dir = scratch.run_dir(budgets.runs, &entry.driver, entry.role)?;
            match with_partitions(binary, &entry.driver, &dir, budgets) {
                Ok(partitions) => {
                    eprintln!(
                        "{} with {} empty partitions, {}: {} each",
                        entry.driver,
                        partitions.count,
                        entry.role.as_str(),
                        super::kibibytes(partitions.each()),
                    );
                    entry.partitions = Some(partitions);
                }
                Err(failure) => {
                    eprintln!(
                        "{}, {}: {}",
                        entry.driver,
                        entry.role.as_str(),
                        failure.message
                    );
                    entry.failure = Some(failure);
                }
            }
        }
        Ok(series)
    }

    /// Files a node keeps open for each partition, with room to spare.
    const FILES_EACH: u64 = 6;

    /// Partitions created at a time: few enough that a slow disk answers in time.
    const STREAM_PARTITIONS: u64 = 1000;

    /// Starts `binary`, creates empty partitions on it, and returns what they took.
    fn with_partitions(
        binary: &Path,
        driver: &str,
        dir: &Path,
        budgets: &Budgets,
    ) -> Result<Partitions, Failure> {
        let limits = std::fs::read_to_string("/proc/self/limits").unwrap_or_default();
        let files = open_files(&limits).unwrap_or(u64::MAX);
        let count = budgets
            .partitions
            .min(files.saturating_sub(1000) / FILES_EACH);
        let socket_path = dir.join("notify.sock");
        let socket = listen(&socket_path)?;
        let settle = Duration::from_millis(budgets.settle_ms);
        let mut node = start_node(binary, driver, dir, &socket_path)?;
        let measured = wait_ready(&mut node, &socket, Instant::now())
            .and_then(|_| node.address())
            .and_then(|address| {
                thread::sleep(settle);
                let (before_kib, _) = memory(node.child.id())?;
                let mut left = count;
                while left > 0 {
                    let partitions = left.min(STREAM_PARTITIONS);
                    create(binary, &address, left, partitions)?;
                    left -= partitions;
                }
                thread::sleep(settle);
                let (after_kib, _) = memory(node.child.id())?;
                Ok(Partitions {
                    count,
                    before_kib,
                    after_kib,
                })
            });
        measured.map_err(|message| failure(node, message))
    }

    /// Creates a stream with `partitions`, named after `number`.
    fn create(binary: &Path, address: &str, number: u64, partitions: u64) -> Result<(), String> {
        let created = Command::new(binary)
            .env_clear()
            .args(["stream", "create", &format!("empty-{number}")])
            .args(["--partitions", &partitions.to_string()])
            .args(["--server", address])
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("cannot run {}: {e}", binary.display()))?;
        if created.status.success() {
            return Ok(());
        }
        let said = String::from_utf8_lossy(&created.stderr);
        Err(format!(
            "cannot create {partitions} partitions: {}",
            said.trim()
        ))
    }

    /// The socket at `path` that a node tells when it is ready.
    fn listen(path: &Path) -> Result<UnixDatagram, Failure> {
        UnixDatagram::bind(path)
            .and_then(|socket| socket.set_read_timeout(Some(POLL)).map(|()| socket))
            .map_err(|e| Failure {
                message: format!("cannot listen on {}: {e}", path.display()),
                log: Vec::new(),
            })
    }

    impl Series {
        fn new(role: Role, driver: &str) -> Self {
            Self {
                role,
                driver: driver.to_owned(),
                samples: Vec::new(),
                partitions: None,
                status: None,
                failure: None,
            }
        }
    }

    /// A directory for this task's data directories and sockets, removed when dropped.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Result<Self, String> {
            let path = std::env::temp_dir().join(format!("deras-budgets-{}", std::process::id()));
            // Left over only if a process with this id crashed before; nothing else uses the name.
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path)
                .map_err(|e| format!("cannot create {}: {e}", path.display()))?;
            Ok(Self(path))
        }

        fn run_dir(&self, run: usize, driver: &str, role: Role) -> Result<PathBuf, String> {
            let dir = self.0.join(format!("{}-{driver}-{run}", role.as_str()));
            std::fs::create_dir_all(dir.join("data"))
                .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
            Ok(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A started node, killed when dropped so no failure path leaves one running.
    struct Node {
        child: Child,
        log: Option<JoinHandle<Vec<String>>>,
        /// Gets the addresses the node says it listens on.
        addresses: Receiver<String>,
    }

    impl Node {
        /// Where the node listens, which it logs before it is ready.
        fn address(&self) -> Result<String, String> {
            self.addresses
                .recv_timeout(READY_TIMEOUT)
                .map_err(|_| "the node did not log where it listens".to_owned())
        }

        /// Stops the node and returns the end of its log.
        fn stop(mut self) -> Vec<String> {
            let _ = self.child.kill();
            let _ = self.child.wait();
            self.log
                .take()
                .and_then(|log| log.join().ok())
                .unwrap_or_default()
        }

        fn exited(&mut self) -> Option<String> {
            match self.child.try_wait() {
                Ok(Some(status)) => Some(format!("exited ({status})")),
                Ok(None) => None,
                Err(e) => Some(format!("cannot be waited on: {e}")),
            }
        }
    }

    impl Drop for Node {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    /// Starts `binary` once with default settings and returns what it used.
    fn once(
        binary: &Path,
        driver: &str,
        dir: &Path,
        settle: Duration,
    ) -> Result<(Sample, Option<String>), Failure> {
        let socket_path = dir.join("notify.sock");
        let socket = listen(&socket_path)?;
        let start = Instant::now();
        let mut node = start_node(binary, driver, dir, &socket_path)?;
        let (ready_us, status) = match wait_ready(&mut node, &socket, start) {
            Ok(ready) => ready,
            Err(message) => return Err(failure(node, message)),
        };
        let idle_until = Instant::now() + settle;
        while Instant::now() < idle_until {
            thread::sleep(IDLE_POLL.min(idle_until.saturating_duration_since(Instant::now())));
            if let Some(exit) = node.exited() {
                return Err(failure(node, format!("the node {exit} while idle")));
            }
        }
        match memory(node.child.id()) {
            Ok((rss_kib, hwm_kib)) => {
                drop(node.stop());
                Ok((
                    Sample {
                        ready_us,
                        rss_kib,
                        hwm_kib,
                    },
                    status,
                ))
            }
            Err(message) => Err(failure(node, message)),
        }
    }

    /// Starts the node with default settings, except for where its data and notifications go.
    fn start_node(binary: &Path, driver: &str, dir: &Path, socket: &Path) -> Result<Node, Failure> {
        // An empty environment, so no DERAS_* variable or systemd setting from the caller
        // changes the defaults. Port 0 lets the system pick free ports, so runs never collide.
        let mut child = Command::new(binary)
            .env_clear()
            .env("NOTIFY_SOCKET", socket)
            .args(["start", "--data-dir"])
            .arg(dir.join("data"))
            .args(["--listen", "127.0.0.1:0", "--driver", driver])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Failure {
                message: format!("cannot start {}: {e}", binary.display()),
                log: Vec::new(),
            })?;
        // Read the log as it comes, so a full pipe never stalls the node, keeping its end.
        let (found, addresses) = mpsc::channel();
        let log = child.stderr.take().map(|stderr| {
            thread::spawn(move || {
                let mut tail = VecDeque::with_capacity(LOG_LINES);
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    if let Some(address) = address(&line) {
                        let _ = found.send(address.to_owned());
                    }
                    if tail.len() == LOG_LINES {
                        tail.pop_front();
                    }
                    tail.push_back(line);
                }
                Vec::from(tail)
            })
        });
        Ok(Node {
            child,
            log,
            addresses,
        })
    }

    /// Waits for `READY=1` and returns the microseconds since `start` and the last status text.
    fn wait_ready(
        node: &mut Node,
        socket: &UnixDatagram,
        start: Instant,
    ) -> Result<(u64, Option<String>), String> {
        let mut status = None;
        let mut buffer = [0_u8; 4096];
        loop {
            match socket.recv(&mut buffer) {
                Ok(len) => {
                    let (ready, text) = notification(&String::from_utf8_lossy(&buffer[..len]));
                    status = text.or(status);
                    if ready {
                        let us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                        return Ok((us, status));
                    }
                }
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(e) => return Err(format!("cannot read the notify socket: {e}")),
            }
            if let Some(exit) = node.exited() {
                return Err(format!("the node {exit} before it was ready"));
            }
            if start.elapsed() > READY_TIMEOUT {
                return Err(format!(
                    "the node was not ready within {} s",
                    READY_TIMEOUT.as_secs()
                ));
            }
        }
    }

    /// Resident and peak resident memory of process `pid`, in KiB.
    fn memory(pid: u32) -> Result<(u64, u64), String> {
        let path = format!("/proc/{pid}/status");
        let text =
            std::fs::read_to_string(&path).map_err(|e| format!("cannot read {path}: {e}"))?;
        match (status_kib(&text, "VmRSS"), status_kib(&text, "VmHWM")) {
            (Some(rss), Some(hwm)) => Ok((rss, hwm)),
            _ => Err(format!("{path} has no VmRSS or VmHWM")),
        }
    }

    fn failure(node: Node, message: String) -> Failure {
        Failure {
            message,
            log: node.stop(),
        }
    }
}

#[cfg(test)]
mod tests;
