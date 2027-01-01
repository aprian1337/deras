// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Results as they are kept: `results.json`.

use std::fmt::{self, Display};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use hdrhistogram::serialization::V2DeflateSerializer;
use hdrhistogram::serialization::interval_log::{IntervalLogWriterBuilder, Tag};
use serde::{Deserialize, Serialize};

use crate::load::{Outcome, Pace, Stretch};
use crate::plan::{Id, Mode, Setup, Workload};
use crate::record::{Latencies, Tally};
use crate::series::{self, Second, Series};
use crate::server::output;
use crate::trials::{CaughtUp, Restarted};

/// Everything that was measured.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Results {
    pub about: About,
    /// What whoever ran it says about it.
    pub note: Option<String>,
    pub server_cpus: String,
    pub load_cpus: String,
    pub memory: String,
    pub warm_up_s: u64,
    pub window_s: u64,
    pub runs: Vec<Run>,
    /// Consumers that came to a backlog.
    #[serde(default)]
    pub backlogs: Vec<Backlog>,
    /// Servers that were killed.
    #[serde(default)]
    pub restarts: Vec<Restart>,
    /// Deras by itself, if it was measured later than the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub later: Option<Later>,
}

/// A newer Deras than the one in `about`, measured on the same machine and by
/// the same rules. All of its runs are of this one.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Later {
    pub day: String,
    pub commit: String,
}

impl Results {
    /// Which version of a system was measured, and on which day.
    pub fn measured(&self, id: Id) -> String {
        let commit = self
            .later
            .as_ref()
            .map_or(&self.about.commit, |later| &later.commit);
        let version = match id {
            Id::Deras => commit,
            _ => id.image().rsplit(':').next().unwrap_or_default(),
        };
        let runs = self.runs.iter().filter(|run| run.which.system == id);
        let day = runs
            .map(|run| run.began.strftime("%Y-%m-%d").to_string())
            .max();
        format!("`{version}`, {}", day.unwrap_or_default())
    }

    /// Says that Deras was measured later, if it was.
    pub fn said_later(&self) -> String {
        self.later.as_ref().map_or_else(String::new, |later| {
            format!(
                " Deras was measured again later than the others, by itself on {} at commit `{}`, by the same rules.",
                later.day, later.commit
            )
        })
    }
}

/// Which run something is from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Which {
    pub system: Id,
    pub mode: Mode,
    pub workload: String,
    pub number: usize,
    #[serde(skip)]
    value_bytes: usize,
    /// Whether it is one of several rates of a run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    stepped: bool,
}

impl Which {
    pub fn new(setup: &Setup, workload: Workload, number: usize) -> Self {
        Self {
            system: setup.id,
            mode: setup.mode,
            workload: workload.id.to_owned(),
            number,
            value_bytes: workload.value_bytes,
            stepped: matches!(workload.pace, Pace::Steps(_)),
        }
    }

    #[cfg(test)]
    pub fn of(system: Id, mode: Mode, workload: &str, number: usize) -> Self {
        Self {
            system,
            mode,
            workload: workload.to_owned(),
            number,
            value_bytes: 1024,
            stepped: false,
        }
    }

    /// What its files are called, without what kind they are.
    pub fn file(&self) -> String {
        let word = |value: serde_json::Result<serde_json::Value>| {
            let value = value.ok();
            let word = value.as_ref().and_then(serde_json::Value::as_str);
            word.unwrap_or_default().to_owned()
        };
        let (system, mode) = (
            word(serde_json::to_value(self.system)),
            word(serde_json::to_value(self.mode)),
        );
        format!("{system}-{mode}-{}-{}", self.workload, self.number)
    }

    /// The file with what happened in each second.
    pub fn seconds(&self) -> String {
        format!("{}.csv", self.file())
    }

    fn write_seconds(&self, directory: &Path, series: &Series) -> Result<(), String> {
        let path = directory.join(self.seconds());
        let text = series::csv(series.began, &series.seconds());
        fs::write(&path, text).map_err(|e| format!("cannot write {}: {e}", path.display()))
    }

    pub fn read_seconds(&self, directory: &Path) -> Result<Vec<Second>, String> {
        let path = directory.join(self.seconds());
        let text = fs::read_to_string(&path);
        let text = text.map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        series::read_csv(&text).map_err(|e| format!("{}: {e}", path.display()))
    }
}

/// Consumers that came to a backlog.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Backlog {
    #[serde(flatten)]
    pub which: Which,
    /// When its load started.
    pub began: jiff::Timestamp,
    /// Messages that waited, and when the consumers came to them, in seconds
    /// since the load started.
    pub waiting: u64,
    pub came_s: f64,
    /// How long they took to be with the producers. None if they never were.
    pub caught_up_s: Option<f64>,
    /// Messages a second they read until then.
    pub read_rate: f64,
    /// Acks before they came, and while they caught up.
    pub ack_before: Percentiles,
    pub ack_during: Percentiles,
    pub failed: u64,
    pub first_failure: Option<String>,
}

/// A server that was killed, and started again at once.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Restart {
    #[serde(flatten)]
    pub which: Which,
    pub began: jiff::Timestamp,
    /// When it was killed, in seconds since the load started.
    pub killed_s: f64,
    /// Seconds from then until it acknowledged a message, and until
    /// consumers read again.
    pub to_ack_s: Option<f64>,
    pub to_read_s: Option<f64>,
    pub acked: u64,
    /// Acknowledged messages that no consumer got, and messages that came
    /// more than once.
    pub lost: u64,
    pub again: u64,
}

/// The machine, and which Deras it was.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct About {
    pub day: String,
    pub deras: String,
    pub commit: String,
    pub cpu: String,
    pub cpus: usize,
    pub memory_mib: u64,
    pub kernel: String,
    pub docker: String,
    /// The disk by itself: bytes written per second, and a sync in µs.
    pub disk_bytes_per_second: u64,
    pub disk_sync_us: u64,
}

impl About {
    /// Reads it, without the disk, which takes a while to measure.
    pub fn read(deras: &Path) -> Result<Self, String> {
        let read = |path: &str| fs::read_to_string(path).unwrap_or_default();
        let after = |text: &str, name: &str| {
            let mut lines = text.lines().filter_map(|line| line.split_once(':'));
            let found = lines.find(|(key, _)| key.trim() == name);
            found.map_or_else(String::new, |(_, value)| value.trim().to_owned())
        };
        let memory = after(&read("/proc/meminfo"), "MemTotal");
        let kib = memory.split(' ').next().and_then(|n| n.parse::<u64>().ok());
        let version = output(Command::new(deras).arg("--version"))?;
        let docker = ["version", "--format", "{{.Server.Version}}"];
        Ok(Self {
            day: jiff::Timestamp::now().strftime("%Y-%m-%d").to_string(),
            deras: version.split(' ').nth(1).unwrap_or_default().to_owned(),
            commit: option_env!("DERAS_BENCH_COMMIT")
                .unwrap_or("unknown")
                .to_owned(),
            cpu: after(&read("/proc/cpuinfo"), "model name"),
            cpus: read("/proc/cpuinfo").matches("processor\t").count(),
            memory_mib: kib.unwrap_or_default() / 1024,
            kernel: read("/proc/sys/kernel/osrelease").trim().to_owned(),
            docker: output(Command::new("docker").args(docker))?,
            ..Self::default()
        })
    }

    /// Measures the disk that `data` is on.
    fn measure_disk(&mut self, deras: &Path, data: &Path) -> Result<(), String> {
        let scratch = data.join("deras-compare-disk");
        fs::create_dir_all(&scratch).map_err(|e| e.to_string())?;
        let mut tune = Command::new(deras);
        tune.args(["tune", "--disk", "--output", "json", "--data-dir"]);
        let measured = output(tune.arg(&scratch));
        let _ = fs::remove_dir_all(&scratch);
        let measured = measured?;
        let measured: serde_json::Value =
            serde_json::from_str(&measured).map_err(|e| e.to_string())?;
        let number = |path| {
            measured
                .pointer(path)
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_default()
        };
        self.disk_bytes_per_second = number("/write/bytes_per_second");
        self.disk_sync_us = number("/sync_us");
        Ok(())
    }
}

/// One run, or one step of a run with rising rates.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Run {
    #[serde(flatten)]
    pub which: Which,
    /// When its load started. What is measured began later.
    pub began: jiff::Timestamp,
    pub from_s: f64,
    pub to_s: f64,
    pub value_bytes: usize,
    /// Records per second it was to take. None if it was as many as go
    /// through, where latencies say nothing.
    pub rate: Option<u64>,
    pub due: u64,
    pub acked: u64,
    pub consumed: u64,
    pub failed: u64,
    pub first_failure: Option<String>,
    /// Records per second acknowledged and consumed in the window.
    pub acked_rate: f64,
    pub consumed_rate: f64,
    pub ack: Percentiles,
    pub end_to_end: Percentiles,
    /// CPUs' worth of time the server and the load used.
    pub server_cpus: f64,
    pub load_cpus: f64,
    pub memory_mib: u64,
    /// Page cache it was charged for, which the system can drop.
    pub cache_mib: u64,
    /// Bytes written to disk for each byte of values.
    pub written: f64,
}

/// Latencies in milliseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Percentiles {
    pub p50: f64,
    pub p99: f64,
    pub p999: f64,
    pub max: f64,
}

impl Percentiles {
    pub fn of(latencies: &Latencies) -> Self {
        let ms = |nanos: u64| nanos as f64 / 1e6;
        Self {
            p50: ms(latencies.value_at_quantile(0.5)),
            p99: ms(latencies.value_at_quantile(0.99)),
            p999: ms(latencies.value_at_quantile(0.999)),
            max: ms(latencies.max()),
        }
    }
}

impl Run {
    fn new(which: &Which, outcome: &Outcome, stretch: &Stretch) -> Self {
        let second = |nanos: u64| nanos as f64 / 1e9;
        let window = second(stretch.window.to - stretch.window.from);
        let rate = |tally: &Tally| tally.records as f64 / window;
        let cost = outcome.series.cost(stretch.window);
        let values = stretch.acked.records as f64 * which.value_bytes as f64;
        Self {
            which: which.clone(),
            began: outcome.series.began,
            from_s: second(stretch.window.from),
            to_s: second(stretch.window.to),
            value_bytes: which.value_bytes,
            rate: stretch.rate,
            due: stretch.due,
            acked: stretch.acked.records,
            consumed: stretch.consumed.records,
            failed: outcome.failed,
            first_failure: outcome.first_failure.clone(),
            acked_rate: rate(&stretch.acked),
            consumed_rate: rate(&stretch.consumed),
            ack: Percentiles::of(&stretch.acked.latencies),
            end_to_end: Percentiles::of(&stretch.consumed.latencies),
            server_cpus: cost.server_cpus,
            load_cpus: cost.load_cpus,
            memory_mib: cost.memory_mib,
            cache_mib: cost.cache_mib,
            written: cost.written_bytes as f64 / values.max(1.0),
        }
    }

    /// Whether the system took what it was to take, and its consumers were
    /// not further behind than a second. If not, it has no latency to speak
    /// of.
    pub fn kept_up(&self) -> bool {
        let done = self.acked.min(self.consumed) as f64;
        done >= 0.99 * self.due as f64 && self.end_to_end.p50 < 1000.0
    }

    /// The share of what was acknowledged that no consumer got.
    pub fn lost(&self) -> f64 {
        self.acked.saturating_sub(self.consumed) as f64 / self.acked.max(1) as f64
    }

    /// The file with its histograms.
    pub fn log(&self) -> String {
        match self.rate {
            Some(rate) if self.which.stepped => format!("{}-{rate}.hlog", self.which.file()),
            _ => format!("{}.hlog", self.which.file()),
        }
    }

    pub fn megabytes(&self) -> f64 {
        self.consumed_rate * self.value_bytes as f64 / 1e6
    }
}

/// Writes the histograms of a run, `ack-window` and `read-window`, in the log
/// format that every `HdrHistogram` tool reads.
fn write_histograms(directory: &Path, run: &Run, stretch: &Stretch) -> Result<(), String> {
    let path = directory.join(run.log());
    let failed = |e: &dyn fmt::Debug| format!("cannot write {}: {e:?}", path.display());
    let (mut text, mut serializer) = (Vec::new(), V2DeflateSerializer::new());
    let mut log = IntervalLogWriterBuilder::new()
        .add_comment("deras-compare; latencies in nanoseconds, from when a record was due")
        .begin_log_with(&mut text, &mut serializer)
        .map_err(|e| failed(&e))?;
    let histograms = [
        ("ack-window", &stretch.acked.latencies),
        ("read-window", &stretch.consumed.latencies),
    ];
    for (name, latencies) in histograms {
        let window = Duration::from_secs_f64(run.to_s - run.from_s);
        log.write_histogram(latencies, Duration::ZERO, window, Tag::new(name))
            .map_err(|e| failed(&e))?;
    }
    fs::write(&path, text).map_err(|e| failed(&e))
}

impl Display for Run {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:16} {:8} {:16} {}: {:7.1} MB/s, {:9.0}/s; ack p50 {:.2} p99 {:.2} ms, read p50 {:.2} p99 {:.2} ms; \
             server {:.2} CPUs {} MiB, {:.2} written; load {:.2} CPUs; lost {:.2}%",
            self.which.system.name(),
            format!("{:?}", self.which.mode),
            self.which.workload,
            self.which.number,
            self.megabytes(),
            self.consumed_rate,
            self.ack.p50,
            self.ack.p99,
            self.end_to_end.p50,
            self.end_to_end.p99,
            self.server_cpus,
            self.memory_mib,
            self.written,
            self.load_cpus,
            self.lost() * 100.0,
        )?;
        if let Some(first) = &self.first_failure {
            write!(f, "; {} failed, first: {first}", self.failed)?;
        }
        Ok(())
    }
}

impl Display for Which {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mode = format!("{:?}", self.mode);
        let (system, workload) = (self.system.name(), &self.workload);
        write!(f, "{system:16} {mode:8} {workload:16} {}", self.number)
    }
}

/// Seconds, or that it took too long.
fn seconds(seconds: Option<f64>) -> String {
    seconds.map_or_else(|| "never".to_owned(), |s| format!("{s:.2} s"))
}

impl Display for Backlog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {} waited, read in {} at {:.0}/s; ack p99 {:.2} ms before, {:.2} ms during",
            self.which,
            self.waiting,
            seconds(self.caught_up_s),
            self.read_rate,
            self.ack_before.p99,
            self.ack_during.p99,
        )?;
        if let Some(first) = &self.first_failure {
            write!(f, "; {} failed, first: {first}", self.failed)?;
        }
        Ok(())
    }
}

impl Display for Restart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: killed after {:.1} s, first ack after {}, first read after {}; of {} acked, {} lost, {} came again",
            self.which,
            self.killed_s,
            seconds(self.to_ack_s),
            seconds(self.to_read_s),
            self.acked,
            self.lost,
            self.again,
        )
    }
}

impl Results {
    /// The results in `directory`, to add to, if they are of the same
    /// machine and the same Deras. Others would not compare.
    pub fn open(directory: &Path, deras: &Path, data: &Path) -> Result<Self, String> {
        let mut about = About::read(deras)?;
        if !directory.join("results.json").exists() {
            about.measure_disk(deras, data)?;
            return Ok(Self {
                about,
                ..Self::default()
            });
        }
        let results = Self::read(directory)?;
        let old = &results.about;
        let same =
            (&old.commit, &old.cpu, &old.kernel) == (&about.commit, &about.cpu, &about.kernel);
        if same {
            Ok(results)
        } else {
            Err(format!(
                "the results in {} are of another machine or commit; use another --out",
                directory.display()
            ))
        }
    }

    /// Every run there is.
    pub fn all(&self) -> Vec<&Which> {
        let runs = self.runs.iter().map(|run| &run.which);
        let mut all: Vec<_> = runs
            .chain(self.backlogs.iter().map(|backlog| &backlog.which))
            .chain(self.restarts.iter().map(|restart| &restart.which))
            .collect();
        // Each step of a run with rising rates is there by itself.
        all.dedup();
        all
    }

    pub fn has(&self, id: Id, mode: Mode, workload: &str, number: usize) -> bool {
        self.all().into_iter().any(|which| {
            (which.system, which.mode, which.number) == (id, mode, number)
                && which.workload == workload
        })
    }

    pub fn add_steady(
        &mut self,
        directory: &Path,
        which: &Which,
        outcome: &Outcome,
    ) -> Result<(), String> {
        which.write_seconds(directory, &outcome.series)?;
        for stretch in &outcome.stretches {
            let run = Run::new(which, outcome, stretch);
            eprintln!("{run}");
            write_histograms(directory, &run, stretch)?;
            self.runs.push(run);
        }
        Ok(())
    }

    pub fn add_caught_up(
        &mut self,
        directory: &Path,
        which: Which,
        done: &CaughtUp,
    ) -> Result<(), String> {
        which.write_seconds(directory, &done.series)?;
        let backlog = Backlog {
            which,
            began: done.series.began,
            waiting: done.waiting,
            came_s: done.came,
            caught_up_s: done.seconds,
            read_rate: done.rate,
            ack_before: done.before,
            ack_during: done.during,
            failed: done.failed,
            first_failure: done.first_failure.clone(),
        };
        eprintln!("{backlog}");
        self.backlogs.push(backlog);
        Ok(())
    }

    pub fn add_restarted(
        &mut self,
        directory: &Path,
        which: Which,
        done: &Restarted,
    ) -> Result<(), String> {
        which.write_seconds(directory, &done.series)?;
        let restart = Restart {
            which,
            began: done.series.began,
            killed_s: done.killed,
            to_ack_s: done.to_ack,
            to_read_s: done.to_read,
            acked: done.acked,
            lost: done.lost,
            again: done.again,
        };
        eprintln!("{restart}");
        self.restarts.push(restart);
        Ok(())
    }

    pub fn write(&self, directory: &Path) -> Result<(), String> {
        let path = directory.join("results.json");
        let mut text = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        text.push('\n');
        fs::write(&path, text).map_err(|e| format!("cannot write {}: {e}", path.display()))
    }

    pub fn read(directory: &Path) -> Result<Self, String> {
        let path = directory.join("results.json");
        let text = fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        serde_json::from_slice(&text).map_err(|e| format!("{}: {e}", path.display()))
    }
}
