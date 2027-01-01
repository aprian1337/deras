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

use crate::load::Outcome;
use crate::plan::{Id, Mode, Setup, Workload};
use crate::record::{Latencies, Tally};
use crate::server::output;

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

/// One run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Run {
    pub system: Id,
    pub mode: Mode,
    pub workload: String,
    pub number: usize,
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
    fn of(latencies: &Latencies) -> Self {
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
    pub fn new(
        setup: &Setup,
        workload: Workload,
        number: usize,
        window: Duration,
        outcome: &Outcome,
    ) -> Self {
        let window = window.as_secs_f64();
        let rate = |tally: &Tally| tally.records as f64 / window;
        let (began, ended) = outcome.usage;
        let values = outcome.acked.records as f64 * workload.value_bytes as f64;
        Self {
            system: setup.id,
            mode: setup.mode,
            workload: workload.id.to_owned(),
            number,
            value_bytes: workload.value_bytes,
            rate: workload.rate,
            due: outcome.due,
            acked: outcome.acked.records,
            consumed: outcome.consumed.records,
            failed: outcome.failed,
            first_failure: outcome.first_failure.clone(),
            acked_rate: rate(&outcome.acked),
            consumed_rate: rate(&outcome.consumed),
            ack: Percentiles::of(&outcome.acked.latencies),
            end_to_end: Percentiles::of(&outcome.consumed.latencies),
            server_cpus: ended.cpu_ms.saturating_sub(began.cpu_ms) as f64 / 1000.0 / window,
            load_cpus: outcome.load_cpu_ms as f64 / 1000.0 / window,
            memory_mib: ended.memory_kib / 1024,
            written: ended.written_bytes.saturating_sub(began.written_bytes) as f64
                / values.max(1.0),
        }
    }

    /// The share of what was acknowledged that no consumer got.
    pub fn lost(&self) -> f64 {
        self.acked.saturating_sub(self.consumed) as f64 / self.acked.max(1) as f64
    }

    /// The file with its histograms.
    pub fn log(&self) -> String {
        let word = |value: serde_json::Result<serde_json::Value>| {
            let value = value.ok();
            let word = value.as_ref().and_then(serde_json::Value::as_str);
            word.unwrap_or_default().to_owned()
        };
        let (system, mode) = (
            word(serde_json::to_value(self.system)),
            word(serde_json::to_value(self.mode)),
        );
        format!("{system}-{mode}-{}-{}.hlog", self.workload, self.number)
    }

    pub fn megabytes(&self) -> f64 {
        self.consumed_rate * self.value_bytes as f64 / 1e6
    }
}

/// Writes the histograms of a run, `ack-window` and `read-window`, in the log
/// format that every `HdrHistogram` tool reads.
pub fn write_histograms(directory: &Path, run: &Run, outcome: &Outcome) -> Result<(), String> {
    let path = directory.join(run.log());
    let failed = |e: &dyn fmt::Debug| format!("cannot write {}: {e:?}", path.display());
    let (mut text, mut serializer) = (Vec::new(), V2DeflateSerializer::new());
    let mut log = IntervalLogWriterBuilder::new()
        .add_comment("deras-compare; latencies in nanoseconds, from when a record was due")
        .begin_log_with(&mut text, &mut serializer)
        .map_err(|e| failed(&e))?;
    let histograms = [
        ("ack-window", &outcome.acked.latencies),
        ("read-window", &outcome.consumed.latencies),
    ];
    for (name, latencies) in histograms {
        let window =
            Duration::from_secs_f64(outcome.acked.records as f64 / run.acked_rate.max(1.0));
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
            self.system.name(),
            format!("{:?}", self.mode),
            self.workload,
            self.number,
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

    pub fn has(&self, id: Id, mode: Mode, workload: &str, number: usize) -> bool {
        let same = |run: &Run| (run.system, run.mode, run.number) == (id, mode, number);
        self.runs
            .iter()
            .any(|run| same(run) && run.workload == workload)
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
