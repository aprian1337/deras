// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Results as they are kept: `results.json`, and each run's histograms in
//! the log format that every `HdrHistogram` tool reads.

use std::fs;
use std::path::Path;
use std::time::Duration;

use deras::Preset;
use hdrhistogram::serialization::V2DeflateSerializer;
use hdrhistogram::serialization::interval_log::{IntervalLogWriterBuilder, Tag};
use serde::{Deserialize, Serialize};

use crate::load::Outcome;
use crate::machine::Machine;
use crate::node::Usage;
use crate::queue::Handled;
use crate::record::{Latencies, Tally};

/// The version of the layout of `results.json`.
pub(crate) const SCHEMA: u32 = 1;

/// Everything one call of `deras-bench run` measured.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Results {
    pub(crate) schema: u32,
    /// When it started, in UTC.
    pub(crate) started: String,
    /// What whoever ran it says about it.
    pub(crate) note: Option<String>,
    pub(crate) version: String,
    /// The commit it was built from.
    pub(crate) commit: String,
    pub(crate) machine: Machine,
    pub(crate) node_cpus: String,
    pub(crate) load_cpus: String,
    /// The lines the node logged when it started.
    pub(crate) node_log: Vec<String>,
    /// Every option of the node, as `deras config show --effective` has it.
    pub(crate) node_config: serde_json::Value,
    pub(crate) warm_up_s: u64,
    pub(crate) window_s: u64,
    pub(crate) runs: Vec<Run>,
}

/// One run of one workload at one rate.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Run {
    /// Names it and its histogram log.
    pub(crate) name: String,
    pub(crate) workload: String,
    pub(crate) driver: String,
    pub(crate) value_bytes: usize,
    pub(crate) partitions: u32,
    pub(crate) producers: usize,
    pub(crate) consumers: usize,
    /// The producers' preset; they do not compress.
    pub(crate) preset: Preset,
    pub(crate) retention_bytes: Option<u64>,
    /// Records per second it was to send. None for a closed loop, whose
    /// latencies mean nothing.
    pub(crate) target_rate: Option<u64>,
    /// Records per second acknowledged and consumed in the window.
    pub(crate) acked_rate: f64,
    pub(crate) consumed_rate: f64,
    /// Whether the backlog stayed under a second of load.
    pub(crate) kept_up: bool,
    pub(crate) due: u64,
    pub(crate) acked: u64,
    pub(crate) consumed: u64,
    pub(crate) failed: u64,
    pub(crate) first_failure: Option<String>,
    /// From when a record was due to its acknowledgement.
    pub(crate) ack: Percentiles,
    /// From when a record was due to when a consumer had it.
    pub(crate) end_to_end: Percentiles,
    /// CPUs' worth of time the node used.
    pub(crate) node_cpus_busy: f64,
    pub(crate) peak_rss_kib: u64,
    /// Bytes written to disk for each byte of values.
    pub(crate) write_amplification: f64,
    /// What the workers did, if it was a queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handled: Option<HandledOf>,
    pub(crate) seconds: Vec<SecondOf>,
}

/// What happened to the messages of a queue.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct HandledOf {
    /// From when a worker acknowledged a message to when it knew that the
    /// node has that.
    pub(crate) settled: Percentiles,
    /// How much later than asked for a message came that was handed back.
    pub(crate) late: Percentiles,
    pub(crate) handed_back: u64,
    pub(crate) again: u64,
    /// Messages that came before their time.
    pub(crate) early: u64,
    /// Deliveries of a message that nobody handed back.
    pub(crate) twice: u64,
    /// Published, and never delivered.
    pub(crate) lost: u64,
    /// Acknowledgements the node did not take.
    pub(crate) refused: u64,
}

impl HandledOf {
    fn new(handled: &Handled) -> Self {
        Self {
            settled: Percentiles::of(&handled.settled.latencies),
            late: Percentiles::of(&handled.late),
            handed_back: handled.handed_back,
            again: handled.again,
            early: handled.early,
            twice: handled.twice,
            lost: handled.lost,
            refused: handled.refused,
        }
    }

    /// Whether every message came as often as it should have, and none
    /// before its time.
    pub(crate) const fn is_right(&self) -> bool {
        self.again == self.handed_back
            && self.early == 0
            && self.twice == 0
            && self.lost == 0
            && self.refused == 0
    }
}

/// Latencies in microseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Percentiles {
    pub(crate) p50: f64,
    pub(crate) p90: f64,
    pub(crate) p99: f64,
    pub(crate) p999: f64,
    pub(crate) p9999: f64,
    pub(crate) max: f64,
}

/// One second of a run.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct SecondOf {
    pub(crate) at: f64,
    pub(crate) measured: bool,
    pub(crate) acked: u64,
    pub(crate) consumed: u64,
    pub(crate) backlog: u64,
    pub(crate) ack_p99: f64,
    pub(crate) rss_kib: u64,
}

#[expect(clippy::cast_precision_loss, reason = "a report rounds more than this")]
fn micros(nanos: u64) -> f64 {
    nanos as f64 / 1000.0
}

impl Percentiles {
    fn of(latencies: &Latencies) -> Self {
        let at = |quantile| micros(latencies.value_at_quantile(quantile));
        Self {
            p50: at(0.5),
            p90: at(0.9),
            p99: at(0.99),
            p999: at(0.999),
            p9999: at(0.9999),
            max: micros(latencies.max()),
        }
    }
}

/// What a run was, before it is known how it went.
#[derive(Clone, Debug)]
pub(crate) struct Label {
    pub(crate) name: String,
    pub(crate) workload: String,
    pub(crate) driver: String,
    pub(crate) retention_bytes: Option<u64>,
}

impl Run {
    #[expect(clippy::cast_precision_loss, reason = "a report rounds more than this")]
    pub(crate) fn new(label: Label, load: &crate::load::Load, outcome: &Outcome) -> Self {
        let window = outcome.window.as_secs_f64();
        let rate = |tally: &Tally| tally.records as f64 / window;
        let (began, ended) = outcome.usage;
        let used = |of: fn(&Usage) -> u64| of(&ended).saturating_sub(of(&began)) as f64;
        let values = outcome.acked.records as f64 * load.value_bytes as f64;
        Self {
            name: label.name,
            workload: label.workload,
            driver: label.driver,
            retention_bytes: label.retention_bytes,
            value_bytes: load.value_bytes,
            partitions: load.partitions,
            producers: load.producers,
            consumers: load.consumers,
            preset: load.preset,
            target_rate: load.rate,
            acked_rate: rate(&outcome.acked),
            consumed_rate: rate(&outcome.consumed),
            kept_up: outcome.kept_up,
            due: outcome.due,
            acked: outcome.acked.records,
            consumed: outcome.consumed.records,
            failed: outcome.failed,
            first_failure: outcome.first_failure.clone(),
            ack: Percentiles::of(&outcome.acked.latencies),
            end_to_end: Percentiles::of(&outcome.consumed.latencies),
            node_cpus_busy: used(|u| u.cpu_ms) / 1000.0 / window,
            peak_rss_kib: ended.peak_rss_kib,
            write_amplification: used(|u| u.written_bytes) / values.max(1.0),
            handled: outcome.handled.as_ref().map(HandledOf::new),
            seconds: outcome
                .seconds
                .iter()
                .zip(&outcome.by_second)
                .map(|(second, (ack, _))| SecondOf {
                    at: second.at,
                    measured: second.measured,
                    acked: second.acked,
                    consumed: second.consumed,
                    backlog: second.backlog,
                    ack_p99: micros(ack.value_at_quantile(0.99)),
                    rss_kib: second.usage.rss_kib,
                })
                .collect(),
        }
    }

    /// MB/s of values acknowledged.
    #[expect(clippy::cast_precision_loss, reason = "a report rounds more than this")]
    pub(crate) fn megabytes(&self) -> f64 {
        self.acked_rate * self.value_bytes as f64 / crate::workload::MB as f64
    }
}

/// Writes the histograms of a run: `ack` and `end-to-end` for each second,
/// and `ack-window` and `end-to-end-window` for the whole window, which
/// count each record in the window it was due in.
pub(crate) fn write_histograms(path: &Path, outcome: &Outcome) -> Result<(), String> {
    let failed = |e: &dyn std::fmt::Debug| format!("cannot write {}: {e:?}", path.display());
    let mut text = Vec::new();
    let mut serializer = V2DeflateSerializer::new();
    let mut log = IntervalLogWriterBuilder::new()
        .add_comment("deras-bench; latencies in nanoseconds, from when a record was due")
        .begin_log_with(&mut text, &mut serializer)
        .map_err(|e| failed(&e))?;
    let mut write = |at: Duration, length: Duration, name: &str, latencies: &Latencies| {
        let tag = Tag::new(name);
        log.write_histogram(latencies, at, length, tag)
            .map_err(|e| failed(&e))
    };
    let mut from = 0.0;
    for (second, (ack, end_to_end)) in outcome.seconds.iter().zip(&outcome.by_second) {
        let at = Duration::from_secs_f64(from);
        let length = Duration::from_secs_f64((second.at - from).max(0.0));
        write(at, length, "ack", ack)?;
        write(at, length, "end-to-end", end_to_end)?;
        from = second.at;
    }
    let window = outcome.window;
    let from = Duration::from_secs_f64(from).saturating_sub(window);
    write(from, window, "ack-window", &outcome.acked.latencies)?;
    write(
        from,
        window,
        "end-to-end-window",
        &outcome.consumed.latencies,
    )?;
    if let Some(handled) = &outcome.handled {
        write(from, window, "settled-window", &handled.settled.latencies)?;
        write(from, window, "come-again-window", &handled.late)?;
    }
    fs::write(path, text).map_err(|e| failed(&e))
}

impl Results {
    /// What the node said its caches and buffers take at most.
    pub(crate) fn memory_limit_mib(&self) -> Option<u64> {
        self.node_log.iter().find_map(|line| {
            let (_, rest) = line.split_once("caches and buffers take up to ")?;
            rest.split(' ').next()?.parse().ok()
        })
    }

    /// Checks that no run took more memory than that and a tenth.
    pub(crate) fn check_memory(&self) -> Result<(), String> {
        let limit = self
            .memory_limit_mib()
            .ok_or("the node did not log what its caches and buffers take")?;
        let allowed = limit + limit / 10;
        for run in &self.runs {
            let peak = run.peak_rss_kib.div_ceil(1024);
            if peak > allowed {
                return Err(format!(
                    "{} took {peak} MiB; its caches and buffers take up to {limit} MiB, and with a tenth \
                     for everything else that is {allowed} MiB",
                    run.name
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn write(&self, directory: &Path) -> Result<(), String> {
        let path = directory.join("results.json");
        let failed = |e: String| format!("cannot write {}: {e}", path.display());
        let mut text = serde_json::to_string(self).map_err(|e| failed(e.to_string()))?;
        text.push('\n');
        fs::write(&path, text).map_err(|e| failed(e.to_string()))
    }

    pub(crate) fn read(directory: &Path) -> Result<Self, String> {
        let path = directory.join("results.json");
        let failed = |e: String| format!("cannot read {}: {e}", path.display());
        let text = fs::read(&path).map_err(|e| failed(e.to_string()))?;
        let results: Self = serde_json::from_slice(&text).map_err(|e| failed(e.to_string()))?;
        if results.schema != SCHEMA {
            return Err(failed(format!("its layout is version {}", results.schema)));
        }
        Ok(results)
    }
}

/// The run whose p99 to the acknowledgement is the middle one.
pub(crate) fn median<'a>(runs: &[&'a Run]) -> Option<&'a Run> {
    let mut runs = runs.to_vec();
    runs.sort_by(|a, b| a.ack.p99.total_cmp(&b.ack.p99));
    runs.get(runs.len().saturating_sub(1) / 2).copied()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::latencies;

    #[test]
    fn percentiles_are_in_microseconds() {
        let mut values = latencies();
        for ms in 1..=1000 {
            values.record(ms * 1_000_000).unwrap();
        }
        let percentiles = Percentiles::of(&values);
        assert!(
            (percentiles.p50 - 500_000.0).abs() < 1000.0,
            "{percentiles:?}"
        );
        assert!((percentiles.p999 - 999_000.0).abs() < 2000.0);
        assert!((percentiles.max - 1_000_000.0).abs() < 2000.0);
    }
}
