// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The workloads of PLAN 9.3 that one node runs, and how long each lasts.

use std::time::Duration;

use deras::Preset;

use crate::queue::Job;

/// Bytes of record values in the MB that rates are given in.
pub(crate) const MB: u64 = 1_000_000;

/// One workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Workload {
    /// Its name in PLAN 9.3.
    pub(crate) id: &'static str,
    /// What it shows.
    pub(crate) title: &'static str,
    /// Bytes of each record's value.
    pub(crate) value_bytes: usize,
    pub(crate) partitions: u32,
    pub(crate) producers: usize,
    pub(crate) consumers: usize,
    /// How the producers are set up, besides sending uncompressed.
    pub(crate) preset: Preset,
    /// What the consumers do if they are the workers of a queue.
    pub(crate) job: Option<Job>,
    /// The rates it runs at, in MB/s of values.
    pub(crate) rates: Rates,
}

/// The rates a workload runs at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rates {
    /// The highest the consumers keep up with, which has to be found.
    Highest,
    /// These, in MB/s.
    Fixed(&'static [u64]),
    /// This many messages an hour, which are all published before the first
    /// is due.
    Later(u64),
}

const W1: Workload = Workload {
    id: "W1",
    title: "Maximum throughput",
    value_bytes: 1024,
    partitions: 100,
    producers: 16,
    consumers: 16,
    preset: Preset::HighThroughput,
    job: None,
    rates: Rates::Highest,
};

const W6: Workload = Workload {
    id: "W6",
    title: "Work queue",
    value_bytes: 1024,
    partitions: 16,
    producers: 4,
    consumers: 64,
    preset: Preset::LowLatency,
    job: Some(Job {
        takes: Duration::from_millis(1),
        hands_back: 100,
        comes_again: Duration::from_secs(1),
    }),
    rates: Rates::Highest,
};

/// Every workload `deras-bench` knows.
pub(crate) const ALL: [Workload; 5] = [
    W1,
    Workload {
        id: "W2",
        title: "Latency at fixed rates",
        preset: Preset::LowLatency,
        rates: Rates::Fixed(&[50, 200, 500, 1000]),
        ..W1
    },
    Workload {
        id: "W3",
        title: "Small records",
        value_bytes: 100,
        ..W1
    },
    W6,
    Workload {
        id: "W7",
        title: "Scheduled messages",
        consumers: 16,
        job: Some(Job {
            takes: Duration::ZERO,
            hands_back: u64::MAX,
            comes_again: Duration::ZERO,
        }),
        rates: Rates::Later(1_000_000),
        ..W6
    },
];

impl Workload {
    /// The workload called `id`, in any case.
    pub(crate) fn find(id: &str) -> Option<Self> {
        ALL.into_iter().find(|w| w.id.eq_ignore_ascii_case(id))
    }

    /// Records per second that make `rate` MB/s.
    pub(crate) fn records(&self, rate: u64) -> u64 {
        rate * MB / self.value_bytes as u64
    }
}

/// How long to run, and how often.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shape {
    /// Load before the measurement starts.
    pub(crate) warm_up: Duration,
    /// Load that is measured.
    pub(crate) window: Duration,
    /// The time scheduled messages are spread over.
    pub(crate) later: Duration,
    /// Runs of each rate; the report shows the median one.
    pub(crate) runs: usize,
}

impl Shape {
    /// The shape named `name`: `reference` is what results are published
    /// with, `laptop` a quick look, and `smoke` only shows that it works.
    pub(crate) fn find(name: &str) -> Option<Self> {
        let (warm_up, window, later, runs) = match name {
            "reference" => (300, 1800, 3600, 3),
            "laptop" => (30, 120, 3600, 3),
            "smoke" => (2, 5, 5, 1),
            _ => return None,
        };
        Some(Self {
            warm_up: Duration::from_secs(warm_up),
            window: Duration::from_secs(window),
            later: Duration::from_secs(later),
            runs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workloads_are_found_by_name() {
        assert_eq!(Workload::find("w2").unwrap().id, "W2");
        assert_eq!(Workload::find("W9"), None);
        assert_eq!(Workload::find("W3").unwrap().records(50), 500_000);
        assert_eq!(Workload::find("W6").unwrap().consumers, 64);
    }

    #[test]
    fn shapes_are_the_ones_the_targets_document_names() {
        let reference = Shape::find("reference").unwrap();
        assert_eq!(reference.warm_up, Duration::from_mins(5));
        assert_eq!(reference.window, Duration::from_mins(30));
        assert_eq!(reference.runs, 3);
        assert_eq!(Shape::find("fast"), None);
    }
}
