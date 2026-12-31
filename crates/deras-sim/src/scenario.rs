// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Randomised scenarios with invariant checks, one run per seed.

use core::fmt;
use core::time::Duration;

use deras_core::toy::{Counter, CounterConfig, CounterInput, Counts};
use deras_io::{Instant, Rng};
use deras_proto::NodeId;

use crate::{NetFaults, Sim, SimNode, TraceHash};

mod checks;
mod cold_reads;
mod consumer_groups;
mod disk_full;
mod idempotent_producer;
mod partition_log;
mod retention;
mod serving;
mod share_groups;
mod storage_faults;
mod stream_catalog;
mod stream_limits;

pub use cold_reads::{ReplayOutcome, ReplayPlant, ReplayTally, cold_reads, cold_reads_with};
pub use consumer_groups::{
    GroupOutcome, GroupPlant, GroupTally, consumer_groups, consumer_groups_with,
};
pub use disk_full::{DiskOutcome, DiskPlant, DiskTally, disk_full, disk_full_with};
pub use idempotent_producer::{
    ProducerOutcome, ProducerPlant, ProducerTally, idempotent_producer, idempotent_producer_with,
};
pub use partition_log::{LogOutcome, LogTally, Plant, partition_log, partition_log_with};
pub use retention::{RetentionOutcome, RetentionPlant, RetentionTally, retention, retention_with};
pub use serving::{ServingOutcome, ServingPlant, ServingTally, serving, serving_with};
pub use share_groups::{ShareOutcome, SharePlant, ShareTally, share_groups, share_groups_with};
pub use storage_faults::{
    DiskFault, FaultOutcome, FaultPlant, FaultTally, storage_faults, storage_faults_planted,
    storage_faults_with,
};
pub use stream_catalog::{
    CatalogOutcome, CatalogPlant, CatalogTally, stream_catalog, stream_catalog_with,
};

pub use stream_limits::{LimitOutcome, LimitPlant, LimitTally, stream_limits, stream_limits_with};

/// A broken invariant, with the virtual time it was detected at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    /// When the check failed.
    pub at: Instant,
    /// What was wrong.
    pub message: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "at {}: {}", self.at, self.message)
    }
}

/// The result of one scenario run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// The seed the run was derived from.
    pub seed: u64,
    /// Hash of every event processed; equal for equal seeds.
    pub trace: TraceHash,
    /// Number of events processed.
    pub steps: u64,
    /// `Ok` if every invariant held.
    pub result: Result<(), Violation>,
}

/// Access to a counter node's view, so that variants can share the scenario.
pub trait CounterView {
    /// This node's view of every node's count.
    fn view(&self) -> &Counts;
}

impl CounterView for Counter {
    fn view(&self) -> &Counts {
        self.counts()
    }
}

const CHAOS: Duration = Duration::from_secs(3);
const SETTLE: Duration = Duration::from_secs(2);
const WINDOW: Duration = Duration::from_millis(250);

/// Runs the toy counter scenario for `seed`.
#[must_use]
pub fn counter(seed: u64) -> Outcome {
    counter_with(seed, Counter::new)
}

/// Runs the counter scenario with nodes built by `make`.
///
/// For three seconds the network delays, drops, duplicates, and reorders
/// messages, and partitions come and go while clients increment random nodes.
/// Then the network heals and calms down for two seconds.
///
/// - Safety, after every event: no node believes another node counted more
///   than that node did.
/// - Liveness, at the end: every node agrees on every count.
pub fn counter_with<S, F>(seed: u64, make: F) -> Outcome
where
    S: SimNode<Input = CounterInput> + CounterView,
    F: Fn(CounterConfig) -> S,
{
    let mut sim = Sim::new(seed, Duration::from_millis(20));
    let node_count = 3 + sim.rng().below(3);
    let ids: Vec<NodeId> = (1..=node_count).map(NodeId::new).collect();
    for &id in &ids {
        let peers = ids.iter().copied().filter(|p| *p != id).collect();
        let interval = Duration::from_millis(50 + sim.rng().below(100));
        sim.add_node(
            id,
            make(CounterConfig {
                id,
                peers,
                gossip_interval: interval,
            }),
        );
    }

    let chaos = NetFaults {
        min_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(1 + sim.rng().below(80)),
        drop_ppm: u32::try_from(sim.rng().below(300_000)).unwrap_or(0),
        duplicate_ppm: u32::try_from(sim.rng().below(100_000)).unwrap_or(0),
    };
    sim.set_faults(chaos);

    let chaos_ns = nanos(CHAOS);
    for _ in 0..20 + sim.rng().below(80) {
        let at = Instant::from_nanos(sim.rng().below(chaos_ns));
        let to = ids[index(sim.rng().below(node_count))];
        let by = 1 + sim.rng().below(9);
        sim.input_at(at, to, CounterInput::Increment { by });
    }

    let result = (|| {
        let mut window_end = Instant::ZERO;
        while window_end < Instant::from_nanos(chaos_ns) {
            window_end = window_end.saturating_add(WINDOW);
            if sim.rng().chance(1, 4) {
                let side: Vec<NodeId> = ids
                    .iter()
                    .copied()
                    .filter(|_| sim.rng().chance(1, 2))
                    .collect();
                sim.partition(&side);
            } else if sim.rng().chance(1, 3) {
                sim.heal();
            }
            sim.run_until_checked(window_end, safety)?;
        }
        sim.heal();
        sim.set_faults(NetFaults::CALM);
        let end = Instant::from_nanos(chaos_ns).saturating_add(SETTLE);
        sim.run_until_checked(end, safety)?;
        liveness(&sim)
    })();

    Outcome {
        seed,
        trace: sim.trace_hash(),
        steps: sim.steps(),
        result,
    }
}

fn safety<S: SimNode + CounterView>(sim: &Sim<S>) -> Result<(), Violation> {
    for (observer, node) in sim.nodes() {
        for (&subject, &believed) in node.view() {
            let actual = sim
                .node(subject)
                .and_then(|n| n.view().get(&subject).copied())
                .unwrap_or(0);
            if believed > actual {
                return Err(Violation {
                    at: sim.now(),
                    message: format!(
                        "{observer} believes {subject} counted {believed}, but it counted {actual}"
                    ),
                });
            }
        }
    }
    Ok(())
}

fn liveness<S: SimNode + CounterView>(sim: &Sim<S>) -> Result<(), Violation> {
    let mut nodes = sim.nodes();
    let Some((first_id, first)) = nodes.next() else {
        return Ok(());
    };
    for (id, node) in nodes {
        if node.view() != first.view() {
            return Err(Violation {
                at: sim.now(),
                message: format!(
                    "{id} and {first_id} did not converge: {:?} != {:?}",
                    node.view(),
                    first.view()
                ),
            });
        }
    }
    Ok(())
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

fn index(i: u64) -> usize {
    usize::try_from(i).unwrap_or(0)
}
