// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A run is fully determined by its seed.

use core::time::Duration;

use deras_core::toy::{Counter, CounterConfig, CounterInput};
use deras_io::{Instant, Rng};
use deras_proto::NodeId;
use deras_sim::{Sim, TraceHash};

fn run(seed: u64) -> (TraceHash, u64, Vec<u64>) {
    let ids: Vec<NodeId> = (1..=3).map(NodeId::new).collect();
    let mut sim = Sim::new(seed, Duration::from_millis(20));
    for &id in &ids {
        let peers = ids.iter().copied().filter(|p| *p != id).collect();
        let config = CounterConfig {
            id,
            peers,
            gossip_interval: Duration::from_millis(100),
        };
        sim.add_node(id, Counter::new(config));
    }
    for _ in 0..50 {
        let at = Instant::from_nanos(sim.rng().below(2_000_000_000));
        let to = ids[usize::try_from(sim.rng().below(3)).unwrap_or(0)];
        let by = sim.rng().below(10);
        sim.input_at(at, to, CounterInput::Increment { by });
    }
    sim.run_until(Instant::from_nanos(5_000_000_000));
    let values = sim.nodes().map(|(_, n)| n.value()).collect();
    (sim.trace_hash(), sim.steps(), values)
}

#[test]
fn same_seed_gives_the_same_trace() {
    for seed in 0..16 {
        assert_eq!(run(seed), run(seed), "seed {seed} is not deterministic");
    }
}

#[test]
fn different_seeds_explore_different_schedules() {
    assert_ne!(run(1).0, run(2).0);
}

#[test]
fn the_toy_counter_converges_without_faults() {
    for seed in 0..16 {
        let (_, _, values) = run(seed);
        assert!(
            values.windows(2).all(|w| w[0] == w[1]),
            "seed {seed}: {values:?}"
        );
    }
}

/// Pins the trace of a few seeds. A change here means a run with the same
/// seed now does something different, which breaks replaying a seed from an
/// older failure report. If the change is intended, review it with
/// `cargo insta review` and say why in the commit.
#[test]
fn traces_are_pinned() {
    let lines: Vec<String> = (0..4)
        .map(|seed| {
            let (trace, steps, values) = run(seed);
            format!("seed {seed}: trace {trace}, {steps} steps, values {values:?}")
        })
        .collect();
    insta::assert_snapshot!(lines.join("\n"), @"
    seed 0: trace db6894d4e5de20fe, 1100 steps, values [255, 255, 255]
    seed 1: trace f1dc5760d3392b2d, 1100 steps, values [240, 240, 240]
    seed 2: trace 315ab421c6fa5109, 1100 steps, values [251, 251, 251]
    seed 3: trace a14d40e4ca464543, 1100 steps, values [227, 227, 227]
    ");
}
