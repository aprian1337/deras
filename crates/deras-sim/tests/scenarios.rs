// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The counter scenario holds its invariants, replays from a seed, and catches a planted bug.

use deras_core::toy::{Counter, CounterConfig, CounterInput, CounterOutput, Counts};
use deras_io::{Instant, StateMachine};
use deras_proto::NodeId;
use deras_sim::SimNode;
use deras_sim::scenario::{self, CounterView};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 256;

#[test]
fn fixed_seeds_hold_every_invariant() {
    for seed in 0..CI_SEEDS {
        let outcome = scenario::counter(seed);
        assert!(
            outcome.result.is_ok(),
            "seed {seed} failed: {:?}\nreplay with: cargo xtask sim --seed {seed}",
            outcome.result
        );
    }
}

#[test]
fn a_seed_replays_identically() {
    for seed in [0, 1, 42, u64::MAX] {
        assert_eq!(scenario::counter(seed), scenario::counter(seed));
    }
}

/// A counter that inflates what peers report, which breaks safety.
#[derive(Debug)]
struct Inflating(Counter);

impl StateMachine for Inflating {
    type Input = CounterInput;
    type Output = CounterOutput;

    fn step(&mut self, now: Instant, input: CounterInput, out: &mut Vec<CounterOutput>) {
        let input = match input {
            CounterInput::Gossip { from, mut counts } => {
                if let Some(count) = counts.get_mut(&from) {
                    *count += 1;
                }
                CounterInput::Gossip { from, counts }
            }
            other => other,
        };
        self.0.step(now, input, out);
    }
}

impl SimNode for Inflating {
    fn tick() -> CounterInput {
        Counter::tick()
    }

    fn route(from: NodeId, output: CounterOutput) -> Option<(NodeId, CounterInput)> {
        Counter::route(from, output)
    }
}

impl CounterView for Inflating {
    fn view(&self) -> &Counts {
        self.0.counts()
    }
}

fn buggy(seed: u64) -> scenario::Outcome {
    scenario::counter_with(seed, |config: CounterConfig| {
        Inflating(Counter::new(config))
    })
}

#[test]
fn a_planted_bug_is_caught_and_its_failure_replays() {
    let failing = (0..32).find(|&seed| buggy(seed).result.is_err());
    let seed = failing.expect("the simulator finds the planted bug within 32 seeds");
    let first = buggy(seed);
    let again = buggy(seed);
    assert_eq!(first, again, "the failing seed reproduces the same failure");
    let message = first.result.unwrap_err().message;
    assert!(message.contains("believes"), "{message}");
}

/// A counter that ignores what peers report, so nodes never converge.
#[derive(Debug)]
struct Deaf(Counter);

impl StateMachine for Deaf {
    type Input = CounterInput;
    type Output = CounterOutput;

    fn step(&mut self, now: Instant, input: CounterInput, out: &mut Vec<CounterOutput>) {
        if !matches!(input, CounterInput::Gossip { .. }) {
            self.0.step(now, input, out);
        }
    }
}

impl SimNode for Deaf {
    fn tick() -> CounterInput {
        Counter::tick()
    }

    fn route(from: NodeId, output: CounterOutput) -> Option<(NodeId, CounterInput)> {
        Counter::route(from, output)
    }
}

impl CounterView for Deaf {
    fn view(&self) -> &Counts {
        self.0.counts()
    }
}

#[test]
fn nodes_that_never_converge_fail_liveness() {
    let outcome = scenario::counter_with(0, |config: CounterConfig| Deaf(Counter::new(config)));
    let message = outcome.result.expect_err("liveness fails").message;
    assert!(message.contains("did not converge"), "{message}");
}

#[test]
fn a_counter_views_its_own_count() {
    let id = NodeId::new(1);
    let mut counter = Counter::new(CounterConfig {
        id,
        peers: vec![],
        gossip_interval: core::time::Duration::from_millis(50),
    });
    counter.step(
        Instant::ZERO,
        CounterInput::Increment { by: 4 },
        &mut Vec::new(),
    );
    assert_eq!(counter.view().get(&id), Some(&4));
}

#[test]
fn a_violation_shows_its_time_and_message() {
    let violation = scenario::Violation {
        at: Instant::from_nanos(1_500_000),
        message: "n1 believes n2 counted 3, but it counted 2".into(),
    };
    assert_eq!(
        violation.to_string(),
        format!(
            "at {}: n1 believes n2 counted 3, but it counted 2",
            violation.at
        )
    );
}

/// Pins the outcome of a few scenario seeds. A change here means the same
/// seed now runs a different scenario, which breaks replaying a seed from an
/// older failure report. If the change is intended, review it with
/// `cargo insta review` and say why in the commit.
#[test]
fn scenario_outcomes_are_pinned() {
    let lines: Vec<String> = (0..4)
        .map(|seed| {
            let outcome = scenario::counter(seed);
            format!(
                "seed {seed}: trace {}, {} steps, {:?}",
                outcome.trace, outcome.steps, outcome.result
            )
        })
        .collect();
    insta::assert_snapshot!(lines.join("\n"), @"
    seed 0: trace a021e635a2e1ccc3, 1442 steps, Ok(())
    seed 1: trace f30acaeba156a3e0, 1989 steps, Ok(())
    seed 2: trace 46351eb4b6375864, 1059 steps, Ok(())
    seed 3: trace 5aa4ebbb32d03ce1, 2010 steps, Ok(())
    ");
}
