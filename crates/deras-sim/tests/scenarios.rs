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
