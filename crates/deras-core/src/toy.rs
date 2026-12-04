// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A replicated counter used to test drivers and the simulator.
//!
//! Each node counts its own increments and gossips its view of every node's
//! count to its peers on a timer. Views merge by taking the larger count per
//! node (a grow-only counter), so messages may be lost, duplicated, delayed,
//! or reordered and the nodes still converge once gossip gets through.

use core::time::Duration;
use std::collections::BTreeMap;

use deras_io::{Instant, StateMachine};
use deras_proto::NodeId;

/// Each node's count of its own increments, as far as one node knows.
pub type Counts = BTreeMap<NodeId, u64>;

/// Static settings of one counter node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CounterConfig {
    /// This node.
    pub id: NodeId,
    /// The other nodes it gossips with.
    pub peers: Vec<NodeId>,
    /// How often it gossips its view.
    pub gossip_interval: Duration,
}

/// What a counter node reacts to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CounterInput {
    /// A timer tick; gossip is sent when the interval has elapsed.
    Tick,
    /// A client adds `by` to the counter at this node.
    Increment {
        /// Amount to add.
        by: u64,
    },
    /// A peer's view of the counts.
    Gossip {
        /// The sending node.
        from: NodeId,
        /// Its view.
        counts: Counts,
    },
}

/// What a counter node asks its driver to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CounterOutput {
    /// Send this node's view to a peer.
    Gossip {
        /// The receiving node.
        to: NodeId,
        /// This node's view.
        counts: Counts,
    },
}

/// The durable state of a counter node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CounterSnapshot {
    /// The node's view of all counts.
    pub counts: Counts,
}

/// One node of the replicated counter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Counter {
    config: CounterConfig,
    counts: Counts,
    next_gossip: Instant,
}

impl Counter {
    /// Creates a node with no increments, gossiping on its first tick.
    #[must_use]
    pub fn new(config: CounterConfig) -> Self {
        Self {
            config,
            counts: Counts::new(),
            next_gossip: Instant::ZERO,
        }
    }

    /// Returns this node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.config.id
    }

    /// Returns the counter's value as this node sees it.
    #[must_use]
    pub fn value(&self) -> u64 {
        self.counts
            .values()
            .fold(0, |sum, n| sum.saturating_add(*n))
    }

    /// Returns this node's view of every node's count.
    #[must_use]
    pub fn counts(&self) -> &Counts {
        &self.counts
    }

    /// Captures the state that must survive a restart.
    #[must_use]
    pub fn snapshot(&self) -> CounterSnapshot {
        CounterSnapshot {
            counts: self.counts.clone(),
        }
    }

    /// Recreates a node from a snapshot, as after a restart.
    #[must_use]
    pub fn restore(config: CounterConfig, snapshot: CounterSnapshot) -> Self {
        Self {
            config,
            counts: snapshot.counts,
            next_gossip: Instant::ZERO,
        }
    }

    fn merge(&mut self, counts: &Counts) {
        for (node, &count) in counts {
            let mine = self.counts.entry(*node).or_insert(0);
            *mine = (*mine).max(count);
        }
    }
}

impl StateMachine for Counter {
    type Input = CounterInput;
    type Output = CounterOutput;

    fn step(&mut self, now: Instant, input: CounterInput, out: &mut Vec<CounterOutput>) {
        match input {
            CounterInput::Tick => {
                if now < self.next_gossip {
                    return;
                }
                self.next_gossip = now.saturating_add(self.config.gossip_interval);
                out.extend(self.config.peers.iter().map(|&to| CounterOutput::Gossip {
                    to,
                    counts: self.counts.clone(),
                }));
            }
            CounterInput::Increment { by } => {
                let mine = self.counts.entry(self.config.id).or_insert(0);
                *mine = mine.saturating_add(by);
            }
            CounterInput::Gossip { from: _, counts } => self.merge(&counts),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn node(id: u64, peers: &[u64]) -> Counter {
        Counter::new(CounterConfig {
            id: NodeId::new(id),
            peers: peers.iter().copied().map(NodeId::new).collect(),
            gossip_interval: Duration::from_millis(100),
        })
    }

    fn at_ms(ms: u64) -> Instant {
        Instant::from_nanos(ms * 1_000_000)
    }

    #[test]
    fn gossips_to_every_peer_once_per_interval() {
        let mut n = node(1, &[2, 3]);
        let mut out = Vec::new();
        n.step(at_ms(0), CounterInput::Increment { by: 5 }, &mut out);
        assert!(out.is_empty(), "increments do not send anything");

        n.step(at_ms(0), CounterInput::Tick, &mut out);
        let expected = Counts::from([(NodeId::new(1), 5)]);
        assert_eq!(
            out,
            [
                CounterOutput::Gossip {
                    to: NodeId::new(2),
                    counts: expected.clone()
                },
                CounterOutput::Gossip {
                    to: NodeId::new(3),
                    counts: expected
                },
            ]
        );

        out.clear();
        n.step(at_ms(99), CounterInput::Tick, &mut out);
        assert!(out.is_empty(), "no gossip before the interval elapses");
        n.step(at_ms(100), CounterInput::Tick, &mut out);
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn two_nodes_converge_through_gossip() {
        let mut a = node(1, &[2]);
        let mut b = node(2, &[1]);
        let mut out = Vec::new();
        a.step(at_ms(0), CounterInput::Increment { by: 3 }, &mut out);
        b.step(at_ms(0), CounterInput::Increment { by: 4 }, &mut out);

        a.step(at_ms(0), CounterInput::Tick, &mut out);
        b.step(at_ms(0), CounterInput::Tick, &mut out);
        for msg in std::mem::take(&mut out) {
            let CounterOutput::Gossip { to, counts } = msg;
            let target = if to == a.id() { &mut a } else { &mut b };
            target.step(
                at_ms(1),
                CounterInput::Gossip { from: to, counts },
                &mut Vec::new(),
            );
        }
        assert_eq!(a.value(), 7);
        assert_eq!(b.value(), 7);
    }

    #[test]
    fn restore_keeps_counts() {
        let mut a = node(1, &[2]);
        a.step(at_ms(0), CounterInput::Increment { by: 9 }, &mut Vec::new());
        let restored = Counter::restore(a.config.clone(), a.snapshot());
        assert_eq!(restored.value(), 9);
        assert_eq!(restored.counts(), a.counts());
    }

    #[test]
    fn counts_hold_each_nodes_total() {
        let mut a = node(1, &[2]);
        a.step(at_ms(0), CounterInput::Increment { by: 4 }, &mut Vec::new());
        a.step(at_ms(1), CounterInput::Increment { by: 2 }, &mut Vec::new());
        assert_eq!(a.counts().get(&NodeId::new(1)), Some(&6));
    }

    fn input() -> impl Strategy<Value = (u64, CounterInput)> {
        let counts =
            prop::collection::btree_map((1..5u64).prop_map(NodeId::new), 0..1_000u64, 0..4);
        let input = prop_oneof![
            Just(CounterInput::Tick),
            (0..100u64).prop_map(|by| CounterInput::Increment { by }),
            ((1..5u64).prop_map(NodeId::new), counts)
                .prop_map(|(from, counts)| CounterInput::Gossip { from, counts }),
        ];
        (0..50u64, input)
    }

    fn run(inputs: &[(u64, CounterInput)]) -> (Counter, Vec<CounterOutput>) {
        let mut n = node(1, &[2, 3]);
        let mut out = Vec::new();
        let mut now = Instant::ZERO;
        for (gap_ms, input) in inputs {
            now = now.saturating_add(Duration::from_millis(*gap_ms));
            n.step(now, input.clone(), &mut out);
        }
        (n, out)
    }

    proptest! {
        #[test]
        fn replaying_inputs_gives_the_same_state_and_outputs(
            inputs in prop::collection::vec(input(), 0..64)
        ) {
            prop_assert_eq!(run(&inputs), run(&inputs));
        }

        #[test]
        fn value_never_decreases(inputs in prop::collection::vec(input(), 0..64)) {
            let mut n = node(1, &[2, 3]);
            let mut now = Instant::ZERO;
            let mut last = 0;
            for (gap_ms, input) in inputs {
                now = now.saturating_add(Duration::from_millis(gap_ms));
                n.step(now, input, &mut Vec::new());
                prop_assert!(n.value() >= last);
                last = n.value();
            }
        }

        #[test]
        fn gossip_order_and_duplicates_do_not_matter(
            views in prop::collection::vec(
                prop::collection::btree_map((1..5u64).prop_map(NodeId::new), 0..1_000u64, 0..4),
                1..8,
            ),
            seed in any::<u64>(),
        ) {
            let deliver = |order: &[usize]| {
                let mut n = node(1, &[]);
                for &i in order {
                    let input = CounterInput::Gossip { from: NodeId::new(2), counts: views[i].clone() };
                    n.step(Instant::ZERO, input, &mut Vec::new());
                }
                n.snapshot()
            };
            let in_order: Vec<usize> = (0..views.len()).collect();
            let mut shuffled: Vec<usize> = in_order.iter().chain(&in_order).copied().collect();
            let mut s = seed;
            for i in (1..shuffled.len()).rev() {
                s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let j = usize::try_from(s >> 33).unwrap() % (i + 1);
                shuffled.swap(i, j);
            }
            prop_assert_eq!(deliver(&in_order), deliver(&shuffled));
        }
    }
}
