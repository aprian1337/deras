// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use core::cmp::Reverse;
use core::fmt::Debug;
use core::time::Duration;
use std::collections::{BTreeMap, BinaryHeap};

use deras_io::{Instant, Rng, SeededRng, StateMachine};
use deras_proto::NodeId;

use crate::TraceHash;

/// A state machine that can run as a node in a [`Sim`].
pub trait SimNode: StateMachine<Input: Clone + Debug, Output: Debug> {
    /// The input delivered on every timer tick.
    fn tick() -> Self::Input;

    /// Turns an output into a message for another node, if it is one.
    ///
    /// Returns the destination and the input it receives there.
    fn route(from: NodeId, output: Self::Output) -> Option<(NodeId, Self::Input)>;
}

#[derive(Debug)]
enum Event<I> {
    Tick { node: NodeId },
    Deliver { to: NodeId, input: I },
}

#[derive(Debug)]
struct Scheduled<I> {
    at: Instant,
    seq: u64,
    event: Event<I>,
}

impl<I> PartialEq for Scheduled<I> {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}
impl<I> Eq for Scheduled<I> {}
impl<I> PartialOrd for Scheduled<I> {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<I> Ord for Scheduled<I> {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        (self.at, self.seq).cmp(&(other.at, other.seq))
    }
}

/// A deterministic simulation of a cluster of `S` nodes.
///
/// Events run in time order; events at the same instant run in the order they
/// were scheduled. Message delays are drawn from the seeded generator.
///
/// ```
/// use core::time::Duration;
/// use deras_core::toy::{Counter, CounterConfig, CounterInput};
/// use deras_io::Instant;
/// use deras_proto::NodeId;
/// use deras_sim::Sim;
///
/// let ids = [NodeId::new(1), NodeId::new(2)];
/// let mut sim = Sim::new(7, Duration::from_millis(10));
/// for id in ids {
///     let peers = ids.iter().copied().filter(|p| *p != id).collect();
///     sim.add_node(id, Counter::new(CounterConfig {
///         id,
///         peers,
///         gossip_interval: Duration::from_millis(50),
///     }));
/// }
/// sim.input_at(Instant::ZERO, ids[0], CounterInput::Increment { by: 3 });
/// sim.run_until(Instant::from_nanos(1_000_000_000));
/// assert_eq!(sim.node(ids[1]).map(Counter::value), Some(3));
/// ```
#[derive(Debug)]
pub struct Sim<S: SimNode> {
    rng: SeededRng,
    now: Instant,
    seq: u64,
    queue: BinaryHeap<Reverse<Scheduled<S::Input>>>,
    nodes: BTreeMap<NodeId, S>,
    tick_interval: Duration,
    min_delay: Duration,
    max_delay: Duration,
    trace: TraceHash,
    steps: u64,
    out: Vec<S::Output>,
}

impl<S: SimNode> Sim<S> {
    /// Creates an empty simulation whose every choice derives from `seed`.
    ///
    /// Each node receives [`SimNode::tick`] every `tick_interval`.
    #[must_use]
    pub fn new(seed: u64, tick_interval: Duration) -> Self {
        Self {
            rng: SeededRng::new(seed),
            now: Instant::ZERO,
            seq: 0,
            queue: BinaryHeap::new(),
            nodes: BTreeMap::new(),
            tick_interval,
            min_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(10),
            trace: TraceHash::new(),
            steps: 0,
            out: Vec::new(),
        }
    }

    /// Adds a node; its first tick fires after a random part of one interval.
    ///
    /// # Panics
    ///
    /// If a node with this id already exists.
    pub fn add_node(&mut self, id: NodeId, node: S) {
        let previous = self.nodes.insert(id, node);
        assert!(previous.is_none(), "node {id} added twice");
        let offset = self.random_duration(Duration::ZERO, self.tick_interval);
        self.schedule(self.now.saturating_add(offset), Event::Tick { node: id });
    }

    /// Delivers `input` to node `to` at time `at`, as an external client would.
    pub fn input_at(&mut self, at: Instant, to: NodeId, input: S::Input) {
        self.schedule(at.max(self.now), Event::Deliver { to, input });
    }

    /// Returns the node with this id.
    #[must_use]
    pub fn node(&self, id: NodeId) -> Option<&S> {
        self.nodes.get(&id)
    }

    /// Iterates over all nodes in id order.
    pub fn nodes(&self) -> impl Iterator<Item = (NodeId, &S)> {
        self.nodes.iter().map(|(id, node)| (*id, node))
    }

    /// Returns the current virtual time.
    #[must_use]
    pub fn now(&self) -> Instant {
        self.now
    }

    /// Returns the number of events processed so far.
    #[must_use]
    pub fn steps(&self) -> u64 {
        self.steps
    }

    /// Returns the hash of every event processed so far.
    #[must_use]
    pub fn trace_hash(&self) -> TraceHash {
        self.trace
    }

    /// Returns the seeded generator, for scenarios that make random choices.
    pub fn rng(&mut self) -> &mut SeededRng {
        &mut self.rng
    }

    /// Runs every event up to and including `until`, then sets the clock to `until`.
    pub fn run_until(&mut self, until: Instant) {
        while self.step_before(until) {}
        self.now = self.now.max(until);
    }

    /// Like [`Sim::run_until`], but calls `check` after every event and stops at
    /// the first error it returns.
    ///
    /// # Errors
    ///
    /// The first error returned by `check`.
    pub fn run_until_checked<E>(
        &mut self,
        until: Instant,
        mut check: impl FnMut(&Self) -> Result<(), E>,
    ) -> Result<(), E> {
        while self.step_before(until) {
            check(self)?;
        }
        self.now = self.now.max(until);
        Ok(())
    }

    /// Processes the next event if it is due at or before `until`.
    fn step_before(&mut self, until: Instant) -> bool {
        let due = self
            .queue
            .peek()
            .is_some_and(|Reverse(next)| next.at <= until);
        if !due {
            return false;
        }
        let Some(Reverse(Scheduled { at, event, .. })) = self.queue.pop() else {
            return false;
        };
        assert!(at >= self.now, "time went backwards: {at} < {}", self.now);
        self.now = at;
        self.steps += 1;
        self.trace.write(&at.as_nanos().to_le_bytes());
        self.trace.write_debug(&event);
        match event {
            Event::Tick { node } => {
                let next = at.saturating_add(self.tick_interval);
                self.schedule(next, Event::Tick { node });
                self.step_node(node, S::tick());
            }
            Event::Deliver { to, input } => self.step_node(to, input),
        }
        true
    }

    fn step_node(&mut self, id: NodeId, input: S::Input) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        let mut out = std::mem::take(&mut self.out);
        node.step(self.now, input, &mut out);
        for output in out.drain(..) {
            self.trace.write_debug(&output);
            if let Some((to, input)) = S::route(id, output) {
                self.send(to, input);
            }
        }
        self.out = out;
    }

    fn send(&mut self, to: NodeId, input: S::Input) {
        let delay = self.random_duration(self.min_delay, self.max_delay);
        self.schedule(self.now.saturating_add(delay), Event::Deliver { to, input });
    }

    fn schedule(&mut self, at: Instant, event: Event<S::Input>) {
        let seq = self.seq;
        self.seq += 1;
        self.queue.push(Reverse(Scheduled { at, seq, event }));
    }

    fn random_duration(&mut self, min: Duration, max: Duration) -> Duration {
        let min_ns = u64::try_from(min.as_nanos()).unwrap_or(u64::MAX);
        let max_ns = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
        let span = max_ns.saturating_sub(min_ns);
        Duration::from_nanos(min_ns + self.rng.below(span.saturating_add(1)))
    }
}
