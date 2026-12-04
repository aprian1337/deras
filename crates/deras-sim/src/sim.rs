// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use core::cmp::Reverse;
use core::fmt::Debug;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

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

/// How the simulated network treats messages.
///
/// Probabilities are in parts per million.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetFaults {
    /// Shortest delivery delay.
    pub min_delay: Duration,
    /// Longest delivery delay. Messages can overtake each other within this range.
    pub max_delay: Duration,
    /// Chance that a message is lost.
    pub drop_ppm: u32,
    /// Chance that a message is delivered twice, with independent delays.
    pub duplicate_ppm: u32,
}

impl NetFaults {
    /// A reliable network with 1 to 10 ms delays.
    pub const CALM: Self = Self {
        min_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(10),
        drop_ppm: 0,
        duplicate_ppm: 0,
    };
}

impl Default for NetFaults {
    fn default() -> Self {
        Self::CALM
    }
}

const MILLION: u64 = 1_000_000;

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
    faults: NetFaults,
    blocked: BTreeSet<(NodeId, NodeId)>,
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
            faults: NetFaults::CALM,
            blocked: BTreeSet::new(),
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

    /// Changes how the network treats messages sent from now on.
    pub fn set_faults(&mut self, faults: NetFaults) {
        self.trace.write_debug(&faults);
        self.faults = faults;
    }

    /// Cuts every link between a node in `side` and a node outside it, in
    /// both directions. Messages already in flight are still delivered.
    pub fn partition(&mut self, side: &[NodeId]) {
        self.trace.write_debug(&("partition", side));
        let inside: BTreeSet<NodeId> = side.iter().copied().collect();
        for &a in self.nodes.keys() {
            for &b in self.nodes.keys() {
                if inside.contains(&a) != inside.contains(&b) {
                    self.blocked.insert((a, b));
                }
            }
        }
    }

    /// Restores every link.
    pub fn heal(&mut self) {
        self.trace.write_debug(&"heal");
        self.blocked.clear();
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
                self.send(id, to, input);
            }
        }
        self.out = out;
    }

    fn send(&mut self, from: NodeId, to: NodeId, input: S::Input) {
        if self.blocked.contains(&(from, to)) {
            return;
        }
        let faults = self.faults;
        if self.rng.chance(u64::from(faults.drop_ppm), MILLION) {
            return;
        }
        if self.rng.chance(u64::from(faults.duplicate_ppm), MILLION) {
            let delay = self.random_duration(faults.min_delay, faults.max_delay);
            let copy = Event::Deliver {
                to,
                input: input.clone(),
            };
            self.schedule(self.now.saturating_add(delay), copy);
        }
        let delay = self.random_duration(faults.min_delay, faults.max_delay);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A node that sends when told to and records what it receives.
    #[derive(Debug, Default)]
    struct Probe {
        received: Vec<(Instant, u64)>,
    }

    #[derive(Clone, Debug)]
    enum ProbeInput {
        Tick,
        Send { to: NodeId, tag: u64 },
        Receive { tag: u64 },
    }

    #[derive(Debug)]
    struct Message {
        to: NodeId,
        tag: u64,
    }

    impl StateMachine for Probe {
        type Input = ProbeInput;
        type Output = Message;

        fn step(&mut self, now: Instant, input: ProbeInput, out: &mut Vec<Message>) {
            match input {
                ProbeInput::Tick => {}
                ProbeInput::Send { to, tag } => out.push(Message { to, tag }),
                ProbeInput::Receive { tag } => self.received.push((now, tag)),
            }
        }
    }

    impl SimNode for Probe {
        fn tick() -> ProbeInput {
            ProbeInput::Tick
        }

        fn route(_from: NodeId, output: Message) -> Option<(NodeId, ProbeInput)> {
            Some((output.to, ProbeInput::Receive { tag: output.tag }))
        }
    }

    const A: NodeId = NodeId::new(1);
    const B: NodeId = NodeId::new(2);
    const C: NodeId = NodeId::new(3);
    const END: Instant = Instant::from_nanos(1_000_000_000);

    fn cluster() -> Sim<Probe> {
        let mut sim = Sim::new(9, Duration::from_secs(60));
        for id in [A, B, C] {
            sim.add_node(id, Probe::default());
        }
        sim
    }

    fn send(sim: &mut Sim<Probe>, from: NodeId, to: NodeId, tag: u64) {
        let at = sim.now();
        sim.input_at(at, from, ProbeInput::Send { to, tag });
    }

    fn tags(sim: &Sim<Probe>, id: NodeId) -> Vec<u64> {
        sim.node(id).map_or_else(Vec::new, |n| {
            n.received.iter().map(|&(_, tag)| tag).collect()
        })
    }

    #[test]
    fn a_calm_network_delivers_each_message_once() {
        let mut sim = cluster();
        send(&mut sim, A, B, 1);
        sim.run_until(END);
        assert_eq!(tags(&sim, B), [1]);
    }

    #[test]
    fn faults_drop_messages() {
        let mut sim = cluster();
        sim.set_faults(NetFaults {
            drop_ppm: 1_000_000,
            ..NetFaults::CALM
        });
        send(&mut sim, A, B, 1);
        sim.run_until(END);
        assert_eq!(tags(&sim, B), [] as [u64; 0]);
    }

    #[test]
    fn faults_duplicate_messages() {
        let mut sim = cluster();
        sim.set_faults(NetFaults {
            duplicate_ppm: 1_000_000,
            ..NetFaults::CALM
        });
        send(&mut sim, A, B, 1);
        sim.run_until(END);
        assert_eq!(tags(&sim, B), [1, 1]);
    }

    #[test]
    fn a_partition_cuts_links_across_it_until_healed() {
        let mut sim = cluster();
        sim.partition(&[A]);
        send(&mut sim, A, B, 1);
        send(&mut sim, B, A, 2);
        send(&mut sim, B, C, 3);
        sim.run_until(END);
        assert_eq!(tags(&sim, A), [] as [u64; 0]);
        assert_eq!(tags(&sim, B), [] as [u64; 0]);
        assert_eq!(tags(&sim, C), [3]);

        sim.heal();
        send(&mut sim, A, B, 4);
        sim.run_until(Instant::from_nanos(2_000_000_000));
        assert_eq!(tags(&sim, B), [4]);
    }

    #[test]
    fn events_at_the_same_instant_run_in_scheduling_order() {
        let mut sim = cluster();
        let at = Instant::from_nanos(5_000_000);
        for tag in 0..32 {
            sim.input_at(at, A, ProbeInput::Receive { tag });
        }
        sim.run_until(END);
        assert_eq!(tags(&sim, A), (0..32).collect::<Vec<_>>());
    }

    #[test]
    fn the_clock_follows_events_and_ends_at_the_deadline() {
        let mut sim = cluster();
        let at = Instant::from_nanos(5_000_000);
        sim.input_at(at, A, ProbeInput::Receive { tag: 1 });
        let mut seen = Vec::new();
        let checked: Result<(), ()> = sim.run_until_checked(END, |s| {
            seen.push(s.now());
            Ok(())
        });
        assert_eq!(checked, Ok(()));
        assert!(seen.contains(&at), "{seen:?}");
        assert_eq!(sim.node(A).map(|n| n.received.clone()), Some(vec![(at, 1)]));
        assert_eq!(sim.now(), END);
    }

    #[test]
    fn scheduled_events_compare_by_time_then_sequence() {
        let event = |at, seq| Scheduled {
            at: Instant::from_nanos(at),
            seq,
            event: Event::<()>::Tick { node: A },
        };
        assert_eq!(event(1, 2), event(1, 2));
        assert_ne!(event(1, 2), event(1, 3));
        assert_ne!(event(1, 2), event(2, 2));
        assert!(event(1, 9) < event(2, 0));
        assert!(event(1, 1) < event(1, 2));
    }
}
