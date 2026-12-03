// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Hosts the toy counter from `deras-core` on a shard (#17). The state machine
//! is the same code the simulator runs; only the driver around it differs:
//! a real clock, and gossip carried between shards over channels.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use deras_core::toy::{Counter, CounterConfig, CounterInput, CounterOutput, Counts};
use deras_io::{Clock, StateMachine, SystemClock};
use deras_proto::NodeId;

/// How often a shard feeds received gossip and a tick to its counter.
pub(crate) const TICK: Duration = Duration::from_millis(10);

/// How often a counter sends its view to the other shards.
const GOSSIP_INTERVAL: Duration = Duration::from_millis(50);

type Gossip = (NodeId, Counts);

/// One shard's end of the gossip channels.
#[derive(Debug)]
pub(crate) struct Mailbox {
    inbox: Receiver<Gossip>,
    peers: BTreeMap<NodeId, Sender<Gossip>>,
}

/// Creates a mailbox per shard, each able to reach every other shard.
pub(crate) fn mailboxes(shards: usize) -> Vec<Mailbox> {
    let (senders, inboxes): (Vec<_>, Vec<_>) = (0..shards).map(|_| channel()).unzip();
    inboxes
        .into_iter()
        .enumerate()
        .map(|(me, inbox)| Mailbox {
            inbox,
            peers: senders
                .iter()
                .enumerate()
                .filter(|&(other, _)| other != me)
                .map(|(other, tx)| (node(other), tx.clone()))
                .collect(),
        })
        .collect()
}

fn node(shard: usize) -> NodeId {
    NodeId::new(u64::try_from(shard).unwrap_or(u64::MAX))
}

/// A counter and the driver state around it, owned by one shard thread.
#[derive(Debug)]
pub(crate) struct Host {
    counter: RefCell<Counter>,
    mailbox: Mailbox,
    clock: SystemClock,
}

impl Host {
    pub(crate) fn new(shard: usize, mailbox: Mailbox) -> Self {
        let config = CounterConfig {
            id: node(shard),
            peers: mailbox.peers.keys().copied().collect(),
            gossip_interval: GOSSIP_INTERVAL,
        };
        Self {
            counter: RefCell::new(Counter::new(config)),
            mailbox,
            clock: SystemClock::new(),
        }
    }

    /// Adds `by` at this shard and returns the shard's view of the total.
    pub(crate) fn increment(&self, by: u64) -> u64 {
        self.step(CounterInput::Increment { by });
        self.value()
    }

    /// This shard's view of the total.
    pub(crate) fn value(&self) -> u64 {
        self.counter.borrow().value()
    }

    /// Delivers gossip that has arrived from other shards, then ticks.
    pub(crate) fn tick(&self) {
        while let Ok((from, counts)) = self.mailbox.inbox.try_recv() {
            self.step(CounterInput::Gossip { from, counts });
        }
        self.step(CounterInput::Tick);
    }

    fn step(&self, input: CounterInput) {
        let mut out = Vec::new();
        self.counter
            .borrow_mut()
            .step(self.clock.now(), input, &mut out);
        let from = self.counter.borrow().id();
        for CounterOutput::Gossip { to, counts } in out {
            if let Some(peer) = self.mailbox.peers.get(&to) {
                // A peer that has stopped drops its inbox; gossip to it is moot.
                let _ = peer.send((from, counts));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shards_converge_through_gossip() {
        let hosts: Vec<Host> = mailboxes(3)
            .into_iter()
            .enumerate()
            .map(|(i, m)| Host::new(i, m))
            .collect();
        assert_eq!(hosts[0].increment(2), 2);
        assert_eq!(hosts[2].increment(5), 5);
        for _ in 0..2 {
            for host in &hosts {
                host.tick();
            }
        }
        for host in &hosts {
            assert_eq!(host.value(), 7);
        }
    }
}
