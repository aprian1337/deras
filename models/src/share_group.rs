// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The share-group protocol of ADR 0018, on the records of the engine.
//!
//! A few messages of one partition go to a few consumers. Consumers settle
//! what they got in any way and as late as they like; settlements are lost,
//! late and repeated; locks run out at any time; the journal becomes durable
//! at any time, and the node crashes and forgets what was not. The messages
//! can form a lane, as in the ordered modes, where one goes out only after
//! those before it.
//!
//! What must hold is checked as it happens, and named in [`State::broken`].

use std::collections::BTreeSet;

use deras_core::share::record::{Outcome, Record, Settle, State as At};
use stateright::{Model, Property};

/// A flaw planted in the model, to prove that the checks see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flaw {
    /// Deliveries leave before the journal has the acquire.
    DeliverFirst,
    /// Settlements are answered before the journal has them.
    AnswerFirst,
    /// A settlement counts whatever attempt it names.
    AnyAttempt,
    /// A dying message is dropped before its copy is durable.
    DropFirst,
    /// A message of a lane goes out while an earlier one waits.
    SkipAhead,
    /// The later messages of a lane stay out when an earlier one goes back.
    LeaveOut,
    /// Those whose lock ran out before can still be settled.
    LeaveOpen,
}

/// The size of the model.
#[derive(Clone, Copy, Debug)]
pub struct ShareGroup {
    /// Messages.
    pub messages: usize,
    /// Consumers.
    pub consumers: u8,
    /// The delivery limit.
    pub max_deliveries: u32,
    /// Attempts explored per message; releases could go on forever.
    pub max_attempts: u32,
    /// Crashes explored.
    pub crashes: u8,
    /// Whether the messages form a lane.
    pub ordered: bool,
    /// A flaw to plant.
    pub flaw: Option<Flaw>,
}

/// Something that leaves the node once the journal is durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Effect {
    /// The message reaches a consumer.
    Deliver {
        /// Which message.
        message: usize,
        /// Which attempt.
        attempt: u32,
        /// To whom.
        consumer: u8,
    },
    /// The consumer hears that its ack counted.
    Confirm {
        /// Which message.
        message: usize,
    },
}

/// One message, as the node has it and as the world saw it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Message {
    /// What the node knows.
    pub live: Record,
    /// What the journal holds.
    pub durable: Record,
    /// Who it is out with.
    pub owner: Option<u8>,
    /// Its copy is in the dead-letter stream.
    pub copied: bool,
    /// Deliveries that reached a consumer.
    pub delivered: u32,
    /// A consumer said that its work is done.
    pub worked: bool,
    /// The consumer heard that its ack counted.
    pub confirmed: bool,
}

/// A state of the model.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// The messages.
    pub messages: Vec<Message>,
    /// What waits for the journal.
    pub waiting: BTreeSet<Effect>,
    /// Deliveries consumers got: message, attempt, consumer.
    pub held: BTreeSet<(usize, u32, u8)>,
    /// Crashes so far.
    pub crashes: u8,
    /// The first rule that was broken.
    pub broken: Option<&'static str>,
}

/// What can happen next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    /// The group hands a message to a consumer.
    Acquire(usize, u8),
    /// The journal becomes durable.
    Commit,
    /// The node loses what is not durable.
    Crash,
    /// A lock runs out.
    LockEnds(usize),
    /// A backoff ends.
    BackoffEnds(usize),
    /// A settlement arrives: of this message and attempt.
    Settle(usize, u32, Settle),
    /// The copy of a dying message becomes durable.
    Copy(usize),
    /// The node hears of it and drops the message.
    Drop(usize),
}

impl ShareGroup {
    /// Whether the lane lets `message` go to `consumer`.
    fn may_go(&self, state: &State, message: usize, consumer: u8) -> bool {
        !self.ordered
            || self.flaw == Some(Flaw::SkipAhead)
            || state.messages[..message].iter().all(|earlier| {
                matches!(earlier.live.state, At::Done | At::Dying)
                    || (earlier.live.state == At::Acquired && earlier.owner == Some(consumer))
            })
    }

    /// Takes back what a lane has out after `message`.
    fn take_back(&self, state: &mut State, message: usize) {
        if !self.ordered || self.flaw == Some(Flaw::LeaveOut) {
            return;
        }
        for later in &mut state.messages[message + 1..] {
            if self.flaw == Some(Flaw::LeaveOpen) && later.live.state != At::Acquired {
                continue;
            }
            later.live.take_back();
            later.owner = None;
        }
    }

    fn settle(&self, state: &mut State, message: usize, attempt: u32, how: Settle) {
        let live = &mut state.messages[message].live;
        let settles = live.is_open(attempt)
            || (self.flaw == Some(Flaw::AnyAttempt) && live.is_open(live.attempt));
        if how == Settle::Ack {
            state.messages[message].worked = true;
        }
        if !settles {
            return;
        }
        if how == Settle::Ack
            && state
                .held
                .iter()
                .any(|&(m, a, _)| m == message && a > attempt)
        {
            state.broken = Some("an ack counted although somebody got the message since");
        }
        if how == Settle::Ack && self.ordered {
            let owner = state
                .held
                .iter()
                .find(|&&(m, a, _)| (m, a) == (message, attempt))
                .map(|&(_, _, consumer)| consumer);
            let early = state.messages[..message].iter().any(|earlier| {
                !matches!(earlier.live.state, At::Done | At::Dying)
                    && (earlier.live.state != At::Acquired || earlier.owner != owner)
            });
            if early {
                state.broken = Some("a message was acked while an earlier one of its lane waits");
            }
        }
        let outcome = state.messages[message]
            .live
            .settle(how, self.max_deliveries);
        state.messages[message].owner = None;
        match outcome {
            Outcome::Done => {
                state.waiting.insert(Effect::Confirm { message });
            }
            Outcome::Again | Outcome::Backoff => self.take_back(state, message),
            Outcome::Dying => {}
        }
    }

    /// Lets `effect` leave the node.
    fn release(&self, state: &mut State, effect: Effect) {
        match effect {
            Effect::Deliver {
                message,
                attempt,
                consumer,
            } => {
                let got = &mut state.messages[message];
                got.delivered += 1;
                if got.confirmed {
                    state.broken = Some("a message was delivered after its ack was confirmed");
                }
                if got.delivered > self.max_deliveries + got.live.returned {
                    state.broken = Some("a message was delivered more often than the limit");
                }
                state.held.insert((message, attempt, consumer));
            }
            Effect::Confirm { message } => state.messages[message].confirmed = true,
        }
    }

    fn commit(&self, state: &mut State) {
        for message in &mut state.messages {
            let ends = message.live.state == At::Done && message.durable.state != At::Done;
            if ends && !message.worked && !message.copied {
                state.broken = Some("a message is gone, neither acked nor in the other stream");
            }
            message.durable = message.live;
        }
        for effect in core::mem::take(&mut state.waiting) {
            self.release(state, effect);
        }
    }

    fn crash(&self, state: &mut State) {
        state.crashes += 1;
        state.waiting.clear();
        let mut behind = false;
        for message in &mut state.messages {
            message.live = message.durable;
            message.owner = None;
            // Only the front of a lane can still be settled.
            if self.ordered && behind {
                message.live.take_back();
            } else if message.live.state == At::Acquired {
                message.live.lose_lock(self.max_deliveries);
            }
            behind |= !matches!(message.live.state, At::Done | At::Dying);
        }
    }
}

impl Model for ShareGroup {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let message = Message {
            live: Record::NEW,
            durable: Record::NEW,
            ..Message::default()
        };
        vec![State {
            messages: vec![message; self.messages],
            waiting: BTreeSet::new(),
            held: BTreeSet::new(),
            crashes: 0,
            broken: None,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for (at, message) in state.messages.iter().enumerate() {
            match message.live.state {
                At::Available { .. } if message.live.attempt < self.max_attempts => {
                    actions.extend(
                        (0..self.consumers)
                            .filter(|&consumer| self.may_go(state, at, consumer))
                            .map(|consumer| Action::Acquire(at, consumer)),
                    );
                }
                At::Waiting => actions.push(Action::BackoffEnds(at)),
                At::Acquired => actions.push(Action::LockEnds(at)),
                At::Dying if self.flaw == Some(Flaw::DropFirst) || message.copied => {
                    actions.push(Action::Drop(at));
                }
                _ => {}
            }
            if message.durable.state == At::Dying && !message.copied {
                actions.push(Action::Copy(at));
            }
        }
        if state.messages.iter().any(|m| m.live != m.durable) || !state.waiting.is_empty() {
            actions.push(Action::Commit);
        }
        if state.crashes < self.crashes {
            actions.push(Action::Crash);
        }
        // A consumer settles what it got, in any way and any number of times.
        for &(message, attempt, _) in &state.held {
            for how in [Settle::Ack, Settle::Nack, Settle::Release, Settle::Reject] {
                actions.push(Action::Settle(message, attempt, how));
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Acquire(message, consumer) => {
                let attempt = state.messages[message].live.acquire();
                state.messages[message].owner = Some(consumer);
                let elsewhere = state.held.iter().any(|&(earlier, attempt, holder)| {
                    earlier < message
                        && holder != consumer
                        && state.messages[earlier].live.is_open(attempt)
                });
                if self.ordered && elsewhere {
                    state.broken = Some("two consumers work on one lane");
                }
                let effect = Effect::Deliver {
                    message,
                    attempt,
                    consumer,
                };
                if self.flaw == Some(Flaw::DeliverFirst) {
                    self.release(&mut state, effect);
                } else {
                    state.waiting.insert(effect);
                }
            }
            Action::Commit => self.commit(&mut state),
            Action::Crash => self.crash(&mut state),
            Action::LockEnds(message) => {
                let live = &mut state.messages[message].live;
                let outcome = live.lose_lock(self.max_deliveries);
                state.messages[message].owner = None;
                if outcome == Outcome::Again {
                    self.take_back(&mut state, message);
                }
            }
            Action::BackoffEnds(message) => {
                state.messages[message].live.state = At::Available { open: false };
            }
            Action::Settle(message, attempt, how) => {
                self.settle(&mut state, message, attempt, how);
                if self.flaw == Some(Flaw::AnswerFirst) {
                    let confirm = Effect::Confirm { message };
                    if state.waiting.remove(&confirm) {
                        self.release(&mut state, confirm);
                    }
                }
            }
            Action::Copy(message) => state.messages[message].copied = true,
            Action::Drop(message) => state.messages[message].live.state = At::Done,
        }
        (state != *last).then_some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("every rule holds", |_, state: &State| {
                state.broken.is_none()
            }),
            Property::sometimes("every message can be done", |_, state: &State| {
                state.messages.iter().all(|m| m.durable.state == At::Done)
            }),
            Property::sometimes("a message can be dead-lettered", |_, state: &State| {
                state
                    .messages
                    .iter()
                    .any(|m| m.copied && m.durable.state == At::Done)
            }),
            Property::sometimes("a late ack can count", |_, state: &State| {
                state
                    .messages
                    .iter()
                    .any(|m| m.confirmed && m.owner.is_none() && state.crashes > 0)
            }),
        ]
    }
}
