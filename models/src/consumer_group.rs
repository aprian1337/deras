// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The consumer-group protocol of ADR 0019, on the coordinator and the
//! committed offsets of the engine.
//!
//! A few members share a few partitions. They join, take what they are
//! given, handle records, commit, and give up what goes to others. Their
//! connections end at any time, and what they said before that can arrive
//! late; members go silent for longer than their session; the node restarts
//! and knows the committed offsets, the owners' epochs and the epochs it
//! may have given out, and no member.
//!
//! What must hold is checked as it happens, and named in [`State::broken`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use deras_core::members::{Coordinator, MemberId, Owned, Place, Report, Settings};
use deras_io::Instant;
use stateright::{Model, Property};

/// A flaw planted in the model, to prove that the checks see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flaw {
    /// Epochs start again when the node does.
    ReuseEpochs,
    /// A partition takes a commit whatever epoch it names.
    AnyEpoch,
    /// Members commit what they have not handled.
    CommitFirst,
    /// The committed offsets are lost when the node restarts.
    LoseOffsets,
}

/// The size of the model.
#[derive(Clone, Copy, Debug)]
pub struct ConsumerGroup {
    /// Partitions.
    pub partitions: u32,
    /// Members.
    pub members: u8,
    /// Records in each partition.
    pub records: u64,
    /// Joins explored, of all members together.
    pub joins: u8,
    /// Times explored that somebody was silent for too long.
    pub silences: u8,
    /// Restarts of the node explored.
    pub crashes: u8,
    /// A flaw to plant.
    pub flaw: Option<Flaw>,
}

/// A partition as the member that reads it sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Reading {
    /// The epoch it was given with.
    pub epoch: u64,
    /// The offset after the last record handled.
    pub done: u64,
}

/// A member as it sees itself.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Member {
    /// Whether it thinks that it is in the group.
    pub joined: bool,
    /// The assignment on its way to it.
    pub coming: Option<(u64, Vec<Owned>)>,
    /// The newest assignment it saw.
    pub seen: u64,
    /// The epochs of the partitions in it.
    pub given: BTreeMap<u32, u64>,
    /// What it reads.
    pub reads: BTreeMap<u32, Reading>,
}

/// What a member said and the node has not heard.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Word {
    /// That it is there, the newest assignment it saw, and what it holds.
    Beat(u8, u64, Vec<Owned>),
    /// How far it is on a partition, with its epoch.
    Commit(Owned, u64),
}

/// A state of the model.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// What the node knows of the members.
    pub group: Coordinator,
    /// What the partitions know.
    pub places: Vec<Place>,
    /// The members.
    pub members: Vec<Member>,
    /// What is on its way to the node.
    pub words: BTreeSet<Word>,
    /// The time, which only passes when somebody is silent.
    pub now: Instant,
    /// Joins so far.
    pub joins: u8,
    /// Silences so far.
    pub silences: u8,
    /// Restarts so far.
    pub crashes: u8,
    /// Who was given each partition with which epoch.
    pub history: BTreeMap<Owned, u8>,
    /// Everything before this was handled, on each partition.
    pub handled: Vec<u64>,
    /// The highest offset that a member heard to be committed.
    pub confirmed: Vec<u64>,
    /// The highest epoch each partition took.
    pub attached: Vec<u64>,
    /// A commit was refused since another member had the partition.
    pub fenced: bool,
    /// The first rule that was broken.
    pub broken: Option<&'static str>,
}

/// What can happen next.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    /// A member joins, or joins again.
    Join(u8),
    /// A member's connection ends.
    Cut(u8),
    /// A member gets its newest assignment.
    Hear(u8),
    /// A member begins to read a partition that it was given.
    Attach(u8, u32),
    /// A member handles a record.
    Handle(u8, u32),
    /// A member says how far it is.
    Commit(u8, u32),
    /// A member is done with a partition that goes to another.
    GiveUp(u8, u32),
    /// A member says that it is there.
    Beat(u8),
    /// Something a member said reaches the node.
    Arrive(Word),
    /// Nobody says anything until a session or a handover runs out.
    Silence,
    /// The node restarts.
    Crash,
}

const SETTINGS: Settings = Settings {
    session_timeout: Duration::from_secs(30),
    rebalance_timeout: Duration::from_secs(60),
    max_members: None,
};

fn at(partition: u32) -> usize {
    partition as usize
}

fn id(member: u8) -> MemberId {
    MemberId(member.into())
}

impl State {
    fn member(&mut self, member: u8) -> &mut Member {
        &mut self.members[usize::from(member)]
    }

    fn holds(&self, member: u8) -> Vec<Owned> {
        let reads = self.members[usize::from(member)].reads.iter();
        reads
            .map(|(&partition, reading)| Owned {
                partition,
                epoch: reading.epoch,
            })
            .collect()
    }

    /// Sends out the assignments that changed.
    fn tell(&mut self) {
        for MemberId(member) in self.group.take_changed() {
            let Ok(member) = u8::try_from(member) else {
                continue;
            };
            let assignment = self.group.assignment(id(member));
            for owned in assignment.iter().flat_map(|(_, owned)| owned) {
                if *self.history.entry(*owned).or_insert(member) != member {
                    self.broken = Some("two members were given a partition with one epoch");
                }
            }
            if self.members[usize::from(member)].joined {
                self.member(member).coming = assignment;
            }
        }
    }

    fn committed(&mut self, flaw: Option<Flaw>, owned: Owned, offset: u64, records: u64) {
        let partition = at(owned.partition);
        let place = &mut self.places[partition];
        let committed = if flaw == Some(Flaw::AnyEpoch) {
            place.advance(offset);
            Ok(place.committed())
        } else {
            place.commit(owned.epoch, offset, records)
        };
        let Ok(committed) = committed else {
            self.fenced = true;
            return;
        };
        if owned.epoch < self.attached[partition] {
            self.broken = Some("a commit counted after another member attached");
        }
        if committed > self.handled[partition] {
            self.broken = Some("an offset is committed that nobody handled");
        }
        self.confirmed[partition] = self.confirmed[partition].max(committed);
    }
}

impl ConsumerGroup {
    fn crash(&self, state: &mut State) {
        state.crashes += 1;
        // More epochs are reserved than were given out.
        let next = if self.flaw == Some(Flaw::ReuseEpochs) {
            1
        } else {
            state.group.next_epoch() + 1
        };
        state.group = Coordinator::recovering(SETTINGS, self.partitions, next, state.now);
        if self.flaw == Some(Flaw::LoseOffsets) {
            state.places = vec![Place::new(0); at(self.partitions)];
        }
        state.words.clear();
        for member in &mut state.members {
            member.joined = false;
            member.coming = None;
        }
    }

    fn attach(state: &mut State, member: u8, partition: u32) {
        let Some(&epoch) = state.member(member).given.get(&partition) else {
            return;
        };
        let place = &mut state.places[at(partition)];
        if place.attach(epoch).is_err() {
            // It joins again without the partition.
            let member = state.member(member);
            member.given.remove(&partition);
            member.joined = false;
            member.coming = None;
            return;
        }
        let start = place.committed();
        if epoch < state.attached[at(partition)] {
            state.broken = Some("a member attached after one with a newer epoch");
        }
        if start < state.confirmed[at(partition)] {
            state.broken = Some("a member began before an offset that was committed");
        }
        state.attached[at(partition)] = epoch;
        let reading = Reading { epoch, done: start };
        state.member(member).reads.insert(partition, reading);
    }
}

impl Model for ConsumerGroup {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let partitions = at(self.partitions);
        vec![State {
            group: Coordinator::new(SETTINGS, self.partitions, 1),
            places: vec![Place::new(0); partitions],
            members: vec![Member::default(); self.members.into()],
            words: BTreeSet::new(),
            now: Instant::ZERO,
            joins: 0,
            silences: 0,
            crashes: 0,
            history: BTreeMap::new(),
            handled: vec![0; partitions],
            confirmed: vec![0; partitions],
            attached: vec![0; partitions],
            fenced: false,
            broken: None,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for (index, member) in (0..).zip(&state.members) {
            if member.joined {
                actions.extend([Action::Cut(index), Action::Beat(index)]);
                if member.coming.is_some() {
                    actions.push(Action::Hear(index));
                }
            } else if state.joins < self.joins {
                actions.push(Action::Join(index));
            }
            for (&partition, reading) in &member.reads {
                // It works on whether or not it has a connection to the
                // coordinator.
                if reading.done < self.records {
                    actions.push(Action::Handle(index, partition));
                }
                actions.push(Action::Commit(index, partition));
                if member.given.get(&partition) != Some(&reading.epoch) {
                    actions.push(Action::GiveUp(index, partition));
                }
            }
            let new = member.given.keys();
            let new = new.filter(|partition| !member.reads.contains_key(partition));
            actions.extend(new.map(|&partition| Action::Attach(index, partition)));
        }
        actions.extend(state.words.iter().cloned().map(Action::Arrive));
        if state.silences < self.silences && state.group.next_deadline().is_some() {
            actions.push(Action::Silence);
        }
        if state.crashes < self.crashes {
            actions.push(Action::Crash);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        let now = state.now;
        match action {
            Action::Join(member) => {
                state.joins += 1;
                state.member(member).joined = true;
                let holds = state.holds(member);
                // There is no limit to be over.
                state.group.join(id(member), None, &holds, now).ok()?;
            }
            Action::Cut(member) => {
                state.group.cut_off(id(member), now);
                let member = state.member(member);
                member.joined = false;
                member.coming = None;
            }
            Action::Hear(member) => {
                let member = state.member(member);
                let (seen, owned) = member.coming.take()?;
                member.seen = seen;
                let owned = owned.iter().map(|owned| (owned.partition, owned.epoch));
                member.given = owned.collect();
            }
            Action::Attach(member, partition) => Self::attach(&mut state, member, partition),
            Action::Handle(member, partition) => {
                let reading = state.member(member).reads.get_mut(&partition)?;
                if reading.done > last.handled[at(partition)] {
                    state.broken = Some("a record was passed over");
                } else {
                    reading.done += 1;
                    let done = reading.done;
                    let handled = &mut state.handled[at(partition)];
                    *handled = done.max(*handled);
                }
            }
            Action::Commit(member, partition) => {
                let reading = state.member(member).reads.get(&partition)?;
                let early = u64::from(self.flaw == Some(Flaw::CommitFirst));
                let owned = Owned {
                    partition,
                    epoch: reading.epoch,
                };
                let offset = (reading.done + early).min(self.records);
                state.words.insert(Word::Commit(owned, offset));
            }
            Action::GiveUp(member, partition) => {
                state.member(member).reads.remove(&partition);
            }
            Action::Beat(member) => {
                // The next one goes out when this one is answered.
                let waits = |word: &Word| matches!(word, Word::Beat(other, ..) if *other == member);
                if state.words.iter().any(waits) {
                    return None;
                }
                let (seen, holds) = (state.member(member).seen, state.holds(member));
                state.words.insert(Word::Beat(member, seen, holds));
            }
            Action::Arrive(word) => {
                state.words.remove(&word);
                match word {
                    Word::Beat(member, seen, holds) => {
                        let report = Report {
                            seen,
                            holds: &holds,
                        };
                        if state.group.heard(id(member), report, now).is_err() {
                            let member = state.member(member);
                            member.joined = false;
                            member.coming = None;
                        }
                    }
                    Word::Commit(owned, offset) => {
                        state.committed(self.flaw, owned, offset, self.records);
                    }
                }
            }
            Action::Silence => {
                state.silences += 1;
                state.now = state.group.next_deadline()?.max(now);
                state.group.tick(state.now);
            }
            Action::Crash => self.crash(&mut state),
        }
        state.tell();
        (state != *last).then_some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("every rule holds", |_, state: &State| {
                state.broken.is_none()
            }),
            Property::sometimes("all is committed", |model: &Self, state: &State| {
                state.places.iter().all(|p| p.committed() == model.records)
            }),
            Property::sometimes("everybody reads", |_, state: &State| {
                state
                    .members
                    .iter()
                    .all(|m| m.joined && !m.reads.is_empty())
            }),
            Property::sometimes("a commit can come too late", |_, state: &State| {
                state.fenced
            }),
            Property::sometimes("a restart moves nothing", |_, state: &State| {
                state.crashes > 0
                    && !state.group.is_recovering()
                    && state.members.iter().all(|member| {
                        !member.reads.is_empty()
                            && member.reads.iter().all(|(partition, reading)| {
                                member.given.get(partition) == Some(&reading.epoch)
                            })
                    })
            }),
        ]
    }
}
