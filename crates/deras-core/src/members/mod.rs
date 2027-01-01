// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The members of a consumer group, and which partitions each has
//! (ADR 0019).
//!
//! The [`Coordinator`] is a pure state machine: it is told who joins, what
//! each member holds, who went silent, and the time, and it decides who gets
//! which partition. Each time it gives a partition to a member it uses a new
//! epoch, so that the partition itself can refuse whoever had it before. It
//! never writes anything down: after a restart the members say what they
//! hold, and epochs go on above every one that was used.

mod assign;
mod place;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use deras_io::Instant;

pub use place::{CommitError, Fenced, Place};

/// How long a member whose connection ended has to come back.
pub const RETURN_WITHIN: Duration = Duration::from_secs(10);

/// A member's name for itself: made up at random for each run of a program.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberId(pub u128);

/// A partition as a member has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Owned {
    /// Its number in the stream.
    pub partition: u32,
    /// Since when: every epoch of a partition is above the one before.
    pub epoch: u64,
}

/// How long the members of a group are waited for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Timeouts {
    /// How long a member may be silent.
    pub session: Duration,
    /// How long a member may take to give up a partition.
    pub rebalance: Duration,
    /// How long the group stays without a member, or `None` for ever.
    pub expire_after: Option<Duration>,
}

impl Timeouts {
    /// The defaults of ADR 0019.
    pub const DEFAULT: Self = Self {
        session: Duration::from_secs(30),
        rebalance: Duration::from_mins(1),
        expire_after: Some(Duration::from_hours(7 * 24)),
    };
}

/// What can be set of a group's members.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Settings {
    /// How long a member may be silent.
    pub session_timeout: Duration,
    /// How long a member may take to give up a partition.
    pub rebalance_timeout: Duration,
    /// How many members there can be; `None` for no limit.
    pub max_members: Option<u32>,
}

/// Why a member was not taken in, or not known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Refused {
    /// The group has as many members as it may.
    Full,
    /// The coordinator does not know the member: it has to join.
    Unknown,
}

/// What a member says of itself with every word.
#[derive(Clone, Copy, Debug, Default)]
pub struct Report<'a> {
    /// The newest assignment it saw, by its number.
    pub seen: u64,
    /// The partitions it has not given up.
    pub holds: &'a [Owned],
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Member {
    instance: Option<Box<str>>,
    /// Goes up with each member that joins, for a stable order.
    joined: u64,
    /// Gone if nothing is heard until then.
    until: Instant,
    /// Goes up with each change of its assignment.
    version: u64,
}

/// Where a partition is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Slot {
    /// The newest epoch it was given out with, as far as is known.
    epoch: u64,
    holder: Holder,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Holder {
    #[default]
    Nobody,
    /// It is in the member's assignment.
    Member(MemberId),
    /// It is not any more, and the member did not say yet that it gave it
    /// up.
    Leaving {
        member: MemberId,
        /// The first assignment without it.
        version: u64,
        /// When it is taken away.
        until: Instant,
    },
}

impl Slot {
    /// Whoever may be at work on it.
    const fn owner(&self) -> Option<MemberId> {
        match self.holder {
            Holder::Nobody => None,
            Holder::Member(member) | Holder::Leaving { member, .. } => Some(member),
        }
    }
}

/// Decides which member of a group has which partition.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Coordinator {
    settings: Settings,
    members: BTreeMap<MemberId, Member>,
    slots: Vec<Slot>,
    /// The next epoch to give out.
    next_epoch: u64,
    joins: u64,
    /// Until then members that were here before a restart may say what they
    /// hold, and nobody else gets anything.
    recovering: Option<Instant>,
    /// Members whose assignment changed since it was last taken.
    changed: BTreeSet<MemberId>,
    /// Members whose place another took.
    replaced: Vec<MemberId>,
}

impl Coordinator {
    /// A group that has no members yet. Epochs start at `next_epoch`, which
    /// must be above every one that was used before.
    #[must_use]
    pub fn new(settings: Settings, partitions: u32, next_epoch: u64) -> Self {
        Self {
            settings,
            members: BTreeMap::new(),
            slots: vec![Slot::default(); partitions as usize],
            next_epoch: next_epoch.max(1),
            joins: 0,
            recovering: None,
            changed: BTreeSet::new(),
            replaced: Vec::new(),
        }
    }

    /// As [`new`](Self::new), for a group that may have members from before
    /// a restart: for a moment, only what they say they hold is given out.
    #[must_use]
    pub fn recovering(settings: Settings, partitions: u32, next_epoch: u64, now: Instant) -> Self {
        let mut group = Self::new(settings, partitions, next_epoch);
        group.recovering = Some(now.saturating_add(RETURN_WITHIN));
        group
    }

    // ---- what members say ----

    /// A member joins, or joins again after it lost its connection or was
    /// forgotten. What it `holds` it keeps, unless someone else got it since,
    /// and what it had and does not name goes to others.
    ///
    /// A member with the same `instance` as another takes its place and its
    /// partitions.
    ///
    /// # Errors
    ///
    /// [`Refused::Full`] if the group has as many members as it may.
    pub fn join(
        &mut self,
        id: MemberId,
        instance: Option<&str>,
        holds: &[Owned],
        now: Instant,
    ) -> Result<(), Refused> {
        let before = instance.and_then(|instance| self.with_instance(instance));
        let before = before.filter(|&before| before != id);
        if !self.members.contains_key(&id) && before.is_none() {
            let max = self.settings.max_members;
            if max.is_some_and(|max| self.members.len() >= max as usize) {
                return Err(Refused::Full);
            }
        }
        let until = now.saturating_add(self.settings.session_timeout);
        let joins = &mut self.joins;
        let member = self.members.entry(id).or_insert_with(|| {
            *joins += 1;
            Member {
                instance: None,
                joined: *joins,
                until,
                version: 0,
            }
        });
        member.instance = instance.map(Into::into);
        member.until = until;
        if let Some(before) = before {
            self.replace(before, id);
        } else {
            self.claim(id, holds);
        }
        // It hears its assignment, whatever it is.
        self.change(id);
        self.settle(now);
        Ok(())
    }

    /// A member said that it is there, and what it holds.
    ///
    /// # Errors
    ///
    /// [`Refused::Unknown`] if it has to join again.
    pub fn heard(&mut self, id: MemberId, report: Report<'_>, now: Instant) -> Result<(), Refused> {
        let timeout = self.settings.session_timeout;
        let member = self.members.get_mut(&id).ok_or(Refused::Unknown)?;
        member.until = member.until.max(now.saturating_add(timeout));
        let mut gave_up = false;
        for (partition, slot) in (0..).zip(&mut self.slots) {
            if let Holder::Leaving {
                member, version, ..
            } = slot.holder
                && member == id
                && report.seen >= version
                && !report.holds.iter().any(|held| held.partition == partition)
            {
                slot.holder = Holder::Nobody;
                gave_up = true;
            }
        }
        // Without that nothing moves: most words of a large group say only
        // that somebody is there.
        if gave_up {
            self.settle(now);
        }
        Ok(())
    }

    /// A member leaves in order. One with an instance ID may be back soon and
    /// keeps its partitions until its session ends.
    pub fn leave(&mut self, id: MemberId, now: Instant) {
        if self.members.get(&id).is_some_and(|m| m.instance.is_none()) {
            self.remove(id);
        }
        self.settle(now);
    }

    /// A member's connection ended without a word.
    pub fn cut_off(&mut self, id: MemberId, now: Instant) {
        if let Some(member) = self.members.get_mut(&id)
            && member.instance.is_none()
        {
            member.until = member.until.min(now.saturating_add(RETURN_WITHIN));
        }
    }

    // ---- time and settings ----

    /// Does what is due at `now`.
    pub fn tick(&mut self, now: Instant) {
        let gone: Vec<_> = self
            .members
            .iter()
            .filter(|(_, member)| member.until <= now)
            .map(|(&id, _)| id)
            .collect();
        for id in gone {
            self.remove(id);
        }
        self.settle(now);
    }

    /// When [`tick`](Self::tick) has something to do.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        let leaving = self.slots.iter().filter_map(|slot| match slot.holder {
            Holder::Leaving { until, .. } => Some(until),
            Holder::Nobody | Holder::Member(_) => None,
        });
        let members = self.members.values().map(|member| member.until);
        members.chain(leaving).chain(self.recovering).min()
    }

    /// Changes the settings and how many partitions there are, which never
    /// become fewer.
    pub fn update(&mut self, settings: Settings, partitions: u32, now: Instant) {
        self.settings = settings;
        let partitions = self.slots.len().max(partitions as usize);
        self.slots.resize(partitions, Slot::default());
        self.settle(now);
    }

    // ---- what comes of it ----

    /// Members whose assignment changed since this was last called. Each
    /// has to be told its [`assignment`](Self::assignment).
    pub fn take_changed(&mut self) -> BTreeSet<MemberId> {
        core::mem::take(&mut self.changed)
    }

    /// Members whose place another took since this was last called.
    pub fn take_replaced(&mut self) -> Vec<MemberId> {
        core::mem::take(&mut self.replaced)
    }

    /// The number of a member's newest assignment, and its partitions.
    #[must_use]
    pub fn assignment(&self, id: MemberId) -> Option<(u64, Vec<Owned>)> {
        let member = self.members.get(&id)?;
        let owned = (0..).zip(&self.slots);
        let owned = owned
            .filter(|(_, slot)| slot.holder == Holder::Member(id))
            .map(|(partition, slot)| Owned {
                partition,
                epoch: slot.epoch,
            });
        Some((member.version, owned.collect()))
    }

    /// Every epoch given out is below this one.
    #[must_use]
    pub const fn next_epoch(&self) -> u64 {
        self.next_epoch
    }

    /// The members, in the order they joined, each with its instance ID.
    #[must_use]
    pub fn members(&self) -> Vec<(MemberId, Option<&str>)> {
        let mut members: Vec<_> = self.members.iter().collect();
        members.sort_by_key(|(_, member)| member.joined);
        members
            .into_iter()
            .map(|(&id, member)| (id, member.instance.as_deref()))
            .collect()
    }

    /// Who may be at work on a partition.
    #[must_use]
    pub fn owner(&self, partition: u32) -> Option<MemberId> {
        self.slots.get(partition as usize)?.owner()
    }

    /// Whether members from before a restart may still come back.
    #[must_use]
    pub const fn is_recovering(&self) -> bool {
        self.recovering.is_some()
    }

    /// Whether it is a member.
    #[must_use]
    pub fn has(&self, id: MemberId) -> bool {
        self.members.contains_key(&id)
    }

    /// How many members the group has.
    #[must_use]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether the group has no member.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    // ---- inside ----

    fn with_instance(&self, instance: &str) -> Option<MemberId> {
        self.members
            .iter()
            .find(|(_, member)| member.instance.as_deref() == Some(instance))
            .map(|(&id, _)| id)
    }

    /// Notes that a member has another assignment, and returns its number.
    fn change(&mut self, id: MemberId) -> u64 {
        self.changed.insert(id);
        self.members.get_mut(&id).map_or(0, |member| {
            member.version += 1;
            member.version
        })
    }

    /// `id` has what it `holds`, as far as that can still be true, and
    /// nothing else.
    fn claim(&mut self, id: MemberId, holds: &[Owned]) {
        for (partition, slot) in (0..).zip(&mut self.slots) {
            let held = holds.iter().find(|held| held.partition == partition);
            let claimed = held.map_or(0, |held| held.epoch);
            // Before a restart it may have had an epoch that is news here.
            let is_newest = claimed > 0
                && claimed < self.next_epoch
                && (claimed > slot.epoch
                    || claimed == slot.epoch && slot.owner().is_none_or(|owner| owner == id));
            if is_newest {
                if let Some(owner) = slot.owner().filter(|&owner| owner != id) {
                    self.changed.insert(owner);
                }
                slot.epoch = claimed;
                slot.holder = Holder::Member(id);
            } else if slot.owner() == Some(id) {
                slot.holder = Holder::Nobody;
            }
        }
    }

    /// `id` takes the place of `before`, with new epochs, so that `before`
    /// can do nothing more.
    fn replace(&mut self, before: MemberId, id: MemberId) {
        for slot in &mut self.slots {
            if slot.owner() == Some(before) {
                slot.epoch = self.next_epoch;
                self.next_epoch += 1;
                slot.holder = Holder::Member(id);
            } else if slot.owner() == Some(id) {
                slot.holder = Holder::Nobody;
            }
        }
        self.members.remove(&before);
        self.changed.remove(&before);
        self.replaced.push(before);
    }

    fn remove(&mut self, id: MemberId) {
        self.members.remove(&id);
        self.changed.remove(&id);
        for slot in &mut self.slots {
            if slot.owner() == Some(id) {
                slot.holder = Holder::Nobody;
            }
        }
    }

    /// Moves every partition one step towards who should have it. Doing it
    /// again changes nothing until a member says something new or time
    /// passes.
    fn settle(&mut self, now: Instant) {
        if let Some(until) = self.recovering {
            let is_claimed = |slot: &Slot| slot.owner().is_some();
            if now < until && !self.slots.iter().all(is_claimed) {
                return;
            }
            self.recovering = None;
        }
        let target = assign::target(&self.order(), &self.owners());
        for (at, wanted) in target.into_iter().enumerate() {
            let Some(wanted) = wanted else { continue };
            let slot = self.slots[at];
            match slot.holder {
                Holder::Nobody => self.give(at, wanted),
                Holder::Member(member) if member != wanted => {
                    let version = self.change(member);
                    self.slots[at].holder = Holder::Leaving {
                        member,
                        version,
                        until: now.saturating_add(self.settings.rebalance_timeout),
                    };
                }
                Holder::Leaving { member, .. } if member == wanted => {
                    self.change(member);
                    self.slots[at].holder = Holder::Member(member);
                }
                Holder::Leaving { until, .. } if until <= now => self.give(at, wanted),
                Holder::Member(_) | Holder::Leaving { .. } => {}
            }
        }
    }

    /// Gives the partition in slot `at` to `member`, with a new epoch.
    fn give(&mut self, at: usize, member: MemberId) {
        self.slots[at] = Slot {
            epoch: self.next_epoch,
            holder: Holder::Member(member),
        };
        self.next_epoch += 1;
        self.change(member);
    }

    /// The members in the order they joined.
    fn order(&self) -> Vec<MemberId> {
        self.members().into_iter().map(|(id, _)| id).collect()
    }

    fn owners(&self) -> Vec<Option<MemberId>> {
        self.slots.iter().map(Slot::owner).collect()
    }
}
