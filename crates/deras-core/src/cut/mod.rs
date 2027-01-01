// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What is no longer there of a partition although its log may still hold it
//! (ADR 0020).
//!
//! A [`Cut`] is told of every batch and of every purge, and says which
//! records are there: those at or above its [`start`](Cut::start), at or
//! above the floor of their subject, and below no purge that matches it. Each
//! of the three only ever moves up, so what is gone stays gone.
//!
//! It is a pure state machine: whoever drives it writes it down with
//! [`encode`](Cut::encode), and after a restart tells it of the batches that
//! came since.

mod codec;
mod rules;
mod tally;
#[cfg(test)]
mod tests;

use core::num::NonZeroU64;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use deras_proto::subject::{Pattern, Subject};

pub use codec::CutError;
pub use rules::{Limits, MAX_RULES, Overflow, RulesError, SubjectRule, SubjectRules};
use tally::Tally;

/// The most subjects a partition knows at a time.
pub const MAX_SUBJECTS: usize = 1_000_000;

/// The most purges with a pattern that a partition remembers.
pub const MAX_PURGES: usize = 64;

/// A message of a subject whose rule limits how many are kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    offset: u64,
    timestamp_ms: i64,
    bytes: u32,
}

/// What is known of one subject.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Topic {
    name: Arc<str>,
    /// The index of the rule that holds for it.
    rule: Option<u8>,
    /// Everything below is gone.
    floor: u64,
    /// The offset of its newest message, there or not.
    last: u64,
    /// With a rule, its messages that are there.
    kept: VecDeque<Entry>,
    bytes: u64,
}

/// Everything below an offset is gone, of the subjects that match.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Purge {
    pattern: Pattern,
    below: u64,
}

/// Messages removed since the cut was made or read back, by reason.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Removed {
    /// To make room for newer ones.
    pub overflow: u64,
    /// By the rule of their subject.
    pub subject: u64,
    /// By a purge, as far as they can be counted without reading them.
    pub purge: u64,
}

impl Removed {
    /// Adds what came between `before` and `now`.
    pub const fn add(&mut self, now: Self, before: Self) {
        self.overflow += now.overflow - before.overflow;
        self.subject += now.subject - before.subject;
        self.purge += now.purge - before.purge;
    }
}

/// Why a publish is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Full {
    /// It is over a limit all by itself.
    #[error("the batch alone is over the limit of {limit} {of} that the partition keeps")]
    TooLarge {
        /// The limit.
        limit: u64,
        /// Of what.
        of: &'static str,
    },
    /// Nothing may make way for it.
    #[error("the partition holds {has} of the {limit} {of} it keeps")]
    NoRoom {
        /// What it holds.
        has: u64,
        /// The limit.
        limit: u64,
        /// Of what.
        of: &'static str,
    },
}

/// There are [`MAX_PURGES`] purges already.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "the partition remembers {MAX_PURGES} purges with a filter, which is all it can; purge \
     everything up to an offset first"
)]
pub struct TooManyPurges;

/// What is gone of a partition, and what its limits make of the rest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cut {
    limits: Limits,
    start: u64,
    /// Every floor and every purge is at or below this offset.
    whole_from: u64,
    tally: Tally,
    /// Where each subject is in `topics`.
    names: HashMap<Arc<str>, u32>,
    topics: Vec<Option<Topic>>,
    free: Vec<u32>,
    purges: Vec<Purge>,
    /// Where the next sweep goes on.
    swept: usize,
    removed: Removed,
}

impl Cut {
    /// Of a log that starts at `start`, with nothing told of it yet.
    #[must_use]
    pub fn new(limits: Limits, start: u64) -> Self {
        Self {
            limits,
            start,
            whole_from: 0,
            tally: Tally::new(start),
            names: HashMap::new(),
            topics: Vec::new(),
            free: Vec::new(),
            purges: Vec::new(),
            swept: 0,
            removed: Removed::default(),
        }
    }

    /// The limits it follows.
    #[must_use]
    pub const fn limits(&self) -> &Limits {
        &self.limits
    }

    /// Everything below is gone.
    #[must_use]
    pub const fn start(&self) -> u64 {
        self.start
    }

    /// The offset after the last batch it was told of.
    #[must_use]
    pub const fn next(&self) -> u64 {
        self.tally.next
    }

    /// How many messages are there, at most: it cannot see which ones a purge
    /// with a filter took.
    #[must_use]
    pub const fn messages(&self) -> u64 {
        self.tally.messages
    }

    /// Whether [`messages`](Self::messages) is just how many there are.
    #[must_use]
    pub const fn counts_each(&self) -> bool {
        !self.limits.is_none() && self.purges.is_empty()
    }

    /// How many bytes of batches are there, at most.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.tally.bytes
    }

    /// How many subjects it knows.
    #[must_use]
    pub fn subjects(&self) -> usize {
        self.names.len()
    }

    /// What was removed since it was made or read back.
    #[must_use]
    pub const fn removed(&self) -> Removed {
        self.removed
    }

    /// Whether every record from `offset` on is there.
    #[must_use]
    pub const fn is_whole_from(&self, offset: u64) -> bool {
        offset >= self.start && offset >= self.whole_from
    }

    /// Whether nothing would change without it.
    #[must_use]
    pub const fn is_nothing(&self, log_start: u64) -> bool {
        self.limits.is_none() && self.is_whole_from(log_start)
    }

    /// Whether the record with `subject` at `offset` is there.
    #[must_use]
    pub fn has(&self, subject: Subject<'_>, offset: u64) -> bool {
        if self.is_whole_from(offset) {
            return true;
        }
        offset >= self.start
            && self
                .topic(subject.as_str())
                .is_none_or(|topic| offset >= topic.floor)
            && !self.is_purged(subject, offset)
    }

    fn is_purged(&self, subject: Subject<'_>, offset: u64) -> bool {
        let mut purges = self.purges.iter();
        purges.any(|purge| offset < purge.below && purge.pattern.matches(subject))
    }

    fn topic(&self, name: &str) -> Option<&Topic> {
        let at = *self.names.get(name)?;
        self.topics.get(at as usize)?.as_ref()
    }

    // ---- a publish ----

    /// Whether a batch of `new` messages and bytes fits, or can be made to
    /// by dropping messages below `held`, which somebody still needs.
    /// `pending` messages and bytes come before it that the cut was not told
    /// of yet.
    ///
    /// # Errors
    ///
    /// [`Full`] if it does not.
    pub fn admit(
        &self,
        new: (u64, u64),
        pending: (u64, u64),
        held: Option<u64>,
    ) -> Result<(), Full> {
        let has = |has: u64, pending: u64| has.saturating_add(pending);
        let checks = [
            (
                self.limits.messages,
                has(self.tally.messages, pending.0),
                new.0,
                "messages",
            ),
            (
                self.limits.bytes,
                has(self.tally.bytes, pending.1),
                new.1,
                "bytes",
            ),
        ];
        let mut full = None;
        let mut over = [0; 2];
        for (over, (limit, has, more, of)) in over.iter_mut().zip(checks) {
            let Some(limit) = limit.map(NonZeroU64::get) else {
                continue;
            };
            if more > limit {
                return Err(Full::TooLarge { limit, of });
            }
            *over = has.saturating_add(more).saturating_sub(limit);
            if *over > 0 {
                full.get_or_insert(Full::NoRoom { has, limit, of });
            }
        }
        match full {
            None => Ok(()),
            Some(full) if self.limits.overflow == Overflow::RejectPublish => Err(full),
            Some(full) => {
                let start = self.tally.after(over[0], over[1], false);
                held.filter(|&held| start > held)
                    .map_or(Ok(()), |_| Err(full))
            }
        }
    }

    /// Whether `subject` is among those it knows.
    #[must_use]
    pub fn knows(&self, subject: &str) -> bool {
        self.names.contains_key(subject)
    }

    /// The offset of the last record with `subject` that is there. Only with
    /// [`Limits::index`] or a rule for the subject.
    #[must_use]
    pub fn last(&self, subject: Subject<'_>) -> Option<u64> {
        let last = self.topic(subject.as_str())?.last;
        self.has(subject, last).then_some(last)
    }

    /// A batch was written. If [`Limits::reads_subjects`], a
    /// [`record`](Self::record) follows for each of its records.
    pub fn append(&mut self, base: u64, messages: u64, bytes: u64) {
        let limits = (
            self.limits.messages.map(NonZeroU64::get),
            self.limits.bytes.map(NonZeroU64::get),
        );
        self.tally.add((base, messages, bytes), limits);
    }

    /// A record of the last batch, with its part of the batch's bytes.
    pub fn record(&mut self, subject: Subject<'_>, offset: u64, timestamp_ms: i64, bytes: u32) {
        let at = self.known(subject);
        let gone = offset < self.start || self.is_purged(subject, offset);
        let start = self.start;
        let Some(topic) = self.topics.get_mut(at as usize).and_then(Option::as_mut) else {
            return;
        };
        topic.last = topic.last.max(offset);
        if gone || offset < topic.floor {
            self.tally.remove(offset, bytes.into());
            return;
        }
        let rule = topic.rule.and_then(|rule| self.limits.rules.get(rule));
        let Some(rule) = rule else {
            return;
        };
        topic.kept.push_back(Entry {
            offset,
            timestamp_ms,
            bytes,
        });
        topic.bytes += u64::from(bytes);
        topic.forget_below(start);
        let most = rule.messages.map_or(u64::MAX, NonZeroU64::get);
        let most_bytes = rule.bytes.map_or(u64::MAX, NonZeroU64::get);
        while topic.kept.len() as u64 > most || topic.bytes > most_bytes && topic.kept.len() > 1 {
            topic.remove_oldest(&mut self.tally);
            self.removed.subject += 1;
        }
        self.whole_from = self.whole_from.max(topic.floor);
        self.settle();
    }

    /// The place of a subject, which is made if it is new.
    fn known(&mut self, subject: Subject<'_>) -> u32 {
        if let Some(&at) = self.names.get(subject.as_str()) {
            return at;
        }
        let name: Arc<str> = subject.as_str().into();
        let topic = Topic {
            name: Arc::clone(&name),
            rule: self.limits.rules.position(subject),
            floor: 0,
            last: 0,
            kept: VecDeque::new(),
            bytes: 0,
        };
        self.place(name, topic)
    }

    fn place(&mut self, name: Arc<str>, topic: Topic) -> u32 {
        let at = self.free.pop().unwrap_or_else(|| {
            self.topics.push(None);
            u32::try_from(self.topics.len() - 1).unwrap_or(u32::MAX)
        });
        if let Some(place) = self.topics.get_mut(at as usize) {
            *place = Some(topic);
        }
        self.names.insert(name, at);
        at
    }

    /// Nothing is there below what is gone of every subject.
    fn settle(&mut self) {
        if let Some(start) = self.tally.settle() {
            self.move_start(start);
        }
    }

    fn move_start(&mut self, start: u64) {
        self.start = self.start.max(start);
        let start = self.start;
        self.purges.retain(|purge| purge.below > start);
    }

    /// Lets the oldest messages go until the rest is within the limits, but
    /// none from `held` on, which somebody still needs.
    pub fn trim(&mut self, held: Option<u64>) {
        if self.limits.overflow != Overflow::DropOldest {
            return;
        }
        let over = |has: u64, limit: Option<NonZeroU64>| {
            limit.map_or(0, |limit| has.saturating_sub(limit.get()))
        };
        let over = (
            over(self.tally.messages, self.limits.messages),
            over(self.tally.bytes, self.limits.bytes),
        );
        if over == (0, 0) {
            return;
        }
        let start = self.tally.after(over.0, over.1, true);
        let start = held.map_or(start, |held| start.min(held));
        self.removed.overflow += self.tally.drop_below(start);
        self.move_start(start);
        self.settle();
    }

    // ---- removals ----

    /// The log itself starts at `offset` now.
    pub fn log_starts_at(&mut self, offset: u64) {
        self.pass_over(offset);
        self.tally.drop_below(offset);
        self.move_start(offset);
        self.settle();
    }

    /// Every subscription of a queue is done with what is below `offset`,
    /// which counts no more. It is still there.
    pub fn release(&mut self, offset: u64) {
        self.tally.drop_below(offset);
    }

    /// Removes everything below `below`, of the subjects that match
    /// `pattern` or of all. Returns how many messages are known to be gone by
    /// this.
    ///
    /// # Errors
    ///
    /// [`TooManyPurges`], and nothing is removed.
    pub fn purge(&mut self, below: u64, pattern: Option<&Pattern>) -> Result<u64, TooManyPurges> {
        let below = below.min(self.tally.next);
        if below <= self.start {
            return Ok(0);
        }
        let Some(pattern) = pattern else {
            let purged = self.tally.drop_below(below);
            self.removed.purge += purged;
            self.move_start(below);
            self.settle();
            return Ok(purged);
        };
        if let Some(purge) = self.purges.iter_mut().find(|p| p.pattern == *pattern) {
            purge.below = purge.below.max(below);
        } else if self.purges.len() < MAX_PURGES {
            let pattern = pattern.clone();
            self.purges.push(Purge { pattern, below });
        } else {
            return Err(TooManyPurges);
        }
        self.whole_from = self.whole_from.max(below);
        let mut purged = 0;
        for topic in self.topics.iter_mut().flatten() {
            let matches = Subject::new(&topic.name).is_ok_and(|name| pattern.matches(name));
            if !matches {
                continue;
            }
            topic.forget_below(self.start);
            while topic.kept.front().is_some_and(|kept| kept.offset < below) {
                topic.remove_oldest(&mut self.tally);
                purged += 1;
            }
            topic.floor = topic.floor.max(below);
        }
        self.removed.purge += purged;
        self.settle();
        Ok(purged)
    }

    /// Whether a rule limits how old messages get, or there are subjects to
    /// forget: then [`sweep`](Self::sweep) has work.
    #[must_use]
    pub fn needs_sweeps(&self) -> bool {
        !self.names.is_empty()
    }

    /// Looks at up to `most` subjects, from where the last sweep stopped:
    /// removes messages that are too old by their rule, and forgets subjects
    /// with nothing left. Returns whether it came to the end.
    pub fn sweep(&mut self, wall_ms: i64, most: usize) -> bool {
        let end = self.topics.len().min(self.swept.saturating_add(most));
        for at in self.swept..end {
            let Some(topic) = self.topics.get_mut(at).and_then(Option::as_mut) else {
                continue;
            };
            topic.forget_below(self.start);
            let rule = topic.rule.and_then(|rule| self.limits.rules.get(rule));
            if let Some(age_ms) = rule.and_then(|rule| rule.age_ms) {
                let is_old = |kept: &Entry| {
                    i128::from(wall_ms) - i128::from(kept.timestamp_ms) > i128::from(age_ms.get())
                };
                while topic.kept.front().is_some_and(is_old) {
                    topic.remove_oldest(&mut self.tally);
                    self.removed.subject += 1;
                }
                self.whole_from = self.whole_from.max(topic.floor);
            }
            if topic.last < self.start {
                self.forget(at);
            }
        }
        self.settle();
        let at_end = end == self.topics.len();
        self.swept = if at_end { 0 } else { end };
        at_end
    }

    // ---- new limits ----

    /// Follows `limits` from now on. They may ask for more than it knows:
    /// then it forgets every batch, and is to be told of each from
    /// [`next`](Self::next) on again. What is gone stays gone.
    pub fn follow(&mut self, limits: Limits) {
        // How finely it counts depends on the limits as well.
        let counts = |limits: &Limits| (limits.messages, limits.bytes);
        let starts_over = limits.rules != self.limits.rules
            || limits.index && !self.limits.index
            || !limits.is_none() && counts(&limits) != counts(&self.limits);
        self.limits = limits;
        if !starts_over {
            return;
        }
        self.tally = Tally::new(self.start);
        for topic in self.topics.iter_mut().flatten() {
            (topic.kept, topic.bytes) = (VecDeque::new(), 0);
            let name = Subject::new(&topic.name);
            topic.rule = name.ok().and_then(|name| self.limits.rules.position(name));
        }
    }

    /// Takes everything before `next` as told: nothing can be read of it, or
    /// the log does not have it any more.
    pub fn pass_over(&mut self, next: u64) {
        self.tally.next = self.tally.next.max(next);
    }

    /// The log ends at `end`, and so before batches it was told of: they were
    /// not on the disk when the power went. What is gone below `end` stays
    /// gone, and the cut is to be told of each batch from
    /// [`next`](Self::next) on again.
    pub fn log_ends_at(&mut self, end: u64) {
        if end >= self.tally.next {
            return;
        }
        self.start = self.start.min(end);
        self.whole_from = self.whole_from.min(end);
        for purge in &mut self.purges {
            purge.below = purge.below.min(end);
        }
        let start = self.start;
        self.purges.retain(|purge| purge.below > start);
        self.tally = Tally::new(start);
        for at in 0..self.topics.len() {
            let Some(topic) = self.topics[at].as_mut() else {
                continue;
            };
            topic.floor = topic.floor.min(end);
            (topic.kept, topic.bytes) = (VecDeque::new(), 0);
            // Which of its records was its last is not known any more.
            topic.last = topic.floor.saturating_sub(1);
            if topic.floor <= start {
                self.forget(at);
            }
        }
    }

    /// Forgets the subject at `at`.
    fn forget(&mut self, at: usize) {
        if let Some(topic) = self.topics.get_mut(at).and_then(Option::take) {
            self.names.remove(&topic.name);
            self.free.push(u32::try_from(at).unwrap_or(u32::MAX));
        }
    }

    /// Takes every batch before `next` as told, without counting them. That
    /// is enough [without limits](Limits::is_none).
    pub fn skip_to(&mut self, next: u64) {
        if self.limits.is_none() {
            self.tally = Tally::new(next.max(self.tally.next));
        }
    }
}

impl Topic {
    /// Forgets messages that went with the partition's start, which are
    /// counted already.
    fn forget_below(&mut self, start: u64) {
        while let Some(kept) = self.kept.front().filter(|kept| kept.offset < start) {
            self.bytes -= u64::from(kept.bytes);
            self.kept.pop_front();
        }
    }

    fn remove_oldest(&mut self, tally: &mut Tally) {
        if let Some(oldest) = self.kept.pop_front() {
            self.bytes -= u64::from(oldest.bytes);
            self.floor = oldest.offset + 1;
            tally.remove(oldest.offset, oldest.bytes.into());
        }
    }
}
