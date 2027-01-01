// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What must hold for every message of every subscription, kept apart from
//! the node: who has it, what became of it, and what may come next.

use core::time::Duration;
use std::collections::BTreeMap;

use deras_io::Instant;
use deras_proto::PartitionUid;
use deras_proto::api::SubscriptionMode;

/// What every message says about itself, in its value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Message {
    /// Different for each message published.
    pub(super) serial: u64,
    /// Its key, if it has one.
    pub(super) key: Option<u8>,
    /// Whether the filter of the second subscription takes it.
    pub(super) wanted: bool,
    /// Not to be handed out before, in ms since the epoch; 0 for at once.
    pub(super) deliver_at: i64,
    /// Not to be handed out from then on; 0 for never.
    pub(super) expires_at: i64,
}

impl Message {
    pub(super) fn value(&self) -> String {
        format!(
            "{};{};{};{};{}",
            self.serial,
            self.key.map_or(-1, i32::from),
            u8::from(self.wanted),
            self.deliver_at,
            self.expires_at
        )
    }

    pub(super) fn parse(value: &[u8]) -> Option<Self> {
        let mut parts = core::str::from_utf8(value).ok()?.split(';');
        let mut next = || parts.next()?.parse::<i64>().ok();
        Some(Self {
            serial: u64::try_from(next()?).ok()?,
            key: u8::try_from(next()?).ok(),
            wanted: next()? != 0,
            deliver_at: next()?,
            expires_at: next()?,
        })
    }

    fn expired(&self, wall_ms: i64) -> bool {
        self.expires_at != 0 && self.expires_at <= wall_ms
    }
}

/// What a subscription promises.
#[derive(Clone, Debug)]
pub(super) struct Rules {
    pub(super) name: &'static str,
    pub(super) mode: SubscriptionMode,
    /// Whether it takes only the messages that are [`wanted`](Message::wanted).
    pub(super) filtered: bool,
    pub(super) max_deliveries: u32,
    pub(super) dead_letter: bool,
}

/// Where a message is: the subscription, the partition, and the offset.
pub(super) type Place = (usize, PartitionUid, u64);

/// One connection of one consumer.
pub(super) type Holder = (usize, u64);

/// How the work on a message went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum How {
    Ack,
    /// It, and everything before it that is out.
    AckThrough,
    Nack,
    Release,
    Reject,
    Touch,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Fate {
    /// Not done, as far as anyone was told.
    #[default]
    Open,
    /// Acked or rejected, with no answer asked for.
    Told { rejected: bool },
    /// Acked, and the node said so.
    Acked,
    /// Rejected, and the node said so.
    Rejected,
}

/// Whether an attempt was given back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Back {
    #[default]
    No,
    /// It counts as a delivery.
    Counted,
    /// It does not.
    Uncounted,
}

/// What happened to one message of one subscription.
#[derive(Clone, Copy, Debug, Default)]
struct Story {
    attempt: u32,
    deliveries: u32,
    /// Who has it, and until when.
    out: Option<(Holder, Instant)>,
    /// How long it is locked.
    lock: Duration,
    /// Whether the newest attempt was given back, so no longer counts when
    /// it is settled.
    back: Back,
    /// It was settled as the node crashed, or too late and with no answer
    /// asked for: nobody knows whether that counts.
    unsure: bool,
    /// The node may have gone back to what it had written, so its lock may
    /// have ended early, or not.
    lapsed: bool,
    /// How often the node crashed since it was handed out. Each time can
    /// cost a delivery that was counted and never sent.
    crashes: u32,
    fate: Fate,
}

/// A message as a consumer got it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Handed {
    pub(super) offset: u64,
    pub(super) attempt: u32,
    pub(super) deliveries: u32,
    pub(super) message: Message,
}

/// Everything that is known of the messages.
#[derive(Debug, Default)]
pub(super) struct Ledger {
    pub(super) rules: Vec<Rules>,
    messages: BTreeMap<(PartitionUid, u64), Message>,
    stories: BTreeMap<Place, Story>,
    /// Copies in the dead-letter stream.
    letters: BTreeMap<Place, u32>,
    /// How often the node crashed.
    crashes: u32,
    /// How often it had, when each message was sent to it.
    sent: BTreeMap<u64, u32>,
}

impl Ledger {
    /// A message is on its way to the node.
    pub(super) fn sent(&mut self, message: &Message) {
        self.sent.insert(message.serial, self.crashes);
    }

    /// What happened to `message`. One that nobody ever got may have lost
    /// deliveries to crashes too: written down, and never sent.
    fn story(&self, place: &Place, message: &Message) -> Story {
        self.stories.get(place).copied().unwrap_or_else(|| Story {
            crashes: self.crashes - self.sent.get(&message.serial).unwrap_or(&0),
            ..Story::default()
        })
    }

    /// A message is in the log at `offset`: what is known of it already
    /// says the same.
    pub(super) fn stored(
        &mut self,
        partition: PartitionUid,
        offset: u64,
        message: Message,
    ) -> Result<(), String> {
        let first = *self.messages.entry((partition, offset)).or_insert(message);
        if first == message {
            return Ok(());
        }
        Err(format!(
            "offset {offset} of {partition} held {first:?}, then {message:?}"
        ))
    }

    fn takes(&self, sub: usize, message: &Message) -> bool {
        !self.rules[sub].filtered || message.wanted
    }

    /// How many messages a partition has.
    pub(super) fn written(&self, partition: PartitionUid) -> u64 {
        self.messages
            .range((partition, 0)..=(partition, u64::MAX))
            .count() as u64
    }

    /// How many messages of a partition `sub` takes that have time left, and
    /// how many whose time to live is over.
    pub(super) fn lives(&self, sub: usize, partition: PartitionUid, wall_ms: i64) -> (u64, u64) {
        let (mut alive, mut over) = (0, 0);
        for (_, message) in self
            .messages
            .range((partition, 0)..=(partition, u64::MAX))
            .filter(|(_, message)| self.takes(sub, message))
        {
            if message.expired(wall_ms) {
                over += 1;
            } else {
                alive += 1;
            }
        }
        (alive, over)
    }

    /// Whether the messages of `sub` go to anybody, each on its own.
    pub(super) fn free(&self, sub: usize) -> bool {
        self.rules[sub].mode == SubscriptionMode::Shared
    }

    /// Whether messages of the same lane wait for each other, and these two
    /// are of the same.
    fn same_lane(&self, sub: usize, a: &Message, b: &Message) -> bool {
        match self.rules[sub].mode {
            SubscriptionMode::Shared => false,
            SubscriptionMode::KeyShared => a.key.is_some() && a.key == b.key,
            _ => true,
        }
    }

    /// Locks run out as time passes.
    pub(super) fn pass(&mut self, now: Instant) {
        let late: Vec<Place> = self
            .stories
            .iter()
            .filter(|(_, story)| story.out.is_some_and(|(_, until)| until <= now))
            .map(|(&place, _)| place)
            .collect();
        for place in late {
            self.back(place);
        }
    }

    /// Nobody has the message any more, and it is not done: unless it is out
    /// of deliveries, the later ones of its lane go back with it.
    fn back(&mut self, place: Place) {
        let Some(story) = self.stories.get_mut(&place) else {
            return;
        };
        story.out = None;
        if story.back == Back::Uncounted || story.deliveries < self.rules[place.0].max_deliveries {
            self.break_lane(place);
        }
    }

    /// The messages after this one of its lane go back.
    fn break_lane(&mut self, place: Place) {
        let (sub, partition, offset) = place;
        let Some(message) = self.messages.get(&(partition, offset)).copied() else {
            return;
        };
        if self.rules[sub].mode == SubscriptionMode::Shared {
            return;
        }
        let later: Vec<Place> = self
            .stories
            .range((sub, partition, offset + 1)..=(sub, partition, u64::MAX))
            .filter(|(_, story)| story.out.is_some())
            .map(|(&place, _)| place)
            .collect();
        for place in later {
            let other = self.messages.get(&(partition, place.2));
            if other.is_some_and(|other| self.same_lane(sub, &message, other))
                && let Some(story) = self.stories.get_mut(&place)
            {
                story.out = None;
                story.back = Back::Uncounted;
            }
        }
    }

    /// The disk is full, and the groups may have gone back to what they had
    /// written: every lock ends there, whoever holds it, and a delivery that
    /// was written and not yet sent never is.
    pub(super) fn lapse(&mut self) {
        for story in self.stories.values_mut() {
            story.out = None;
            story.lapsed |= story.fate == Fate::Open;
        }
    }

    /// The node crashed: nobody has anything, and it was about to settle
    /// `asked`.
    pub(super) fn crashed(&mut self, asked: impl Iterator<Item = Place>) {
        for place in asked {
            if let Some(story) = self.stories.get_mut(&place) {
                story.unsure = true;
            }
        }
        for story in self.stories.values_mut() {
            story.out = None;
            story.crashes += 1;
        }
        self.crashes += 1;
    }

    /// A consumer leaves in order: what it has goes back, uncounted, unless
    /// the node `refuses` to write that down.
    pub(super) fn left(&mut self, holder: Holder, refuses: bool) {
        if refuses {
            return self.lapse();
        }
        let had: Vec<Place> = self
            .stories
            .iter()
            .filter(|(_, story)| story.out.is_some_and(|(who, _)| who == holder))
            .map(|(&place, _)| place)
            .collect();
        for place in had {
            self.give_back(place, Back::Uncounted);
        }
    }

    fn give_back(&mut self, place: Place, back: Back) {
        if let Some(story) = self.stories.get_mut(&place) {
            story.back = back;
        }
        self.back(place);
    }

    /// The node handed `handed` to `holder` for `lock`.
    pub(super) fn handed(
        &mut self,
        (sub, partition): (usize, PartitionUid),
        holder: Holder,
        handed: Handed,
        lock: Duration,
        (now, wall_ms): (Instant, i64),
    ) -> Result<(), String> {
        let place = (sub, partition, handed.offset);
        let message = handed.message;
        self.stored(partition, handed.offset, message)?;
        let rules = &self.rules[sub];
        let story = self.story(&place, &message);
        let fail = |why: String| Err(format!("{} at {place:?}: {why}; {story:?}", rules.name));
        if !self.takes(sub, &message) {
            return fail("a message its filter leaves out was handed out".into());
        }
        if matches!(story.fate, Fate::Acked | Fate::Rejected) {
            return fail("it was handed out after it was settled for good".into());
        }
        // An earlier one of its lane may have taken it back.
        let taken = story.out.is_some() && self.after_a_lapse(place, &message);
        if let Some((other, _)) = story.out
            && !taken
        {
            return fail(format!("it went to {holder:?} while {other:?} has it"));
        }
        if handed.attempt <= story.attempt {
            return fail(format!("attempt {} came again", handed.attempt));
        }
        if handed.deliveries > rules.max_deliveries || handed.deliveries > handed.attempt {
            return fail(format!(
                "delivery {} of at most {}",
                handed.deliveries, rules.max_deliveries
            ));
        }
        let counted = story.deliveries + u32::from(story.back != Back::Uncounted);
        if rules.mode == SubscriptionMode::Shared
            && story.attempt > 0
            && story.crashes == 0
            && !story.lapsed
            && !story.unsure
            && handed.deliveries != counted
        {
            return fail(format!(
                "delivery {} came where {counted} was next",
                handed.deliveries
            ));
        }
        if message.deliver_at > wall_ms {
            return fail(format!("it was handed out before its time at {wall_ms}"));
        }
        if message.expired(wall_ms) {
            return fail(format!("it was handed out past its time at {wall_ms}"));
        }
        if story.lapsed || taken {
            // It went back, and the later ones of its lane with it.
            self.break_lane(place);
        }
        self.lane_is_free(place, &message, holder, wall_ms)?;
        self.stories.insert(
            place,
            Story {
                attempt: handed.attempt,
                deliveries: handed.deliveries,
                out: Some((holder, now.saturating_add(lock))),
                lock,
                ..Story::default()
            },
        );
        Ok(())
    }

    /// Whether an earlier message of the lane may be out still, and take this
    /// one back with it at any time.
    fn after_a_lapse(&self, (sub, partition, offset): Place, message: &Message) -> bool {
        self.stories
            .range((sub, partition, 0)..(sub, partition, offset))
            .filter(|(_, story)| story.lapsed && story.fate == Fate::Open)
            .filter_map(|(place, _)| self.messages.get(&(partition, place.2)))
            .any(|other| self.same_lane(sub, message, other))
    }

    /// Every earlier message of the lane is done, or with the same consumer,
    /// and no later one is with another.
    fn lane_is_free(
        &self,
        place: Place,
        message: &Message,
        holder: Holder,
        wall_ms: i64,
    ) -> Result<(), String> {
        let (sub, partition, offset) = place;
        if self.rules[sub].mode == SubscriptionMode::Shared {
            return Ok(());
        }
        for (&(_, at), other) in self
            .messages
            .range((partition, 0)..=(partition, u64::MAX))
            .filter(|((_, at), other)| {
                *at != offset && self.takes(sub, other) && self.same_lane(sub, message, other)
            })
        {
            let story = self.story(&(sub, partition, at), other);
            let with = story.out.map(|(who, _)| who);
            let open = story.fate == Fate::Open
                && !story.unsure
                && !story.lapsed
                && !other.expired(wall_ms)
                && story.deliveries + story.crashes < self.rules[sub].max_deliveries;
            // An earlier one may have taken it back from who had it.
            let elsewhere = with.is_some_and(|who| who != holder);
            let taken = elsewhere && self.after_a_lapse((sub, partition, at), other);
            let first = at < offset && open && (with.is_none() || taken);
            if (elsewhere && !taken) || first {
                return Err(format!(
                    "{} at {place:?}: it went to {holder:?} while offset {at} of its lane is \
                     not done: {other:?}, {story:?}",
                    self.rules[sub].name
                ));
            }
        }
        Ok(())
    }

    /// A settlement reaches the node, which may refuse any if it `refuses`.
    /// Returns the messages it is about, and whether it has to count, or
    /// `None` if it cannot.
    pub(super) fn settling(
        &mut self,
        place: Place,
        attempt: u32,
        how: How,
        (now, wall_ms): (Instant, i64),
        refuses: bool,
    ) -> (Vec<Place>, Option<bool>) {
        let (sub, partition, offset) = place;
        let Some(story) = self.stories.get(&place).copied() else {
            return (vec![place], None);
        };
        let max = self.rules[sub].max_deliveries;
        // A crash may have cost the word that settled it, so that this one
        // counts instead.
        let untold = matches!(story.fate, Fate::Told { .. }) && story.crashes > 0;
        // It may have cost the word that its lane took it back, too.
        let open = story.attempt == attempt
            && (story.fate == Fate::Open || untold)
            && (story.back == Back::No || story.crashes > 0);
        // Once its lock is gone, it is only there to settle while it may be
        // handed out again.
        let message = self.messages.get(&(partition, offset));
        let gone = story.deliveries >= max || message.is_some_and(|m| m.expired(wall_ms));
        if !open {
            return (vec![place], None);
        }
        // A crash can cost an attempt that nobody saw.
        let counts = story.crashes == 0
            && !story.lapsed
            && (story.out.is_some() || (how != How::Touch && !gone));
        let about = match how {
            How::AckThrough => self
                .stories
                .range((sub, partition, 0)..=place)
                .filter(|(at, story)| {
                    let lapsed = story.lapsed && story.fate == Fate::Open;
                    **at == place || story.out.is_some() || lapsed
                })
                .map(|(&at, _)| at)
                .collect(),
            _ => vec![place],
        };
        if refuses
            || story.unsure
            || (story.out.is_none() && (gone || story.lapsed || story.crashes > 0))
        {
            return (about, Some(false));
        }
        match how {
            How::Nack => self.give_back(place, Back::Counted),
            How::Release => self.give_back(place, Back::Uncounted),
            _ => {}
        }
        // One that is out is settled for sure, and what comes next in the
        // same step goes by that; of others the answer tells.
        if story.out.is_some() && matches!(how, How::Ack | How::AckThrough | How::Reject) {
            for at in &about {
                if let Some(story) = self.stories.get_mut(at) {
                    story.out = None;
                }
            }
        }
        if how == How::Touch
            && let Some(story) = self.stories.get_mut(&place)
            && let Some((_, until)) = &mut story.out
        {
            *until = now.saturating_add(story.lock);
        }
        (about, Some(counts))
    }

    /// The node said that a settlement counted, or was not asked to and is
    /// `sure` to count it.
    pub(super) fn settled(
        &mut self,
        place: Place,
        how: How,
        (answered, sure): (bool, bool),
    ) -> Result<(), String> {
        let name = self.rules[place.0].name;
        let Some(story) = self.stories.get_mut(&place) else {
            return Err(format!(
                "{name} at {place:?}: settled, but never handed out"
            ));
        };
        if !sure && matches!(how, How::Nack | How::Release) {
            // It is still out, or not.
            story.lapsed = true;
            story.out = None;
            return Ok(());
        }
        if how == How::AckThrough && story.lapsed {
            // It was acked if it was still out.
            story.unsure = true;
            return Ok(());
        }
        if answered && matches!(story.fate, Fate::Acked | Fate::Rejected) {
            return Err(format!(
                "{name} at {place:?}: {how:?} counted after {story:?}"
            ));
        }
        if matches!(how, How::Ack | How::AckThrough | How::Reject) {
            story.out = None;
        }
        story.unsure |= !sure;
        story.fate = match how {
            How::Ack | How::AckThrough if answered => Fate::Acked,
            How::Reject if answered => Fate::Rejected,
            How::Ack | How::Reject if story.fate == Fate::Open => Fate::Told {
                rejected: how == How::Reject,
            },
            _ => story.fate,
        };
        Ok(())
    }

    /// A copy is in the dead-letter stream, maybe not the first if it
    /// `repeats`.
    pub(super) fn buried(
        &mut self,
        place: Place,
        message: Message,
        reason: &str,
        repeats: bool,
    ) -> Result<(), String> {
        let (sub, partition, offset) = place;
        self.stored(partition, offset, message)?;
        let story = self.story(&place, &message);
        let rules = &self.rules[sub];
        let right = match reason {
            "rejected" => {
                story.unsure || matches!(story.fate, Fate::Rejected | Fate::Told { rejected: true })
            }
            "max_deliveries" => {
                let unseen = story.deliveries + story.crashes >= rules.max_deliveries;
                matches!(story.fate, Fate::Open | Fate::Told { .. }) && (unseen || story.lapsed)
            }
            _ => false,
        };
        let letter = self.letters.entry(place).or_default();
        *letter += 1;
        if !right || !rules.dead_letter || (*letter > 1 && !repeats) {
            return Err(format!(
                "{} at {place:?}: copy {letter} in the dead-letter stream, for {reason}: {story:?}",
                rules.name
            ));
        }
        Ok(())
    }

    /// Everything is over: each message was acked, or is gone for a reason.
    /// Returns, for each subscription, how many were acked, how many are
    /// done otherwise, and how many are either.
    pub(super) fn close(&self, wall_ms: i64) -> Result<Vec<[u64; 3]>, String> {
        let mut totals = Vec::new();
        for (sub, rules) in self.rules.iter().enumerate() {
            let [mut acked, mut dropped, mut either] = [0; 3];
            for (&(partition, offset), message) in &self.messages {
                if !self.takes(sub, message) {
                    continue;
                }
                let place = (sub, partition, offset);
                let story = self.story(&place, message);
                let letter = self.letters.contains_key(&place);
                let spent = story.deliveries + story.crashes >= rules.max_deliveries;
                let fine = match story.fate {
                    Fate::Acked => {
                        acked += 1;
                        !letter
                    }
                    _ if letter => {
                        dropped += 1;
                        true
                    }
                    Fate::Rejected => {
                        dropped += 1;
                        !rules.dead_letter
                    }
                    _ if story.unsure => {
                        either += 1;
                        true
                    }
                    // The node may have crashed before it wrote that down.
                    Fate::Told { rejected: true } => {
                        dropped += 1;
                        !rules.dead_letter || message.expired(wall_ms)
                    }
                    Fate::Told { rejected: false } => {
                        acked += 1;
                        true
                    }
                    Fate::Open => {
                        dropped += 1;
                        message.expired(wall_ms) || (!rules.dead_letter && (spent || story.lapsed))
                    }
                };
                if !fine {
                    return Err(format!(
                        "{} at {place:?}: {message:?} is lost: {story:?}, a copy: {letter}, {rules:?}",
                        rules.name
                    ));
                }
            }
            totals.push([acked, dropped, either]);
        }
        Ok(totals)
    }
}
