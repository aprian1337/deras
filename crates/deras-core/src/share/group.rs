// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One subscription on one partition: its window, its strays, its consumers,
//! and what each step changes.

use core::cmp::Reverse;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

use deras_io::Instant;

use super::brake::Brake;
use super::config::{GroupConfig, MAX_DELAY};
use super::journal::{Change, Entry, Image, Range, Reason, Writer};
use super::lanes::{Lanes, NOBODY};
use super::pace::Pace;
use super::record::{Outcome, Record, Settle, State};

/// The lane of a message without a key is its own: its offset with this bit,
/// which the hash of a key never has.
const OWN_LANE: u64 = 1 << 63;

/// How many messages one [`tick`](Group::tick) ends because their time to
/// live is over, and how many of them may wait for the dead-letter stream.
const EXPIRE_AT_ONCE: usize = 1000;

/// What the group has to know of a message.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meta {
    /// Its size, for the consumers' byte capacity.
    pub size: u32,
    /// The hash of its key, if it has one. Only key-shared looks at it.
    pub key: Option<u64>,
    /// Not to be delivered before this time, in milliseconds since the Unix
    /// epoch, or 0.
    pub deliver_at_ms: i64,
    /// Not to be delivered from this time on, or 0.
    pub expires_at_ms: i64,
}

/// Who takes messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Consumer {
    /// A number of the driver's choosing, new for each attachment.
    pub id: u64,
    /// Messages it can hold from this partition.
    pub records: u32,
    /// Bytes it can hold; the message that passes them still goes out.
    pub bytes: u64,
    /// The lock it asks for on each message.
    pub lock: Duration,
}

/// Why a consumer cannot attach.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AttachError {
    /// An exclusive subscription has its consumer.
    #[error("the subscription is exclusive and has a consumer")]
    InUse,
    /// The operator allows no more consumers.
    #[error("the subscription has {max} consumers, as many as it allows")]
    TooMany {
        /// The limit.
        max: u32,
    },
}

/// Messages that went out together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handed {
    /// To whom.
    pub consumer: u64,
    /// Which.
    pub range: Range,
    /// The number of this attempt, which settles them.
    pub attempt: u32,
    /// How many deliveries of each count towards the limit, this one
    /// included.
    pub deliveries: u32,
    /// How long they are locked.
    pub lock: Duration,
}

/// How deliveries went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum How {
    /// The work is done.
    Ack,
    /// As [`Ack`](Self::Ack), for everything out with the same consumer up
    /// to the range's last message. Only where one consumer is active.
    AckThrough,
    /// It failed; again after this long, or after the subscription's
    /// backoff.
    Nack(Option<Duration>),
    /// It was not begun; again at once.
    Release,
    /// It can never succeed, for the reason the consumer gives.
    Reject(Option<Box<str>>),
    /// It goes on: lock it for this long from now, or for as long as before.
    Touch(Option<Duration>),
}

/// What a consumer says about messages that went out together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settlement {
    /// Which.
    pub range: Range,
    /// The attempt they came with.
    pub attempt: u32,
    /// How it went.
    pub how: How,
}

/// Messages that are done, by how, since the group was opened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counts {
    /// Handed out.
    pub delivered: u64,
    /// Handed out for the second time or more.
    pub redelivered: u64,
    /// Acked.
    pub acked: u64,
    /// Locks that ran out.
    pub locks_lost: u64,
    /// Done without an ack, by [`Reason`] in the order of [`Reason::ALL`].
    pub dropped: [u64; Reason::ALL.len()],
}

/// Where a group stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupStats {
    /// Looked at and ready to go out.
    pub available: u64,
    /// Out with consumers.
    pub in_flight: u64,
    /// Waiting for a time.
    pub waiting: u64,
    /// On their way to the dead-letter stream.
    pub dying: u64,
}

#[derive(Clone, Copy, Debug)]
struct Slot {
    record: Record,
    size: u32,
    /// Whom it is out with, as an index of [`Group::seats`].
    owner: u32,
    /// When its lock runs out.
    until: Instant,
    /// Its lane, or 0 where there are none.
    key: u64,
    expires_ms: i64,
}

impl Slot {
    const DONE: Self = Self {
        record: Record {
            state: State::Done,
            attempt: 0,
            returned: 0,
        },
        size: 0,
        owner: NOBODY,
        until: Instant::ZERO,
        key: 0,
        expires_ms: 0,
    };

    const fn is_available(&self) -> bool {
        matches!(self.record.state, State::Available { .. })
    }

    /// Whether the journal has nothing of it.
    const fn is_fresh(&self) -> bool {
        self.is_available() && self.record.attempt == 0
    }
}

/// A message kept on its own.
#[derive(Debug)]
struct Stray {
    slot: Slot,
    /// While it waits.
    due: Instant,
    due_ms: i64,
    /// While it is dying.
    reason: Option<Reason>,
    text: Option<Box<str>>,
}

/// An attached consumer, or one that left with messages out.
#[derive(Clone, Copy, Debug)]
struct Seat {
    consumer: Consumer,
    out: u32,
    out_bytes: u64,
    pace: Pace,
    gone: bool,
    /// Whether the seat is in [`Group::free_seats`].
    free: bool,
    /// Whether it is in [`Group::hungry`].
    queued: bool,
}

/// Messages locked together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Lock {
    until: Instant,
    base: u64,
    last: u64,
}

/// One subscription on one partition.
#[derive(Debug)]
pub struct Group {
    config: GroupConfig,
    /// The offset of the window's first slot.
    start: u64,
    window: VecDeque<Slot>,
    /// Everything below, in the window or before it, was handed out once, is
    /// done, or is a stray: what the journal calls the start.
    fresh: u64,
    /// The start the journal has.
    written: u64,
    strays: BTreeMap<u64, Stray>,
    /// Offsets past the start that the journal had settled or made strays.
    known: VecDeque<Range>,
    due: BTreeSet<(Instant, u64)>,
    /// When the time to live of each message that is available or waits
    /// ends, in Unix milliseconds. Those without one are not here.
    lives: BTreeSet<(i64, u64)>,
    /// Whether any message had one. Most groups see none, and then nothing
    /// has to look for it.
    timed: bool,
    /// Dying messages whose copy nobody took on.
    unburied: BTreeSet<u64>,
    dying: usize,
    /// Shared mode: no slot of the window below it is available.
    hint: u64,
    /// Shared mode: the strays that are available.
    ready: BTreeSet<u64>,
    /// The ordered modes, which use neither of those.
    lanes: Lanes,
    available: usize,
    in_flight: u32,
    brake: Brake,
    locks: BinaryHeap<Reverse<Lock>>,
    seats: Vec<Seat>,
    free_seats: Vec<u32>,
    /// Attached consumers, the longest attached first.
    attached: VecDeque<u32>,
    /// Consumers with room, in the order of their turns.
    hungry: VecDeque<u32>,
    /// When to look at consumers that wait to have more of it done.
    review: Option<Instant>,
    changes: Vec<Change>,
    counts: Counts,
    random: u64,
    scratch: Vec<u64>,
    held: Vec<u64>,
}

impl Group {
    /// A group that begins at `start`. `seed` draws the jitter of its
    /// backoffs.
    #[must_use]
    pub fn new(config: GroupConfig, start: u64, seed: u64) -> Self {
        Self {
            config,
            start,
            window: VecDeque::new(),
            fresh: start,
            written: start,
            strays: BTreeMap::new(),
            known: VecDeque::new(),
            due: BTreeSet::new(),
            lives: BTreeSet::new(),
            timed: false,
            unburied: BTreeSet::new(),
            dying: 0,
            hint: start,
            ready: BTreeSet::new(),
            lanes: Lanes::default(),
            available: 0,
            in_flight: 0,
            brake: Brake::default(),
            locks: BinaryHeap::new(),
            seats: Vec::new(),
            free_seats: Vec::new(),
            attached: VecDeque::new(),
            hungry: VecDeque::new(),
            review: None,
            changes: Vec::new(),
            counts: Counts::default(),
            random: seed,
            scratch: Vec::new(),
            held: Vec::new(),
        }
    }

    /// The group as its journal has it, after a restart: every lock is gone.
    /// What that changed has to be written, best as a
    /// [snapshot](Self::snapshot).
    #[must_use]
    pub fn restore(
        config: GroupConfig,
        image: Image,
        seed: u64,
        now: Instant,
        wall_ms: i64,
    ) -> Self {
        let start = image.start();
        let mut group = Self::new(config, start, seed);
        let mut behind = BTreeSet::new();
        let mut known = Vec::new();
        for (offset, entry) in image.into_entries() {
            if offset >= start {
                Range::collect(&mut known, offset);
            }
            if entry.record.state != State::Done {
                group.restore_one(offset, entry, now, wall_ms, &mut behind);
            }
        }
        group.known = known.into();
        group
    }

    fn restore_one(
        &mut self,
        offset: u64,
        entry: Entry,
        now: Instant,
        wall_ms: i64,
        behind: &mut BTreeSet<u64>,
    ) {
        self.timed |= entry.expires_ms != 0;
        let mut slot = Slot {
            record: entry.record,
            key: self.lane_of(entry.key, offset),
            expires_ms: entry.expires_ms,
            ..Slot::DONE
        };
        let ordered = self.config.mode.is_ordered();
        let entry_reason = entry.reason;
        let mut reason = entry_reason;
        if slot.record.state == State::Acquired {
            // Only the front of a lane can still be settled.
            if ordered && behind.contains(&slot.key) {
                slot.record.take_back();
            } else if slot.record.lose_lock(self.config.max_deliveries) == Outcome::Dying {
                reason = Some(Reason::MaxDeliveries);
            }
        }
        // Out of deliveries only as the node stopped: nobody wrote it down.
        let drops = reason != entry_reason && !self.config.dead_letter;
        let (key, state) = (slot.key, slot.record.state);
        let due = now.saturating_add(until(entry.due_ms, wall_ms));
        self.strays.insert(
            offset,
            Stray {
                slot,
                due,
                due_ms: entry.due_ms,
                reason,
                text: entry.text,
            },
        );
        if drops {
            self.bury(offset, Reason::MaxDeliveries, None);
            return;
        }
        if state == State::Dying {
            self.dying += 1;
            self.unburied.insert(offset);
            return;
        }
        if ordered {
            behind.insert(key);
            // One past the start joins its lane when the window gets there:
            // there may be earlier ones that the journal does not know.
            if offset < self.start {
                self.lanes.add(key, offset);
            }
        }
        if state == State::Waiting {
            self.due.insert((due, offset));
            self.note_life(offset);
            self.relist(key);
        } else {
            self.make_available(offset, key);
        }
    }

    /// What the operator set.
    #[must_use]
    pub const fn config(&self) -> &GroupConfig {
        &self.config
    }

    /// Changes what the operator set. The mode never changes.
    pub fn set_config(&mut self, config: GroupConfig) {
        debug_assert_eq!(config.mode, self.config.mode, "the mode never changes");
        if config.pause_at_failures != self.config.pause_at_failures
            || config.paused != self.config.paused
        {
            // Whoever changes these has looked at what went wrong.
            self.brake = Brake::default();
        }
        self.config = config;
        for at in 0..self.attached.len() {
            self.feed(self.attached[at]);
        }
    }

    /// Until when the group hands nothing out, because too many deliveries
    /// failed.
    #[must_use]
    pub const fn rests_until(&self) -> Option<Instant> {
        self.brake.rests_until()
    }

    /// Whether nothing is handed out, whatever room the consumers have.
    #[must_use]
    pub const fn is_paused(&self) -> bool {
        self.config.paused || self.brake.rests_until().is_some()
    }

    /// How many messages may be out at once for now.
    fn most_out(&self) -> u32 {
        self.brake.limit(self.config.max_in_flight)
    }

    /// Notes how a delivery ended.
    fn judge(&mut self, failed: bool, now: Instant) {
        if self.config.pause_at_failures > 0 {
            self.brake.note(failed, self.config.pause_at_failures, now);
        }
    }

    /// Where the group looks next: it knows every message below.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.start + self.window.len() as u64
    }

    /// The oldest message that is not done, or where the next will be. The
    /// log below it is of no use to the group.
    #[must_use]
    pub fn oldest(&self) -> u64 {
        let stray = self.strays.keys().next().copied();
        stray.map_or(self.start, |stray| stray.min(self.start))
    }

    /// Messages behind the window that are not done, each kept on its own.
    #[must_use]
    pub fn strays(&self) -> usize {
        self.strays.len()
    }

    /// Where the group stands.
    #[must_use]
    pub fn stats(&self) -> GroupStats {
        GroupStats {
            available: self.available as u64,
            in_flight: self.in_flight.into(),
            waiting: self.due.len() as u64,
            dying: self.dying as u64,
        }
    }

    /// What became of its messages since it was opened.
    #[must_use]
    pub const fn counts(&self) -> &Counts {
        &self.counts
    }

    /// Consumers attached.
    #[must_use]
    pub fn consumers(&self) -> usize {
        self.attached.len()
    }

    /// Messages out with a consumer.
    #[must_use]
    pub fn out_with(&self, consumer: u64) -> u32 {
        self.seat_of(consumer)
            .map_or(0, |seat| self.seats[seat as usize].out)
    }

    /// Whether a message is out with somebody for the `attempt`th time.
    #[must_use]
    pub fn is_out(&self, offset: u64, attempt: u32) -> bool {
        self.slot(offset).is_some_and(|slot| {
            slot.record.state == State::Acquired && slot.record.attempt == attempt
        })
    }

    // ---- consumers ----

    /// An attached consumer.
    #[must_use]
    pub fn consumer(&self, id: u64) -> Option<Consumer> {
        self.seat_of(id).map(|at| self.seats[at as usize].consumer)
    }

    /// Whether the consumer would get messages now if it could hold more: it
    /// does not stand by while another gets them.
    #[must_use]
    pub fn is_full(&self, consumer: u64) -> bool {
        self.seat_of(consumer)
            .is_some_and(|at| self.is_active(at) && self.room(at) == 0)
    }

    /// How many more messages the consumers have room for, whichever messages
    /// these are: with an order to keep, one may have to wait for a consumer
    /// that has none, so this is 0 then.
    #[must_use]
    pub fn room_left(&self) -> u64 {
        if self.config.mode.is_ordered() {
            return 0;
        }
        self.hungry.iter().map(|&at| u64::from(self.room(at))).sum()
    }

    /// Adds a consumer.
    ///
    /// # Errors
    ///
    /// If the subscription takes no more.
    pub fn attach(&mut self, consumer: Consumer) -> Result<(), AttachError> {
        let attached = u32::try_from(self.attached.len()).unwrap_or(u32::MAX);
        if self.config.mode == super::Mode::Exclusive && attached > 0 {
            return Err(AttachError::InUse);
        }
        let max = self.config.max_consumers;
        if max != 0 && attached >= max {
            return Err(AttachError::TooMany { max });
        }
        let seat = Seat {
            consumer,
            out: 0,
            out_bytes: 0,
            pace: Pace::default(),
            gone: false,
            free: false,
            queued: false,
        };
        let at = if let Some(at) = self.free_seats.pop() {
            self.seats[at as usize] = seat;
            at
        } else {
            self.seats.push(seat);
            u32::try_from(self.seats.len() - 1).unwrap_or(NOBODY)
        };
        self.attached.push_back(at);
        if self.room(at) > 0 {
            // Consumers attach to all partitions in much the same order. With
            // the same turns everywhere, each would get the next message of
            // every partition at once.
            let turns = self.hungry.len() as u64 + 1;
            let turn = usize::try_from(self.draw() % turns).unwrap_or(0);
            self.hungry.insert(turn, at);
            self.seats[at as usize].queued = true;
        }
        Ok(())
    }

    /// Changes what a consumer can hold.
    pub fn set_capacity(&mut self, consumer: u64, records: u32, bytes: u64) {
        if let Some(at) = self.seat_of(consumer) {
            let seat = &mut self.seats[at as usize];
            seat.consumer.records = records;
            seat.consumer.bytes = bytes;
            self.feed(at);
        }
    }

    /// A consumer leaves. What it has out goes to others at once if it
    /// `releases` it, and otherwise when its locks run out, since it may
    /// still be at work.
    pub fn detach(&mut self, consumer: u64, releases: bool) {
        let Some(at) = self.seat_of(consumer) else {
            return;
        };
        self.attached.retain(|&seat| seat != at);
        self.seats[at as usize].gone = true;
        if releases && self.seats[at as usize].out > 0 {
            let held: Vec<(u64, u32)> = self
                .each_slot()
                .filter(|(_, slot)| slot.record.state == State::Acquired && slot.owner == at)
                .map(|(offset, slot)| (offset, slot.record.attempt))
                .collect();
            // The last first, so that none is taken back by one before it.
            for (offset, attempt) in held.into_iter().rev() {
                self.settle_one(offset, attempt, &How::Release, Instant::ZERO, 0);
            }
        }
        self.vacate(at);
    }

    /// Frees the seat of a consumer that is gone and has nothing out.
    fn vacate(&mut self, at: u32) {
        let seat = &mut self.seats[at as usize];
        if seat.gone && seat.out == 0 && !seat.queued && !seat.free {
            seat.free = true;
            self.free_seats.push(at);
        }
    }

    fn seat_of(&self, consumer: u64) -> Option<u32> {
        self.attached
            .iter()
            .copied()
            .find(|&at| self.seats[at as usize].consumer.id == consumer)
    }

    /// How many more messages the consumer can take, if any.
    fn room(&self, at: u32) -> u32 {
        let seat = &self.seats[at as usize];
        if seat.gone || seat.out_bytes >= seat.consumer.bytes {
            return 0;
        }
        seat.consumer
            .records
            .min(self.config.max_in_flight_per_consumer)
            .saturating_sub(seat.out)
    }

    /// Gives the consumer a turn if it has room, and enough of it to be worth
    /// a push.
    fn feed(&mut self, at: u32) {
        let room = self.room(at);
        let seat = &mut self.seats[at as usize];
        if seat.queued || room == 0 {
            return;
        }
        if seat
            .pace
            .waits_for_room(room, seat.consumer.records, seat.out)
        {
            let until = seat.pace.review_at();
            self.review = Some(self.review.map_or(until, |at| at.min(until)));
        } else {
            seat.queued = true;
            self.hungry.push_back(at);
        }
    }

    /// Gives a turn to the consumers that wait for more room and take longer
    /// for it than one that is quick.
    fn review(&mut self, now: Instant) {
        if self.review.is_none_or(|at| at > now) {
            return;
        }
        self.review = None;
        for n in 0..self.attached.len() {
            let at = self.attached[n];
            let seat = &mut self.seats[at as usize];
            if !seat.queued && seat.pace.review_at() <= now {
                seat.pace.slow();
            }
            self.feed(at);
        }
    }

    /// Whether the consumer may get messages at all: where one is active,
    /// the others stand by.
    fn is_active(&self, at: u32) -> bool {
        !self.config.mode.has_one_active() || self.attached.front() == Some(&at)
    }

    // ---- looking at the log ----

    /// The offset the group wants to hear about next, if it can use more
    /// messages than it knows.
    #[must_use]
    pub fn wants(&self) -> Option<u64> {
        let config = &self.config;
        let idle = !config.paused
            && self.in_flight < self.most_out()
            && (self.window.len() < config.max_window()
                || self.strays.len() < config.max_strays as usize)
            && self
                .hungry
                .iter()
                .any(|&at| self.is_active(at) && self.room(at) > 0);
        let useful = if config.mode.has_one_active() {
            // The rest of the lane is of no use while its front waits.
            self.lanes.is_spent(0)
        } else if config.mode.is_ordered() {
            // The lanes with something to give may all belong to others.
            self.hungry
                .iter()
                .any(|&at| self.room(at) > 0 && self.lanes.next_for(at).is_none())
        } else {
            self.available == 0
        };
        (idle && useful).then(|| self.end())
    }

    /// How many more messages the group has room to know though nobody takes
    /// them, for a log that may have some whose time to live ends: it has to
    /// know them to end them in time. Behind a window full of messages that
    /// stay, one goes when its turn comes.
    #[must_use]
    pub fn watches(&self) -> usize {
        let most = self.config.max_window();
        if self.window.len() >= most && self.strays.len() >= self.config.max_strays as usize {
            return 0;
        }
        most.saturating_sub(self.available + self.due.len())
    }

    /// How many offsets past the end the journal had settled already.
    #[must_use]
    pub fn settled_ahead(&self) -> u64 {
        let count = |range: &Range| range.last - range.base + 1;
        self.known.iter().map(count).sum()
    }

    /// How many messages the group should know that are ready to go out: as
    /// many as its consumers have room for, and some more, so that the log
    /// is not read again for each.
    #[must_use]
    pub fn appetite(&self) -> usize {
        const AHEAD: usize = 256;
        let most = self.most_out().saturating_sub(self.in_flight) as usize;
        let mut room = 0;
        for &at in &self.hungry {
            if room >= most {
                break;
            }
            if self.is_active(at) {
                room += self.room(at) as usize;
            }
        }
        room.clamp(AHEAD.min(most), most)
    }

    /// Whether to tell the group about one more message that is at hand,
    /// with the [`appetite`](Self::appetite) it had.
    #[must_use]
    pub fn takes_more(&self, appetite: usize) -> bool {
        self.available < appetite && self.window.len() < self.config.max_window()
            || self.wants().is_some()
    }

    /// Tells the group what the log holds at `offset`: a message, or `None`
    /// for one that is not for it. Offsets it was not told about are not in
    /// the log. An offset it knows is ignored.
    pub fn load(&mut self, offset: u64, meta: Option<&Meta>, now: Instant, wall_ms: i64) {
        if offset < self.end() {
            return;
        }
        self.skip_to(offset);
        while self.known.front().is_some_and(|range| range.last < offset) {
            self.known.pop_front();
        }
        let known = self.known.front().is_some_and(|range| range.base <= offset);
        let Some(meta) = meta.filter(|_| !known) else {
            self.window.push_back(Slot::DONE);
            self.slide();
            if let Some(stray) = self.strays.get(&offset)
                && stray.slot.record.state != State::Dying
                && self.config.mode.is_ordered()
            {
                let key = stray.slot.key;
                self.lanes.add(key, offset);
                self.relist(key);
            }
            return;
        };
        let key = self.lane_of(meta.key.unwrap_or(0), offset);
        self.timed |= meta.expires_at_ms != 0;
        self.window.push_back(Slot {
            record: Record::NEW,
            size: meta.size,
            key,
            expires_ms: meta.expires_at_ms,
            ..Slot::DONE
        });
        if self.config.mode.is_ordered() {
            self.lanes.add(key, offset);
        }
        if meta.deliver_at_ms > wall_ms {
            let due_ms = meta
                .deliver_at_ms
                .min(wall_ms.saturating_add(millis(MAX_DELAY)));
            self.wait(offset, due_ms, now, wall_ms);
            self.note_put_back(offset, false, due_ms);
            self.relist(key);
        } else {
            self.make_available(offset, key);
        }
        if self.window.len() > self.config.max_window() {
            self.make_way();
        }
    }

    /// Says that the log holds nothing below `offset` that the group was not
    /// told about.
    pub fn skip_to(&mut self, offset: u64) {
        if self.window.is_empty() {
            self.start = self.start.max(offset);
            self.fresh = self.fresh.max(self.start);
            self.hint = self.start;
        }
        while self.end() < offset {
            self.window.push_back(Slot::DONE);
        }
    }

    /// Retention removed the log below `offset`: the messages there are lost
    /// to the group. Returns how many.
    pub fn remove_below(&mut self, offset: u64) -> u64 {
        self.drop_below(offset, Reason::Removed)
    }

    /// Drops every message below `offset`, whether it waits, is out or was
    /// never looked at. Returns how many.
    pub fn purge_below(&mut self, offset: u64) -> u64 {
        self.drop_below(offset, Reason::Purged)
    }

    fn drop_below(&mut self, offset: u64, reason: Reason) -> u64 {
        let unseen = offset.saturating_sub(self.end());
        let mut gone: Vec<u64> = self.strays.range(..offset).map(|(&at, _)| at).collect();
        gone.extend((self.start..offset.min(self.end())).filter(|&at| {
            self.slot(at)
                .is_some_and(|slot| slot.record.state != State::Done)
        }));
        for &at in &gone {
            self.drop_one(at, reason);
        }
        self.skip_to(offset);
        self.counts.dropped[reason as usize] += unseen;
        gone.len() as u64 + unseen
    }

    /// The log cannot give these messages back: they are lost to the group,
    /// whether it knew them or not, unless they are done. Returns how many.
    pub fn remove(&mut self, range: Range) -> u64 {
        let mut gone: Vec<u64> = self
            .strays
            .range(range.base..=range.last)
            .map(|(&at, _)| at)
            .collect();
        let end = self.end().min(range.last.saturating_add(1));
        gone.extend((range.base.max(self.start)..end).filter(|&at| {
            self.window_slot(at)
                .is_some_and(|slot| slot.record.state != State::Done)
        }));
        for &at in &gone {
            self.drop_one(at, Reason::Removed);
        }
        let unseen = range
            .last
            .saturating_add(1)
            .saturating_sub(self.end().max(range.base));
        self.skip_to(range.last.saturating_add(1));
        self.counts.dropped[Reason::Removed as usize] += unseen;
        gone.len() as u64 + unseen
    }

    // ---- handing out ----

    /// Hands out what it can, at most `max` messages, and says what went to
    /// whom. None of it may leave the node before the changes are durable.
    pub fn fill(&mut self, now: Instant, wall_ms: i64, handed: &mut Vec<Handed>) {
        if self.config.paused {
            return;
        }
        // Turns in a row that brought nothing.
        let mut idle = 0;
        while idle < self.hungry.len() && self.in_flight < self.most_out() {
            let Some(at) = self.hungry.pop_front() else {
                break;
            };
            self.seats[at as usize].queued = false;
            let room = self.room(at);
            if room == 0 {
                self.vacate(at);
                continue;
            }
            // While others wait for their turn, only an even share, or a few
            // that the consumer handles side by side.
            let share = self.available / (self.hungry.len() + 1);
            let share = u32::try_from(share).unwrap_or(u32::MAX);
            let seat = &self.seats[at as usize];
            let out = seat.out;
            let at_once = seat.pace.at_once(seat.consumer.records, out);
            let turn = share.max(at_once).clamp(1, room);
            let given = if self.is_active(at) {
                self.serve(at, turn, now, wall_ms, handed)
            } else {
                0
            };
            self.seats[at as usize].pace.gave(given, out, now);
            idle = if given == 0 { idle + 1 } else { 0 };
            self.feed(at);
        }
    }

    /// Hands up to `turn` messages to the consumer and returns how many.
    fn serve(
        &mut self,
        at: u32,
        turn: u32,
        now: Instant,
        wall_ms: i64,
        handed: &mut Vec<Handed>,
    ) -> u32 {
        let seat = self.seats[at as usize].consumer;
        let duration = seat.lock.clamp(self.config.lock_min, self.config.lock_max);
        let until = now.saturating_add(duration);
        let first = handed.len();
        let mut lock: Option<Lock> = None;
        let mut given = 0;
        while given < turn && self.in_flight < self.most_out() && self.room(at) > 0 {
            let Some(offset) = self.next_for(at) else {
                break;
            };
            let Some(slot) = self.slot(offset).copied() else {
                break;
            };
            if slot.expires_ms != 0 && slot.expires_ms <= wall_ms {
                self.expire(offset);
                continue;
            }
            let (attempt, deliveries) = self.hand(offset, at, until);
            given += 1;
            match &mut lock {
                Some(lock) if lock.last + 1 == offset => lock.last = offset,
                lock => {
                    if let Some(full) = lock.replace(Lock {
                        until,
                        base: offset,
                        last: offset,
                    }) {
                        self.locks.push(Reverse(full));
                    }
                }
            }
            let joined = handed[first..].last_mut().is_some_and(|run| {
                (run.attempt, run.deliveries) == (attempt, deliveries) && run.range.extend(offset)
            });
            if !joined {
                handed.push(Handed {
                    consumer: seat.id,
                    range: Range::one(offset),
                    attempt,
                    deliveries,
                    lock: duration,
                });
            }
        }
        if let Some(lock) = lock {
            self.locks.push(Reverse(lock));
            self.prune_locks();
        }
        given
    }

    /// The oldest message the consumer may have now.
    fn next_for(&mut self, at: u32) -> Option<u64> {
        if self.config.mode.is_ordered() {
            return self.lanes.next_for(at);
        }
        if self.available == 0 {
            return None;
        }
        if self.available > self.ready.len() {
            self.hint = self.hint.max(self.start);
            let from = usize::try_from(self.hint - self.start).unwrap_or(usize::MAX);
            let ahead = self
                .window
                .range(from.min(self.window.len())..)
                .take_while(|slot| !slot.is_available())
                .count();
            self.hint += ahead as u64;
            debug_assert!(self.hint < self.end(), "one is available");
            let stray = self.ready.first().copied();
            return Some(stray.map_or(self.hint, |stray| stray.min(self.hint)));
        }
        self.ready.first().copied()
    }

    fn hand(&mut self, offset: u64, at: u32, until: Instant) -> (u32, u32) {
        self.note_about(offset);
        self.leave_available(offset);
        let Some(slot) = self.slot_mut(offset) else {
            unreachable!("the message was just found")
        };
        let attempt = slot.record.acquire();
        let deliveries = slot.record.deliveries();
        slot.owner = at;
        slot.until = until;
        let (size, key) = (slot.size, slot.key);
        if self.config.mode.is_ordered() {
            self.lanes.hand(key, at);
            self.relist(key);
        }
        let seat = &mut self.seats[at as usize];
        seat.out += 1;
        seat.out_bytes += u64::from(size);
        self.in_flight += 1;
        self.counts.delivered += 1;
        self.counts.redelivered += u64::from(attempt > 1);
        self.note(Change::Acquire(Range::one(offset)));
        (attempt, deliveries)
    }

    // ---- settling ----

    /// Settles messages. Those that somebody else got since, or that are
    /// settled already, go to `refused`.
    pub fn settle(
        &mut self,
        settlement: &Settlement,
        now: Instant,
        wall_ms: i64,
        refused: &mut Vec<Range>,
    ) {
        let Settlement {
            range,
            attempt,
            how,
        } = settlement;
        if *how == How::AckThrough {
            if !self.ack_through(range.last, *attempt, now, wall_ms) {
                refused.push(*range);
            }
            return;
        }
        if range.base > range.last {
            return;
        }
        // Whatever a client says, only the messages the group holds are
        // looked at, which are few.
        let mut held = core::mem::take(&mut self.held);
        held.extend(
            self.strays
                .range(range.base..=range.last)
                .map(|(&at, _)| at),
        );
        let from = range.base.max(self.start);
        let end = self.end().min(range.last.saturating_add(1));
        let strays = held.len();
        held.extend((from..end).filter(|&at| self.window_slot(at).is_some()));
        if strays > 0 {
            held.sort_unstable();
        }
        let mut next = Some(range.base);
        for offset in held.drain(..) {
            if self.settle_one(offset, *attempt, how, now, wall_ms) {
                if let Some(base) = next.filter(|&base| base < offset) {
                    let last = offset - 1;
                    refused.push(Range { base, last });
                }
                next = offset.checked_add(1);
            }
        }
        self.held = held;
        if let Some(base) = next.filter(|&base| base <= range.last) {
            refused.push(Range {
                base,
                last: range.last,
            });
        }
    }

    fn ack_through(&mut self, last: u64, attempt: u32, now: Instant, wall_ms: i64) -> bool {
        let open = self
            .slot(last)
            .is_some_and(|slot| slot.record.is_open(attempt));
        if !open || !self.config.mode.has_one_active() {
            return false;
        }
        let mut through = core::mem::take(&mut self.scratch);
        self.lanes.out_through(0, last, &mut through);
        if through.last() != Some(&last) {
            through.push(last);
        }
        for offset in through.drain(..) {
            let attempt = self.slot(offset).map_or(0, |slot| slot.record.attempt);
            self.settle_one(offset, attempt, &How::Ack, now, wall_ms);
        }
        self.scratch = through;
        true
    }

    /// Settles one message and returns whether the attempt was still open.
    fn settle_one(
        &mut self,
        offset: u64,
        attempt: u32,
        how: &How,
        now: Instant,
        wall_ms: i64,
    ) -> bool {
        let max = self.config.max_deliveries;
        let Some(slot) = self.slot_mut(offset) else {
            return false;
        };
        if !slot.record.is_open(attempt) {
            return false;
        }
        let was_out = slot.record.state == State::Acquired;
        let (settle, wait) = match how {
            How::Ack | How::AckThrough => (Settle::Ack, None),
            How::Nack(wait) => (Settle::Nack, *wait),
            How::Release => (Settle::Release, None),
            How::Reject(_) => (Settle::Reject, None),
            How::Touch(lock) => {
                let lock = *lock;
                return was_out && self.touch(offset, lock, now);
            }
        };
        let deliveries = slot.record.deliveries();
        let (key, owner) = (slot.key, slot.owner);
        if settle != Settle::Release {
            self.judge(settle != Settle::Ack, now);
        }
        if was_out {
            let pace = &mut self.seats[owner as usize].pace;
            match settle {
                Settle::Ack => pace.acked(now),
                _ => pace.slow(),
            }
            self.give_back(offset);
        } else {
            self.leave_available(offset);
        }
        let Some(slot) = self.slot_mut(offset) else {
            return false;
        };
        match slot.record.settle(settle, max) {
            Outcome::Done => {
                self.counts.acked += 1;
                self.finish(offset, key);
                self.note(Change::Ack(Range::one(offset)));
            }
            Outcome::Again => {
                self.note_put_back(offset, true, 0);
                self.take_back_after(key, offset);
                self.make_available(offset, key);
            }
            Outcome::Backoff => {
                let random = self.draw();
                let wait = wait
                    .unwrap_or_else(|| self.config.retry.delay(deliveries, random))
                    .min(MAX_DELAY);
                self.take_back_after(key, offset);
                if wait.is_zero() {
                    if let Some(slot) = self.slot_mut(offset) {
                        slot.record.state = State::Available { open: false };
                    }
                    self.note_put_back(offset, false, 0);
                    self.make_available(offset, key);
                } else {
                    let due_ms = wall_ms.saturating_add(millis(wait));
                    self.wait(offset, due_ms, now, wall_ms);
                    self.note_put_back(offset, false, due_ms);
                    self.relist(key);
                }
            }
            Outcome::Dying => {
                let (reason, text) = match how {
                    How::Reject(text) => (Reason::Rejected, text.clone()),
                    _ => (Reason::MaxDeliveries, None),
                };
                self.bury(offset, reason, text);
            }
        }
        true
    }

    fn touch(&mut self, offset: u64, lock: Option<Duration>, now: Instant) -> bool {
        let Some(slot) = self.slot(offset) else {
            return false;
        };
        let asked = lock.unwrap_or(self.seats[slot.owner as usize].consumer.lock);
        let until = now.saturating_add(asked.clamp(self.config.lock_min, self.config.lock_max));
        if let Some(slot) = self.slot_mut(offset) {
            slot.until = until;
        }
        self.locks.push(Reverse(Lock {
            until,
            base: offset,
            last: offset,
        }));
        self.prune_locks();
        true
    }

    /// Forgets the locks of messages that were settled or touched since,
    /// once they are more than the others.
    fn prune_locks(&mut self) {
        if self.locks.len() > 64 + 2 * self.in_flight as usize {
            let mut locks = core::mem::take(&mut self.locks);
            locks.retain(|Reverse(lock)| {
                (lock.base..=lock.last).any(|at| self.is_locked(at, lock.until))
            });
            self.locks = locks;
        }
    }

    fn is_locked(&self, offset: u64, until: Instant) -> bool {
        self.slot(offset)
            .is_some_and(|slot| slot.record.state == State::Acquired && slot.until == until)
    }

    // ---- time ----

    /// Ends the locks, the waits and the times to live that are over, of which
    /// the last are bounded: with many at once,
    /// [`next_deadline`](Self::next_deadline) is now.
    pub fn tick(&mut self, now: Instant, wall_ms: i64) {
        self.brake.tick(now);
        self.review(now);
        while let Some(&Reverse(lock)) = self.locks.peek()
            && lock.until <= now
        {
            self.locks.pop();
            for offset in lock.base..=lock.last {
                if self.is_locked(offset, lock.until) {
                    self.lose_lock(offset, now);
                }
            }
        }
        while let Some(&(due, offset)) = self.due.first()
            && due <= now
        {
            self.due.pop_first();
            if let Some(stray) = self.strays.get_mut(&offset) {
                stray.slot.record.state = State::Available { open: false };
                let key = stray.slot.key;
                self.make_available(offset, key);
            }
        }
        for _ in 0..EXPIRE_AT_ONCE {
            let Some(offset) = self.next_expiry().filter(|&(ends, _)| ends <= wall_ms) else {
                break;
            };
            self.expire(offset.1);
        }
    }

    /// The message whose time to live ends next, and when it does, unless so
    /// many wait for the dead-letter stream that this has to wait for them.
    fn next_expiry(&self) -> Option<(i64, u64)> {
        let keeps = self.config.dead_letter && self.config.dead_letter_expired;
        let next = self.lives.first().copied()?;
        (!keeps || self.dying < EXPIRE_AT_ONCE).then_some(next)
    }

    /// When [`tick`](Self::tick) has something to do next.
    #[must_use]
    pub fn next_deadline(&self, now: Instant, wall_ms: i64) -> Option<Instant> {
        let lock = self.locks.peek().map(|&Reverse(lock)| lock.until);
        let due = self.due.first().map(|&(due, _)| due);
        let ends = self
            .next_expiry()
            .map(|(ends_ms, _)| now.saturating_add(until(ends_ms, wall_ms)));
        [lock, due, ends, self.rests_until(), self.review]
            .into_iter()
            .flatten()
            .min()
    }

    fn lose_lock(&mut self, offset: u64, now: Instant) {
        self.judge(true, now);
        self.counts.locks_lost += 1;
        self.give_back(offset);
        let max = self.config.max_deliveries;
        let Some(slot) = self.slot_mut(offset) else {
            return;
        };
        let key = slot.key;
        if slot.record.lose_lock(max) == Outcome::Dying {
            self.bury(offset, Reason::MaxDeliveries, None);
        } else {
            // The journal still has it out, which reads the same.
            self.take_back_after(key, offset);
            self.make_available(offset, key);
        }
    }

    // ---- dead letters ----

    /// The next dying message to copy to the dead-letter stream, of which
    /// [`burial`](Self::burial) says more. It is the caller's until
    /// [`buried`](Self::buried) or [`bury_again`](Self::bury_again), and the
    /// changes have to be durable before the copy is made.
    pub fn next_burial(&mut self) -> Option<u64> {
        self.unburied.pop_first()
    }

    /// What [`next_burial`](Self::next_burial) gives next.
    #[must_use]
    pub fn first_burial(&self) -> Option<u64> {
        self.unburied.first().copied()
    }

    /// Whether dying messages wait to be copied.
    #[must_use]
    pub fn has_burials(&self) -> bool {
        !self.unburied.is_empty()
    }

    /// The copy of a dying message is durable.
    pub fn buried(&mut self, offset: u64) {
        let reason = self
            .strays
            .get(&offset)
            .filter(|stray| stray.slot.record.state == State::Dying)
            .and_then(|stray| stray.reason);
        if let Some(reason) = reason {
            self.drop_one(offset, reason);
        }
    }

    /// A dying message that [`next_burial`](Self::next_burial) gave out and
    /// that was not [`buried`](Self::buried) yet: its deliveries, why it is
    /// dying, and what the consumer said.
    #[must_use]
    pub fn burial(&self, offset: u64) -> Option<(u32, Reason, Option<&str>)> {
        let stray = self.strays.get(&offset)?;
        (stray.slot.record.state == State::Dying).then(|| {
            (
                stray.slot.record.deliveries(),
                stray.reason.unwrap_or(Reason::MaxDeliveries),
                stray.text.as_deref(),
            )
        })
    }

    /// The copy failed and has to be made again.
    pub fn bury_again(&mut self, offset: u64) {
        if self
            .strays
            .get(&offset)
            .is_some_and(|stray| stray.slot.record.state == State::Dying)
        {
            self.unburied.insert(offset);
        }
    }

    // ---- the journal ----

    /// Whether anything has to be written.
    #[must_use]
    pub fn has_changes(&self) -> bool {
        !self.changes.is_empty() || self.fresh_end() != self.written
    }

    /// Writes what happened since the last time.
    pub fn write_changes(&mut self, writer: &mut Writer<'_>) {
        self.fresh = self.fresh_end();
        if self.fresh != self.written {
            self.changes.push(Change::Start(self.fresh));
            self.written = self.fresh;
        }
        for change in self.changes.drain(..) {
            writer.change(&change);
        }
    }

    /// Writes the group as it stands, and forgets the changes that led here.
    pub fn snapshot(&mut self, writer: &mut Writer<'_>) {
        self.changes.clear();
        self.fresh = self.fresh_end();
        self.written = self.fresh;
        writer.change(&Change::Create { start: self.fresh });
        let strays = self
            .strays
            .iter()
            .map(|(&offset, stray)| (offset, entry_of(&stray.slot, Some(stray))));
        let skipped = usize::try_from(self.fresh - self.start).unwrap_or(usize::MAX);
        let window = (self.start..)
            .zip(&self.window)
            .enumerate()
            .filter(|(at, (offset, slot))| {
                // A stray's slot says that it is done.
                !slot.is_fresh()
                    && (slot.record.state != State::Done
                        || (*at >= skipped && !self.strays.contains_key(offset)))
            })
            .map(|(_, (offset, slot))| (offset, entry_of(slot, None)));
        // Until the log is read again, what the journal knew past the window
        // still counts.
        let end = self.end();
        let known = self
            .known
            .iter()
            .flat_map(|range| range.base.max(end)..=range.last)
            .filter(|offset| !self.strays.contains_key(offset))
            .map(|offset| (offset, entry_of(&Slot::DONE, None)));
        let mut run: Option<Change> = None;
        for (offset, entry) in strays.chain(window).chain(known) {
            let next = Change::Message {
                range: Range::one(offset),
                entry,
            };
            if !run.as_mut().is_some_and(|run| run.absorb(&next))
                && let Some(full) = run.replace(next)
            {
                writer.change(&full);
            }
        }
        if let Some(run) = run {
            writer.change(&run);
        }
    }

    /// The first message of the window that the journal has to be told of.
    fn fresh_end(&self) -> u64 {
        let from = self.fresh.max(self.start);
        let at = usize::try_from(from - self.start).unwrap_or(usize::MAX);
        let ahead = self
            .window
            .range(at.min(self.window.len())..)
            .take_while(|slot| !slot.is_fresh())
            .count();
        from + ahead as u64
    }

    /// Writes down what a restart has to know of a message, before the first
    /// thing that happens to it.
    fn note_about(&mut self, offset: u64) {
        let ordered = self.config.mode.is_ordered();
        let Some(slot) = self.window_slot(offset) else {
            return;
        };
        if slot.record.attempt > 0 || (slot.key == 0 && slot.expires_ms == 0) {
            return;
        }
        let key = if ordered && slot.key & OWN_LANE == 0 {
            slot.key
        } else {
            0
        };
        if key != 0 || slot.expires_ms != 0 {
            self.changes.push(Change::About {
                offset,
                key,
                expires_ms: slot.expires_ms,
            });
        }
    }

    fn note_put_back(&mut self, offset: u64, uncounted: bool, due_ms: i64) {
        self.note(Change::PutBack {
            range: Range::one(offset),
            uncounted,
            due_ms,
        });
    }

    /// Adds a change, to the last one if it says the same.
    fn note(&mut self, change: Change) {
        let joined = self
            .changes
            .last_mut()
            .is_some_and(|last| last.absorb(&change));
        if !joined {
            self.changes.push(change);
        }
    }

    // ---- moving messages about ----

    fn window_slot(&self, offset: u64) -> Option<&Slot> {
        let at = usize::try_from(offset.checked_sub(self.start)?).ok()?;
        self.window
            .get(at)
            .filter(|slot| slot.record.state != State::Done)
    }

    fn slot(&self, offset: u64) -> Option<&Slot> {
        self.window_slot(offset)
            .or_else(|| self.strays.get(&offset).map(|stray| &stray.slot))
    }

    fn slot_mut(&mut self, offset: u64) -> Option<&mut Slot> {
        if self.window_slot(offset).is_some() {
            let at = usize::try_from(offset - self.start).ok()?;
            return self.window.get_mut(at);
        }
        self.strays.get_mut(&offset).map(|stray| &mut stray.slot)
    }

    fn each_slot(&self) -> impl Iterator<Item = (u64, &Slot)> {
        let strays = self.strays.iter().map(|(&at, stray)| (at, &stray.slot));
        strays.chain((self.start..).zip(&self.window))
    }

    /// The lane of a message: its key's, its own, or the one of the whole
    /// partition.
    const fn lane_of(&self, key: u64, offset: u64) -> u64 {
        match self.config.mode {
            super::Mode::KeyShared if key & !OWN_LANE != 0 => key & !OWN_LANE,
            super::Mode::KeyShared => OWN_LANE | offset,
            _ => 0,
        }
    }

    /// The message can go out, from where it is.
    fn make_available(&mut self, offset: u64, key: u64) {
        self.available += 1;
        self.note_life(offset);
        if self.config.mode.is_ordered() {
            self.relist(key);
        } else if self.window_slot(offset).is_some() {
            self.hint = self.hint.min(offset);
        } else {
            self.ready.insert(offset);
        }
    }

    /// The message is about to stop being available.
    fn leave_available(&mut self, offset: u64) {
        self.available -= 1;
        self.ready.remove(&offset);
        self.forget_life(offset);
    }

    /// Has [`tick`](Self::tick) end the message's time to live, if it has
    /// one. Nothing ends while it is out with a consumer.
    #[inline]
    fn note_life(&mut self, offset: u64) {
        if self.timed {
            self.keep_life(offset, true);
        }
    }

    #[inline]
    fn forget_life(&mut self, offset: u64) {
        if self.timed {
            self.keep_life(offset, false);
        }
    }

    /// Out of line, since every message passes the two above.
    #[inline(never)]
    fn keep_life(&mut self, offset: u64, keep: bool) {
        let Some(slot) = self.slot(offset).filter(|slot| slot.expires_ms != 0) else {
            return;
        };
        let life = (slot.expires_ms, offset);
        if keep {
            self.lives.insert(life);
        } else {
            self.lives.remove(&life);
        }
    }

    /// Lists again what a lane gives next.
    fn relist(&mut self, key: u64) {
        if self.config.mode.is_ordered() {
            let ready = self
                .lanes
                .front(key)
                .and_then(|front| self.slot(front))
                .is_some_and(Slot::is_available);
            self.lanes.list(key, ready);
        }
    }

    /// Takes the message off its consumer's count.
    fn give_back(&mut self, offset: u64) {
        let Some(slot) = self.slot_mut(offset) else {
            return;
        };
        let (at, size) = (slot.owner, slot.size);
        slot.owner = NOBODY;
        let seat = &mut self.seats[at as usize];
        seat.out -= 1;
        seat.out_bytes -= u64::from(size);
        self.in_flight -= 1;
        self.feed(at);
        self.vacate(at);
    }

    /// Takes back what a lane has out after `offset`, which went back
    /// itself.
    fn take_back_after(&mut self, key: u64, offset: u64) {
        if !self.config.mode.is_ordered() {
            return;
        }
        let mut later = core::mem::take(&mut self.scratch);
        self.lanes.put_back(key, offset, &mut later);
        for offset in later.drain(..) {
            let was_out = self
                .slot(offset)
                .is_some_and(|slot| slot.record.state == State::Acquired);
            if was_out {
                self.give_back(offset);
            }
            let back = self
                .slot_mut(offset)
                .is_some_and(|slot| slot.record.take_back());
            if was_out {
                self.available += 1;
                self.note_life(offset);
            }
            if back {
                self.note_put_back(offset, was_out, 0);
            }
        }
        self.scratch = later;
        self.relist(key);
    }

    /// Moves a message out of the window, where it leaves a slot that is
    /// done.
    fn stray(&mut self, offset: u64) -> Option<&mut Stray> {
        if self.window_slot(offset).is_some() {
            let at = usize::try_from(offset - self.start).ok()?;
            let slot = core::mem::replace(self.window.get_mut(at)?, Slot::DONE);
            self.strays.insert(
                offset,
                Stray {
                    slot,
                    due: Instant::ZERO,
                    due_ms: 0,
                    reason: None,
                    text: None,
                },
            );
        }
        self.strays.get_mut(&offset)
    }

    /// The message waits until `due_ms`, out of the window.
    fn wait(&mut self, offset: u64, due_ms: i64, now: Instant, wall_ms: i64) {
        self.note_about(offset);
        let due = now.saturating_add(until(due_ms, wall_ms));
        if let Some(stray) = self.stray(offset) {
            stray.slot.record.state = State::Waiting;
            stray.due = due;
            stray.due_ms = due_ms;
            self.due.insert((due, offset));
            self.note_life(offset);
        }
        self.slide();
    }

    /// The front of a full window becomes a stray.
    fn make_way(&mut self) {
        let front = self.start;
        let Some(slot) = self.window_slot(front).copied() else {
            self.slide();
            return;
        };
        self.note_about(front);
        if slot.is_fresh() {
            self.note_put_back(front, false, 0);
        }
        self.stray(front);
        if slot.is_available() && !self.config.mode.is_ordered() {
            self.ready.insert(front);
        }
        self.slide();
    }

    /// Moves the window past what is done at its front.
    fn slide(&mut self) {
        while self
            .window
            .front()
            .is_some_and(|slot| slot.record.state == State::Done)
        {
            self.window.pop_front();
            self.start += 1;
        }
        self.fresh = self.fresh.max(self.start);
    }

    /// The message is done, and out of every list.
    fn finish(&mut self, offset: u64, key: u64) {
        if offset >= self.start
            && let Ok(at) = usize::try_from(offset - self.start)
            && self.strays.remove(&offset).is_none()
            && let Some(slot) = self.window.get_mut(at)
        {
            *slot = Slot::DONE;
            self.slide();
        } else {
            self.strays.remove(&offset);
        }
        if self.config.mode.is_ordered() {
            self.lanes.remove(key, offset);
            self.relist(key);
        }
    }

    /// The message is dying: it leaves its lane, and is dropped if nothing
    /// takes dead letters.
    fn bury(&mut self, offset: u64, reason: Reason, text: Option<Box<str>>) {
        let keeps = self.config.dead_letter
            && (reason != Reason::Expired || self.config.dead_letter_expired);
        if !keeps {
            let key = self.slot(offset).map_or(0, |slot| slot.key);
            self.count_drop(offset, reason);
            self.finish(offset, key);
            return;
        }
        self.note_about(offset);
        let Some(stray) = self.stray(offset) else {
            return;
        };
        stray.slot.record.state = State::Dying;
        stray.reason = Some(reason);
        stray.text.clone_from(&text);
        let key = stray.slot.key;
        self.dying += 1;
        self.unburied.insert(offset);
        if self.config.mode.is_ordered() {
            self.lanes.remove(key, offset);
            self.relist(key);
        }
        self.slide();
        self.note(Change::Bury {
            range: Range::one(offset),
            reason,
            text,
        });
    }

    /// The time to live of a message ended that is available or waits.
    fn expire(&mut self, offset: u64) {
        match self.slot(offset).map(|slot| slot.record.state) {
            Some(State::Waiting) => self.stop_waiting(offset),
            _ => self.leave_available(offset),
        }
        self.bury(offset, Reason::Expired, None);
    }

    /// The message is about to stop waiting before it is due.
    fn stop_waiting(&mut self, offset: u64) {
        if let Some(due) = self.strays.get(&offset).map(|stray| stray.due) {
            self.due.remove(&(due, offset));
        }
        self.forget_life(offset);
    }

    /// Drops a message in whatever state it is.
    fn drop_one(&mut self, offset: u64, reason: Reason) {
        let Some(slot) = self.slot(offset) else {
            return;
        };
        let key = slot.key;
        match slot.record.state {
            State::Acquired => self.give_back(offset),
            State::Available { .. } => self.leave_available(offset),
            State::Waiting => self.stop_waiting(offset),
            State::Dying => {
                self.dying -= 1;
                self.unburied.remove(&offset);
            }
            State::Done => {}
        }
        self.count_drop(offset, reason);
        self.finish(offset, key);
    }

    fn count_drop(&mut self, offset: u64, reason: Reason) {
        self.counts.dropped[reason as usize] += 1;
        self.note(Change::Drop {
            range: Range::one(offset),
            reason,
        });
    }

    /// Splitmix64: the jitter has to differ, not to be secret.
    const fn draw(&mut self) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

#[cfg(test)]
impl Group {
    pub(super) fn attached_for_tests(&self) -> Vec<u64> {
        self.attached
            .iter()
            .map(|&at| self.seats[at as usize].consumer.id)
            .collect()
    }

    /// Whether the message is neither done nor dying.
    pub(super) fn is_live_for_tests(&self, offset: u64) -> bool {
        self.slot(offset)
            .is_some_and(|slot| slot.record.state != State::Dying)
    }

    /// The first and last message of each lock, the first to end first.
    pub(super) fn locks_for_tests(&self) -> Vec<(u64, u64)> {
        let mut locks: Vec<_> = self.locks.iter().map(|&Reverse(lock)| lock).collect();
        locks.sort_unstable();
        locks.iter().map(|lock| (lock.base, lock.last)).collect()
    }

    pub(super) const fn draw_for_tests(&mut self) -> u64 {
        self.draw()
    }

    /// Counts everything again and compares.
    pub(super) fn check(&self) {
        let mut slots = BTreeMap::new();
        for (offset, slot) in self.each_slot() {
            if slot.record.state != State::Done {
                assert!(
                    slots.insert(offset, *slot).is_none(),
                    "{offset} is kept twice"
                );
            }
        }
        let count = |is: fn(&Slot) -> bool| slots.values().filter(|slot| is(slot)).count();
        assert_eq!(self.available, count(Slot::is_available), "available");
        let out = count(|slot| slot.record.state == State::Acquired);
        assert_eq!(self.in_flight as usize, out, "in flight");
        assert_eq!(
            self.due.len(),
            count(|slot| slot.record.state == State::Waiting)
        );
        assert_eq!(self.dying, count(|slot| slot.record.state == State::Dying));
        let lives: BTreeSet<_> = slots
            .iter()
            .filter(|(_, slot)| slot.is_available() || slot.record.state == State::Waiting)
            .filter(|(_, slot)| slot.expires_ms != 0)
            .map(|(&offset, slot)| (slot.expires_ms, offset))
            .collect();
        assert_eq!(self.lives, lives, "times to live");
        for (at, seat) in self.seats.iter().enumerate() {
            let mine: Vec<_> = slots
                .values()
                .filter(|slot| slot.record.state == State::Acquired && slot.owner as usize == at)
                .collect();
            assert_eq!(seat.out as usize, mine.len(), "out with seat {at}");
            let bytes: u64 = mine.iter().map(|slot| u64::from(slot.size)).sum();
            assert_eq!(seat.out_bytes, bytes, "bytes with seat {at}");
            let at = u32::try_from(at).unwrap();
            let times = |list: &VecDeque<u32>| list.iter().filter(|&&one| one == at).count();
            assert_eq!(times(&self.attached), usize::from(!seat.gone), "seat {at}");
            assert_eq!(times(&self.hungry), usize::from(seat.queued), "seat {at}");
            let unused = seat.gone && seat.out == 0 && !seat.queued;
            assert_eq!(seat.free, unused, "seat {at}");
            let free = self.free_seats.iter().filter(|&&one| one == at).count();
            assert_eq!(free, usize::from(seat.free), "seat {at}");
        }
        assert!(self.locks.len() <= 64 + 2 * self.config.max_in_flight as usize);
        if self.config.mode.is_ordered() {
            let mut lanes: BTreeMap<u64, Vec<(u64, State)>> = BTreeMap::new();
            for (&offset, slot) in slots.range(..self.end()) {
                if slot.record.state != State::Dying {
                    lanes
                        .entry(slot.key)
                        .or_default()
                        .push((offset, slot.record.state));
                }
            }
            self.lanes.check(&lanes);
        } else {
            let ready: Vec<u64> = slots
                .iter()
                .filter(|(at, slot)| slot.is_available() && self.window_slot(**at).is_none())
                .map(|(&at, _)| at)
                .collect();
            assert!(self.ready.iter().eq(ready.iter()), "ready strays");
            let first = slots
                .iter()
                .find(|(at, slot)| slot.is_available() && self.window_slot(**at).is_some());
            if let Some((&first, _)) = first {
                assert!(self.hint <= first, "the hint is past {first}");
            }
        }
    }
}

/// What the journal keeps of a message.
fn entry_of(slot: &Slot, stray: Option<&Stray>) -> Entry {
    Entry {
        record: Record {
            // An open message is out as far as the journal knows.
            state: match slot.record.state {
                State::Available { open: true } => State::Acquired,
                state => state,
            },
            ..slot.record
        },
        due_ms: stray
            .filter(|_| slot.record.state == State::Waiting)
            .map_or(0, |stray| stray.due_ms),
        key: if slot.key & OWN_LANE == 0 {
            slot.key
        } else {
            0
        },
        expires_ms: slot.expires_ms,
        reason: stray.and_then(|stray| stray.reason),
        text: stray.and_then(|stray| stray.text.clone()),
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// How long until `due_ms`, and never longer than a message can wait: the
/// wall clock may have jumped.
fn until(due_ms: i64, wall_ms: i64) -> Duration {
    let ms = u64::try_from(due_ms.saturating_sub(wall_ms)).unwrap_or(0);
    Duration::from_millis(ms).min(MAX_DELAY)
}
