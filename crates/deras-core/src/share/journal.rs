// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a partition's journal says about its share groups (ADR 0018): the
//! changes, how they are written, and what they add up to.
//!
//! ```
//! use deras_core::share::journal::{Change, Images, Range, Writer};
//!
//! use deras_proto::SubscriptionUid;
//!
//! let group = SubscriptionUid::new(7);
//! let mut record = Vec::new();
//! let mut writer = Writer::new(&mut record);
//! writer.group(group);
//! writer.change(&Change::Create { start: 100 });
//! writer.change(&Change::Acquire(Range { base: 100, last: 104 }));
//! writer.change(&Change::Start(105));
//!
//! let mut images = Images::default();
//! images.replay(&record)?;
//! assert_eq!(images.get(group).unwrap().entries().count(), 5);
//! # Ok::<(), deras_core::share::journal::JournalError>(())
//! ```

use std::collections::BTreeMap;

use deras_proto::SubscriptionUid;

use super::record::{Record, State};

/// The longest text a consumer gives for a rejected message, in bytes.
pub const MAX_REASON_TEXT: usize = 256;

/// Offsets from `base` to `last`, both included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    /// The first offset.
    pub base: u64,
    /// The last offset.
    pub last: u64,
}

impl Range {
    /// One offset.
    #[must_use]
    pub const fn one(offset: u64) -> Self {
        Self {
            base: offset,
            last: offset,
        }
    }

    /// How many offsets it holds.
    #[must_use]
    pub const fn count(self) -> u64 {
        self.last - self.base + 1
    }

    /// Adds `offset` to the last of `ranges`, or as a new one.
    pub fn collect(ranges: &mut Vec<Self>, offset: u64) {
        let joined = ranges.last_mut().is_some_and(|last| last.extend(offset));
        if !joined {
            ranges.push(Self::one(offset));
        }
    }

    /// Adds `offset` if it is the next one, and returns whether it was.
    pub const fn extend(&mut self, offset: u64) -> bool {
        let next = self.last.checked_add(1);
        let adjacent = matches!(next, Some(next) if next == offset);
        if adjacent {
            self.last = offset;
        }
        adjacent
    }
}

/// Why a message is done without an ack, or dying.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Reason {
    /// A consumer rejected it.
    Rejected,
    /// It used up its deliveries.
    MaxDeliveries,
    /// Its time to live ended.
    Expired,
    /// Retention removed it before the group was done with it.
    Removed,
    /// Somebody purged the subscription.
    Purged,
}

impl Reason {
    /// Every reason, by code.
    pub const ALL: [Self; 5] = [
        Self::Rejected,
        Self::MaxDeliveries,
        Self::Expired,
        Self::Removed,
        Self::Purged,
    ];

    /// Its name in headers, metrics and answers.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rejected => "rejected",
            Self::MaxDeliveries => "max_deliveries",
            Self::Expired => "expired",
            Self::Removed => "removed",
            Self::Purged => "purged",
        }
    }

    const fn code(self) -> u64 {
        match self {
            Self::Rejected => 0,
            Self::MaxDeliveries => 1,
            Self::Expired => 2,
            Self::Removed => 3,
            Self::Purged => 4,
        }
    }
}

/// Everything the journal keeps of one message.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    /// Its state and counts.
    pub record: Record,
    /// While it waits: until when, in milliseconds since the Unix epoch.
    pub due_ms: i64,
    /// The lane it belongs to, or 0.
    pub key: u64,
    /// When its time to live ends, in milliseconds since the Unix epoch, or
    /// 0.
    pub expires_ms: i64,
    /// While it is dying: why.
    pub reason: Option<Reason>,
    /// While it is dying: what the consumer said.
    pub text: Option<Box<str>>,
}

/// One step of one group.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Change {
    /// The group begins at this offset.
    Create {
        /// The first offset it looks at.
        start: u64,
    },
    /// The group is gone.
    Delete,
    /// What the group has to know of a message after a restart, written
    /// before anything else happens to it, if there is any.
    About {
        /// Which.
        offset: u64,
        /// Its lane, or 0.
        key: u64,
        /// When its time to live ends, or 0.
        expires_ms: i64,
    },
    /// Messages went out.
    Acquire(Range),
    /// Messages were acked.
    Ack(Range),
    /// Messages are available again, or wait until `due_ms`.
    PutBack {
        /// Which.
        range: Range,
        /// Whether their last delivery does not count.
        uncounted: bool,
        /// Until when they wait, or 0.
        due_ms: i64,
    },
    /// Messages are dying.
    Bury {
        /// Which.
        range: Range,
        /// Why.
        reason: Reason,
        /// What the consumer said.
        text: Option<Box<str>>,
    },
    /// Messages are done without an ack.
    Drop {
        /// Which.
        range: Range,
        /// Why.
        reason: Reason,
    },
    /// Everything below this offset is done, but for the messages with an
    /// entry.
    Start(u64),
    /// Messages as they stand, in a snapshot.
    Message {
        /// Which.
        range: Range,
        /// Each of them.
        entry: Entry,
    },
    /// A consumer group reads on from this offset.
    Committed(u64),
    /// Nothing that an owner says with an epoch below this one counts.
    Owner(u64),
    /// Epochs below this one may be in use. Only in the first partition.
    Reserved(u64),
    /// A consumer group has no member since then, in milliseconds since the
    /// Unix epoch, or has some, with 0. Only in the first partition.
    Idle(i64),
}

impl Change {
    /// Takes in `next`, if it says the same of the message after these.
    /// Returns whether it did.
    pub fn absorb(&mut self, next: &Self) -> bool {
        let (range, next) = match (self, next) {
            (Self::Acquire(range), Self::Acquire(next)) | (Self::Ack(range), Self::Ack(next)) => {
                (range, next)
            }
            (
                Self::PutBack {
                    range,
                    uncounted,
                    due_ms,
                },
                Self::PutBack {
                    range: next,
                    uncounted: also,
                    due_ms: when,
                },
            ) if (&*uncounted, &*due_ms) == (also, when) => (range, next),
            (
                Self::Bury {
                    range,
                    reason,
                    text,
                },
                Self::Bury {
                    range: next,
                    reason: why,
                    text: said,
                },
            ) if (&*reason, &*text) == (why, said) => (range, next),
            (
                Self::Drop { range, reason },
                Self::Drop {
                    range: next,
                    reason: why,
                },
            ) if &*reason == why => (range, next),
            (
                Self::Message { range, entry },
                Self::Message {
                    range: next,
                    entry: same,
                },
            ) if &*entry == same => (range, next),
            _ => return false,
        };
        let adjacent = range.last.checked_add(1) == Some(next.base);
        if adjacent {
            range.last = next.last;
        }
        adjacent
    }
}

mod tag {
    pub(super) const GROUP: u64 = 1;
    pub(super) const CREATE: u64 = 2;
    pub(super) const DELETE: u64 = 3;
    pub(super) const ACQUIRE: u64 = 4;
    pub(super) const ACK: u64 = 5;
    pub(super) const PUT_BACK: u64 = 6;
    pub(super) const BURY: u64 = 7;
    pub(super) const DROP: u64 = 8;
    pub(super) const START: u64 = 9;
    pub(super) const SNAPSHOT: u64 = 10;
    pub(super) const MESSAGE: u64 = 11;
    pub(super) const ABOUT: u64 = 12;
    pub(super) const COMMITTED: u64 = 13;
    pub(super) const OWNER: u64 = 14;
    pub(super) const RESERVED: u64 = 15;
    pub(super) const IDLE: u64 = 16;
}

/// A journal record that does not read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a change of a share group does not read at byte {at}: {what}")]
pub struct JournalError {
    /// Where in the record.
    pub at: usize,
    /// What is wrong.
    pub what: &'static str,
}

/// Writes changes to the value of a journal record.
#[derive(Debug)]
pub struct Writer<'a> {
    out: &'a mut Vec<u8>,
    group: Option<SubscriptionUid>,
    /// The end of the range before, which the next is written against.
    near: u64,
}

impl<'a> Writer<'a> {
    /// Writes at the end of `out`.
    pub const fn new(out: &'a mut Vec<u8>) -> Self {
        Self {
            out,
            group: None,
            near: 0,
        }
    }

    /// Says that what follows replaces everything before it.
    pub fn snapshot(&mut self) {
        self.put(tag::SNAPSHOT);
    }

    /// Names the group that the next changes are of.
    pub fn group(&mut self, group: SubscriptionUid) {
        if self.group != Some(group) {
            self.put(tag::GROUP);
            self.out.extend_from_slice(&group.to_le_bytes());
            self.group = Some(group);
            self.near = 0;
        }
    }

    /// Writes a change of the group named last.
    pub fn change(&mut self, change: &Change) {
        debug_assert!(self.group.is_some(), "a change belongs to a group");
        match change {
            Change::Create { start } => {
                self.put(tag::CREATE);
                self.put(*start);
                self.near = *start;
            }
            Change::Delete => self.put(tag::DELETE),
            Change::About {
                offset,
                key,
                expires_ms,
            } => {
                self.put(tag::ABOUT);
                self.range(Range::one(*offset));
                self.put(*key);
                self.put(expires_ms.unsigned_abs());
            }
            Change::Acquire(range) => {
                self.put(tag::ACQUIRE);
                self.range(*range);
            }
            Change::Ack(range) => {
                self.put(tag::ACK);
                self.range(*range);
            }
            Change::PutBack {
                range,
                uncounted,
                due_ms,
            } => {
                self.put(tag::PUT_BACK);
                self.range(*range);
                self.out.push(u8::from(*uncounted));
                self.put(due_ms.unsigned_abs());
            }
            Change::Bury {
                range,
                reason,
                text,
            } => {
                self.put(tag::BURY);
                self.range(*range);
                self.reason(Some(*reason), text.as_deref());
            }
            Change::Drop { range, reason } => {
                self.put(tag::DROP);
                self.range(*range);
                self.put(reason.code());
            }
            Change::Start(offset) => {
                self.put(tag::START);
                self.put(*offset);
            }
            Change::Message { range, entry } => {
                self.put(tag::MESSAGE);
                self.range(*range);
                self.out.push(state_code(entry.record.state));
                self.put(u64::from(entry.record.attempt));
                self.put(u64::from(entry.record.returned));
                self.put(entry.due_ms.unsigned_abs());
                self.put(entry.key);
                self.put(entry.expires_ms.unsigned_abs());
                self.reason(entry.reason, entry.text.as_deref());
            }
            Change::Committed(offset) => {
                self.put(tag::COMMITTED);
                self.put(*offset);
            }
            Change::Owner(epoch) => {
                self.put(tag::OWNER);
                self.put(*epoch);
            }
            Change::Reserved(epoch) => {
                self.put(tag::RESERVED);
                self.put(*epoch);
            }
            Change::Idle(since_ms) => {
                self.put(tag::IDLE);
                self.put(since_ms.unsigned_abs());
            }
        }
    }

    fn put(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.out
                .push(u8::try_from(value & 0x7f).unwrap_or(0) | 0x80);
            value >>= 7;
        }
        self.out.push(u8::try_from(value).unwrap_or(0));
    }

    fn range(&mut self, range: Range) {
        // The distance wraps, so any two offsets have one.
        let distance = range.base.wrapping_sub(self.near).cast_signed();
        self.put(((distance << 1) ^ (distance >> 63)).cast_unsigned());
        self.put(range.last - range.base);
        self.near = range.last;
    }

    /// 0 for none, else the code plus 1, then the text's length plus 1 and
    /// the text.
    fn reason(&mut self, reason: Option<Reason>, text: Option<&str>) {
        self.put(reason.map_or(0, |reason| reason.code() + 1));
        match text {
            None => self.put(0),
            Some(text) => {
                self.put(text.len() as u64 + 1);
                self.out.extend_from_slice(text.as_bytes());
            }
        }
    }
}

const fn state_code(state: State) -> u8 {
    match state {
        State::Available { .. } => 0,
        State::Waiting => 1,
        State::Acquired => 2,
        State::Dying => 3,
        State::Done => 4,
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
    near: u64,
}

impl Reader<'_> {
    const fn error(&self, what: &'static str) -> JournalError {
        JournalError { at: self.at, what }
    }

    fn byte(&mut self) -> Result<u8, JournalError> {
        let byte = *self
            .bytes
            .get(self.at)
            .ok_or_else(|| self.error("it ends too soon"))?;
        self.at += 1;
        Ok(byte)
    }

    fn uid(&mut self) -> Result<SubscriptionUid, JournalError> {
        let bytes = self
            .bytes
            .get(self.at..)
            .and_then(<[u8]>::first_chunk)
            .ok_or_else(|| self.error("it ends too soon"))?;
        self.at += bytes.len();
        Ok(SubscriptionUid::from_le_bytes(*bytes))
    }

    fn take(&mut self) -> Result<u64, JournalError> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            let bits = u64::from(byte & 0x7f);
            if shift == 63 && bits > 1 {
                break;
            }
            value |= bits << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(self.error("a number is too large"))
    }

    fn small(&mut self) -> Result<u32, JournalError> {
        u32::try_from(self.take()?).map_err(|_| self.error("a count is too large"))
    }

    fn time(&mut self) -> Result<i64, JournalError> {
        i64::try_from(self.take()?).map_err(|_| self.error("a time is too large"))
    }

    fn range(&mut self) -> Result<Range, JournalError> {
        let zigzag = self.take()?;
        let distance = (zigzag >> 1).cast_signed() ^ -(zigzag & 1).cast_signed();
        let base = self.near.wrapping_add_signed(distance);
        let last = base
            .checked_add(self.take()?)
            .ok_or_else(|| self.error("a range ends past the last offset"))?;
        self.near = last;
        Ok(Range { base, last })
    }

    fn reason(&mut self) -> Result<Reason, JournalError> {
        let code = self.take()?;
        self.named(code)
    }

    fn named(&self, code: u64) -> Result<Reason, JournalError> {
        Reason::ALL
            .into_iter()
            .find(|reason| reason.code() == code)
            .ok_or_else(|| self.error("the reason is unknown"))
    }

    fn why(&mut self) -> Result<(Option<Reason>, Option<Box<str>>), JournalError> {
        let reason = match self.take()? {
            0 => None,
            code => Some(self.named(code - 1)?),
        };
        let text = match self.take()? {
            0 => None,
            len => {
                let len = usize::try_from(len - 1)
                    .ok()
                    .filter(|&len| len <= MAX_REASON_TEXT)
                    .ok_or_else(|| self.error("a text is too long"))?;
                let bytes = self
                    .bytes
                    .get(self.at..self.at + len)
                    .ok_or_else(|| self.error("it ends too soon"))?;
                let text =
                    core::str::from_utf8(bytes).map_err(|_| self.error("a text is not UTF-8"))?;
                self.at += len;
                Some(text.into())
            }
        };
        Ok((reason, text))
    }

    fn change(&mut self, tag: u64) -> Result<Change, JournalError> {
        Ok(match tag {
            tag::CREATE => {
                let start = self.take()?;
                self.near = start;
                Change::Create { start }
            }
            tag::DELETE => Change::Delete,
            tag::ABOUT => {
                let range = self.range()?;
                if range.count() != 1 {
                    return Err(self.error("it is about more than one message"));
                }
                Change::About {
                    offset: range.base,
                    key: self.take()?,
                    expires_ms: self.time()?,
                }
            }
            tag::ACQUIRE => Change::Acquire(self.range()?),
            tag::ACK => Change::Ack(self.range()?),
            tag::PUT_BACK => Change::PutBack {
                range: self.range()?,
                uncounted: match self.byte()? {
                    0 => false,
                    1 => true,
                    _ => return Err(self.error("a flag is neither 0 nor 1")),
                },
                due_ms: self.time()?,
            },
            tag::BURY => {
                let range = self.range()?;
                let (reason, text) = self.why()?;
                Change::Bury {
                    range,
                    reason: reason.ok_or_else(|| self.error("a dying message has no reason"))?,
                    text,
                }
            }
            tag::DROP => Change::Drop {
                range: self.range()?,
                reason: self.reason()?,
            },
            tag::START => Change::Start(self.take()?),
            tag::COMMITTED => Change::Committed(self.take()?),
            tag::OWNER => Change::Owner(self.take()?),
            tag::RESERVED => Change::Reserved(self.take()?),
            tag::IDLE => Change::Idle(self.time()?),
            tag::MESSAGE => {
                let range = self.range()?;
                let state = match self.byte()? {
                    0 => State::Available { open: false },
                    1 => State::Waiting,
                    2 => State::Acquired,
                    3 => State::Dying,
                    4 => State::Done,
                    _ => return Err(self.error("the state is unknown")),
                };
                let record = Record {
                    state,
                    attempt: self.small()?,
                    returned: self.small()?,
                };
                let due_ms = self.time()?;
                let key = self.take()?;
                let expires_ms = self.time()?;
                let (reason, text) = self.why()?;
                if (state == State::Dying) != reason.is_some() {
                    return Err(self.error("only a dying message has a reason"));
                }
                Change::Message {
                    range,
                    entry: Entry {
                        record,
                        due_ms,
                        key,
                        expires_ms,
                        reason,
                        text,
                    },
                }
            }
            _ => return Err(self.error("the change is unknown")),
        })
    }
}

/// The most messages of one group that have an entry of their own: those in
/// its window and its strays, with room for a limit that was lowered.
const MAX_ENTRIES: usize = 1 << 20;

/// One group as its journal has it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Image {
    start: u64,
    entries: BTreeMap<u64, Entry>,
    owner: u64,
    reserved: u64,
    idle_since_ms: i64,
}

impl Image {
    /// Everything below is done, but for the entries.
    #[must_use]
    pub const fn start(&self) -> u64 {
        self.start
    }

    /// The newest epoch that an owner of the partition came with, in a
    /// consumer group.
    #[must_use]
    pub const fn owner(&self) -> u64 {
        self.owner
    }

    /// Epochs of a consumer group below this one may be in use, or 0 if none
    /// ever was.
    #[must_use]
    pub const fn reserved(&self) -> u64 {
        self.reserved
    }

    /// Since when a consumer group has had no member, in milliseconds since
    /// the Unix epoch, or 0.
    #[must_use]
    pub const fn idle_since_ms(&self) -> i64 {
        self.idle_since_ms
    }

    /// The messages known of, by offset.
    pub fn entries(&self) -> impl Iterator<Item = (u64, &Entry)> {
        self.entries.iter().map(|(offset, entry)| (*offset, entry))
    }

    /// Forgets the messages from offset `end` on, which the log no longer
    /// has: after a power loss it may end before what the journal saw, where
    /// neither is synced with each write. Others will take those offsets.
    pub fn cut(&mut self, end: u64) {
        self.start = self.start.min(end);
        self.entries.split_off(&end);
    }

    pub(super) fn into_entries(self) -> BTreeMap<u64, Entry> {
        self.entries
    }

    /// Adds what `change` says.
    ///
    /// # Errors
    ///
    /// If it cannot follow what came before.
    pub fn apply(&mut self, change: &Change) -> Result<(), &'static str> {
        match change {
            Change::Create { start } => *self = Self::at(*start),
            Change::Delete => return Err("a group is deleted from outside"),
            Change::About {
                offset,
                key,
                expires_ms,
            } => self.each(Range::one(*offset), |entry| {
                entry.key = *key;
                entry.expires_ms = *expires_ms;
            })?,
            Change::Acquire(range) => self.each(*range, |entry| {
                entry.record.state = State::Acquired;
                entry.record.attempt += 1;
                entry.due_ms = 0;
            })?,
            Change::Ack(range) | Change::Drop { range, .. } => self.done(*range)?,
            Change::PutBack {
                range,
                uncounted,
                due_ms,
            } => self.each(*range, |entry| {
                entry.record.state = if *due_ms == 0 {
                    State::Available { open: false }
                } else {
                    State::Waiting
                };
                entry.record.returned += u32::from(*uncounted);
                entry.due_ms = *due_ms;
            })?,
            Change::Bury {
                range,
                reason,
                text,
            } => self.each(*range, |entry| {
                entry.record.state = State::Dying;
                entry.due_ms = 0;
                entry.reason = Some(*reason);
                entry.text.clone_from(text);
            })?,
            Change::Start(offset) => {
                if *offset < self.start {
                    return Err("a group goes backwards");
                }
                // Done says the same without an entry from here on.
                let passed = self.start..*offset;
                self.start = *offset;
                self.entries
                    .extract_if(passed, |_, entry| entry.record.state == State::Done)
                    .for_each(drop);
            }
            Change::Message { range, entry } => {
                if range.count() > MAX_ENTRIES as u64 {
                    return Err("a range is longer than a group can hold");
                }
                for offset in range.base..=range.last {
                    self.entries.insert(offset, entry.clone());
                }
            }
            Change::Committed(offset) => self.start = *offset,
            Change::Owner(epoch) | Change::Reserved(epoch) => {
                let known = match change {
                    Change::Owner(_) => &mut self.owner,
                    _ => &mut self.reserved,
                };
                if *epoch < *known {
                    return Err("an epoch goes backwards");
                }
                *known = *epoch;
            }
            Change::Idle(since_ms) => self.idle_since_ms = *since_ms,
        }
        Ok(())
    }

    fn at(start: u64) -> Self {
        Self {
            start,
            ..Self::default()
        }
    }

    fn each(&mut self, range: Range, change: impl Fn(&mut Entry)) -> Result<(), &'static str> {
        if range.count() > MAX_ENTRIES as u64 {
            return Err("a range is longer than a group can hold");
        }
        for offset in range.base..=range.last {
            let start = self.start;
            let entry = match self.entries.entry(offset) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(slot) => {
                    if offset < start {
                        return Err("a message comes back after it was done");
                    }
                    slot.insert(Entry {
                        record: Record::NEW,
                        ..Entry::default()
                    })
                }
            };
            change(entry);
        }
        if self.entries.len() > MAX_ENTRIES {
            return Err("a group has more messages than it can hold");
        }
        Ok(())
    }

    fn done(&mut self, range: Range) -> Result<(), &'static str> {
        // An entry begins as one that is done.
        self.each(range, |entry| *entry = Entry::default())?;
        for offset in range.base..self.start.min(range.last + 1) {
            self.entries.remove(&offset);
        }
        Ok(())
    }
}

/// Every group of a partition, as its journal has them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Images {
    groups: BTreeMap<SubscriptionUid, Image>,
}

impl Images {
    /// The group, if the journal knows it.
    #[must_use]
    pub fn get(&self, group: SubscriptionUid) -> Option<&Image> {
        self.groups.get(&group)
    }

    /// Takes the group out.
    pub fn remove(&mut self, group: SubscriptionUid) -> Option<Image> {
        self.groups.remove(&group)
    }

    /// The groups known.
    pub fn groups(&self) -> impl Iterator<Item = SubscriptionUid> {
        self.groups.keys().copied()
    }

    /// Whether the value of a record is a snapshot, which stands for
    /// everything before it.
    #[must_use]
    pub fn is_snapshot(record: &[u8]) -> bool {
        record.first().copied().map(u64::from) == Some(tag::SNAPSHOT)
    }

    /// Adds the changes of one record.
    ///
    /// # Errors
    ///
    /// [`JournalError`] if the record does not read, or cannot follow the
    /// ones before.
    pub fn replay(&mut self, record: &[u8]) -> Result<(), JournalError> {
        let mut reader = Reader {
            bytes: record,
            at: 0,
            near: 0,
        };
        let mut group = None;
        while reader.at < record.len() {
            match reader.take()? {
                tag::SNAPSHOT if reader.at == 1 => self.groups.clear(),
                tag::SNAPSHOT => return Err(reader.error("a snapshot starts in the middle")),
                tag::GROUP => {
                    group = Some(reader.uid()?);
                    reader.near = 0;
                }
                tag => {
                    let id = group.ok_or_else(|| reader.error("a change names no group"))?;
                    let change = reader.change(tag)?;
                    self.apply(id, &change).map_err(|what| reader.error(what))?;
                }
            }
        }
        Ok(())
    }

    /// Adds one change.
    ///
    /// # Errors
    ///
    /// What is wrong, if it cannot follow what came before.
    pub fn apply(&mut self, group: SubscriptionUid, change: &Change) -> Result<(), &'static str> {
        match change {
            Change::Create { start } => {
                if self.groups.insert(group, Image::at(*start)).is_some() {
                    return Err("a group is created twice");
                }
                Ok(())
            }
            Change::Delete => match self.groups.remove(&group) {
                Some(_) => Ok(()),
                None => Err("a group is deleted that was not there"),
            },
            change => self
                .groups
                .get_mut(&group)
                .ok_or("a change is of a group that is not there")?
                .apply(change),
        }
    }
}

/// The changes of a record, for the tests.
#[cfg(test)]
pub(super) fn read_for_tests(record: &[u8]) -> Result<Vec<Change>, JournalError> {
    let mut reader = Reader {
        bytes: record,
        at: 0,
        near: 0,
    };
    let mut changes = Vec::new();
    while reader.at < record.len() {
        match reader.take()? {
            tag::GROUP => {
                reader.uid()?;
            }
            tag => changes.push(reader.change(tag)?),
        }
    }
    Ok(changes)
}
