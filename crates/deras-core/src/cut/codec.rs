// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A cut as bytes. Numbers are little-endian, and a list or a text comes
//! after its length.

use core::num::NonZeroU64;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use deras_proto::subject::{Pattern, Subject};

use super::tally::{Stretch, Tally};
use super::{Cut, Entry, Limits, MAX_PURGES, MAX_SUBJECTS, Overflow, Purge, Removed, Topic};

const VERSION: u8 = 1;

/// Bytes that hold no cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the cut cannot be read: its {0}")]
pub struct CutError(&'static str);

const SHORT: CutError = CutError("bytes end too soon");
const DISORDER: CutError = CutError("offsets are out of order");

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn bytes(&mut self, len: usize) -> Result<&'a [u8], CutError> {
        let (bytes, rest) = self.0.split_at_checked(len).ok_or(SHORT)?;
        self.0 = rest;
        Ok(bytes)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], CutError> {
        let (bytes, rest) = self.0.split_first_chunk().ok_or(SHORT)?;
        self.0 = rest;
        Ok(*bytes)
    }

    fn u32(&mut self) -> Result<u32, CutError> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, CutError> {
        self.array().map(u64::from_le_bytes)
    }

    fn text(&mut self) -> Result<&'a str, CutError> {
        let len = self.array().map(u16::from_le_bytes)?;
        core::str::from_utf8(self.bytes(len.into())?).map_err(|_| CutError("text is not UTF-8"))
    }

    /// How many items of at least `size` bytes follow.
    fn count(&mut self, size: usize) -> Result<usize, CutError> {
        let count = self.u32()? as usize;
        if count > self.0.len() / size {
            return Err(SHORT);
        }
        Ok(count)
    }
}

fn put_count(out: &mut Vec<u8>, count: usize) {
    out.extend(u32::try_from(count).unwrap_or(u32::MAX).to_le_bytes());
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    // Subjects and patterns are far shorter.
    out.extend(u16::try_from(text.len()).unwrap_or(u16::MAX).to_le_bytes());
    out.extend(text.as_bytes());
}

impl Cut {
    /// Appends it to `out`, with the limits it follows.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.push(VERSION);
        for limit in [self.limits.messages, self.limits.bytes] {
            out.extend(limit.map_or(0, NonZeroU64::get).to_le_bytes());
        }
        out.push(u8::from(self.limits.overflow == Overflow::RejectPublish));
        out.push(u8::from(self.limits.index));
        put_text(out, &self.limits.rules.to_string());
        for number in [self.start, self.whole_from, self.tally.next] {
            out.extend(number.to_le_bytes());
        }
        put_count(out, self.purges.len());
        for purge in &self.purges {
            put_text(out, purge.pattern.as_str());
            out.extend(purge.below.to_le_bytes());
        }
        put_count(out, self.tally.stretches.len());
        for stretch in &self.tally.stretches {
            for number in [stretch.base, stretch.messages, stretch.bytes] {
                out.extend(number.to_le_bytes());
            }
        }
        put_count(out, self.names.len());
        for topic in self.topics.iter().flatten() {
            put_text(out, &topic.name);
            out.extend(topic.floor.to_le_bytes());
            out.extend(topic.last.to_le_bytes());
            put_count(out, topic.kept.len());
            for kept in &topic.kept {
                out.extend(kept.offset.to_le_bytes());
                out.extend(kept.timestamp_ms.to_le_bytes());
                out.extend(kept.bytes.to_le_bytes());
            }
        }
    }

    /// Reads it back.
    ///
    /// # Errors
    ///
    /// [`CutError`] if `bytes` are not what [`encode`](Self::encode) wrote.
    pub fn decode(bytes: &[u8]) -> Result<Self, CutError> {
        let mut from = Reader(bytes);
        if from.array()? != [VERSION] {
            return Err(CutError("version is not known"));
        }
        let limits = limits(&mut from)?;
        let (start, whole_from, next) = (from.u64()?, from.u64()?, from.u64()?);
        let purges = purges(&mut from)?;
        let tally = tally(&mut from, next)?;
        if start > next || whole_from > next {
            return Err(DISORDER);
        }
        let mut cut = Self {
            limits,
            start,
            whole_from,
            tally,
            names: HashMap::new(),
            topics: Vec::new(),
            free: Vec::new(),
            purges,
            swept: 0,
            removed: Removed::default(),
        };
        let count = from.count(22)?;
        if count > MAX_SUBJECTS {
            return Err(CutError("subjects are too many"));
        }
        for _ in 0..count {
            let topic = cut.topic_from(&mut from)?;
            let name = Arc::clone(&topic.name);
            if cut.names.contains_key(&name) {
                return Err(CutError("subjects are there twice"));
            }
            cut.place(name, topic);
        }
        if from.0.is_empty() {
            Ok(cut)
        } else {
            Err(CutError("bytes go on after its end"))
        }
    }

    fn topic_from(&self, from: &mut Reader<'_>) -> Result<Topic, CutError> {
        let name = from.text()?;
        let subject = Subject::new(name).map_err(|_| CutError("subjects are not valid"))?;
        let (floor, last) = (from.u64()?, from.u64()?);
        let mut kept = VecDeque::new();
        let mut bytes = 0;
        for _ in 0..from.count(20)? {
            let entry = Entry {
                offset: from.u64()?,
                timestamp_ms: from.array().map(i64::from_le_bytes)?,
                bytes: from.u32()?,
            };
            let before = kept.back().map(|kept: &Entry| kept.offset);
            if entry.offset < floor || entry.offset > last || Some(entry.offset) <= before {
                return Err(DISORDER);
            }
            bytes += u64::from(entry.bytes);
            kept.push_back(entry);
        }
        if floor > self.whole_from || last >= self.tally.next {
            return Err(DISORDER);
        }
        Ok(Topic {
            name: name.into(),
            rule: self.limits.rules.position(subject),
            floor,
            last,
            kept,
            bytes,
        })
    }
}

fn limits(from: &mut Reader<'_>) -> Result<Limits, CutError> {
    let messages = NonZeroU64::new(from.u64()?);
    let bytes = NonZeroU64::new(from.u64()?);
    let [rejects, index] = from.array()?;
    if rejects > 1 || index > 1 {
        return Err(CutError("limits are not valid"));
    }
    let rules = from.text()?.parse();
    Ok(Limits {
        messages,
        bytes,
        overflow: if rejects == 1 {
            Overflow::RejectPublish
        } else {
            Overflow::DropOldest
        },
        rules: rules.map_err(|_| CutError("rules are not valid"))?,
        index: index == 1,
    })
}

fn purges(from: &mut Reader<'_>) -> Result<Vec<Purge>, CutError> {
    let count = from.count(10)?;
    if count > MAX_PURGES {
        return Err(CutError("purges are too many"));
    }
    let purge = |_| {
        let pattern = Pattern::new(from.text()?).map_err(|_| CutError("patterns are not valid"))?;
        let below = from.u64()?;
        Ok(Purge { pattern, below })
    };
    (0..count).map(purge).collect()
}

fn tally(from: &mut Reader<'_>, next: u64) -> Result<Tally, CutError> {
    let mut tally = Tally::new(next);
    let count = from.count(24)?;
    for _ in 0..count {
        let stretch = Stretch {
            base: from.u64()?,
            messages: from.u64()?,
            bytes: from.u64()?,
        };
        let before = tally.stretches.back();
        let room = |before: &Stretch| stretch.base.checked_sub(before.base);
        if before.is_some_and(|before| room(before).is_none_or(|room| before.messages > room)) {
            return Err(DISORDER);
        }
        tally.messages = tally
            .messages
            .checked_add(stretch.messages)
            .ok_or(DISORDER)?;
        let bytes = tally.bytes.checked_add(stretch.bytes);
        // No disk holds more, and there is room to count on.
        let bytes = bytes.filter(|&bytes| i64::try_from(bytes).is_ok());
        tally.bytes = bytes.ok_or(DISORDER)?;
        tally.stretches.push_back(stretch);
    }
    let last = tally.stretches.back();
    if last.is_some_and(|last| {
        next.checked_sub(last.base)
            .is_none_or(|room| last.messages > room)
    }) {
        return Err(DISORDER);
    }
    Ok(tally)
}
