// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How many messages and bytes are there, by stretches of offsets.

use std::collections::VecDeque;

/// Stretches a limit is divided into: the oldest messages go by whole
/// stretches, so a partition is at most this fraction under its limit.
const GRAINS: u64 = 256;

/// The most of a stretch without a limit.
const MOST_MESSAGES: u64 = 1 << 16;
const MOST_BYTES: u64 = 1 << 20;

/// The most bytes it counts in all. No disk holds as many, but a damaged file
/// can say so, and what is written after that must not make it unreadable.
pub(super) const MAX_BYTES: u64 = i64::MAX as u64;

/// A stretch of offsets, up to where the next one begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stretch {
    pub(super) base: u64,
    /// Messages of it that are there.
    pub(super) messages: u64,
    /// Bytes of it that are there.
    pub(super) bytes: u64,
}

/// What is there, oldest first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Tally {
    pub(super) stretches: VecDeque<Stretch>,
    /// The offset after the last one counted.
    pub(super) next: u64,
    pub(super) messages: u64,
    pub(super) bytes: u64,
}

/// How large a stretch may become under a limit.
const fn grain(limit: Option<u64>, most: u64) -> u64 {
    match limit {
        Some(limit) if limit / GRAINS < most => limit / GRAINS,
        _ => most,
    }
}

impl Tally {
    pub(super) const fn new(next: u64) -> Self {
        Self {
            stretches: VecDeque::new(),
            next,
            messages: 0,
            bytes: 0,
        }
    }

    /// Counts a batch of `messages` offsets from `base` on. Under `limits`
    /// in messages and in bytes, a batch that fits them leaves a stretch
    /// that fits them.
    pub(super) fn add(
        &mut self,
        (base, messages, bytes): (u64, u64, u64),
        limits: (Option<u64>, Option<u64>),
    ) {
        let bytes = bytes.min(MAX_BYTES - self.bytes);
        let grains = (grain(limits.0, MOST_MESSAGES), grain(limits.1, MOST_BYTES));
        let fits = |last: &&mut Stretch| {
            base + messages - last.base <= grains.0 && last.bytes + bytes <= grains.1
        };
        if let Some(last) = self.stretches.back_mut().filter(fits) {
            last.messages += messages;
            last.bytes += bytes;
        } else {
            self.stretches.push_back(Stretch {
                base,
                messages,
                bytes,
            });
        }
        self.next = base + messages;
        self.messages += messages;
        self.bytes += bytes;
    }

    /// Where the stretch at `index` ends.
    fn end(&self, index: usize) -> u64 {
        self.stretches
            .get(index + 1)
            .map_or(self.next, |after| after.base)
    }

    /// Takes one message out, with its part of its batch's bytes.
    pub(super) fn remove(&mut self, offset: u64, bytes: u64) {
        let after = self.stretches.partition_point(|s| s.base <= offset);
        let Some(stretch) = after
            .checked_sub(1)
            .and_then(|at| self.stretches.get_mut(at))
            .filter(|stretch| stretch.messages > 0)
        else {
            return;
        };
        stretch.messages -= 1;
        // What rounding left goes with the last one.
        let bytes = if stretch.messages == 0 {
            stretch.bytes
        } else {
            bytes.min(stretch.bytes)
        };
        stretch.bytes -= bytes;
        self.messages -= 1;
        self.bytes -= bytes;
    }

    /// Forgets the oldest stretches that nothing is left of, and returns the
    /// offset below which nothing is there.
    pub(super) fn settle(&mut self) -> Option<u64> {
        let mut start = None;
        while self.stretches.front().is_some_and(|s| s.messages == 0) {
            start = Some(self.end(0));
            self.stretches.pop_front();
        }
        start
    }

    /// The lowest offset below which there are this many messages and bytes,
    /// to let them go. If `spares`, not past the newest stretch, but into it
    /// when it has no gaps.
    pub(super) fn after(&self, mut messages: u64, mut bytes: u64, spares: bool) -> u64 {
        for (index, stretch) in self.stretches.iter().enumerate() {
            if messages == 0 && bytes == 0 {
                return stretch.base;
            }
            let has_all = self.end(index) - stretch.base == stretch.messages;
            if bytes == 0 && has_all && messages < stretch.messages {
                return stretch.base + messages;
            }
            if spares && index + 1 == self.stretches.len() {
                return stretch.base;
            }
            messages = messages.saturating_sub(stretch.messages);
            bytes = bytes.saturating_sub(stretch.bytes);
        }
        self.next
    }

    /// Lets go of everything below `offset`, and returns how many messages
    /// that were.
    pub(super) fn drop_below(&mut self, offset: u64) -> u64 {
        let before = self.messages;
        while let Some(&oldest) = self.stretches.front() {
            let end = self.end(0);
            if end <= offset {
                self.messages -= oldest.messages;
                self.bytes -= oldest.bytes;
                self.stretches.pop_front();
                continue;
            }
            // Without gaps, that many are left. With some, at most as many:
            // nobody knows where they are. The bytes stay counted until the
            // whole stretch goes.
            let base = offset.max(oldest.base);
            let left = oldest.messages.min(end - base);
            self.messages -= oldest.messages - left;
            if let Some(stretch) = self.stretches.front_mut() {
                (stretch.base, stretch.messages) = (base, left);
            }
            break;
        }
        before - self.messages
    }
}
