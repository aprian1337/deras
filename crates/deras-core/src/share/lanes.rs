// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The order of the ordered modes: messages of one key form a lane, and a
//! lane goes out from its front, to one consumer at a time (ADR 0017).

use std::collections::{BTreeSet, HashMap, VecDeque};

/// No consumer.
pub(super) const NOBODY: u32 = u32::MAX;

/// The messages of one key that are not done, by offset.
#[derive(Debug)]
struct Lane {
    /// Who has the front of the lane, or [`NOBODY`].
    owner: u32,
    queue: VecDeque<u64>,
    /// How many of the queue's first are out.
    out: usize,
    /// Where the lane is in [`Lanes::next`].
    listed: Option<(u32, u64)>,
}

/// Every lane of a group.
#[derive(Debug, Default)]
pub(super) struct Lanes {
    lanes: HashMap<u64, Lane>,
    /// The next message of each lane that has one to give, under the one
    /// consumer who may have it, or [`NOBODY`] for any.
    next: BTreeSet<(u32, u64)>,
}

impl Lanes {
    /// Adds a message to the end of its lane, or where its offset belongs.
    /// The lane has to be [listed](Self::list) after it.
    pub(super) fn add(&mut self, key: u64, offset: u64) {
        let lane = self.lanes.entry(key).or_insert_with(|| Lane {
            owner: NOBODY,
            queue: VecDeque::new(),
            out: 0,
            listed: None,
        });
        match lane.queue.binary_search(&offset) {
            Err(at) => {
                debug_assert!(at >= lane.out, "a lane grows behind what is out");
                lane.queue.insert(at, offset);
            }
            Ok(_) => debug_assert!(false, "{offset} is in its lane already"),
        }
    }

    /// The message a lane gives next, if any is left.
    pub(super) fn front(&self, key: u64) -> Option<u64> {
        let lane = self.lanes.get(&key)?;
        lane.queue.get(lane.out).copied()
    }

    /// Whether everything of the lane is out, so that it needs more.
    pub(super) fn is_spent(&self, key: u64) -> bool {
        self.lanes
            .get(&key)
            .is_none_or(|lane| lane.out == lane.queue.len())
    }

    /// Lists what the lane gives next, which is `ready` or has to wait.
    pub(super) fn list(&mut self, key: u64, ready: bool) {
        let Some(lane) = self.lanes.get_mut(&key) else {
            return;
        };
        let next = lane
            .queue
            .get(lane.out)
            .filter(|_| ready)
            .map(|&offset| (lane.owner, offset));
        if next != lane.listed {
            if let Some(old) = core::mem::replace(&mut lane.listed, next) {
                self.next.remove(&old);
            }
            if let Some(next) = next {
                self.next.insert(next);
            }
        }
        if lane.queue.is_empty() {
            self.lanes.remove(&key);
        }
    }

    /// The oldest message that `consumer` may have.
    pub(super) fn next_for(&self, consumer: u32) -> Option<u64> {
        let of = |owner| {
            self.next
                .range((owner, 0)..=(owner, u64::MAX))
                .next()
                .map(|&(_, offset)| offset)
        };
        match (of(consumer), of(NOBODY)) {
            (Some(own), Some(free)) => Some(own.min(free)),
            (own, free) => own.or(free),
        }
    }

    /// The front of the lane goes out to `consumer`.
    pub(super) fn hand(&mut self, key: u64, consumer: u32) {
        if let Some(lane) = self.lanes.get_mut(&key) {
            debug_assert!(lane.owner == NOBODY || lane.owner == consumer);
            lane.owner = consumer;
            lane.out += 1;
        }
    }

    /// The message leaves its lane: it is done, or dying.
    pub(super) fn remove(&mut self, key: u64, offset: u64) {
        let Some(lane) = self.lanes.get_mut(&key) else {
            return;
        };
        if let Ok(at) = lane.queue.binary_search(&offset) {
            lane.queue.remove(at);
            if at < lane.out {
                lane.out -= 1;
            }
            if lane.out == 0 {
                lane.owner = NOBODY;
            }
        }
    }

    /// The message goes back, if it was out, and the later ones of its lane
    /// with it. Puts those into `later`, whether or not their lock still
    /// ran.
    pub(super) fn put_back(&mut self, key: u64, offset: u64, later: &mut Vec<u64>) {
        let Some(lane) = self.lanes.get_mut(&key) else {
            return;
        };
        if let Ok(at) = lane.queue.binary_search(&offset) {
            // One past what is out may have lost its lock and still be open.
            let end = (lane.out + 1).min(lane.queue.len());
            later.extend(lane.queue.iter().take(end).skip(at + 1));
            lane.out = lane.out.min(at);
            if lane.out == 0 {
                lane.owner = NOBODY;
            }
        }
    }

    /// What of the lane is out, up to `offset`.
    pub(super) fn out_through(&self, key: u64, offset: u64, through: &mut Vec<u64>) {
        if let Some(lane) = self.lanes.get(&key) {
            through.extend(
                lane.queue
                    .iter()
                    .take(lane.out)
                    .take_while(|&&at| at <= offset),
            );
        }
    }
}

#[cfg(test)]
impl Lanes {
    /// Compares with the messages of each lane that are not done or dying.
    pub(super) fn check(
        &self,
        expected: &std::collections::BTreeMap<u64, Vec<(u64, super::record::State)>>,
    ) {
        use super::record::State;
        assert_eq!(self.lanes.len(), expected.len(), "lanes");
        for (key, messages) in expected {
            let lane = &self.lanes[key];
            assert!(
                lane.queue.iter().eq(messages.iter().map(|(at, _)| at)),
                "{key}"
            );
            for (at, (offset, state)) in messages.iter().enumerate() {
                assert_eq!(
                    *state == State::Acquired,
                    at < lane.out,
                    "{offset} of {key}"
                );
            }
            assert_eq!(lane.owner == NOBODY, lane.out == 0, "who has {key}");
            let next = messages
                .get(lane.out)
                .filter(|(_, state)| matches!(state, State::Available { .. }))
                .map(|&(offset, _)| (lane.owner, offset));
            assert_eq!(lane.listed, next, "what {key} gives next");
        }
        let listed = self.lanes.values().filter_map(|lane| lane.listed);
        assert_eq!(listed.collect::<BTreeSet<_>>(), self.next);
    }
}
