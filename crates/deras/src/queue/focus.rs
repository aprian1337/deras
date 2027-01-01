// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Has a busy consumer look after some partitions, and leave the others to
//! others (ADR 0023).
//!
//! A consumer that takes messages from every partition gets a few of each at
//! a time, and every few cost a push and an ack. With less than a message in
//! a millisecond that does not matter, and any message goes to whoever is
//! free first. A busy consumer has no time for it. It gets larger pieces
//! from fewer partitions, and the servers tell it which ones are its own.

use std::time::Duration;

use tokio::time::Instant;

/// Consumers that look after each partition, if there are as many.
const FOR_EACH: u64 = 8;

/// Partitions that each consumer looks after at least, so that it does not
/// depend on one of them.
const LEAST: u64 = 2;

/// Messages within a [`SPELL`] that make a consumer busy, which is one in a
/// millisecond.
const BUSY: u64 = 100;
const SPELL: Duration = Duration::from_millis(100);

/// How long it is called busy after that, and for as long as it gets a
/// quarter of that.
const STAYS: Duration = Duration::from_secs(1);

/// The partitions that a consumer looks after: some that follow each other,
/// past the last one and on from the first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Homes {
    first: usize,
    count: usize,
    partitions: usize,
}

impl Homes {
    /// Those of the consumer at `place` among `consumers`, or `None` if it
    /// looks after all of them. Every partition has as many consumers as any
    /// other, or one more.
    pub(super) fn of(place: u32, consumers: u32, partitions: usize) -> Option<Self> {
        let all = u64::try_from(partitions).ok()?;
        let places = all.saturating_mul(FOR_EACH);
        let count = places.div_ceil(u64::from(consumers).max(1)).max(LEAST);
        if count >= all {
            return None;
        }
        let first = u64::from(place).wrapping_mul(count) % all;
        Some(Self {
            first: usize::try_from(first).ok()?,
            count: usize::try_from(count).ok()?,
            partitions,
        })
    }

    /// Which of its partitions this one is, counted from 0.
    pub(super) const fn position(&self, partition: usize) -> Option<usize> {
        let at = (partition + self.partitions - self.first) % self.partitions;
        if at < self.count { Some(at) } else { None }
    }

    pub(super) const fn has(&self, partition: usize) -> bool {
        self.position(partition).is_some()
    }

    /// Whether `own` of the messages that `came` are at least half of what
    /// these partitions have if all get as many.
    fn is_part(&self, own: u64, came: u64) -> bool {
        let of = |messages: u64, partitions: usize| u128::from(messages) * partitions as u128;
        2 * of(own, self.partitions) >= of(came, self.count)
    }

    pub(super) const fn count(&self) -> usize {
        self.count
    }
}

/// Whether a consumer is busy, and where it stands among the others.
#[derive(Debug)]
pub(super) struct Focus {
    /// Its place, and how many there are, as the last push had it.
    place: Option<(u32, u32)>,
    /// When the spell began, and how many messages came since then from each
    /// partition.
    began: Instant,
    came: Vec<u64>,
    /// Until when it is called busy, if it looks after some partitions only.
    busy_until: Option<Instant>,
}

impl Focus {
    pub(super) const fn new(now: Instant) -> Self {
        Self {
            place: None,
            began: now,
            came: Vec::new(),
            busy_until: None,
        }
    }

    /// Notes where it stands.
    pub(super) const fn stands(&mut self, place: u32, consumers: u32) {
        self.place = Some((place, consumers));
    }

    /// Notes that messages came from a partition.
    pub(super) fn arrived(&mut self, partition: usize, messages: u64) {
        if self.came.len() <= partition {
            self.came.resize(partition + 1, 0);
        }
        self.came[partition] += messages;
    }

    /// The partitions to look after now, or `None` for all of them.
    pub(super) fn homes(&mut self, partitions: usize, now: Instant) -> Option<Homes> {
        let (place, consumers) = self.place?;
        let homes = Homes::of(place, consumers, partitions);
        let spell = now.saturating_duration_since(self.began);
        if spell >= SPELL {
            self.began = now;
            let came: u64 = self.came.iter().sum();
            let own = self.came.iter().enumerate();
            let own = own.filter(|&(at, _)| homes.is_some_and(|homes| homes.has(at)));
            let own: u64 = own.map(|(_, came)| came).sum();
            self.came.fill(0);
            // As many in a spell that took longer are fewer.
            let is_as_many = |messages: u64| {
                u128::from(came) * SPELL.as_millis()
                    >= u128::from(messages) * spell.as_millis().max(1)
            };
            let goes_on = match self.busy_until {
                Some(until) => now < until && is_as_many(BUSY / 4),
                // Messages that come from few partitions may come from none
                // of its own.
                None => is_as_many(BUSY) && homes.is_some_and(|homes| homes.is_part(own, came)),
            };
            if goes_on {
                self.busy_until = Some(now + STAYS);
            }
        }
        self.busy_until = self.busy_until.filter(|&until| now < until);
        self.busy_until.and(homes)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn a_consumer_looks_after_a_few_partitions_where_there_are_enough_others() {
        let homes = |place, consumers| {
            Homes::of(place, consumers, 16).map(|homes| (homes.first, homes.count()))
        };
        assert_eq!(homes(0, 64), Some((0, 2)));
        assert_eq!(homes(9, 64), Some((2, 2)));
        assert_eq!(homes(500, 1000), Some((8, 2)), "two at least");
        assert_eq!(homes(3, 20), Some((5, 7)));
        assert_eq!(homes(2, 9), Some((14, 15)));
        assert_eq!(homes(0, 8), None, "all");
        assert_eq!(homes(0, 0), None);
        assert_eq!(Homes::of(0, 64, 2), None);
        assert_eq!(Homes::of(0, 64, 0), None);
        let last = Homes::of(7, 64, 15).unwrap();
        assert_eq!((last.position(14), last.position(0)), (Some(0), Some(1)));
        assert_eq!((last.position(13), last.position(1)), (None, None));
    }

    proptest! {
        #[test]
        fn every_partition_has_as_many_consumers(
            consumers in 1_u32..300,
            partitions in 1_usize..100,
        ) {
            let mut counts = vec![0_u64; partitions];
            for place in 0..consumers {
                let homes = Homes::of(place, consumers, partitions);
                for (at, count) in counts.iter_mut().enumerate() {
                    *count += u64::from(homes.is_none_or(|homes| homes.position(at).is_some()));
                }
            }
            let (least, most) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
            prop_assert!(most - least <= 1, "{counts:?}");
            prop_assert!(*least >= FOR_EACH.min(consumers.into()), "{counts:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_busy_consumer_that_knows_its_place_leaves_partitions_to_others() {
        let mut now = Instant::now();
        let mut focus = Focus::new(now);
        let mut pass = |focus: &mut Focus, messages: u64, time: Duration| {
            // It looks after 6 and 7.
            focus.arrived(6, messages);
            now += time;
            focus.homes(16, now).is_some()
        };
        assert!(!pass(&mut focus, 50, 100 * MS), "it knows of no others");
        focus.stands(3, 64);
        assert!(pass(&mut focus, 50, Duration::ZERO));
        // It slows down for a while.
        for _ in 0..8 {
            assert!(pass(&mut focus, 24, 100 * MS));
        }
        assert!(pass(&mut focus, 25, 100 * MS));
        for _ in 0..9 {
            assert!(pass(&mut focus, 0, 100 * MS));
        }
        assert!(!pass(&mut focus, 25, 100 * MS), "for too long");
        assert!(!pass(&mut focus, 99, 100 * MS));
        assert!(!pass(&mut focus, 100, 102 * MS), "over more time");
        assert!(!pass(&mut focus, 1000, 99 * MS), "the time is not over");
        assert!(pass(&mut focus, 0, MS));
        // With few others, it looks after all partitions.
        focus.stands(3, 8);
        assert!(!pass(&mut focus, 0, MS));
    }

    #[tokio::test(start_paused = true)]
    async fn a_consumer_stays_where_its_messages_come_from() {
        for (own, others, leaves) in [(0, 500, false), (30, 470, false), (32, 468, true)] {
            let mut focus = Focus::new(Instant::now());
            focus.stands(3, 64);
            focus.arrived(7, own);
            focus.arrived(5, others / 2);
            focus.arrived(8, others / 2);
            let homes = focus.homes(16, Instant::now() + SPELL);
            assert_eq!(homes.is_some(), leaves, "{own} of its own");
        }
    }
}
