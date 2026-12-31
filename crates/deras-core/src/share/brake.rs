// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Stops a subscription for a while when too many of its deliveries fail, so
//! that messages keep their deliveries until what they need works again
//! (ADR 0022).

use core::time::Duration;

use deras_io::Instant;

/// Deliveries that are looked at together.
const RECENT: u32 = 100;

/// Deliveries that decide whether to go on.
const TRIAL: u32 = 10;

/// How long nothing is handed out.
const REST: Duration = Duration::from_mins(1);

#[derive(Clone, Copy, Debug, Default)]
enum Phase {
    /// Messages go out.
    #[default]
    Free,
    /// None do before then.
    Rests(Instant),
    /// A few do, to see how they fare.
    Tries,
}

/// How the last deliveries of a subscription went.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Brake {
    phase: Phase,
    /// The newest delivery is the lowest bit, which is set if it failed.
    recent: u128,
    seen: u32,
}

impl Brake {
    /// Notes how a delivery ended, when `limit` failures of 100 are too many.
    pub(super) fn note(&mut self, failed: bool, limit: u32, now: Instant) {
        let of = match self.phase {
            Phase::Free => RECENT,
            Phase::Tries => TRIAL,
            // These went out before.
            Phase::Rests(_) => return,
        };
        self.recent = (self.recent << 1 | u128::from(failed)) & ((1 << of) - 1);
        self.seen = (self.seen + 1).min(of);
        if self.seen < of {
            return;
        }
        if self.recent.count_ones() * 100 >= limit * of {
            *self = Self {
                phase: Phase::Rests(now.saturating_add(REST)),
                ..Self::default()
            };
        } else if matches!(self.phase, Phase::Tries) {
            *self = Self::default();
        }
    }

    /// Tries again once it has rested for long enough.
    pub(super) fn tick(&mut self, now: Instant) {
        if matches!(self.phase, Phase::Rests(until) if until <= now) {
            self.phase = Phase::Tries;
        }
    }

    /// Until when nothing is handed out.
    pub(super) const fn rests_until(&self) -> Option<Instant> {
        match self.phase {
            Phase::Rests(until) => Some(until),
            Phase::Free | Phase::Tries => None,
        }
    }

    /// How many messages may be out at once, of `most`.
    pub(super) const fn limit(&self, most: u32) -> u32 {
        match self.phase {
            Phase::Free => most,
            Phase::Rests(_) => 0,
            Phase::Tries if most < TRIAL => most,
            Phase::Tries => TRIAL,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Instant = Instant::ZERO;

    fn noted(brake: &mut Brake, outcomes: impl IntoIterator<Item = bool>) {
        for failed in outcomes {
            brake.note(failed, 20, NOW);
        }
    }

    #[test]
    fn it_stops_at_the_limit_of_the_last_hundred() {
        let mut brake = Brake::default();
        // The first ones are too few to tell.
        noted(&mut brake, [true; 19]);
        noted(&mut brake, [false; 81]);
        assert_eq!(brake.limit(2000), 2000);
        noted(&mut brake, [false; 19]);
        noted(&mut brake, [true; 19]);
        assert_eq!(brake.rests_until(), None);
        noted(&mut brake, [true]);
        assert_eq!(brake.rests_until(), Some(NOW.saturating_add(REST)));
        assert_eq!(brake.limit(2000), 0);
    }

    #[test]
    fn it_tries_a_few_before_it_goes_on() {
        let mut brake = Brake::default();
        noted(&mut brake, [true; 100]);
        // What was out when it stopped says nothing new.
        noted(&mut brake, [false; 200]);
        let end = NOW.saturating_add(REST);
        brake.tick(NOW);
        assert_eq!(brake.limit(2000), 0);
        brake.tick(end);
        assert_eq!((brake.limit(2000), brake.limit(3)), (10, 3));

        noted(&mut brake, [false; 8]);
        noted(&mut brake, [true; 2]);
        assert_eq!(brake.limit(2000), 0, "two of ten are too many");
        brake.tick(end);
        noted(&mut brake, [true]);
        noted(&mut brake, [false; 9]);
        assert_eq!(brake.limit(2000), 2000);
        noted(&mut brake, [true; 99]);
        assert_eq!(brake.limit(2000), 2000, "it counts from the start");
    }
}
