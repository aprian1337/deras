// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How many messages a consumer gets in a turn although there are fewer for
//! each: more once it shows that it gets many of them done at once
//! (ADR 0023).
//!
//! A push and the ack for it cost a consumer about as much as hundreds of
//! messages do, so large pieces leave it time for messages. But while a
//! consumer that takes long for each message works on a large piece, others
//! may have nothing to do. So the size follows what each consumer shows.

use core::time::Duration;

use deras_io::Instant;

/// What any consumer with room gets.
const LEAST: u32 = 8;

/// What none gets more than.
const MOST: u32 = 64;

/// How long a message may take after the one before it. With [`MOST`] of
/// them, the last one is done 16 ms after the first.
const EACH: Duration = Duration::from_micros(250);

/// How long the messages of a turn may be away, with the way there and back.
/// Nobody waits for longer than this for a consumer that is not as quick any
/// more.
const SOON: Duration = Duration::from_millis(50);

/// Turns that have to go well before the next are twice as large.
const PROOF: u32 = 4;

/// What a consumer showed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Pace {
    at_once: u32,
    /// Turns that went well since that changed.
    went_well: u32,
    /// When it got messages last.
    gave_at: Instant,
    turn: Turn,
}

/// The turn that is looked at. Others may go on beside it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Turn {
    /// When its messages should be acked.
    until: Instant,
    /// How many messages it had.
    size: u32,
    /// How many of them are out.
    left: u32,
    /// Messages that were out before it.
    before: u32,
    /// Whether one of its messages was acked.
    acked: bool,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            at_once: LEAST,
            went_well: 0,
            gave_at: Instant::ZERO,
            turn: Turn::default(),
        }
    }
}

impl Pace {
    /// How many messages may go to a consumer that has `out` of the
    /// `records` it may hold.
    ///
    /// Half of what it may hold is what it handles at the same time, so none
    /// of these waits for another one. Who is quick need not care.
    pub(super) fn at_once(&self, records: u32, out: u32) -> u32 {
        let most = if self.is_quick() {
            records
        } else {
            records / 2
        };
        most.saturating_sub(out).min(self.at_once)
    }

    /// Whether it showed that it gets many messages done at once.
    const fn is_quick(&self) -> bool {
        self.at_once > LEAST
    }

    /// Whether a consumer with this much room left is better off with more
    /// messages once it has half of what it may hold done. It works on the
    /// others until then, and gets one large piece in place of small ones.
    pub(super) const fn waits_for_room(&self, room: u32, records: u32, out: u32) -> bool {
        self.is_quick() && out > 0 && room < records / 2
    }

    /// When it has had as long for its latest messages as somebody quick
    /// takes.
    pub(super) fn review_at(&self) -> Instant {
        self.gave_at.saturating_add(SOON)
    }

    /// Notes that it got `given` messages and had `before`.
    pub(super) fn gave(&mut self, given: u32, before: u32, now: Instant) {
        if given > 0 {
            self.gave_at = now;
        }
        if self.turn.left == 0 && given >= LEAST {
            self.turn = Turn {
                until: now.saturating_add(SOON),
                size: given,
                left: given,
                before,
                acked: false,
            };
        }
    }

    /// Notes that it acked a message.
    pub(super) fn acked(&mut self, now: Instant) {
        let turn = &mut self.turn;
        if turn.before > 0 {
            turn.before -= 1;
            return;
        }
        if turn.left == 0 {
            return;
        }
        if !turn.acked {
            turn.acked = true;
            turn.until = turn.until.min(now.saturating_add(EACH * turn.size));
        }
        // The first one may come too late as well.
        if turn.until < now {
            self.slow();
            return;
        }
        turn.left -= 1;
        if turn.left == 0 && turn.size >= self.at_once && self.at_once < MOST {
            self.went_well += 1;
            if self.went_well == PROOF {
                self.went_well = 0;
                self.at_once *= 2;
            }
        }
    }

    /// Notes that it took long, or that a message did not go well.
    pub(super) fn slow(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    /// Takes a turn of `given` messages, acked `each` after one another,
    /// `away` after they left. Returns when that was over.
    fn turn(pace: &mut Pace, given: u32, now: Instant, away: Duration, each: Duration) -> Instant {
        pace.gave(given, 0, now);
        let mut now = now.saturating_add(away);
        for n in 0..given {
            if n > 0 {
                now = now.saturating_add(each);
            }
            pace.acked(now);
        }
        now
    }

    #[test]
    fn who_is_quick_gets_more_and_more_up_to_a_limit() {
        let mut pace = Pace::default();
        let mut now = Instant::ZERO;
        let mut sizes = Vec::new();
        for _ in 0..20 {
            let size = pace.at_once(1000, 0);
            now = turn(&mut pace, size, now, 50 * MS, Duration::ZERO);
            sizes.push(size);
        }
        let all = [[8; 4], [16; 4], [32; 4], [64; 4], [64; 4]].concat();
        assert_eq!(sizes, all);
        // Turns that are smaller than they may be show nothing.
        let mut pace = Pace::default();
        for _ in 0..4 {
            now = turn(&mut pace, 8, now, MS, EACH);
        }
        assert_eq!(pace.at_once(1000, 0), 16);
        for _ in 0..20 {
            now = turn(&mut pace, 15, now, MS, EACH);
        }
        assert_eq!(pace.at_once(1000, 0), 16);
    }

    #[test]
    fn who_takes_long_gets_as_few_as_all() {
        let quick = || {
            let mut pace = Pace::default();
            let mut now = Instant::ZERO;
            for _ in 0..4 {
                now = turn(&mut pace, 8, now, MS, Duration::ZERO);
            }
            assert!(pace.is_quick());
            (pace, now)
        };
        // One message after the other.
        let (mut pace, now) = quick();
        turn(&mut pace, 16, now, MS, EACH + MS / 100);
        assert!(pace.is_quick(), "the last one is the 15th after the first");
        turn(&mut pace, 16, now, MS, EACH + MS / 10);
        assert!(!pace.is_quick());
        // All at the same time.
        let (mut pace, now) = quick();
        turn(&mut pace, 16, now, 51 * MS, Duration::ZERO);
        assert_eq!(pace, Pace::default());
    }

    /// Three turns that go well do not count once one did not.
    #[test]
    fn it_has_to_go_well_several_times_in_a_row() {
        let mut pace = Pace::default();
        let mut now = Instant::ZERO;
        for n in 0..40 {
            let each = if n % 4 == 3 { MS } else { Duration::ZERO };
            now = turn(&mut pace, 8, now, MS, each);
            assert!(!pace.is_quick());
        }
    }

    #[test]
    fn messages_from_before_a_turn_do_not_count_for_it() {
        let mut pace = Pace::default();
        let mut now = Instant::ZERO;
        for _ in 0..4 {
            pace.gave(8, 3, now);
            // A turn beside it is not looked at.
            pace.gave(9, 11, now);
            for _ in 0..3 {
                pace.acked(now.saturating_add(MS));
            }
            now = now.saturating_add(40 * MS);
            for _ in 0..8 {
                pace.acked(now);
            }
        }
        assert!(pace.is_quick());
    }

    #[test]
    fn who_is_quick_may_hold_all_of_it_and_waits_for_room() {
        let mut pace = Pace::default();
        assert_eq!(pace.at_once(16, 0), 8);
        assert_eq!(pace.at_once(16, 5), 3);
        assert_eq!(pace.at_once(16, 9), 0);
        assert!(!pace.waits_for_room(1, 16, 15));
        for _ in 0..4 {
            turn(&mut pace, 8, Instant::ZERO, MS, Duration::ZERO);
        }
        assert_eq!(pace.at_once(16, 0), 16);
        assert_eq!(pace.at_once(16, 5), 11);
        assert!(pace.waits_for_room(7, 16, 9));
        assert!(!pace.waits_for_room(8, 16, 8));
        assert!(!pace.waits_for_room(1, 16, 0), "it has nothing to do");
        assert_eq!(pace.review_at(), Instant::ZERO.saturating_add(SOON));
        pace.gave(0, 16, Instant::ZERO.saturating_add(MS));
        assert_eq!(pace.review_at(), Instant::ZERO.saturating_add(SOON));
    }
}
