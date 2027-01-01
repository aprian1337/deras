// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How a share group behaves: its mode and the limits an operator sets.

use core::time::Duration;
use std::sync::Arc;

/// The longest a message can be delayed, by its producer or by a retry.
pub const MAX_DELAY: Duration = Duration::from_hours(90 * 24);

/// Who may get which message.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Mode {
    /// Any consumer gets any message.
    #[default]
    Shared,
    /// Messages of one key go out in order, one consumer at a time.
    KeyShared,
    /// The partition goes out in order to one consumer; the others stand by.
    Failover,
    /// As failover, but a second consumer is refused.
    Exclusive,
    /// A consumer group: each partition belongs to one member, in order, and
    /// has one committed offset instead of a state for each message (ADR
    /// 0019).
    Group,
}

impl Mode {
    /// Every mode.
    pub const ALL: [Self; 5] = [
        Self::Shared,
        Self::KeyShared,
        Self::Failover,
        Self::Exclusive,
        Self::Group,
    ];

    /// Its name on the wire and in commands.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::KeyShared => "key-shared",
            Self::Failover => "failover",
            Self::Exclusive => "exclusive",
            Self::Group => "group",
        }
    }

    /// Whether messages go out in an order that failures keep.
    #[must_use]
    pub const fn is_ordered(self) -> bool {
        !matches!(self, Self::Shared)
    }

    /// Whether one consumer at a time gets the whole partition.
    #[must_use]
    pub const fn has_one_active(self) -> bool {
        matches!(self, Self::Failover | Self::Exclusive)
    }
}

/// How long a message waits after a delivery failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Retry {
    /// Twice as long after each delivery, from `min` to `max`. The wait is
    /// drawn between half of that and all of it, so that messages that
    /// failed together do not come back together.
    Exponential {
        /// After the first delivery.
        min: Duration,
        /// At most.
        max: Duration,
    },
    /// These waits, one after each delivery; the last one repeats.
    Schedule(Arc<[Duration]>),
}

impl Retry {
    /// 1 second to 5 minutes.
    pub const DEFAULT: Self = Self::Exponential {
        min: Duration::from_secs(1),
        max: Duration::from_mins(5),
    };

    /// The wait after `deliveries` of them, with `random` for the jitter.
    #[must_use]
    pub fn delay(&self, deliveries: u32, random: u64) -> Duration {
        let before = deliveries.saturating_sub(1);
        match self {
            Self::Exponential { min, max } => {
                let full = min.saturating_mul(1 << before.min(31)).min(*max);
                let half = full / 2;
                // 2^16 steps between the half and the whole.
                let [high, low, ..] = random.to_le_bytes();
                let part = u32::from(u16::from_be_bytes([high, low]));
                half + full.saturating_sub(half) * part / 0xffff
            }
            Self::Schedule(waits) => {
                let at = usize::try_from(before).unwrap_or(usize::MAX);
                waits
                    .get(at)
                    .or(waits.last())
                    .copied()
                    .unwrap_or(Duration::ZERO)
            }
        }
    }
}

/// What an operator sets for a subscription, for each of its partitions.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupConfig {
    /// Who may get which message.
    pub mode: Mode,
    /// Messages out at once, over all consumers.
    pub max_in_flight: u32,
    /// Messages out at once with one consumer, whatever it asks for.
    pub max_in_flight_per_consumer: u32,
    /// Consumers attached at once, or 0 for any number.
    pub max_consumers: u32,
    /// Messages kept beside the window: those that wait, and those that the
    /// window left behind.
    pub max_strays: u32,
    /// The shortest lock a consumer gets.
    pub lock_min: Duration,
    /// The longest lock a consumer gets.
    pub lock_max: Duration,
    /// Deliveries of one message before it is dying, or 0 for no limit.
    pub max_deliveries: u32,
    /// How long a message waits after a failed delivery.
    pub retry: Retry,
    /// Whether a dying message goes to a dead-letter stream. Otherwise it is
    /// dropped, and counted.
    pub dead_letter: bool,
    /// Whether an expired message goes there too, instead of being dropped.
    pub dead_letter_expired: bool,
    /// Whether nothing is handed out for now.
    pub paused: bool,
    /// Failures among a hundred deliveries at which nothing is handed out for
    /// a minute, or 0 for no limit.
    pub pause_at_failures: u32,
}

impl GroupConfig {
    /// The defaults of PLAN 5.17.
    pub const DEFAULT: Self = Self {
        mode: Mode::Shared,
        max_in_flight: 2000,
        max_in_flight_per_consumer: 1000,
        max_consumers: 0,
        max_strays: 100_000,
        lock_min: Duration::from_secs(1),
        lock_max: Duration::from_hours(12),
        max_deliveries: 10,
        retry: Retry::DEFAULT,
        dead_letter: true,
        dead_letter_expired: false,
        paused: false,
        pause_at_failures: 0,
    };

    /// The most slots of the window: past them its front makes way.
    pub(super) const fn max_window(&self) -> usize {
        // Small in the tests, which fill it.
        let least = if cfg!(test) { 2 } else { 64 };
        self.max_in_flight as usize * 2 + least
    }
}

impl Default for GroupConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_backoff_doubles_up_to_its_limit_with_jitter_in_the_upper_half() {
        let retry = Retry::DEFAULT;
        for (deliveries, full) in [
            (0, 1),
            (1, 1),
            (2, 2),
            (3, 4),
            (9, 256),
            (10, 300),
            (99, 300),
        ] {
            let full = Duration::from_secs(full);
            assert_eq!(retry.delay(deliveries, 0), full / 2, "{deliveries}");
            assert_eq!(retry.delay(deliveries, u64::MAX), full, "{deliveries}");
            let some = retry.delay(deliveries, 0x80);
            assert!(some > full / 2 && some < full, "{deliveries}: {some:?}");
        }
    }

    #[test]
    fn a_window_is_twice_what_is_out_and_a_little_more() {
        let mut config = GroupConfig::DEFAULT;
        config.max_in_flight = 4;
        assert_eq!(config.max_window(), 10);
        assert_eq!(MAX_DELAY.as_secs(), 90 * 86_400);
    }

    #[test]
    fn a_schedule_repeats_its_last_wait() {
        let waits = [1, 10, 60].map(Duration::from_secs);
        let retry = Retry::Schedule(waits.into());
        let got: Vec<_> = (0..6).map(|n| retry.delay(n, 7).as_secs()).collect();
        assert_eq!(got, [1, 1, 10, 60, 60, 60]);
        assert_eq!(Retry::Schedule([].into()).delay(3, 7), Duration::ZERO);
    }

    #[test]
    fn modes_say_what_they_keep() {
        let kept = Mode::ALL.map(|mode| (mode.as_str(), mode.is_ordered(), mode.has_one_active()));
        assert_eq!(
            kept,
            [
                ("shared", false, false),
                ("key-shared", true, false),
                ("failover", true, true),
                ("exclusive", true, true),
                ("group", true, false),
            ]
        );
    }
}
