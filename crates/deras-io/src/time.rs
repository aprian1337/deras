// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use core::fmt;
use core::time::Duration;

/// A point in time, in nanoseconds since the driver's epoch.
///
/// The epoch is chosen by the driver: process start for the production
/// runtime, zero for the simulator. Instants from different drivers are not
/// comparable. Unlike [`std::time::Instant`], this type can be constructed
/// freely, which is what lets the simulator control time.
///
/// ```
/// use core::time::Duration;
/// use deras_io::Instant;
///
/// let start = Instant::ZERO;
/// let later = start.checked_add(Duration::from_millis(5)).unwrap();
/// assert_eq!(later.saturating_duration_since(start), Duration::from_millis(5));
/// assert_eq!(start.saturating_duration_since(later), Duration::ZERO);
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(u64);

impl Instant {
    /// The driver's epoch.
    pub const ZERO: Self = Self(0);

    /// The latest representable instant, about 584 years after the epoch.
    pub const MAX: Self = Self(u64::MAX);

    /// Creates an instant from nanoseconds since the epoch.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Returns nanoseconds since the epoch.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Returns `self + duration`, or `None` if the result is past [`Instant::MAX`].
    #[must_use]
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_add(nanos).map(Self)
    }

    /// Returns `self + duration`, clamped to [`Instant::MAX`].
    #[must_use]
    pub fn saturating_add(self, duration: Duration) -> Self {
        self.checked_add(duration).unwrap_or(Self::MAX)
    }

    /// Returns the time elapsed from `earlier` to `self`, or zero if `earlier` is later.
    #[must_use]
    pub const fn saturating_duration_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

impl fmt::Display for Instant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = self.0 / 1_000_000_000;
        let nanos = self.0 % 1_000_000_000;
        write!(f, "{secs}.{nanos:09}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nanoseconds_round_trip() {
        assert_eq!(Instant::from_nanos(1_234_567).as_nanos(), 1_234_567);
    }

    #[test]
    fn adding_past_the_end_is_detected() {
        let near_end = Instant::from_nanos(u64::MAX - 1);
        assert_eq!(near_end.checked_add(Duration::from_nanos(2)), None);
        assert_eq!(
            near_end.saturating_add(Duration::from_secs(1)),
            Instant::MAX
        );
        assert_eq!(Instant::ZERO.checked_add(Duration::MAX), None);
    }

    #[test]
    fn displays_seconds_with_nanosecond_precision() {
        assert_eq!(
            Instant::from_nanos(1_500_000_000).to_string(),
            "1.500000000s"
        );
        assert_eq!(Instant::ZERO.to_string(), "0.000000000s");
    }
}
