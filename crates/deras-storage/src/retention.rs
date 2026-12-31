// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Retention: how much of a partition's history its log keeps, and the I/O
//! budget that keeps deleting old segments from slowing down appends
//! (PLAN 4.1, 5.4).
//!
//! Retention deletes whole sealed segments, oldest first, and never the
//! active one. A segment is due when it is older than the time limit, or
//! when the log without it would still hold at least the size limit. Both
//! rules are those of Kafka's `retention.ms` and `retention.bytes`, so a
//! stream behaves the same through the Kafka gateway:
//!
//! - **By time**, a segment is due once its newest record, by timestamp, is
//!   more than `ms` milliseconds older than the wall clock. A record
//!   stamped in the future by its producer keeps its segment, and every
//!   segment after it, until the clock passes it.
//! - **By size**, a segment is due while the log holds more than `bytes`
//!   of batches without it. The log never shrinks below the limit, and can
//!   exceed it by less than one segment.
//!
//! Whoever reads a log can have a say too: a segment is due as well once
//! nobody needs its records ([`Retention::done_below`]), and never while
//! somebody does ([`Retention::held_from`]).
//!
//! Deleting stops at the first segment that is not due, so a log always
//! keeps an unbroken run of offsets from its start offset to its end.
//! Retention never deletes uncommitted batches, nor the active segment, but
//! it seals that one once it is the only one and all its records are too old:
//! perhaps no batch ever comes to roll it. So that a small limit is not
//! outweighed by one segment, a log that keeps little rolls sooner
//! ([`Retention::roll`]).
//!
//! Each [`PartitionLog::retain`](crate::PartitionLog::retain) call deletes
//! at most one segment and charges an [`IoBudget`] for it, so a shard runs
//! retention between foreground work, one bounded step at a time, and at a
//! bounded rate however far behind it is.

use core::fmt;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;

use deras_io::Instant;
use deras_proto::Offset;

use crate::policy::LogConfig;

/// How much history a partition keeps, by time, size, or both
/// (PLAN 4.1). A limit of `None` keeps everything by that rule.
///
/// ```
/// use core::num::NonZeroU64;
///
/// use deras_storage::Retention;
///
/// // Kafka's defaults: seven days, no size limit.
/// let retention = Retention::default();
/// assert_eq!(retention.ms, NonZeroU64::new(7 * 24 * 60 * 60 * 1000));
/// assert_eq!(retention.bytes, None);
/// assert_eq!(retention.to_string(), "604800000 ms, unlimited bytes");
///
/// let both = Retention::new(NonZeroU64::new(3_600_000), NonZeroU64::new(1 << 30));
/// assert_eq!(both.to_string(), "3600000 ms, 1073741824 bytes");
/// assert_eq!(Retention::UNLIMITED.to_string(), "unlimited");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Retention {
    /// A sealed segment is deleted once its newest record is more than this
    /// many milliseconds older than the wall clock.
    pub ms: Option<NonZeroU64>,
    /// Sealed segments are deleted, oldest first, while the log would still
    /// hold at least this many bytes of batches without them.
    pub bytes: Option<NonZeroU64>,
    /// A sealed segment with batches only below this offset is deleted,
    /// whatever the limits say.
    pub done_below: Option<Offset>,
    /// A segment with a batch at or past this offset is kept, whatever the
    /// limits say.
    pub held_from: Option<Offset>,
    /// Nobody writes to the log any more, so its active segment goes as well
    /// once it is past the time limit. While somebody writes, it stays: its
    /// records can carry any time, and the oldest would go as they come.
    pub is_quiet: bool,
}

impl Retention {
    /// Keeps seven days and no size limit, the defaults of Kafka's
    /// `retention.ms` and `retention.bytes`.
    pub const DEFAULT: Self = Self {
        ms: NonZeroU64::new(7 * 24 * 60 * 60 * 1000),
        ..Self::UNLIMITED
    };

    /// Keeps everything.
    pub const UNLIMITED: Self = Self {
        ms: None,
        bytes: None,
        done_below: None,
        held_from: None,
        is_quiet: false,
    };

    /// Retention with a time limit of `ms`, a size limit of `bytes`, or both.
    #[must_use]
    pub const fn new(ms: Option<NonZeroU64>, bytes: Option<NonZeroU64>) -> Self {
        Self {
            ms,
            bytes,
            ..Self::UNLIMITED
        }
    }

    /// Whether it never makes a segment due.
    #[must_use]
    pub const fn is_unlimited(&self) -> bool {
        self.ms.is_none() && self.bytes.is_none() && self.done_below.is_none()
    }

    /// The same, and nobody needs the records below `offset`.
    #[must_use]
    pub const fn done_below(mut self, offset: Offset) -> Self {
        self.done_below = Some(offset);
        self
    }

    /// The same, but somebody needs the records from `offset` on.
    #[must_use]
    pub const fn held_from(mut self, offset: Offset) -> Self {
        self.held_from = Some(offset);
        self
    }

    /// The same, for a log that nobody writes to any more.
    #[must_use]
    pub const fn quiet(mut self) -> Self {
        self.is_quiet = true;
        self
    }

    /// When a log under this retention rolls: as `config` says, or once a
    /// segment holds an eighth of what is kept, if that is less. A log can
    /// exceed its limits by one segment, so this is also how far. Segments of
    /// less than 16 MiB or a minute would cost more in files and syncs than
    /// they give back. A log whose records go once nobody needs them rolls at
    /// 64 MiB, so that they go soon.
    ///
    /// ```
    /// use core::num::NonZeroU64;
    ///
    /// use deras_proto::Offset;
    /// use deras_storage::{LogConfig, Retention};
    ///
    /// let config = LogConfig::default();
    /// let kept = |ms, bytes| Retention::new(NonZeroU64::new(ms), NonZeroU64::new(bytes));
    /// let day = 24 * 60 * 60 * 1000;
    /// assert_eq!(kept(day, 1 << 30).roll(&config).ms, day / 8);
    /// assert_eq!(kept(day, 1 << 30).roll(&config).bytes, 1 << 27);
    /// assert_eq!(kept(1, 1).roll(&config).bytes, 16 << 20);
    /// assert_eq!(Retention::UNLIMITED.roll(&config).bytes, 1 << 30);
    /// let queue = Retention::UNLIMITED.done_below(Offset::ZERO);
    /// assert_eq!(queue.roll(&config).bytes, 64 << 20);
    /// ```
    #[must_use]
    pub fn roll(&self, config: &LogConfig) -> Roll {
        const SHARE: u64 = 8;
        const LEAST_BYTES: u64 = 16 << 20;
        const LEAST_MS: u64 = 60_000;
        const DONE_BYTES: u32 = 64 << 20;
        let share = |limit: Option<NonZeroU64>, least: u64| {
            limit.map_or(u64::MAX, |limit| (limit.get() / SHARE).max(least))
        };
        let most = Roll::of(config);
        let bytes = u32::try_from(share(self.bytes, LEAST_BYTES)).unwrap_or(u32::MAX);
        let done = self.done_below.map_or(u32::MAX, |_| DONE_BYTES);
        Roll {
            bytes: bytes.min(done).min(most.bytes),
            ms: share(self.ms, LEAST_MS).min(most.ms),
        }
    }

    /// Whether a segment whose newest record is stamped `max_timestamp_ms`
    /// is past the time limit at wall time `wall_ms`.
    #[must_use]
    pub fn expired(&self, max_timestamp_ms: i64, wall_ms: i64) -> bool {
        let Some(ms) = self.ms else {
            return false;
        };
        // i128 holds the difference of any two i64 values.
        let age = i128::from(wall_ms) - i128::from(max_timestamp_ms);
        age > i128::from(ms.get())
    }

    /// Whether a log of `total` bytes of batches still holds at least the
    /// size limit without a segment of `segment` bytes.
    #[must_use]
    pub fn over_size(&self, total: u64, segment: u64) -> bool {
        let Some(bytes) = self.bytes else {
            return false;
        };
        total.saturating_sub(segment) >= bytes.get()
    }
}

/// When a log starts a new segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Roll {
    /// Before a batch would take the segment past this many bytes.
    pub bytes: u32,
    /// Before a batch that arrives this many milliseconds after the segment
    /// was created.
    pub ms: u64,
}

impl Roll {
    /// What `config` says.
    #[must_use]
    pub const fn of(config: &LogConfig) -> Self {
        Self {
            bytes: config.segment.max_segment_bytes,
            ms: config.segment_ms,
        }
    }
}

impl Default for Retention {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for Retention {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.ms, self.bytes) {
            (None, None) => f.write_str("unlimited"),
            (Some(ms), None) => write!(f, "{ms} ms, unlimited bytes"),
            (None, Some(bytes)) => write!(f, "unlimited time, {bytes} bytes"),
            (Some(ms), Some(bytes)) => write!(f, "{ms} ms, {bytes} bytes"),
        }
    }
}

/// Which retention rule deleted a segment. Every record retention drops is
/// dropped for one of these reasons, which the caller logs and counts
/// (PLAN 5.18).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RetentionReason {
    /// The log held more than the size limit without the segment.
    Size,
    /// The segment's newest record was older than the time limit.
    Time,
    /// Nobody needed its records any more.
    Done,
    /// All its records were removed one by one before (ADR 0020).
    Cut,
}

impl RetentionReason {
    /// The reason as a metric label and log field: `size`, `time`, `done` or
    /// `cut`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Size => "size",
            Self::Time => "time",
            Self::Done => "done",
            Self::Cut => "cut",
        }
    }
}

impl fmt::Display for RetentionReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A segment that retention deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RemovedSegment {
    /// The segment's first offset.
    pub base_offset: Offset,
    /// The offset after its last batch: the log's start offset now.
    pub next_offset: Offset,
    /// Bytes of batches it held.
    pub bytes: u64,
    /// Why it was deleted.
    pub reason: RetentionReason,
}

impl RemovedSegment {
    /// Offsets the segment held, so records dropped: `next_offset -
    /// base_offset`.
    #[must_use]
    pub const fn offsets(&self) -> u64 {
        self.next_offset.get() - self.base_offset.get()
    }
}

/// What one retention step did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Retained {
    /// No segment is due: the log is within its retention.
    Done,
    /// One segment was deleted; another may be due.
    Removed(RemovedSegment),
    /// A segment is due but the budget is spent; it can pay from
    /// `ready_at` on.
    Throttled {
        /// When the budget can pay for deleting a segment.
        ready_at: Instant,
    },
}

/// File system operations that deleting one segment costs: removing its log
/// and its two index files, then syncing the directory.
pub const SEGMENT_DELETE_OPS: u32 = 4;

/// A shard's budget for background file system work such as retention,
/// so that it cannot starve appends and reads of the disk (PLAN 5.4).
///
/// The budget pays for `rate` operations a second and saves up at most
/// `burst` of them while idle. It is a generic cell rate algorithm: one
/// timestamp, no timer, and the caller passes the time, so it runs the same
/// on a shard and in the simulator.
///
/// ```
/// use core::num::NonZeroU32;
/// use core::time::Duration;
///
/// use deras_io::Instant;
/// use deras_storage::IoBudget;
///
/// let rate = NonZeroU32::new(100).unwrap();
/// let burst = NonZeroU32::new(8).unwrap();
/// let mut budget = IoBudget::new(rate, burst);
/// let now = Instant::ZERO;
/// // A full burst at once, then one operation every 10 ms.
/// assert_eq!(budget.try_take(now, 8), Ok(()));
/// let ready_at = budget.try_take(now, 4).unwrap_err();
/// assert_eq!(ready_at, now.saturating_add(Duration::from_millis(40)));
/// assert_eq!(budget.try_take(ready_at, 4), Ok(()));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IoBudget {
    /// The cost of one operation.
    interval: Duration,
    /// How far ahead of now the budget may run: `burst` operations.
    tolerance: Duration,
    /// When the budget would be spent up to now if every operation taken so
    /// far had waited its turn: the theoretical arrival time.
    paid_until: Instant,
}

impl IoBudget {
    /// One background operation in 5 ms, and up to 32 saved: room for 50
    /// segment deletions a second and 8 at once after an idle spell.
    pub const DEFAULT: Self = Self::new(
        NonZeroU32::MIN.saturating_add(199),
        NonZeroU32::MIN.saturating_add(31),
    );

    /// A budget of `rate` operations a second, saving up at most `burst`.
    #[must_use]
    pub const fn new(rate: NonZeroU32, burst: NonZeroU32) -> Self {
        // At least one nanosecond per operation, so time always moves.
        let nanos = 1_000_000_000 / rate.get() as u64;
        let nanos = if nanos == 0 { 1 } else { nanos };
        let interval = Duration::from_nanos(nanos);
        Self {
            interval,
            tolerance: Duration::from_nanos(nanos * burst.get() as u64),
            paid_until: Instant::ZERO,
        }
    }

    /// The time one operation costs.
    #[must_use]
    pub const fn interval(&self) -> Duration {
        self.interval
    }

    /// Takes `ops` operations at `now`, or returns when there will be room
    /// for them, taking nothing. A request larger than the burst is paid
    /// once nothing is owed from earlier requests, so it is never refused
    /// forever.
    ///
    /// # Errors
    ///
    /// The instant from which `ops` operations fit in the budget.
    pub fn try_take(&mut self, now: Instant, ops: u32) -> Result<(), Instant> {
        let cost = self.interval.saturating_mul(ops);
        // An idle budget does not save more than the burst.
        let start = self.paid_until.max(now);
        let paid_until = start.saturating_add(cost);
        // The budget may run up to `tolerance` ahead of now, and a request
        // larger than that waits until the budget has caught up with now.
        let lead = cost.max(self.tolerance);
        let ready_at = Instant::from_nanos(
            paid_until
                .as_nanos()
                .saturating_sub(u64::try_from(lead.as_nanos()).unwrap_or(u64::MAX)),
        );
        if now < ready_at {
            return Err(ready_at);
        }
        self.paid_until = paid_until;
        Ok(())
    }
}

impl Default for IoBudget {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn nz32(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn the_default_keeps_seven_days_and_any_size() {
        assert_eq!(Retention::DEFAULT.ms, NonZeroU64::new(604_800_000));
        assert_eq!(Retention::DEFAULT.bytes, None);
        assert_eq!(Retention::default(), Retention::DEFAULT);
    }

    #[test]
    fn a_limit_or_an_end_of_use_makes_segments_due() {
        assert!(Retention::UNLIMITED.is_unlimited());
        assert!(Retention::UNLIMITED.held_from(Offset::ZERO).is_unlimited());
        let limited = [
            Retention::new(NonZeroU64::new(1), None),
            Retention::new(None, NonZeroU64::new(1)),
            Retention::UNLIMITED.done_below(Offset::ZERO),
        ];
        assert!(limited.iter().all(|retention| !retention.is_unlimited()));
        let roll = limited[2].roll(&LogConfig::default());
        assert_eq!(roll.bytes, 67_108_864, "soon enough to give it back");
    }

    #[test]
    fn time_limit_is_strict_and_survives_extreme_clocks() {
        let retention = Retention::new(NonZeroU64::new(1_000), None);
        assert!(!retention.expired(0, 1_000), "exactly the limit is kept");
        assert!(retention.expired(0, 1_001));
        assert!(!retention.expired(5_000, 0), "a future record is kept");
        assert!(retention.expired(i64::MIN, i64::MAX));
        assert!(!retention.expired(i64::MAX, i64::MIN));
        assert!(!Retention::UNLIMITED.expired(i64::MIN, i64::MAX));
    }

    #[test]
    fn size_limit_never_shrinks_the_log_below_it() {
        let retention = Retention::new(None, NonZeroU64::new(100));
        assert!(retention.over_size(150, 50), "100 bytes are left");
        assert!(!retention.over_size(150, 51), "99 bytes would be left");
        assert!(
            retention.over_size(100, 0),
            "an empty segment is always due"
        );
        assert!(!Retention::UNLIMITED.over_size(u64::MAX, 0));
    }

    #[test]
    fn reasons_have_stable_labels() {
        assert_eq!(RetentionReason::Size.to_string(), "size");
        assert_eq!(RetentionReason::Time.to_string(), "time");
        assert_eq!(
            Retention::new(None, NonZeroU64::new(5)).to_string(),
            "unlimited time, 5 bytes"
        );
    }

    #[test]
    fn budget_pays_a_burst_then_its_rate() {
        let mut budget = IoBudget::new(nz32(1_000), nz32(4));
        let t0 = Instant::from_nanos(5_000_000_000);
        for _ in 0..4 {
            assert_eq!(budget.try_take(t0, 1), Ok(()));
        }
        assert_eq!(budget.try_take(t0, 1), Err(t0.saturating_add(ms(1))));
        // A refusal takes nothing.
        assert_eq!(budget.try_take(t0, 1), Err(t0.saturating_add(ms(1))));
        assert_eq!(budget.try_take(t0.saturating_add(ms(1)), 1), Ok(()));
        // After an idle second, only the burst is saved.
        let later = t0.saturating_add(ms(1_000));
        for _ in 0..4 {
            assert_eq!(budget.try_take(later, 1), Ok(()));
        }
        assert!(budget.try_take(later, 1).is_err());
    }

    #[test]
    fn a_request_above_the_burst_waits_for_a_full_budget() {
        let mut budget = IoBudget::new(nz32(1_000), nz32(2));
        let t0 = Instant::from_nanos(1_000_000_000);
        assert_eq!(budget.try_take(t0, 5), Ok(()), "a full budget pays it");
        let ready = budget.try_take(t0, 5).unwrap_err();
        assert_eq!(ready, t0.saturating_add(ms(5)));
        assert_eq!(budget.try_take(ready, 5), Ok(()));
    }

    #[test]
    fn default_budget_allows_fifty_deletions_a_second() {
        let mut budget = IoBudget::DEFAULT;
        assert_eq!(budget.interval(), ms(5));
        let t0 = Instant::from_nanos(10_000_000_000);
        let mut deleted = 0;
        let mut now = t0;
        while now < t0.saturating_add(ms(10_000)) {
            match budget.try_take(now, SEGMENT_DELETE_OPS) {
                Ok(()) => deleted += 1,
                Err(ready_at) => now = ready_at,
            }
        }
        // 8 from the saved burst, then one every 20 ms: at 20 ms, 40 ms,
        // and so on up to 9,980 ms.
        assert_eq!(deleted, 8 + 499);
    }

    proptest! {
        /// However requests arrive, the operations paid in any window never
        /// exceed what the rate earns in it plus the burst, plus one
        /// request that a full budget let through.
        #[test]
        fn budget_never_exceeds_rate_plus_burst(
            rate in 1u32..10_000,
            burst in 1u32..64,
            steps in prop::collection::vec((0u64..5_000_000, 1u32..8), 1..200),
        ) {
            let mut budget = IoBudget::new(nz32(rate), nz32(burst));
            let interval = budget.interval().as_nanos();
            let mut now = Instant::from_nanos(1_000_000_000);
            let start = now;
            let mut paid = 0u128;
            let mut largest = 0u128;
            for (gap, ops) in steps {
                now = now.saturating_add(Duration::from_nanos(gap));
                match budget.try_take(now, ops) {
                    Ok(()) => {
                        paid += u128::from(ops);
                        largest = largest.max(u128::from(ops));
                    }
                    Err(ready_at) => prop_assert!(ready_at > now),
                }
            }
            let elapsed = now.saturating_duration_since(start).as_nanos();
            let earned = elapsed / interval + 1;
            prop_assert!(
                paid <= earned + u128::from(burst) + largest,
                "paid {paid} with {earned} earned, burst {burst}"
            );
        }

        /// A refused request always fits at the instant it was told.
        #[test]
        fn a_refusal_names_a_time_that_works(
            rate in 1u32..10_000,
            burst in 1u32..64,
            first in 1u32..100,
            second in 1u32..100,
        ) {
            let mut budget = IoBudget::new(nz32(rate), nz32(burst));
            let now = Instant::from_nanos(1_000_000_000);
            let _ = budget.try_take(now, first);
            if let Err(ready_at) = budget.try_take(now, second) {
                prop_assert_eq!(budget.try_take(ready_at, second), Ok(()));
            }
        }
    }
}
