// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a shard learns about the data on its disk: what recovery cut or
//! wrote again, which ranges are damaged, and how far the scrubber is (ADR
//! 0010, ADR 0017).

use core::fmt;
use core::ops::Bound;
use core::time::Duration;
use std::sync::Arc;

use deras_io::Instant;
use deras_proto::{Offset, PartitionUid};
use deras_storage::{Corruption, Damage, PartitionRecovery};

use super::view::StreamView;

/// Bytes the scrubber reads at a time. Requests that arrive meanwhile wait
/// for one such read at most.
pub(super) const STEP_BYTES: u64 = 128 * 1024;

/// How long after a shard started its scrubber does, so that a node that
/// starts serves first.
const FIRST_PASS_AFTER: Duration = Duration::from_secs(60);

/// How often a pass begins at most: data at rest goes bad slowly, and a
/// small log would otherwise be read around the clock.
const PASS_INTERVAL: Duration = Duration::from_hours(24);

/// How long the scrubber waits when it finds the shard busy.
const BUSY_WAIT: Duration = Duration::from_millis(100);

/// How late a read may get before it no longer waits for a quiet moment. A
/// shard that is busy all day is scrubbed too, only later.
const MAX_WAIT: Duration = Duration::from_secs(5);

/// Something the operator should know about a partition's data, said once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    /// The stream's name.
    pub stream: Box<str>,
    /// The partition.
    pub partition: PartitionUid,
    /// What happened.
    pub what: Finding,
}

/// What a [`Notice`] says.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Finding {
    /// The log ended in a write that the last crash left incomplete, which
    /// recovery cut.
    TornTail {
        /// Where the log ends now.
        end: Offset,
        /// The bytes cut that held something.
        bytes: u64,
        /// What the first batch cut failed.
        corruption: Corruption,
    },
    /// The header of the newest segment was damaged and written again.
    HeaderRebuilt,
    /// The indexes of the newest segment could not be used and were built
    /// again from its batches.
    IndexRebuilt,
    /// Records the disk damaged: reads of them are refused.
    Damaged(Damage),
    /// The scrubber could not read the partition, and went on with the next.
    Unreadable(Box<str>),
    /// The partition does not serve its subscriptions.
    Unshared(Box<str>),
    /// The dead-letter stream does not take a subscription's dead letters.
    Undelivered {
        /// The subscription.
        subscription: Box<str>,
        /// Why.
        why: Box<str>,
        /// The only message that is refused, if the others are taken.
        only: Option<u64>,
    },
    /// The dead-letter stream takes them again.
    Delivered(Box<str>),
    /// Too many deliveries of the subscription failed, so it hands nothing
    /// out for a while.
    Rests(Box<str>),
    /// It tries a few messages.
    Tries(Box<str>),
    /// What was gone from the partition is not known, so some of it may be
    /// there again.
    Uncut(Box<str>),
}

impl Notice {
    /// Whether somebody should look at it, and not only know that a crash was
    /// cleaned up after or that all is well again.
    #[must_use]
    pub const fn is_warning(&self) -> bool {
        matches!(
            self.what,
            Finding::Damaged(_)
                | Finding::Unreadable(_)
                | Finding::HeaderRebuilt
                | Finding::Unshared(_)
                | Finding::Uncut(_)
                | Finding::Undelivered { .. }
                | Finding::Rests(_)
        )
    }
}

impl fmt::Display for Notice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stream {}, partition {}: ", self.stream, self.partition)?;
        match &self.what {
            Finding::TornTail {
                end,
                bytes,
                corruption,
            } => write!(
                f,
                "recovery cut an incomplete write of {bytes} bytes after offset {end} ({corruption})"
            ),
            Finding::HeaderRebuilt => {
                f.write_str("the header of the newest segment was damaged and is written again")
            }
            Finding::IndexRebuilt => f.write_str(
                "the indexes of the newest segment did not match it and are built again",
            ),
            Finding::Damaged(damage) => write!(
                f,
                "{damage}; reads of them fail with data_damaged, and every other offset is served"
            ),
            Finding::Unreadable(error) => {
                write!(
                    f,
                    "the scrubber cannot read it and goes on without it: {error}"
                )
            }
            Finding::Unshared(why) => f.write_str(why),
            Finding::Undelivered {
                subscription,
                why,
                only: Some(offset),
            } => write!(
                f,
                "the dead-letter stream does not take message {offset} of subscription \
                 {subscription}: {why}; it is kept and tried again every minute, and the others \
                 go on"
            ),
            Finding::Undelivered {
                subscription,
                why,
                only: None,
            } => write!(
                f,
                "the dead-letter stream does not take the dead letters of subscription \
                 {subscription}: {why}; they are kept and tried again"
            ),
            Finding::Delivered(subscription) => write!(
                f,
                "the dead-letter stream takes the dead letters of subscription {subscription} \
                 again"
            ),
            Finding::Rests(subscription) => write!(
                f,
                "subscription {subscription} hands nothing out for a minute, for as many of its \
                 last 100 deliveries failed as its pause_at_failures says"
            ),
            Finding::Tries(subscription) => write!(
                f,
                "subscription {subscription} tries 10 messages, and goes on if they fare better"
            ),
            Finding::Uncut(why) => write!(
                f,
                "its cut.state cannot be used ({why}); messages that a limit or a purge removed \
                 may be there again"
            ),
        }
    }
}

/// Counts of what a shard found on its disk since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StorageHealth {
    /// Damaged ranges known now, over every partition.
    pub damaged_ranges: u64,
    /// Bytes of batches the scrubber read and checked.
    pub scrubbed_bytes: u64,
    /// Passes of the scrubber over every partition.
    pub scrub_passes: u64,
    /// Times the scrubber could not read a partition.
    pub scrub_errors: u64,
    /// Bytes of batches read to open partitions.
    pub recovery_bytes: u64,
    /// Bytes cut from logs that a crash left with an incomplete write.
    pub torn_bytes: u64,
}

/// Where a shard's scrubber stands: whose turn it is and when.
#[derive(Debug)]
pub(super) struct ScrubRun {
    /// Bytes a second it may read; 0 turns it off.
    rate: u64,
    /// When the next read is due. `None` until the shard first asks.
    due: Option<Instant>,
    /// Not before, while the shard is busy.
    not_before: Instant,
    /// When the pass under way began.
    began: Instant,
    /// Where the next read starts: at a partition, after the last one done,
    /// or at the first.
    pub(super) turn: Bound<PartitionUid>,
}

impl ScrubRun {
    pub(super) const fn new(rate: u64) -> Self {
        Self {
            rate,
            due: None,
            not_before: Instant::ZERO,
            began: Instant::ZERO,
            turn: Bound::Unbounded,
        }
    }

    /// Sets the first pass at the first partition, `now`.
    pub(super) fn start(&mut self, now: Instant) {
        if self.rate > 0 && self.due.is_none() {
            let first = now.saturating_add(FIRST_PASS_AFTER);
            self.due = Some(first);
            self.began = first;
        }
    }

    /// When the next read may run, if the scrubber is on.
    pub(super) fn next_at(&self) -> Option<Instant> {
        self.due.map(|due| due.max(self.not_before))
    }

    /// Whether to read now. A `busy` shard comes first, for a while, and a
    /// `full` disk gets its room back first.
    pub(super) fn takes_turn(&mut self, busy: bool, full: bool, now: Instant) -> bool {
        let Some(due) = self
            .due
            .filter(|_| self.next_at().is_some_and(|at| at <= now))
        else {
            return false;
        };
        if full || (busy && now < due.saturating_add(MAX_WAIT)) {
            self.not_before = now.saturating_add(BUSY_WAIT);
            return false;
        }
        true
    }

    /// Notes `bytes` read, which set when the next read is due, counted from
    /// `now`: time spent waiting is not made up for.
    pub(super) fn spent(&mut self, bytes: u64, now: Instant) {
        let nanos = u128::from(bytes) * 1_000_000_000 / u128::from(self.rate.max(1));
        let pause = Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
        self.due = Some(now.saturating_add(pause));
    }

    /// Notes that every partition had its turn: the next pass starts a day
    /// after this one did.
    pub(super) fn finished_pass(&mut self) {
        self.turn = Bound::Unbounded;
        let next = self.began.saturating_add(PASS_INTERVAL);
        self.due = self.due.map(|due| due.max(next));
        self.began = self.due.unwrap_or(next);
    }
}

/// What opening a partition found that its operator should know.
pub(super) fn recovery_notices(
    stream: &Arc<StreamView>,
    partition: PartitionUid,
    recovery: &PartitionRecovery,
    end: Offset,
) -> impl Iterator<Item = Notice> {
    let active = recovery.log.active;
    let torn = active.and_then(|active| {
        active.torn.map(|corruption| Finding::TornTail {
            end,
            bytes: active.torn_bytes,
            corruption,
        })
    });
    let header = active.filter(|active| active.header_rebuilt);
    let index = active.filter(|active| active.index_rebuilt);
    let name = Arc::clone(stream);
    [
        torn,
        header.map(|_| Finding::HeaderRebuilt),
        index.map(|_| Finding::IndexRebuilt),
    ]
    .into_iter()
    .flatten()
    .map(move |what| Notice {
        stream: name.name.as_str().into(),
        partition,
        what,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_busy_shard_puts_a_read_off_for_a_while_only() {
        let mut scrub = ScrubRun::new(1);
        scrub.start(Instant::ZERO);
        let due = Instant::ZERO.saturating_add(FIRST_PASS_AFTER);
        assert!(!scrub.takes_turn(true, false, due));
        let late = due.saturating_add(MAX_WAIT);
        let before = Instant::from_nanos(late.as_nanos() - 1);
        assert!(!scrub.takes_turn(true, false, before));
        scrub.not_before = late;
        assert!(!scrub.takes_turn(true, true, late), "a full disk waits on");
        scrub.not_before = late;
        assert!(scrub.takes_turn(true, false, late));
    }
}
