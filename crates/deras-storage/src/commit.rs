// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Waiters for group commit: producers whose batches are appended but do not
//! count as written yet.
//!
//! A shard runs group commit as a loop. It takes every append that arrived,
//! appends each to its partition and parks its waiter here, then commits each
//! partition once: one sync covers every batch appended since the last one.
//! The waiters whose batches are now committed get their answer. Appends that
//! arrive during the sync wait for the next round, so the slower the disk,
//! the more batches each sync covers (PLAN 5.4).

use std::collections::VecDeque;

use deras_proto::Offset;

/// Waiters of one partition, in offset order, up to a fixed number.
///
/// ```
/// use deras_proto::Offset;
/// use deras_storage::PendingAppends;
///
/// let mut pending = PendingAppends::new(8);
/// pending.push(Offset::new(4), "first").unwrap();
/// pending.push(Offset::new(9), "second").unwrap();
/// // A commit made offsets below 5 written.
/// assert_eq!(pending.pop_committed(Offset::new(5)), Some("first"));
/// assert_eq!(pending.pop_committed(Offset::new(5)), None);
/// assert_eq!(pending.len(), 1);
/// ```
#[derive(Debug)]
pub struct PendingAppends<T> {
    queue: VecDeque<(Offset, T)>,
    capacity: usize,
}

impl<T> PendingAppends<T> {
    /// Room for `capacity` waiters, allocated now.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    /// Waiters parked now.
    #[must_use]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether no waiter is parked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Whether another waiter would be refused.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.queue.len() >= self.capacity
    }

    /// Parks `waiter` until the batch whose last offset is `last_offset` is
    /// committed.
    ///
    /// # Errors
    ///
    /// Gives the waiter back when the queue is full: the caller pushes back
    /// on the producer rather than wait without bound.
    ///
    /// # Panics
    ///
    /// If `last_offset` is below the last offset of a waiter already parked:
    /// a partition appends in offset order, so that is a bug.
    pub fn push(&mut self, last_offset: Offset, waiter: T) -> Result<(), T> {
        if self.is_full() {
            return Err(waiter);
        }
        if let Some(&(newest, _)) = self.queue.back() {
            assert!(
                last_offset > newest,
                "batches are appended in offset order: {last_offset} after {newest}"
            );
        }
        self.queue.push_back((last_offset, waiter));
        Ok(())
    }

    /// The oldest waiter whose batch is below `committed`, the partition's
    /// committed offset, if there is one.
    pub fn pop_committed(&mut self, committed: Offset) -> Option<T> {
        if self.queue.front()?.0 < committed {
            self.queue.pop_front().map(|(_, waiter)| waiter)
        } else {
            None
        }
    }

    /// The newest waiter whose batch the log discarded, if there is one: a
    /// full disk refused a write and the log dropped every batch from
    /// `discarded_from` on ([`StorageError::DiskFull`]). Each such waiter
    /// gets the retryable error as its answer; older waiters keep waiting
    /// for the next commit.
    ///
    /// [`StorageError::DiskFull`]: crate::StorageError::DiskFull
    pub fn pop_discarded(&mut self, discarded_from: Offset) -> Option<T> {
        if self.queue.back()?.0 >= discarded_from {
            self.queue.pop_back().map(|(_, waiter)| waiter)
        } else {
            None
        }
    }

    /// Takes every waiter, oldest first: when the partition fails, each gets
    /// the failure as its answer.
    pub fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
        self.queue.drain(..).map(|(_, waiter)| waiter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waiters_leave_in_order_once_committed() {
        let mut pending = PendingAppends::new(3);
        assert!(pending.is_empty() && !pending.is_full());
        pending.push(Offset::new(0), 'a').unwrap();
        pending.push(Offset::new(1), 'b').unwrap();
        pending.push(Offset::new(5), 'c').unwrap();
        assert_eq!(pending.len(), 3);
        assert!(!pending.is_empty() && pending.is_full());
        assert_eq!(pending.push(Offset::new(6), 'd'), Err('d'));
        assert_eq!(pending.pop_committed(Offset::ZERO), None);
        assert_eq!(pending.pop_committed(Offset::new(2)), Some('a'));
        assert_eq!(pending.pop_committed(Offset::new(2)), Some('b'));
        assert_eq!(pending.pop_committed(Offset::new(5)), None);
        assert_eq!(pending.pop_committed(Offset::new(6)), Some('c'));
        assert_eq!(pending.pop_committed(Offset::new(100)), None);
        assert!(pending.is_empty());
    }

    #[test]
    fn a_failed_partition_answers_every_waiter() {
        let mut pending = PendingAppends::new(4);
        pending.push(Offset::new(3), 1).unwrap();
        pending.push(Offset::new(4), 2).unwrap();
        assert_eq!(pending.drain().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(pending.len(), 0);
    }

    #[test]
    fn a_discard_answers_the_newest_waiters_only() {
        let mut pending = PendingAppends::new(4);
        pending.push(Offset::new(2), 'a').unwrap();
        pending.push(Offset::new(6), 'b').unwrap();
        pending.push(Offset::new(9), 'c').unwrap();
        // The log discarded every batch from offset 4 on: the batches of b
        // and c end there or later.
        assert_eq!(pending.pop_discarded(Offset::new(4)), Some('c'));
        assert_eq!(pending.pop_discarded(Offset::new(4)), Some('b'));
        assert_eq!(pending.pop_discarded(Offset::new(4)), None);
        assert_eq!(pending.len(), 1);
        // A batch ending exactly at the first discarded offset was discarded.
        assert_eq!(pending.pop_discarded(Offset::new(2)), Some('a'));
        assert_eq!(pending.pop_discarded(Offset::ZERO), None);
        // Waiters pushed after a discard queue up as before.
        pending.push(Offset::new(4), 'd').unwrap();
        assert_eq!(pending.pop_committed(Offset::new(5)), Some('d'));
    }

    #[test]
    #[should_panic(expected = "batches are appended in offset order")]
    fn offsets_never_go_back() {
        let mut pending = PendingAppends::new(4);
        pending.push(Offset::new(3), ()).unwrap();
        let _ = pending.push(Offset::new(3), ());
    }
}
