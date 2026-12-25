// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How much the server may send ahead: per consumer, and for all consumers
//! of a client together.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// An amount of records and bytes. It goes below zero, since a push may
/// overshoot its credit by one batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Amount {
    pub(crate) records: i64,
    pub(crate) bytes: i64,
}

impl Amount {
    pub(crate) const fn add(&mut self, other: Self) {
        self.records = self.records.saturating_add(other.records);
        self.bytes = self.bytes.saturating_add(other.bytes);
    }

    pub(crate) const fn less(self, other: Self) -> Self {
        Self {
            records: self.records.saturating_sub(other.records),
            bytes: self.bytes.saturating_sub(other.bytes),
        }
    }

    /// Whether giving this much back is worth a frame: it is over half of
    /// `share`, in records or in bytes. Of a share of one, all is half.
    pub(crate) const fn is_worth_a_frame(self, share: Self) -> bool {
        self.records > (share.records - 1) / 2 || self.bytes > (share.bytes - 1) / 2
    }

    /// Whether the server may push with this much credit.
    pub(crate) const fn allows_a_push(self) -> bool {
        self.records > 0 && self.bytes > 0
    }
}

/// Bytes of messages that every consumer of a client may hold together.
#[derive(Debug)]
pub(crate) struct ClientBudget {
    total: u64,
    /// What the consumers there are want, summed.
    wanted: AtomicU64,
}

impl ClientBudget {
    pub(crate) const fn new(total: u64) -> Self {
        Self {
            total,
            wanted: AtomicU64::new(0),
        }
    }
}

/// One consumer's part of the budget.
#[derive(Debug)]
pub(crate) struct Share {
    budget: Arc<ClientBudget>,
    records: u32,
    bytes: u64,
}

impl Share {
    pub(crate) fn new(budget: &Arc<ClientBudget>, records: u32, bytes: u64) -> Self {
        // A sum past u64 is a sum past any total.
        let _ = budget
            .wanted
            .try_update(Ordering::AcqRel, Ordering::Acquire, |wanted| {
                wanted.checked_add(bytes)
            });
        Self {
            budget: Arc::clone(budget),
            records,
            bytes,
        }
    }

    /// The bytes the consumer may hold now: what it asked for, or its part
    /// of the client's total when all consumers together ask for more.
    pub(crate) fn bytes(&self) -> u64 {
        let wanted = self.budget.wanted.load(Ordering::Acquire).max(self.bytes);
        if wanted <= self.budget.total {
            return self.bytes;
        }
        let part = u128::from(self.bytes) * u128::from(self.budget.total) / u128::from(wanted);
        u64::try_from(part).unwrap_or(self.bytes)
    }

    /// The part of one partition of `partitions`: at least what lets the
    /// server push one batch.
    pub(crate) fn of_partition(&self, partitions: u32) -> Amount {
        let partitions = partitions.max(1);
        Amount {
            records: i64::from((self.records / partitions).max(1)),
            bytes: i64::try_from((self.bytes() / u64::from(partitions)).max(1)).unwrap_or(i64::MAX),
        }
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        let _ = self
            .budget
            .wanted
            .try_update(Ordering::AcqRel, Ordering::Acquire, |wanted| {
                Some(wanted.saturating_sub(self.bytes))
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credit_is_given_back_once_it_is_half_of_the_share() {
        let amount = |records, bytes| Amount { records, bytes };
        let share = amount(100, 1000);
        for (records, bytes, worth) in [
            (0, 0, false),
            (49, 499, false),
            (50, 0, true),
            (0, 500, true),
            (50, 500, true),
            (-3, 499, false),
        ] {
            assert_eq!(amount(records, bytes).is_worth_a_frame(share), worth);
        }
        assert!(amount(1, 0).is_worth_a_frame(amount(1, 1000)));
        assert!(!amount(0, 0).is_worth_a_frame(amount(1, 1)));
    }

    #[test]
    fn consumers_share_what_the_client_may_hold() {
        let budget = Arc::new(ClientBudget::new(1000));
        let first = Share::new(&budget, 100, 600);
        assert_eq!(first.bytes(), 600);
        assert_eq!(
            first.of_partition(3),
            Amount {
                records: 33,
                bytes: 200
            }
        );
        let second = Share::new(&budget, 1, 1400);
        assert_eq!((first.bytes(), second.bytes()), (300, 700));
        assert_eq!(
            second.of_partition(5000),
            Amount {
                records: 1,
                bytes: 1
            }
        );
        drop(first);
        assert_eq!(second.bytes(), 1000);
        drop(second);
        assert_eq!(budget.wanted.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_push_needs_credit_in_both() {
        let amount = |records, bytes| Amount { records, bytes };
        assert!(amount(1, 1).allows_a_push());
        assert!(!amount(0, 1).allows_a_push());
        assert!(!amount(1, 0).allows_a_push());
        let mut held = amount(5, 10);
        held.add(amount(-7, 1));
        assert_eq!(held, amount(-2, 11));
        assert_eq!(held.less(amount(1, 1)), amount(-3, 10));
    }
}
