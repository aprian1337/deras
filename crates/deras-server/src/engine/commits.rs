// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Commits that are under way while the shard goes on.
//!
//! If a step waited for its commits, every partition would wait for the
//! slowest write of any, and the shard's CPU would idle meanwhile. Instead a
//! partition leaves with its commit and comes back once it is written, and
//! the others go on. What arrives for it in between waits, and is covered by
//! its next commit, so a slower disk still makes for larger commits.

use core::fmt;
use core::ops::Bound;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::{BTreeMap, VecDeque};

use futures_util::stream::{FuturesUnordered, Stream};

use deras_proto::PartitionUid;

/// The most commits of a shard under way.
pub(super) const MOST: usize = 32;

/// A commit under way, which brings its partition back.
type Flight<T> = Pin<Box<dyn Future<Output = (PartitionUid, T)>>>;

/// The partitions of one shard that are away with their commits: each a `T`,
/// of which `K` has to be known meanwhile, and the work `W` waits.
pub(super) struct Commits<T, K, W> {
    flights: FuturesUnordered<Flight<T>>,
    away: BTreeMap<PartitionUid, Away<K, W>>,
    /// Queues of partitions that came back, for the next to leave.
    spare: Vec<VecDeque<W>>,
    /// The last partition that left.
    last: Option<PartitionUid>,
    /// How much work waits.
    waiting: usize,
    most: usize,
}

struct Away<K, W> {
    known: K,
    held: VecDeque<W>,
}

impl<T, K, W> fmt::Debug for Commits<T, K, W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Commits")
            .field("away", &self.away.len())
            .field("waiting", &self.waiting)
            .finish_non_exhaustive()
    }
}

impl<T, K, W> Commits<T, K, W> {
    /// None yet, and up to `most` at a time.
    pub(super) fn new(most: usize) -> Self {
        Self {
            flights: FuturesUnordered::new(),
            away: BTreeMap::new(),
            spare: Vec::new(),
            last: None,
            waiting: 0,
            most,
        }
    }

    /// Whether a commit is under way.
    pub(super) fn under_way(&self) -> bool {
        !self.away.is_empty()
    }

    /// Whether no more may leave until one is back.
    pub(super) fn is_full(&self) -> bool {
        self.away.len() >= self.most
    }

    /// How many partitions are away.
    pub(super) fn len(&self) -> usize {
        self.away.len()
    }

    /// How much work waits for partitions that are away.
    pub(super) const fn waiting(&self) -> usize {
        self.waiting
    }

    /// What is known of `partition`, if it is away.
    pub(super) fn away(&self, partition: PartitionUid) -> Option<&K> {
        self.away.get(&partition).map(|away| &away.known)
    }

    /// What is known of each that is away.
    pub(super) fn known(&self) -> impl Iterator<Item = &K> {
        self.away.values().map(|away| &away.known)
    }

    /// The first that is away from `from` on.
    pub(super) fn first_from(&self, from: Bound<PartitionUid>) -> Option<PartitionUid> {
        let range = (from, Bound::Unbounded);
        self.away.range(range).next().map(|(&uid, _)| uid)
    }

    /// Keeps `work` until `partition` is back, or hands it back if it is
    /// not away.
    pub(super) fn hold(&mut self, partition: PartitionUid, work: W) -> Option<W> {
        let Some(away) = self.away.get_mut(&partition) else {
            return Some(work);
        };
        away.held.push_back(work);
        self.waiting += 1;
        None
    }

    /// Has those of `here` that are `due` leave with their commits, each
    /// described by `known`, as many as there are places. They take turns, so
    /// that none waits for the same others again and again.
    pub(super) fn start<F>(
        &mut self,
        here: &mut BTreeMap<PartitionUid, T>,
        mut due: impl FnMut(&T) -> bool,
        known: impl Fn(&T) -> K,
        commit: impl Fn(T) -> F,
    ) where
        F: Future<Output = T> + 'static,
    {
        let after = self.last.map_or(Bound::Unbounded, Bound::Excluded);
        let upto = self.last.map_or(Bound::Unbounded, Bound::Included);
        let rest = self.last.is_some().then_some((Bound::Unbounded, upto));
        for range in [Some((after, Bound::Unbounded)), rest]
            .into_iter()
            .flatten()
        {
            if self.is_full() {
                return;
            }
            let places = self.most - self.away.len();
            for (uid, partition) in here
                .extract_if(range, |_, partition| due(partition))
                .take(places)
            {
                let away = Away {
                    known: known(&partition),
                    held: self.spare.pop().unwrap_or_default(),
                };
                self.away.insert(uid, away);
                self.last = Some(uid);
                let commit = commit(partition);
                self.flights
                    .push(Box::pin(async move { (uid, commit.await) }));
            }
        }
    }

    /// The next partition to come back; the work that waited for it goes to
    /// the end of `work`. Pending while some are away and none came, and
    /// `None` when none is.
    pub(super) fn poll_landed(
        &mut self,
        cx: &mut Context<'_>,
        work: &mut VecDeque<W>,
    ) -> Poll<Option<(PartitionUid, T)>> {
        let landed = core::task::ready!(Pin::new(&mut self.flights).poll_next(cx));
        if let Some((partition, _)) = &landed
            && let Some(mut away) = self.away.remove(partition)
        {
            self.waiting -= away.held.len();
            work.append(&mut away.held);
            self.spare.push(away.held);
        }
        Poll::Ready(landed)
    }
}

#[cfg(test)]
mod tests {
    use core::future::{pending, poll_fn, ready};

    use deras_io::mem::block_on;

    use super::*;

    fn here(count: u128) -> BTreeMap<PartitionUid, u128> {
        (0..count).map(|i| (PartitionUid::new(i), i)).collect()
    }

    fn land(commits: &mut Commits<u128, u128, u8>, work: &mut VecDeque<u8>) -> Option<u128> {
        let landed = block_on(poll_fn(|cx| commits.poll_landed(cx, work)));
        landed.map(|(uid, partition)| {
            assert_eq!(uid, PartitionUid::new(partition));
            partition
        })
    }

    #[test]
    fn partitions_take_turns_when_there_are_more_than_places() {
        let mut here = here(40);
        let mut commits = Commits::new(32);
        commits.start(&mut here, |_| true, |&i| i, ready);
        assert!(commits.is_full());
        assert_eq!((commits.len(), here.len()), (32, 8));
        assert_eq!(here.keys().next(), Some(&PartitionUid::new(32)));

        // All are due again once they are back, and the last ones go first.
        let mut work = VecDeque::new();
        while let Some(partition) = land(&mut commits, &mut work) {
            here.insert(PartitionUid::new(partition), partition);
        }
        assert!(!commits.under_way());
        commits.start(&mut here, |_| true, |&i| i, ready);
        let left: Vec<_> = here.values().copied().collect();
        assert_eq!(left, (24..32).collect::<Vec<_>>());
    }

    #[test]
    fn only_those_that_are_due_leave() {
        let mut here = here(4);
        let mut commits: Commits<_, _, u8> = Commits::new(32);
        commits.start(&mut here, |i| i % 2 == 1, |&i| 10 * i, |_| pending());
        assert_eq!(here.len(), 2);
        assert_eq!(commits.away(PartitionUid::new(1)), Some(&10));
        assert_eq!(commits.away(PartitionUid::new(2)), None);
        assert_eq!(commits.known().copied().collect::<Vec<_>>(), [10, 30]);
        let first = |from| commits.first_from(from);
        assert_eq!(first(Bound::Unbounded), Some(PartitionUid::new(1)));
        let after = Bound::Excluded(PartitionUid::new(1));
        assert_eq!(first(after), Some(PartitionUid::new(3)));
        assert!(!commits.is_full());
    }

    #[test]
    fn work_waits_for_its_partition_in_order() {
        let mut here = here(2);
        let mut commits = Commits::new(32);
        commits.start(&mut here, |&i| i == 0, |&i| i, ready);
        let (away, other) = (PartitionUid::new(0), PartitionUid::new(1));
        assert_eq!(commits.hold(away, 1), None);
        assert_eq!(commits.hold(away, 2), None);
        assert_eq!(commits.hold(other, 3), Some(3), "it is here");
        assert_eq!(commits.waiting(), 2);
        let shown = format!("{commits:?}");
        assert!(shown.contains("away: 1, waiting: 2"), "{shown}");
        let mut work = VecDeque::from([0]);
        assert_eq!(land(&mut commits, &mut work), Some(0));
        assert_eq!(work, [0, 1, 2]);
        assert_eq!(commits.waiting(), 0);
        assert_eq!(land(&mut commits, &mut work), None);
    }
}
