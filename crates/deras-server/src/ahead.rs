// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A node's clock moved ahead of the machine's, for tests that would
//! otherwise wait for a lock, a delay or a retention time to run out.
//!
//! Only the partitions go by it, with all that they do on time.
//! Connections keep the machine's clock, so that none of them times out when
//! the node's moves.

use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Waker;
use std::time::Duration;

use deras_io::Instant;
use futures_util::task::AtomicWaker;

/// How far a node is ahead, which its shards share.
#[derive(Debug)]
pub(crate) struct Ahead {
    nanos: AtomicU64,
    shards: Vec<Follower>,
}

/// A shard that follows the clock.
#[derive(Debug, Default)]
struct Follower {
    /// Where the clock was when its partitions last did what was due.
    done: AtomicU64,
    waker: AtomicWaker,
}

impl Ahead {
    /// A clock that is `by` ahead, for `shards` shards.
    pub(crate) fn new(by: Duration, shards: usize) -> Self {
        Self {
            nanos: AtomicU64::new(nanos(by)),
            shards: (0..shards).map(|_| Follower::default()).collect(),
        }
    }

    pub(crate) fn by(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Ordering::Acquire))
    }

    /// Moves the clock on, wakes the shards, and returns where it is now.
    pub(crate) fn advance(&self, by: Duration) -> Duration {
        let moved = |now: u64| Some(now.saturating_add(nanos(by)));
        let before = self
            .nanos
            .try_update(Ordering::AcqRel, Ordering::Acquire, moved)
            .unwrap_or_default();
        for shard in &self.shards {
            shard.waker.wake();
        }
        Duration::from_nanos(before.saturating_add(nanos(by)))
    }

    /// Whether every shard did what was due at `at`.
    pub(crate) fn followed(&self, at: Duration) -> bool {
        let at = nanos(at);
        self.shards
            .iter()
            .all(|shard| shard.done.load(Ordering::Acquire) >= at)
    }

    /// Notes that shard `index` did what was due at `at`.
    pub(crate) fn follow(&self, index: usize, at: Duration) {
        if let Some(shard) = self.shards.get(index) {
            shard.done.store(nanos(at), Ordering::Release);
        }
    }

    /// Whether the clock is no longer at `at`. Shard `index` is woken with
    /// `waker` when it moves.
    pub(crate) fn moved(&self, index: usize, at: Duration, waker: &Waker) -> bool {
        // Registered before the look, so a move in between wakes it.
        if let Some(shard) = self.shards.get(index) {
            shard.waker.register(waker);
        }
        self.by() != at
    }
}

/// `now` on a clock that is `by` ahead.
pub(crate) fn later(now: Instant, by: Duration) -> Instant {
    now.saturating_add(by)
}

/// The machine's time when the node's, `by` ahead, is `at`.
pub(crate) fn earlier(at: Instant, by: Duration) -> Instant {
    Instant::from_nanos(at.as_nanos().saturating_sub(nanos(by)))
}

fn nanos(by: Duration) -> u64 {
    u64::try_from(by.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn a_move_is_followed_once_every_shard_did_its_work() {
        let ahead = Ahead::new(SECOND, 2);
        assert_eq!(ahead.by(), SECOND);
        assert!(!ahead.moved(0, SECOND, Waker::noop()));
        let at = ahead.advance(2 * SECOND);
        assert_eq!((at, ahead.by()), (3 * SECOND, 3 * SECOND));
        assert!(ahead.moved(0, SECOND, Waker::noop()));
        ahead.follow(0, at);
        assert!(!ahead.followed(at));
        ahead.follow(1, SECOND);
        assert!(!ahead.followed(at));
        ahead.follow(1, at);
        assert!(ahead.followed(at));
        // One it does not know changes nothing.
        ahead.follow(2, SECOND);
        assert!(ahead.followed(at));
        assert_eq!(ahead.advance(Duration::MAX), Duration::from_nanos(u64::MAX));
    }

    #[test]
    fn the_two_clocks_translate_into_each_other() {
        let now = Instant::from_nanos(5);
        let then = later(now, SECOND);
        assert_eq!(then.as_nanos(), 1_000_000_005);
        assert_eq!(earlier(then, SECOND), now);
        assert_eq!(earlier(now, SECOND), Instant::ZERO);
    }
}
