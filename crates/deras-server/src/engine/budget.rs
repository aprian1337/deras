// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Limits on the memory of requests and answers under way.
//!
//! A client decides how much it sends and how much it asks for, but not how
//! fast the disk takes the one or its own network the other. What is under
//! way in between is held in memory, so each shard counts it: every buffer
//! of batches carries a [`Claim`] on a [`Budget`] for as long as it lives,
//! on whichever shard that is. Once the budget is used up, connections stop
//! taking in requests, and partitions stop pushing, until claims are gone.

use core::task::{Context, Poll, Waker};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Bytes that may be under way at a time, and those that are.
#[derive(Clone, Debug)]
pub struct Budget(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    limit: usize,
    used: AtomicUsize,
    /// Whether someone waits for a claim to end.
    awaited: AtomicBool,
    waiting: Mutex<Vec<Waker>>,
}

/// A part of a [`Budget`], and of one reader's share if it has one, given
/// back when dropped.
#[derive(Debug, Default)]
pub struct Claim(Option<Held>);

#[derive(Debug)]
struct Held {
    budget: Arc<Shared>,
    share: Option<Share>,
    bytes: usize,
}

/// Bytes under way to one reader.
#[derive(Clone, Debug, Default)]
pub(super) struct Share(Arc<AtomicUsize>);

/// Claims are equal when they hold as many bytes.
impl PartialEq for Claim {
    fn eq(&self, other: &Self) -> bool {
        let bytes = |claim: &Self| claim.0.as_ref().map_or(0, |held| held.bytes);
        bytes(self) == bytes(other)
    }
}

impl Eq for Claim {}

impl Claim {
    /// Claims `bytes` more, if this is a claim on something.
    pub(crate) fn grow(&mut self, bytes: usize) {
        if let Some(held) = &mut self.0 {
            held.bytes += bytes;
            held.budget.used.fetch_add(bytes, Ordering::SeqCst);
            if let Some(share) = &held.share {
                share.0.fetch_add(bytes, Ordering::SeqCst);
            }
        }
    }

    /// A claim on nothing.
    #[must_use]
    pub const fn none() -> Self {
        Self(None)
    }
}

impl Share {
    pub(super) fn used(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Budget {
    /// A budget of `limit` bytes, none of them used.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Shared {
            limit,
            used: AtomicUsize::new(0),
            awaited: AtomicBool::new(false),
            waiting: Mutex::default(),
        }))
    }

    /// Bytes claimed now.
    #[must_use]
    pub fn used(&self) -> usize {
        self.0.used.load(Ordering::SeqCst)
    }

    /// Whether as much is claimed as may be.
    #[must_use]
    pub fn is_spent(&self) -> bool {
        self.used() >= self.0.limit
    }

    /// Claims `bytes`. This never fails, since the memory is in use already:
    /// who is about to use more asks [`is_spent`](Self::is_spent) first, and
    /// goes past the limit by one buffer at most.
    #[must_use]
    pub fn claim(&self, bytes: usize) -> Claim {
        self.claim_for(None, bytes)
    }

    /// Claims `bytes` that count as `share`'s too.
    pub(super) fn claim_for(&self, share: Option<&Share>, bytes: usize) -> Claim {
        self.0.used.fetch_add(bytes, Ordering::SeqCst);
        if let Some(share) = share {
            share.0.fetch_add(bytes, Ordering::SeqCst);
        }
        Claim(Some(Held {
            budget: Arc::clone(&self.0),
            share: share.cloned(),
            bytes,
        }))
    }

    /// Asks to be told of the next claim that ends, and says whether one
    /// ended since this was last called. What the caller waits for must be
    /// looked at after this, or it could come unseen.
    pub(super) fn await_change(&self) -> bool {
        !self.0.awaited.swap(true, Ordering::SeqCst)
    }

    /// Whether a claim ended since [`await_change`](Self::await_change).
    pub(super) fn changed(&self) -> bool {
        !self.0.awaited.load(Ordering::SeqCst)
    }

    /// Ready once a claim ended since [`await_change`](Self::await_change).
    pub(super) fn poll_changed(&self, cx: &mut Context<'_>) -> Poll<()> {
        {
            let mut waiting = self
                .0
                .waiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !waiting.iter().any(|waker| waker.will_wake(cx.waker())) {
                waiting.push(cx.waker().clone());
            }
        }
        if self.changed() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// Ready while the budget is not spent.
    pub(crate) fn poll_room(&self, cx: &mut Context<'_>) -> Poll<()> {
        while self.is_spent() {
            self.await_change();
            if self.is_spent() && self.poll_changed(cx).is_pending() {
                return Poll::Pending;
            }
        }
        Poll::Ready(())
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::SeqCst);
        if let Some(share) = &self.share {
            share.0.fetch_sub(self.bytes, Ordering::SeqCst);
        }
        // The swap comes after the bytes are back, so whoever sees the
        // change sees the room too.
        if self.budget.awaited.load(Ordering::SeqCst)
            && self.budget.awaited.swap(false, Ordering::SeqCst)
        {
            let wakers = core::mem::take(
                &mut *self
                    .budget
                    .waiting
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
            );
            for waker in wakers {
                waker.wake();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;
    use std::task::Wake;

    #[derive(Default)]
    struct Count(AtomicU32);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_claim_holds_its_bytes_until_it_is_dropped() {
        let budget = Budget::new(10);
        let share = Share::default();
        let one = budget.claim(4);
        let two = budget.claim_for(Some(&share), 6);
        assert_eq!((budget.used(), share.used()), (10, 6));
        assert!(budget.is_spent());
        drop(two);
        assert_eq!((budget.used(), share.used()), (4, 0));
        assert!(!budget.is_spent());
        drop(one);
        drop(Claim::default());
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn a_claim_grows_with_what_it_is_for() {
        let budget = Budget::new(10);
        let share = Share::default();
        let mut claim = budget.claim_for(Some(&share), 4);
        assert_eq!(claim, budget.claim(4));
        claim.grow(3);
        assert_eq!((budget.used(), share.used()), (7, 7));
        assert_ne!(claim, budget.claim(4));
        assert_eq!(claim, budget.claim(7));
        drop(claim);
        assert_eq!((budget.used(), share.used()), (0, 0));
        let mut nothing = Claim::none();
        nothing.grow(3);
        assert_eq!(nothing, Claim::none());
    }

    #[test]
    fn those_who_wait_for_room_are_woken_when_there_is_some() {
        let budget = Budget::new(10);
        let count = Arc::new(Count::default());
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        assert!(budget.poll_room(&mut cx).is_ready());
        let (large, small) = (budget.claim(10), budget.claim(1));
        assert!(budget.poll_room(&mut cx).is_pending());
        assert!(budget.poll_room(&mut cx).is_pending());
        assert_eq!(budget.0.waiting.lock().unwrap().len(), 1, "registered once");
        drop(small);
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert!(budget.poll_room(&mut cx).is_pending(), "still spent");
        drop(large);
        assert_eq!(count.0.load(Ordering::SeqCst), 2);
        assert!(budget.poll_room(&mut cx).is_ready());
        drop(budget.claim(1));
        assert_eq!(count.0.load(Ordering::SeqCst), 2, "nobody waits now");
    }

    #[test]
    fn a_change_is_seen_from_the_moment_it_is_awaited() {
        let budget = Budget::new(10);
        let mut cx = Context::from_waker(Waker::noop());
        let claim = budget.claim(1);
        assert!(budget.await_change());
        assert!(!budget.await_change());
        assert!(!budget.changed());
        assert!(budget.poll_changed(&mut cx).is_pending());
        drop(claim);
        assert!(budget.changed());
        assert!(budget.poll_changed(&mut cx).is_ready());
        assert!(budget.await_change());
    }
}
