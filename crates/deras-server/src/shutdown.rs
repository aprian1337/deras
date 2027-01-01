// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Shutdown signalling inside one shard, and the small future combinator the
//! shard uses to race work against it.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Waker};

use futures_util::task::AtomicWaker;

/// A shard-local flag that, once set, wakes every task waiting on it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Shutdown(Rc<Inner>);

#[derive(Debug, Default)]
struct Inner {
    triggered: Cell<bool>,
    waiters: RefCell<Waiters>,
}

/// Asks shards on other threads to stop, as SIGTERM does for a process.
#[derive(Debug, Default)]
pub(crate) struct StopFlag {
    asked: AtomicBool,
    waker: AtomicWaker,
}

impl StopFlag {
    pub(crate) fn stop(&self) {
        self.asked.store(true, Ordering::Release);
        self.waker.wake();
    }

    /// Resolves once [`stop`](Self::stop) was called. One task waits at a
    /// time.
    pub(crate) async fn asked(&self) {
        poll_fn(|cx| {
            // Registered before the look, so a stop in between wakes it.
            self.waker.register(cx.waker());
            if self.asked.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// One slot per pending [`Shutdown::wait`], freed when that future is
/// dropped, so a shard that serves many connections over its life holds a
/// slot only for each one still waiting, and a wait finds its own slot
/// without searching.
#[derive(Debug, Default)]
struct Waiters {
    slots: Vec<Option<Waker>>,
    free: Vec<usize>,
}

impl Shutdown {
    pub(crate) fn trigger(&self) {
        self.0.triggered.set(true);
        let wakers: Vec<Waker> = self
            .0
            .waiters
            .borrow_mut()
            .slots
            .iter_mut()
            .filter_map(Option::take)
            .collect();
        for waker in wakers {
            waker.wake();
        }
    }

    pub(crate) fn is_triggered(&self) -> bool {
        self.0.triggered.get()
    }

    /// Resolves once [`Shutdown::trigger`] has been called.
    pub(crate) async fn wait(&self) {
        let mut slot = Slot {
            inner: &self.0,
            index: None,
        };
        poll_fn(|cx| {
            if self.is_triggered() {
                return Poll::Ready(());
            }
            slot.register(cx.waker());
            Poll::Pending
        })
        .await;
    }

    /// How many waits hold a slot, for the tests.
    #[cfg(test)]
    fn waiting(&self) -> usize {
        let waiters = self.0.waiters.borrow();
        waiters.slots.len() - waiters.free.len()
    }
}

/// The slot of one pending wait.
struct Slot<'a> {
    inner: &'a Inner,
    index: Option<usize>,
}

impl Slot<'_> {
    fn register(&mut self, waker: &Waker) {
        let mut waiters = self.inner.waiters.borrow_mut();
        let index = *self.index.get_or_insert_with(|| {
            waiters.free.pop().unwrap_or_else(|| {
                waiters.slots.push(None);
                waiters.slots.len() - 1
            })
        });
        if let Some(slot) = waiters.slots.get_mut(index)
            && !slot.as_ref().is_some_and(|w| w.will_wake(waker))
        {
            *slot = Some(waker.clone());
        }
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        if let Some(index) = self.index {
            let mut waiters = self.inner.waiters.borrow_mut();
            if let Some(slot) = waiters.slots.get_mut(index) {
                *slot = None;
            }
            waiters.free.push(index);
        }
    }
}

/// Which of two raced futures finished first.
pub(crate) enum Either<A, B> {
    Left(A),
    Right(B),
}

/// Polls both futures and returns the first output; the other is dropped.
/// `a` is polled first, so it wins when both are ready.
pub(crate) async fn first<A: Future, B: Future>(a: A, b: B) -> Either<A::Output, B::Output> {
    let mut a = pin!(a);
    let mut b = pin!(b);
    poll_fn(|cx| {
        if let Poll::Ready(out) = a.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(out));
        }
        if let Poll::Ready(out) = b.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(out));
        }
        Poll::Pending
    })
    .await
}

/// Polls `future` once, so it can register itself (a signal handler, for
/// example) before the caller moves on.
pub(crate) async fn poll_once<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
    poll_fn(|cx| {
        Poll::Ready(match std::pin::Pin::new(&mut *future).poll(cx) {
            Poll::Ready(out) => Some(out),
            Poll::Pending => None,
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use deras_io::mem::block_on;

    #[test]
    fn wait_resolves_after_trigger() {
        let shutdown = Shutdown::default();
        let waiter = shutdown.clone();
        let out = block_on(first(waiter.wait(), async { shutdown.trigger() }));
        // The waiter is polled first and is still pending, so the trigger wins.
        assert!(matches!(out, Either::Right(())));
        assert!(shutdown.is_triggered());
        block_on(shutdown.wait());
    }

    #[test]
    fn first_prefers_the_left_future() {
        let out = block_on(first(async { 1 }, async { 2 }));
        assert!(matches!(out, Either::Left(1)));
    }

    #[test]
    fn poll_once_does_not_block() {
        let shutdown = Shutdown::default();
        let mut pending = Box::pin(shutdown.wait());
        assert_eq!(block_on(poll_once(&mut pending)), None);
        shutdown.trigger();
        assert_eq!(block_on(poll_once(&mut pending)), Some(()));
    }

    #[test]
    fn a_dropped_wait_frees_its_slot_for_the_next() {
        let shutdown = Shutdown::default();
        for _ in 0..100 {
            let mut pending = Box::pin(shutdown.wait());
            assert_eq!(block_on(poll_once(&mut pending)), None);
            assert_eq!(shutdown.waiting(), 1);
            drop(pending);
            assert_eq!(shutdown.waiting(), 0);
        }
        assert_eq!(shutdown.0.waiters.borrow().slots.len(), 1);
    }

    #[test]
    fn trigger_wakes_every_pending_wait() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Wake};

        struct Count(AtomicUsize);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        let shutdown = Shutdown::default();
        let mut a = Box::pin(shutdown.wait());
        let mut b = Box::pin(shutdown.wait());
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert!(b.as_mut().poll(&mut cx).is_pending());
        // Polling again keeps the one slot each.
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert_eq!(shutdown.waiting(), 2);
        shutdown.trigger();
        assert_eq!(count.0.load(Ordering::SeqCst), 2);
        assert!(a.as_mut().poll(&mut cx).is_ready());
        assert!(b.as_mut().poll(&mut cx).is_ready());
        drop((a, b));
        assert_eq!(shutdown.waiting(), 0);
    }
}
