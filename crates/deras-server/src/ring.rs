// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The rings between shards (PLAN 5.2): bounded, lock-free queues, one per
//! ordered pair of shards and lane, and one waker per shard.
//!
//! A shard sends with [`Port::send`], which never waits: a full ring hands
//! the message back, and the caller refuses the work with a throttled error
//! (PLAN 16.3). A shard receives with [`Port::recv`], which waits on the
//! shard's waker. Returns have a lane of their own, so an answer never
//! waits behind new work: a caller keeps no more calls outstanding to one
//! shard than a ring holds, so the answers always fit.
//!
//! Messages are boxed by the caller, so a slot is one pointer and the rings
//! of a large node stay small.

use std::cell::Cell;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use crossbeam_queue::ArrayQueue;
use futures_util::task::AtomicWaker;

/// Which queue of a pair a message travels on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    /// New work for the receiving shard.
    Call,
    /// The answer to a call the receiving shard made.
    Return,
}

impl Lane {
    const COUNT: usize = 2;

    const fn index(self) -> usize {
        match self {
            Self::Call => 0,
            Self::Return => 1,
        }
    }
}

/// Every ring of a node.
#[derive(Debug)]
struct Rings<T> {
    shards: usize,
    capacity: usize,
    /// Indexed by lane, then sender, then receiver.
    queues: Box<[ArrayQueue<T>]>,
    /// One per receiving shard.
    wakers: Box<[AtomicWaker]>,
}

impl<T> Rings<T> {
    fn queue(&self, lane: Lane, from: usize, to: usize) -> &ArrayQueue<T> {
        &self.queues[(lane.index() * self.shards + from) * self.shards + to]
    }
}

/// The slots of each ring, by the shard count: rings for many shards are
/// shorter, so that the node's rings stay near one size.
#[must_use]
pub(crate) fn capacity_for(shards: usize) -> usize {
    (8192 / shards.max(1)).clamp(32, 1024)
}

/// One port per shard, in shard order, over rings of `capacity` slots.
///
/// # Panics
///
/// If `shards` or `capacity` is zero.
#[must_use]
pub(crate) fn ports<T>(shards: usize, capacity: usize) -> Vec<Port<T>> {
    assert!(shards > 0, "a node has at least one shard");
    assert!(capacity > 0, "a ring holds at least one message");
    let queues = (0..Lane::COUNT * shards * shards)
        .map(|_| ArrayQueue::new(capacity))
        .collect();
    let wakers = (0..shards).map(|_| AtomicWaker::new()).collect();
    let rings = Arc::new(Rings {
        shards,
        capacity,
        queues,
        wakers,
    });
    (0..shards)
        .map(|me| Port {
            me,
            rings: Arc::clone(&rings),
            next: Cell::new(0),
        })
        .collect()
}

/// One shard's end of the rings: it sends on the rings from it and
/// receives on the rings to it.
#[derive(Debug)]
pub(crate) struct Port<T> {
    me: usize,
    rings: Arc<Rings<T>>,
    /// The sender to look at first on the call lane, so that one busy
    /// sender cannot keep the others waiting.
    next: Cell<usize>,
}

impl<T> Port<T> {
    /// The shard this port belongs to.
    #[must_use]
    pub(crate) const fn shard(&self) -> usize {
        self.me
    }

    /// The shards the rings connect.
    #[must_use]
    pub(crate) fn shards(&self) -> usize {
        self.rings.shards
    }

    /// The slots of each ring.
    #[must_use]
    pub(crate) fn capacity(&self) -> usize {
        self.rings.capacity
    }

    /// Puts `message` on the ring to shard `to` and wakes it, or hands the
    /// message back if that ring is full.
    ///
    /// # Panics
    ///
    /// If `to` is not a shard of the node.
    pub(crate) fn send(&self, lane: Lane, to: usize, message: T) -> Result<(), T> {
        assert!(to < self.rings.shards, "shard {to} does not exist");
        self.rings.queue(lane, self.me, to).push(message)?;
        self.rings.wakers[to].wake();
        Ok(())
    }

    /// The next message for this shard, with its lane and sender, without
    /// waiting: answers first, then new work, taking senders in turn.
    pub(crate) fn try_recv(&self) -> Option<(Lane, usize, T)> {
        let shards = self.rings.shards;
        for from in 0..shards {
            if let Some(message) = self.rings.queue(Lane::Return, from, self.me).pop() {
                return Some((Lane::Return, from, message));
            }
        }
        let start = self.next.get();
        for step in 0..shards {
            let from = (start + step) % shards;
            if let Some(message) = self.rings.queue(Lane::Call, from, self.me).pop() {
                // Taken modulo the shards when read, above.
                self.next.set(from + 1);
                return Some((Lane::Call, from, message));
            }
        }
        None
    }

    /// Waits for the next message for this shard.
    pub(crate) async fn recv(&self) -> (Lane, usize, T) {
        poll_fn(|cx| {
            if let Some(message) = self.try_recv() {
                return Poll::Ready(message);
            }
            self.rings.wakers[self.me].register(cx.waker());
            // A message sent between the look above and the registration
            // woke nobody: look again now that the waker is in place.
            match self.try_recv() {
                Some(message) => Poll::Ready(message),
                None => Poll::Pending,
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn capacity_shrinks_with_more_shards_within_bounds() {
        assert_eq!(capacity_for(1), 1024);
        assert_eq!(capacity_for(8), 1024);
        assert_eq!(capacity_for(16), 512);
        assert_eq!(capacity_for(64), 128);
        assert_eq!(capacity_for(1024), 32);
        assert_eq!(capacity_for(0), 1024);
    }

    #[test]
    fn a_full_ring_hands_the_message_back() {
        let ports = ports::<u32>(2, 2);
        assert_eq!(ports[0].capacity(), 2);
        assert_eq!(ports[0].shards(), 2);
        assert_eq!(ports[1].shard(), 1);
        assert_eq!(ports[0].send(Lane::Call, 1, 1), Ok(()));
        assert_eq!(ports[0].send(Lane::Call, 1, 2), Ok(()));
        assert_eq!(ports[0].send(Lane::Call, 1, 3), Err(3));
        // The return lane has room of its own.
        assert_eq!(ports[0].send(Lane::Return, 1, 4), Ok(()));
        // Another sender's ring has room too.
        assert_eq!(ports[1].send(Lane::Call, 1, 5), Ok(()));
    }

    #[test]
    fn answers_come_before_new_work_and_senders_take_turns() {
        let ports = ports::<&str>(3, 8);
        ports[1].send(Lane::Call, 0, "a1").unwrap();
        ports[1].send(Lane::Call, 0, "a2").unwrap();
        ports[2].send(Lane::Call, 0, "b1").unwrap();
        ports[2].send(Lane::Return, 0, "r").unwrap();
        let mut got = Vec::new();
        while let Some(message) = ports[0].try_recv() {
            got.push(message);
        }
        assert_eq!(
            got,
            [
                (Lane::Return, 2, "r"),
                (Lane::Call, 1, "a1"),
                (Lane::Call, 2, "b1"),
                (Lane::Call, 1, "a2"),
            ]
        );
    }

    #[test]
    fn a_shard_sends_to_itself() {
        let ports = ports::<u8>(1, 4);
        ports[0].send(Lane::Call, 0, 7).unwrap();
        assert_eq!(ports[0].try_recv(), Some((Lane::Call, 0, 7)));
        assert_eq!(ports[0].try_recv(), None);
    }

    #[test]
    #[should_panic(expected = "shard 2 does not exist")]
    fn sending_to_a_shard_that_does_not_exist_is_a_bug() {
        let ports = ports::<u8>(2, 4);
        let _ = ports[0].send(Lane::Call, 2, 0);
    }

    #[test]
    fn a_waiting_shard_wakes_when_another_thread_sends() {
        const COUNT: u64 = 10_000;
        let mut ports = ports::<u64>(2, 64).into_iter();
        let receiver = ports.next().unwrap();
        let sender = ports.next().unwrap();
        let sending = thread::spawn(move || {
            let mut sent = 0;
            while sent < COUNT {
                if sender.send(Lane::Call, 0, sent).is_ok() {
                    sent += 1;
                } else {
                    thread::yield_now();
                }
            }
        });
        let runtime = compio::runtime::Runtime::new().unwrap();
        let count = runtime.block_on(async {
            let mut next = 0;
            while next < COUNT {
                let (lane, from, value) = receiver.recv().await;
                assert_eq!((lane, from, value), (Lane::Call, 1, next), "in order");
                next += 1;
            }
            next
        });
        sending.join().unwrap();
        assert_eq!(count, COUNT);
    }
}
