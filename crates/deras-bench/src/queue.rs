// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The workers of a queue, and the book of what each message went through.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use deras::{Client, QueueConsumer};

use crate::load::{Clock, stamp};
use crate::record::{Latencies, Recorder, Tally, latencies};
use crate::work::Work;

/// Messages a worker holds, so that it never waits for the network.
pub(crate) const PREFETCH: u32 = 32;
/// The name of the queue's subscription.
const WORKERS: &str = "workers";

/// What the workers do with a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Job {
    /// How long the work on it takes.
    pub(crate) takes: Duration,
    /// One message in this many is handed back when it first comes.
    pub(crate) hands_back: u64,
    /// When that one is to come again.
    pub(crate) comes_again: Duration,
}

/// What happened to the messages of a queue.
#[derive(Debug)]
pub(crate) struct Handled {
    /// From when a worker acknowledged a message to when it knew that the
    /// node has that.
    pub(crate) settled: Tally,
    /// How much later than asked for a message came that was handed back.
    pub(crate) late: Latencies,
    pub(crate) handed_back: u64,
    /// Of those, how many came again, and how many before their time.
    pub(crate) again: u64,
    pub(crate) early: u64,
    /// Deliveries of a message that nobody handed back.
    pub(crate) twice: u64,
    /// Acknowledged by the node, and never delivered.
    pub(crate) lost: u64,
    /// Acknowledgements the node did not take.
    pub(crate) refused: u64,
}

/// What is known of every message.
#[derive(Debug)]
pub(crate) struct Book {
    pages: Mutex<Pages>,
    refused: AtomicU64,
}

#[derive(Debug)]
struct Pages {
    /// A bit for each message that came.
    came: Vec<u64>,
    /// When those that were handed back are due again.
    back: HashMap<u64, u64>,
    late: Latencies,
    handed_back: u64,
    again: u64,
    early: u64,
    twice: u64,
}

impl Book {
    pub(crate) fn new() -> Self {
        Self {
            pages: Mutex::new(Pages {
                came: Vec::new(),
                back: HashMap::new(),
                late: latencies(),
                handed_back: 0,
                again: 0,
                early: 0,
                twice: 0,
            }),
            refused: AtomicU64::new(0),
        }
    }

    fn open(&self) -> MutexGuard<'_, Pages> {
        self.pages.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Message `number` came at `now`. Whether that is the first time.
    pub(crate) fn came(&self, number: u64, now: u64) -> bool {
        let mut pages = self.open();
        let (word, bit) = (number / 64, 1 << (number % 64));
        let word = usize::try_from(word).unwrap_or(usize::MAX);
        if pages.came.len() <= word {
            pages.came.resize(word + 1, 0);
        }
        if pages.came[word] & bit == 0 {
            pages.came[word] |= bit;
            return true;
        }
        match pages.back.remove(&number) {
            Some(due) => {
                pages.again += 1;
                pages.early += u64::from(now < due);
                pages.late.saturating_record(now.saturating_sub(due).max(1));
            }
            None => pages.twice += 1,
        }
        false
    }

    /// Message `number` is about to be handed back, to come again at `due`.
    fn hand_back(&self, number: u64, due: u64) {
        let mut pages = self.open();
        pages.back.insert(number, due);
        pages.handed_back += 1;
    }

    /// Whether everything that was handed back came again.
    pub(crate) fn is_settled(&self) -> bool {
        self.open().back.is_empty()
    }

    pub(crate) fn close(&self, settled: Tally, lost: u64) -> Handled {
        let pages = self.open();
        Handled {
            settled,
            late: pages.late.clone(),
            handed_back: pages.handed_back,
            again: pages.again,
            early: pages.early,
            twice: pages.twice,
            lost,
            refused: self.refused.load(Ordering::Relaxed),
        }
    }
}

/// Everything a worker needs besides its messages.
#[derive(Clone)]
pub(crate) struct Bench {
    pub(crate) clock: Clock,
    pub(crate) job: Job,
    pub(crate) work: Work,
    pub(crate) book: Arc<Book>,
    /// Messages that were delivered for the first time.
    pub(crate) done: Arc<AtomicU64>,
    pub(crate) reads: Arc<Recorder>,
    pub(crate) settled: Arc<Recorder>,
}

/// Creates the queue on `stream`, which is there already.
pub(crate) async fn create(client: &Client, stream: &str) -> Result<(), deras::Error> {
    let queue = client.queue(stream).subscription(WORKERS);
    queue.create().await.map(drop)
}

/// A worker of the queue on `stream`.
pub(crate) async fn worker(client: &Client, stream: &str) -> Result<QueueConsumer, deras::Error> {
    let queue = client.queue(stream).subscription(WORKERS);
    queue.consumer().max_in_flight(PREFETCH).build().await
}

/// Works on one message after the other.
pub(crate) async fn work(mut worker: QueueConsumer, bench: Bench) -> Result<(), deras::Error> {
    let Job {
        hands_back,
        comes_again,
        ..
    } = bench.job;
    let wait = u64::try_from(comes_again.as_nanos()).unwrap_or(u64::MAX);
    loop {
        let message = worker.recv().await?;
        let now = bench.clock.now();
        let (due, number) = stamp(message.value());
        let first = bench.book.came(number, now);
        if first {
            bench.reads.record(due, now);
            bench.done.fetch_add(1, Ordering::Relaxed);
        }
        let hand_back = first && number.is_multiple_of(hands_back);
        if !hand_back {
            bench.work.once().await;
        }
        let from = bench.clock.now();
        let settling = if hand_back {
            bench.book.hand_back(number, from + wait);
            message.nack_after(comes_again)
        } else {
            message.ack()
        };
        // The next message does not wait for the answer.
        let bench = bench.clone();
        tokio::spawn(async move {
            match settling.await {
                Ok(()) => bench.settled.record(from, bench.clock.now()),
                Err(_) => drop(bench.book.refused.fetch_add(1, Ordering::Relaxed)),
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{Window, window};

    #[test]
    fn the_book_tells_deliveries_apart() {
        let book = Book::new();
        assert!(book.came(0, 5));
        assert!(book.came(700, 5));
        assert!(!book.came(700, 6), "nobody asked for it");
        book.hand_back(0, 1_000);
        assert!(!book.is_settled());
        assert!(!book.came(0, 501_000));
        assert!(book.is_settled());
        assert!(book.came(1, 9));
        book.hand_back(1, 2_000);
        assert!(!book.came(1, 1_999));
        let none = Recorder::new(Window { from: 0, to: 1 });
        let handled = book.close(window([&none]), 3);
        assert_eq!((handled.handed_back, handled.again), (2, 2));
        assert_eq!((handled.early, handled.twice, handled.lost), (1, 1, 3));
        assert!(handled.late.max().abs_diff(500_000) < 1_000);
    }
}
