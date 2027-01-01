// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Runs a handler on many messages of a queue at a time (ADR 0024).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, sleep_until};
use tracing::Instrument;

use super::consumer::QueueConsumer;
use super::desk::Verdict;
use super::message::{FromMessage, IntoOutcomes, Outcome, QueueMessage};
use super::run::{Handlers, Lane, check, note_failure, undecodable};
use super::search::Search;
use super::station::{Metrics, Shared};
use crate::config::{AckMode, ConfigError};
use crate::{Error, trace};

/// What closes a batch.
#[derive(Clone, Copy, Debug)]
struct Limits {
    messages: usize,
    bytes: usize,
    wait: Duration,
}

/// A message that waits for a batch.
#[derive(Debug)]
struct Waiting<M> {
    message: M,
    lane: Option<Lane>,
    bytes: usize,
    /// Whether nothing may go with it.
    alone: bool,
    since: Instant,
}

/// Messages on their way into batches.
///
/// Those of a lane may share a batch, where they are in order. While one has
/// some of them, the others of the lane wait for it.
#[derive(Debug)]
struct Gather<M> {
    limits: Limits,
    ready: VecDeque<Waiting<M>>,
    /// Of those that are ready.
    bytes: usize,
    /// Lanes with a batch at work, and what waits for it.
    lanes: HashMap<Lane, VecDeque<Waiting<M>>>,
}

impl<M> Gather<M> {
    fn new(limits: Limits) -> Self {
        Self {
            limits,
            ready: VecDeque::new(),
            bytes: 0,
            lanes: HashMap::new(),
        }
    }

    fn add(&mut self, waiting: Waiting<M>) {
        self.bytes += waiting.bytes;
        self.ready.push_back(waiting);
    }

    /// When the next batch should begin, with a handler free and this many at
    /// work. Who has nothing to do takes what there is. Otherwise a message
    /// waits a moment for others, as they gather behind the work that is
    /// under way.
    fn due(&self, at_work: usize) -> Option<Instant> {
        let oldest = self.ready.front()?.since;
        let is_full = self.ready.len() >= self.limits.messages || self.bytes >= self.limits.bytes;
        Some(if at_work == 0 || is_full {
            oldest
        } else {
            oldest + self.limits.wait
        })
    }

    /// The next batch, of messages that `give` still has for the handler. It
    /// is empty if all that were ready wait for another batch of their lane.
    fn take(&mut self, give: impl Fn(M) -> Option<M>) -> Vec<(M, Option<Lane>)> {
        let mut batch = Vec::new();
        let mut own = HashSet::new();
        let mut bytes = 0;
        while let Some(next) = self.ready.front() {
            let is_over = bytes + next.bytes > self.limits.bytes || next.alone;
            if batch.len() >= self.limits.messages || is_over && !batch.is_empty() {
                break;
            }
            let Some(next) = self.ready.pop_front() else {
                break;
            };
            self.bytes -= next.bytes;
            if let Some(lane) = next.lane.filter(|lane| !own.contains(lane))
                && let Some(waiting) = self.lanes.get_mut(&lane)
            {
                waiting.push_back(next);
                continue;
            }
            let Some(message) = give(next.message) else {
                continue;
            };
            if let Some(lane) = next.lane.filter(|&lane| own.insert(lane)) {
                self.lanes.insert(lane, VecDeque::new());
            }
            bytes += next.bytes;
            batch.push((message, next.lane));
            if next.alone {
                break;
            }
        }
        batch
    }

    /// Notes that a batch with messages of this lane is done. What waited for
    /// it came before all that is ready of the lane.
    fn free(&mut self, lane: Lane) {
        for waiting in self.lanes.remove(&lane).into_iter().flatten().rev() {
            self.bytes += waiting.bytes;
            self.ready.push_front(waiting);
        }
    }
}

/// What a handler said about the messages it had.
enum Word {
    /// This became of each, by its place in the batch.
    Each(Vec<(usize, Outcome)>),
    /// It failed, and does not know which message did it.
    Failed,
    /// It settles them by itself.
    Nothing,
}

/// Messages that were given to a handler together.
struct Batch {
    messages: Vec<QueueMessage>,
    search: Search<Lane>,
}

impl Batch {
    fn is_open(&self, place: usize) -> bool {
        self.messages
            .get(place)
            .is_some_and(|message| message.ticket().is_open())
    }

    fn settle(&self, place: usize, verdict: Verdict) {
        if let Some(message) = self.messages.get(place).filter(|_| self.is_open(place)) {
            message.ticket().settle(verdict, None);
        }
    }

    fn settle_all(&self, verdict: &Verdict) {
        for place in 0..self.messages.len() {
            self.settle(place, verdict.clone());
        }
    }
}

struct Runner<F> {
    shared: Arc<Shared>,
    handler: Arc<F>,
    /// After how many deliveries a message is given up.
    most: Option<u32>,
    gather: Gather<QueueMessage>,
    running: JoinSet<Word>,
    batches: HashMap<Id, Batch>,
    start: fn(&mut Self, Batch),
}

impl<F> Runner<F> {
    fn add(&mut self, message: QueueMessage) {
        self.gather.add(Waiting {
            lane: message.ticket().lane(),
            bytes: message.record().size(),
            // It never pays for another one with its last chance.
            alone: self.most.is_some_and(|most| message.deliveries() >= most),
            since: Instant::now(),
            message,
        });
    }

    /// When the next batch begins, if a handler is free for it.
    fn due(&self) -> Option<Instant> {
        let at_work = self.running.len();
        let is_free = at_work < self.shared.settings.concurrency;
        is_free.then(|| self.gather.due(at_work)).flatten()
    }

    /// Gives the next batch to a handler.
    fn begin(&mut self) {
        let taken = self.gather.take(QueueMessage::give);
        if taken.is_empty() {
            return;
        }
        let (messages, lanes): (Vec<_>, Vec<_>) = taken
            .into_iter()
            .map(|(message, lane)| (message.supervised(), lane))
            .unzip();
        let batch = Batch {
            messages,
            search: Search::new(lanes),
        };
        self.go_on(batch);
    }

    /// Has the handler take the next messages of a batch that it has not
    /// settled, if there are any.
    fn go_on(&mut self, mut batch: Batch) {
        loop {
            let now = batch.search.now();
            if now.is_empty() {
                let lanes: HashSet<_> = batch
                    .messages
                    .iter()
                    .filter_map(|message| message.ticket().lane())
                    .collect();
                for lane in lanes {
                    self.gather.free(lane);
                }
                return;
            }
            if now.iter().any(|&place| batch.is_open(place)) {
                break;
            }
            batch.search.skip();
        }
        (self.start)(self, batch);
    }

    /// Runs the handler on the messages of a batch whose turn it is.
    fn start<T, Fut>(&mut self, batch: Batch)
    where
        T: FromMessage,
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcomes> + Send + 'static,
    {
        let manual = self.shared.settings.ack == AckMode::Manual;
        let places = batch.search.now().iter().copied();
        let messages: Vec<_> = places
            .filter(|&place| batch.is_open(place))
            .filter_map(|place| {
                let message = batch.messages.get(place)?.again();
                let message = if manual {
                    message.unsupervised()
                } else {
                    message
                };
                Some((place, message))
            })
            .collect();
        let context = match &messages[..] {
            [(_, one)] => trace::context_of(one.record()),
            _ => trace::nothing(),
        };
        let span = tracing::info_span!(
            "handle_batch",
            stream = %self.shared.stream,
            subscription = %self.shared.subscription,
            messages = messages.len(),
        );
        let handler = Arc::clone(&self.handler);
        let shared = Arc::clone(&self.shared);
        let work = async move {
            let (places, input) = read::<T>(&shared, messages);
            if places.is_empty() {
                return Word::Nothing;
            }
            let work = handler(input);
            let outcomes = match work.await.into_outcomes() {
                Err(error) => {
                    tracing::warn!(error, messages = places.len(), "a handler failed");
                    return if manual { Word::Nothing } else { Word::Failed };
                }
                Ok(_) if manual => return Word::Nothing,
                Ok(outcomes) => outcomes,
            };
            match outcomes.of(places.len()) {
                Ok(each) => Word::Each(places.into_iter().zip(each).collect()),
                Err(place) => {
                    tracing::error!(
                        place,
                        messages = places.len(),
                        "a handler named a message that it did not have, so none of them counts"
                    );
                    Word::Failed
                }
            }
        };
        self.shared.metrics.running.fetch_add(1, Ordering::Relaxed);
        Metrics::count(&self.shared.metrics.batches);
        let work = trace::within(context, work.instrument(span));
        let id = self.running.spawn(work).id();
        self.batches.insert(id, batch);
    }

    /// Settles what is known about the messages of a handler that failed, and
    /// has it look for the one that did it.
    fn failed(&self, batch: &mut Batch) {
        if batch.search.is_new() && batch.messages.len() > 1 {
            Metrics::count(&self.shared.metrics.searched);
        }
        for place in batch.search.failed() {
            batch.settle(place, Verdict::Nack(None));
        }
    }
}

/// Makes of the messages what the handler takes, and settles those that are
/// not that. The handler gets the others, which have these places.
fn read<T: FromMessage>(
    shared: &Shared,
    messages: Vec<(usize, QueueMessage)>,
) -> (Vec<usize>, Vec<T>) {
    let mut places = Vec::with_capacity(messages.len());
    let mut input = Vec::with_capacity(messages.len());
    for (place, message) in messages {
        let ticket = message.ticket().clone();
        match T::from_message(message) {
            Ok(one) => {
                places.push(place);
                input.push(one);
            }
            Err(error) => ticket.settle(undecodable(shared, &error), None),
        }
    }
    (places, input)
}

impl<F> Handlers for Runner<F> {
    type Word = Word;

    fn running(&mut self) -> &mut JoinSet<Word> {
        &mut self.running
    }

    fn ended(&mut self, ended: Result<(Id, Word), JoinError>, cut: bool) {
        self.shared.metrics.running.fetch_sub(1, Ordering::Relaxed);
        let (id, word) = match ended {
            Ok(ended) => ended,
            Err(error) => {
                if error.is_panic() {
                    tracing::warn!(%error, "a handler panicked");
                }
                (error.id(), Word::Failed)
            }
        };
        let Some(mut batch) = self.batches.remove(&id) else {
            return;
        };
        match word {
            Word::Each(each) => {
                for (place, outcome) in each {
                    batch.settle(place, outcome.verdict());
                }
                batch.search.known();
            }
            Word::Nothing => batch.search.skip(),
            // It was begun, so this delivery counts.
            Word::Failed if cut => batch.settle_all(&Verdict::Nack(Some(Duration::ZERO))),
            // It dropped what it had.
            Word::Failed if self.shared.settings.ack == AckMode::Manual => {
                batch.settle_all(&Verdict::Nack(None));
            }
            Word::Failed => self.failed(&mut batch),
        }
        if cut {
            batch.settle_all(&Verdict::Nack(Some(Duration::ZERO)));
            return;
        }
        self.go_on(batch);
    }
}

impl QueueConsumer {
    /// Runs `handler` on many messages at a time, for work that costs about
    /// as much for a hundred as for one, such as an insert into a database.
    ///
    /// ```
    /// # use deras::Client;
    /// # #[derive(serde::Serialize, serde::Deserialize)]
    /// # struct Row { id: u32 }
    /// # #[derive(Clone)] struct Database(tokio::sync::mpsc::UnboundedSender<()>);
    /// # impl Database {
    /// #     async fn insert(&self, rows: &[Row]) -> Result<(), std::io::Error> {
    /// #         self.0.send(()).ok(); Ok(())
    /// #     }
    /// # }
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let broker = deras_embedded::Broker::start().await?;
    /// # let client = broker.client().await?;
    /// # let (sent, mut done) = tokio::sync::mpsc::unbounded_channel();
    /// # let database = Database(sent);
    /// # client.queue("rows").create().await?;
    /// # client.queue("rows").publish(&Row { id: 1 }).await?;
    /// client
    ///     .queue("rows")
    ///     .consumer()
    ///     .batch(500)
    ///     # .stop_on(async move { done.recv().await; })
    ///     .consume_batch(move |rows: Vec<Row>| {
    ///         let database = database.clone();
    ///         async move { database.insert(&rows).await }
    ///     })
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A handler with nothing to do gets the messages that are there, if only
    /// one. While it works, more gather for the next batch, up to
    /// `queue.batch_messages` and `queue.batch_bytes`. Another handler, of up
    /// to `queue.concurrency`, begins beside it once there are enough for a
    /// full batch, or messages have waited for `queue.batch_wait_ms`.
    ///
    /// What the handler returns decides about the messages:
    ///
    /// - Nothing or `Ok(())`: all of them are acked.
    /// - [`Outcomes`](crate::Outcomes): what it says about each.
    /// - An [`Outcome`]: the same for all of them, such as
    ///   [`Outcome::Nack`] if the database cannot be reached.
    /// - An error or a panic: one of them may have done it, and the handler
    ///   does not know which. It gets one of them again by itself, and then
    ///   the others in halves, until a message fails by itself. Only that one
    ///   counts as failed. If two fail by themselves before any goes well,
    ///   all of them come again after the wait that the subscription's
    ///   `retry` names.
    ///
    /// So a handler that returns an error should have done nothing, as with a
    /// transaction that is rolled back. One that did a part of its work does
    /// that again, unless it returns [`Outcomes`](crate::Outcomes).
    ///
    /// A message on its last delivery comes by itself, so that none goes to
    /// the dead-letter stream because of another one.
    ///
    /// With the mode `key-shared` the messages of a key are in order in their
    /// batch, and no other handler has any of that key meanwhile. With
    /// `failover` and `exclusive` the same holds for those of a partition.
    /// Those after one that failed come again with it, whatever the handler
    /// says about them.
    ///
    /// This returns once the consumer was told to stop, as
    /// [`consume`](Self::consume) does.
    ///
    /// # Errors
    ///
    /// As for [`consume`](Self::consume). [`Error::Config`] if
    /// `queue.batch_messages` is not set.
    pub async fn consume_batch<T, F, Fut>(mut self, handler: F) -> Result<(), Error>
    where
        T: FromMessage,
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcomes> + Send + 'static,
    {
        let shared = Arc::clone(self.shared());
        check::<T>(&shared)?;
        let Some(messages) = shared.settings.batch else {
            return Err(ConfigError::one(
                "queue.batch_messages",
                "is not set: say how many messages the handler gets at most, such as 100",
            )
            .into());
        };
        let most = self.subscription().setting("max_deliveries");
        // There is no limit if it is -1.
        let most = most.and_then(|most| most.parse().ok());
        if most == Some(1) {
            tracing::warn!(
                subscription = %shared.subscription,
                "`max_deliveries` is 1, so every message comes in a batch of its own"
            );
        }
        let handling = shared.handle();
        let mut runner = Runner {
            shared: Arc::clone(&shared),
            handler: Arc::new(handler),
            most,
            gather: Gather::new(Limits {
                messages,
                bytes: shared.settings.batch_bytes,
                wait: shared.settings.batch_wait,
            }),
            running: JoinSet::new(),
            batches: HashMap::new(),
            start: Runner::start::<T, Fut>,
        };
        let mut result = Ok(());
        let deadline = loop {
            let due = runner.due();
            if due.is_some_and(|due| due <= Instant::now()) {
                runner.begin();
                continue;
            }
            tokio::select! {
                Some(ended) = runner.running.join_next_with_id() => runner.ended(ended, false),
                deadline = shared.stopped() => break deadline,
                next = self.next() => {
                    // All that came goes into the next batch, and not only
                    // the first one.
                    let mut next = Some(next);
                    while let Some(came) = next {
                        match came {
                            Ok(message) => runner.add(message),
                            Err(error) => {
                                note_failure(&shared, error, &mut result);
                                break;
                            }
                        }
                        next = self.at_hand();
                    }
                }
                () = sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {}
            }
        };
        // What no handler got was not begun, and goes back by itself.
        runner.gather = Gather::new(runner.gather.limits);
        runner.finish(deadline).await;
        drop(handling);
        shared.ended().await;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn gather(messages: usize, bytes: usize) -> Gather<u32> {
        Gather::new(Limits {
            messages,
            bytes,
            wait: 10 * MS,
        })
    }

    fn waiting(message: u32, since: Instant) -> Waiting<u32> {
        Waiting {
            message,
            lane: None,
            bytes: 10,
            alone: false,
            since,
        }
    }

    fn take(gather: &mut Gather<u32>) -> Vec<u32> {
        gather.take(Some).into_iter().map(|(n, _)| n).collect()
    }

    #[test]
    fn who_is_idle_gets_what_there_is_and_others_wait_a_moment() {
        let now = Instant::now();
        let mut gather = gather(3, 1000);
        assert_eq!(gather.due(0), None);
        gather.add(waiting(1, now));
        gather.add(waiting(2, now + MS));
        assert_eq!(gather.due(0), Some(now));
        assert_eq!(gather.due(1), Some(now + 10 * MS));
        gather.add(waiting(3, now + MS));
        assert_eq!(gather.due(1), Some(now), "there are enough");
        gather.add(waiting(4, now + MS));
        assert_eq!(take(&mut gather), [1, 2, 3]);
        assert_eq!(gather.due(7), Some(now + 11 * MS));
        assert_eq!(take(&mut gather), [4]);
        assert_eq!((gather.due(0), gather.bytes), (None, 0));
    }

    #[test]
    fn a_batch_has_no_more_bytes_than_it_may() {
        let now = Instant::now();
        let mut gather = gather(100, 30);
        let large = |n, bytes| Waiting {
            bytes,
            ..waiting(n, now)
        };
        for one in [
            large(1, 10),
            large(2, 20),
            large(3, 2),
            large(4, 31),
            large(5, 30),
        ] {
            gather.add(one);
        }
        assert_eq!(gather.due(1), Some(now));
        assert_eq!(take(&mut gather), [1, 2]);
        assert_eq!(take(&mut gather), [3]);
        assert_eq!(take(&mut gather), [4], "too large for any batch");
        assert_eq!(gather.due(1), Some(now), "exactly enough");
        assert_eq!(take(&mut gather), [5]);
        gather.add(large(6, 29));
        assert_eq!(gather.due(1), Some(now + 10 * MS));
    }

    #[test]
    fn a_message_with_its_last_chance_goes_alone() {
        let now = Instant::now();
        let mut gather = gather(100, 1000);
        for n in 1..=5 {
            let alone = n == 2 || n == 3;
            gather.add(Waiting {
                alone,
                ..waiting(n, now)
            });
        }
        let batches: Vec<_> = (0..4).map(|_| take(&mut gather)).collect();
        assert_eq!(batches, [vec![1], vec![2], vec![3], vec![4, 5]]);
    }

    #[test]
    fn a_lane_is_in_one_batch_at_a_time_and_in_order() {
        let now = Instant::now();
        let mut gather = gather(3, 1000);
        let (a, b) = ((0, 7), (1, 7));
        for (n, lane) in [(1, a), (2, a), (3, b), (4, a), (5, b)] {
            gather.add(Waiting {
                lane: Some(lane),
                ..waiting(n, now)
            });
        }
        gather.add(waiting(6, now));
        assert_eq!(take(&mut gather), [1, 2, 3]);
        assert_eq!(take(&mut gather), [6]);
        assert_eq!(gather.due(0), None);
        gather.add(Waiting {
            lane: Some(a),
            ..waiting(7, now)
        });
        gather.free(a);
        assert_eq!(gather.bytes, 20);
        // Gone meanwhile: it takes no lane.
        let taken = gather.take(|n| (n != 4).then_some(n));
        assert_eq!(taken, [(7, Some(a))]);
        gather.free(b);
        assert_eq!(take(&mut gather), [5]);
        gather.free(a);
        gather.free(b);
        assert!(gather.lanes.is_empty());
        gather.add(Waiting {
            lane: Some(a),
            ..waiting(8, now)
        });
        assert_eq!(gather.take(|_| None), []);
        assert!(gather.lanes.is_empty(), "nothing would free it");
    }
}
