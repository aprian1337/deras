// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Runs a handler on the messages of a queue.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::sleep_until;
use tracing::Instrument;

use super::consumer::QueueConsumer;
use super::desk::Verdict;
use super::message::{FromMessage, IntoOutcome, Outcome, QueueMessage, Ticket};
use super::station::{Metrics, Shared};
use crate::config::{AckMode, ConfigError, OnDecodeError};
use crate::{Error, trace};

/// Messages that are handled one after the other: those of a key, or of a
/// partition.
type Lane = (u32, u64);

/// A handler that runs, by its task.
struct Job {
    ticket: Ticket,
    lane: Option<Lane>,
}

struct Runner<F> {
    shared: Arc<Shared>,
    handler: Arc<F>,
    running: JoinSet<Option<Verdict>>,
    jobs: HashMap<Id, Job>,
    /// Lanes with a handler at work, and what waits for it.
    lanes: HashMap<Lane, VecDeque<QueueMessage>>,
}

impl<F> Runner<F> {
    fn new(shared: &Arc<Shared>, handler: F) -> Self {
        Self {
            shared: Arc::clone(shared),
            handler: Arc::new(handler),
            running: JoinSet::new(),
            jobs: HashMap::new(),
            lanes: HashMap::new(),
        }
    }

    fn is_full(&self) -> bool {
        self.running.len() >= self.shared.settings.concurrency
    }

    /// Handles a message, or has it wait for the one before it in its lane.
    fn begin<T, Fut>(&mut self, message: QueueMessage)
    where
        T: FromMessage,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        let lane = message.ticket().lane();
        if let Some(lane) = lane {
            if let Some(waiting) = self.lanes.get_mut(&lane) {
                waiting.push_back(message);
                return;
            }
            self.lanes.insert(lane, VecDeque::new());
        }
        if !self.start(message, lane) {
            self.next_of(lane);
        }
    }

    /// Runs the handler on a message, unless it is not the consumer's any
    /// more.
    fn start<T, Fut>(&mut self, message: QueueMessage, lane: Option<Lane>) -> bool
    where
        T: FromMessage,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        let Some(mut message) = message.give() else {
            return false;
        };
        let ticket = message.ticket().clone();
        let manual = self.shared.settings.ack == AckMode::Manual;
        if !manual {
            message = message.supervised();
        }
        let record = message.record();
        let span = tracing::info_span!(
            "handle",
            stream = %self.shared.stream,
            subscription = %self.shared.subscription,
            partition = record.partition(),
            offset = record.offset().get(),
            attempt = message.attempt(),
        );
        let context = trace::context_of(record);
        let handler = Arc::clone(&self.handler);
        let shared = Arc::clone(&self.shared);
        let work = async move {
            let input = match T::from_message(message) {
                Ok(input) => input,
                Err(error) => {
                    Metrics::count(&shared.metrics.undecodable);
                    tracing::warn!(%error, "a message is not what the handler takes");
                    return Some(match shared.settings.on_decode_error {
                        OnDecodeError::Reject => Verdict::Reject(Some(error.to_string().into())),
                        OnDecodeError::Retry => Verdict::Nack(None),
                    });
                }
            };
            let outcome = handler(input).await.into_outcome();
            if let Err(error) = &outcome {
                tracing::warn!(error, "a handler failed");
            }
            (!manual).then(|| outcome.unwrap_or(Outcome::Nack).verdict())
        };
        self.shared.metrics.running.fetch_add(1, Ordering::Relaxed);
        let work = trace::within(context, work.instrument(span));
        let id = self.running.spawn(work).id();
        self.jobs.insert(id, Job { ticket, lane });
        true
    }

    /// Goes on with the next message of a lane whose handler is done.
    fn next_of<T, Fut>(&mut self, lane: Option<Lane>)
    where
        T: FromMessage,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        let Some(key) = lane else { return };
        while let Some(message) = self.lanes.get_mut(&key).and_then(VecDeque::pop_front) {
            if self.start(message, lane) {
                return;
            }
        }
        self.lanes.remove(&key);
    }

    /// Settles the message of a handler that ended, by what it returned or
    /// `otherwise`, and returns its lane.
    fn end(
        &mut self,
        ended: Result<(Id, Option<Verdict>), JoinError>,
        otherwise: Verdict,
    ) -> Option<Lane> {
        self.shared.metrics.running.fetch_sub(1, Ordering::Relaxed);
        let (id, verdict) = match ended {
            Ok(ended) => ended,
            Err(error) => {
                if error.is_panic() {
                    tracing::warn!(%error, "a handler panicked");
                }
                (error.id(), Some(otherwise))
            }
        };
        let job = self.jobs.remove(&id)?;
        if let Some(verdict) = verdict.filter(|_| job.ticket.is_open()) {
            job.ticket.settle(verdict, None);
        }
        job.lane
    }
}

impl QueueConsumer {
    /// Runs `handler` on every message, up to `queue.concurrency` at the
    /// same time, and settles each by what the handler returns.
    ///
    /// The handler takes any type that is read from JSON, or the
    /// [`QueueMessage`] itself. What it returns decides about the message:
    ///
    /// - Nothing or `Ok(())`: it is acked.
    /// - An error: it comes again after a wait, and goes to the dead-letter
    ///   stream after `max_deliveries` tries. So does one whose handler
    ///   panics.
    /// - An [`Outcome`], for the rest.
    ///
    /// With the mode `key-shared` the messages of one key are handled one
    /// after the other, and with `failover` and `exclusive` those of one
    /// partition.
    ///
    /// This returns once the consumer was told to stop, with the handlers
    /// that were running done or given `queue.shutdown_grace_ms`. Dropping it
    /// ends the handlers at once; their messages go back to the queue.
    ///
    /// # Errors
    ///
    /// Why the queue cannot be served any more, such as that its
    /// subscription was deleted. [`Error::Config`] if `queue.ack` is
    /// `manual` and the handler does not take a [`QueueMessage`].
    pub async fn consume<T, F, Fut>(mut self, handler: F) -> Result<(), Error>
    where
        T: FromMessage,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        let shared = Arc::clone(self.shared());
        if shared.settings.ack == AckMode::Manual && !T::can_settle() {
            return Err(ConfigError::one(
                "queue.ack",
                "is `manual`, and the handler takes a value it cannot settle: have it take a \
                 `QueueMessage`, or set `queue.ack` to `auto`",
            )
            .into());
        }
        let handling = shared.handle();
        let mut runner = Runner::new(&shared, handler);
        let mut result = Ok(());
        let deadline = loop {
            tokio::select! {
                Some(ended) = runner.running.join_next_with_id() => {
                    let lane = runner.end(ended, Verdict::Nack(None));
                    runner.next_of(lane);
                }
                deadline = shared.stopped() => break deadline,
                next = self.next(), if !runner.is_full() => match next {
                    Ok(message) => runner.begin(message),
                    // The other partitions go on.
                    Err(error) if shared.is_live() => {
                        tracing::warn!(%error, "a partition of a queue is not served any more");
                    }
                    Err(error) => {
                        result = Err(error);
                        shared.stop();
                    }
                },
            }
        };
        // What waits in a lane was not begun, and goes back by itself.
        runner.lanes.clear();
        loop {
            tokio::select! {
                ended = runner.running.join_next_with_id() => match ended {
                    Some(ended) => {
                        runner.end(ended, Verdict::Nack(None));
                    }
                    None => break,
                },
                () = sleep_until(deadline) => {
                    tracing::warn!(
                        handlers = runner.running.len(),
                        "handlers were still running when the grace period ended"
                    );
                    runner.running.abort_all();
                    while let Some(ended) = runner.running.join_next_with_id().await {
                        // It was begun, so this delivery counts.
                        runner.end(ended, Verdict::Nack(Some(Duration::ZERO)));
                    }
                    break;
                }
            }
        }
        drop(handling);
        shared.ended().await;
        result
    }
}
