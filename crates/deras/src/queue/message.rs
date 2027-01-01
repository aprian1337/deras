// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A message of a queue, what a handler takes and what it returns.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use deras_proto::api::Delivery;
use serde::de::DeserializeOwned;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::desk::{Fate, Lanes, Receipt, Verdict};
use super::station::{Origin, Waiter};
use crate::config::ConfigError;
use crate::{Error, Record};

/// A message handed out by a queue, locked for this consumer until it is
/// settled.
///
/// Settle it with [`ack`](Self::ack) once its work is done, or with one of
/// the others. The first word counts. One that is dropped without a word
/// counts as failed, as with [`nack`](Self::nack).
///
/// Each returns a [`Settling`]. The message is settled whether or not that
/// is awaited; awaiting it says whether the server took it.
pub struct QueueMessage {
    record: Record,
    attempt: u32,
    deliveries: u32,
    ticket: Ticket,
    /// Whether the application has it, and dropping it says something.
    given: bool,
}

/// What it takes to settle a message.
#[derive(Clone, Debug)]
pub(super) struct Ticket {
    pub(super) receipt: Receipt,
    /// The hash of its key.
    pub(super) key: Option<u64>,
    /// Its place among those that it came with.
    pub(super) place: usize,
    pub(super) origin: Arc<Origin>,
}

impl fmt::Debug for QueueMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueMessage")
            .field("record", &self.record)
            .field("attempt", &self.attempt)
            .field("deliveries", &self.deliveries)
            .finish_non_exhaustive()
    }
}

impl QueueMessage {
    pub(super) const fn new(record: Record, delivery: &Delivery, ticket: Ticket) -> Self {
        Self {
            record,
            attempt: delivery.attempt,
            deliveries: delivery.deliveries,
            ticket,
            given: false,
        }
    }

    /// The record the message is: its value, key, headers, and where it is
    /// in the stream.
    #[must_use]
    pub const fn record(&self) -> &Record {
        &self.record
    }

    /// Its value; empty if it has none.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.record.value()
    }

    /// Its value read as JSON.
    ///
    /// # Errors
    ///
    /// [`Error::Deserialize`] if the value is not the JSON of a `T`.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T, Error> {
        self.record.json()
    }

    /// How often it was handed out, this time included. It goes up by one
    /// each time.
    #[must_use]
    pub const fn attempt(&self) -> u32 {
        self.attempt
    }

    /// How many of those count towards the subscription's `max_deliveries`:
    /// all but the ones that were released.
    #[must_use]
    pub const fn deliveries(&self) -> u32 {
        self.deliveries
    }

    /// The work is done: nobody gets the message again.
    pub fn ack(self) -> Settling {
        self.settle(Verdict::Ack)
    }

    /// The work is done on this message and on every one before it on its
    /// partition that this consumer has.
    ///
    /// # Errors
    ///
    /// The returned future resolves to [`Error::Config`] if the
    /// subscription's mode lets several consumers work on a partition, where
    /// "before" means nothing.
    pub fn ack_through(self) -> Settling {
        if self.ticket.origin.shared.lanes == Lanes::Partition {
            return self.settle(Verdict::AckThrough);
        }
        Settling(Answer::Failed(
            ConfigError::one(
                "ack_through",
                "needs a subscription with the mode `failover` or `exclusive`",
            )
            .into(),
        ))
    }

    /// The work failed: the message comes again after the wait that the
    /// subscription's `retry` names, or goes to the dead-letter stream if it
    /// was delivered `max_deliveries` times.
    pub fn nack(self) -> Settling {
        self.settle(Verdict::Nack(None))
    }

    /// As [`nack`](Self::nack), with this wait.
    pub fn nack_after(self, wait: Duration) -> Settling {
        self.settle(Verdict::Nack(Some(wait)))
    }

    /// The work was not begun: the message goes to whoever is free, and this
    /// delivery does not count.
    pub fn release(self) -> Settling {
        self.settle(Verdict::Release)
    }

    /// The work can never succeed: the message goes to the dead-letter
    /// stream, with this reason, of which the first 256 bytes are kept.
    pub fn reject(self, reason: impl Into<String>) -> Settling {
        let reason: String = reason.into();
        self.settle(Verdict::Reject(Some(reason.into())))
    }

    /// The work goes on: the lock starts again, for as long as before. The
    /// consumer does this by itself unless `queue.auto_touch` is off.
    pub fn touch(&self) -> Settling {
        self.renew(None)
    }

    /// The work goes on: the lock runs for this long from now on, within the
    /// subscription's `lock_min_ms` and `lock_max_ms`.
    pub fn touch_for(&self, lock: Duration) -> Settling {
        self.renew(Some(lock))
    }

    fn renew(&self, lock: Option<Duration>) -> Settling {
        let (sender, answer) = oneshot::channel();
        let Ticket {
            receipt, origin, ..
        } = &self.ticket;
        origin
            .station
            .touch(*receipt, lock, Waiter::Renewed(sender));
        Settling(Answer::Renewed(self.ticket.clone(), answer))
    }

    fn settle(mut self, verdict: Verdict) -> Settling {
        self.given = false;
        let tell = Waiter::Settled {
            place: self.ticket.place,
            fates: Arc::clone(&self.ticket.origin.fates),
        };
        self.ticket.settle(verdict, Some(tell));
        Settling(Answer::Settled(self.ticket.clone()))
    }

    /// The same message once more, for a handler that gets it again.
    pub(super) fn again(&self) -> Self {
        Self {
            record: self.record.clone(),
            attempt: self.attempt,
            deliveries: self.deliveries,
            ticket: self.ticket.clone(),
            given: false,
        }
    }

    /// Dropping it says that its work failed.
    pub(super) fn unsupervised(mut self) -> Self {
        self.given = true;
        self
    }

    pub(super) const fn ticket(&self) -> &Ticket {
        &self.ticket
    }

    /// The application gets it now, unless it is not the consumer's any
    /// more.
    pub(super) fn give(mut self) -> Option<Self> {
        let Ticket {
            receipt, origin, ..
        } = &self.ticket;
        self.given = origin.station.desk().take(*receipt, Instant::now());
        self.given.then_some(self)
    }

    /// Leaves it to the holder of the ticket to settle it, unless the
    /// application does.
    pub(super) fn supervised(mut self) -> Self {
        self.given = false;
        self
    }
}

impl Ticket {
    pub(super) fn settle(&self, verdict: Verdict, tell: Option<Waiter>) {
        let Origin {
            station, shared, ..
        } = &*self.origin;
        station.settle(shared, self.receipt, verdict, tell);
    }

    /// Whether nobody settled the message yet.
    pub(super) fn is_open(&self) -> bool {
        self.origin.station.desk().has(self.receipt)
    }

    /// What messages that are handled one after the other have in common.
    pub(super) fn lane(&self) -> Option<(u32, u64)> {
        let partition = self.origin.station.index;
        match self.origin.shared.lanes {
            Lanes::None => None,
            Lanes::Keys => self.key.map(|key| (partition, key)),
            Lanes::Partition => Some((partition, 0)),
        }
    }
}

impl Drop for QueueMessage {
    fn drop(&mut self) {
        if self.given && self.ticket.is_open() {
            self.ticket.settle(Verdict::Nack(None), None);
        }
    }
}

/// Whether the server took what was decided about a message.
///
/// It resolves to [`Error::LockLost`] if the message was not the consumer's
/// any more. An ack that resolves to `Ok` holds: nobody gets the message
/// again, not even after a crash of the server.
#[derive(Debug)]
pub struct Settling(Answer);

#[derive(Debug)]
enum Answer {
    Settled(Ticket),
    Renewed(Ticket, oneshot::Receiver<Result<Fate, Error>>),
    Failed(Error),
}

impl Future for Settling {
    type Output = Result<(), Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (ticket, fate) = match &mut self.0 {
            Answer::Failed(error) => return Poll::Ready(Err(error.clone())),
            Answer::Settled(ticket) => {
                let fate = ready!(ticket.origin.fates.poll(ticket.place, cx));
                (ticket, fate)
            }
            Answer::Renewed(ticket, answer) => {
                let fate = ready!(Pin::new(answer).poll(cx));
                (ticket, fate.unwrap_or(Err(Error::Closed)))
            }
        };
        Poll::Ready(ticket.origin.outcome(ticket.receipt.offset, fate))
    }
}

/// What a handler takes: any type that is read from JSON, or the
/// [`QueueMessage`] itself, with its key, headers and attempt.
pub trait FromMessage: Sized {
    /// Makes one of a message.
    ///
    /// # Errors
    ///
    /// Why the message is not one. What happens to it then is up to
    /// `queue.on_decode_error`.
    fn from_message(message: QueueMessage) -> Result<Self, Error>;

    /// Whether a handler can settle the message with this.
    #[must_use]
    fn can_settle() -> bool {
        false
    }
}

impl FromMessage for QueueMessage {
    fn from_message(message: QueueMessage) -> Result<Self, Error> {
        Ok(message)
    }

    fn can_settle() -> bool {
        true
    }
}

impl<T: DeserializeOwned> FromMessage for T {
    fn from_message(message: QueueMessage) -> Result<Self, Error> {
        // What becomes of it is up to the consumer.
        message.supervised().json()
    }
}

/// What became of a message, for a handler that wants to say more than
/// whether it went well.
///
/// ```
/// use deras::Outcome;
/// # struct Payment { card_expired: bool }
///
/// # async fn charge(_: &Payment) -> Result<(), std::io::Error> { Ok(()) }
/// async fn handle(payment: Payment) -> Result<Outcome, std::io::Error> {
///     if payment.card_expired {
///         return Ok(Outcome::Reject("the card has expired".into()));
///     }
///     charge(&payment).await?;
///     Ok(Outcome::Ack)
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// It is done.
    Ack,
    /// It failed: again after the subscription's `retry`.
    Nack,
    /// It failed: again after this wait.
    NackAfter(Duration),
    /// It was not begun: again at once, and this delivery does not count.
    Release,
    /// It can never succeed: to the dead-letter stream, with this reason.
    Reject(String),
}

impl Outcome {
    pub(super) fn verdict(self) -> Verdict {
        match self {
            Self::Ack => Verdict::Ack,
            Self::Nack => Verdict::Nack(None),
            Self::NackAfter(wait) => Verdict::Nack(Some(wait)),
            Self::Release => Verdict::Release,
            Self::Reject(reason) => Verdict::Reject(Some(reason.into())),
        }
    }
}

/// What a handler returns: nothing, an [`Outcome`], or a `Result` of either.
/// An error counts as [`Outcome::Nack`], and is logged.
pub trait IntoOutcome {
    /// What became of the message.
    ///
    /// # Errors
    ///
    /// Why the handler failed, for the log.
    fn into_outcome(self) -> Result<Outcome, String>;
}

impl IntoOutcome for () {
    fn into_outcome(self) -> Result<Outcome, String> {
        Ok(Outcome::Ack)
    }
}

impl IntoOutcome for Outcome {
    fn into_outcome(self) -> Result<Outcome, String> {
        Ok(self)
    }
}

impl<T: IntoOutcome, E: fmt::Display> IntoOutcome for Result<T, E> {
    fn into_outcome(self) -> Result<Outcome, String> {
        self.map_err(|e| e.to_string())
            .and_then(IntoOutcome::into_outcome)
    }
}

/// What became of the messages of a batch, for a handler that knows it of each.
///
/// They are all acked unless it says otherwise:
///
/// ```
/// use deras::{Outcome, Outcomes};
/// # struct Row; struct Conflict { row: usize }
/// # async fn insert(_: &[Row]) -> Result<Vec<Conflict>, std::io::Error> { Ok(vec![]) }
///
/// async fn handle(rows: Vec<Row>) -> Result<Outcomes, std::io::Error> {
///     let mut outcomes = Outcomes::default();
///     for conflict in insert(&rows).await? {
///         outcomes.set(conflict.row, Outcome::Reject("it is there already".into()));
///     }
///     Ok(outcomes)
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcomes {
    all: Outcome,
    but: Vec<(usize, Outcome)>,
}

impl Default for Outcomes {
    fn default() -> Self {
        Self::all(Outcome::Ack)
    }
}

impl Outcomes {
    /// The same for all of them.
    #[must_use]
    pub const fn all(outcome: Outcome) -> Self {
        Self {
            all: outcome,
            but: Vec::new(),
        }
    }

    /// Another one for the message at `place`, counted from 0 in the batch the
    /// handler got. The last word on a message counts.
    pub fn set(&mut self, place: usize, outcome: Outcome) {
        self.but.push((place, outcome));
    }

    /// The outcome of each of `count` messages, or the first place that is
    /// not one of theirs.
    pub(super) fn of(self, count: usize) -> Result<Vec<Outcome>, usize> {
        let mut each = vec![self.all; count];
        for (place, outcome) in self.but {
            *each.get_mut(place).ok_or(place)? = outcome;
        }
        Ok(each)
    }
}

/// What the handler of a batch returns: nothing, an [`Outcome`] for all of
/// its messages, [`Outcomes`] for each, or a `Result` of these.
pub trait IntoOutcomes {
    /// What became of the messages.
    ///
    /// # Errors
    ///
    /// Why the handler failed, if it does not know which message did it.
    fn into_outcomes(self) -> Result<Outcomes, String>;
}

impl IntoOutcomes for () {
    fn into_outcomes(self) -> Result<Outcomes, String> {
        Ok(Outcomes::default())
    }
}

impl IntoOutcomes for Outcome {
    fn into_outcomes(self) -> Result<Outcomes, String> {
        Ok(Outcomes::all(self))
    }
}

impl IntoOutcomes for Outcomes {
    fn into_outcomes(self) -> Result<Outcomes, String> {
        Ok(self)
    }
}

impl<T: IntoOutcomes, E: fmt::Display> IntoOutcomes for Result<T, E> {
    fn into_outcomes(self) -> Result<Outcomes, String> {
        self.map_err(|e| e.to_string())
            .and_then(IntoOutcomes::into_outcomes)
    }
}
