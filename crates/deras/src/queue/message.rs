// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A message of a queue, what a handler takes and what it returns.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use deras_proto::api::Delivery;
use serde::de::DeserializeOwned;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::desk::{Lanes, Receipt, Verdict};
use super::station::{Shared, Station, Waiter};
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
#[derive(Clone)]
pub(super) struct Ticket {
    receipt: Receipt,
    /// The hash of its key.
    key: Option<u64>,
    station: Arc<Station>,
    shared: Arc<Shared>,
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
    pub(super) fn new(
        record: Record,
        delivery: &Delivery,
        key: Option<u64>,
        receipt: Receipt,
        station: Arc<Station>,
        shared: Arc<Shared>,
    ) -> Self {
        Self {
            record,
            attempt: delivery.attempt,
            deliveries: delivery.deliveries,
            ticket: Ticket {
                receipt,
                key,
                station,
                shared,
            },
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
        if self.ticket.shared.lanes == Lanes::Partition {
            return self.settle(Verdict::AckThrough);
        }
        Settling::failed(
            ConfigError::one(
                "ack_through",
                "needs a subscription with the mode `failover` or `exclusive`",
            )
            .into(),
        )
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
        let Ticket {
            receipt,
            station,
            shared,
            ..
        } = &self.ticket;
        let (sender, answer) = oneshot::channel();
        station.touch(shared, *receipt, lock, Waiter::new(*receipt, sender));
        Settling(answer)
    }

    fn settle(mut self, verdict: Verdict) -> Settling {
        self.given = false;
        let receipt = self.ticket.receipt;
        let (sender, answer) = oneshot::channel();
        self.ticket
            .settle(verdict, Some(Waiter::new(receipt, sender)));
        Settling(answer)
    }

    pub(super) const fn ticket(&self) -> &Ticket {
        &self.ticket
    }

    /// The application gets it now, unless it is not the consumer's any
    /// more.
    pub(super) fn give(mut self) -> Option<Self> {
        let Ticket {
            receipt, station, ..
        } = &self.ticket;
        self.given = station.desk().take(*receipt, Instant::now());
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
        self.station
            .settle(&self.shared, self.receipt, verdict, tell);
    }

    /// Whether nobody settled the message yet.
    pub(super) fn is_open(&self) -> bool {
        self.station.desk().has(self.receipt)
    }

    /// What messages that are handled one after the other have in common.
    pub(super) fn lane(&self) -> Option<(u32, u64)> {
        match self.shared.lanes {
            Lanes::None => None,
            Lanes::Keys => self.key.map(|key| (self.station.index, key)),
            Lanes::Partition => Some((self.station.index, 0)),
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
pub struct Settling(oneshot::Receiver<Result<(), Error>>);

impl Settling {
    fn failed(error: Error) -> Self {
        let (sender, answer) = oneshot::channel();
        let _ = sender.send(Err(error));
        Self(answer)
    }
}

impl Future for Settling {
    type Output = Result<(), Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let answer = std::task::ready!(Pin::new(&mut self.0).poll(cx));
        Poll::Ready(answer.unwrap_or(Err(Error::Closed)))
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
