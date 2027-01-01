// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The way to one partition: publishers fill a pile of batches, and one
//! task sends them in order and settles each.

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use deras_proto::api::{
    Acks as WireAcks, ExpectOf, Expectation, InitProducerIdRequest, InitProducerIdResponse, List,
    ProducePartition, ProduceRequest, ProduceResponse, ProducerIdentity,
};
use deras_proto::batch::{BatchBuilder, BatchEncoder, EncodeError, NewRecord, Seal, set_producer};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::{Offset, PartitionUid, StreamUid};
use tokio::sync::{Notify, OnceCell, OwnedSemaphorePermit};
use tokio::time::Instant;

use super::delivery::{Delivery, Fate, Reports, Stored};
use super::metrics::Metrics;
use super::window::{BatchId, Refused, Stamp, Verdict, Window};
use crate::cluster::Cluster;
use crate::config::{Acks, ProducerSettings};
use crate::conn::{Answer, CallError};
use crate::message::{Expect, Message, Outbound};
use crate::retry::Backoff;
use crate::wire::{self, Incoming, Refusal};
use crate::{Error, lock};

/// What every lane of a producer shares.
#[derive(Debug)]
pub(crate) struct LaneContext {
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) settings: ProducerSettings,
    pub(crate) reports: Arc<Reports>,
    /// Where the lanes' tasks run, so that a publish from a thread outside
    /// the runtime can start one.
    pub(crate) runtime: tokio::runtime::Handle,
    /// The identity every lane starts with. Sequences are counted per
    /// partition, so lanes can share it; one that has to start over gets an
    /// identity of its own.
    pub(crate) identity: OnceCell<ProducerIdentity>,
}

/// A batch being filled.
struct Open {
    builder: BatchBuilder,
    fate: Arc<Fate>,
    room: OwnedSemaphorePermit,
    since: Instant,
    /// What its one message expects, which has the batch to itself.
    expect: Option<Expect>,
}

/// Records that come closer together than this share a batch while another one
/// is on its way.
const DENSE: Duration = Duration::from_micros(500);

/// How long after that one such a batch leaves.
const APART: Duration = Duration::from_millis(1);

#[derive(Default)]
struct Pile {
    /// Full, or to be sent without waiting any longer. Oldest first.
    sealed: VecDeque<Open>,
    open: Option<Open>,
    /// The fates of batches that were published and maybe not settled yet,
    /// oldest first, for a flush to wait for.
    unsettled: VecDeque<Arc<Fate>>,
    closed: bool,
    /// How long the last batch became, as a guess at the next.
    typical: usize,
}

/// One partition of a producer.
pub(crate) struct Lane {
    pub(crate) index: u32,
    pub(crate) partition: PartitionUid,
    pub(crate) stream: StreamUid,
    pile: Mutex<Pile>,
    /// Tells the task that the pile changed in a way it acts on.
    changed: Notify,
}

impl std::fmt::Debug for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lane")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

/// How large batches may get.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BatchLimit {
    /// Bytes past which a batch takes no more records.
    pub(crate) bytes: usize,
    pub(crate) records: u32,
}

impl Lane {
    /// A lane to partition `index`, with the task that serves it.
    pub(crate) fn start(
        index: u32,
        partition: PartitionUid,
        stream: (StreamUid, String),
        context: Arc<LaneContext>,
    ) -> Arc<Self> {
        let lane = Arc::new(Self {
            index,
            partition,
            stream: stream.0,
            pile: Mutex::default(),
            changed: Notify::new(),
        });
        let runtime = context.runtime.clone();
        let task = Task::new(Arc::clone(&lane), stream.1, context);
        runtime.spawn(task.run());
        lane
    }

    /// Adds a message to the batch being filled, or to a new one.
    pub(crate) fn append(
        &self,
        message: &Message,
        headers: Outbound<'_>,
        timestamp_ms: i64,
        room: OwnedSemaphorePermit,
        limit: BatchLimit,
        reports: &Arc<Reports>,
    ) -> Result<Delivery, Error> {
        let record = NewRecord {
            timestamp_ms,
            key: message.key.as_deref(),
            value: message.value.as_deref(),
        };
        let invalid = |e: EncodeError| Error::InvalidMessage(e.to_string());
        let mut pile = lock(&self.pile);
        if pile.closed {
            return Err(Error::Closed);
        }
        let mut wake = false;
        if let Some(open) = &pile.open {
            let len = open
                .builder
                .len_of(&record, headers.clone())
                .map_err(invalid)?;
            if message.expect.is_some() || open.builder.batch_len() + len > limit.bytes {
                pile.seal();
                wake = true;
            }
        }
        let delivery = if let Some(open) = &mut pile.open {
            let index = open.builder.push(&record, headers).map_err(invalid)?;
            open.room.merge(room);
            open.fate.delivery(index)
        } else {
            let mut builder = BatchBuilder::with_capacity(room_for(pile.typical, limit.bytes));
            let index = builder.push(&record, headers).map_err(invalid)?;
            let fate = Fate::new(self.index, Arc::clone(reports));
            let delivery = fate.delivery(index);
            pile.unsettled.push_back(Arc::clone(&fate));
            pile.open = Some(Open {
                builder,
                fate,
                room,
                since: Instant::now(),
                expect: message.expect,
            });
            // The task has a new linger to wait for.
            wake = true;
            delivery
        };
        if let Some(open) = &pile.open
            && (open.expect.is_some()
                || open.builder.record_count() >= limit.records
                || open.builder.batch_len() >= limit.bytes)
        {
            pile.seal();
            wake = true;
        }
        drop(pile);
        if wake {
            self.changed.notify_one();
        }
        Ok(delivery)
    }

    /// Whether a batch is being filled.
    pub(crate) fn is_filling(&self) -> bool {
        lock(&self.pile).open.is_some()
    }

    /// Stops waiting for the batch being filled to fill, and returns every
    /// batch that is not settled yet.
    pub(crate) fn flush(&self) -> Vec<Arc<Fate>> {
        let mut pile = lock(&self.pile);
        pile.seal();
        pile.forget_settled();
        let unsettled = pile.unsettled.iter().cloned().collect();
        drop(pile);
        self.changed.notify_one();
        unsettled
    }

    /// Takes nothing more. What was taken is still sent, and then the task
    /// ends.
    pub(crate) fn close(&self) {
        let mut pile = lock(&self.pile);
        pile.closed = true;
        pile.seal();
        drop(pile);
        self.changed.notify_one();
    }
}

impl Pile {
    fn seal(&mut self) {
        if let Some(open) = self.open.take() {
            self.typical = open.builder.batch_len();
            self.sealed.push_back(open);
        }
    }

    fn forget_settled(&mut self) {
        while self.unsettled.front().is_some_and(|fate| fate.is_settled()) {
            self.unsettled.pop_front();
        }
    }

    /// When the oldest batch was started.
    fn oldest(&self) -> Option<Instant> {
        self.sealed
            .front()
            .or(self.open.as_ref())
            .map(|batch| batch.since)
    }

    fn pop(&mut self) -> Option<Open> {
        if self.sealed.is_empty() {
            self.seal();
        }
        self.sealed.pop_front()
    }
}

/// A batch as it goes over the network.
struct Parcel {
    bytes: Bytes,
    /// The stamp `bytes` holds.
    stamp: Option<Stamp>,
    records: u32,
    expect: Option<Expect>,
    fate: Arc<Fate>,
    /// Holds the batch's share of the buffer until it is settled.
    _room: OwnedSemaphorePermit,
    deadline: Instant,
    attempts: u32,
    /// Why the last attempt failed.
    last: Option<Error>,
}

/// What the task has another future do for it, one at a time.
enum Done {
    Identity(Result<ProducerIdentity, Error>),
    Sent {
        id: BatchId,
        /// Which knowledge of the stream it was sent by.
        generation: u64,
        /// The answer to come, or none with `acks = none`.
        result: Result<Option<Answer>, CallError>,
    },
}

type Work = Pin<Box<dyn Future<Output = Done> + Send>>;

/// A batch the server has, and its answer to come.
struct Awaited {
    id: BatchId,
    generation: u64,
    answer: Answer,
    deadline: Instant,
}

/// Why a batch was not confirmed.
struct Failure {
    refused: Refused,
    error: Error,
    /// Whether the server may have written it.
    ambiguous: bool,
    /// How long the server asks to wait.
    after: Option<Duration>,
    /// Whether what the client knows of the stream is wrong.
    stale: bool,
}

struct Task {
    lane: Arc<Lane>,
    stream: String,
    context: Arc<LaneContext>,
    window: Window<Parcel>,
    work: Option<Work>,
    answers: Vec<Awaited>,
    /// Whether the producer's shared identity is still to be used.
    fresh: bool,
    backoff: Backoff,
    /// When the last batch left the pile.
    left: Option<Instant>,
    /// Nothing is sent before this.
    not_before: Option<Instant>,
    /// Knowledge of the stream up to this generation was found wrong.
    stale: u64,
    encoder: BatchEncoder,
}

impl Task {
    fn new(lane: Arc<Lane>, stream: String, context: Arc<LaneContext>) -> Self {
        let settings = &context.settings;
        Self {
            lane,
            stream,
            window: Window::new(settings.max_in_flight_batches, settings.idempotence),
            backoff: Backoff::new(settings.retry_backoff),
            context,
            work: None,
            answers: Vec::new(),
            fresh: true,
            left: None,
            not_before: None,
            stale: 0,
            encoder: BatchEncoder::new(),
        }
    }

    async fn run(mut self) {
        loop {
            if self.context.cluster.is_closed() {
                self.fail_all(&Error::Closed);
                lock(&self.lane.pile).closed = true;
                return;
            }
            let now = Instant::now();
            self.expire(now);
            self.fill(now);
            self.start_work(now);
            let wake = {
                let mut pile = lock(&self.lane.pile);
                pile.forget_settled();
                if pile.closed && pile.oldest().is_none() && self.window.is_empty() {
                    return;
                }
                self.next_wake(&pile)
            };
            let cluster = Arc::clone(&self.context.cluster);
            tokio::select! {
                done = until(&mut self.work) => {
                    self.work = None;
                    self.finish(done);
                }
                (at, answer) = first_of(&mut self.answers) => {
                    let awaited = self.answers.swap_remove(at);
                    self.answered(&awaited, answer);
                }
                () = self.lane.changed.notified() => {}
                () = sleep_until(wake) => {}
                () = cluster.closed() => {}
            }
        }
    }

    /// When the batch being filled since `since` leaves though it is not full.
    fn leaves(&self, since: Instant) -> Instant {
        let company = self.left.filter(|_| !self.window.is_empty());
        leaves(since, self.context.settings.linger, company)
    }

    /// When there is something to do though nothing happens.
    fn next_wake(&self, pile: &Pile) -> Option<Instant> {
        let settings = &self.context.settings;
        let mut wakes = Vec::with_capacity(5);
        wakes.extend(self.answers.iter().map(|a| a.deadline).min());
        wakes.extend(self.window.iter().map(|(_, parcel)| parcel.deadline).min());
        if let Some(since) = pile.oldest() {
            wakes.push(since + settings.delivery_timeout);
            if self.window.has_room() {
                wakes.push(self.leaves(since));
            }
        }
        if self.work.is_none() {
            wakes.extend(self.not_before);
        }
        wakes.into_iter().min()
    }

    /// Gives up the batches whose time is up.
    fn expire(&mut self, now: Instant) {
        let after = self.context.settings.delivery_timeout;
        let late = |last: Option<Error>| Error::DeliveryTimeout {
            after,
            last: last.map(Box::new),
        };
        let expired: Vec<_> = self
            .window
            .iter()
            .filter(|(_, parcel)| parcel.deadline <= now)
            .map(|(id, _)| id)
            .collect();
        for id in expired {
            self.answers.retain(|awaited| awaited.id != id);
            if let Some(mut parcel) = self.window.give_up(id) {
                let last = parcel.last.take();
                self.fail(&parcel, late(last));
            }
        }
        loop {
            let mut pile = lock(&self.lane.pile);
            if pile.oldest().is_none_or(|since| since + after > now) {
                break;
            }
            let batch = pile.pop();
            drop(pile);
            if let Some(batch) = batch {
                self.give_up(&batch, late(None));
            }
        }
        // An answer that is late may still come, but not to this attempt.
        let mut waiting = std::mem::take(&mut self.answers);
        waiting.retain(|awaited| {
            if awaited.deadline > now {
                return true;
            }
            self.failed(
                awaited.id,
                awaited.generation,
                Failure::no_answer(Error::Timeout {
                    what: "Produce",
                    after: self.context.cluster.settings.request_timeout,
                }),
            );
            false
        });
        self.answers = waiting;
    }

    /// Moves batches that are due from the pile to the window.
    fn fill(&mut self, now: Instant) {
        while self.window.has_room() {
            let batch = {
                let mut pile = lock(&self.lane.pile);
                match (&pile.sealed.front(), &pile.open) {
                    (Some(_), _) => pile.pop(),
                    (None, Some(open)) if self.leaves(open.since) <= now => pile.pop(),
                    _ => None,
                }
            };
            let Some(mut batch) = batch else { break };
            self.left = Some(now);
            let stamp = self.window.next_stamp();
            let seal = Seal {
                partition_uid: self.lane.partition,
                compression: self.context.settings.compression.into(),
                producer: stamp,
            };
            let records = batch.builder.record_count();
            match batch.builder.finish(&seal, &mut self.encoder) {
                Ok(bytes) => {
                    let parcel = Parcel {
                        bytes: bytes.into(),
                        stamp,
                        records,
                        expect: batch.expect,
                        fate: batch.fate,
                        _room: batch.room,
                        deadline: batch.since + self.context.settings.delivery_timeout,
                        attempts: 0,
                        last: None,
                    };
                    self.window.admit(parcel, records);
                }
                Err(error) => {
                    Metrics::add(&self.context.reports.metrics.failed, records.into());
                    batch
                        .fate
                        .settle(Err(Error::InvalidMessage(error.to_string())));
                }
            }
        }
    }

    /// Starts what comes next, if nothing is under way: an identity, or the
    /// first batch that waits to be sent.
    fn start_work(&mut self, now: Instant) {
        if self.work.is_some() || self.not_before.is_some_and(|at| at > now) {
            return;
        }
        self.not_before = None;
        if self.window.needs_identity() {
            let wanted = !self.window.is_empty() || lock(&self.lane.pile).oldest().is_some();
            if wanted {
                let context = Arc::clone(&self.context);
                let fresh = std::mem::take(&mut self.fresh);
                self.work = Some(Box::pin(async move {
                    Done::Identity(if fresh {
                        context
                            .identity
                            .get_or_try_init(|| new_identity(&context.cluster))
                            .await
                            .copied()
                    } else {
                        new_identity(&context.cluster).await
                    })
                }));
            }
            return;
        }
        if !self.window.has_waiting() {
            return;
        }
        if self.window.next_was_sent() {
            if let Err(wait) = self.context.cluster.budget.spend() {
                self.not_before = Some(now + wait);
                return;
            }
            Metrics::add(&self.context.reports.metrics.retries, 1);
        }
        let Some((id, parcel, stamp)) = self.window.send_next() else {
            return;
        };
        parcel.stamp_as(stamp);
        parcel.attempts += 1;
        let shipment = Shipment {
            cluster: Arc::clone(&self.context.cluster),
            stream: (self.lane.stream, self.stream.clone()),
            index: self.lane.index,
            acks: self.context.settings.acks,
            newer_than: self.stale,
            deadline: self
                .context
                .cluster
                .settings
                .request_timeout
                .min(parcel.deadline.saturating_duration_since(now)),
            batch: parcel.bytes.clone(),
            expect: parcel.expect,
        };
        self.work = Some(Box::pin(async move {
            let (generation, result) = shipment.run().await;
            Done::Sent {
                id,
                generation,
                result,
            }
        }));
    }

    fn finish(&mut self, done: Done) {
        match done {
            Done::Identity(Ok(identity)) => {
                self.backoff.reset();
                self.window.set_identity(identity);
            }
            Done::Identity(Err(error)) if error.is_retryable() => {
                // It may have been the shared one that failed.
                self.fresh = self.window.is_empty() && !self.context.identity.initialized();
                self.back_off(None);
            }
            Done::Identity(Err(error)) => self.fail_all(&error),
            Done::Sent {
                id,
                generation,
                result: Ok(Some(answer)),
            } => {
                // Given up while it was being sent: dropping the answer
                // cancels it.
                if self.window.get_mut(id).is_some() {
                    self.answers.push(Awaited {
                        id,
                        generation,
                        answer,
                        deadline: Instant::now() + self.context.cluster.settings.request_timeout,
                    });
                }
            }
            Done::Sent {
                id,
                result: Ok(None),
                ..
            } => self.confirmed(
                id,
                Stored {
                    base_offset: None,
                    append_time_ms: None,
                },
            ),
            Done::Sent {
                id,
                generation,
                result: Err(error),
            } => {
                let failure = match error {
                    CallError::NotSent(error) => Failure {
                        ambiguous: false,
                        ..Failure::no_answer(error)
                    },
                    CallError::NoAnswer(error) => Failure::no_answer(error),
                };
                self.failed(id, generation, failure);
            }
        }
    }

    fn answered(&mut self, awaited: &Awaited, answer: Result<Incoming, Error>) {
        let failure = match answer {
            Ok(incoming) => match stored(&incoming.meta) {
                Ok(Ok(stored)) => return self.confirmed(awaited.id, stored),
                Ok(Err((refusal, last))) => {
                    if refusal.code == ErrorCode::WRONG_LAST_OFFSET {
                        Failure::outrun(Error::WrongLastOffset {
                            stream: self.stream.clone(),
                            partition: self.lane.index,
                            last,
                        })
                    } else {
                        Failure::refused(refusal)
                    }
                }
                Err(message) => Failure::no_answer(Error::Protocol {
                    address: self.stream.clone(),
                    message,
                }),
            },
            Err(error) => Failure::no_answer(error),
        };
        self.failed(awaited.id, awaited.generation, failure);
    }

    fn confirmed(&mut self, id: BatchId, stored: Stored) {
        self.context.cluster.budget.earn();
        self.backoff.reset();
        self.not_before = None;
        // Given up before the answer came: its records were reported lost,
        // which said they may have been written.
        let Some(parcel) = self.window.confirm(id) else {
            return;
        };
        let metrics = &self.context.reports.metrics;
        Metrics::add(&metrics.records, parcel.records.into());
        Metrics::add(&metrics.batches, 1);
        Metrics::add(
            &metrics.bytes,
            u64::try_from(parcel.bytes.len()).unwrap_or(u64::MAX),
        );
        parcel.fate.settle(Ok(stored));
    }

    /// Decides whether a batch that was not confirmed is sent again.
    fn failed(&mut self, id: BatchId, generation: u64, failure: Failure) {
        let Some(parcel) = self.window.get_mut(id) else {
            return;
        };
        let Failure {
            mut refused,
            error,
            ambiguous,
            after,
            stale,
        } = failure;
        tracing::debug!(
            stream = %self.stream,
            partition = self.lane.index,
            attempt = parcel.attempts,
            %error,
            "a batch was not confirmed"
        );
        parcel.last = Some(error.clone());
        if stale {
            self.stale = self.stale.max(generation);
        }
        if after.is_some() || error.code().and_then(ErrorCode::class) == Some(ErrorClass::Throttled)
        {
            Metrics::add(&self.context.reports.metrics.throttled, 1);
        }
        // Without sequences the server cannot tell a retry from a new batch.
        if ambiguous && !self.context.settings.idempotence {
            refused = Refused::Never;
        }
        match self.window.refuse(id, refused) {
            // A batch refused for the one before it has nothing to wait for
            // but that one.
            Some(Verdict::Again) if refused != Refused::Gap => self.back_off(after),
            Some(Verdict::GiveUp(parcel)) => self.fail(&parcel, error),
            Some(Verdict::Again) | None => {}
        }
    }

    /// Waits before the next attempt. Batches that fail together, as when
    /// their connection ends, count once.
    fn back_off(&mut self, at_least: Option<Duration>) {
        let now = Instant::now();
        if self.not_before.is_none_or(|at| at <= now) {
            self.not_before = Some(now + self.backoff.next(at_least));
        }
    }

    fn fail(&self, parcel: &Parcel, error: Error) {
        Metrics::add(&self.context.reports.metrics.failed, parcel.records.into());
        parcel.fate.settle(Err(error));
    }

    fn give_up(&self, batch: &Open, error: Error) {
        let records = batch.builder.record_count();
        Metrics::add(&self.context.reports.metrics.failed, records.into());
        batch.fate.settle(Err(error));
    }

    /// Fails everything that is not settled.
    fn fail_all(&mut self, error: &Error) {
        self.answers.clear();
        let ids: Vec<_> = self.window.iter().map(|(id, _)| id).collect();
        for id in ids {
            if let Some(parcel) = self.window.give_up(id) {
                self.fail(&parcel, error.clone());
            }
        }
        loop {
            let Some(batch) = lock(&self.lane.pile).pop() else {
                break;
            };
            self.give_up(&batch, error.clone());
        }
    }
}

impl Parcel {
    /// Gives the batch the stamp it must be sent with, if it holds another.
    fn stamp_as(&mut self, stamp: Option<Stamp>) {
        if self.stamp == stamp {
            return;
        }
        if let Some((producer, first)) = stamp {
            // An earlier attempt may still hold the bytes.
            let mut bytes = std::mem::take(&mut self.bytes)
                .try_into_mut()
                .unwrap_or_else(|shared| BytesMut::from(&shared[..]));
            set_producer(&mut bytes, producer, first);
            self.bytes = bytes.freeze();
        }
        self.stamp = stamp;
    }
}

impl Failure {
    /// The network or the clock took the answer. Whether trying again can
    /// help is the error's to say, but a connection that was closed is gone
    /// for good while the client is not.
    fn no_answer(error: Error) -> Self {
        Self {
            refused: if error.is_retryable() || matches!(error, Error::Closed) {
                Refused::Retry
            } else {
                Refused::Never
            },
            error,
            ambiguous: true,
            after: None,
            stale: false,
        }
    }

    /// Another publisher was first.
    const fn outrun(error: Error) -> Self {
        Self {
            refused: Refused::Never,
            error,
            ambiguous: false,
            after: None,
            stale: false,
        }
    }

    fn refused(refusal: Refusal) -> Self {
        let class = refusal.code.class();
        let refused = match (refusal.code, class) {
            (ErrorCode::OUT_OF_ORDER_SEQUENCE, _) => Refused::Gap,
            (ErrorCode::UNKNOWN_PRODUCER, _) => Refused::UnknownProducer,
            (_, None | Some(ErrorClass::Fatal)) => Refused::Never,
            _ => Refused::Retry,
        };
        Self {
            refused,
            // The deadline may pass after the write.
            ambiguous: refusal.code == ErrorCode::DEADLINE_EXCEEDED,
            after: refusal
                .retry_after_ms
                .map(|ms| Duration::from_millis(ms.into())),
            stale: class == Some(ErrorClass::RefreshAndRetry),
            error: refusal.into_error("Produce"),
        }
    }
}

/// Reads the answer to a produce of one partition. A refusal comes with the
/// offset of the last message, if the batch expected another one.
fn stored(meta: &[u8]) -> Result<Result<Stored, (Refusal, Option<Offset>)>, String> {
    let response = match wire::response::<ProduceResponse<'_>>(meta)? {
        Ok(response) => response,
        Err(refusal) => return Ok(Err((refusal, None))),
    };
    if let Some(refusal) = Refusal::from_status(&response.status) {
        return Ok(Err((refusal, None)));
    }
    let Some(partition) = response.partitions.iter().next() else {
        return Err("its answer to a produce names no partition".into());
    };
    if !partition.error_code.is_ok() {
        let refusal = Refusal::new(
            partition.error_code,
            partition.error_message,
            response.status.retry_after_ms,
        );
        return Ok(Err((refusal, response.last_offset)));
    }
    Ok(Ok(Stored {
        base_offset: Some(partition.base_offset),
        append_time_ms: (partition.log_append_time >= 0).then_some(partition.log_append_time),
    }))
}

async fn new_identity(cluster: &Cluster) -> Result<ProducerIdentity, Error> {
    let request = InitProducerIdRequest::new(None, None);
    cluster
        .request("InitProducerId", &request, |meta| {
            let response = match wire::response::<InitProducerIdResponse<'_>>(meta)? {
                Ok(response) => response,
                Err(refusal) => return Ok(Err(refusal)),
            };
            match (Refusal::from_status(&response.status), response.producer) {
                (Some(refusal), _) => Ok(Err(refusal)),
                (None, Some(identity)) => Ok(Ok(identity)),
                (None, None) => Err("its answer holds no producer identity".into()),
            }
        })
        .await
}

/// One batch on its way to a connection.
struct Shipment {
    cluster: Arc<Cluster>,
    stream: (StreamUid, String),
    index: u32,
    acks: Acks,
    newer_than: u64,
    deadline: Duration,
    batch: Bytes,
    expect: Option<Expect>,
}

impl Shipment {
    /// Sends it and returns what the stream was known by, and the answer to
    /// come.
    async fn run(self) -> (u64, Result<Option<Answer>, CallError>) {
        let (uid, name) = &self.stream;
        let route = if self.newer_than == 0 {
            self.cluster.stream(name).await
        } else {
            self.cluster.refresh(name, self.newer_than).await
        };
        let route = match route {
            Ok(route) => route,
            Err(error) => return (self.newer_than, Err(CallError::NotSent(error))),
        };
        let partition = usize::try_from(self.index)
            .ok()
            .and_then(|index| route.partitions.get(index))
            .filter(|_| route.uid == *uid);
        let result = match partition {
            Some(partition) => self.to(partition).await,
            None => Err(CallError::NotSent(Error::Server {
                api: "Produce",
                code: ErrorCode::UNKNOWN_STREAM,
                message: format!("stream {name} was deleted, and another has its name now"),
            })),
        };
        (route.generation, result)
    }

    async fn to(
        &self,
        partition: &crate::cluster::PartitionRoute,
    ) -> Result<Option<Answer>, CallError> {
        let conn = self
            .cluster
            .to_partition(partition)
            .await
            .map_err(CallError::NotSent)?;
        let expect = self.expect.map(|expect| {
            let of = if expect.of_subject {
                ExpectOf::Subject
            } else {
                ExpectOf::Partition
            };
            Expectation::new(of, expect.last)
        });
        let partitions = [ProducePartition::new(partition.uid, 1)];
        let acks = match self.acks {
            Acks::None => WireAcks::None,
            Acks::Leader => WireAcks::Leader,
            Acks::Quorum => WireAcks::Quorum,
        };
        let request = ProduceRequest::new(acks, List::new(&partitions)).expecting(expect);
        if self.acks == Acks::None {
            conn.send_blind(&request, self.batch.clone()).await?;
            return Ok(None);
        }
        conn.send(&request, self.batch.clone(), self.deadline)
            .await
            .map(Some)
    }
}

/// When a batch leaves that was started at `since` and is not full, if the
/// last one left at `company` and is still on its way.
///
/// Where records come at a rate, those of a while share a batch then: a request
/// costs both sides as much as many records do, so one for each of them would
/// take what a higher rate needs.
fn leaves(since: Instant, linger: Duration, company: Option<Instant>) -> Instant {
    let leaves = since + linger;
    match company {
        Some(left) if since < left + DENSE => leaves.max(left + APART),
        _ => leaves,
    }
}

/// Waits for the work under way, forever if there is none.
async fn until(work: &mut Option<Work>) -> Done {
    match work {
        Some(work) => work.await,
        None => std::future::pending().await,
    }
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The first answer that is in, and where it was awaited.
async fn first_of(answers: &mut [Awaited]) -> (usize, Result<Incoming, Error>) {
    poll_fn(|cx| {
        for (at, awaited) in answers.iter_mut().enumerate() {
            if let Poll::Ready(answer) = Pin::new(&mut awaited.answer).poll(cx) {
                return Poll::Ready((at, answer));
            }
        }
        Poll::Pending
    })
    .await
}

/// The bytes a batch begins with where others had `typical` of them. One that
/// grows is copied many times over.
fn room_for(typical: usize, most: usize) -> usize {
    (typical + typical / 4).min(most)
}

#[cfg(test)]
mod tests;
