// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads one partition for a consumer: a task that keeps a subscription
//! open, grants it credit as the application reads, and starts it again
//! where it stopped after a connection is lost.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use deras_proto::api::{
    Credits, GroupRead, Position, SubscribePush, SubscribeRequest, SubscribeResponse,
};
use deras_proto::batch::{self, Decoded, Limits, MIN_BATCH_LEN, PackedRecords};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::Kind;
use deras_proto::{Offset, PartitionUid, StreamUid};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::{Instant, sleep, timeout};

use super::Place;
use super::budget::{Amount, Share};
use crate::admin;
use crate::cluster::Cluster;
use crate::conn::{Subscription, SubscriptionEvent};
use crate::retry::Backoff;
use crate::wire::{self, Incoming, Refusal};
use crate::{Error, lock};

/// Read before any push came in: how far the partition goes is not known.
const UNKNOWN: u64 = u64::MAX;

/// What the tasks of a consumer share with it.
#[derive(Debug)]
pub(super) struct Shared {
    pub(super) cluster: Arc<Cluster>,
    pub(super) stream: String,
    pub(super) uid: StreamUid,
    pub(super) filter: Option<String>,
    pub(super) share: Share,
    /// How many partitions the share is divided among.
    pub(super) partitions: AtomicU32,
    pub(super) metrics: Metrics,
}

/// Counts since the consumer was built.
#[derive(Debug, Default)]
pub(super) struct Metrics {
    pub(super) records: AtomicU64,
    pub(super) batches: AtomicU64,
    pub(super) bytes: AtomicU64,
    pub(super) resubscribed: AtomicU64,
    pub(super) missing: AtomicU64,
}

/// One partition as its task and the consumer both see it.
#[derive(Debug)]
pub(super) struct Track {
    pub(super) index: u32,
    /// The offset of the next record to hand to the application.
    pub(super) position: AtomicU64,
    /// The offset after the partition's last record, as of the last push.
    end: AtomicU64,
    /// What the application has read since the task last looked.
    returned: Mutex<Amount>,
    /// What was received and not returned.
    held: AtomicU64,
    changed: Notify,
    /// Whether another member of the group gets the partition: what came of
    /// it and was not begun is not for the application any more.
    closed: watch::Sender<bool>,
}

impl Track {
    pub(super) fn new(index: u32) -> Self {
        Self {
            index,
            position: AtomicU64::new(0),
            end: AtomicU64::new(UNKNOWN),
            returned: Mutex::new(Amount {
                records: 0,
                bytes: 0,
            }),
            held: AtomicU64::new(0),
            changed: Notify::new(),
            closed: watch::Sender::new(false),
        }
    }

    pub(super) fn close(&self) {
        self.closed.send_replace(true);
    }

    pub(super) fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    /// Resolves once it is closed.
    pub(super) async fn closing(&self) {
        // The sender lives as long as this does.
        let _ = self.closed.subscribe().wait_for(|closed| *closed).await;
    }

    /// The application is done with everything before `offset`.
    pub(super) fn done_until(&self, offset: u64) {
        self.position.fetch_max(offset, Ordering::Relaxed);
    }

    /// The application is done with this much: the server may send as much
    /// again.
    pub(super) fn give_back(&self, amount: Amount) {
        lock(&self.returned).add(amount);
        self.held
            .fetch_sub(unsigned(amount.bytes), Ordering::Relaxed);
        self.changed.notify_one();
    }

    pub(super) fn held_bytes(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    /// Records between the application and the end of the partition.
    pub(super) fn lag(&self) -> Option<u64> {
        match self.end.load(Ordering::Relaxed) {
            UNKNOWN => None,
            end => Some(end.saturating_sub(self.position.load(Ordering::Relaxed))),
        }
    }
}

fn unsigned(n: i64) -> u64 {
    u64::try_from(n).unwrap_or(0)
}

/// A batch that came in, checked and still compressed.
#[derive(Debug)]
pub(super) struct Chunk {
    pub(super) track: Arc<Track>,
    pub(super) raw: Bytes,
    pub(super) packed: PackedRecords,
    pub(super) place: Place,
    /// The offset after its last record, whether or not that is in it: a
    /// filter leaves some out.
    pub(super) end: Offset,
    pub(super) amount: Amount,
}

/// What a partition's task tells the consumer.
#[derive(Debug)]
pub(super) enum Event {
    Batch(Chunk),
    /// A partition was added to the stream, and to the consumer.
    Added(Arc<Track>),
    /// The partition cannot be read any further.
    Failed(Error),
}

/// Why a subscription did not start, or ended.
struct Ended {
    error: Error,
    retry: bool,
    /// Whether what the client knows of the stream is wrong.
    stale: bool,
    after: Option<Duration>,
}

impl From<Error> for Ended {
    fn from(error: Error) -> Self {
        Self {
            retry: error.is_retryable() || matches!(error, Error::Closed),
            error,
            stale: false,
            after: None,
        }
    }
}

impl From<Refusal> for Ended {
    fn from(refusal: Refusal) -> Self {
        let class = refusal.code.class();
        Self {
            retry: !matches!(class, None | Some(ErrorClass::Fatal)),
            stale: class == Some(ErrorClass::RefreshAndRetry),
            after: refusal
                .retry_after_ms
                .map(|ms| Duration::from_millis(ms.into())),
            error: refusal.into_error("Subscribe"),
        }
    }
}

/// The task of one partition.
pub(super) struct Follower {
    shared: Arc<Shared>,
    track: Arc<Track>,
    partition: PartitionUid,
    /// Where to start until the server resolved it.
    start: Position,
    /// The offset after the last record received.
    next: Option<Offset>,
    /// What the server may still push, plus what was received and not given
    /// back yet. Kept at the partition's share.
    window: Amount,
    /// What the server may still push.
    credit: Amount,
    events: mpsc::UnboundedSender<Event>,
    /// Knowledge of the stream up to this generation was found wrong.
    stale: u64,
    /// The consumer group it reads for. The server starts it where the group
    /// is, and records that came before are left out.
    group: Option<GroupRead>,
}

impl Follower {
    pub(super) fn new(
        shared: Arc<Shared>,
        track: Arc<Track>,
        partition: PartitionUid,
        start: Position,
        events: mpsc::UnboundedSender<Event>,
    ) -> Self {
        Self {
            shared,
            track,
            partition,
            start,
            next: None,
            window: Amount::default(),
            credit: Amount::default(),
            events,
            stale: 0,
            group: None,
        }
    }

    /// As [`new`](Self::new), for a member of a consumer group.
    pub(super) fn for_group(
        shared: Arc<Shared>,
        track: Arc<Track>,
        partition: PartitionUid,
        group: GroupRead,
        events: mpsc::UnboundedSender<Event>,
    ) -> Self {
        let mut follower = Self::new(shared, track, partition, Position::Earliest, events);
        follower.group = Some(group);
        follower
    }

    /// Starts the subscription, trying again until `deadline`. The start is
    /// resolved then: what is published later is read.
    pub(super) async fn begin(&mut self, deadline: Instant) -> Result<Subscription, Error> {
        self.subscribe(Some(deadline)).await
    }

    /// Reads until the consumer or the client is gone, or the partition
    /// cannot be read any more.
    pub(super) async fn run(mut self, first: Option<Subscription>) {
        let events = self.events.clone();
        let cluster = Arc::clone(&self.shared.cluster);
        tokio::select! {
            error = self.follow(first) => {
                // Nobody hears it if the consumer is gone.
                let _ = events.send(Event::Failed(error));
            }
            () = events.closed() => {}
            () = cluster.closed() => {}
        }
    }

    /// Reads until the partition cannot be read any more, and says why.
    pub(super) async fn follow(&mut self, mut subscription: Option<Subscription>) -> Error {
        loop {
            let mut open = match subscription.take() {
                Some(open) => open,
                None => match self.subscribe(None).await {
                    Ok(open) => open,
                    Err(error) => return error,
                },
            };
            let ended = self.read(&mut open).await;
            tracing::debug!(
                stream = %self.shared.stream,
                partition = self.track.index,
                address = open.address(),
                error = %ended.error,
                "a subscription ended"
            );
            if !ended.retry {
                return self.explain(ended.error).await;
            }
            self.shared
                .metrics
                .resubscribed
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Passes pushes on and grants credit until the subscription ends.
    async fn read(&mut self, open: &mut Subscription) -> Ended {
        loop {
            tokio::select! {
                event = open.events.recv() => match event {
                    Some(SubscriptionEvent::Frame(frame)) => {
                        if let Err(ended) = self.take(open, &frame) {
                            return ended;
                        }
                    }
                    Some(SubscriptionEvent::Lost(error)) => return error.into(),
                    // The answer that accepted it was its last frame.
                    None => return Error::ConnectionLost {
                        address: open.address().to_owned(),
                        reason: "the server ended the subscription as it began".into(),
                    }
                    .into(),
                },
                () = self.track.changed.notified() => {
                    if let Some(grant) = self.grant()
                        && let Err(error) = open.credit(credits(grant)).await
                    {
                        return error.into();
                    }
                }
            }
        }
    }

    /// Credit to give now that the application read something: what brings
    /// the window back to the partition's share, once that is worth a frame.
    fn grant(&mut self) -> Option<Amount> {
        self.count_returned();
        let share = self.part();
        let missing = share.less(self.window);
        if !missing.is_worth_a_frame(share) {
            return None;
        }
        // One of the two may still be over a share that shrank.
        let grant = Amount {
            records: missing.records.max(0),
            bytes: missing.bytes.max(0),
        };
        self.window.add(grant);
        self.credit.add(grant);
        Some(grant)
    }

    fn part(&self) -> Amount {
        let partitions = self.shared.partitions.load(Ordering::Relaxed);
        self.shared.share.of_partition(partitions)
    }

    fn count_returned(&mut self) {
        let returned = std::mem::take(&mut *lock(&self.track.returned));
        self.window = self.window.less(returned);
    }

    /// Opens a subscription where the last one stopped, for as long as that
    /// takes, or until `deadline`.
    async fn subscribe(&mut self, deadline: Option<Instant>) -> Result<Subscription, Error> {
        let mut backoff = Backoff::new(self.shared.cluster.settings.reconnect_backoff);
        loop {
            // What the old subscription could still push is void; what was
            // received still counts.
            self.count_returned();
            self.window = self.window.less(self.credit);
            self.credit = Amount::default();
            let credit = self.part().less(self.window);
            if !credit.allows_a_push() {
                self.track.changed.notified().await;
                continue;
            }
            let ended = match self.attempt(credit).await {
                Ok(open) => return Ok(open),
                Err(ended) => ended,
            };
            if !ended.retry {
                return Err(self.explain(ended.error).await);
            }
            let delay = backoff.next(ended.after);
            if deadline.is_some_and(|deadline| Instant::now() + delay >= deadline) {
                return Err(ended.error);
            }
            tracing::debug!(
                stream = %self.shared.stream,
                partition = self.track.index,
                error = %ended.error,
                "could not subscribe; trying again"
            );
            tokio::select! {
                () = sleep(delay) => {}
                () = self.shared.cluster.closed() => return Err(Error::Closed),
            }
        }
    }

    async fn attempt(&mut self, credit: Amount) -> Result<Subscription, Ended> {
        let Shared {
            cluster,
            stream,
            uid,
            filter,
            ..
        } = &*self.shared;
        let (conn, generation) = cluster
            .to_served(stream, (*uid, self.partition), self.stale, "Subscribe")
            .await?;
        let request = SubscribeRequest::new(
            self.partition,
            self.next.map_or(self.start, Position::Offset),
            filter.as_deref(),
            credits(credit),
            self.group,
        );
        let limit = cluster.settings.request_timeout;
        let mut open = conn.subscribe(&request).await?;
        let first = timeout(limit, open.events.recv())
            .await
            .map_err(|_| Error::Timeout {
                what: "Subscribe",
                after: limit,
            })?;
        let frame = match first {
            Some(SubscriptionEvent::Frame(frame)) => frame,
            Some(SubscriptionEvent::Lost(error)) => return Err(error.into()),
            None => return Err(Error::Closed.into()),
        };
        let broken = |message: String| Error::Protocol {
            address: open.address().to_owned(),
            message,
        };
        if frame.header.kind != Kind::Response {
            return Err(broken("it pushed before it accepted the subscription".into()).into());
        }
        let refusal = match wire::response::<SubscribeResponse<'_>>(&frame.meta).map_err(broken)? {
            Err(refusal) => refusal,
            Ok(response) => {
                if let Some(refusal) = Refusal::from_status(&response.status) {
                    refusal
                } else {
                    if self.next.is_none() {
                        self.next = Some(response.offset);
                        self.track
                            .position
                            .store(response.offset.get(), Ordering::Relaxed);
                    }
                    self.window.add(credit);
                    self.credit = credit;
                    return Ok(open);
                }
            }
        };
        let ended = Ended::from(refusal);
        if ended.stale {
            self.stale = self.stale.max(generation);
        }
        Err(ended)
    }

    /// Reads one frame of the subscription.
    fn take(&mut self, open: &mut Subscription, frame: &Incoming) -> Result<(), Ended> {
        let address = open.address().to_owned();
        let broken = |message: String| {
            Ended::from(Error::Protocol {
                address: address.clone(),
                message,
            })
        };
        if frame.header.kind == Kind::Response {
            let response = wire::response::<SubscribeResponse<'_>>(&frame.meta).map_err(broken)?;
            let refusal = match response {
                Err(refusal) => Some(refusal),
                Ok(response) => Refusal::from_status(&response.status),
            };
            let ended = match refusal {
                Some(refusal) => Ended::from(refusal),
                None => Ended::from(Error::ConnectionLost {
                    address: address.clone(),
                    reason: "the server ended the subscription".into(),
                }),
            };
            if ended.stale {
                let known = self.shared.cluster.known(&self.shared.stream);
                self.stale = known.map_or(self.stale, |route| route.generation);
            }
            return Err(ended);
        }
        if !self.credit.allows_a_push() {
            return Err(broken("it pushed more than the credit it was given".into()));
        }
        let (chunks, end) = self.unpack(frame).map_err(broken)?;
        self.track.end.store(end.get(), Ordering::Relaxed);
        let metrics = &self.shared.metrics;
        for chunk in chunks {
            self.credit = self.credit.less(chunk.amount);
            let bytes = unsigned(chunk.amount.bytes);
            self.track.held.fetch_add(bytes, Ordering::Relaxed);
            metrics.bytes.fetch_add(bytes, Ordering::Relaxed);
            metrics.batches.fetch_add(1, Ordering::Relaxed);
            // `run` stops this task when the consumer is gone.
            let _ = self.events.send(Event::Batch(chunk));
        }
        Ok(())
    }

    /// Splits a push into its batches and checks each.
    fn unpack(&mut self, frame: &Incoming) -> Result<(Vec<Chunk>, Offset), String> {
        let push = wire::push::<SubscribePush>(&frame.meta)?;
        let mut rest = frame.data.clone();
        let mut chunks = Vec::new();
        for _ in 0..push.batch_count {
            let decoded = batch::decode(&rest, self.partition, &Limits::DEFAULT)
                .map_err(|e| format!("it pushed a batch that is not valid: {e}"))?;
            let Decoded::Batch(view, len) = decoded else {
                return Err("it pushed part of a batch".into());
            };
            let base = view.base_offset();
            let records = view.record_count();
            let last = base
                .get()
                .checked_add(u64::from(view.last_offset_delta().unsigned_abs()))
                .and_then(|last| last.checked_add(1))
                .ok_or("it pushed a batch past the last offset there is")?;
            let from = self.next.unwrap_or(base);
            // With a filter, what does not match is left out as well.
            if self.shared.filter.is_none() {
                self.missing(base.get().saturating_sub(from.get()), from);
            }
            let attributes = view.attributes();
            let chunk = Chunk {
                track: Arc::clone(&self.track),
                raw: rest.slice(MIN_BATCH_LEN..len),
                packed: view.packed(),
                place: Place {
                    partition: self.track.index,
                    base_offset: base,
                    base_timestamp: view.base_timestamp(),
                    append_time: attributes
                        .is_log_append_time()
                        .then(|| view.max_timestamp()),
                    from,
                },
                end: Offset::new(last),
                amount: Amount {
                    records: i64::from(records),
                    bytes: i64::try_from(len).unwrap_or(i64::MAX),
                },
            };
            let control = attributes.is_control();
            let _ = rest.split_to(len);
            self.next = Some(from.max(Offset::new(last)));
            if control {
                // Nothing in it is for the application.
                self.track
                    .held
                    .fetch_add(unsigned(chunk.amount.bytes), Ordering::Relaxed);
                self.credit = self.credit.less(chunk.amount);
                self.track.give_back(chunk.amount);
            } else {
                chunks.push(chunk);
            }
        }
        if !rest.is_empty() {
            return Err("it pushed bytes that belong to no batch".into());
        }
        Ok((chunks, push.high_watermark))
    }

    /// The server left out `count` records it can no longer read. It logs
    /// what it found; here the application's operator can see that records
    /// are gone.
    fn missing(&self, count: u64, from: Offset) {
        if count == 0 {
            return;
        }
        self.shared
            .metrics
            .missing
            .fetch_add(count, Ordering::Relaxed);
        tracing::warn!(
            stream = %self.shared.stream,
            partition = self.track.index,
            from = from.get(),
            count,
            "the server skipped records it cannot read; its log says why"
        );
    }

    /// Says what the partition holds when the start is outside it.
    async fn explain(&self, error: Error) -> Error {
        if error.code() != Some(ErrorCode::OFFSET_OUT_OF_RANGE) {
            return error;
        }
        let start = match self.start {
            Position::Offset(offset) => Some(offset),
            _ => None,
        };
        let Some(requested) = self.next.or(start) else {
            return error;
        };
        let described = admin::describe(&self.shared.cluster, &self.shared.stream).await;
        let range = described.ok().and_then(|stream| {
            stream
                .partitions
                .into_iter()
                .find(|partition| partition.index == self.track.index)
        });
        match range {
            Some(partition) => Error::OffsetOutOfRange {
                stream: self.shared.stream.clone(),
                partition: self.track.index,
                requested,
                earliest: partition.start_offset,
                latest: partition.end_offset,
            },
            None => error,
        }
    }
}

fn credits(amount: Amount) -> Credits {
    Credits::new(
        u32::try_from(amount.records.max(0)).unwrap_or(u32::MAX),
        unsigned(amount.bytes),
    )
}

#[cfg(test)]
mod tests {
    use deras_proto::batch::{
        BatchBuilder, BatchEncoder, Compression, Link, NewRecord, Seal, set_position,
    };
    use deras_proto::frame::{self, Flags, RequestId};

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(5);

    /// A push with one batch of this many records from `base` on.
    fn pushed(base: u64, records: u32) -> Incoming {
        let mut builder = BatchBuilder::new();
        for _ in 0..records {
            let record = NewRecord {
                timestamp_ms: 1,
                key: None,
                value: Some(b"x"),
            };
            builder.push(&record, std::iter::empty()).unwrap();
        }
        let seal = Seal {
            partition_uid: PARTITION,
            compression: Compression::None,
            producer: None,
        };
        let mut batch = builder.finish(&seal, &mut BatchEncoder::new()).unwrap();
        let header = batch.first_chunk_mut().unwrap();
        set_position(
            header,
            Offset::new(base),
            deras_proto::Term::ZERO,
            Link::new(0),
        );
        let push = SubscribePush::new(PARTITION, 1, Offset::new(99));
        let mut wire = Vec::new();
        let id = RequestId::new(3);
        frame::encode(&mut wire, id, Flags::EMPTY, 0, &push, batch.len()).unwrap();
        wire.extend(batch);
        let frame::Decoded::Frame(frame, _) = frame::decode(&wire, u32::MAX).unwrap() else {
            panic!("the frame is whole");
        };
        Incoming {
            header: frame.header,
            meta: Bytes::copy_from_slice(frame.meta),
            data: Bytes::copy_from_slice(frame.data),
        }
    }

    /// Records the server could not read are counted, but not those before
    /// the first push, nor those a filter left out.
    #[tokio::test]
    async fn a_gap_between_batches_is_counted() {
        let broker = deras_embedded::Broker::start().await.unwrap();
        broker.stream("orders").await.unwrap();
        let client = crate::Client::connect(&broker.url()).await.unwrap();
        let missing = async |filter: Option<&str>| {
            let mut consumer = client.stream("orders").consumer();
            if let Some(filter) = filter {
                consumer = consumer.filter(filter);
            }
            let consumer = consumer.build().await.unwrap();
            let (events, _) = mpsc::unbounded_channel();
            let track = Arc::new(Track::new(0));
            let shared = Arc::clone(&consumer.shared);
            let mut follower = Follower::new(shared, track, PARTITION, Position::Earliest, events);
            let mut counts = Vec::new();
            for (base, records) in [(10, 2), (12, 3), (20, 1)] {
                let (chunks, end) = follower.unpack(&pushed(base, records)).unwrap();
                assert_eq!((chunks.len(), end), (1, Offset::new(99)));
                assert_eq!(chunks[0].amount.records, i64::from(records));
                counts.push(consumer.metrics().missing);
            }
            assert_eq!(follower.next, Some(Offset::new(21)));
            counts
        };
        assert_eq!(missing(None).await, [0, 0, 5]);
        assert_eq!(missing(Some("orders")).await, [0, 0, 0]);
    }

    #[test]
    fn a_partition_lags_by_what_the_application_has_not_read() {
        let track = Track::new(0);
        track.position.store(7, Ordering::Relaxed);
        assert_eq!(track.lag(), None, "no push told where it ends");
        track.end.store(10, Ordering::Relaxed);
        assert_eq!(track.lag(), Some(3));
        track.position.store(12, Ordering::Relaxed);
        assert_eq!(track.lag(), Some(0));
        assert_eq!((unsigned(5), unsigned(-5)), (5, 0));
    }

    #[test]
    fn a_subscription_that_ended_is_started_again_when_that_can_help() {
        let refused = |code, after| {
            let ended = Ended::from(Refusal::new(code, Some("why"), after));
            assert!(ended.error.to_string().contains("refused Subscribe: why"));
            (ended.retry, ended.stale, ended.after)
        };
        let after = Some(Duration::from_millis(9));
        assert_eq!(refused(ErrorCode::STORAGE_ERROR, None), (true, false, None));
        assert_eq!(
            refused(ErrorCode::SERVER_BUSY, Some(9)),
            (true, false, after)
        );
        assert_eq!(refused(ErrorCode::NOT_LEADER, None), (true, true, None));
        assert_eq!(
            refused(ErrorCode::UNKNOWN_STREAM, None),
            (false, false, None)
        );
        assert_eq!(refused(ErrorCode::new(999), None), (false, false, None));
        let failed = |error: Error| {
            let ended = Ended::from(error);
            (ended.retry, ended.stale, ended.after)
        };
        let lost = Error::ConnectionLost {
            address: "a:1".into(),
            reason: "reset".into(),
        };
        assert_eq!(failed(lost), (true, false, None));
        // `run` stops by itself when the client is closed.
        assert_eq!(failed(Error::Closed), (true, false, None));
        let wrong = Error::InvalidMessage("x".into());
        assert_eq!(failed(wrong), (false, false, None));
    }
}
