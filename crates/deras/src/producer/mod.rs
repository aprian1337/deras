// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Publishing to a stream.

mod delivery;
mod lane;
mod metrics;
mod window;

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use deras_proto::batch::{BatchBuilder, MIN_BATCH_LEN, NewRecord, reserved};
use deras_proto::frame::DEFAULT_MAX_FRAME_BYTES;
use deras_proto::subject::Subject;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

pub use delivery::{Delivery, LostRecords, Receipt};
pub use metrics::ProducerMetrics;

use crate::admin;
use crate::client::Client;
use crate::cluster::{Cluster, StreamRoute};
use crate::config::{
    Acks, ByteSize, Compression, EffectiveConfig, Layers, OnBufferFull, Partitioner, Preset,
    ProducerConfig, millis,
};
use crate::message::{IntoMessage, Message, Outbound, to_ms};
use crate::{Error, lock};
use delivery::Reports;
use lane::{BatchLimit, Lane, LaneContext};
use metrics::Metrics;

/// What a record may take in a batch past its length on its own: its place
/// and time relative to the batch's first record.
const RECORD_SLACK: usize = 16;
/// Room a frame keeps for the request around a batch.
const REQUEST_ROOM: usize = 1024;
/// How old the client's knowledge of a stream must be for a message that
/// does not fit it to have it asked again.
const DOUBT_AFTER: Duration = Duration::from_secs(1);

/// What a partition gets of the records without a key before it is the turn
/// of the next one. Records that come one at a time then share batches, once
/// as many are on their way as there may be, and commits: spread over all
/// partitions, each would take a request and a write of its own.
const KEYLESS_BYTES: u32 = 16 * 1024;

/// Publishes to one stream.
///
/// It gathers records into batches, sends them to the partitions their keys
/// belong to, and sends them again when that can help, without writing any
/// twice: see [`producer.idempotence`](crate::config::ProducerConfig).
/// Records of one partition are written in the order they were published.
///
/// Clones share the batches and the buffer. Dropping the last one sends what
/// is buffered in the background; [`close`](Self::close) waits for it.
///
/// ```
/// use deras::{Client, Message, Preset};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # broker.stream("orders").await?;
/// # let url = &broker.url();
/// let client = Client::connect(url).await?;
/// let orders = client.stream("orders").producer(Preset::HighThroughput).build().await?;
///
/// // One at a time: waits until the record is on disk.
/// let receipt = orders.publish(Message::new("first").key("customer-42")).await?;
/// println!("partition {}, offset {:?}", receipt.partition(), receipt.offset());
///
/// // Many at once: the records travel in batches.
/// for n in 0..100_000 {
///     orders.send(Message::new(format!("order {n}")))?;
/// }
/// // Fails if any of them could not be written.
/// orders.flush().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Producer {
    pub(crate) inner: Arc<Inner>,
}

impl fmt::Debug for Producer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("stream", &self.inner.stream)
            .finish_non_exhaustive()
    }
}

/// The stream as the producer sees it now.
#[derive(Debug)]
struct Target {
    route: Arc<StreamRoute>,
    /// The largest batch the stream takes.
    max_batch: usize,
    /// Whether the stream captures the producer's own subject.
    captured: bool,
}

struct Current {
    target: Arc<Target>,
    lanes: Vec<Option<Arc<Lane>>>,
    /// The newest generation of any stream when `target` was last compared
    /// with what the client knows.
    seen: u64,
    /// The partition that records without a key go to, and the bytes it got
    /// since it is its turn.
    keyless: (u32, u32),
    closed: bool,
}

pub(crate) struct Inner {
    context: Arc<LaneContext>,
    stream: String,
    subject: String,
    effective: EffectiveConfig,
    buffer: Arc<Semaphore>,
    current: Mutex<Current>,
    /// Held while asking about the stream.
    refreshing: tokio::sync::Mutex<()>,
    /// Whether a refresh runs in the background.
    background: AtomicBool,
}

/// What a message that fits the stream is sent with.
struct Checked {
    trace: Vec<(&'static str, String)>,
    timestamp_ms: i64,
    /// Bytes it takes of the buffer.
    room: u32,
}

impl Producer {
    /// Publishes a message and waits until it is written.
    ///
    /// Takes a [`Message`], or a reference to a value to send as JSON.
    /// Waiting for each message in turn sends each in a batch of its own; to
    /// publish many, use [`enqueue`](Self::enqueue) or [`send`](Self::send).
    ///
    /// # Errors
    ///
    /// As for [`enqueue`](Self::enqueue), and why the record was not
    /// confirmed.
    pub fn publish(
        &self,
        message: impl IntoMessage,
    ) -> impl Future<Output = Result<Receipt, Error>> {
        let message = message.into_message();
        async move { self.take(message?).await?.await }
    }

    /// Puts a message in the producer's buffer, waiting for room there, and
    /// returns its delivery, which can be awaited later. Messages are sent
    /// in the order these futures finish.
    ///
    /// # Errors
    ///
    /// [`Error::BufferFull`] if there is no room in time, and why the message
    /// can never be sent: it does not serialize, is too large, or names a
    /// subject or partition the stream does not have.
    pub fn enqueue(
        &self,
        message: impl IntoMessage,
    ) -> impl Future<Output = Result<Delivery, Error>> {
        let message = message.into_message();
        async move { self.take(message?).await }
    }

    async fn take(&self, message: Message) -> Result<Delivery, Error> {
        let inner = &self.inner;
        inner.catch_up().await;
        let mut checked = inner.check(&message);
        if let Err(Error::NotCaptured { .. } | Error::UnknownPartition { .. }) = checked
            && inner.doubt()
        {
            // The stream may have changed since.
            let generation = lock(&inner.current).target.route.generation;
            inner.refresh(generation).await?;
            checked = inner.check(&message);
        }
        let checked = checked?;
        let room = inner.wait_for_room(checked.room).await?;
        inner.append(&message, &checked, room)
    }

    /// Puts a message in the producer's buffer and returns at once.
    ///
    /// A record that is not confirmed later is reported to the
    /// [`on_error`](ProducerBuilder::on_error) callback, by the next
    /// [`flush`](Self::flush), and in [`metrics`](Self::metrics). It can be
    /// called from any thread.
    ///
    /// # Errors
    ///
    /// As for [`enqueue`](Self::enqueue), but [`Error::BufferFull`] as soon
    /// as there is no room, whatever `producer.on_buffer_full` says.
    pub fn send(&self, message: impl IntoMessage) -> Result<(), Error> {
        let inner = &self.inner;
        let message = message.into_message()?;
        if inner.is_behind() {
            inner.refresh_in_background();
        }
        let checked = inner.check(&message)?;
        let room = Arc::clone(&inner.buffer)
            .try_acquire_many_owned(checked.room)
            .map_err(|_| inner.buffer_full())?;
        // Nobody waits for it, so its failure goes to the callback.
        drop(inner.append(&message, &checked, room)?);
        Ok(())
    }

    /// Sends what is buffered without waiting for batches to fill, and waits
    /// until every record published before this has its outcome.
    ///
    /// # Errors
    ///
    /// The first failure since the last flush of a record nobody waited for,
    /// that is, one published with [`send`](Self::send).
    pub async fn flush(&self) -> Result<(), Error> {
        let lanes: Vec<_> = lock(&self.inner.current)
            .lanes
            .iter()
            .flatten()
            .cloned()
            .collect();
        let unsettled: Vec<_> = lanes.iter().map(|lane| lane.flush()).collect();
        for fate in unsettled.into_iter().flatten() {
            fate.settled().await;
        }
        match lock(&self.inner.context.reports.unseen).take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Stops taking messages, for every clone, and [`flush`](Self::flush)es.
    ///
    /// # Errors
    ///
    /// As for [`flush`](Self::flush).
    pub async fn close(&self) -> Result<(), Error> {
        lock(&self.inner.current).closed = true;
        let result = self.flush().await;
        self.inner.stop();
        result
    }

    /// The stream this publishes to.
    #[must_use]
    pub fn stream(&self) -> &str {
        &self.inner.stream
    }

    /// Every option in force and where it came from.
    #[must_use]
    pub fn effective_config(&self) -> &EffectiveConfig {
        &self.inner.effective
    }

    /// What it did so far.
    #[must_use]
    pub fn metrics(&self) -> ProducerMetrics {
        let max = self.inner.context.settings.buffer_max_bytes;
        let free = u64::try_from(self.inner.buffer.available_permits()).unwrap_or(max);
        self.inner
            .context
            .reports
            .metrics
            .snapshot(max.saturating_sub(free))
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Inner {
    fn cluster(&self) -> &Arc<Cluster> {
        &self.context.cluster
    }

    fn stop(&self) {
        let mut current = lock(&self.current);
        current.closed = true;
        for lane in current.lanes.drain(..).flatten() {
            lane.close();
        }
    }

    /// Whether the client learned something newer about its streams than the
    /// producer looked at, or what the producer knows is old.
    fn is_behind(&self) -> bool {
        let current = lock(&self.current);
        let route = &current.target.route;
        route.fetched.elapsed() >= self.cluster().settings.metadata_refresh
            || (self.cluster().newest() != current.seen && self.news(route.generation).is_some())
    }

    /// Newer knowledge of the stream than `generation`.
    fn news(&self, generation: u64) -> Option<Arc<StreamRoute>> {
        self.cluster()
            .known(&self.stream)
            .filter(|route| route.generation > generation)
    }

    /// Takes in what the client learned about the stream since. What it
    /// knows is still used if that fails: the server corrects a wrong route.
    async fn catch_up(self: &Arc<Self>) {
        let (seen, generation, fetched) = {
            let current = lock(&self.current);
            let route = &current.target.route;
            (current.seen, route.generation, route.fetched)
        };
        let newest = self.cluster().newest();
        if newest != seen {
            if self.news(generation).is_some() {
                let _ = self.refresh(generation).await;
            }
            lock(&self.current).seen = newest;
        } else if fetched.elapsed() >= self.cluster().settings.metadata_refresh {
            self.refresh_in_background();
        }
    }

    /// Whether what the producer knows of the stream may be wrong enough to
    /// ask again because of one message.
    fn doubt(&self) -> bool {
        lock(&self.current).target.route.fetched.elapsed() >= DOUBT_AFTER
    }

    fn refresh_in_background(self: &Arc<Self>) {
        if self.background.swap(true, Ordering::AcqRel) {
            return;
        }
        let inner = Arc::clone(self);
        self.context.runtime.spawn(async move {
            let generation = lock(&inner.current).target.route.generation;
            if let Err(error) = inner.refresh(generation).await {
                tracing::debug!(stream = %inner.stream, %error, "the stream could not be looked up");
            }
            inner.background.store(false, Ordering::Release);
        });
    }

    /// Learns about the stream again, unless that happened since
    /// `generation`.
    async fn refresh(&self, generation: u64) -> Result<(), Error> {
        let _turn = self.refreshing.lock().await;
        if lock(&self.current).target.route.generation > generation {
            return Ok(());
        }
        let target = target(self.cluster(), &self.stream, &self.subject, generation).await?;
        let mut current = lock(&self.current);
        if current.target.route.uid != target.route.uid {
            // Another stream has the name now. The batches for the old one
            // fail on their own.
            for lane in current.lanes.drain(..).flatten() {
                lane.close();
            }
        }
        if !current.closed {
            let count = target.route.partitions.len();
            current.lanes.resize_with(count, || None);
        }
        current.target = Arc::new(target);
        Ok(())
    }

    /// Checks a message against the stream.
    fn check(&self, message: &Message) -> Result<Checked, Error> {
        let target = {
            let current = lock(&self.current);
            if current.closed {
                return Err(Error::Closed);
            }
            Arc::clone(&current.target)
        };
        let route = &target.route;
        let captured = match &message.subject {
            Some(subject) => captures(route, subject)?,
            None => target.captured,
        };
        if !captured {
            return Err(Error::NotCaptured {
                stream: self.stream.clone(),
                subject: self.subject_of(message).to_owned(),
                patterns: route
                    .patterns
                    .iter()
                    .map(|p| p.as_str().to_owned())
                    .collect(),
            });
        }
        if let Some(partition) = message.partition {
            let count = u32::try_from(route.partitions.len()).unwrap_or(u32::MAX);
            if partition >= count {
                return Err(Error::UnknownPartition {
                    stream: self.stream.clone(),
                    partition,
                    count,
                });
            }
        }
        self.check_expect(message, route)?;
        if let Some((name, _)) = message
            .headers
            .iter()
            .find(|(name, _)| name.as_bytes().starts_with(reserved::PREFIX))
        {
            return Err(Error::InvalidMessage(format!(
                "header `{name}` starts with `__deras.`, which Deras keeps for itself; rename it"
            )));
        }
        let trace = if self.cluster().settings.tracing {
            crate::trace::headers()
        } else {
            Vec::new()
        };
        let timestamp_ms = message
            .timestamp_ms
            .unwrap_or_else(|| to_ms(SystemTime::now()));
        let record = NewRecord {
            timestamp_ms,
            key: message.key.as_deref(),
            value: message.value.as_deref(),
        };
        let headers = Outbound::new(self.subject_of(message), &trace, message);
        let len = BatchBuilder::new()
            .len_of(&record, headers)
            .map_err(|e| Error::InvalidMessage(e.to_string()))?
            + RECORD_SLACK;
        let buffer = usize::try_from(self.context.settings.buffer_max_bytes).unwrap_or(usize::MAX);
        let max = target.max_batch.min(buffer);
        let alone = MIN_BATCH_LEN + len;
        match u32::try_from(alone) {
            Ok(room) if alone <= max => Ok(Checked {
                trace,
                timestamp_ms,
                room,
            }),
            _ => Err(Error::MessageTooLarge { len: alone, max }),
        }
    }

    /// A message that expects another before it has to say in which partition,
    /// and somebody has to wait for the answer.
    fn check_expect(&self, message: &Message, route: &StreamRoute) -> Result<(), Error> {
        if message.expect.is_none() {
            return Ok(());
        }
        let settings = &self.context.settings;
        if settings.acks == Acks::None {
            return Err(Error::InvalidMessage(
                "it expects an offset, and with `producer.acks = none` nobody would learn whether \
                 that was right; use `leader` or `quorum`"
                    .into(),
            ));
        }
        let is_placed = message.partition.is_some()
            || message.key.is_some() && settings.partitioner == Partitioner::KeyHash
            || route.partitions.len() == 1;
        if is_placed {
            return Ok(());
        }
        Err(Error::InvalidMessage(
            "it expects an offset, and each partition has its own; set its key or its partition"
                .into(),
        ))
    }

    fn subject_of<'a>(&'a self, message: &'a Message) -> &'a str {
        message.subject.as_deref().unwrap_or(&self.subject)
    }

    fn buffer_full(&self) -> Error {
        Error::BufferFull {
            max_bytes: self.context.settings.buffer_max_bytes,
        }
    }

    async fn wait_for_room(&self, bytes: u32) -> Result<OwnedSemaphorePermit, Error> {
        let settings = &self.context.settings;
        if let Ok(room) = Arc::clone(&self.buffer).try_acquire_many_owned(bytes) {
            return Ok(room);
        }
        if settings.on_buffer_full == OnBufferFull::Error {
            return Err(self.buffer_full());
        }
        let started = Instant::now();
        let room = tokio::select! {
            room = Arc::clone(&self.buffer).acquire_many_owned(bytes) => {
                room.map_err(|_| Error::Closed)
            }
            () = tokio::time::sleep(settings.max_block) => Err(self.buffer_full()),
            () = self.cluster().closed() => Err(Error::Closed),
        };
        let waited = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        Metrics::add(&self.context.reports.metrics.blocked_us, waited);
        room
    }

    /// Puts a message in the batch of its partition.
    fn append(
        &self,
        message: &Message,
        checked: &Checked,
        room: OwnedSemaphorePermit,
    ) -> Result<Delivery, Error> {
        let (lane, max_batch) = {
            let mut current = lock(&self.current);
            if current.closed {
                return Err(Error::Closed);
            }
            let index = self.partition_of(message, checked.room, &mut current);
            (self.lane(index, &mut current)?, current.target.max_batch)
        };
        let settings = &self.context.settings;
        lane.append(
            message,
            Outbound::new(self.subject_of(message), &checked.trace, message),
            checked.timestamp_ms,
            room,
            BatchLimit {
                bytes: settings.batch_max_bytes.min(max_batch),
                records: settings.batch_max_records,
            },
            &self.context.reports,
        )
    }

    fn partition_of(&self, message: &Message, room: u32, current: &mut Current) -> u32 {
        if let Some(partition) = message.partition {
            return partition;
        }
        let router = &current.target.route.router;
        let count = router.partitions().get();
        let next = |at: u32| at.wrapping_add(1) % count;
        match (self.context.settings.partitioner, &message.key) {
            (Partitioner::KeyHash, Some(key)) => router.partition_of_key(key),
            (Partitioner::KeyHash, None) => {
                // The next partition once the last one got enough and its batch
                // is on its way.
                let (at, sent) = current.keyless;
                let filling = usize::try_from(at)
                    .ok()
                    .and_then(|at| current.lanes.get(at)?.as_ref())
                    .is_some_and(|lane| lane.is_filling());
                let (at, sent) = if sent >= KEYLESS_BYTES && !filling {
                    (next(at), 0)
                } else {
                    (at % count, sent)
                };
                current.keyless = (at, sent.saturating_add(room));
                at
            }
            (Partitioner::RoundRobin, _) => {
                let at = next(current.keyless.0);
                current.keyless = (at, 0);
                at
            }
        }
    }

    fn lane(&self, index: u32, current: &mut Current) -> Result<Arc<Lane>, Error> {
        let Current { target, lanes, .. } = current;
        let at = usize::try_from(index).unwrap_or(usize::MAX);
        let (Some(slot), Some(partition)) = (lanes.get_mut(at), target.route.partitions.get(at))
        else {
            return Err(Error::UnknownPartition {
                stream: self.stream.clone(),
                partition: index,
                count: u32::try_from(lanes.len()).unwrap_or(u32::MAX),
            });
        };
        let lane = slot.get_or_insert_with(|| {
            Lane::start(
                index,
                partition.uid,
                (target.route.uid, self.stream.clone()),
                Arc::clone(&self.context),
            )
        });
        Ok(Arc::clone(lane))
    }
}

/// Whether the stream captures `subject`.
fn captures(route: &StreamRoute, subject: &str) -> Result<bool, Error> {
    let subject = Subject::new(subject).map_err(|source| Error::InvalidSubject {
        subject: subject.to_owned(),
        source,
    })?;
    Ok(route
        .patterns
        .iter()
        .any(|pattern| pattern.matches(subject)))
}

/// Learns what a producer needs to know of a stream.
async fn target(
    cluster: &Cluster,
    stream: &str,
    subject: &str,
    generation: u64,
) -> Result<Target, Error> {
    let route = cluster.refresh(stream, generation).await?;
    let described = admin::describe(cluster, stream).await?;
    let frame = usize::try_from(DEFAULT_MAX_FRAME_BYTES).unwrap_or(usize::MAX) - REQUEST_ROOM;
    let max_batch = described
        .setting("max_message_bytes")
        .and_then(|value| value.parse().ok())
        .map_or(frame, |max: usize| max.min(frame));
    Ok(Target {
        captured: captures(&route, subject)?,
        route,
        max_batch,
    })
}

type OnError = Box<dyn Fn(&LostRecords) + Send + Sync>;

/// Sets a producer's options, over the client's.
///
/// ```
/// use std::time::Duration;
///
/// use deras::{Acks, Client, Compression, Preset};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # broker.stream("orders").await?;
/// # let url = &broker.url();
/// let client = Client::connect(url).await?;
/// let orders = client
///     .stream("orders")
///     .producer(Preset::HighThroughput)
///     .linger(Duration::from_millis(20))
///     .compression(Compression::Zstd)
///     .on_error(|lost| eprintln!("{} records were lost: {}", lost.count, lost.error))
///     .build()
///     .await?;
/// println!("{}", orders.effective_config());
/// # Ok(())
/// # }
/// ```
#[must_use = "a builder does nothing until `build`"]
pub struct ProducerBuilder {
    client: Client,
    stream: String,
    subject: Option<String>,
    layers: Layers,
    on_error: Option<OnError>,
}

impl fmt::Debug for ProducerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProducerBuilder")
            .field("stream", &self.stream)
            .field("subject", &self.subject)
            .finish_non_exhaustive()
    }
}

impl ProducerBuilder {
    pub(crate) fn new(client: Client, stream: String, preset: Option<Preset>) -> Self {
        let mut layers = client.layers().clone();
        if preset.is_some() {
            layers.code().producer.preset = preset;
        }
        Self {
            client,
            stream,
            subject: None,
            layers,
            on_error: None,
        }
    }

    fn set(mut self, set: impl FnOnce(&mut ProducerConfig)) -> Self {
        set(&mut self.layers.code().producer);
        self
    }

    /// The subject of messages that name none. The stream's name if not set.
    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    /// Called for records that could not be delivered and that nobody waits
    /// for, as with [`Producer::send`]. It runs on the runtime, so it should
    /// not block.
    pub fn on_error(mut self, f: impl Fn(&LostRecords) + Send + Sync + 'static) -> Self {
        self.on_error = Some(Box::new(f));
        self
    }

    /// Sets options by their fields, such as those an application read from
    /// its own configuration.
    pub fn configure(self, set: impl FnOnce(&mut ProducerConfig)) -> Self {
        self.set(set)
    }

    /// Sets `producer.acks`.
    pub fn acks(self, acks: Acks) -> Self {
        self.set(|c| c.acks = Some(acks))
    }

    /// Sets `producer.idempotence`.
    pub fn idempotence(self, on: bool) -> Self {
        self.set(|c| c.idempotence = Some(on))
    }

    /// Sets `producer.linger_ms`.
    pub fn linger(self, linger: Duration) -> Self {
        self.set(|c| c.linger_ms = Some(millis(linger)))
    }

    /// Sets `producer.batch_max_bytes`.
    pub fn batch_max_bytes(self, size: ByteSize) -> Self {
        self.set(|c| c.batch_max_bytes = Some(size.as_u64()))
    }

    /// Sets `producer.batch_max_records`.
    pub fn batch_max_records(self, records: u32) -> Self {
        self.set(|c| c.batch_max_records = Some(records))
    }

    /// Sets `producer.compression`.
    pub fn compression(self, compression: Compression) -> Self {
        self.set(|c| c.compression = Some(compression))
    }

    /// Sets `producer.buffer_max_bytes`.
    pub fn buffer_max_bytes(self, size: ByteSize) -> Self {
        self.set(|c| c.buffer_max_bytes = Some(size.as_u64()))
    }

    /// Sets `producer.on_buffer_full`.
    pub fn on_buffer_full(self, action: OnBufferFull) -> Self {
        self.set(|c| c.on_buffer_full = Some(action))
    }

    /// Sets `producer.max_block_ms`.
    pub fn max_block(self, max: Duration) -> Self {
        self.set(|c| c.max_block_ms = Some(millis(max)))
    }

    /// Sets `producer.max_in_flight_batches`.
    pub fn max_in_flight_batches(self, batches: u32) -> Self {
        self.set(|c| c.max_in_flight_batches = Some(batches))
    }

    /// Sets `producer.delivery_timeout_ms`.
    pub fn delivery_timeout(self, timeout: Duration) -> Self {
        self.set(|c| c.delivery_timeout_ms = Some(millis(timeout)))
    }

    /// Sets `producer.retry_backoff_min_ms` and `producer.retry_backoff_max_ms`.
    pub fn retry_backoff(self, min: Duration, max: Duration) -> Self {
        self.set(|c| {
            c.retry_backoff_min_ms = Some(millis(min));
            c.retry_backoff_max_ms = Some(millis(max));
        })
    }

    /// Sets `producer.partitioner`.
    pub fn partitioner(self, partitioner: Partitioner) -> Self {
        self.set(|c| c.partitioner = Some(partitioner))
    }

    /// Checks the options, looks up the stream, and returns the producer.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the options do not go together, naming each
    /// problem and its fix; and why the stream cannot be published to: there
    /// is none, or it does not capture the [`subject`](Self::subject) set.
    pub async fn build(self) -> Result<Producer, Error> {
        let settings = self.layers.producer()?;
        let explicit = self.subject.is_some();
        let subject = self.subject.unwrap_or_else(|| self.stream.clone());
        let cluster = Arc::clone(self.client.cluster());
        if cluster.is_closed() {
            return Err(Error::Closed);
        }
        let known = cluster
            .known(&self.stream)
            .map_or(0, |route| route.generation);
        // Not older than another producer's or consumer's last look.
        let target = target(&cluster, &self.stream, &subject, known.saturating_sub(1)).await?;
        if explicit && !target.captured {
            return Err(Error::NotCaptured {
                stream: self.stream,
                subject,
                patterns: target
                    .route
                    .patterns
                    .iter()
                    .map(|p| p.as_str().to_owned())
                    .collect(),
            });
        }
        let partitions = target.route.partitions.len();
        let buffer = usize::try_from(settings.buffer_max_bytes).unwrap_or(Semaphore::MAX_PERMITS);
        let count = u32::try_from(partitions).unwrap_or(u32::MAX).max(1);
        let producer = Producer {
            inner: Arc::new(Inner {
                context: Arc::new(LaneContext {
                    cluster,
                    settings,
                    reports: Arc::new(Reports {
                        on_error: self.on_error,
                        unseen: Mutex::default(),
                        metrics: Metrics::default(),
                    }),
                    runtime: tokio::runtime::Handle::current(),
                    identity: OnceCell::new(),
                }),
                stream: self.stream,
                subject,
                effective: self.layers.effective(),
                buffer: Arc::new(Semaphore::new(buffer)),
                current: Mutex::new(Current {
                    target: Arc::new(target),
                    lanes: (0..partitions).map(|_| None).collect(),
                    seen: 0,
                    keyless: (fastrand::u32(..count), 0),
                    closed: false,
                }),
                refreshing: tokio::sync::Mutex::default(),
                background: AtomicBool::new(false),
            }),
        };
        self.client.keep(&producer);
        Ok(producer)
    }
}

#[cfg(test)]
mod tests {
    use deras_embedded::Broker;

    use super::*;

    /// A producer looks its stream up again when the client learned
    /// something newer about it, or when what it knows is old, and not for
    /// news about another stream.
    #[tokio::test]
    async fn a_producer_is_behind_when_there_is_news_of_its_stream() {
        let broker = Broker::start().await.unwrap();
        for stream in ["orders", "payments"] {
            broker.stream(stream).await.unwrap();
        }
        let connect = async |refresh| {
            Client::builder(&broker.url())
                .environment(false)
                .metadata_refresh(refresh)
                .connect()
                .await
                .unwrap()
        };
        let client = connect(Duration::from_mins(10)).await;
        let orders = client.stream("orders").producer(Preset::LowLatency);
        let orders = orders.build().await.unwrap();
        orders.publish(Message::new("x")).await.unwrap();
        assert!(!orders.inner.is_behind());

        let cluster = client.cluster();
        cluster.refresh("payments", 0).await.unwrap();
        assert!(!orders.inner.is_behind(), "that is another stream");

        let known = cluster.known("orders").unwrap().generation;
        cluster.refresh("orders", known).await.unwrap();
        assert!(orders.inner.is_behind());
        orders.publish(Message::new("x")).await.unwrap();
        assert!(!orders.inner.is_behind(), "it caught up");
        let target = || Arc::clone(&lock(&orders.inner.current).target);
        let before = target();
        orders.inner.refresh(known).await.unwrap();
        assert!(Arc::ptr_eq(&before, &target()), "it knew that already");

        // What it just looked up is not doubted, nor looked up again.
        let generation = cluster.newest();
        let wrong = Message::new("x").subject("payments");
        let error = orders.publish(wrong).await.unwrap_err();
        assert!(matches!(error, Error::NotCaptured { .. }), "{error}");
        orders.publish(Message::new("x")).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(cluster.newest(), generation);

        let client = connect(Duration::from_millis(100)).await;
        let orders = client.stream("orders").producer(Preset::LowLatency);
        let orders = orders.build().await.unwrap();
        tokio::time::sleep(Duration::from_millis(110)).await;
        assert!(orders.inner.is_behind(), "what it knows is old");
        let looked_up = || lock(&orders.inner.current).target.route.fetched;
        let before = looked_up();
        // The first only notes that the client knows no more than it does.
        for _ in 0..2 {
            orders.publish(Message::new("x")).await.unwrap();
        }
        let looked_up_since = async |before| {
            let lookup = async {
                while looked_up() == before {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(20), lookup)
                .await
                .unwrap();
        };
        looked_up_since(before).await;
        // Without a word from anyone else, and again after it is done.
        for _ in 0..2 {
            let before = looked_up();
            while orders.inner.background.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            orders.inner.refresh_in_background();
            looked_up_since(before).await;
        }
    }

    /// Records without a key fill one partition's batch and then the next.
    #[tokio::test]
    async fn records_without_a_key_stay_in_the_batch_they_fill() {
        let broker = Broker::start().await.unwrap();
        let client = Client::builder(&broker.url());
        let client = client.environment(false).connect().await.unwrap();
        let create = client.admin().create_stream("orders").partitions(3);
        create.create().await.unwrap();
        let orders = client.stream("orders").producer(Preset::HighThroughput);
        let orders = orders.linger(Duration::from_mins(1)).build().await.unwrap();
        let at = |keyless| {
            let mut current = lock(&orders.inner.current);
            current.keyless = keyless;
            orders
                .inner
                .partition_of(&Message::new("x"), 100, &mut current)
        };
        assert_eq!(at((2, 0)), 2, "the first record starts there");
        assert_eq!(at((2, KEYLESS_BYTES - 1)), 2, "it has not got enough");
        assert_eq!(lock(&orders.inner.current).keyless.1, KEYLESS_BYTES + 99);
        assert_eq!(at((2, KEYLESS_BYTES)), 0, "nothing is being filled there");
        assert_eq!(lock(&orders.inner.current).keyless.1, 100);
        for sent in [0, KEYLESS_BYTES, KEYLESS_BYTES] {
            // The batch there is being filled, whatever it got.
            lock(&orders.inner.current).keyless = (2, sent);
            let delivery = orders.enqueue(Message::new("x")).await.unwrap();
            assert_eq!(delivery.partition(), 2);
        }
        client.close().await.unwrap();
    }

    /// The room a message takes in the buffer is never less than what it
    /// takes in a batch, or the buffer would hold more than its limit.
    #[tokio::test]
    async fn a_message_takes_as_much_room_as_its_batch() {
        let broker = Broker::start().await.unwrap();
        broker.stream("orders").await.unwrap();
        let client = Client::builder(&broker.url());
        let client = client.environment(false).connect().await.unwrap();
        let orders = client.stream("orders").producer(Preset::LowLatency);
        let orders = orders.build().await.unwrap();
        for size in [0, 63, 64, 1000, 70_000] {
            let message = Message::new(vec![b'x'; size]).key("k").header("h", "v");
            let checked = orders.inner.check(&message).unwrap();
            let mut builder = BatchBuilder::new();
            let record = NewRecord {
                timestamp_ms: checked.timestamp_ms,
                key: message.key.as_deref(),
                value: message.value.as_deref(),
            };
            let headers = Outbound::new("orders", &checked.trace, &message);
            builder.push(&record, headers).unwrap();
            let seal = deras_proto::batch::Seal {
                partition_uid: deras_proto::PartitionUid::new(1),
                compression: deras_proto::batch::Compression::None,
                producer: None,
            };
            let mut encoder = deras_proto::batch::BatchEncoder::new();
            let batch = builder.finish(&seal, &mut encoder).unwrap();
            assert!(checked.room as usize >= batch.len(), "{size}");
        }
    }
}
