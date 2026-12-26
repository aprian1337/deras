// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reading a stream.

mod budget;
mod follow;
mod group;
mod positions;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};
use std::time::SystemTime;

use bytes::Bytes;
use deras_proto::Offset;
use deras_proto::api::Position;
use deras_proto::batch::{Limits, PackedRecords};
use deras_proto::subject::Pattern;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

pub(crate) use budget::ClientBudget;
pub(crate) use group::Group;
pub use group::{
    FromRecord, GroupConsumer, GroupConsumerBuilder, GroupStopHandle, IntoHandled, Revoked,
};
pub use positions::Positions;

use crate::Error;
use crate::client::Client;
use crate::cluster::StreamRoute;
use crate::config::{ByteSize, ConfigError, ConsumerConfig, EffectiveConfig, Layers};
use crate::message::{Record, to_ms};
use budget::Amount;
pub(crate) use budget::Share;
use follow::{Chunk, Event, Follower, Metrics, Shared, Track};

/// Where a consumer starts reading a partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Start {
    /// At the first record the stream still keeps.
    Earliest,
    /// After the last record there is when the consumer is built: only new
    /// ones.
    #[default]
    Latest,
    /// At this offset of every partition. Offsets count per partition, so
    /// this mostly fits streams with one; for others, see
    /// [`ConsumerBuilder::positions`].
    Offset(Offset),
    /// At the first record from this time on.
    Timestamp(SystemTime),
}

impl Start {
    pub(crate) fn position(self) -> Position {
        match self {
            Self::Earliest => Position::Earliest,
            Self::Latest => Position::Latest,
            Self::Offset(offset) => Position::Offset(offset),
            Self::Timestamp(at) => Position::Timestamp(to_ms(at)),
        }
    }
}

/// Reads a stream: every record of every partition, each partition in order.
///
/// The server sends records ahead of the application, up to a budget of
/// messages and bytes, so a consumer that falls behind holds a bounded
/// amount of memory and slows nobody else down. After a lost connection it
/// goes on at the record it would have read next.
///
/// A consumer does not store its position on the server: the application
/// keeps [`positions`](Self::positions) wherever it keeps its results, and
/// gives them back with [`ConsumerBuilder::positions`] when it starts again.
/// Several consumers of one stream each read all of it. For consumers that
/// share the partitions and whose positions the server keeps, see
/// [`ConsumerBuilder::group`].
///
/// ```
/// use deras::{Client, Start};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// struct Order { id: u64, total_cents: u64 }
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # broker.stream("orders").await?;
/// # let url = &broker.url();
/// let client = Client::connect(url).await?;
/// # client.stream("orders").publish(&Order { id: 7, total_cents: 1250 }).await?;
/// let mut orders = client.stream("orders").consumer().start(Start::Earliest).build().await?;
/// loop {
///     let record = orders.recv().await?;
///     let order: Order = record.json()?;
///     println!("order {} at offset {}: {}", order.id, record.offset(), order.total_cents);
///     # break;
/// }
/// # Ok(())
/// # }
/// ```
///
/// It is also a [`Stream`](futures_core::Stream) of records, for code built
/// on those.
pub struct Consumer {
    shared: Arc<Shared>,
    tracks: BTreeMap<u32, Arc<Track>>,
    events: mpsc::UnboundedReceiver<Event>,
    /// The records of the batch being read, and what is given back once
    /// they are.
    records: VecDeque<Record>,
    reading: Option<Reading>,
    /// Partitions still being read.
    live: usize,
    /// Why the last one stopped, once none is.
    failed: Option<Error>,
    effective: EffectiveConfig,
}

/// The batch being read.
struct Reading {
    track: Arc<Track>,
    /// The offset after it.
    end: Offset,
    amount: Amount,
}

impl fmt::Debug for Consumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("stream", &self.shared.stream)
            .field("positions", &self.positions())
            .finish_non_exhaustive()
    }
}

/// What a consumer did since it was built, to tune its options by.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConsumerMetrics {
    /// Records handed to the application.
    pub records: u64,
    /// Batches received.
    pub batches: u64,
    /// Bytes of those batches as they traveled, compressed.
    pub bytes: u64,
    /// Times a partition was subscribed to again after it was interrupted.
    pub resubscribed: u64,
    /// Records the server left out because it can no longer read them. Not
    /// counted with a subject filter, which leaves records out as well.
    pub missing: u64,
    /// Bytes received that the application has not read yet.
    pub buffered_bytes: u64,
    /// Bytes the consumer may hold now: `consumer.max_in_flight_bytes`, or
    /// less if the client's consumers together want more than
    /// `max_in_flight_total_bytes`.
    pub max_in_flight_bytes: u64,
    /// Records between what the application read and the ends of the
    /// partitions, as far as the server told; it tells with each push.
    pub lag: u64,
}

impl Consumer {
    /// The next record, waiting until there is one.
    ///
    /// Cancelling this loses nothing: the next call returns the record.
    ///
    /// # Errors
    ///
    /// Why a partition cannot be read any further, such as
    /// [`Error::OffsetOutOfRange`] when retention removed records before
    /// they were read. Each partition reports that once and the others go
    /// on; with none left, every call returns the last error.
    /// [`Error::Closed`] once the client is closed.
    pub async fn recv(&mut self) -> Result<Record, Error> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<Record, Error>> {
        loop {
            if let Some(record) = self.next_read() {
                return Poll::Ready(Ok(record));
            }
            if self.live == 0 {
                return Poll::Ready(Err(self.failed.clone().unwrap_or(Error::Closed)));
            }
            match ready!(self.events.poll_recv(cx)) {
                Some(Event::Batch(chunk)) => {
                    if let Err(error) = self.open(&chunk) {
                        return Poll::Ready(Err(error));
                    }
                }
                Some(Event::Added(track)) => {
                    self.live += 1;
                    self.tracks.insert(track.index, track);
                }
                Some(Event::Failed(error)) => {
                    self.live -= 1;
                    self.failed = Some(error.clone());
                    return Poll::Ready(Err(error));
                }
                // The tasks end without a word only when the client does.
                None => {
                    self.live = 0;
                    self.failed = Some(Error::Closed);
                }
            }
        }
    }

    /// The next record of the batch being read. After the last one the
    /// server may send as much again as the batch took.
    fn next_read(&mut self) -> Option<Record> {
        if let Some(record) = self.records.pop_front() {
            if let Some(reading) = &self.reading {
                let next = record.offset().get().saturating_add(1);
                reading.track.done_until(next);
            }
            self.shared.metrics.records.fetch_add(1, Ordering::Relaxed);
            return Some(record);
        }
        if let Some(reading) = self.reading.take() {
            reading.track.done_until(reading.end.get());
            reading.track.give_back(reading.amount);
        }
        None
    }

    /// Forgets a partition that is somebody else's, and its records that the
    /// application did not get.
    fn give_up(&mut self, track: &Arc<Track>) {
        if let Some(reading) = &self.reading
            && Arc::ptr_eq(&reading.track, track)
        {
            self.records.clear();
            self.reading = None;
        }
        self.tracks.retain(|_, other| !Arc::ptr_eq(other, track));
    }

    /// Unpacks a batch into its records.
    fn open(&mut self, chunk: &Chunk) -> Result<(), Error> {
        self.reading = Some(Reading {
            track: Arc::clone(&chunk.track),
            end: chunk.end,
            amount: chunk.amount,
        });
        unpack(&self.shared.stream, chunk, &mut self.records).inspect_err(|_| self.records.clear())
    }

    /// The offset of the next record to read of every partition, up to the
    /// last record [`recv`](Self::recv) returned.
    ///
    /// Store it together with the results of the records read so far, and
    /// the application neither misses nor repeats one after a restart.
    #[must_use]
    pub fn positions(&self) -> Positions {
        self.tracks
            .iter()
            .map(|(&index, track)| (index, Offset::new(track.position.load(Ordering::Relaxed))))
            .collect()
    }

    /// The stream this reads.
    #[must_use]
    pub fn stream(&self) -> &str {
        &self.shared.stream
    }

    /// Every option in force and where it came from.
    #[must_use]
    pub const fn effective_config(&self) -> &EffectiveConfig {
        &self.effective
    }

    /// What it did so far.
    #[must_use]
    pub fn metrics(&self) -> ConsumerMetrics {
        let Metrics {
            records,
            batches,
            bytes,
            resubscribed,
            missing,
        } = &self.shared.metrics;
        ConsumerMetrics {
            records: records.load(Ordering::Relaxed),
            batches: batches.load(Ordering::Relaxed),
            bytes: bytes.load(Ordering::Relaxed),
            resubscribed: resubscribed.load(Ordering::Relaxed),
            missing: missing.load(Ordering::Relaxed),
            buffered_bytes: self.tracks.values().map(|track| track.held_bytes()).sum(),
            max_in_flight_bytes: self.shared.share.bytes(),
            lag: self.tracks.values().filter_map(|track| track.lag()).sum(),
        }
    }
}

impl futures_core::Stream for Consumer {
    type Item = Result<Record, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Once no partition is left, the last error was already an item.
        if self.live == 0 && self.records.is_empty() {
            return Poll::Ready(None);
        }
        match ready!(self.poll_recv(cx)) {
            Err(Error::Closed) => Poll::Ready(None),
            item => Poll::Ready(Some(item)),
        }
    }
}

/// Reads the records of a chunk that the application has not had.
fn unpack(stream: &str, chunk: &Chunk, records: &mut VecDeque<Record>) -> Result<(), Error> {
    records_in(chunk.packed, &chunk.raw, &chunk.place, &mut |record| {
        records.push_back(record);
    })
    .map_err(|message| Error::Protocol {
        address: format!("partition {} of {stream}", chunk.track.index),
        message: format!(
            "the batch at offset {} is damaged: {message}",
            chunk.place.base_offset
        ),
    })
}

/// Where a batch belongs, for the records in it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Place {
    pub(crate) partition: u32,
    pub(crate) base_offset: Offset,
    pub(crate) base_timestamp: i64,
    /// The time every record has, if the server set it.
    pub(crate) append_time: Option<i64>,
    /// Records before this are not wanted: a batch is sent whole.
    pub(crate) from: Offset,
}

/// Gives `take` every wanted record of a batch in order, from `raw`, its
/// bytes after the header. The records share those, or the bytes they are
/// decompressed into.
pub(crate) fn records_in(
    packed: PackedRecords,
    raw: &Bytes,
    place: &Place,
    take: &mut impl FnMut(Record),
) -> Result<(), String> {
    let data = if packed.is_compressed() {
        let mut plain = Vec::new();
        packed
            .decompress(raw, &mut plain, &Limits::DEFAULT)
            .map_err(|e| e.to_string())?;
        Bytes::from(plain)
    } else {
        raw.clone()
    };
    for view in packed.records(&data).map_err(|e| e.to_string())? {
        let view = view.map_err(|e| e.to_string())?;
        let delta = u64::from(view.offset_delta.unsigned_abs());
        let offset = Offset::new(place.base_offset.get().saturating_add(delta));
        if offset < place.from {
            continue;
        }
        let timestamp = place
            .append_time
            .unwrap_or_else(|| place.base_timestamp.saturating_add(view.timestamp_delta));
        let record = Record::new(place.partition, offset, timestamp, &data, &view)
            .ok_or_else(|| format!("the record at offset {offset} has no subject"))?;
        take(record);
    }
    Ok(())
}

/// Sets what a consumer reads and how much it holds.
#[derive(Debug)]
#[must_use = "a builder does nothing until `build`"]
pub struct ConsumerBuilder {
    client: Client,
    stream: String,
    layers: Layers,
    start: Start,
    positions: Positions,
    partitions: Option<Vec<u32>>,
    filter: Option<String>,
}

impl ConsumerBuilder {
    pub(crate) fn new(client: Client, stream: String) -> Self {
        let layers = client.layers().clone();
        Self {
            client,
            stream,
            layers,
            start: Start::default(),
            positions: Positions::default(),
            partitions: None,
            filter: None,
        }
    }

    /// Where to start; [`Start::Latest`] if not set.
    pub const fn start(mut self, start: Start) -> Self {
        self.start = start;
        self
    }

    /// Goes on from positions the application saved. A partition that is
    /// not among them starts where [`start`](Self::start) says.
    pub fn positions(mut self, positions: Positions) -> Self {
        self.positions = positions;
        self
    }

    /// Reads only these partitions. All of them if not set, with those added
    /// to the stream later.
    pub fn partitions(mut self, partitions: impl IntoIterator<Item = u32>) -> Self {
        self.partitions = Some(partitions.into_iter().collect());
        self
    }

    /// Reads as a member of the consumer group `name`, which shares the
    /// stream's partitions among its members and goes on where it stopped.
    /// The server creates it when its first member comes. See
    /// [`GroupConsumer`].
    pub fn group(self, name: impl Into<String>) -> GroupConsumerBuilder {
        GroupConsumerBuilder::new(self, name.into())
    }

    /// Reads only records whose subject matches one of these patterns,
    /// separated by commas, such as `orders.eu.*,orders.us.>`. The server
    /// filters, so other records are not sent.
    pub fn filter(mut self, patterns: impl Into<String>) -> Self {
        self.filter = Some(patterns.into());
        self
    }

    fn set(mut self, set: impl FnOnce(&mut ConsumerConfig)) -> Self {
        set(&mut self.layers.code().consumer);
        self
    }

    /// Sets options by their fields, such as those an application read from
    /// its own configuration.
    pub fn configure(self, set: impl FnOnce(&mut ConsumerConfig)) -> Self {
        self.set(set)
    }

    /// Sets `consumer.max_in_flight`.
    pub fn max_in_flight(self, records: u32) -> Self {
        self.set(|c| c.max_in_flight = Some(records))
    }

    /// Sets `consumer.max_in_flight_bytes`.
    pub fn max_in_flight_bytes(self, size: ByteSize) -> Self {
        self.set(|c| c.max_in_flight_bytes = Some(size.as_u64()))
    }

    /// Subscribes to every partition and returns the consumer. The start is
    /// settled then: with [`Start::Latest`], a record published after this
    /// returns is read.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for options that make no sense,
    /// [`Error::InvalidSubject`] for a bad filter,
    /// [`Error::OffsetOutOfRange`] with what the partition holds if it does
    /// not hold the start, and why the stream cannot be read.
    pub async fn build(self) -> Result<Consumer, Error> {
        let settings = self.layers.consumer()?;
        if let Some(filter) = &self.filter {
            check_filter(filter)?;
        }
        let cluster = Arc::clone(self.client.cluster());
        if cluster.is_closed() {
            return Err(Error::Closed);
        }
        let route = cluster.stream(&self.stream).await?;
        let wanted = wanted(&route, self.partitions.as_deref())?;
        let shared = Arc::new(Shared {
            share: Share::new(
                self.client.budget(),
                settings.max_in_flight,
                settings.max_in_flight_bytes,
            ),
            cluster,
            stream: self.stream,
            uid: route.uid,
            filter: self.filter,
            partitions: AtomicU32::new(u32::try_from(wanted.len()).unwrap_or(u32::MAX)),
            metrics: Metrics::default(),
        });
        let (sender, events) = mpsc::unbounded_channel();
        let deadline = Instant::now() + shared.cluster.settings.request_timeout;
        let mut tracks = BTreeMap::new();
        let mut starting = JoinSet::new();
        for partition in &wanted {
            let track = Arc::new(Track::new(partition.index));
            let start = match self.positions.get(partition.index) {
                Some(offset) => Position::Offset(offset),
                None => self.start.position(),
            };
            let mut follower = Follower::new(
                Arc::clone(&shared),
                Arc::clone(&track),
                partition.uid,
                start,
                sender.clone(),
            );
            tracks.insert(partition.index, track);
            starting.spawn(async move {
                let open = follower.begin(deadline).await?;
                Ok::<_, Error>((follower, open))
            });
        }
        // Dropping the set on an error ends those that already started.
        let mut started = Vec::with_capacity(wanted.len());
        while let Some(result) = starting.join_next().await {
            started.push(result.map_err(|_| Error::Closed)??);
        }
        for (follower, open) in started {
            tokio::spawn(follower.run(Some(open)));
        }
        if self.partitions.is_none() {
            tokio::spawn(watch(Arc::downgrade(&shared), route, sender));
        }
        Ok(Consumer {
            live: tracks.len(),
            shared,
            tracks,
            events,
            records: VecDeque::new(),
            reading: None,
            failed: None,
            effective: self.layers.effective(),
        })
    }
}

/// Checks the patterns of a filter, separated by commas.
pub(crate) fn check_filter(filter: &str) -> Result<(), Error> {
    for pattern in filter.split(',') {
        Pattern::new(pattern.trim()).map_err(|source| Error::InvalidSubject {
            subject: pattern.to_owned(),
            source,
        })?;
    }
    Ok(())
}

/// The partitions to read: all, or those asked for.
pub(crate) fn wanted(
    route: &StreamRoute,
    asked: Option<&[u32]>,
) -> Result<Vec<crate::cluster::PartitionRoute>, Error> {
    let Some(asked) = asked else {
        return Ok(route.partitions.clone());
    };
    let mut asked = asked.to_vec();
    asked.sort_unstable();
    asked.dedup();
    if asked.is_empty() {
        return Err(ConfigError::one(
            "partitions",
            "is empty, so there is nothing to read: name one, or leave it out for all",
        )
        .into());
    }
    asked
        .into_iter()
        .map(|index| {
            usize::try_from(index)
                .ok()
                .and_then(|at| route.partitions.get(at))
                .copied()
                .ok_or_else(|| Error::UnknownPartition {
                    stream: route.name.clone(),
                    partition: index,
                    count: u32::try_from(route.partitions.len()).unwrap_or(u32::MAX),
                })
        })
        .collect()
}

/// Looks for partitions added to the stream, and reads each from its start:
/// everything in it was published while this consumer was reading.
async fn watch(
    shared: Weak<Shared>,
    route: Arc<StreamRoute>,
    events: mpsc::UnboundedSender<Event>,
) {
    let mut known = route.partitions.len();
    loop {
        let Some((cluster, stream)) = shared
            .upgrade()
            .map(|shared| (Arc::clone(&shared.cluster), shared.stream.clone()))
        else {
            return;
        };
        tokio::select! {
            () = sleep(cluster.settings.metadata_refresh) => {}
            () = events.closed() => return,
            () = cluster.closed() => return,
        }
        // The next look may go better.
        let Ok(now) = cluster.stream(&stream).await else {
            continue;
        };
        if now.uid != route.uid {
            return;
        }
        let Some(shared) = shared.upgrade() else {
            return;
        };
        for partition in now.partitions.iter().skip(known) {
            shared.partitions.fetch_add(1, Ordering::Relaxed);
            let track = Arc::new(Track::new(partition.index));
            let follower = Follower::new(
                Arc::clone(&shared),
                Arc::clone(&track),
                partition.uid,
                Position::Earliest,
                events.clone(),
            );
            let _ = events.send(Event::Added(track));
            tokio::spawn(follower.run(None));
        }
        // An old answer may still show fewer.
        known = known.max(now.partitions.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A partition that fails ends the consumer only when no other is left.
    #[tokio::test]
    async fn a_consumer_ends_with_its_last_partition() {
        let broker = deras_embedded::Broker::start().await.unwrap();
        broker.stream("orders").await.unwrap();
        let client = Client::connect(&broker.url()).await.unwrap();
        let consumer = client.stream("orders").consumer().build();
        let mut consumer = consumer.await.unwrap();
        assert_eq!(consumer.stream(), "orders");
        assert!(format!("{consumer:?}").contains("orders"));
        let (events, receiver) = mpsc::unbounded_channel();
        consumer.events = receiver;
        let failed = |what: &str| Event::Failed(Error::InvalidMessage(what.into()));
        let added = Event::Added(Arc::new(Track::new(1)));
        for event in [added, failed("first"), failed("last"), failed("late")] {
            assert!(events.send(event).is_ok());
        }
        for expected in ["first", "last", "last"] {
            let error = consumer.recv().await.unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
        }
        assert_eq!(consumer.positions().iter().count(), 2);
    }
}
