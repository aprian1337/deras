// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A consumer of a queue, and how it is built.

use std::fmt;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use super::desk::Lanes;
use super::message::{FromMessage, IntoOutcome, IntoOutcomes, QueueMessage};
use super::station::{Attendant, Event, Shared, Station};
use crate::Error;
use crate::client::Client;
use crate::cluster::StreamRoute;
use crate::config::{
    AckMode, ByteSize, ConfigError, EffectiveConfig, Layers, OnDecodeError, QueueConfig, millis,
};
use crate::consumer::{Share, Start};
use crate::subscription::{Retry, Spec, SubscriptionInfo, SubscriptionMode};

/// Takes messages from a queue. Any number of consumers, in any number of
/// processes, share its messages: each goes to one of them.
///
/// Most applications give it a handler, with
/// [`consume`](Self::consume). This is the other way, for code that has a
/// loop of its own:
///
/// ```
/// use deras::Client;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// struct Email { to: String }
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # let client = broker.client().await?;
/// # client.queue("emails").create().await?;
/// let emails = client.queue("emails");
/// emails.publish(&Email { to: "ada@example.com".into() }).await?;
///
/// let mut consumer = emails.consumer().build().await?;
/// loop {
///     let message = consumer.recv().await?;
///     let email: Email = message.json()?;
///     println!("to {}, attempt {}", email.to, message.attempt());
///     message.ack().await?; // Ok: nobody gets it again.
///     # break;
/// }
/// consumer.close().await;
/// # Ok(())
/// # }
/// ```
pub struct QueueConsumer {
    shared: Arc<Shared>,
    events: mpsc::UnboundedReceiver<Event>,
    /// Messages that came with the last one.
    arrived: std::vec::IntoIter<QueueMessage>,
    subscription: SubscriptionInfo,
    effective: EffectiveConfig,
    /// Why the last partition stopped, once none is left.
    failed: Option<Error>,
}

impl fmt::Debug for QueueConsumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueConsumer")
            .field("stream", &self.shared.stream)
            .field("subscription", &self.shared.subscription)
            .finish_non_exhaustive()
    }
}

/// What a queue consumer did since it was built, and what it has now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueueMetrics {
    /// Messages received, each time one came.
    pub received: u64,
    /// Messages acked.
    pub acked: u64,
    /// Messages given back as failed.
    pub nacked: u64,
    /// Messages given back that were not begun.
    pub released: u64,
    /// Messages sent to the dead-letter stream.
    pub rejected: u64,
    /// Messages whose value was not what the handler takes.
    pub undecodable: u64,
    /// Messages that were somebody else's by the time the server heard of
    /// them. If this grows, work is done twice: raise `queue.lock_ms`, or
    /// `queue.auto_touch_max_ms`.
    pub lost: u64,
    /// Times a partition was attached to again after it was interrupted.
    pub reattached: u64,
    /// Messages held now, those that wait for a handler included.
    pub in_flight: u64,
    /// Handlers running now.
    pub running: u64,
    /// Batches given to a handler, those included that a failed one was
    /// divided into.
    pub batches: u64,
    /// Batches whose handler failed without a word on which message did it,
    /// so that it was looked for.
    pub searched: u64,
}

impl QueueConsumer {
    pub(super) const fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// The next message, waiting until there is one. It is locked for this
    /// consumer until it is settled.
    ///
    /// Cancelling this loses nothing: the next call returns the message.
    ///
    /// # Errors
    ///
    /// Why a partition cannot be served any more, such as that the
    /// subscription was deleted. Each partition reports that once and the
    /// others go on. [`Error::Closed`] once the consumer has stopped.
    pub async fn recv(&mut self) -> Result<QueueMessage, Error> {
        loop {
            let next = self.next().await?;
            if let Some(message) = next.give() {
                return Ok(message);
            }
        }
    }

    /// The next message that came, which may be gone by now.
    pub(super) async fn next(&mut self) -> Result<QueueMessage, Error> {
        loop {
            if let Some(message) = self.arrived.next() {
                return Ok(message);
            }
            match self.events.recv().await {
                Some(event) => self.note(event)?,
                None => {
                    return Err(self
                        .failed
                        .clone()
                        .filter(|_| self.shared.stopping().is_none())
                        .unwrap_or(Error::Closed));
                }
            }
        }
    }

    /// The next message, if it came already.
    pub(super) fn at_hand(&mut self) -> Option<Result<QueueMessage, Error>> {
        loop {
            if let Some(message) = self.arrived.next() {
                return Some(Ok(message));
            }
            let event = self.events.try_recv().ok()?;
            if let Err(error) = self.note(event) {
                return Some(Err(error));
            }
        }
    }

    fn note(&mut self, event: Event) -> Result<(), Error> {
        match event {
            Event::Messages(messages) => self.arrived = messages.into_iter(),
            Event::Failed(error) => {
                self.failed = Some(error.clone());
                return Err(error);
            }
        }
        Ok(())
    }

    /// Stops the consumer from elsewhere, such as from a signal handler.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle(Arc::clone(&self.shared))
    }

    /// Stops: takes no more messages, gives back those the application did
    /// not get, waits up to `queue.shutdown_grace_ms` until it has settled
    /// the others, and until the server knows.
    pub async fn close(self) {
        self.shared.stop();
        self.shared.ended().await;
    }

    /// The subscription as it was when the consumer was built, with the
    /// settings in force.
    #[must_use]
    pub const fn subscription(&self) -> &SubscriptionInfo {
        &self.subscription
    }

    /// Every option in force and where it came from.
    #[must_use]
    pub const fn effective_config(&self) -> &EffectiveConfig {
        &self.effective
    }

    /// What it did so far.
    #[must_use]
    pub fn metrics(&self) -> QueueMetrics {
        metrics(&self.shared)
    }
}

fn metrics(shared: &Shared) -> QueueMetrics {
    let metrics = &shared.metrics;
    let read = |counter: &std::sync::atomic::AtomicU64| counter.load(Ordering::Relaxed);
    QueueMetrics {
        received: read(&metrics.received),
        acked: read(&metrics.acked),
        nacked: read(&metrics.failed),
        released: read(&metrics.released),
        rejected: read(&metrics.rejected),
        undecodable: read(&metrics.undecodable),
        lost: read(&metrics.lost),
        reattached: read(&metrics.reattached),
        in_flight: shared.held() as u64,
        running: metrics.running.load(Ordering::Relaxed) as u64,
        batches: read(&metrics.batches),
        searched: read(&metrics.searched),
    }
}

/// Stops a [`QueueConsumer`], and shows what it did, from another task.
#[derive(Clone, Debug)]
pub struct StopHandle(Arc<Shared>);

impl StopHandle {
    /// Has the consumer take no more messages and finish what it has, as
    /// [`QueueConsumer::close`] does. This returns at once.
    pub fn stop(&self) {
        self.0.stop();
    }

    /// What the consumer did so far.
    #[must_use]
    pub fn metrics(&self) -> QueueMetrics {
        metrics(&self.0)
    }
}

type Shutdown = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Sets how a consumer takes messages from a queue.
///
/// The settings that a subscription has, such as its
/// [`mode`](Self::mode), count when this consumer creates it. One that is
/// there already keeps what it has, which
/// [`QueueConsumer::subscription`] shows.
#[must_use = "a builder does nothing until `consume` or `build`"]
pub struct QueueConsumerBuilder {
    client: Client,
    stream: String,
    subscription: String,
    layers: Layers,
    spec: Spec,
    create: bool,
    shutdown: Option<Shutdown>,
}

impl fmt::Debug for QueueConsumerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueConsumerBuilder")
            .field("stream", &self.stream)
            .field("subscription", &self.subscription)
            .finish_non_exhaustive()
    }
}

impl QueueConsumerBuilder {
    pub(super) fn new(client: Client, stream: String, subscription: String) -> Self {
        let layers = client.layers().clone();
        Self {
            client,
            stream,
            subscription,
            layers,
            spec: Spec::default(),
            create: true,
            shutdown: None,
        }
    }

    fn set(mut self, set: impl FnOnce(&mut QueueConfig)) -> Self {
        set(&mut self.layers.code().queue);
        self
    }

    /// Sets options by their fields, such as those an application read from
    /// its own configuration.
    pub fn configure(self, set: impl FnOnce(&mut QueueConfig)) -> Self {
        self.set(set)
    }

    /// Sets `queue.concurrency`.
    pub fn concurrency(self, handlers: u32) -> Self {
        self.set(|c| c.concurrency = Some(handlers))
    }

    /// Sets `queue.max_in_flight`.
    pub fn max_in_flight(self, messages: u32) -> Self {
        self.set(|c| c.max_in_flight = Some(messages))
    }

    /// Sets `queue.max_in_flight_bytes`.
    pub fn max_in_flight_bytes(self, size: ByteSize) -> Self {
        self.set(|c| c.max_in_flight_bytes = Some(size.as_u64()))
    }

    /// Sets `queue.batch_messages`: how many messages the handler of
    /// [`consume_batch`](Self::consume_batch) gets at most.
    pub fn batch(self, messages: u32) -> Self {
        self.set(|c| c.batch_messages = Some(messages))
    }

    /// Sets `queue.batch_bytes`.
    pub fn batch_bytes(self, size: ByteSize) -> Self {
        self.set(|c| c.batch_bytes = Some(size.as_u64()))
    }

    /// Sets `queue.batch_wait_ms`.
    pub fn batch_wait(self, wait: Duration) -> Self {
        self.set(|c| c.batch_wait_ms = Some(millis(wait)))
    }

    /// Sets `queue.lock_ms`.
    pub fn lock(self, lock: Duration) -> Self {
        self.set(|c| c.lock_ms = Some(millis(lock)))
    }

    /// Sets `queue.auto_touch`.
    pub fn auto_touch(self, on: bool) -> Self {
        self.set(|c| c.auto_touch = Some(on))
    }

    /// Sets `queue.auto_touch_max_ms`.
    pub fn auto_touch_max(self, longest: Duration) -> Self {
        self.set(|c| c.auto_touch_max_ms = Some(millis(longest)))
    }

    /// Sets `queue.ack`.
    pub fn ack(self, mode: AckMode) -> Self {
        self.set(|c| c.ack = Some(mode))
    }

    /// Sets `queue.on_decode_error`.
    pub fn on_decode_error(self, then: OnDecodeError) -> Self {
        self.set(|c| c.on_decode_error = Some(then))
    }

    /// Sets `queue.shutdown_grace_ms`.
    pub fn shutdown_grace(self, grace: Duration) -> Self {
        self.set(|c| c.shutdown_grace_ms = Some(millis(grace)))
    }

    /// Stops the consumer once `signal` resolves, as
    /// [`StopHandle::stop`] does.
    ///
    /// ```no_run
    /// # async fn handle(_: String) {}
    /// # async fn run(client: deras::Client) -> Result<(), deras::Error> {
    /// client
    ///     .queue("emails")
    ///     .consumer()
    ///     .stop_on(async { let _ = tokio::signal::ctrl_c().await; })
    ///     .consume(handle)
    ///     .await
    /// # }
    /// ```
    pub fn stop_on(mut self, signal: impl Future<Output = ()> + Send + 'static) -> Self {
        self.shutdown = Some(Box::pin(signal));
        self
    }

    /// Whether to create the queue if there is none, as
    /// [`Queue::create`](super::Queue::create) does. It does if not told
    /// otherwise.
    pub const fn create(mut self, on: bool) -> Self {
        self.create = on;
        self
    }

    /// Who may get which message; [`SubscriptionMode::Shared`] if not set.
    pub const fn mode(mut self, mode: SubscriptionMode) -> Self {
        self.spec.mode = mode;
        self
    }

    /// Takes only messages whose subject matches one of these patterns,
    /// separated by commas.
    pub fn filter(mut self, patterns: impl Into<String>) -> Self {
        self.spec.filter = Some(patterns.into());
        self
    }

    /// Where the subscription begins: [`Start::Earliest`] if not set,
    /// [`Start::Latest`], or a time.
    pub const fn start(mut self, start: Start) -> Self {
        self.spec.start = Some(start);
        self
    }

    /// Sets how long a message waits after a failed delivery.
    pub fn retry(self, retry: &Retry) -> Self {
        self.setting("retry", retry.to_string())
    }

    /// Sets how often a message is delivered before it goes to the
    /// dead-letter stream.
    pub fn max_deliveries(self, count: u32) -> Self {
        self.setting("max_deliveries", count.to_string())
    }

    /// Sets whether messages that are rejected or out of deliveries are kept
    /// in the dead-letter stream.
    pub fn dead_letter(self, on: bool) -> Self {
        self.setting("dead_letter", on.to_string())
    }

    /// Sets one of the subscription's settings, such as `max_in_flight`.
    pub fn setting(mut self, name: impl AsRef<str>, value: impl Into<String>) -> Self {
        self.spec.set(name.as_ref(), value.into());
        self
    }

    /// Attaches to the queue and runs `handler` on its messages until the
    /// consumer is stopped, as [`QueueConsumer::consume`] does.
    ///
    /// # Errors
    ///
    /// As for [`build`](Self::build) and [`QueueConsumer::consume`].
    pub async fn consume<T, F, Fut>(self, handler: F) -> Result<(), Error>
    where
        T: FromMessage,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.build().await?.consume(handler).await
    }

    /// Attaches to the queue and runs `handler` on many of its messages at a
    /// time until the consumer is stopped, as
    /// [`QueueConsumer::consume_batch`] does.
    ///
    /// # Errors
    ///
    /// As for [`build`](Self::build) and [`QueueConsumer::consume_batch`].
    pub async fn consume_batch<T, F, Fut>(self, handler: F) -> Result<(), Error>
    where
        T: FromMessage,
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcomes> + Send + 'static,
    {
        self.build().await?.consume_batch(handler).await
    }

    /// Attaches to every partition of the queue and returns the consumer.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for options that make no sense, and why the queue
    /// cannot be consumed: `subscription_in_use` if the subscription is
    /// exclusive and has its consumer, or `unknown_stream` or
    /// `unknown_subscription` if they are not to be created.
    pub async fn build(mut self) -> Result<QueueConsumer, Error> {
        let settings = self.layers.queue()?;
        let cluster = Arc::clone(self.client.cluster());
        if cluster.is_closed() {
            return Err(Error::Closed);
        }
        let (stream, name) = (self.stream, self.subscription);
        let subscription = if self.create {
            super::ensure(&self.client, &stream, &name, &self.spec).await?
        } else {
            crate::subscription::describe(&cluster, &stream, &name).await?
        };
        subscription.warn_of_others(&self.spec, &stream);
        let route = cluster.stream(&stream).await?;
        let deadline = Instant::now() + cluster.settings.request_timeout;
        let share = Share::new(
            self.client.budget(),
            settings.max_in_flight,
            settings.max_in_flight_bytes,
        );
        let lanes = match subscription.mode {
            SubscriptionMode::Shared => Lanes::None,
            SubscriptionMode::KeyShared => Lanes::Keys,
            SubscriptionMode::Failover | SubscriptionMode::Exclusive => Lanes::Partition,
            SubscriptionMode::Group => {
                return Err(ConfigError::one(
                    "subscription",
                    format!(
                        "is `{name}`, which is a consumer group of {stream}: read it with \
                         `client.consumer({stream:?}).group({name:?})`"
                    ),
                )
                .into());
            }
        };
        let shared = Arc::new(Shared::new(
            cluster,
            (stream, subscription.stream),
            (name, subscription.uid),
            settings,
            lanes,
            share,
        ));
        let (sender, events) = mpsc::unbounded_channel();
        let stations = shared.add(route.partitions.iter().map(|p| (p.index, p.uid)));
        // Dropping the set on an error ends those that already started.
        let mut starting = JoinSet::new();
        for station in &stations {
            let mut attendant = Attendant::new(&shared, station, &sender);
            starting.spawn(async move {
                let open = attendant.begin(deadline).await?;
                Ok::<_, Error>((attendant, open))
            });
        }
        let mut started = Vec::with_capacity(stations.len());
        while let Some(result) = starting.join_next().await {
            started.push(result.map_err(|_| Error::Closed)??);
        }
        // A client closed meanwhile ends them as well.
        self.client.adopt_queue(&shared)?;
        for (attendant, open) in started {
            tokio::spawn(attendant.run(Some(open)));
        }
        tokio::spawn(watch(Arc::downgrade(&shared), route, sender));
        if let Some(signal) = self.shutdown.take() {
            let shared = Arc::clone(&shared);
            tokio::spawn(async move {
                tokio::select! {
                    () = signal => shared.stop(),
                    () = shared.ended() => {}
                }
            });
        }
        Ok(QueueConsumer {
            shared,
            events,
            arrived: Vec::new().into_iter(),
            subscription,
            effective: self.layers.effective(),
            failed: None,
        })
    }
}

/// Looks for partitions added to the stream, and serves each.
async fn watch(
    shared: Weak<Shared>,
    route: Arc<StreamRoute>,
    events: mpsc::UnboundedSender<Event>,
) {
    let mut known = route.partitions.len();
    loop {
        let Some(every) = shared
            .upgrade()
            .map(|shared| shared.cluster.settings.metadata_refresh)
        else {
            return;
        };
        tokio::select! {
            () = sleep(every) => {}
            () = events.closed() => return,
        }
        let Some(shared) = shared.upgrade() else {
            return;
        };
        if shared.stopping().is_some() {
            return;
        }
        // The next look may go better, or the consumer ends.
        let Ok(now) = shared.cluster.stream(&shared.stream).await else {
            continue;
        };
        if now.uid != route.uid {
            return;
        }
        let new = now.partitions.iter().skip(known);
        for station in shared.add(new.map(|p| (p.index, p.uid))) {
            serve(&shared, &station, &events);
        }
        // An old answer may still show fewer.
        known = known.max(now.partitions.len());
    }
}

fn serve(shared: &Arc<Shared>, station: &Arc<Station>, events: &mpsc::UnboundedSender<Event>) {
    tokio::spawn(Attendant::new(shared, station, events).run(None));
}
