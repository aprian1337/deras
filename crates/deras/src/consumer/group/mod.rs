// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumer groups: consumers that share the partitions of a stream and go
//! on where the group stopped (ADR 0019).

mod member;
mod run;

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use deras_proto::Offset;
use deras_proto::error::ErrorCode;
use tokio::sync::mpsc;
use tokio::time::Instant;

pub(crate) use member::Group;
pub use run::{FromRecord, IntoHandled};

use super::follow::{Event, Metrics, Shared};
use super::{Consumer, ConsumerBuilder, ConsumerMetrics, Positions, Share, Start};
use crate::config::{ByteSize, ConfigError, ConsumerConfig, EffectiveConfig, millis};
use crate::subscription::{Spec, SubscriptionInfo, SubscriptionMode};
use crate::{Error, Record, lock};
use member::{Held, Hooks, Member, Told};

/// Reads a stream as a member of a consumer group.
///
/// The server gives every partition of the stream to one member of the
/// group, and moves some when members come and go; the partitions that stay
/// are not interrupted. It keeps how far the group got on each partition, so
/// whoever gets it goes on from there.
///
/// Most applications give it a handler, with [`consume`](Self::consume):
///
/// ```
/// use deras::{Client, Start};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// struct Order { id: u64 }
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # broker.stream("orders").await?;
/// # let client = broker.client().await?;
/// # client.stream("orders").publish(&Order { id: 7 }).await?;
/// # let (sent, mut done) = tokio::sync::mpsc::unbounded_channel();
/// client
///     .stream("orders")
///     .consumer()
///     .group("billing")
///     .start(Start::Earliest) // Where the group begins if it is new.
///     # .stop_on(async move { done.recv().await; })
///     .consume(move |order: Order| {
///         # let sent = sent.clone();
///         async move {
///             println!("order {}", order.id);
///             # sent.send(()).unwrap();
///         }
///     })
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// With a loop of its own, an application says itself what is done:
///
/// ```
/// # use deras::{Client, Start};
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # broker.stream("orders").await?;
/// # let client = broker.client().await?;
/// # client.stream("orders").publish(&7).await?;
/// let orders = client.stream("orders").consumer().group("billing");
/// let mut orders = orders.start(Start::Earliest).build().await?;
/// loop {
///     let record = orders.recv().await?;
///     println!("{:?}", record.value());
///     orders.commit().await?; // Nobody in the group gets it again.
///     # break;
/// }
/// orders.close().await;
/// # Ok(())
/// # }
/// ```
///
/// Calling [`recv`](Self::recv) says that the application is done with the
/// record before: only then does the consumer give up a partition that
/// another member is to get.
pub struct GroupConsumer {
    group: Arc<Group>,
    inner: Consumer,
    told: mpsc::UnboundedReceiver<Told>,
    subscription: SubscriptionInfo,
}

impl fmt::Debug for GroupConsumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupConsumer")
            .field("stream", &self.group.shared.stream)
            .field("group", &self.group.name)
            .field("positions", &self.positions())
            .finish_non_exhaustive()
    }
}

impl GroupConsumer {
    /// The next record of a partition the member has, waiting until there is
    /// one.
    ///
    /// Cancelling this loses nothing: the next call returns the record.
    ///
    /// # Errors
    ///
    /// Why the member is out of the group, such as that the group was
    /// deleted, or that another process joined with the same
    /// [`instance_id`](GroupConsumerBuilder::instance_id). [`Error::Closed`]
    /// once it was stopped.
    pub async fn recv(&mut self) -> Result<Record, Error> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<Record, Error>> {
        loop {
            while let Poll::Ready(told) = self.told.poll_recv(cx) {
                match told {
                    Some(Told::Added(track)) => {
                        self.inner.tracks.insert(track.index, track);
                    }
                    Some(Told::Revoked(track, done)) => {
                        self.inner.give_up(&track);
                        let _ = done.send(());
                    }
                    Some(Told::Failed(error)) => self.inner.failed = Some(error),
                    None => {
                        let failed = self.inner.failed.clone();
                        return Poll::Ready(Err(failed.unwrap_or(Error::Closed)));
                    }
                }
            }
            if let Some(record) = self.inner.next_read() {
                return Poll::Ready(Ok(record));
            }
            match ready!(self.inner.events.poll_recv(cx)) {
                Some(Event::Batch(chunk)) if !chunk.track.is_closed() => {
                    if let Err(error) = self.inner.open(&chunk) {
                        return Poll::Ready(Err(error));
                    }
                }
                // Of a partition that somebody else has by now, or nothing a
                // member of a group is sent; or the end, and the next turn
                // says why.
                Some(_) | None => {}
            }
        }
    }

    /// Commits every record that [`recv`](Self::recv) returned. When this
    /// returns, no member of the group gets them again, not even after a
    /// crash of the server.
    ///
    /// Each commit costs the server a write. An application that can handle
    /// some records twice after a crash commits after every hundredth, or
    /// once a second.
    ///
    /// # Errors
    ///
    /// Why a partition could not be committed; the others are. With the code
    /// `member_fenced` it is another member's by now, which gets the records
    /// again.
    pub async fn commit(&self) -> Result<(), Error> {
        let held = lock(&self.group.held).values().cloned().collect();
        self.group.commit_all(held).await
    }

    /// Commits the records of one partition up to this one.
    ///
    /// # Errors
    ///
    /// As for [`commit`](Self::commit).
    pub async fn commit_through(&self, record: &Record) -> Result<(), Error> {
        let index = record.partition();
        let held = lock(&self.group.held).get(&index).cloned();
        let held = held.ok_or_else(|| Error::Server {
            api: "Commit",
            code: ErrorCode::MEMBER_FENCED,
            message: format!(
                "partition {index} of stream {} went to another member of consumer group {}",
                self.group.shared.stream, self.group.name
            ),
        })?;
        let next = Offset::new(record.offset().get().saturating_add(1));
        self.group.commit_at(&held, next).await
    }

    /// Leaves the group: calls
    /// [`on_revoke`](GroupConsumerBuilder::on_revoke) with every partition,
    /// and has the server give them to others at once. What was not
    /// committed is handled again.
    pub async fn close(self) {
        self.group.stop();
        self.group.ended().await;
    }

    /// Stops the consumer from elsewhere, such as from a signal handler.
    #[must_use]
    pub fn stop_handle(&self) -> GroupStopHandle {
        GroupStopHandle(Arc::clone(&self.group))
    }

    /// The partitions the member has now, in order.
    #[must_use]
    pub fn partitions(&self) -> Vec<u32> {
        lock(&self.group.held).keys().copied().collect()
    }

    /// The offset of the next record to read of each partition the member
    /// has, up to the last record [`recv`](Self::recv) returned.
    #[must_use]
    pub fn positions(&self) -> Positions {
        self.inner.positions()
    }

    /// The member's ID, as `deras group describe` shows it.
    #[must_use]
    pub fn member_id(&self) -> String {
        self.group.member.to_string()
    }

    /// The group as it was when the member joined, with the settings in
    /// force.
    #[must_use]
    pub const fn subscription(&self) -> &SubscriptionInfo {
        &self.subscription
    }

    /// Every option in force and where it came from.
    #[must_use]
    pub const fn effective_config(&self) -> &EffectiveConfig {
        self.inner.effective_config()
    }

    /// What it did so far, and how far behind it is on the partitions it has.
    #[must_use]
    pub fn metrics(&self) -> ConsumerMetrics {
        self.inner.metrics()
    }
}

impl futures_core::Stream for GroupConsumer {
    type Item = Result<Record, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.inner.live == 0 {
            return Poll::Ready(None);
        }
        match ready!(self.poll_recv(cx)) {
            Err(Error::Closed) => Poll::Ready(None),
            Err(error) => {
                // The last item: nothing comes after it.
                self.inner.live = usize::from(self.inner.failed.is_none());
                Poll::Ready(Some(Err(error)))
            }
            record => Poll::Ready(Some(record)),
        }
    }
}

/// Stops a [`GroupConsumer`] from another task.
#[derive(Clone)]
pub struct GroupStopHandle(Arc<Group>);

impl fmt::Debug for GroupStopHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("GroupStopHandle")
            .field(&self.0.name)
            .finish()
    }
}

impl GroupStopHandle {
    /// Has the consumer finish what it has, commit it, and leave the group.
    /// This returns at once.
    pub fn stop(&self) {
        self.0.stop();
    }
}

/// Partitions that the member had until now.
pub struct Revoked {
    group: Arc<Group>,
    held: Vec<Arc<Held>>,
}

impl fmt::Debug for Revoked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Revoked")
            .field("partitions", &self.partitions())
            .field("lost", &self.lost())
            .finish()
    }
}

impl Revoked {
    fn new(group: Arc<Group>, held: Vec<Arc<Held>>) -> Self {
        Self { group, held }
    }

    /// The partitions.
    #[must_use]
    pub fn partitions(&self) -> Vec<u32> {
        self.held.iter().map(|held| held.track.index).collect()
    }

    /// Those of them that another member had already: this one was silent
    /// for too long, or took too long to give them up. Their last records
    /// may be handled twice.
    #[must_use]
    pub fn lost(&self) -> Vec<u32> {
        let lost = self.held.iter();
        lost.filter(|held| held.lost.load(Ordering::Relaxed))
            .map(|held| held.track.index)
            .collect()
    }

    /// Commits what the application got of these partitions, for one that
    /// collects records and stores them now.
    ///
    /// # Errors
    ///
    /// As for [`GroupConsumer::commit`].
    pub async fn commit(&self) -> Result<(), Error> {
        self.group.commit_all(self.held.clone()).await
    }
}

type Shutdown = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Sets how a member of a consumer group reads.
///
/// The [`start`](Self::start), the [`filter`](Self::filter) and the
/// [settings](Self::setting) are the group's, and count when this member
/// creates it. A group that is there already keeps what it has, which
/// [`GroupConsumer::subscription`] shows.
#[must_use = "a builder does nothing until `consume` or `build`"]
pub struct GroupConsumerBuilder {
    base: ConsumerBuilder,
    name: String,
    spec: Spec,
    create: bool,
    instance: Option<String>,
    hooks: Hooks,
    shutdown: Option<Shutdown>,
}

impl fmt::Debug for GroupConsumerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupConsumerBuilder")
            .field("stream", &self.base.stream)
            .field("group", &self.name)
            .finish_non_exhaustive()
    }
}

impl GroupConsumerBuilder {
    pub(super) fn new(mut base: ConsumerBuilder, name: String) -> Self {
        let spec = Spec {
            mode: SubscriptionMode::Group,
            filter: base.filter.take(),
            start: Some(base.start),
            settings: Vec::new(),
        };
        Self {
            base,
            name,
            spec,
            create: true,
            instance: None,
            hooks: Hooks::default(),
            shutdown: None,
        }
    }

    /// Where the group begins if it is new: [`Start::Latest`] if not set,
    /// [`Start::Earliest`], or a time.
    pub const fn start(mut self, start: Start) -> Self {
        self.spec.start = Some(start);
        self
    }

    /// Reads only records whose subject matches one of these patterns,
    /// separated by commas. All members read the same ones.
    pub fn filter(mut self, patterns: impl Into<String>) -> Self {
        self.spec.filter = Some(patterns.into());
        self
    }

    /// Sets one of the group's settings, such as `session_timeout_ms`.
    pub fn setting(mut self, name: impl AsRef<str>, value: impl Into<String>) -> Self {
        self.spec.set(name.as_ref(), value.into());
        self
    }

    /// Whether to create the group if there is none. It does if not told
    /// otherwise.
    pub const fn create(mut self, on: bool) -> Self {
        self.create = on;
        self
    }

    /// Gives the member a name of its own that stays the same when it is
    /// started again, such as the name of its host. Its partitions then wait
    /// for it until its session times out instead of moving to others and
    /// back. A second member with the same name puts the first one out.
    pub fn instance_id(mut self, name: impl Into<String>) -> Self {
        self.instance = Some(name.into());
        self
    }

    /// Calls `hook` with partitions the member gets, before their first
    /// record comes: to load what belongs to them.
    ///
    /// ```no_run
    /// # async fn handle(_: String) {}
    /// # async fn load(_: u32) {}
    /// # async fn store(_: u32) {}
    /// # async fn run(client: deras::Client) -> Result<(), deras::Error> {
    /// client
    ///     .stream("orders")
    ///     .consumer()
    ///     .group("billing")
    ///     .on_assign(async |partitions| {
    ///         for partition in partitions {
    ///             load(partition).await;
    ///         }
    ///     })
    ///     .on_revoke(async |revoked| {
    ///         for partition in revoked.partitions() {
    ///             store(partition).await;
    ///         }
    ///     })
    ///     .consume(handle)
    ///     .await
    /// # }
    /// ```
    pub fn on_assign<Fut>(mut self, hook: impl Fn(Vec<u32>) -> Fut + Send + Sync + 'static) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.hooks.assign = Some(Arc::new(move |partitions| Box::pin(hook(partitions))));
        self
    }

    /// Calls `hook` with partitions the member gives up, after their last
    /// record was handled. Nobody else gets them before it returned, within
    /// the group's `rebalance_timeout_ms`.
    pub fn on_revoke<Fut>(mut self, hook: impl Fn(Revoked) -> Fut + Send + Sync + 'static) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.hooks.revoke = Some(Arc::new(move |revoked| Box::pin(hook(revoked))));
        self
    }

    /// Stops the consumer once `signal` resolves, as
    /// [`GroupStopHandle::stop`] does.
    pub fn stop_on(mut self, signal: impl Future<Output = ()> + Send + 'static) -> Self {
        self.shutdown = Some(Box::pin(signal));
        self
    }

    /// Sets options by their fields, such as those an application read from
    /// its own configuration.
    pub fn configure(mut self, set: impl FnOnce(&mut ConsumerConfig)) -> Self {
        self.base = self.base.configure(set);
        self
    }

    /// Sets `consumer.max_in_flight`.
    pub fn max_in_flight(self, records: u32) -> Self {
        self.configure(|c| c.max_in_flight = Some(records))
    }

    /// Sets `consumer.max_in_flight_bytes`.
    pub fn max_in_flight_bytes(self, size: ByteSize) -> Self {
        self.configure(|c| c.max_in_flight_bytes = Some(size.as_u64()))
    }

    /// Sets `consumer.commit_interval_ms`.
    pub fn commit_interval(self, every: Duration) -> Self {
        self.configure(|c| c.commit_interval_ms = Some(millis(every)))
    }

    /// Sets `consumer.shutdown_grace_ms`.
    pub fn shutdown_grace(self, grace: Duration) -> Self {
        self.configure(|c| c.shutdown_grace_ms = Some(millis(grace)))
    }

    /// Joins the group and runs `handler` on the records until the consumer
    /// is stopped, as [`GroupConsumer::consume`] does.
    ///
    /// # Errors
    ///
    /// As for [`build`](Self::build) and [`GroupConsumer::consume`].
    pub async fn consume<T, F, Fut>(self, handler: F) -> Result<(), Error>
    where
        T: FromRecord,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoHandled> + Send + 'static,
    {
        self.build().await?.consume(handler).await
    }

    /// Joins the group and returns the consumer. Its partitions come a
    /// moment later.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for options that make no sense, or if the name is
    /// that of a subscription with another mode, and why the group cannot be
    /// joined, such as `unknown_subscription` if there is none and it is not
    /// to be created.
    pub async fn build(mut self) -> Result<GroupConsumer, Error> {
        let ConsumerBuilder {
            client,
            stream,
            layers,
            ..
        } = self.base;
        let settings = layers.consumer()?;
        if self.base.partitions.is_some() || self.base.positions.iter().next().is_some() {
            return Err(ConfigError::one(
                "group",
                "gives its members their partitions and where to go on: leave out `partitions` \
                 and `positions`",
            )
            .into());
        }
        let cluster = Arc::clone(client.cluster());
        if cluster.is_closed() {
            return Err(Error::Closed);
        }
        let subscription = if self.create {
            self.spec.ensure(&cluster, &stream, &self.name).await?
        } else {
            crate::subscription::describe(&cluster, &stream, &self.name).await?
        };
        if subscription.mode != SubscriptionMode::Group {
            return Err(ConfigError::one(
                "group",
                format!(
                    "is `{}`, which is a subscription of {stream} with the mode {}: choose \
                     another name",
                    self.name, subscription.mode
                ),
            )
            .into());
        }
        subscription.warn_of_others(&self.spec, &stream);
        let deadline = Instant::now() + cluster.settings.request_timeout;
        let shared = Arc::new(Shared {
            share: Share::new(
                client.budget(),
                settings.max_in_flight,
                settings.max_in_flight_bytes,
            ),
            cluster,
            stream,
            uid: subscription.stream,
            // Gaps are not records that the server lost.
            filter: subscription.filter.clone(),
            partitions: AtomicU32::new(1),
            metrics: Metrics::default(),
        });
        let group = Arc::new(Group::new(
            Arc::clone(&shared),
            (self.name, subscription.uid),
            self.instance,
            settings,
            self.hooks,
        ));
        let line = group.join(Some(deadline)).await?;
        // A client closed meanwhile ends it as well.
        client.adopt_group(&group)?;
        let (tell, told) = mpsc::unbounded_channel();
        let (sender, events) = mpsc::unbounded_channel();
        tokio::spawn(Member::new(Arc::clone(&group), line, tell, sender).run());
        if let Some(signal) = self.shutdown.take() {
            let group = Arc::clone(&group);
            tokio::spawn(async move {
                tokio::select! {
                    () = signal => group.stop(),
                    () = group.ended() => {}
                }
            });
        }
        Ok(GroupConsumer {
            group,
            inner: Consumer {
                shared,
                tracks: std::collections::BTreeMap::new(),
                events,
                records: VecDeque::new(),
                reading: None,
                live: 1,
                failed: None,
                effective: layers.effective(),
            },
            told,
            subscription,
        })
    }
}
