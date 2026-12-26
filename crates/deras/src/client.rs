// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The way in: a client and its options.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::OnceCell;

use crate::admin::Admin;
use crate::cluster::Cluster;
use crate::config::{
    ByteSize, Config, ConsumerConfig, EffectiveConfig, Layers, Preset, ProducerConfig, millis,
};
use crate::consumer::{ClientBudget, ConsumerBuilder, Group};
use crate::message::IntoMessage;
use crate::producer::{Inner as ProducerInner, Producer, ProducerBuilder, Receipt};
use crate::queue::{Queue, Shared as QueueShared};
use crate::{Error, lock};

/// A connection to a Deras node or cluster, for any number of producers and
/// consumers.
///
/// It keeps one connection per shard it talks to and opens them again when
/// they fail. Clones share them, so one client serves a whole application.
///
/// ```
/// use deras::{Client, Message};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # broker.stream("orders").await?;
/// # let url = &broker.url();
/// let client = Client::connect(url).await?; // such as deras://localhost:7400
/// client.stream("orders").publish(Message::new("first")).await?;
/// client.close().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    cluster: Arc<Cluster>,
    layers: Layers,
    effective: EffectiveConfig,
    budget: Arc<ClientBudget>,
    /// The producers [`Stream::publish`] uses, one per stream.
    defaults: Mutex<HashMap<String, Arc<OnceCell<Producer>>>>,
    /// Every producer there is, to flush on close.
    producers: Mutex<Vec<Weak<ProducerInner>>>,
    /// The consumers of queues, to stop on close; `None` from then on.
    queues: Mutex<Option<Vec<Weak<QueueShared>>>>,
    /// The members of consumer groups, likewise.
    groups: Mutex<Option<Vec<Weak<Group>>>>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("servers", &self.inner.cluster.settings.servers)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Connects to the servers in `url`, such as `deras://localhost:7400` or
    /// `deras://broker-1,broker-2`. One that answers is enough.
    ///
    /// Options come from their defaults and from `DERAS_*` environment
    /// variables; for others use [`builder`](Self::builder).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for a bad URL or option, and [`Error::Connect`] if
    /// no server answers.
    pub fn connect(url: &str) -> impl Future<Output = Result<Self, Error>> {
        Self::builder(url).connect()
    }

    /// Starts from the servers in `url`.
    pub fn builder(url: &str) -> ClientBuilder {
        let mut builder = Self::from_config();
        builder.layers.code().servers = Some(vec![url.to_owned()]);
        builder
    }

    /// Starts without naming a server: a configuration file or
    /// `DERAS_SERVERS` has to.
    pub fn from_config() -> ClientBuilder {
        ClientBuilder {
            layers: Layers::new(),
            environment: true,
            files: Vec::new(),
        }
    }

    /// The stream with this name, to publish to and read from. It is looked
    /// up when it is first used.
    pub fn stream(&self, name: impl Into<String>) -> Stream {
        Stream {
            client: self.clone(),
            name: name.into(),
        }
    }

    /// The queue with this name: a stream whose messages are handed out one
    /// by one.
    #[must_use]
    pub fn queue(&self, name: impl Into<String>) -> Queue {
        Queue::new(self, name.into())
    }

    /// Creates, changes and looks up streams and their subscriptions.
    #[must_use]
    pub fn admin(&self) -> Admin {
        Admin::new(self.clone())
    }

    /// Every option in force and where it came from.
    #[must_use]
    pub fn effective_config(&self) -> &EffectiveConfig {
        &self.inner.effective
    }

    /// Stops the consumers of queues and the members of consumer groups, each
    /// within its grace period, sends what every producer has buffered,
    /// waits until it is confirmed, and closes the connections, for every
    /// clone. Consumers of streams stop at once.
    ///
    /// # Errors
    ///
    /// The first record nobody waited for that could not be delivered, as
    /// for [`Producer::flush`]. The client is closed all the same.
    pub async fn close(&self) -> Result<(), Error> {
        let queues: Vec<_> = lock(&self.inner.queues)
            .take()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|queue| queue.upgrade())
            .collect();
        let groups: Vec<_> = lock(&self.inner.groups)
            .take()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|group| group.upgrade())
            .collect();
        for queue in &queues {
            queue.stop();
        }
        for group in &groups {
            group.stop();
        }
        for queue in queues {
            queue.ended().await;
        }
        for group in groups {
            group.ended().await;
        }
        let producers: Vec<_> = lock(&self.inner.producers)
            .drain(..)
            .filter_map(|producer| producer.upgrade())
            .collect();
        let mut result = Ok(());
        for inner in producers {
            let closed = Producer { inner }.close().await;
            result = result.and(closed);
        }
        self.inner.cluster.close();
        result
    }

    /// Remembers a consumer of a queue, to stop it on close. One that comes
    /// after that is refused.
    pub(crate) fn adopt_queue(&self, queue: &Arc<QueueShared>) -> Result<(), Error> {
        let mut queues = lock(&self.inner.queues);
        let queues = queues.as_mut().ok_or(Error::Closed)?;
        queues.retain(|other| other.strong_count() > 0);
        queues.push(Arc::downgrade(queue));
        Ok(())
    }

    /// As [`adopt_queue`](Self::adopt_queue), for a member of a consumer
    /// group.
    pub(crate) fn adopt_group(&self, group: &Arc<Group>) -> Result<(), Error> {
        let mut groups = lock(&self.inner.groups);
        let groups = groups.as_mut().ok_or(Error::Closed)?;
        groups.retain(|other| other.strong_count() > 0);
        groups.push(Arc::downgrade(group));
        Ok(())
    }

    pub(crate) fn cluster(&self) -> &Arc<Cluster> {
        &self.inner.cluster
    }

    pub(crate) fn layers(&self) -> &Layers {
        &self.inner.layers
    }

    pub(crate) fn budget(&self) -> &Arc<ClientBudget> {
        &self.inner.budget
    }

    /// Remembers a producer, to flush it when the client closes.
    pub(crate) fn keep(&self, producer: &Producer) {
        let mut producers = lock(&self.inner.producers);
        producers.retain(|producer| producer.strong_count() > 0);
        producers.push(Arc::downgrade(&producer.inner));
    }
}

/// One stream, by name.
#[derive(Clone, Debug)]
pub struct Stream {
    client: Client,
    name: String,
}

impl Stream {
    /// Its name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) const fn client(&self) -> &Client {
        &self.client
    }

    /// Publishes a message with the client's options and waits until it is
    /// written.
    ///
    /// Every call for one stream through one client shares a producer. Build
    /// [one of your own](Self::producer) to set its options, or to publish
    /// without waiting for each message.
    ///
    /// ```
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize)]
    /// struct Order { id: u64 }
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let broker = deras_embedded::Broker::start().await?;
    /// # broker.stream("orders").await?;
    /// # let url = &broker.url();
    /// let client = deras::Client::connect(url).await?;
    /// client.stream("orders").publish(&Order { id: 7 }).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`Producer::publish`] and [`ProducerBuilder::build`].
    pub fn publish(
        &self,
        message: impl IntoMessage,
    ) -> impl Future<Output = Result<Receipt, Error>> {
        let message = message.into_message();
        async move {
            let message = message?;
            let cell = Arc::clone(
                lock(&self.client.inner.defaults)
                    .entry(self.name.clone())
                    .or_default(),
            );
            let producer = cell
                .get_or_try_init(|| {
                    ProducerBuilder::new(self.client.clone(), self.name.clone(), None).build()
                })
                .await?;
            producer.publish(message).await
        }
    }

    /// Starts a producer from a preset.
    pub fn producer(&self, preset: Preset) -> ProducerBuilder {
        ProducerBuilder::new(self.client.clone(), self.name.clone(), Some(preset))
    }

    /// Starts a consumer.
    pub fn consumer(&self) -> ConsumerBuilder {
        ConsumerBuilder::new(self.client.clone(), self.name.clone())
    }
}

/// Sets a client's options.
///
/// Later sources win: defaults, the producer's preset, files, `DERAS_*`
/// environment variables, and then what is set here.
///
/// ```
/// use deras::{ByteSize, Client};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # let url = &broker.url();
/// # let dir = tempfile::tempdir()?;
/// # let file = dir.path().join("deras.toml");
/// # std::fs::write(&file, "[producer]\nlinger_ms = 10")?;
/// let client = Client::builder(url) // such as deras://broker-1:7400,broker-2:7400
///     .app_name("billing")
///     .config_file(file) // such as deras.toml
///     .max_in_flight_total(ByteSize::mib(256))
///     .connect()
///     .await?;
/// print!("{}", client.effective_config());
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
#[must_use = "a builder does nothing until `connect`"]
pub struct ClientBuilder {
    layers: Layers,
    environment: bool,
    files: Vec<PathBuf>,
}

impl ClientBuilder {
    fn set(mut self, set: impl FnOnce(&mut Config)) -> Self {
        set(self.layers.code());
        self
    }

    /// Reads options from a TOML file when connecting. A later file wins
    /// over an earlier one.
    pub fn config_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.files.push(path.into());
        self
    }

    /// Takes options the application read itself, such as from a part of its
    /// own configuration file. They rank with files.
    pub fn config(mut self, config: Config) -> Self {
        self.layers.file(None, config);
        self
    }

    /// Whether to read `DERAS_*` environment variables, which it does if not
    /// told otherwise.
    pub const fn environment(mut self, on: bool) -> Self {
        self.environment = on;
        self
    }

    /// Sets `client_id`.
    pub fn client_id(self, id: impl Into<String>) -> Self {
        self.set(|c| c.client_id = Some(id.into()))
    }

    /// Sets `app_name`.
    pub fn app_name(self, name: impl Into<String>) -> Self {
        self.set(|c| c.app_name = Some(name.into()))
    }

    /// Sets `connect_timeout_ms`.
    pub fn connect_timeout(self, timeout: Duration) -> Self {
        self.set(|c| c.connect_timeout_ms = Some(millis(timeout)))
    }

    /// Sets `request_timeout_ms`.
    pub fn request_timeout(self, timeout: Duration) -> Self {
        self.set(|c| c.request_timeout_ms = Some(millis(timeout)))
    }

    /// Sets `reconnect_backoff_min_ms` and `reconnect_backoff_max_ms`.
    pub fn reconnect_backoff(self, min: Duration, max: Duration) -> Self {
        self.set(|c| {
            c.reconnect_backoff_min_ms = Some(millis(min));
            c.reconnect_backoff_max_ms = Some(millis(max));
        })
    }

    /// Sets `metadata_refresh_ms`.
    pub fn metadata_refresh(self, every: Duration) -> Self {
        self.set(|c| c.metadata_refresh_ms = Some(millis(every)))
    }

    /// Sets `max_in_flight_total_bytes`.
    pub fn max_in_flight_total(self, size: ByteSize) -> Self {
        self.set(|c| c.max_in_flight_total_bytes = Some(size.as_u64()))
    }

    /// Sets `tracing`.
    pub fn tracing(self, on: bool) -> Self {
        self.set(|c| c.tracing = Some(on))
    }

    /// Sets what producers of this client start from.
    pub fn configure_producer(self, set: impl FnOnce(&mut ProducerConfig)) -> Self {
        self.set(|c| set(&mut c.producer))
    }

    /// Sets what consumers of this client start from.
    pub fn configure_consumer(self, set: impl FnOnce(&mut ConsumerConfig)) -> Self {
        self.set(|c| set(&mut c.consumer))
    }

    /// Checks the options and connects.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] naming every problem in the options and its fix,
    /// before anything is sent, and why no server could be reached.
    pub async fn connect(mut self) -> Result<Client, Error> {
        for path in std::mem::take(&mut self.files) {
            let config = Config::from_file(&path)?;
            self.layers.file(Some(path), config);
        }
        if self.environment {
            self.layers.environment(Config::from_env()?);
        }
        let settings = self.layers.client()?;
        let budget = Arc::new(ClientBudget::new(settings.max_in_flight_total));
        let cluster = Arc::new(Cluster::new(settings));
        cluster.any().await?;
        Ok(Client {
            inner: Arc::new(Inner {
                cluster,
                effective: self.layers.effective(),
                layers: self.layers,
                budget,
                defaults: Mutex::default(),
                producers: Mutex::default(),
                queues: Mutex::new(Some(Vec::new())),
                groups: Mutex::new(Some(Vec::new())),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use deras_embedded::Broker;

    use super::*;
    use crate::Message;

    #[tokio::test]
    async fn a_client_forgets_producers_that_are_gone() {
        let broker = Broker::start().await.unwrap();
        broker.stream("orders").await.unwrap();
        let client = Client::builder(&broker.url())
            .environment(false)
            .connect()
            .await
            .unwrap();
        let shown = format!("{client:?}");
        let port = broker.address().port().to_string();
        assert!(
            shown.starts_with("Client { servers: ") && shown.contains(&port),
            "{shown}"
        );
        let kept = || lock(&client.inner.producers).len();
        let orders = client.stream("orders");
        let first = orders.producer(Preset::LowLatency).build().await.unwrap();
        assert_eq!(first.stream(), "orders");
        assert_eq!(format!("{first:?}"), "Producer { stream: \"orders\", .. }");
        let second = orders.producer(Preset::LowLatency).build().await.unwrap();
        assert_eq!(kept(), 2);
        second.publish(Message::new("x")).await.unwrap();
        second.close().await.unwrap();
        let gone = Arc::downgrade(&second.inner);
        drop(second);
        while gone.strong_count() > 0 {
            tokio::task::yield_now().await;
        }
        let _third = orders.producer(Preset::LowLatency).build().await.unwrap();
        assert_eq!(kept(), 2, "the second one made room");
    }
}
