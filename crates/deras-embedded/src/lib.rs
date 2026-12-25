// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

#![doc = include_str!("../README.md")]

use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use deras::{Client, ErrorCode, Queue, Stream};
use deras_server::embed::{Embedded, Options};
use tempfile::TempDir;

/// How long open connections get when a broker stops: the clients of a test
/// have what they waited for.
const DRAIN: Duration = Duration::from_secs(1);

/// Why a broker did not start, or did not stop as it should.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the embedded broker {problem}")]
pub struct BrokerError {
    problem: String,
}

impl BrokerError {
    fn start(reason: impl fmt::Display) -> Self {
        Self {
            problem: format!("did not start: {reason}"),
        }
    }
}

type Log = Arc<dyn Fn(&str) + Send + Sync>;

/// A Deras node in this process.
///
/// It serves until it is stopped or dropped. Dropping it waits for its
/// threads, which end within a second.
#[derive(Debug)]
pub struct Broker {
    node: Option<Embedded>,
    settings: Settings,
    address: SocketAddr,
    /// The client [`stream`](Self::stream) and [`queue`](Self::queue) use.
    client: Mutex<Option<Client>>,
}

/// Where a broker keeps its streams.
#[derive(Clone, Debug)]
enum Store {
    Memory,
    Directory(PathBuf),
    /// Removed with the last broker that uses it.
    Temporary(Arc<TempDir>),
}

#[derive(Clone)]
struct Settings {
    store: Store,
    shards: NonZeroUsize,
    listen: SocketAddr,
    /// How far its clock starts ahead of this machine's.
    ahead: Duration,
    log: Option<Log>,
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings")
            .field("store", &self.store)
            .field("shards", &self.shards)
            .field("listen", &self.listen)
            .finish_non_exhaustive()
    }
}

impl Settings {
    fn start(&self) -> Result<Embedded, BrokerError> {
        let mut options = Options::default();
        options.listen = self.listen;
        options.shards = self.shards;
        options.drain_timeout = DRAIN;
        options.ahead = self.ahead;
        options.log.clone_from(&self.log);
        options.data_dir = match &self.store {
            Store::Memory => None,
            Store::Directory(path) => Some(path.clone()),
            Store::Temporary(dir) => Some(dir.path().to_owned()),
        };
        Embedded::start(&options).map_err(BrokerError::start)
    }
}

impl Broker {
    /// Starts a broker with one shard that keeps its streams in memory.
    ///
    /// # Errors
    ///
    /// [`BrokerError`] if this process cannot open sockets or start threads.
    pub async fn start() -> Result<Self, BrokerError> {
        Self::builder().start().await
    }

    /// Sets how the broker runs before it is started.
    pub fn builder() -> BrokerBuilder {
        BrokerBuilder {
            store: Ok(Store::Memory),
            settings: Settings {
                store: Store::Memory,
                shards: NonZeroUsize::MIN,
                listen: SocketAddr::from(([127, 0, 0, 1], 0)),
                ahead: Duration::ZERO,
                log: None,
            },
        }
    }

    /// Where it listens.
    #[must_use]
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// The URL for [`Client::connect`].
    #[must_use]
    pub fn url(&self) -> String {
        format!("deras://{}", self.address)
    }

    /// A new client, connected to it.
    ///
    /// # Errors
    ///
    /// As for [`Client::connect`].
    pub async fn client(&self) -> Result<Client, deras::Error> {
        Client::builder(&self.url())
            .environment(false)
            .connect()
            .await
    }

    /// The stream `name`, created with one partition if it is not there.
    ///
    /// # Errors
    ///
    /// Why the stream could not be created, such as a name that breaks the
    /// rules.
    pub async fn stream(&self, name: &str) -> Result<Stream, deras::Error> {
        let client = self.own_client().await?;
        match client
            .admin()
            .create_stream(name)
            .partitions(1)
            .create()
            .await
        {
            Err(error) if error.code() != Some(ErrorCode::STREAM_EXISTS) => return Err(error),
            Ok(_) | Err(_) => {}
        }
        Ok(client.stream(name))
    }

    /// The queue `name`, created if it is not there, as [`Queue::create`]
    /// does. [`Queue::describe`] says how many of its messages are ready, in
    /// flight or waiting, and [`Queue::dead_letters`] lists those it gave up
    /// on.
    ///
    /// # Errors
    ///
    /// As for [`Queue::create`].
    pub async fn queue(&self, name: &str) -> Result<Queue, deras::Error> {
        let queue = self.own_client().await?.queue(name);
        queue.create().await?;
        Ok(queue)
    }

    /// Moves the broker's clock on by `by`, and waits until it did what that
    /// made due: a message whose lock ran out or whose delay is over can go
    /// out, one past its `ttl` does not, and records past the retention time
    /// of their stream are removed.
    ///
    /// Only the broker's clock moves, and clients stay connected. A message
    /// whose lock runs out goes to the next consumer; one whose own consumer
    /// gets it again while a handler is still at work on it stays with that
    /// handler. Messages are dated by their producer: a `delay`, a `ttl` and
    /// the age of a record count from the time of this machine, so publish
    /// before the clock moves, or give the message a time after
    /// [`now`](Self::now).
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use deras::{Message, Start};
    /// use deras_embedded::Broker;
    ///
    /// # tokio::runtime::Runtime::new()?.block_on(async {
    /// let broker = Broker::start().await?;
    /// let reminders = broker.queue("reminders").await?;
    /// let day = Duration::from_secs(24 * 60 * 60);
    /// let mut consumer = reminders.consumer().build().await?;
    /// reminders.publish(Message::new("renew").delay(day)).await?;
    ///
    /// broker.advance(day).await;
    /// assert_eq!(consumer.recv().await?.value(), b"renew");
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub async fn advance(&self, by: Duration) {
        let Some(node) = &self.node else {
            return;
        };
        let at = node.advance(by);
        while !node.followed(at) && node.is_running() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The time by the broker's clock: that of this machine, and what
    /// [`advance`](Self::advance) added to it.
    #[must_use]
    pub fn now(&self) -> SystemTime {
        let ahead = self.node.as_ref().map(Embedded::ahead);
        let now = SystemTime::now();
        now.checked_add(ahead.unwrap_or_default()).unwrap_or(now)
    }

    async fn own_client(&self) -> Result<Client, deras::Error> {
        let known = self.lock().clone();
        if let Some(client) = known {
            return Ok(client);
        }
        let client = self.client().await?;
        *self.lock() = Some(client.clone());
        Ok(client)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Client>> {
        self.client.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stops the broker and starts it again at the same address, as when a
    /// node restarts: connections end, and what was in memory is gone. Its
    /// clock goes on from where [`advance`](Self::advance) moved it.
    ///
    /// # Errors
    ///
    /// [`BrokerError`] if it did not stop cleanly, or does not start again.
    pub async fn restart(&mut self) -> Result<(), BrokerError> {
        let node = self.node.take();
        if let Some(node) = &node {
            self.settings.ahead = node.ahead();
        }
        let settings = Settings {
            listen: self.address,
            ..self.settings.clone()
        };
        let started = off_the_runtime(move || {
            if let Some(node) = node {
                node.stop().map_err(BrokerError::start)?;
            }
            settings.start()
        });
        self.node = Some(started.await?);
        Ok(())
    }

    /// Finishes the requests under way and stops.
    ///
    /// # Errors
    ///
    /// [`BrokerError`] if a part of the node had failed. Its log says why.
    pub async fn stop(mut self) -> Result<(), BrokerError> {
        let Some(node) = self.node.take() else {
            return Ok(());
        };
        off_the_runtime(move || {
            node.stop().map_err(|reason| BrokerError {
                problem: format!("had failed: {reason}"),
            })
        })
        .await
    }
}

/// Sets how a [`Broker`] runs.
///
/// ```
/// use deras::Message;
/// use deras_embedded::Broker;
///
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// let mut broker = Broker::builder().temp_dir().shards(2).start().await?;
/// broker.stream("orders").await?.publish(Message::new("kept")).await?;
/// broker.restart().await?;
/// let stream = broker.client().await?.admin().describe_stream("orders").await?;
/// assert_eq!(stream.partitions[0].end_offset.get(), 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
#[must_use = "a builder does nothing until `start`"]
pub struct BrokerBuilder {
    store: Result<Store, BrokerError>,
    settings: Settings,
}

impl BrokerBuilder {
    /// Keeps the streams in a temporary directory that is removed with the
    /// broker.
    pub fn temp_dir(mut self) -> Self {
        self.store = tempfile::Builder::new()
            .prefix("deras-embedded-")
            .tempdir()
            .map(|dir| Store::Temporary(Arc::new(dir)))
            .map_err(|e| BrokerError::start(format!("cannot create a temporary directory: {e}")));
        self
    }

    /// Keeps the streams in this directory, and leaves it there.
    pub fn data_dir(mut self, path: impl AsRef<Path>) -> Self {
        self.store = Ok(Store::Directory(path.as_ref().to_owned()));
        self
    }

    /// Runs this many shards, each with a thread; one if not set. More than
    /// one needs a directory.
    pub fn shards(mut self, shards: usize) -> Self {
        self.settings.shards = NonZeroUsize::new(shards).unwrap_or(NonZeroUsize::MIN);
        self
    }

    /// Listens on this address instead of a free port of this machine.
    pub const fn listen(mut self, address: SocketAddr) -> Self {
        self.settings.listen = address;
        self
    }

    /// Calls `f` with every line the broker logs. It logs nothing otherwise.
    pub fn log(mut self, f: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.settings.log = Some(Arc::new(f));
        self
    }

    /// Starts the broker and waits until it serves.
    ///
    /// # Errors
    ///
    /// [`BrokerError`] with the reason and the fix, such as an address in
    /// use.
    pub async fn start(self) -> Result<Broker, BrokerError> {
        let mut settings = self.settings;
        settings.store = self.store?;
        let starting = settings.clone();
        let node = off_the_runtime(move || starting.start()).await?;
        Ok(Broker {
            address: node.address(),
            node: Some(node),
            settings,
            client: Mutex::default(),
        })
    }
}

/// Runs what blocks for a moment where it does not hold up the runtime.
async fn off_the_runtime<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, BrokerError> + Send + 'static,
) -> Result<T, BrokerError> {
    match tokio::task::spawn_blocking(f).await {
        Ok(result) => result,
        Err(e) => Err(BrokerError::start(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn what_is_due_is_done_when_an_advance_returns() {
        let broker = Broker::start().await.unwrap();
        broker.queue("jobs").await.unwrap();
        for _ in 0..20 {
            broker.advance(Duration::from_secs(1)).await;
            let node = broker.node.as_ref().unwrap();
            assert!(node.followed(node.ahead()));
        }
    }
}
