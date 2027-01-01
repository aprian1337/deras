// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The servers as the client knows them: open connections, which shard
//! serves which partition, and how to reach each.
//!
//! One connection serves each shard, opened when first needed. A node's
//! metadata names a port per shard; the client dials it at the host it
//! already reached the node at, since the node may know itself by an address
//! that means nothing here, as in a container. When a shard's own port
//! cannot be reached, requests go over any connection, for the node to
//! forward, and a subscription, which no node forwards, dials the shared
//! port until the system hands it to the right shard (ADR 0014).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use deras_proto::api::{List, Message, MetadataRequest, MetadataResponse};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::route::{HashVersion, Router};
use deras_proto::subject::Pattern;
use deras_proto::{NodeId, PartitionUid, ShardId, StreamUid};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout_at};

use crate::address::Address;
use crate::config::ClientSettings;
use crate::conn::{CallError, Conn, no_answer};
use crate::retry::{Backoff, Budget};
use crate::wire::{self, Refusal};
use crate::{Error, lock};

/// How long a node's own shard ports are left alone after one could not be
/// reached.
const RETRY_DIRECT_AFTER: Duration = Duration::from_mins(1);
/// Tries at the shared port per shard of the node, looking for one shard.
/// The system picks the shard at random, and nobody starts again for a search
/// that comes back empty: with 32, that is less than one in 10^13.
const HUNTS_PER_SHARD: usize = 32;
/// Connections in a row to one other shard after which the shared port is
/// taken to lead nowhere else. Some systems, macOS among them, give every
/// connection to one shard, and a search there would only use up the ports
/// that the system has for connections.
const ALL_TO_ONE: usize = 32;

/// One partition of a stream and where it is served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartitionRoute {
    pub(crate) uid: PartitionUid,
    pub(crate) index: u32,
    pub(crate) leader: NodeId,
    pub(crate) shard: ShardId,
}

/// What the client knows of a stream.
#[derive(Debug)]
pub(crate) struct StreamRoute {
    pub(crate) uid: StreamUid,
    pub(crate) name: String,
    pub(crate) patterns: Vec<Pattern>,
    /// In index order: partition `i` is at `i`.
    pub(crate) partitions: Vec<PartitionRoute>,
    pub(crate) router: Router<Box<[u64]>>,
    pub(crate) fetched: Instant,
    /// Counts what was fetched for this client, to tell newer from older.
    pub(crate) generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeRoute {
    host: String,
    port: u16,
    shard_ports: Vec<u16>,
}

/// The connection to one shard, and the state of opening one.
#[derive(Default)]
struct Slot {
    conns: Mutex<Vec<Arc<Conn>>>,
    /// Held while dialing, so that one dial serves everyone who waits.
    dialing: tokio::sync::Mutex<Dialing>,
    /// Failed dials so far, to tell that one ended while waiting its turn.
    failures: AtomicU64,
}

#[derive(Default)]
struct Dialing {
    backoff: Option<Backoff>,
    not_before: Option<Instant>,
    last: Option<Error>,
}

#[derive(Default)]
struct State {
    slots: HashMap<(NodeId, ShardId), Arc<Slot>>,
    nodes: HashMap<NodeId, NodeRoute>,
    /// Where the client itself reached a node.
    reached: HashMap<NodeId, Address>,
    /// Nodes whose shard ports could not be reached, and until when to
    /// leave them alone.
    indirect: HashMap<NodeId, Instant>,
    streams: HashMap<String, Arc<StreamRoute>>,
    /// What was learned up to this generation may name addresses that are
    /// no longer right: a node could not be reached where it said it is.
    doubted: u64,
}

/// The client's view of its servers.
pub(crate) struct Cluster {
    pub(crate) settings: ClientSettings,
    pub(crate) budget: Budget,
    state: Mutex<State>,
    /// The connection to whichever node answers.
    entry: Arc<Slot>,
    refreshing: tokio::sync::Mutex<()>,
    generations: AtomicU64,
    closed: AtomicBool,
    closing: Notify,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("servers", &self.settings.servers)
            .finish_non_exhaustive()
    }
}

/// How a request went, for whoever decides on retrying it.
#[derive(Clone, Debug)]
pub(crate) enum Failure {
    /// The server refused it.
    Refused(Refusal),
    /// It has no answer.
    Call(CallError),
}

impl Failure {
    /// How long to wait at least before trying again, or `None` if that
    /// cannot help.
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Refused(refusal) => match refusal.code.class() {
                Some(ErrorClass::Retryable | ErrorClass::RefreshAndRetry) => Some(Duration::ZERO),
                Some(ErrorClass::Throttled) => {
                    let ms = refusal.retry_after_ms.unwrap_or_default();
                    Some(Duration::from_millis(ms.into()))
                }
                _ => None,
            },
            Self::Call(CallError::NotSent(error) | CallError::NoAnswer(error)) => {
                error.is_retryable().then_some(Duration::ZERO)
            }
        }
    }

    fn into_error(self, api: &'static str) -> Error {
        match self {
            Self::Refused(refusal) => refusal.into_error(api),
            Self::Call(call) => call.into_error(),
        }
    }
}

impl Cluster {
    pub(crate) fn new(settings: ClientSettings) -> Self {
        Self {
            settings,
            budget: Budget::new(),
            state: Mutex::default(),
            entry: Arc::default(),
            refreshing: tokio::sync::Mutex::default(),
            generations: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            closing: Notify::new(),
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Resolves once the client is closed.
    pub(crate) async fn closed(&self) {
        let notified = self.closing.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_closed() {
            notified.await;
        }
    }

    /// Closes every connection. Nothing connects again.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.closing.notify_waiters();
        let slots: Vec<_> = lock(&self.state)
            .slots
            .drain()
            .map(|(_, slot)| slot)
            .collect();
        for slot in slots.iter().chain([&self.entry]) {
            for conn in lock(&slot.conns).drain(..) {
                conn.close();
            }
        }
    }

    // --- Connections ---

    /// A connection to any node, for requests that any shard takes.
    pub(crate) async fn any(&self) -> Result<Arc<Conn>, Error> {
        self.through(&self.entry, open, async || self.dial_entry().await)
            .await
    }

    /// A connection for requests to `partition`: to its shard where that
    /// can be reached, or else to any, whose shard forwards them.
    pub(crate) async fn to_partition(
        &self,
        partition: &PartitionRoute,
    ) -> Result<Arc<Conn>, Error> {
        let key = (partition.leader, partition.shard);
        let slot = self.slot(key);
        if let Some(conn) = pick(&slot, open) {
            return Ok(conn);
        }
        if self.is_indirect(key.0) {
            return self.any().await;
        }
        match self
            .through(&slot, open, async || self.dial_direct(key).await)
            .await
        {
            Ok(conn) => Ok(conn),
            Err(Error::Closed) => Err(Error::Closed),
            Err(_) => self.any().await,
        }
    }

    /// A connection to the shard that serves `partition`, with room for a
    /// subscription.
    pub(crate) async fn to_shard_of(&self, partition: &PartitionRoute) -> Result<Arc<Conn>, Error> {
        let key = (partition.leader, partition.shard);
        let slot = self.slot(key);
        let fits = |conn: &Conn| conn.is_open() && conn.takes_subscription();
        self.through(&slot, fits, async || {
            if !self.is_indirect(key.0) {
                match self.dial_direct(key).await {
                    Ok(conn) => return Ok(conn),
                    Err(Error::Closed) => return Err(Error::Closed),
                    Err(error) => {
                        tracing::debug!(%error, "no direct way to the shard; trying the shared port");
                    }
                }
            }
            self.hunt(key).await
        })
        .await
    }

    /// A connection to the shard that serves a partition of `stream`, for a
    /// request `api` that no other shard takes, and the generation of the
    /// knowledge that led there. Knowledge up to `stale` was found wrong.
    pub(crate) async fn to_served(
        &self,
        stream: &str,
        (uid, partition): (StreamUid, PartitionUid),
        stale: u64,
        api: &'static str,
    ) -> Result<(Arc<Conn>, u64), Error> {
        let route = if stale == 0 {
            self.stream(stream).await?
        } else {
            self.refresh(stream, stale).await?
        };
        let find = |route: &StreamRoute| {
            let mut partitions = route.partitions.iter();
            partitions
                .find(|other| other.uid == partition)
                .filter(|_| route.uid == uid)
                .copied()
                .ok_or_else(|| Error::Server {
                    api,
                    code: ErrorCode::UNKNOWN_STREAM,
                    message: format!("stream {stream} was deleted, and another has its name now"),
                })
        };
        match self.to_shard_of(&find(&route)?).await {
            Ok(conn) => Ok((conn, route.generation)),
            Err(error) => {
                // The node may have started again with other ports. Failing to
                // reach it makes the client ask, so look once at the answer.
                let newer = self.stream(stream).await?;
                if newer.generation == route.generation {
                    return Err(error);
                }
                let conn = self.to_shard_of(&find(&newer)?).await?;
                Ok((conn, newer.generation))
            }
        }
    }

    fn slot(&self, key: (NodeId, ShardId)) -> Arc<Slot> {
        Arc::clone(lock(&self.state).slots.entry(key).or_default())
    }

    fn is_indirect(&self, node: NodeId) -> bool {
        lock(&self.state)
            .indirect
            .get(&node)
            .is_some_and(|until| !until.duration_since(Instant::now()).is_zero())
    }

    /// A connection of `slot` that `fits`, or the one `dial` opens. Dials of
    /// one slot take turns, spaced by the reconnect backoff, and everyone
    /// waiting for one shares how it ends.
    async fn through(
        &self,
        slot: &Slot,
        fits: impl Fn(&Conn) -> bool,
        dial: impl AsyncFnOnce() -> Result<Arc<Conn>, Error>,
    ) -> Result<Arc<Conn>, Error> {
        if let Some(conn) = pick(slot, &fits) {
            return Ok(conn);
        }
        let seen = slot.failures.load(Ordering::Acquire);
        let mut dialing = slot.dialing.lock().await;
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if let Some(conn) = pick(slot, &fits) {
            return Ok(conn);
        }
        if slot.failures.load(Ordering::Acquire) != seen
            && let Some(error) = &dialing.last
        {
            return Err(error.clone());
        }
        if let Some(at) = dialing.not_before {
            tokio::select! {
                () = tokio::time::sleep_until(at) => {}
                () = self.closed() => return Err(Error::Closed),
            }
        }
        let dialed = tokio::select! {
            dialed = dial() => dialed,
            () = self.closed() => Err(Error::Closed),
        };
        match dialed {
            Ok(conn) => {
                *dialing = Dialing::default();
                self.keep(slot, &conn);
                Ok(conn)
            }
            Err(error) => {
                let backoff = dialing
                    .backoff
                    .get_or_insert_with(|| Backoff::new(self.settings.reconnect_backoff));
                let delay = backoff.next(None);
                dialing.not_before = Some(Instant::now() + delay);
                dialing.last = Some(error.clone());
                slot.failures.fetch_add(1, Ordering::AcqRel);
                Err(error)
            }
        }
    }

    /// Keeps `conn` in `slot`, and in the slot of its shard if that has
    /// none: a connection made to reach any node also serves its own shard.
    fn keep(&self, slot: &Slot, conn: &Arc<Conn>) {
        let add = |slot: &Slot, only_if_empty: bool| {
            let mut conns = lock(&slot.conns);
            conns.retain(|other| other.is_open());
            if !only_if_empty || conns.is_empty() {
                conns.push(Arc::clone(conn));
            }
        };
        let greeting = conn.greeting();
        let own = {
            let mut state = lock(&self.state);
            state
                .reached
                .entry(greeting.node)
                .or_insert_with(|| conn.dialed.clone());
            Arc::clone(
                state
                    .slots
                    .entry((greeting.node, greeting.shard))
                    .or_default(),
            )
        };
        add(slot, false);
        if !std::ptr::eq(slot, Arc::as_ptr(&own)) {
            add(&own, true);
        }
        // Closed while this one was being opened: it closes too.
        if self.is_closed() {
            conn.close();
        }
    }

    /// Dials the configured servers and the nodes they told of, one after
    /// the other from a random one, until one answers.
    async fn dial_entry(&self) -> Result<Arc<Conn>, Error> {
        let mut addresses = self.settings.servers.clone();
        let first = fastrand::usize(..addresses.len().max(1));
        addresses.rotate_left(first);
        let known: Vec<_> = lock(&self.state).reached.values().cloned().collect();
        for address in known {
            if !addresses.contains(&address) {
                addresses.push(address);
            }
        }
        let mut last = Error::Closed;
        for address in &addresses {
            match Conn::open(address, &self.settings).await {
                Ok(conn) => return Ok(conn),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    /// Where to dial `node`: its shared port, and the port of `shard`.
    fn addresses(&self, (node, shard): (NodeId, ShardId)) -> Result<(Address, Address), Error> {
        let state = lock(&self.state);
        let route = state.nodes.get(&node).ok_or_else(|| Error::Protocol {
            address: node.to_string(),
            message: "it leads a partition, but no server gave its address".into(),
        })?;
        let (host, port) = match state.reached.get(&node) {
            Some(dialed) => (dialed.host.clone(), dialed.port),
            None => (route.host.clone(), route.port),
        };
        let any = Address { host, port };
        let own = route
            .shard_ports
            .get(usize::from(shard.get()))
            .map_or_else(|| any.clone(), |&port| any.with_port(port));
        Ok((any, own))
    }

    /// Dials a shard at its own port.
    async fn dial_direct(&self, key: (NodeId, ShardId)) -> Result<Arc<Conn>, Error> {
        let (_, own) = self.addresses(key)?;
        // A port that is filtered rather than closed never answers; do not
        // spend the whole timeout on it, since there is another way.
        let mut settings = self.settings.clone();
        settings.connect_timeout /= 4;
        let result = match Conn::open(&own, &settings).await {
            Ok(conn) if at_shard(&conn, key) => return Ok(conn),
            Ok(conn) => {
                let greeting = conn.greeting();
                Err(Error::Protocol {
                    address: own.to_string(),
                    message: format!(
                        "node {} shard {} answered at the address of node {} shard {}",
                        greeting.node, greeting.shard, key.0, key.1
                    ),
                })
            }
            Err(error) => Err(error),
        };
        // The node may have started again somewhere else.
        let newest = self.newest();
        lock(&self.state).doubted = newest;
        // Only when the node itself can be reached is its port the problem,
        // and only if it still is its port: others may have asked meanwhile.
        let current = self.addresses(key).is_ok_and(|(_, now)| now == own);
        if current && pick(&self.entry, open).is_some() {
            lock(&self.state)
                .indirect
                .insert(key.0, Instant::now() + RETRY_DIRECT_AFTER);
        }
        result
    }

    /// Dials a node's shared port until the system hands the connection to
    /// the shard wanted. Connections to other shards that have none are
    /// kept for them. A search that fails leaves only the shard's own port,
    /// so that is tried again next, however lately it failed.
    async fn hunt(&self, key: (NodeId, ShardId)) -> Result<Arc<Conn>, Error> {
        let (any, _) = self.addresses(key)?;
        let shards = lock(&self.state)
            .nodes
            .get(&key.0)
            .map_or(1, |node| node.shard_ports.len().max(1));
        let deadline = Instant::now() + self.settings.connect_timeout;
        let (mut last, mut in_a_row) = (None, 0);
        for _ in 0..shards.saturating_mul(HUNTS_PER_SHARD) {
            let conn = match timeout_at(deadline, Conn::open(&any, &self.settings)).await {
                Ok(conn) => conn?,
                // One shard may be slow to answer, for which there is time
                // to try again.
                Err(_) => return Err(no_answer(&any, self.settings.connect_timeout)),
            };
            if at_shard(&conn, key) {
                return Ok(conn);
            }
            let at = (conn.greeting().node, conn.greeting().shard);
            in_a_row = if last == Some(at) { in_a_row + 1 } else { 1 };
            last = Some(at);
            let other = self.slot(at);
            let mut conns = lock(&other.conns);
            if !conns.iter().any(|conn| conn.is_open()) {
                conns.push(conn);
            }
            if in_a_row == ALL_TO_ONE {
                break;
            }
        }
        lock(&self.state).indirect.remove(&key.0);
        Err(Error::Protocol {
            address: any.to_string(),
            message: match last {
                Some((node, shard)) => format!(
                    "node {} shard {} serves the partition, but its own port cannot be reached \
                     and the shared port only led elsewhere, last to node {node} shard {shard}; \
                     make the shard ports reachable, or run the node with one shard",
                    key.0, key.1
                ),
                None => "the shared port did not answer".into(),
            },
        })
    }

    // --- Requests ---

    /// Sends a request any shard takes and reads its answer, trying again
    /// within the request timeout while that can help. Only for requests
    /// that are safe to repeat.
    pub(crate) async fn request<'m, T>(
        &self,
        api: &'static str,
        message: &impl Message<'m>,
        read: impl Fn(&[u8]) -> Result<Result<T, Refusal>, String>,
    ) -> Result<T, Error> {
        let limit = self.settings.request_timeout;
        let deadline = Instant::now() + limit;
        let mut backoff = Backoff::new(self.settings.reconnect_backoff);
        // Why the attempt before this one failed says more than that the
        // time is up.
        let mut last: Option<Failure> = None;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let failure = match timeout_at(deadline, self.attempt(api, message, &read, left)).await
            {
                Ok(Ok(value)) => {
                    self.budget.earn();
                    return Ok(value);
                }
                Ok(Err(Failure::Call(CallError::NoAnswer(Error::Timeout { .. })))) | Err(_) => {
                    let late = Error::Timeout {
                        what: api,
                        after: limit,
                    };
                    return Err(last.map_or(late, |failure| failure.into_error(api)));
                }
                Ok(Err(failure)) => failure,
            };
            let Some(at_least) = failure.retry_after() else {
                return Err(failure.into_error(api));
            };
            let delay = backoff.next(Some(at_least));
            if Instant::now() + delay >= deadline || self.budget.spend().is_err() {
                return Err(failure.into_error(api));
            }
            last = Some(failure);
            tokio::select! {
                () = sleep(delay) => {}
                () = self.closed() => return Err(Error::Closed),
            }
        }
    }

    async fn attempt<'m, T>(
        &self,
        api: &'static str,
        message: &impl Message<'m>,
        read: &impl Fn(&[u8]) -> Result<Result<T, Refusal>, String>,
        limit: Duration,
    ) -> Result<T, Failure> {
        let not_sent = |error| Failure::Call(CallError::NotSent(error));
        let conn = self.any().await.map_err(not_sent)?;
        let answer = conn
            .call(message, api, limit)
            .await
            .map_err(Failure::Call)?;
        match read(&answer.meta) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(refusal)) => Err(Failure::Refused(refusal)),
            Err(message) => Err(not_sent(Error::Protocol {
                address: conn.address().to_owned(),
                message,
            })),
        }
    }

    // --- Metadata ---

    /// What the client knows of stream `name`, asked again if it is old.
    pub(crate) async fn stream(&self, name: &str) -> Result<Arc<StreamRoute>, Error> {
        let (known, doubted) = {
            let state = lock(&self.state);
            (state.streams.get(name).cloned(), state.doubted)
        };
        let fresh = |route: &StreamRoute| {
            let old = route.fetched.elapsed() >= self.settings.metadata_refresh;
            route.generation > doubted && !old
        };
        match known {
            Some(route) if fresh(&route) => Ok(route),
            Some(route) => match self.refresh(name, route.generation).await {
                // Better old than nothing: a wrong route is corrected by
                // the server's answer.
                Err(error) if error.is_retryable() => Ok(route),
                fresh => fresh,
            },
            None => self.refresh(name, 0).await,
        }
    }

    /// What the client knows of stream `name`, newer than `generation`.
    /// Callers that found the same knowledge wrong share one request.
    pub(crate) async fn refresh(
        &self,
        name: &str,
        generation: u64,
    ) -> Result<Arc<StreamRoute>, Error> {
        let newer = || {
            lock(&self.state)
                .streams
                .get(name)
                .filter(|route| route.generation > generation)
                .cloned()
        };
        if let Some(route) = newer() {
            return Ok(route);
        }
        let _turn = self.refreshing.lock().await;
        if let Some(route) = newer() {
            return Ok(route);
        }
        let names = [name];
        let request = MetadataRequest::new(List::new(&names), 0, None);
        let fetched = self.request("Metadata", &request, read_metadata).await?;
        let (nodes, streams) = fetched;
        let Some(stream) = streams.into_iter().find(|stream| stream.name == name) else {
            return Err(unknown_stream(name));
        };
        let route = Arc::new(StreamRoute {
            generation: self.generations.fetch_add(1, Ordering::Relaxed) + 1,
            fetched: Instant::now(),
            uid: stream.uid,
            name: stream.name,
            patterns: stream.patterns,
            partitions: stream.partitions,
            router: stream.router,
        });
        let mut state = lock(&self.state);
        for (id, node) in nodes {
            // Its new ports may well be reached where the old ones were not.
            if state.nodes.get(&id) != Some(&node) {
                state.indirect.remove(&id);
            }
            state.nodes.insert(id, node);
        }
        state.streams.insert(name.to_owned(), Arc::clone(&route));
        Ok(route)
    }

    /// The newest generation of any stream, to tell cheaply that nothing
    /// changed.
    pub(crate) fn newest(&self) -> u64 {
        self.generations.load(Ordering::Acquire)
    }

    /// What the client knows of stream `name`, however old.
    pub(crate) fn known(&self, name: &str) -> Option<Arc<StreamRoute>> {
        lock(&self.state).streams.get(name).cloned()
    }

    /// Forgets a stream that was changed or deleted through this client.
    pub(crate) fn forget(&self, name: &str) {
        lock(&self.state).streams.remove(name);
    }
}

fn unknown_stream(name: &str) -> Error {
    Error::Server {
        api: "Metadata",
        code: ErrorCode::UNKNOWN_STREAM,
        message: format!("there is no stream {name}; create it first"),
    }
}

fn open(conn: &Conn) -> bool {
    conn.is_open()
}

fn at_shard(conn: &Conn, key: (NodeId, ShardId)) -> bool {
    (conn.greeting().node, conn.greeting().shard) == key
}

fn pick(slot: &Slot, fits: impl Fn(&Conn) -> bool) -> Option<Arc<Conn>> {
    lock(&slot.conns).iter().find(|conn| fits(conn)).cloned()
}

/// A stream as `Metadata` describes it, checked.
pub(crate) struct Fetched {
    uid: StreamUid,
    name: String,
    patterns: Vec<Pattern>,
    partitions: Vec<PartitionRoute>,
    router: Router<Box<[u64]>>,
}

pub(crate) type Metadata = (HashMap<NodeId, NodeRoute>, Vec<Fetched>);

/// Reads a `Metadata` response into what the client keeps.
pub(crate) fn read_metadata(meta: &[u8]) -> Result<Result<Metadata, Refusal>, String> {
    let response = match wire::response::<MetadataResponse<'_>>(meta)? {
        Ok(response) => response,
        Err(refusal) => return Ok(Err(refusal)),
    };
    if let Some(refusal) = Refusal::from_status(&response.status) {
        return Ok(Err(refusal));
    }
    let nodes = response
        .nodes
        .iter()
        .map(|node| {
            let route = NodeRoute {
                host: node.host.to_owned(),
                port: node.port,
                shard_ports: node.shard_ports.iter().collect(),
            };
            (node.node_id, route)
        })
        .collect();
    let mut streams = Vec::new();
    for stream in response.streams.iter().filter(|s| s.error_code.is_ok()) {
        let patterns = stream
            .subjects
            .iter()
            .map(|text| Pattern::new(text).map_err(|e| format!("a stream captures `{text}`: {e}")))
            .collect::<Result<_, _>>()?;
        let mut partitions = Vec::with_capacity(stream.partitions.len());
        let mut starts = Vec::with_capacity(stream.partitions.len());
        for (index, partition) in (0..).zip(stream.partitions.iter()) {
            if partition.index != index {
                return Err(format!(
                    "partition {} of stream {} is listed at {index}",
                    partition.index, stream.name
                ));
            }
            starts.push(partition.hash_first);
            partitions.push(PartitionRoute {
                uid: partition.partition_uid,
                index,
                leader: partition.leader,
                shard: partition.shard,
            });
        }
        let router = Router::new(HashVersion::CURRENT, &starts)
            .map_err(|e| format!("the partitions of stream {} are wrong: {e}", stream.name))?
            .into_owned();
        streams.push(Fetched {
            uid: stream.stream_uid,
            name: stream.name.to_owned(),
            patterns,
            partitions,
            router,
        });
    }
    Ok(Ok((nodes, streams)))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use deras_embedded::Broker;
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::{Client, Message};

    fn refused(code: ErrorCode, after: Option<u32>) -> Failure {
        Failure::Refused(Refusal::new(code, None, after))
    }

    #[test]
    fn a_request_is_tried_again_when_that_can_help_and_not_too_soon() {
        let now = Some(Duration::ZERO);
        let ms = |ms| Some(Duration::from_millis(ms));
        let lost = |call: fn(Error) -> CallError, error| Failure::Call(call(error));
        for (failure, after) in [
            (refused(ErrorCode::STORAGE_ERROR, None), now),
            (refused(ErrorCode::NOT_LEADER, Some(70)), now),
            (refused(ErrorCode::SERVER_BUSY, Some(70)), ms(70)),
            (refused(ErrorCode::SERVER_BUSY, None), now),
            (refused(ErrorCode::UNKNOWN_STREAM, None), None),
            (refused(ErrorCode::new(999), None), None),
            (
                lost(
                    CallError::NoAnswer,
                    Error::ConnectionLost {
                        address: "a:1".into(),
                        reason: "reset".into(),
                    },
                ),
                now,
            ),
            (lost(CallError::NotSent, Error::Closed), None),
        ] {
            assert_eq!(failure.retry_after(), after, "{failure:?}");
        }
    }

    /// A partition is asked for at the port of its shard while that can be
    /// reached, and through the shared port for a while after it could not.
    #[cfg(target_os = "linux")] // Elsewhere, one shard takes the shared port.
    #[tokio::test]
    async fn a_shard_is_reached_directly_unless_that_failed_lately() {
        let broker = Broker::builder()
            .temp_dir()
            .shards(4)
            .start()
            .await
            .unwrap();
        let shared = broker.address().port();
        let connect = async || {
            Client::builder(&broker.url())
                .environment(false)
                .connect()
                .await
                .unwrap()
        };
        let client = connect().await;
        client
            .admin()
            .create_stream("orders")
            .partitions(8)
            .create()
            .await
            .unwrap();
        let shown = format!("{:?}", client.cluster());
        assert!(shown.contains(&shared.to_string()), "{shown}");

        for indirect in [false, true] {
            let client = connect().await;
            let cluster = client.cluster();
            let route = cluster.stream("orders").await.unwrap();
            let entry = cluster.any().await.unwrap();
            let own = (entry.greeting().node, entry.greeting().shard);
            // The entry connection serves its own shard, so take others.
            let others: Vec<_> = route
                .partitions
                .iter()
                .filter(|partition| (partition.leader, partition.shard) != own)
                .collect();
            assert_ne!(others, [] as [&PartitionRoute; 0]);
            if indirect {
                let until = Instant::now() + RETRY_DIRECT_AFTER;
                lock(&cluster.state).indirect.insert(own.0, until);
            }
            assert_eq!(cluster.is_indirect(own.0), indirect);
            for partition in others {
                let key = (partition.leader, partition.shard);
                let conn = cluster.to_shard_of(partition).await.unwrap();
                assert!(at_shard(&conn, key));
                assert_eq!(conn.dialed.port == shared, indirect);
                let conn = cluster.to_partition(partition).await.unwrap();
                assert!(at_shard(&conn, key), "it is open already");
            }
            if indirect {
                lock(&cluster.state).indirect.insert(own.0, Instant::now());
                assert!(!cluster.is_indirect(own.0), "the time is up");
            }
            client.close().await.unwrap();
        }
    }

    async fn one_broker() -> (Broker, ClientSettings) {
        let broker = Broker::start().await.unwrap();
        let client = Client::builder(&broker.url())
            .environment(false)
            .connect()
            .await
            .unwrap();
        let settings = client.cluster().settings.clone();
        (broker, settings)
    }

    fn at(address: std::net::SocketAddr) -> Address {
        Address {
            host: address.ip().to_string(),
            port: address.port(),
        }
    }

    /// An address where nothing listens.
    fn nobody() -> Address {
        let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        at(gone.local_addr().unwrap())
    }

    #[tokio::test]
    async fn a_connection_is_kept_for_its_own_shard_too() {
        let (broker, settings) = one_broker().await;
        let cluster = Cluster::new(settings);
        let count = |slot: &Slot| lock(&slot.conns).len();
        let open = async || {
            Conn::open(&at(broker.address()), &cluster.settings)
                .await
                .unwrap()
        };
        let (first, second) = (open().await, open().await);
        let own = cluster.slot((first.greeting().node, first.greeting().shard));
        cluster.keep(&cluster.entry, &first);
        assert_eq!((count(&cluster.entry), count(&own)), (1, 1));
        cluster.keep(&cluster.entry, &second);
        assert_eq!((count(&cluster.entry), count(&own)), (2, 1));
        cluster.keep(&own, &second);
        assert_eq!((count(&cluster.entry), count(&own)), (2, 2));
        first.close();
        cluster.keep(&own, &open().await);
        assert_eq!(count(&own), 2, "the closed one is gone");
        cluster.close();
        let late = open().await;
        cluster.keep(&cluster.entry, &late);
        assert!(!late.is_open(), "it came after the client closed");
    }

    /// Clients spread over the servers they are given, and know the ones
    /// those told of.
    #[tokio::test]
    async fn any_server_that_answers_will_do() {
        let (one, settings) = one_broker().await;
        let (two, _) = one_broker().await;
        let reach = async |servers: Vec<Address>, told: Option<Address>| {
            let mut settings = settings.clone();
            settings.servers = servers;
            let cluster = Cluster::new(settings);
            lock(&cluster.state)
                .reached
                .extend(told.map(|address| (NodeId::new(7), address)));
            let conn = cluster.dial_entry().await.unwrap();
            conn.dialed.port
        };
        let both = vec![at(one.address()), at(two.address())];
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..64 {
            seen.insert(reach(both.clone(), None).await);
        }
        assert_eq!(seen.len(), 2);
        let told = Some(at(two.address()));
        assert_eq!(reach(vec![nobody()], told).await, two.address().port());
    }

    /// A client whose requests keep failing stops repeating them long before
    /// their time is up: it has spent its retries.
    #[tokio::test]
    async fn a_client_out_of_retries_gives_up_at_once() {
        let (_, mut settings) = one_broker().await;
        settings.servers = vec![nobody()];
        settings.request_timeout = Duration::from_mins(10);
        let cluster = Cluster::new(settings);
        while cluster.budget.spend().is_ok() {}
        let ended = tokio::time::timeout(Duration::from_secs(20), cluster.stream("orders"));
        let error = ended.await.unwrap().unwrap_err();
        assert!(matches!(error, Error::Connect { .. }), "{error}");
    }

    #[tokio::test]
    async fn a_request_waits_for_a_node_that_restarts_and_no_longer_than_its_time() {
        let mut broker = Broker::builder().temp_dir().start().await.unwrap();
        broker.stream("orders").await.unwrap();
        let (_, mut settings) = one_broker().await;
        settings.servers = vec![at(broker.address())];
        settings.reconnect_backoff = (Duration::from_millis(1), Duration::from_millis(20));
        let cluster = Cluster::new(settings.clone());
        cluster.any().await.unwrap();
        let (restarted, route) = tokio::join!(broker.restart(), cluster.stream("orders"));
        restarted.unwrap();
        route.unwrap();

        settings.servers = vec![nobody()];
        settings.request_timeout = Duration::from_millis(200);
        settings.reconnect_backoff = (Duration::from_hours(9), Duration::from_hours(9));
        let cluster = Cluster::new(settings);
        let ended = tokio::time::timeout(Duration::from_secs(20), cluster.stream("orders"));
        let error = ended.await.unwrap().unwrap_err();
        assert!(matches!(error, Error::Connect { .. }), "{error}");
    }

    #[tokio::test]
    async fn a_stream_is_looked_up_again_when_what_is_known_is_old_or_doubted() {
        let (broker, mut settings) = one_broker().await;
        broker.stream("orders").await.unwrap();
        settings.metadata_refresh = Duration::from_millis(200);
        let cluster = Cluster::new(settings);
        let look = async || cluster.stream("orders").await.unwrap().generation;
        assert_eq!((look().await, look().await), (1, 1));
        lock(&cluster.state).doubted = 1;
        assert_eq!((look().await, look().await), (2, 2));
        tokio::time::sleep(Duration::from_millis(210)).await;
        assert_eq!(look().await, 3);
        let again = cluster.refresh("orders", 2).await.unwrap();
        assert_eq!(again.generation, 3, "that is newer than 2 already");

        // A stream that is gone is an error, and a server that is gone not
        // yet: what is known may still be right.
        let admin = broker.client().await.unwrap().admin();
        admin.delete_stream("orders").await.unwrap();
        lock(&cluster.state).doubted = 3;
        let error = cluster.stream("orders").await.unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::UNKNOWN_STREAM));
        drop(broker);
        while cluster.budget.spend().is_ok() {}
        assert_eq!(look().await, 3);
    }

    /// After a server could not be reached, the next attempt waits, and
    /// whoever waited for the first shares its answer.
    #[tokio::test]
    async fn dials_that_fail_are_spaced() {
        let (_, mut settings) = one_broker().await;
        settings.servers = vec![nobody()];
        settings.reconnect_backoff = (Duration::from_hours(1), Duration::from_hours(1));
        let cluster = Cluster::new(settings);
        let before = Instant::now();
        let (first, second) = tokio::join!(cluster.any(), cluster.any());
        for ended in [first, second] {
            assert!(matches!(ended, Err(Error::Connect { .. })), "{ended:?}");
        }
        let not_before = cluster.entry.dialing.lock().await.not_before;
        assert!(not_before.unwrap() > before);
        let (third, ()) = tokio::join!(cluster.any(), async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cluster.close();
        });
        assert!(matches!(third, Err(Error::Closed)), "{third:?}");
    }

    /// A node that started again has other ports, which are tried even if
    /// the old ones could not be reached.
    #[tokio::test]
    async fn new_ports_are_tried_at_once() {
        let broker = Broker::builder()
            .temp_dir()
            .shards(2)
            .start()
            .await
            .unwrap();
        let client = Client::builder(&broker.url())
            .environment(false)
            .connect()
            .await
            .unwrap();
        let create = client.admin().create_stream("orders");
        create.create().await.unwrap();
        let cluster = client.cluster();
        let route = cluster.stream("orders").await.unwrap();
        let node = route.partitions[0].leader;
        let until = Instant::now() + RETRY_DIRECT_AFTER;
        let failed = || _ = lock(&cluster.state).indirect.insert(node, until);
        failed();
        let route = cluster.refresh("orders", route.generation).await.unwrap();
        assert!(cluster.is_indirect(node), "the same ports");
        lock(&cluster.state)
            .nodes
            .get_mut(&node)
            .unwrap()
            .shard_ports
            .reverse();
        cluster.refresh("orders", route.generation).await.unwrap();
        assert!(!cluster.is_indirect(node));
        client.close().await.unwrap();
    }

    /// Stands for the shared port of a node, and leads where a test says.
    struct SharedPort {
        url: String,
        /// The ports that the next connections are led to. The last one
        /// stays.
        leads: Arc<Mutex<Vec<u16>>>,
        taken: Arc<AtomicUsize>,
    }

    impl SharedPort {
        async fn before(broker: &Broker) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("deras://{}", listener.local_addr().unwrap());
            let leads = Arc::new(Mutex::new(vec![broker.address().port()]));
            let taken = Arc::new(AtomicUsize::new(0));
            let (led, count) = (Arc::clone(&leads), Arc::clone(&taken));
            tokio::spawn(async move {
                while let Ok((mut client, _)) = listener.accept().await {
                    count.fetch_add(1, Ordering::Relaxed);
                    let port = {
                        let mut ports = lock(&led);
                        let last = ports.len() == 1;
                        if last { ports[0] } else { ports.remove(0) }
                    };
                    let mut node = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                    tokio::spawn(async move {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut node).await;
                    });
                }
            });
            Self { url, leads, taken }
        }
    }

    /// However often the shared port leads to the other shard, the search
    /// goes on.
    #[tokio::test]
    async fn a_search_outlasts_a_run_of_bad_luck() {
        let broker = Broker::builder()
            .temp_dir()
            .shards(2)
            .start()
            .await
            .unwrap();
        let shared = SharedPort::before(&broker).await;
        let client = Client::builder(&shared.url)
            .environment(false)
            .connect()
            .await
            .unwrap();
        let create = client.admin().create_stream("orders").partitions(8);
        create.create().await.unwrap();
        let cluster = client.cluster();
        let route = cluster.stream("orders").await.unwrap();
        let wanted = route.partitions.iter().find(|p| p.shard == ShardId::new(1));
        let wanted = wanted.unwrap();
        let own = lock(&cluster.state).nodes[&wanted.leader]
            .shard_ports
            .clone();
        *lock(&shared.leads) = [vec![own[0]; ALL_TO_ONE - 1], vec![own[1]]].concat();
        lock(&cluster.state)
            .indirect
            .insert(wanted.leader, Instant::now() + RETRY_DIRECT_AFTER);
        lock(&cluster.state).slots.clear();
        let conn = cluster.to_shard_of(wanted).await.unwrap();
        assert!(at_shard(&conn, (wanted.leader, wanted.shard)));
        client.close().await.unwrap();
    }

    /// Where every connection to the shared port reaches one shard, as on
    /// macOS, a search ends soon, and the shard's own port is tried again
    /// although it failed a moment ago.
    #[tokio::test]
    async fn a_shared_port_that_leads_to_one_shard_is_not_searched_for_long() {
        let broker = Broker::builder()
            .temp_dir()
            .shards(4)
            .start()
            .await
            .unwrap();
        let shared = SharedPort::before(&broker).await;
        let client = Client::builder(&shared.url)
            .environment(false)
            .connect()
            .await
            .unwrap();
        let create = client.admin().create_stream("orders").partitions(8);
        create.create().await.unwrap();
        let cluster = client.cluster();
        let route = cluster.stream("orders").await.unwrap();
        let wanted = route.partitions.iter().find(|p| p.shard == ShardId::new(1));
        let wanted = wanted.unwrap();
        let own = lock(&cluster.state).nodes[&wanted.leader]
            .shard_ports
            .clone();
        *lock(&shared.leads) = vec![own[0]];
        lock(&cluster.state)
            .indirect
            .insert(wanted.leader, Instant::now() + RETRY_DIRECT_AFTER);
        lock(&cluster.state).slots.clear();
        let before = shared.taken.load(Ordering::Relaxed);
        cluster.to_shard_of(wanted).await.unwrap_err();
        let searched = shared.taken.load(Ordering::Relaxed) - before;
        assert_eq!(searched, ALL_TO_ONE);
        let conn = cluster.to_shard_of(wanted).await.unwrap();
        assert_eq!(conn.dialed.port, own[1]);
        client.close().await.unwrap();
    }

    /// A shard's port that leads to another shard is not used, and what a
    /// client finds on its way through the shared port is kept.
    #[cfg(target_os = "linux")] // Elsewhere, one shard takes the shared port.
    #[tokio::test]
    async fn a_port_that_leads_to_the_wrong_shard_is_not_used() {
        let broker = Broker::builder()
            .temp_dir()
            .shards(4)
            .start()
            .await
            .unwrap();
        let mut kept = false;
        for attempt in 0..20 {
            let client = Client::builder(&broker.url())
                .environment(false)
                .connect()
                .await
                .unwrap();
            let cluster = client.cluster();
            if attempt == 0 {
                let create = client.admin().create_stream("orders").partitions(8);
                create.create().await.unwrap();
            }
            let route = cluster.stream("orders").await.unwrap();
            let entry = cluster.any().await.unwrap();
            let own = (entry.greeting().node, entry.greeting().shard);
            let node = own.0;
            for node in lock(&cluster.state).nodes.values_mut() {
                node.shard_ports.rotate_left(1);
            }
            let filled = || {
                let state = lock(&cluster.state);
                let slots = state.slots.values();
                slots.filter(|slot| !lock(&slot.conns).is_empty()).count()
            };
            let wanted = route
                .partitions
                .iter()
                .find(|partition| (partition.leader, partition.shard) != own)
                .unwrap();
            let conn = cluster.to_shard_of(wanted).await.unwrap();
            assert!(at_shard(&conn, (node, wanted.shard)));
            assert_eq!(conn.dialed.port, broker.address().port());
            assert!(cluster.is_indirect(node));
            // Its own, the one asked for, and any met before that one.
            kept |= filled() > 2;
            client.close().await.unwrap();
            if kept {
                return;
            }
        }
        panic!("the shared port led to the right shard twenty times in a row");
    }

    /// Without the shard's port, a partition is still asked for: any shard
    /// forwards the request.
    #[tokio::test]
    async fn a_partition_is_asked_for_through_any_shard_if_need_be() {
        let broker = Broker::start().await.unwrap();
        broker.stream("orders").await.unwrap();
        let client = Client::builder(&broker.url())
            .environment(false)
            .connect()
            .await
            .unwrap();
        let cluster = client.cluster();
        let route = cluster.stream("orders").await.unwrap();
        let mut partition = route.partitions[0];
        let entry = cluster.any().await.unwrap();
        // No node runs this shard, so its slot has no connection.
        partition.shard = ShardId::new(9);
        lock(&cluster.state)
            .indirect
            .insert(partition.leader, Instant::now() + RETRY_DIRECT_AFTER);
        let conn = cluster.to_partition(&partition).await.unwrap();
        assert!(Arc::ptr_eq(&conn, &entry));
        client
            .stream("orders")
            .publish(Message::new("x"))
            .await
            .unwrap();
        cluster.close();
        assert!(cluster.is_closed() && !entry.is_open());
        assert!(matches!(cluster.any().await, Err(Error::Closed)));
    }
}
