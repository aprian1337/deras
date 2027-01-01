// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One connection to one shard: many requests at once, their answers in any
//! order, and the pushes of subscriptions.
//!
//! Two tasks serve a connection. The writer sends frames in the order they
//! were handed to it, many with one system call when they pile up, and
//! keeps the connection alive. The reader hands each answer to whoever
//! waits for it. A connection never reconnects: once it fails, everything
//! waiting on it hears why, and the [`Cluster`](crate::cluster::Cluster)
//! opens another.

use std::collections::HashMap;
use std::future::Future;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes};
use deras_proto::api::{
    ApiKey, ApiVersions, CreditRequest, Credits, HelloRequest, HelloResponse, List, Message,
    PingRequest, SUPPORTED,
};
use deras_proto::frame::{self, Flags, Header, Kind, PREAMBLE, RequestId};
use deras_proto::{NodeId, ShardId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Instant, timeout, timeout_at};

use crate::address::Address;
use crate::config::ClientSettings;
use crate::wire::{self, Inbound, Incoming};
use crate::{Error, lock};

/// Frames waiting for the writer. Requests past it wait their turn.
const WRITE_QUEUE: usize = 256;
/// The most frames one write takes along.
const WRITE_FRAMES: usize = 32;
/// The most bytes one write takes along, past the frame that reaches it.
const WRITE_BYTES: usize = 1_048_576;
/// How often a quiet connection is pinged: often enough that a server that
/// is gone without a word is noticed within a request timeout.
const PING_EVERY: Duration = Duration::from_secs(15);
/// Request slots kept for pings, which are not counted against the slots
/// requests wait for.
const PING_SLOTS: u32 = 2;

/// Why a request has no answer.
#[derive(Clone, Debug)]
pub(crate) enum CallError {
    /// It never left this machine, so the server did not do it.
    NotSent(Error),
    /// It may have reached the server, which may have done it.
    NoAnswer(Error),
}

impl CallError {
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::NotSent(error) | Self::NoAnswer(error) => error,
        }
    }
}

/// What a server said about itself in the handshake.
#[derive(Clone, Debug)]
pub(crate) struct Greeting {
    pub(crate) node: NodeId,
    pub(crate) shard: ShardId,
    pub(crate) version: String,
    apis: Vec<ApiVersions>,
    max_in_flight: u32,
    max_frame_bytes: u32,
    idle_timeout: Duration,
}

/// A frame for the writer.
struct Outgoing {
    head: Bytes,
    data: Bytes,
    /// Told once the frame was handed to the operating system.
    written: Option<oneshot::Sender<()>>,
}

/// What a subscription hears.
#[derive(Debug)]
pub(crate) enum SubscriptionEvent {
    /// A frame for it: its first response, a push, or its end.
    Frame(Incoming),
    /// The connection ended.
    Lost(Error),
}

/// Who waits for the frames of a request.
enum Waiter {
    /// Its request slot is free again once the answer is in, even while
    /// whoever waits for it is busy: they may be waiting for a slot
    /// themselves.
    Answer(
        oneshot::Sender<Result<Incoming, Error>>,
        OwnedSemaphorePermit,
    ),
    /// Bounded by the credits the subscriber granted: it ends a
    /// subscription that is pushed more than that.
    Subscription(mpsc::UnboundedSender<SubscriptionEvent>),
    Ping,
}

#[derive(Default)]
struct State {
    next_id: u32,
    waiting: HashMap<u32, Waiter>,
    lost: Option<Error>,
}

/// What the tasks and the handles of a connection share.
struct Shared {
    address: String,
    state: Mutex<State>,
    /// Woken when the connection failed, to stop both tasks.
    stop: Notify,
    stopped: AtomicBool,
    started: Instant,
    /// Milliseconds after `started` when bytes last came in.
    heard_ms: AtomicU64,
}

impl Shared {
    fn lost(&self, reason: impl Into<String>) -> Error {
        Error::ConnectionLost {
            address: self.address.clone(),
            reason: reason.into(),
        }
    }

    fn broken(&self, message: impl Into<String>) -> Error {
        Error::Protocol {
            address: self.address.clone(),
            message: message.into(),
        }
    }

    /// Ends the connection: everyone waiting hears `error`, and nothing
    /// more is taken. The first reason stays.
    fn fail(&self, error: &Error) {
        let waiting = {
            let mut state = lock(&self.state);
            if state.lost.is_none() {
                state.lost = Some(error.clone());
            }
            std::mem::take(&mut state.waiting)
        };
        self.stopped.store(true, Ordering::Release);
        self.stop.notify_waiters();
        for waiter in waiting.into_values() {
            // Whoever is gone does not need to hear it.
            match waiter {
                Waiter::Answer(answer, _) => {
                    let _ = answer.send(Err(error.clone()));
                }
                Waiter::Subscription(events) => {
                    let _ = events.send(SubscriptionEvent::Lost(error.clone()));
                }
                Waiter::Ping => {}
            }
        }
    }

    /// Resolves once the connection failed.
    async fn stopped(&self) {
        let notified = self.stop.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }

    /// Registers a request and returns its ID.
    fn register(&self, waiter: Waiter) -> Result<u32, Error> {
        let mut state = lock(&self.state);
        if let Some(error) = &state.lost {
            return Err(error.clone());
        }
        // IDs in use are few, so a free one is near.
        loop {
            state.next_id = state.next_id.wrapping_add(1);
            let id = state.next_id;
            if id != 0 && !state.waiting.contains_key(&id) {
                state.waiting.insert(id, waiter);
                return Ok(id);
            }
        }
    }

    fn forget(&self, id: u32) -> Option<Waiter> {
        lock(&self.state).waiting.remove(&id)
    }

    /// Hands a frame to whoever waits for it.
    fn deliver(&self, incoming: Incoming) -> Result<(), String> {
        let id = incoming.header.request_id.get();
        let end = incoming.header.flags.contains(Flags::END);
        let mut state = lock(&self.state);
        match incoming.header.kind {
            Kind::Response if end => match state.waiting.remove(&id) {
                Some(Waiter::Answer(answer, slot)) => {
                    drop(state);
                    drop(slot);
                    let _ = answer.send(Ok(incoming));
                }
                Some(Waiter::Subscription(events)) => {
                    drop(state);
                    let _ = events.send(SubscriptionEvent::Frame(incoming));
                }
                // An answer that came after its request was given up.
                Some(Waiter::Ping) | None => {}
            },
            Kind::Response | Kind::Push => match state.waiting.get(&id) {
                Some(Waiter::Subscription(events)) => {
                    let _ = events.send(SubscriptionEvent::Frame(incoming));
                }
                Some(Waiter::Answer(..) | Waiter::Ping) => {
                    return Err(format!(
                        "it sent part of an answer to {}, which has one whole answer",
                        incoming.header.api_key
                    ));
                }
                // A push that crossed the subscription's end.
                None => {}
            },
            _ => return Err("it sent a frame that only clients send".into()),
        }
        Ok(())
    }

    fn is_waiting(&self, id: u32) -> bool {
        lock(&self.state).waiting.contains_key(&id)
    }

    fn since_start_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// How long nothing came in.
    fn quiet_for(&self) -> Duration {
        let heard = self.heard_ms.load(Ordering::Relaxed);
        Duration::from_millis(self.since_start_ms().saturating_sub(heard))
    }
}

/// An open connection.
pub(crate) struct Conn {
    shared: Arc<Shared>,
    greeting: Greeting,
    /// Where the client dialed, for reaching the node's other shards.
    pub(crate) dialed: Address,
    frames: mpsc::Sender<Outgoing>,
    slots: Arc<Semaphore>,
    pub(crate) subscriptions: AtomicUsize,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("address", &self.shared.address)
            .field("greeting", &self.greeting)
            .finish_non_exhaustive()
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        // The writer ends with the last sender; the reader needs telling.
        self.shared.fail(&Error::Closed);
    }
}

/// The error when `address` does not answer in time.
pub(crate) fn no_answer(address: &Address, within: Duration) -> Error {
    let source = std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("no answer within {} ms", within.as_millis()),
    );
    Error::Connect {
        address: address.to_string(),
        source: Arc::new(source),
    }
}

impl Conn {
    /// Connects to `address` and shakes hands.
    pub(crate) async fn open(
        address: &Address,
        settings: &ClientSettings,
    ) -> Result<Arc<Self>, Error> {
        let started = Instant::now();
        let deadline = started + settings.connect_timeout;
        let refused = |source: std::io::Error| Error::Connect {
            address: address.to_string(),
            source: Arc::new(source),
        };
        let dial = async {
            let stream = TcpStream::connect((address.host.as_str(), address.port)).await?;
            // Batches wait in the producer, by its own rules, not in the kernel.
            stream.set_nodelay(true)?;
            Ok(stream)
        };
        let late = |_| no_answer(address, settings.connect_timeout);
        let stream = timeout_at(deadline, dial)
            .await
            .map_err(late)?
            .map_err(refused)?;
        let (mut reader, mut writer) = stream.into_split();
        let mut inbound = Inbound::new();
        let greeting = timeout_at(
            deadline,
            greet(address, settings, &mut reader, &mut writer, &mut inbound),
        )
        .await
        .map_err(late)??;
        inbound.set_max_frame_bytes(greeting.max_frame_bytes);

        let shared = Arc::new(Shared {
            address: address.to_string(),
            state: Mutex::default(),
            stop: Notify::new(),
            stopped: AtomicBool::new(false),
            started,
            heard_ms: AtomicU64::new(0),
        });
        let (frames, queue) = mpsc::channel(WRITE_QUEUE);
        tokio::spawn(read(Arc::clone(&shared), reader, inbound));
        tokio::spawn(write(
            Arc::clone(&shared),
            writer,
            queue,
            PING_EVERY.min(greeting.idle_timeout / 3),
            settings.request_timeout,
        ));
        let slots = greeting.max_in_flight.saturating_sub(PING_SLOTS).max(1);
        tracing::debug!(
            address = %address,
            node = %greeting.node,
            shard = %greeting.shard,
            server_version = %greeting.version,
            "connected"
        );
        Ok(Arc::new(Self {
            shared,
            slots: Arc::new(Semaphore::new(
                usize::try_from(slots).unwrap_or(Semaphore::MAX_PERMITS),
            )),
            greeting,
            dialed: address.clone(),
            frames,
            subscriptions: AtomicUsize::new(0),
        }))
    }

    pub(crate) const fn greeting(&self) -> &Greeting {
        &self.greeting
    }

    pub(crate) fn address(&self) -> &str {
        &self.shared.address
    }

    pub(crate) fn is_open(&self) -> bool {
        !self.shared.stopped.load(Ordering::Acquire)
    }

    /// Closes the connection at once.
    pub(crate) fn close(&self) {
        self.shared.fail(&Error::Closed);
    }

    /// Whether there is room for one more subscription while requests keep
    /// at least half the slots.
    pub(crate) fn takes_subscription(&self) -> bool {
        let max = usize::try_from(self.greeting.max_in_flight / 2).unwrap_or(usize::MAX);
        self.subscriptions.load(Ordering::Relaxed) < max.max(1)
    }

    fn check_api(&self, key: ApiKey, version: u16) -> Result<(), Error> {
        if ApiVersions::negotiate(key, self.greeting.apis.iter().copied()) == Some(version) {
            return Ok(());
        }
        Err(self.shared.broken(format!(
            "server {} does not serve version {version} of {key}, which this client needs; use a \
             client of the server's release",
            self.greeting.version
        )))
    }

    fn encode<'m, M: Message<'m>>(
        &self,
        id: u32,
        flags: Flags,
        deadline: Duration,
        message: &M,
        data_len: usize,
    ) -> Result<Bytes, Error> {
        let mut head = Vec::with_capacity(128);
        let deadline_ms = u32::try_from(deadline.as_millis()).unwrap_or(u32::MAX);
        frame::encode(
            &mut head,
            RequestId::new(id),
            flags,
            deadline_ms,
            message,
            data_len,
        )
        .map_err(|e| Error::InvalidMessage(e.to_string()))?;
        let max = usize::try_from(self.greeting.max_frame_bytes).unwrap_or(usize::MAX);
        if head.len() + data_len > max {
            return Err(Error::MessageTooLarge {
                len: head.len() + data_len,
                max,
            });
        }
        Ok(head.into())
    }

    /// Sends a request and returns its answer to come. Requests go out in
    /// the order this is called and awaited.
    pub(crate) async fn send<'m, M: Message<'m>>(
        &self,
        message: &M,
        data: Bytes,
        deadline: Duration,
    ) -> Result<Answer, CallError> {
        let not_sent = CallError::NotSent;
        self.check_api(M::API_KEY, M::API_VERSION)
            .map_err(not_sent)?;
        let slot = self.slot().await.map_err(not_sent)?;
        let (answer, receiver) = oneshot::channel();
        let id = self
            .shared
            .register(Waiter::Answer(answer, slot))
            .map_err(not_sent)?;
        // From here on the guard forgets the request if this is dropped.
        let answer = Answer {
            receiver,
            pending: Pending {
                id,
                api: M::API_KEY,
                shared: Arc::clone(&self.shared),
                frames: self.frames.clone(),
                sent: false,
            },
        };
        let head = self
            .encode(id, Flags::EMPTY, deadline, message, data.len())
            .map_err(not_sent)?;
        let mut answer = answer;
        self.queue(head, data, None).await.map_err(not_sent)?;
        answer.pending.sent = true;
        Ok(answer)
    }

    /// Sends a request and waits for its answer, at most `deadline`.
    pub(crate) async fn call<'m, M: Message<'m>>(
        &self,
        message: &M,
        what: &'static str,
        deadline: Duration,
    ) -> Result<Incoming, CallError> {
        let late = |_| {
            CallError::NoAnswer(Error::Timeout {
                what,
                after: deadline,
            })
        };
        timeout(deadline, async {
            self.send(message, Bytes::new(), deadline)
                .await?
                .await
                .map_err(CallError::NoAnswer)
        })
        .await
        .map_err(late)?
    }

    /// Sends a request that is never answered, and waits until it was
    /// handed to the operating system.
    pub(crate) async fn send_blind<'m, M: Message<'m>>(
        &self,
        message: &M,
        data: Bytes,
    ) -> Result<(), CallError> {
        self.check_api(M::API_KEY, M::API_VERSION)
            .map_err(CallError::NotSent)?;
        let head = self
            .encode(0, Flags::NO_REPLY, Duration::ZERO, message, data.len())
            .map_err(CallError::NotSent)?;
        let (written, done) = oneshot::channel();
        self.queue(head, data, Some(written))
            .await
            .map_err(CallError::NotSent)?;
        done.await.map_err(|_| CallError::NoAnswer(self.why_lost()))
    }

    /// Starts a subscription. Its events come on the returned handle.
    pub(crate) async fn subscribe<'m, M: Message<'m>>(
        self: &Arc<Self>,
        message: &M,
    ) -> Result<Subscription, Error> {
        self.check_api(M::API_KEY, M::API_VERSION)?;
        let slot = self.slot().await?;
        let (sender, events) = mpsc::unbounded_channel();
        let id = self.shared.register(Waiter::Subscription(sender))?;
        self.subscriptions.fetch_add(1, Ordering::Relaxed);
        let mut subscription = Subscription {
            events,
            conn: Arc::clone(self),
            pending: Pending {
                id,
                api: M::API_KEY,
                shared: Arc::clone(&self.shared),
                frames: self.frames.clone(),
                sent: false,
            },
            _slot: slot,
        };
        let head = self.encode(id, Flags::EMPTY, Duration::ZERO, message, 0)?;
        self.queue(head, Bytes::new(), None).await?;
        subscription.pending.sent = true;
        Ok(subscription)
    }

    async fn slot(&self) -> Result<OwnedSemaphorePermit, Error> {
        tokio::select! {
            slot = Arc::clone(&self.slots).acquire_owned() => slot.map_err(|_| Error::Closed),
            () = self.shared.stopped() => Err(self.why_lost()),
        }
    }

    async fn queue(
        &self,
        head: Bytes,
        data: Bytes,
        written: Option<oneshot::Sender<()>>,
    ) -> Result<(), Error> {
        self.frames
            .send(Outgoing {
                head,
                data,
                written,
            })
            .await
            .map_err(|_| self.why_lost())
    }

    fn why_lost(&self) -> Error {
        lock(&self.shared.state)
            .lost
            .clone()
            .unwrap_or_else(|| self.shared.lost("it was closed"))
    }
}

/// A request in flight: forgotten, and cancelled on the server, if whoever
/// waits for it gives up. What the server has ended is forgotten already.
struct Pending {
    id: u32,
    api: ApiKey,
    shared: Arc<Shared>,
    frames: mpsc::Sender<Outgoing>,
    sent: bool,
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.shared.forget(self.id).is_none() || !self.sent {
            return;
        }
        let header = Header::cancel(self.api, RequestId::new(self.id));
        if let Ok(head) = header.encode(0, 0) {
            // With a full queue the cancel is not sent, and the server
            // finishes work nobody waits for.
            let _ = self.frames.try_send(Outgoing {
                head: Bytes::copy_from_slice(&head),
                data: Bytes::new(),
                written: None,
            });
        }
    }
}

/// The answer to a request, to come.
pub(crate) struct Answer {
    receiver: oneshot::Receiver<Result<Incoming, Error>>,
    pending: Pending,
}

impl Future for Answer {
    type Output = Result<Incoming, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let answer = std::task::ready!(Pin::new(&mut self.receiver).poll(cx));
        Poll::Ready(answer.unwrap_or_else(|_| Err(self.pending.shared.lost("it was closed"))))
    }
}

/// A live subscription. Dropping it cancels it on the server.
pub(crate) struct Subscription {
    pub(crate) events: mpsc::UnboundedReceiver<SubscriptionEvent>,
    conn: Arc<Conn>,
    pending: Pending,
    _slot: OwnedSemaphorePermit,
}

impl Subscription {
    /// Lets the server push this much more.
    pub(crate) async fn credit(&self, credit: Credits) -> Result<(), Error> {
        let request = CreditRequest::new(RequestId::new(self.pending.id), credit);
        let head = self
            .conn
            .encode(0, Flags::NO_REPLY, Duration::ZERO, &request, 0)?;
        self.conn.queue(head, Bytes::new(), None).await
    }

    pub(crate) fn address(&self) -> &str {
        self.conn.address()
    }

    /// The connection it is on, and its number there.
    pub(crate) fn place(&self) -> (Arc<Conn>, RequestId) {
        (Arc::clone(&self.conn), RequestId::new(self.pending.id))
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.conn.subscriptions.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Sends the preamble and `Hello`, and reads the server's.
async fn greet(
    address: &Address,
    settings: &ClientSettings,
    reader: &mut OwnedReadHalf,
    writer: &mut OwnedWriteHalf,
    inbound: &mut Inbound,
) -> Result<Greeting, Error> {
    let lost = |reason: String| Error::ConnectionLost {
        address: address.to_string(),
        reason,
    };
    let broken = |message: String| Error::Protocol {
        address: address.to_string(),
        message,
    };
    let hello = HelloRequest::new(
        "deras-rust",
        env!("CARGO_PKG_VERSION"),
        &settings.client_id,
        &settings.app_name,
        List::new(SUPPORTED),
    );
    let mut out = PREAMBLE.to_vec();
    let deadline_ms = u32::try_from(settings.connect_timeout.as_millis()).unwrap_or(u32::MAX);
    frame::encode(
        &mut out,
        RequestId::new(1),
        Flags::EMPTY,
        deadline_ms,
        &hello,
        0,
    )
    .map_err(|e| Error::InvalidMessage(e.to_string()))?;
    writer
        .write_all(&out)
        .await
        .map_err(|e| lost(e.to_string()))?;
    let frame = loop {
        if let Some(frame) = inbound.next().map_err(broken)? {
            break frame;
        }
        let read = reader
            .read_buf(inbound.buffer())
            .await
            .map_err(|e| lost(e.to_string()))?;
        if read == 0 {
            return Err(lost("it closed the connection during the handshake".into()));
        }
    };
    if frame.header.kind != Kind::Response || frame.header.api_key != ApiKey::HELLO {
        return Err(broken("its first frame does not answer Hello".into()));
    }
    let hello = wire::response::<HelloResponse<'_>>(&frame.meta)
        .map_err(broken)?
        .map_err(|refusal| refusal.into_error("Hello"))?;
    if let Some(refusal) = wire::Refusal::from_status(&hello.status) {
        return Err(refusal.into_error("Hello"));
    }
    Ok(Greeting {
        node: hello.node_id,
        shard: hello.shard_id,
        version: hello.server_version.chars().take(64).collect(),
        apis: hello.apis.iter().collect(),
        max_in_flight: hello.max_in_flight.max(1),
        max_frame_bytes: hello.max_frame_bytes,
        // A server that names no timeout has none.
        idle_timeout: match hello.idle_timeout_ms {
            0 => PING_EVERY * 3,
            ms => Duration::from_millis(ms.into()),
        },
    })
}

/// Reads frames until the connection ends, and says why it did.
async fn read(shared: Arc<Shared>, mut reader: OwnedReadHalf, mut inbound: Inbound) {
    let error = loop {
        match inbound.next() {
            Ok(Some(incoming)) => {
                if let Err(message) = shared.deliver(incoming) {
                    break shared.broken(message);
                }
                continue;
            }
            Ok(None) => {}
            Err(message) => break shared.broken(message),
        }
        let read = tokio::select! {
            read = reader.read_buf(inbound.buffer()) => read,
            () = shared.stopped() => return,
        };
        match read {
            Ok(0) => break shared.lost("the server closed it"),
            Ok(_) => shared
                .heard_ms
                .store(shared.since_start_ms(), Ordering::Relaxed),
            Err(e) => break shared.lost(e.to_string()),
        }
    };
    tracing::debug!(address = %shared.address, %error, "connection ended");
    shared.fail(&error);
}

/// Writes frames until the connection ends or its last handle is gone, and
/// pings the server when nothing else is said.
async fn write(
    shared: Arc<Shared>,
    mut writer: OwnedWriteHalf,
    mut queue: mpsc::Receiver<Outgoing>,
    ping_every: Duration,
    patience: Duration,
) {
    let mut batch = Vec::with_capacity(WRITE_FRAMES);
    let mut ping_at = Instant::now() + ping_every;
    let mut pinged: Option<(u32, Instant)> = None;
    let error = loop {
        batch.clear();
        tokio::select! {
            got = queue.recv() => match got {
                Some(frame) => batch.push(frame),
                None => break Error::Closed,
            },
            () = tokio::time::sleep_until(ping_at) => {
                let now = Instant::now();
                ping_at = now + ping_every;
                if let Some((id, at)) = pinged {
                    let waited = now.saturating_duration_since(at);
                    if shared.is_waiting(id) {
                        if waited < patience || shared.quiet_for() < patience {
                            continue;
                        }
                        break shared.lost(format!(
                            "the server did not answer a ping within {} ms",
                            patience.as_millis()
                        ));
                    }
                }
                match ping(&shared) {
                    Ok((id, frame)) => {
                        pinged = Some((id, now));
                        batch.push(frame);
                    }
                    Err(error) => break error,
                }
            }
            () = shared.stopped() => return,
        }
        if batch.iter().all(|frame| frame.data.is_empty()) {
            // Acks and other small words come from many tasks at once: those
            // that are ready speak first, and all of it goes in one write.
            tokio::task::yield_now().await;
        }
        fill(&mut batch, &mut queue);
        let written = tokio::select! {
            written = write_all(&mut writer, &mut batch) => written,
            () = shared.stopped() => return,
        };
        if let Err(e) = written {
            break shared.lost(e.to_string());
        }
        for frame in &mut batch {
            if let Some(written) = frame.written.take() {
                let _ = written.send(());
            }
        }
    };
    shared.fail(&error);
    // Lets the server see a clean end; it has nothing more to hear.
    let _ = writer.shutdown().await;
}

/// Takes along what else waits, up to what one write should hold.
fn fill(batch: &mut Vec<Outgoing>, queue: &mut mpsc::Receiver<Outgoing>) {
    let len = |frame: &Outgoing| frame.head.len() + frame.data.len();
    let mut room = WRITE_BYTES.saturating_sub(batch.iter().map(len).sum());
    while batch.len() != WRITE_FRAMES && room != 0 {
        let Ok(frame) = queue.try_recv() else { break };
        room = room.saturating_sub(len(&frame));
        batch.push(frame);
    }
}

fn ping(shared: &Shared) -> Result<(u32, Outgoing), Error> {
    let id = shared.register(Waiter::Ping)?;
    let mut head = Vec::new();
    frame::encode(
        &mut head,
        RequestId::new(id),
        Flags::EMPTY,
        0,
        &PingRequest::new(u64::from(id)),
        0,
    )
    .map_err(|e| Error::InvalidMessage(e.to_string()))?;
    Ok((
        id,
        Outgoing {
            head: head.into(),
            data: Bytes::new(),
            written: None,
        },
    ))
}

/// Writes every frame of `batch`, together where the socket takes it.
async fn write_all(writer: &mut OwnedWriteHalf, batch: &mut [Outgoing]) -> std::io::Result<()> {
    let mut first = 0;
    while first < batch.len() {
        let mut slices = [IoSlice::new(&[]); 2 * WRITE_FRAMES];
        let mut used = 0;
        for frame in &batch[first..] {
            for part in [&frame.head, &frame.data] {
                if !part.is_empty() {
                    slices[used] = IoSlice::new(part);
                    used += 1;
                }
            }
        }
        let mut written = writer.write_vectored(&slices[..used]).await?;
        if written == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        while let Some(frame) = batch.get_mut(first) {
            for part in [&mut frame.head, &mut frame.data] {
                let take = written.min(part.len());
                part.advance(take);
                written -= take;
            }
            if !frame.head.is_empty() || !frame.data.is_empty() {
                break;
            }
            first += 1;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
