// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One partition of a queue: a task that stays attached to it and takes what
//! is handed out, and one that tells the server what became of it. The two
//! share the partition's [`Desk`]. Settling goes on while the first attaches
//! again, over whichever connection there is.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use deras_proto::api::{
    self, ConsumePush, ConsumeRequest, ConsumeResponse, ConsumerCapacity, Credits, Delivery, List,
    SettleRequest, SettleResponse, Settlement,
};
use deras_proto::batch::{self, Decoded, Limits, MIN_BATCH_LEN};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::{Kind, RequestId};
use deras_proto::route::HashVersion;
use deras_proto::{Offset, PartitionUid, StreamUid, SubscriptionUid};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::balance::{self, Part};
use super::desk::{Arrival, Desk, Fate, Lanes, Line, Receipt, Verdict, What};
use super::message::QueueMessage;
use crate::cluster::Cluster;
use crate::config::QueueSettings;
use crate::conn::{CallError, Conn, Subscription, SubscriptionEvent};
use crate::consumer::{Place, Share, records_in};
use crate::retry::Backoff;
use crate::wire::{self, Incoming, Refusal};
use crate::{Error, Record, lock};

/// How long partitions keep the room they have before others get their turn,
/// where there is less room than messages, and how long a consumer believes
/// that messages wait where it has room and none come.
const TURN: Duration = Duration::from_millis(100);

/// How long what was decided may still take to reach the server once the
/// consumer has stopped.
const LAST_WORDS: Duration = Duration::from_secs(10);

/// What becomes of a settlement of a message that is not held any more.
const LOST: Fate = Fate::Lost { unsure: false };

/// Who waits to hear whether a settlement counted.
#[derive(Debug)]
pub(super) struct Waiter {
    offset: u64,
    sender: oneshot::Sender<Result<(), Error>>,
}

impl Waiter {
    pub(super) const fn new(receipt: Receipt, sender: oneshot::Sender<Result<(), Error>>) -> Self {
        Self {
            offset: receipt.offset,
            sender,
        }
    }
}

/// What the partitions of a consumer share.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(super) cluster: Arc<Cluster>,
    pub(super) stream: String,
    pub(super) stream_uid: StreamUid,
    pub(super) subscription: String,
    pub(super) uid: SubscriptionUid,
    pub(super) settings: QueueSettings,
    pub(super) lanes: Lanes,
    pub(super) share: Share,
    pub(super) metrics: Metrics,
    /// How much each partition may hold.
    rooms: Mutex<Vec<Room>>,
    since: Instant,
    /// Whose turn is first: another partition's at each consumer.
    first: usize,
    /// Set to when the handlers have to be done once the consumer stops.
    stop: watch::Sender<Option<Instant>>,
    /// Partitions still served.
    live: watch::Sender<usize>,
    /// Whether handlers run, which end by themselves.
    handling: AtomicBool,
}

/// Says that handlers run for as long as it is there.
#[derive(Debug)]
pub(super) struct Handling<'a>(&'a Shared);

impl Drop for Handling<'_> {
    fn drop(&mut self) {
        self.0.handling.store(false, Ordering::Release);
    }
}

/// Counts since the consumer was built.
#[derive(Debug, Default)]
pub(super) struct Metrics {
    pub(super) received: AtomicU64,
    pub(super) acked: AtomicU64,
    pub(super) failed: AtomicU64,
    pub(super) released: AtomicU64,
    pub(super) rejected: AtomicU64,
    pub(super) undecodable: AtomicU64,
    pub(super) lost: AtomicU64,
    pub(super) reattached: AtomicU64,
    pub(super) running: AtomicUsize,
}

impl Metrics {
    pub(super) fn count(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct Room {
    station: Arc<Station>,
    part: Part,
}

/// One partition as its tasks and its messages see it.
#[derive(Debug)]
pub(super) struct Station {
    pub(super) index: u32,
    uid: PartitionUid,
    desk: Mutex<Desk<Waiter>>,
    /// There may be something to send.
    changed: Notify,
    /// How many messages it should hold at most.
    room: AtomicU32,
}

/// The attachment there is: where a change of the room goes.
#[derive(Clone)]
struct Seat {
    conn: Arc<Conn>,
    id: RequestId,
    /// The capacity the server was told.
    told: Credits,
}

/// What a partition tells the consumer.
#[derive(Debug)]
pub(super) enum Event {
    Message(QueueMessage),
    /// The partition is not served any more.
    Failed(Error),
}

/// Why an attachment did not start, or ended.
struct Ended {
    error: Error,
    retry: bool,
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
            error: refusal.into_error("Consume"),
        }
    }
}

impl Shared {
    pub(super) fn new(
        cluster: Arc<Cluster>,
        (stream, stream_uid): (String, StreamUid),
        (subscription, uid): (String, SubscriptionUid),
        settings: QueueSettings,
        lanes: Lanes,
        share: Share,
    ) -> Self {
        Self {
            cluster,
            stream,
            stream_uid,
            subscription,
            uid,
            settings,
            lanes,
            share,
            metrics: Metrics::default(),
            rooms: Mutex::default(),
            since: Instant::now(),
            first: fastrand::usize(..1 << 16),
            stop: watch::Sender::new(None),
            live: watch::Sender::new(0),
            handling: AtomicBool::new(false),
        }
    }

    /// Notes that handlers run, whose last word the partitions wait for.
    pub(super) fn handle(&self) -> Handling<'_> {
        self.handling.store(true, Ordering::Release);
        Handling(self)
    }

    /// Adds partitions, and divides the room among all there are.
    pub(super) fn add(
        &self,
        partitions: impl IntoIterator<Item = (u32, PartitionUid)>,
    ) -> Vec<Arc<Station>> {
        let mut rooms = lock(&self.rooms);
        let added: Vec<_> = partitions
            .into_iter()
            .map(|(index, uid)| {
                Arc::new(Station {
                    index,
                    uid,
                    desk: Mutex::new(Desk::new(
                        self.settings.lock,
                        self.settings.auto_touch,
                        self.lanes,
                    )),
                    changed: Notify::new(),
                    room: AtomicU32::new(0),
                })
            })
            .collect();
        let first = rooms.is_empty();
        rooms.extend(added.iter().map(|station| Room {
            station: Arc::clone(station),
            part: Part::default(),
        }));
        // One that is added later has nothing, and asks for room when the
        // server says that messages wait.
        if first {
            let parts: Vec<_> = rooms.iter().map(|room| room.part).collect();
            let shares = balance::share_out(self.settings.max_in_flight, &parts, 0);
            for (room, share) in rooms.iter_mut().zip(shares) {
                room.part.room = share;
                room.station.room.store(share, Ordering::Relaxed);
            }
        }
        added
    }

    /// Notes what a partition holds, and how many messages wait there if the
    /// server said so, and moves room to where messages wait.
    fn note(&self, station: &Station, held: usize, waiting: Option<u32>, confirmed: Option<u32>) {
        let mut rooms = lock(&self.rooms);
        let Some(room) = room_of(&mut rooms, station) else {
            return;
        };
        room.part.held = u32::try_from(held).unwrap_or(u32::MAX);
        if let Some(waiting) = waiting {
            room.part.waiting = waiting;
        }
        if let Some(confirmed) = confirmed {
            // Only now is what it had before free for others.
            room.part.room = confirmed;
            if room.part.held < confirmed {
                // The server would have filled it, so others took what
                // waited there. It says so if more waits without room.
                room.part.waiting = 0;
            }
        }
        if self.stopping().is_some() {
            return;
        }
        // Mostly nothing waits for room, and all of it stays where it is.
        if rooms.iter().all(|room| room.part.waiting == 0) {
            return;
        }
        let parts: Vec<_> = rooms.iter().map(|room| room.part).collect();
        let turn = self.since.elapsed().as_millis() / TURN.as_millis();
        let turn = usize::try_from(turn).unwrap_or(0) + self.first;
        for (at, share) in balance::plan(self.settings.max_in_flight, &parts, turn) {
            let room = &mut rooms[at];
            // The server may believe more from the moment it is told.
            room.part.room = room.part.room.max(share);
            if room.station.room.swap(share, Ordering::Relaxed) != share {
                room.station.changed.notify_one();
            }
        }
    }

    /// Whether messages are said to wait where there is room for them. The
    /// server is about to send them, or others took them.
    fn doubts(&self, station: &Station) -> bool {
        let held = station.desk().len();
        let waits = |room: &mut Room| {
            room.part.waiting > 0 && held < usize::try_from(room.part.room).unwrap_or(usize::MAX)
        };
        room_of(&mut lock(&self.rooms), station).is_some_and(waits)
    }

    /// Notes that the server believes in no more room than `room`, if that
    /// is news.
    fn confirm(&self, station: &Station, room: u32) {
        let known = room_of(&mut lock(&self.rooms), station).map(|room| room.part.room);
        if known.is_some_and(|known| known != room) {
            let held = station.desk().len();
            self.note(station, held, None, Some(room));
        }
    }

    /// When the handlers have to be done, if the consumer stops.
    pub(super) fn stopping(&self) -> Option<Instant> {
        *self.stop.borrow()
    }

    /// Has the consumer take no more messages, finish what it has within the
    /// grace period, and give back the rest.
    pub(crate) fn stop(&self) {
        let deadline = Instant::now() + self.settings.shutdown_grace;
        let news = self.stop.send_if_modified(|stop| {
            let first = stop.is_none();
            stop.get_or_insert(deadline);
            first
        });
        if news {
            for room in lock(&self.rooms).iter() {
                room.station.room.store(0, Ordering::Relaxed);
                room.station.changed.notify_one();
            }
        }
    }

    /// Resolves with the deadline once the consumer stops.
    pub(super) async fn stopped(&self) -> Instant {
        let mut stop = self.stop.subscribe();
        loop {
            if let Some(deadline) = *stop.borrow_and_update() {
                return deadline;
            }
            // The sender is in `self`.
            let _ = stop.changed().await;
        }
    }

    pub(super) fn is_live(&self) -> bool {
        *self.live.borrow() > 0
    }

    /// Resolves once no partition is served any more.
    pub(crate) async fn ended(&self) {
        let _ = self.live.subscribe().wait_for(|live| *live == 0).await;
    }

    /// Messages held on all partitions.
    pub(super) fn held(&self) -> usize {
        lock(&self.rooms)
            .iter()
            .map(|room| room.station.desk().len())
            .sum()
    }
}

impl Station {
    pub(super) fn desk(&self) -> MutexGuard<'_, Desk<Waiter>> {
        lock(&self.desk)
    }

    /// Notes what the application decided about a message.
    pub(super) fn settle(
        &self,
        shared: &Shared,
        receipt: Receipt,
        verdict: Verdict,
        tell: Option<Waiter>,
    ) {
        let counter = match verdict {
            Verdict::Ack | Verdict::AckThrough => &shared.metrics.acked,
            Verdict::Nack(_) => &shared.metrics.failed,
            Verdict::Release => &shared.metrics.released,
            Verdict::Reject(_) => &shared.metrics.rejected,
        };
        let noted = self.desk().settle(receipt, verdict, tell);
        match noted {
            Ok(()) => {
                Metrics::count(counter);
                self.changed.notify_one();
            }
            Err(tell) => {
                Metrics::count(&shared.metrics.lost);
                self.tell(shared, tell.map(|tell| (tell, LOST)));
            }
        }
    }

    /// Has the lock of a message start again.
    pub(super) fn touch(
        &self,
        shared: &Shared,
        receipt: Receipt,
        lock: Option<Duration>,
        tell: Waiter,
    ) {
        let noted = self.desk().touch(receipt, lock, Some(tell));
        match noted {
            Ok(()) => self.changed.notify_one(),
            Err(tell) => self.tell(shared, tell.map(|tell| (tell, LOST))),
        }
    }

    /// Tells those who wait what became of their settlements.
    fn tell(&self, shared: &Shared, told: impl IntoIterator<Item = (Waiter, Fate)>) {
        for (waiter, fate) in told {
            let result = match fate {
                Fate::Counted => Ok(()),
                Fate::Lost { unsure } => Err(Error::LockLost {
                    stream: shared.stream.clone(),
                    partition: self.index,
                    offset: Offset::new(waiter.offset),
                    unsure,
                }),
            };
            // Mostly nobody waits.
            let _ = waiter.sender.send(result);
        }
    }
}

/// The tasks of one partition.
pub(super) struct Attendant {
    shared: Arc<Shared>,
    station: Arc<Station>,
    events: mpsc::UnboundedSender<Event>,
    /// Knowledge of the stream up to this generation was found wrong.
    stale: u64,
    seat: watch::Sender<Option<Seat>>,
}

impl Attendant {
    pub(super) fn new(
        shared: &Arc<Shared>,
        station: &Arc<Station>,
        events: &mpsc::UnboundedSender<Event>,
    ) -> Self {
        shared.live.send_modify(|live| *live += 1);
        Self {
            shared: Arc::clone(shared),
            station: Arc::clone(station),
            events: events.clone(),
            stale: 0,
            seat: watch::Sender::new(None),
        }
    }

    /// Attaches for the first time, trying again until `deadline`.
    pub(super) async fn begin(&mut self, deadline: Instant) -> Result<Subscription, Error> {
        self.attach(Some(deadline)).await
    }

    /// Serves the partition until the consumer stops or the partition cannot
    /// be served any more.
    pub(super) async fn run(mut self, first: Option<Subscription>) {
        let shared = Arc::clone(&self.shared);
        let station = Arc::clone(&self.station);
        let events = self.events.clone();
        let seat = self.seat.subscribe();
        let failed = tokio::select! {
            error = async {
                tokio::select! {
                    error = self.follow(first) => error,
                    error = report(&shared, &station, seat) => error,
                }
            } => Some(error),
            () = wind_up(&shared, &station, &events) => None,
            () = shared.cluster.closed() => Some(Error::Closed),
        };
        let error = failed.clone().unwrap_or(Error::Closed);
        for waiter in station.desk().clear() {
            let _ = waiter.sender.send(Err(error.clone()));
        }
        if let Some(error) = failed.filter(|error| !matches!(error, Error::Closed)) {
            // Nobody hears it if the consumer is gone.
            let _ = events.send(Event::Failed(error));
        }
    }

    async fn follow(&mut self, mut attached: Option<Subscription>) -> Error {
        loop {
            let mut open = match attached.take() {
                Some(open) => open,
                None => match self.attach(None).await {
                    Ok(open) => open,
                    Err(error) => return error,
                },
            };
            let ended = self.receive(&mut open).await;
            self.seat.send_replace(None);
            tracing::debug!(
                stream = %self.shared.stream,
                subscription = %self.shared.subscription,
                partition = self.station.index,
                address = open.address(),
                error = %ended.error,
                "a queue's partition was detached"
            );
            if !ended.retry {
                return ended.error;
            }
            Metrics::count(&self.shared.metrics.reattached);
        }
    }

    /// Takes what is handed out until the attachment ends.
    async fn receive(&mut self, open: &mut Subscription) -> Ended {
        loop {
            match open.events.recv().await {
                Some(SubscriptionEvent::Frame(frame)) => {
                    if let Err(ended) = self.take(open, &frame) {
                        return ended;
                    }
                }
                Some(SubscriptionEvent::Lost(error)) => return error.into(),
                // The answer that accepted it was its last frame.
                None => {
                    return Error::ConnectionLost {
                        address: open.address().to_owned(),
                        reason: "the server detached the consumer as it came".into(),
                    }
                    .into();
                }
            }
        }
    }

    /// Attaches to the partition, for as long as that takes, or until
    /// `deadline`.
    async fn attach(&mut self, deadline: Option<Instant>) -> Result<Subscription, Error> {
        let mut backoff = Backoff::new(self.shared.cluster.settings.reconnect_backoff);
        loop {
            let ended = match self.attempt().await {
                Ok(open) => return Ok(open),
                Err(ended) => ended,
            };
            // An exclusive subscription that is in use stays so, unless it
            // was this consumer that lost its connection.
            let taken =
                deadline.is_some() && ended.error.code() == Some(ErrorCode::SUBSCRIPTION_IN_USE);
            if !ended.retry || taken {
                return Err(ended.error);
            }
            let delay = backoff.next(ended.after);
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(ended.error);
            }
            tracing::debug!(
                stream = %self.shared.stream,
                partition = self.station.index,
                error = %ended.error,
                "could not attach to a queue; trying again"
            );
            tokio::select! {
                () = sleep(delay) => {}
                () = self.shared.cluster.closed() => return Err(Error::Closed),
            }
        }
    }

    async fn attempt(&mut self) -> Result<Subscription, Ended> {
        let shared = &*self.shared;
        let place = (shared.stream_uid, self.station.uid);
        let (conn, generation) = shared
            .cluster
            .to_served(&shared.stream, place, self.stale, "Consume")
            .await?;
        let capacity = {
            let mut desk = self.station.desk();
            desk.attached();
            self.station.capacity(shared, desk.strangers())
        };
        let lock_ms = u32::try_from(shared.settings.lock.as_millis()).unwrap_or(u32::MAX);
        let request = ConsumeRequest::new(self.station.uid, shared.uid, capacity, lock_ms);
        let limit = shared.cluster.settings.request_timeout;
        let mut open = conn.subscribe(&request).await?;
        let first = timeout(limit, open.events.recv())
            .await
            .map_err(|_| Error::Timeout {
                what: "Consume",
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
            let message = "it handed out messages before it took the consumer";
            return Err(broken(message.into()).into());
        }
        let refusal = match wire::response::<ConsumeResponse<'_>>(&frame.meta).map_err(broken)? {
            Err(refusal) => Some(refusal),
            Ok(response) => Refusal::from_status(&response.status),
        };
        if let Some(refusal) = refusal {
            let ended = Ended::from(refusal);
            if ended.stale {
                self.stale = self.stale.max(generation);
            }
            return Err(ended);
        }
        let (conn, id) = open.place();
        self.seat.send_replace(Some(Seat {
            conn,
            id,
            told: capacity,
        }));
        Ok(open)
    }

    /// Reads one frame of the attachment.
    fn take(&mut self, open: &Subscription, frame: &Incoming) -> Result<(), Ended> {
        let address = open.address();
        let broken = |message: String| {
            Ended::from(Error::Protocol {
                address: address.to_owned(),
                message,
            })
        };
        if frame.header.kind == Kind::Response {
            let response = wire::response::<ConsumeResponse<'_>>(&frame.meta).map_err(broken)?;
            let refusal = match response {
                Err(refusal) => Some(refusal),
                Ok(response) => Refusal::from_status(&response.status),
            };
            let ended = match refusal {
                Some(refusal) => Ended::from(refusal),
                None => Ended::from(Error::ConnectionLost {
                    address: address.to_owned(),
                    reason: "the server detached the consumer".into(),
                }),
            };
            if ended.stale {
                let known = self.shared.cluster.known(&self.shared.stream);
                self.stale = known.map_or(self.stale, |route| route.generation);
            }
            return Err(ended);
        }
        let push = wire::push::<ConsumePush<'_>>(&frame.meta).map_err(broken)?;
        let messages = unpack(&push, &frame.data, self.station.index).map_err(broken)?;
        let lock = Duration::from_millis(push.lock_ms.into());
        let now = Instant::now();
        let mut told = Vec::new();
        let mut desk = self.station.desk();
        for (record, delivery) in messages {
            let key = record.key().map(|key| HashVersion::CURRENT.hash(key));
            let place = (record.offset().get(), delivery.attempt);
            let arrival = desk.arrive(place, key, lock, now, &mut told);
            let Arrival::New(receipt) = arrival else {
                continue;
            };
            Metrics::count(&self.shared.metrics.received);
            let message = QueueMessage::new(
                record,
                &delivery,
                key,
                receipt,
                Arc::clone(&self.station),
                Arc::clone(&self.shared),
            );
            // `run` stops this task when the consumer is gone.
            let _ = self.events.send(Event::Message(message));
        }
        if self.shared.stopping().is_some() {
            // It crossed the word that no more are wanted.
            desk.release_untaken();
        }
        let held = desk.len();
        drop(desk);
        self.station.tell(&self.shared, told);
        self.station.changed.notify_one();
        self.shared
            .note(&self.station, held, Some(push.ready), None);
        Ok(())
    }
}

impl Drop for Attendant {
    fn drop(&mut self) {
        self.shared.live.send_modify(|live| *live -= 1);
    }
}

impl Station {
    /// What the server may hand out over an attachment, while `strangers`
    /// came over earlier ones.
    fn capacity(&self, shared: &Shared, strangers: usize) -> Credits {
        let room = self.room.load(Ordering::Relaxed);
        let records = room.saturating_sub(u32::try_from(strangers).unwrap_or(u32::MAX));
        credits(records, shared.settings.max_in_flight, shared.share.bytes())
    }
}

fn room_of<'a>(rooms: &'a mut [Room], station: &Station) -> Option<&'a mut Room> {
    let mut rooms = rooms.iter_mut();
    rooms.find(|room| room.station.uid == station.uid)
}

/// Room for `records` of the `total` a consumer may hold, with their part of
/// its `bytes`.
fn credits(records: u32, total: u32, bytes: u64) -> Credits {
    let part = u128::from(bytes) * u128::from(records) / u128::from(total.max(1));
    Credits::new(records, u64::try_from(part).unwrap_or(u64::MAX).max(1))
}

/// Reads the messages of a push: every record with how it was handed out.
pub(crate) fn unpack(
    push: &ConsumePush<'_>,
    data: &Bytes,
    partition: u32,
) -> Result<Vec<(Record, Delivery)>, String> {
    let mut messages = Vec::new();
    let mut rest = data.clone();
    for _ in 0..push.batch_count {
        let decoded = batch::decode(&rest, push.partition_uid, &Limits::DEFAULT)
            .map_err(|e| format!("it handed out a batch that is not valid: {e}"))?;
        let Decoded::Batch(view, len) = decoded else {
            return Err("it handed out part of a batch".into());
        };
        let place = Place {
            partition,
            base_offset: view.base_offset(),
            base_timestamp: view.base_timestamp(),
            append_time: view
                .attributes()
                .is_log_append_time()
                .then(|| view.max_timestamp()),
            from: Offset::ZERO,
        };
        let raw = rest.slice(MIN_BATCH_LEN..len);
        records_in(view.packed(), &raw, &place, &mut |record| {
            messages.push(record);
        })?;
        let _ = rest.split_to(len);
    }
    if !rest.is_empty() {
        return Err("it handed out bytes that belong to no batch".into());
    }
    let mut listed = push.deliveries.iter().flat_map(|delivery| {
        let base = delivery.base_offset.get();
        (0..u64::from(delivery.count)).map(move |n| (base.saturating_add(n), delivery))
    });
    let found = messages.len();
    let matched: Vec<_> = messages
        .into_iter()
        .map_while(|record| {
            let (offset, delivery) = listed.next()?;
            (offset == record.offset().get()).then_some((record, delivery))
        })
        .collect();
    if matched.len() != found || listed.next().is_some() {
        return Err("it handed out other messages than it said".into());
    }
    Ok(matched)
}

/// Resolves once a consumer that stops, or is gone, is done with the
/// partition.
async fn wind_up(shared: &Shared, station: &Station, events: &mpsc::UnboundedSender<Event>) {
    let deadline = tokio::select! {
        deadline = shared.stopped() => deadline,
        () = events.closed() => {
            shared.stop();
            shared.stopped().await
        }
    };
    station.desk().release_untaken();
    station.changed.notify_one();
    let every = Duration::from_millis(5);
    let waits = || Instant::now() < deadline || shared.handling.load(Ordering::Acquire);
    while !station.desk().is_settled() && waits() {
        sleep(every).await;
    }
    // What the application still has goes back when the consumer detaches.
    let told = async {
        while !station.desk().is_told() {
            sleep(every).await;
        }
    };
    // Whatever is not told by then never will be.
    let _ = timeout(LAST_WORDS, told).await;
}

/// Tells the server what the application decided, renews locks, and changes
/// the room, until the subscription is gone.
async fn report(
    shared: &Shared,
    station: &Station,
    mut seats: watch::Receiver<Option<Seat>>,
) -> Error {
    let mut backoff = Backoff::new(shared.cluster.settings.reconnect_backoff);
    // Since the attachment began, whose number another connection has too.
    let mut told: Option<(Arc<Conn>, RequestId, Credits)> = None;
    loop {
        let seat = seats.borrow_and_update().clone();
        let seat = seat.filter(|seat| seat.conn.is_open());
        let mut heard = Vec::new();
        let (lines, capacity, room) = {
            let mut desk = station.desk();
            let now = Instant::now();
            let capacity = seat.as_ref().and_then(|seat| {
                let known = told
                    .as_ref()
                    .filter(|(conn, id, _)| Arc::ptr_eq(conn, &seat.conn) && *id == seat.id)
                    .map_or(seat.told, |(_, _, told)| *told);
                let wanted = station.capacity(shared, desk.strangers());
                (wanted != known).then_some(wanted)
            });
            let room = station.room.load(Ordering::Relaxed);
            let lines = if desk.wants_to_send(now) {
                desk.next(now, &mut heard)
            } else {
                Vec::new()
            };
            (lines, capacity, room)
        };
        station.tell(shared, heard);
        if seat.is_some() && capacity.is_none() {
            // An attachment that began with this room says as much as an
            // answer to a change of it.
            shared.confirm(station, room);
        }
        if lines.is_empty() && capacity.is_none() {
            let next = station.desk().next_touch();
            let doubts = shared.doubts(station);
            tokio::select! {
                () = station.changed.notified() => {}
                _ = seats.changed() => {}
                () = sleep_until(next.unwrap_or_else(Instant::now)), if next.is_some() => {}
                () = sleep(TURN), if doubts => {
                    let held = station.desk().len();
                    shared.note(station, held, Some(0), None);
                }
            }
            continue;
        }
        match send(shared, station, seat.as_ref(), &lines, capacity).await {
            Ok(lost) => {
                backoff.reset();
                let mut heard = Vec::new();
                let (held, missed) = {
                    let mut desk = station.desk();
                    let missed = if lines.is_empty() {
                        0
                    } else {
                        desk.answered(&lost, &mut heard)
                    };
                    (desk.len(), missed)
                };
                shared.metrics.lost.fetch_add(missed, Ordering::Relaxed);
                station.tell(shared, heard);
                if let (Some(seat), Some(capacity)) = (seat, capacity) {
                    told = Some((seat.conn, seat.id, capacity));
                }
                let confirmed = capacity.map(|_| room);
                shared.note(station, held, None, confirmed);
            }
            Err(failure) => {
                let mut heard = Vec::new();
                if !lines.is_empty() {
                    station.desk().failed(failure.arrived, &mut heard);
                }
                station.tell(shared, heard);
                if !failure.retry {
                    return failure.error;
                }
                tracing::debug!(
                    stream = %shared.stream,
                    partition = station.index,
                    error = %failure.error,
                    "could not settle messages; trying again"
                );
                sleep(backoff.next(failure.after)).await;
            }
        }
    }
}

/// Why a settlement had no answer.
struct Unsettled {
    error: Error,
    retry: bool,
    /// Whether the server may have it.
    arrived: bool,
    after: Option<Duration>,
}

/// Sends settlements and a change of the capacity, and returns which messages
/// were lost.
async fn send(
    shared: &Shared,
    station: &Station,
    seat: Option<&Seat>,
    lines: &[Line],
    capacity: Option<Credits>,
) -> Result<Vec<(u64, u32)>, Unsettled> {
    let from_call = |error: CallError| Unsettled {
        arrived: matches!(error, CallError::NoAnswer(_)),
        retry: true,
        after: None,
        error: error.into_error(),
    };
    let conn = match seat {
        Some(seat) => Arc::clone(&seat.conn),
        // Any shard passes a settlement on.
        None => shared
            .cluster
            .any()
            .await
            .map_err(|error| from_call(CallError::NotSent(error)))?,
    };
    let settlements: Vec<_> = lines.iter().map(settlement).collect();
    let request = SettleRequest::new(
        station.uid,
        shared.uid,
        List::new(&settlements),
        seat.zip(capacity)
            .map(|(seat, capacity)| ConsumerCapacity::new(seat.id, capacity)),
    );
    let limit = shared.cluster.settings.request_timeout;
    let answer = conn
        .call(&request, "Settle", limit)
        .await
        .map_err(from_call)?;
    let refusal = match wire::response::<SettleResponse<'_>>(&answer.meta) {
        Ok(Ok(response))
            if response.status.is_ok() || response.status.code == ErrorCode::LOCK_LOST =>
        {
            let lost = response.lost.iter();
            return Ok(lost
                .map(|range| (range.base_offset.get(), range.count))
                .collect());
        }
        Ok(Ok(response)) => Refusal::new(
            response.status.code,
            response.status.message,
            response.status.retry_after_ms,
        ),
        Ok(Err(refusal)) => refusal,
        Err(message) => {
            return Err(Unsettled {
                error: Error::Protocol {
                    address: conn.address().to_owned(),
                    message,
                },
                retry: false,
                arrived: true,
                after: None,
            });
        }
    };
    Err(refused(refusal))
}

fn refused(refusal: Refusal) -> Unsettled {
    let after = refusal
        .retry_after_ms
        .map(|ms| Duration::from_millis(ms.into()));
    Unsettled {
        retry: !matches!(refusal.code.class(), None | Some(ErrorClass::Fatal)),
        // It was refused as a whole.
        arrived: false,
        after,
        error: refusal.into_error("Settle"),
    }
}

fn settlement(line: &Line) -> Settlement<'_> {
    let ms = |wait: &Duration| u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
    let verdict = match &line.what {
        What::Settle(Verdict::Ack) => api::Verdict::Ack,
        What::Settle(Verdict::AckThrough) => api::Verdict::AckThrough,
        What::Settle(Verdict::Nack(wait)) => api::Verdict::Nack(wait.as_ref().map(ms)),
        What::Settle(Verdict::Release) => api::Verdict::Release,
        What::Settle(Verdict::Reject(why)) => api::Verdict::Reject(why.as_deref()),
        What::Touch(lock) => {
            let ms = |lock: &Duration| u32::try_from(lock.as_millis()).unwrap_or(u32::MAX);
            api::Verdict::Touch(lock.as_ref().map(ms))
        }
    };
    Settlement::new(Offset::new(line.base), line.count, line.attempt, verdict)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "a test fails by panicking")]
mod tests {
    use deras_embedded::Broker;

    use super::*;
    use crate::Client;
    use crate::config::Layers;

    #[test]
    fn a_part_of_the_room_comes_with_its_part_of_the_bytes() {
        assert_eq!(credits(25, 100, 1000), Credits::new(25, 250));
        assert_eq!(credits(0, 100, 1000), Credits::new(0, 1));
        assert_eq!(credits(0, 0, 1000), Credits::new(0, 1));
    }

    /// Others take messages that this consumer was told of, and nobody says so.
    #[tokio::test]
    async fn messages_that_do_not_come_are_not_waited_for() {
        let broker = Broker::start().await.unwrap();
        let client = Client::builder(&broker.url()).environment(false);
        let client = client.connect().await.unwrap();
        let settings = QueueSettings {
            max_in_flight: 4,
            ..Layers::new().queue().unwrap()
        };
        let shared = Shared::new(
            Arc::clone(client.cluster()),
            ("jobs".into(), StreamUid::from_le_bytes([1; 16])),
            ("work".into(), SubscriptionUid::from_le_bytes([2; 16])),
            settings,
            Lanes::None,
            Share::new(client.budget(), 4, 400),
        );
        let uids = [3, 4].map(|n| PartitionUid::from_le_bytes([n; 16]));
        let stations = shared.add((0..).zip(uids));
        let [one, two] = &stations[..] else {
            panic!("{} partitions", stations.len());
        };
        let rooms = || stations.iter().map(|s| s.room.load(Ordering::Relaxed));
        assert_eq!(rooms().collect::<Vec<_>>(), [2, 2]);
        assert!(!shared.doubts(one));

        shared.note(one, 2, Some(50), None);
        assert_eq!(
            rooms().collect::<Vec<_>>(),
            [2, 0],
            "the other has to go first"
        );
        assert!(shared.doubts(one), "nothing is on its desk");
        assert!(!shared.doubts(two));
        shared.confirm(two, 0);
        assert_eq!(rooms().collect::<Vec<_>>(), [4, 0]);
        // The server knows of the room, and sends nothing more.
        shared.note(one, 2, None, Some(4));
        assert!(!shared.doubts(one));

        // It is full as long as it holds as much as it has room for.
        shared.note(one, 4, Some(50), None);
        let mut told = Vec::new();
        for offset in 0..4 {
            assert!(shared.doubts(one));
            let (lock, now) = (Duration::from_secs(30), Instant::now());
            let _ = one.desk().arrive((offset, 1), None, lock, now, &mut told);
        }
        assert!(!shared.doubts(one));
        shared.note(one, 4, None, Some(4));
        let waiting = |station| room_of(&mut lock(&shared.rooms), station).map(|r| r.part.waiting);
        assert_eq!((waiting(one), waiting(two)), (Some(50), Some(0)));
    }

    #[test]
    fn a_settlement_that_can_still_work_is_sent_again() {
        let retries = |code| refused(Refusal::new(code, None, Some(7)));
        let busy = retries(ErrorCode::SERVER_BUSY);
        assert!(busy.retry && !busy.arrived);
        assert_eq!(busy.after, Some(Duration::from_millis(7)));
        assert!(!retries(ErrorCode::UNKNOWN_SUBSCRIPTION).retry);
    }
}
