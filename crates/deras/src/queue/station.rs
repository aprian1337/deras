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
    self, ConsumePush, ConsumeRequest, ConsumeResponse, ConsumerCapacity, ConsumerPlace, Credits,
    Delivery, List, SettleRequest, SettleResponse, Settlement,
};
use deras_proto::batch::{self, Decoded, Limits, MIN_BATCH_LEN};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::{Kind, RequestId};
use deras_proto::route::HashVersion;
use deras_proto::{Offset, PartitionUid, StreamUid, SubscriptionUid};
use futures_util::stream::{FuturesOrdered, StreamExt as _};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::balance::{self, Part};
use super::desk::{Arrival, Desk, Fate, Lanes, Line, Receipt, Verdict, What};
use super::fates::Fates;
use super::focus::{Focus, Homes};
use super::message::{QueueMessage, Ticket};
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
const TURN: Duration = Duration::from_millis(TURN_MS);
const TURN_MS: u64 = 100;

/// How long messages wait for room before consumers that look after other
/// partitions help with them, and how long these do so after the last of them.
/// Those that look after the partition are through with a burst by then.
const LONG: Duration = Duration::from_secs(1);

/// The room of a partition that is enough for the messages of a while.
const PATIENT: u32 = 8;

/// How long messages may take to come where there is new room for them,
/// before others are believed to have taken them.
const ARRIVES: Duration = Duration::from_millis(10);

/// How long a change of the room waits for settlements to go with.
const COMPANY: Duration = Duration::from_millis(1);

/// How long what was decided may still take to reach the server once the
/// consumer has stopped.
const LAST_WORDS: Duration = Duration::from_secs(10);

/// What becomes of a settlement of a message that is not held any more.
const LOST: Fate = Fate::Lost { unsure: false };

/// Who waits to hear whether a settlement counted.
#[derive(Debug)]
pub(super) enum Waiter {
    /// It is noted where the message came from.
    Settled { place: usize, fates: Arc<Fates> },
    /// A message can be renewed many times, so each has its own.
    Renewed(oneshot::Sender<Result<Fate, Error>>),
}

impl Waiter {
    fn tell(mut self, result: Result<Fate, &Error>) {
        match &mut self {
            Self::Settled { place, fates } => match result {
                Ok(fate) => fates.tell(*place, fate),
                Err(error) => fates.end(*place, error),
            },
            Self::Renewed(sender) => {
                let (nobody, _) = oneshot::channel();
                // Mostly nobody waits.
                let _ = core::mem::replace(sender, nobody).send(result.map_err(Error::clone));
            }
        }
    }
}

impl Drop for Waiter {
    /// Nobody waits for good, whatever happens.
    fn drop(&mut self) {
        if let Self::Settled { place, fates } = self {
            fates.end(*place, &Error::Closed);
        }
    }
}

/// Where messages that came together came from.
#[derive(Debug)]
pub(super) struct Origin {
    pub(super) station: Arc<Station>,
    pub(super) shared: Arc<Shared>,
    /// Of their settlements.
    pub(super) fates: Arc<Fates>,
}

impl Origin {
    /// What the application hears of a settlement of the message at
    /// `offset`.
    pub(super) fn outcome(&self, offset: u64, fate: Result<Fate, Error>) -> Result<(), Error> {
        match fate? {
            Fate::Counted => Ok(()),
            Fate::Lost { unsure } => Err(Error::LockLost {
                stream: self.shared.stream.clone(),
                partition: self.station.index,
                offset: Offset::new(offset),
                unsure,
            }),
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
    /// What the servers order the consumers of each partition by.
    number: u64,
    /// How much each partition may hold.
    rooms: Mutex<Rooms>,
    /// When room was last moved to where messages wait, in milliseconds
    /// since the start, or 0 once it is spread again.
    moved_at: AtomicU64,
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
    pub(super) batches: AtomicU64,
    pub(super) searched: AtomicU64,
    pub(super) running: AtomicUsize,
}

impl Metrics {
    pub(super) fn count(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct Rooms {
    each: Vec<Room>,
    focus: Focus,
    /// The partitions it looked after when room was last divided.
    homes: Option<Homes>,
}

#[derive(Debug)]
struct Room {
    station: Arc<Station>,
    part: Part,
    /// Since when messages were said to wait although there is room.
    doubted: Option<Instant>,
    /// Since when messages wait for room.
    short_since: Option<Instant>,
    /// Until when a consumer that looks after others helps here.
    helps_until: Option<Instant>,
}

/// What to do about the room.
#[derive(Debug, PartialEq, Eq)]
enum Changes {
    /// Nothing for now.
    None,
    /// Nothing any more: it is where it belongs.
    Over,
    /// It moves to where messages wait.
    Begin(Vec<(usize, u32)>),
    /// It goes back to where it belongs.
    GoOn(Vec<(usize, u32)>),
}

impl Room {
    /// Notes what the partition holds, how many messages wait there if the
    /// server said so, and the room it believes in if it is another now.
    fn note(&mut self, held: usize, waiting: Option<u32>, confirmed: Option<u32>, now: Instant) {
        self.part.held = u32::try_from(held).unwrap_or(u32::MAX);
        match waiting {
            // More come at any moment where many came.
            Some(0) if self.part.waiting > 0 => _ = self.doubted.get_or_insert(now),
            Some(waiting) => {
                self.part.waiting = waiting;
                self.doubted = None;
            }
            None => {}
        }
        match self.part.waiting {
            0 => self.short_since = None,
            _ => _ = self.short_since.get_or_insert(now),
        }
        if let Some(confirmed) = confirmed {
            // Only now is what it had before free for others.
            self.part.room = confirmed;
            if self.part.held < confirmed {
                // The server fills it, unless others took what waited there.
                self.doubted.get_or_insert(now);
            }
        }
    }

    /// Whether messages have waited for room for this long.
    fn is_short_for(&self, time: Duration, now: Instant) -> bool {
        self.short_since.is_some_and(|since| since + time <= now)
    }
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
    Messages(Vec<QueueMessage>),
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
            number: fastrand::u64(..),
            rooms: Mutex::new(Rooms {
                each: Vec::new(),
                focus: Focus::new(Instant::now()),
                homes: None,
            }),
            moved_at: AtomicU64::new(0),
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
        let rooms = &mut lock(&self.rooms).each;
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
            doubted: None,
            short_since: None,
            helps_until: None,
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
        let mut guard = lock(&self.rooms);
        let Rooms { each, focus, homes } = &mut *guard;
        let Some(room) = room_of(each, station) else {
            return;
        };
        let now = Instant::now();
        room.note(held, waiting, confirmed, now);
        if self.stopping().is_some() {
            return;
        }
        let moved_at = self.moved_at.load(Ordering::Relaxed);
        let before = core::mem::replace(homes, focus.homes(each.len(), now));
        // Mostly nothing waits for room, and all of it stays where it is.
        if moved_at == 0 && *homes == before && each.iter().all(|room| room.part.waiting == 0) {
            return;
        }
        for room in each.iter_mut() {
            if room.doubted.is_some_and(|since| since + ARRIVES < now) {
                // The server says so if more waits without room.
                room.part.waiting = 0;
                (room.doubted, room.short_since) = (None, None);
            }
        }
        let since = now.saturating_duration_since(self.since).as_millis();
        let since = u64::try_from(since).unwrap_or(u64::MAX).max(1);
        let changes = match *homes {
            Some(homes) => self.at_home(each, homes, now),
            None => self.everywhere(each, (moved_at, since), before.is_some(), now),
        };
        match changes {
            Changes::None => return,
            Changes::Over => return self.moved_at.store(0, Ordering::Relaxed),
            Changes::Begin(_) => self.moved_at.store(since, Ordering::Relaxed),
            // From when on it is over does not change.
            Changes::GoOn(_) => {
                _ = self
                    .moved_at
                    .compare_exchange(0, since, Ordering::Relaxed, Ordering::Relaxed);
            }
        }
        let (Changes::Begin(changes) | Changes::GoOn(changes)) = changes else {
            return;
        };
        for (at, share) in changes {
            let room = &mut each[at];
            // The server may believe more from the moment it is told.
            room.part.room = room.part.room.max(share);
            if room.station.room.swap(share, Ordering::Relaxed) != share {
                room.station.changed.notify_one();
            }
        }
    }

    /// The room to change for a consumer that takes messages from everywhere.
    /// Room moved at the first of two times, and the second is now.
    fn everywhere(
        &self,
        rooms: &[Room],
        (moved_at, since): (u64, u64),
        comes_from_home: bool,
        now: Instant,
    ) -> Changes {
        // A burst is over before room that moves would help, and what moved is
        // missing where it was.
        let patience = if self.is_patient(rooms.len()) {
            TURN
        } else {
            Duration::ZERO
        };
        let part = |room: &Room| Part {
            waiting: if room.is_short_for(patience, now) {
                room.part.waiting
            } else {
                0
            },
            ..room.part
        };
        let mut parts: Vec<_> = rooms.iter().map(part).collect();
        let total = self.settings.max_in_flight;
        if !patience.is_zero() && balance::is_level(total, &parts, moved_at != 0) {
            for part in &mut parts {
                part.waiting = 0;
            }
        }
        if parts.iter().any(|part| part.waiting > 0) {
            let turn = usize::try_from(since / TURN_MS).unwrap_or(0) + self.first;
            Changes::Begin(balance::plan(total, &parts, turn))
        } else if !comes_from_home && (moved_at == 0 || since < moved_at + TURN_MS) {
            Changes::None
        } else {
            balance::spread(total, &parts, self.first).map_or(Changes::Over, Changes::GoOn)
        }
    }

    /// The room to change for a consumer that looks after some partitions. It
    /// helps with others where messages wait for long while it has little to
    /// do.
    fn at_home(&self, rooms: &mut [Room], homes: Homes, now: Instant) -> Changes {
        let total = self.settings.max_in_flight;
        let held: u32 = rooms.iter().map(|room| room.part.held).sum();
        let own_waits = |(at, room): (usize, &Room)| homes.has(at) && room.part.waiting > 0;
        let has_time = held < total / 2 && !rooms.iter().enumerate().any(own_waits);
        let mut need = Vec::new();
        for (at, room) in rooms.iter_mut().enumerate() {
            let helps = room.helps_until.is_some_and(|until| now < until);
            if has_time && (helps || room.is_short_for(LONG, now)) && room.part.waiting > 0 {
                room.helps_until = Some(now + LONG);
            }
            if !homes.has(at) && room.helps_until.is_some_and(|until| now < until) {
                need.push(at);
            }
        }
        let parts: Vec<_> = rooms.iter().map(|room| room.part).collect();
        match balance::go_home(total, &parts, homes, &need) {
            Some(changes) => Changes::GoOn(changes),
            None if need.is_empty() => Changes::Over,
            None => Changes::None,
        }
    }

    /// Notes that none of those that were said to wait came.
    fn none_waits(&self, station: &Station) {
        if let Some(room) = room_of(&mut lock(&self.rooms).each, station) {
            room.part.waiting = 0;
            (room.doubted, room.short_since) = (None, None);
        }
        self.note(station, station.desk().len(), None, None);
    }

    /// Whether each of `partitions` has room enough, if they share it evenly,
    /// that messages which wait there for a moment are no reason to move it.
    fn is_patient(&self, partitions: usize) -> bool {
        let partitions = u32::try_from(partitions).unwrap_or(u32::MAX).max(1);
        self.settings.max_in_flight / partitions >= PATIENT
    }

    /// When messages that wait for room have waited long enough for it to
    /// move, unless they have already.
    fn patience_ends(&self, station: &Station, now: Instant) -> Option<Instant> {
        let mut rooms = lock(&self.rooms);
        let patience = if rooms.homes.is_some() { LONG } else { TURN };
        let since = room_of(&mut rooms.each, station)?.short_since?;
        Some(since + patience).filter(|&at| at > now)
    }

    /// Whether messages are said to wait where there is room for them. The
    /// server is about to send them, or others took them.
    fn doubts(&self, station: &Station) -> bool {
        let held = station.desk().len();
        let waits = |room: &mut Room| {
            room.part.waiting > 0 && held < usize::try_from(room.part.room).unwrap_or(usize::MAX)
        };
        room_of(&mut lock(&self.rooms).each, station).is_some_and(waits)
    }

    /// Notes that the server believes in no more room than `room`, if that
    /// is news.
    fn confirm(&self, station: &Station, room: u32) {
        let known = room_of(&mut lock(&self.rooms).each, station).map(|room| room.part.room);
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
            for room in &lock(&self.rooms).each {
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
            .each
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
        let (noted, is_news) = {
            let mut desk = self.desk();
            let noted = desk.settle(receipt, verdict, tell);
            (noted, desk.is_news())
        };
        match noted {
            Ok(()) => {
                Metrics::count(counter);
                if is_news {
                    self.changed.notify_one();
                }
            }
            Err(tell) => {
                Metrics::count(&shared.metrics.lost);
                tell_all(tell.map(|tell| (tell, LOST)));
            }
        }
    }

    /// Has the lock of a message start again.
    pub(super) fn touch(&self, receipt: Receipt, lock: Option<Duration>, tell: Waiter) {
        let noted = self.desk().touch(receipt, lock, Some(tell));
        match noted {
            Ok(()) => self.changed.notify_one(),
            Err(tell) => tell_all(tell.map(|tell| (tell, LOST))),
        }
    }
}

/// Tells those who wait what became of their settlements.
fn tell_all(told: impl IntoIterator<Item = (Waiter, Fate)>) {
    for (waiter, fate) in told {
        waiter.tell(Ok(fate));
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
            waiter.tell(Err(&error));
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
        let mut request = ConsumeRequest::new(self.station.uid, shared.uid, capacity, lock_ms);
        request.member = Some(shared.number);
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
        if let Some(ConsumerPlace {
            consumers, place, ..
        }) = push.place
        {
            lock(&self.shared.rooms).focus.stands(place, consumers);
        }
        let lock_for = Duration::from_millis(push.lock_ms.into());
        let now = Instant::now();
        let origin = Arc::new(Origin {
            station: Arc::clone(&self.station),
            shared: Arc::clone(&self.shared),
            fates: Arc::new(Fates::new(messages.len())),
        });
        let mut arrived = Vec::with_capacity(messages.len());
        let mut told = Vec::new();
        let mut desk = self.station.desk();
        for (place, (record, delivery)) in messages.into_iter().enumerate() {
            let key = record.key().map(|key| HashVersion::CURRENT.hash(key));
            let id = (record.offset().get(), delivery.attempt);
            let arrival = desk.arrive(id, key, lock_for, now, &mut told);
            let Arrival::New(receipt) = arrival else {
                continue;
            };
            let ticket = Ticket {
                receipt,
                key,
                place,
                origin: Arc::clone(&origin),
            };
            arrived.push(QueueMessage::new(record, &delivery, ticket));
        }
        let count = u64::try_from(arrived.len()).unwrap_or(u64::MAX);
        let received = &self.shared.metrics.received;
        received.fetch_add(count, Ordering::Relaxed);
        if self.shared.stopping().is_some() {
            // It crossed the word that no more are wanted.
            desk.release_untaken();
        }
        let held = desk.len();
        drop(desk);
        if let Ok(partition) = usize::try_from(self.station.index) {
            lock(&self.shared.rooms).focus.arrived(partition, count);
        }
        if !arrived.is_empty() {
            // `run` stops this task when the consumer is gone.
            let _ = self.events.send(Event::Messages(arrived));
        }
        tell_all(told);
        self.station.changed.notify_one();
        // What is ready while there is room is on its way, to this consumer or
        // to another, and needs no room moved here.
        let has_room = u32::try_from(held).is_ok_and(|held| held < self.station.room());
        let waiting = if has_room { 0 } else { push.ready };
        self.shared.note(&self.station, held, Some(waiting), None);
        Ok(())
    }
}

impl Drop for Attendant {
    fn drop(&mut self) {
        self.shared.live.send_modify(|live| *live -= 1);
    }
}

impl Station {
    /// The messages of the partition that the consumer is to hold at most.
    fn room(&self) -> u32 {
        self.room.load(Ordering::Relaxed)
    }

    /// What the server may hand out over an attachment, while `strangers`
    /// came over earlier ones.
    fn capacity(&self, shared: &Shared, strangers: usize) -> Credits {
        let room = self.room();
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
    let mut listed = push.deliveries.iter().flat_map(|delivery| {
        let base = delivery.base_offset.get();
        (0..u64::from(delivery.count)).map(move |n| (base.saturating_add(n), delivery))
    });
    let count: usize = push.deliveries.iter().map(|run| run.count as usize).sum();
    // Each takes a byte at least.
    let mut messages = Vec::with_capacity(count.min(data.len()));
    let mut is_listed = true;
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
        records_in(
            view.packed(),
            &raw,
            &place,
            &mut |record| match listed.next() {
                Some((offset, delivery)) if is_listed && offset == record.offset().get() => {
                    messages.push((record, delivery));
                }
                _ => is_listed = false,
            },
        )?;
        let _ = rest.split_to(len);
    }
    if !rest.is_empty() {
        return Err("it handed out bytes that belong to no batch".into());
    }
    if !is_listed || listed.next().is_some() {
        return Err("it handed out other messages than it said".into());
    }
    Ok(messages)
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

/// What to tell the server next.
struct News {
    seat: Option<Seat>,
    lines: Vec<Line>,
    /// If it changes.
    capacity: Option<Credits>,
    /// What is behind the capacity.
    room: u32,
}

/// What came of [`News`].
struct Answer {
    news: News,
    /// Which messages were lost.
    result: Result<Vec<(u64, u32)>, Unsettled>,
}

/// Tells the server what the application decided, renews locks, and changes
/// the room.
struct Reporter<'a> {
    shared: &'a Shared,
    station: &'a Station,
    /// Since the attachment began, whose number another connection has too.
    told: Option<(Arc<Conn>, RequestId, Credits)>,
    /// Whether a change of the capacity is on its way.
    is_changing: bool,
    /// Since when a change of the capacity waits for something to go with.
    alone_since: Option<Instant>,
}

/// Reports until the subscription is gone.
async fn report(
    shared: &Shared,
    station: &Station,
    mut seats: watch::Receiver<Option<Seat>>,
) -> Error {
    let mut backoff = Backoff::new(shared.cluster.settings.reconnect_backoff);
    let mut reporter = Reporter {
        shared,
        station,
        told: None,
        is_changing: false,
        alone_since: None,
    };
    // Answers are heard in the order of the requests.
    let mut asked = FuturesOrdered::new();
    loop {
        let seat = seats.borrow_and_update().clone();
        if let Some(news) = reporter.next(seat.filter(|seat| seat.conn.is_open())) {
            asked.push_back(tell(shared, station, news));
        }
        let (next, is_waiting, is_full) = {
            let desk = station.desk();
            let is_full = u32::try_from(desk.len()).unwrap_or(u32::MAX) >= station.room();
            (desk.next_touch(), desk.is_waiting(), is_full)
        };
        let doubts = asked.is_empty() && shared.doubts(station);
        let short = is_full
            .then(|| shared.patience_ends(station, Instant::now()))
            .flatten();
        let company = reporter.alone_since.map(|since| since + COMPANY);
        let answer = tokio::select! {
            // A request leaves when its answer is first looked for.
            biased;
            Some(answer) = asked.next() => answer,
            () = station.changed.notified() => {
                // Mostly the application is about to decide more.
                tokio::task::yield_now().await;
                continue;
            }
            _ = seats.changed() => continue,
            // They are renewed once everything is answered.
            () = at(next), if next.is_some() && !is_waiting => continue,
            () = at(company), if company.is_some() => continue,
            () = at(short), if short.is_some() => {
                shared.note(station, station.desk().len(), None, None);
                continue;
            }
            () = sleep(TURN), if doubts => {
                shared.none_waits(station);
                continue;
            }
        };
        match reporter.hear(answer) {
            Ok(()) => backoff.reset(),
            Err(failure) if failure.retry => {
                tracing::debug!(
                    stream = %shared.stream,
                    partition = station.index,
                    error = %failure.error,
                    "could not settle messages; trying again"
                );
                sleep(backoff.next(failure.after)).await;
            }
            Err(failure) => return failure.error,
        }
    }
}

async fn at(time: Option<Instant>) {
    if let Some(time) = time {
        sleep_until(time).await;
    }
}

async fn tell(shared: &Shared, station: &Station, news: News) -> Answer {
    let result = send(shared, station, &news).await;
    Answer { news, result }
}

impl Reporter<'_> {
    /// What there is to say now, over the attachment there is.
    fn next(&mut self, seat: Option<Seat>) -> Option<News> {
        let (shared, station) = (self.shared, self.station);
        let mut heard = Vec::new();
        let mut known = Credits::new(0, 0);
        let (lines, capacity, room) = {
            let mut desk = station.desk();
            let now = Instant::now();
            let capacity = seat.as_ref().and_then(|seat| {
                known = self
                    .told
                    .as_ref()
                    .filter(|(conn, id, _)| Arc::ptr_eq(conn, &seat.conn) && *id == seat.id)
                    .map_or(seat.told, |(_, _, told)| *told);
                let wanted = station.capacity(shared, desk.strangers());
                (wanted != known).then_some(wanted)
            });
            let room = station.room.load(Ordering::Relaxed);
            (desk.next(now, &mut heard), capacity, room)
        };
        tell_all(heard);
        if self.is_changing {
            // One change after the other, so that it is known which one the
            // server believes.
            self.alone_since = None;
            return (!lines.is_empty()).then_some(News {
                seat,
                lines,
                capacity: None,
                room,
            });
        }
        if seat.is_some() && capacity.is_none() {
            // An attachment that began with this room says as much as an
            // answer to a change of it.
            shared.confirm(station, room);
        }
        if lines.is_empty() {
            if capacity.is_none() {
                self.alone_since = None;
                return None;
            }
            // Where there is some room already, more is no hurry.
            let now = Instant::now();
            let since = *self.alone_since.get_or_insert(now);
            if known.records > 0 && now < since + COMPANY {
                return None;
            }
        }
        self.alone_since = None;
        self.is_changing = capacity.is_some();
        Some(News {
            seat,
            lines,
            capacity,
            room,
        })
    }

    /// Notes what the server said to the oldest request.
    fn hear(&mut self, Answer { news, result }: Answer) -> Result<(), Unsettled> {
        let (shared, station) = (self.shared, self.station);
        let is_change = news.capacity.is_some();
        self.is_changing &= !is_change;
        let mut heard = Vec::new();
        let lost = match result {
            Ok(lost) => lost,
            Err(failure) => {
                if !news.lines.is_empty() {
                    station.desk().failed(failure.arrived, &mut heard);
                }
                tell_all(heard);
                return Err(failure);
            }
        };
        let (held, missed) = {
            let mut desk = station.desk();
            let missed = if news.lines.is_empty() {
                0
            } else {
                desk.answered(&lost, &mut heard)
            };
            (desk.len(), missed)
        };
        shared.metrics.lost.fetch_add(missed, Ordering::Relaxed);
        tell_all(heard);
        if let (Some(seat), Some(capacity)) = (news.seat, news.capacity) {
            self.told = Some((seat.conn, seat.id, capacity));
        }
        shared.note(station, held, None, is_change.then_some(news.room));
        Ok(())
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
    news: &News,
) -> Result<Vec<(u64, u32)>, Unsettled> {
    let from_call = |error: CallError| Unsettled {
        arrived: matches!(error, CallError::NoAnswer(_)),
        retry: true,
        after: None,
        error: error.into_error(),
    };
    let seat = news.seat.as_ref();
    let conn = match seat {
        Some(seat) => Arc::clone(&seat.conn),
        // Any shard passes a settlement on.
        None => shared
            .cluster
            .any()
            .await
            .map_err(|error| from_call(CallError::NotSent(error)))?,
    };
    let settlements: Vec<_> = news.lines.iter().map(settlement).collect();
    let request = SettleRequest::new(
        station.uid,
        shared.uid,
        List::new(&settlements),
        seat.zip(news.capacity)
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

    /// Messages that keep a consumer busy for a tenth of a second.
    const BUSY_SPELL: u64 = 1000;

    #[test]
    fn a_part_of_the_room_comes_with_its_part_of_the_bytes() {
        assert_eq!(credits(25, 100, 1000), Credits::new(25, 250));
        assert_eq!(credits(0, 100, 1000), Credits::new(0, 1));
        assert_eq!(credits(0, 0, 1000), Credits::new(0, 1));
    }

    #[tokio::test]
    async fn who_waits_hears_of_a_partition_that_is_gone() {
        let fates = Arc::new(Fates::new(2));
        let waiter = |place| Waiter::Settled {
            place,
            fates: Arc::clone(&fates),
        };
        waiter(0).tell(Ok(Fate::Counted));
        drop(waiter(1));
        let fate = |place| core::future::poll_fn(move |cx| fates.poll(place, cx));
        assert!(matches!(fate.clone()(0).await, Ok(Fate::Counted)));
        assert!(matches!(fate(1).await, Err(Error::Closed)));
    }

    /// A consumer that may hold `max_in_flight` messages of two partitions.
    async fn two_partitions(broker: &Broker, max_in_flight: u32) -> (Shared, Vec<Arc<Station>>) {
        partitions(broker, max_in_flight, 2).await
    }

    async fn partitions(
        broker: &Broker,
        max_in_flight: u32,
        partitions: u8,
    ) -> (Shared, Vec<Arc<Station>>) {
        let client = Client::builder(&broker.url()).environment(false);
        let client = client.connect().await.unwrap();
        let settings = QueueSettings {
            max_in_flight,
            ..Layers::new().queue().unwrap()
        };
        let shared = Shared::new(
            Arc::clone(client.cluster()),
            ("jobs".into(), StreamUid::from_le_bytes([1; 16])),
            ("work".into(), SubscriptionUid::from_le_bytes([2; 16])),
            settings,
            Lanes::None,
            Share::new(client.budget(), max_in_flight, 400),
        );
        let uids = (0..partitions).map(|n| PartitionUid::from_le_bytes([n + 3; 16]));
        let stations = shared.add((0..).zip(uids));
        (shared, stations)
    }

    #[tokio::test]
    async fn room_moves_once_messages_have_waited_for_it_for_a_while() {
        let broker = Broker::start().await.unwrap();
        let (shared, stations) = two_partitions(&broker, 16).await;
        let rooms = || stations.iter().map(|s| s.room());
        let one = &stations[0];

        shared.note(one, 8, Some(50), None);
        assert_eq!(rooms().collect::<Vec<_>>(), [8, 8], "a moment is no reason");
        let now = Instant::now();
        let ends = shared.patience_ends(one, now).unwrap();
        assert!(now < ends && ends <= now + TURN);
        assert_eq!(shared.patience_ends(one, ends), None, "it is over");
        assert_eq!(shared.patience_ends(&stations[1], now), None);
        // They went to others meanwhile, so it begins again.
        shared.none_waits(one);
        assert_eq!(shared.patience_ends(one, now), None);

        shared.note(one, 8, Some(50), None);
        tokio::time::sleep(TURN + Duration::from_millis(1)).await;
        assert_eq!(shared.patience_ends(one, Instant::now()), None);
        // Half of it is held, and what waits is no backlog.
        shared.note(one, 8, None, None);
        assert_eq!(rooms().collect::<Vec<_>>(), [8, 8]);
        shared.note(one, 8, Some(16 * 8), None);
        assert_eq!(rooms().collect::<Vec<_>>(), [8, 0]);
    }

    #[tokio::test]
    async fn a_busy_consumer_looks_after_some_partitions_and_helps_with_others() {
        let broker = Broker::start().await.unwrap();
        let (shared, stations) = partitions(&broker, 16, 16).await;
        let rooms = || stations.iter().map(|s| s.room()).collect::<Vec<_>>();
        let with = |homes: u32, other: u32| {
            let room = |at| match at {
                0 => other,
                4..8 => homes,
                _ => 0,
            };
            (0..16).map(room).collect::<Vec<_>>()
        };
        // The server hears of less room before others get it.
        let confirm = || {
            for _ in 0..2 {
                for station in &stations {
                    shared.confirm(station, station.room());
                }
            }
        };
        let busy = async || {
            lock(&shared.rooms).focus.arrived(5, BUSY_SPELL);
            tokio::time::sleep(Duration::from_millis(101)).await;
            shared.note(&stations[5], 0, None, None);
        };
        busy().await;
        assert_eq!(rooms(), [1; 16], "it knows of no others");
        // Four of sixteen are its own, from the fifth on.
        lock(&shared.rooms).focus.stands(1, 40);
        busy().await;
        confirm();
        assert_eq!(rooms(), with(4, 0));

        // The others look after what waits elsewhere, unless it takes long.
        let began = Instant::now();
        shared.note(&stations[0], 0, Some(9), None);
        let ends = shared.patience_ends(&stations[0], began).unwrap();
        assert!(ends > began + TURN && ends <= Instant::now() + LONG);
        while began.elapsed() + Duration::from_millis(150) < LONG {
            busy().await;
            assert_eq!(rooms(), with(4, 0));
        }
        // It has no time as long as there is enough to do at home.
        shared.note(&stations[4], 8, None, None);
        tokio::time::sleep_until(began + LONG + Duration::from_millis(1)).await;
        busy().await;
        assert_eq!(rooms(), with(4, 0), "it holds half of what it may");
        shared.note(&stations[4], 0, Some(1), None);
        assert_eq!(rooms(), with(4, 0), "messages wait at home");
        lock(&shared.rooms).each[4].part.waiting = 0;
        shared.note(&stations[4], 0, None, None);
        confirm();
        assert_eq!(rooms(), with(2, 8));
        // It goes on for a while after the last message.
        shared.none_waits(&stations[0]);
        assert_eq!(rooms(), with(2, 8));
        lock(&shared.rooms).each[0].helps_until = Some(Instant::now());
        shared.note(&stations[0], 0, None, None);
        confirm();
        assert_eq!(rooms(), with(4, 0));

        // Who has less to do takes messages from everywhere again.
        tokio::time::sleep(LONG + Duration::from_millis(1)).await;
        shared.note(&stations[5], 0, None, None);
        confirm();
        assert_eq!(rooms(), [1; 16]);
    }

    #[tokio::test]
    async fn a_room_is_doubted_only_where_messages_may_still_come() {
        let broker = Broker::start().await.unwrap();
        let (shared, _stations) = two_partitions(&broker, 16).await;
        let mut guard = lock(&shared.rooms);
        let room = &mut guard.each[0];
        let now = Instant::now();
        room.note(0, Some(0), None, now);
        assert_eq!((room.doubted, room.short_since), (None, None));
        room.note(8, None, Some(8), now);
        assert_eq!(room.doubted, None, "it is full");
        room.note(7, None, Some(8), now);
        assert_eq!(room.doubted, Some(now));
        room.note(7, Some(5), None, now);
        assert_eq!((room.doubted, room.short_since), (None, Some(now)));
        room.note(7, Some(0), None, now);
        assert_eq!((room.doubted, room.short_since), (Some(now), Some(now)));
        assert!(room.is_short_for(TURN, now + TURN));
        assert!(!room.is_short_for(TURN, now + TURN - Duration::from_nanos(1)));
    }

    #[tokio::test]
    async fn room_stays_or_moves_on_time() {
        let broker = Broker::start().await.unwrap();
        let (shared, _stations) = two_partitions(&broker, 16).await;
        let mut guard = lock(&shared.rooms);
        let rooms = &mut guard.each;
        let now = Instant::now();
        // A backlog that has just come.
        rooms[0].note(8, Some(1000), None, now);
        let plan = Changes::Begin(vec![(1, 0)]);
        for (at, changes) in [(now, Changes::None), (now + TURN, plan)] {
            assert_eq!(shared.everywhere(rooms, (0, 1), false, at), changes);
        }
        // Nothing waits, and room is elsewhere since a while.
        rooms[0].note(0, Some(1), None, now);
        rooms[0].part.waiting = 0;
        rooms[0].short_since = None;
        rooms[1].part.room = 0;
        let back = || Changes::GoOn(vec![(1, 8)]);
        for (times, home, changes) in [
            ((0, 1000), false, Changes::None),
            ((0, 1000), true, back()),
            ((901, 1000), false, Changes::None),
            ((901, 1000), true, back()),
            ((500, 1000), false, back()),
        ] {
            let found = shared.everywhere(rooms, times, home, now);
            assert_eq!(found, changes, "{times:?} {home}");
        }
        rooms[1].part.room = 8;
        let found = shared.everywhere(rooms, (500, 1000), false, now);
        assert_eq!(found, Changes::Over);
    }

    #[tokio::test]
    async fn a_consumer_helps_until_a_second_after_the_last_message() {
        let broker = Broker::start().await.unwrap();
        let (shared, _stations) = partitions(&broker, 16, 16).await;
        let mut guard = lock(&shared.rooms);
        let rooms = &mut guard.each;
        // Of 16, it has the four from the fifth on.
        let homes = Homes::of(1, 40, 16).unwrap();
        let now = Instant::now();
        let moment = Duration::from_nanos(1);
        for (at, room) in rooms.iter_mut().enumerate() {
            room.part.room = if homes.has(at) { 4 } else { 0 };
        }
        assert_eq!(shared.at_home(rooms, homes, now), Changes::Over);
        rooms[0].note(0, Some(3), None, now);
        let found = shared.at_home(rooms, homes, now + LONG - moment);
        assert_eq!(found, Changes::Over);
        let went = |at: Instant, rooms: &mut [Room]| {
            shared.at_home(rooms, homes, at);
            rooms[0].helps_until
        };
        assert_eq!(went(now + LONG, rooms), Some(now + LONG * 2));
        // Messages wait again for a moment, and it still helps.
        rooms[0].short_since = Some(now + LONG);
        let until = now + LONG * 3 - moment;
        assert_eq!(went(now + LONG * 2 - moment, rooms), Some(until));
        // None wait any more, so it does not go on for longer.
        rooms[0].part.waiting = 0;
        assert_eq!(went(until - moment, rooms), Some(until));
        // Room is on its way.
        for room in &mut *rooms {
            room.part.room = 0;
        }
        (rooms[0].part.room, rooms[4].part.room) = (8, 2);
        (rooms[5].part.room, rooms[6].part.room, rooms[7].part.room) = (2, 2, 2);
        let found = shared.at_home(rooms, homes, until - moment);
        assert_eq!(found, Changes::None);
        let found = shared.at_home(rooms, homes, until);
        assert!(matches!(found, Changes::GoOn(_)), "it is over: {found:?}");
        // As it was over for a moment, the next message starts it again.
        rooms[0].part.waiting = 1;
        rooms[0].short_since = Some(until);
        assert_eq!(went(until, rooms), Some(until));
    }

    #[tokio::test]
    async fn messages_that_do_not_come_are_not_waited_for() {
        let broker = Broker::start().await.unwrap();
        let (shared, stations) = two_partitions(&broker, 4).await;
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
        assert!(shared.doubts(one), "they may be on their way");
        tokio::time::sleep(ARRIVES + Duration::from_millis(1)).await;
        shared.note(two, 0, None, None);
        assert!(!shared.doubts(one));

        // Nobody is at work that would find that out.
        shared.note(one, 2, Some(50), None);
        shared.note(one, 2, Some(0), None);
        assert!(shared.doubts(one));
        shared.none_waits(one);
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
        let waiting =
            |station| room_of(&mut lock(&shared.rooms).each, station).map(|r| r.part.waiting);
        assert_eq!((waiting(one), waiting(two)), (Some(50), Some(0)));

        // Both get as much again once nothing waits, and it is time to move
        // room.
        shared.none_waits(one);
        tokio::time::sleep(Duration::from_millis(TURN_MS + 1)).await;
        shared.note(two, 0, None, None);
        assert_eq!(rooms().collect::<Vec<_>>(), [2, 0]);
        shared.note(one, 1, None, Some(2));
        assert_eq!(rooms().collect::<Vec<_>>(), [2, 2]);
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
