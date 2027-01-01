// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A member of a consumer group: a task that stays joined, takes and gives
//! up partitions as the server says, and commits (ADR 0019).

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use deras_proto::api::{
    CommitRequest, CommitResponse, GroupHeartbeatRequest, GroupHeartbeatResponse, GroupRead,
    JoinGroupPush, JoinGroupRequest, JoinGroupResponse, List, OwnedPartition,
};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::Kind;
use deras_proto::{MemberId, Offset, PartitionUid, SubscriptionUid};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, timeout, timeout_at};

use super::super::follow::{Event, Follower, Shared, Track};
use super::Revoked;
use crate::cluster::PartitionRoute;
use crate::config::ConsumerSettings;
use crate::conn::{Subscription, SubscriptionEvent};
use crate::retry::Backoff;
use crate::wire::{self, Refusal};
use crate::{Error, lock};

type Hook<T> = Arc<dyn Fn(T) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// What the application wants to be told.
#[derive(Clone, Default)]
pub(super) struct Hooks {
    pub(super) assign: Option<Hook<Vec<u32>>>,
    pub(super) revoke: Option<Hook<Revoked>>,
}

/// A partition the member has.
#[derive(Debug)]
pub(super) struct Held {
    pub(super) epoch: u64,
    pub(super) track: Arc<Track>,
    uid: PartitionUid,
    /// The offset committed last, as far as this member knows.
    committed: AtomicU64,
    committing: AtomicBool,
    /// Whether another member has it now.
    pub(super) lost: AtomicBool,
}

impl Held {
    /// The offset to commit, if there is news.
    fn due(&self) -> Option<Offset> {
        let done = self.track.position.load(Ordering::Relaxed);
        let is_news = done > self.committed.load(Ordering::Relaxed);
        is_news.then(|| Offset::new(done))
    }
}

/// A member as its task and the application both see it.
pub(crate) struct Group {
    pub(super) shared: Arc<Shared>,
    pub(super) name: String,
    pub(super) uid: SubscriptionUid,
    pub(super) member: MemberId,
    pub(super) instance: Option<String>,
    pub(super) settings: ConsumerSettings,
    pub(super) hooks: Hooks,
    /// The partitions it has not given up, by index.
    pub(super) held: Mutex<BTreeMap<u32, Arc<Held>>>,
    /// Whether a handler runs, whose last word a partition waits for, and
    /// whose work is committed by itself.
    pub(super) handles: AtomicBool,
    /// When handlers have to be done, once it stops.
    stop: watch::Sender<Option<Instant>>,
    /// Whether its task has ended.
    ended: watch::Sender<bool>,
}

/// What the task tells the consumer, ahead of any batch.
pub(super) enum Told {
    /// Records of this partition may come.
    Added(Arc<Track>),
    /// No more of them come. The answer is due once the application is not
    /// at work on any.
    Revoked(Arc<Track>, oneshot::Sender<()>),
    /// The member is out for good.
    Failed(Error),
}

impl Group {
    pub(super) fn new(
        shared: Arc<Shared>,
        (name, uid): (String, SubscriptionUid),
        instance: Option<String>,
        settings: ConsumerSettings,
        hooks: Hooks,
    ) -> Self {
        Self {
            shared,
            name,
            uid,
            member: MemberId::new(fastrand::u128(1..)),
            instance,
            settings,
            hooks,
            held: Mutex::default(),
            handles: AtomicBool::new(false),
            stop: watch::Sender::new(None),
            ended: watch::Sender::new(false),
        }
    }

    /// Has the member leave. This returns at once.
    pub(crate) fn stop(&self) {
        let deadline = Instant::now() + self.settings.shutdown_grace;
        self.stop.send_if_modified(|stop| {
            let first = stop.is_none();
            stop.get_or_insert(deadline);
            first
        });
    }

    /// Resolves once it is to stop, with the time handlers have until.
    pub(super) async fn stopped(&self) -> Instant {
        let mut stop = self.stop.subscribe();
        let deadline = stop.wait_for(Option::is_some).await.ok();
        deadline.and_then(|at| *at).unwrap_or_else(Instant::now)
    }

    /// Resolves once it has left, and nothing of it runs any more.
    pub(crate) async fn ended(&self) {
        let _ = self.ended.subscribe().wait_for(|ended| *ended).await;
    }

    fn holds(&self) -> Vec<OwnedPartition> {
        let held = lock(&self.held);
        held.iter()
            .map(|(&index, held)| OwnedPartition::new(index, held.epoch))
            .collect()
    }

    fn has(&self, index: u32, epoch: u64) -> Option<Arc<Held>> {
        let held = lock(&self.held);
        held.get(&index).filter(|held| held.epoch == epoch).cloned()
    }

    /// Commits what the application is done with on one partition.
    async fn commit(&self, held: &Held) -> Result<(), Error> {
        match held.due() {
            Some(offset) => self.commit_at(held, offset).await,
            None => Ok(()),
        }
    }

    pub(super) async fn commit_at(&self, held: &Held, offset: Offset) -> Result<(), Error> {
        let request = CommitRequest::new(held.uid, self.uid, held.epoch, offset);
        let cluster = &self.shared.cluster;
        let committed = cluster.request("Commit", &request, read_commit).await;
        let offset = committed.inspect_err(|error| {
            if error.code() == Some(ErrorCode::MEMBER_FENCED) {
                held.lost.store(true, Ordering::Relaxed);
            }
        })?;
        held.committed.fetch_max(offset.get(), Ordering::Relaxed);
        Ok(())
    }

    /// Commits what the application is done with on all of these, and says
    /// what went wrong first.
    pub(super) async fn commit_all(self: &Arc<Self>, held: Vec<Arc<Held>>) -> Result<(), Error> {
        let mut commits = JoinSet::new();
        for held in held {
            let group = Arc::clone(self);
            commits.spawn(async move { group.commit(&held).await });
        }
        let mut result = Ok(());
        while let Some(committed) = commits.join_next().await {
            result = result.and(committed.unwrap_or(Err(Error::Closed)));
        }
        result
    }
}

fn read_commit(meta: &[u8]) -> Result<Result<Offset, Refusal>, String> {
    Ok(match wire::response::<CommitResponse<'_>>(meta)? {
        Ok(response) => Refusal::from_status(&response.status).map_or(Ok(response.offset), Err),
        Err(refusal) => Err(refusal),
    })
}

fn read_heartbeat(meta: &[u8]) -> Result<Result<(), Refusal>, String> {
    Ok(match wire::response::<GroupHeartbeatResponse<'_>>(meta)? {
        Ok(response) => Refusal::from_status(&response.status).map_or(Ok(()), Err),
        Err(refusal) => Err(refusal),
    })
}

/// Why the server did not take the member in, or put it out.
struct Out {
    error: Error,
    retry: bool,
    stale: bool,
    after: Option<Duration>,
}

impl From<Error> for Out {
    fn from(error: Error) -> Self {
        Self {
            retry: error.is_retryable(),
            error,
            stale: false,
            after: None,
        }
    }
}

impl From<Refusal> for Out {
    fn from(refusal: Refusal) -> Self {
        let class = refusal.code.class();
        Self {
            // One that is not known joins again, which is what it does here.
            retry: !matches!(class, None | Some(ErrorClass::Fatal))
                || refusal.code == ErrorCode::UNKNOWN_MEMBER,
            stale: class == Some(ErrorClass::RefreshAndRetry),
            after: refusal
                .retry_after_ms
                .map(|ms| Duration::from_millis(ms.into())),
            error: refusal.into_error("JoinGroup"),
        }
    }
}

/// The request that keeps the member in the group.
pub(super) struct Line {
    open: Subscription,
    /// How long the member may be silent.
    session: Duration,
}

impl Group {
    /// Joins with what the member holds, trying again for as long as that
    /// can help, or until `deadline`.
    pub(super) async fn join(&self, deadline: Option<Instant>) -> Result<Line, Error> {
        let cluster = &self.shared.cluster;
        let mut backoff = Backoff::new(cluster.settings.reconnect_backoff);
        let mut stale = 0;
        loop {
            let out = match self.join_once(&mut stale).await {
                Ok(line) => return Ok(line),
                Err(out) => out,
            };
            let delay = backoff.next(out.after);
            if !out.retry || deadline.is_some_and(|deadline| Instant::now() + delay >= deadline) {
                return Err(out.error);
            }
            tracing::debug!(
                stream = %self.shared.stream,
                group = %self.name,
                error = %out.error,
                "could not join the consumer group; trying again"
            );
            tokio::select! {
                () = sleep(delay) => {}
                () = cluster.closed() => return Err(Error::Closed),
            }
        }
    }

    async fn join_once(&self, stale: &mut u64) -> Result<Line, Out> {
        let Shared {
            cluster,
            stream,
            uid,
            ..
        } = &*self.shared;
        let route = cluster.stream(stream).await?;
        let first = route.partitions.first().map(|first| first.uid);
        let first = first.ok_or(Error::Closed)?;
        let (conn, generation) = cluster
            .to_served(stream, (*uid, first), *stale, "JoinGroup")
            .await?;
        let holds = self.holds();
        let request = JoinGroupRequest::new(
            first,
            self.uid,
            self.member,
            self.instance.as_deref(),
            List::new(&holds),
        );
        let limit = cluster.settings.request_timeout;
        let mut open = conn.subscribe(&request).await?;
        let answer = timeout(limit, open.events.recv())
            .await
            .map_err(|_| Error::Timeout {
                what: "JoinGroup",
                after: limit,
            })?;
        let frame = match answer {
            Some(SubscriptionEvent::Frame(frame)) => frame,
            Some(SubscriptionEvent::Lost(error)) => return Err(error.into()),
            None => return Err(Error::Closed.into()),
        };
        let broken = |message: String| Error::Protocol {
            address: open.address().to_owned(),
            message,
        };
        if frame.header.kind != Kind::Response {
            let message = "it gave out partitions before it took the member in";
            return Err(broken(message.into()).into());
        }
        let answer = wire::response::<JoinGroupResponse<'_>>(&frame.meta).map_err(broken)?;
        let answer = answer.and_then(|response| {
            Refusal::from_status(&response.status).map_or(Ok(response.session_timeout_ms), Err)
        });
        let refusal = match answer {
            Err(refusal) => refusal,
            Ok(session_ms) => {
                let session = Duration::from_millis(session_ms.into());
                return Ok(Line { open, session });
            }
        };
        let out = Out::from(refusal);
        if out.stale {
            *stale = (*stale).max(generation);
        }
        Err(out)
    }

    async fn say(&self, seen: u64, leaves: bool) -> Result<(), Error> {
        let cluster = &self.shared.cluster;
        let route = cluster.stream(&self.shared.stream).await?;
        let first = route.partitions.first().ok_or(Error::Closed)?;
        let holds = self.holds();
        let request = GroupHeartbeatRequest::new(
            first.uid,
            self.uid,
            self.member,
            seen,
            List::new(&holds),
            leaves,
        );
        cluster
            .request("GroupHeartbeat", &request, read_heartbeat)
            .await
    }

    /// Where a partition is, asked again if it is newer than what is known.
    async fn route(&self, index: u32) -> Result<PartitionRoute, Error> {
        let (cluster, stream) = (&self.shared.cluster, &self.shared.stream);
        let find = |partitions: &[PartitionRoute]| {
            let mut partitions = partitions.iter();
            partitions.find(|p| p.index == index).copied()
        };
        let known = cluster.stream(stream).await?;
        if let Some(route) = find(&known.partitions) {
            return Ok(route);
        }
        let newer = cluster.refresh(stream, known.generation).await?;
        find(&newer.partitions).ok_or_else(|| Error::UnknownPartition {
            stream: stream.clone(),
            partition: index,
            count: u32::try_from(newer.partitions.len()).unwrap_or(u32::MAX),
        })
    }
}

/// What a partition of the member is about.
enum Phase {
    /// The application is told that it comes.
    Coming,
    Read(AbortHandle),
    /// It is given up once the application is done with it.
    Leaving,
}

struct Seat {
    held: Arc<Held>,
    phase: Phase,
}

/// Work that ended.
enum Step {
    Joined(Result<Line, Error>),
    Heard(Result<(), Error>),
    /// The application knows of these partitions.
    Came(Vec<u32>),
    /// The application is done with these.
    GaveUp(Vec<u32>),
    /// A partition cannot be read any more.
    Ended(u32, u64, Error),
    Committed(u32, u64, Result<(), Error>),
    Found(Result<Vec<(OwnedPartition, PartitionUid)>, Error>),
}

/// The task of a member.
pub(super) struct Member {
    group: Arc<Group>,
    tell: mpsc::UnboundedSender<Told>,
    events: mpsc::UnboundedSender<Event>,
    line: Option<Line>,
    /// The newest assignment: its number, and each partition's epoch.
    assignment: (u64, BTreeMap<u32, u64>),
    seats: BTreeMap<u32, Seat>,
    /// The highest epoch of each partition that the server did not take any
    /// more, although it had given it out.
    refused: BTreeMap<u32, u64>,
    work: JoinSet<Step>,
    /// Whether a heartbeat is on its way, and whether another has to follow.
    speaking: bool,
    again: bool,
    /// Whether the addresses of new partitions are being looked up.
    finding: bool,
}

impl Member {
    pub(super) fn new(
        group: Arc<Group>,
        line: Line,
        tell: mpsc::UnboundedSender<Told>,
        events: mpsc::UnboundedSender<Event>,
    ) -> Self {
        Self {
            group,
            tell,
            events,
            line: Some(line),
            assignment: (0, BTreeMap::new()),
            seats: BTreeMap::new(),
            refused: BTreeMap::new(),
            work: JoinSet::new(),
            speaking: false,
            again: false,
            finding: false,
        }
    }

    /// Takes part until it is told to stop, or is out.
    pub(super) async fn run(mut self) {
        let group = Arc::clone(&self.group);
        let cluster = Arc::clone(&group.shared.cluster);
        let (tell, commit_every) = (self.tell.clone(), group.settings.commit_interval);
        let mut commits = interval_at(Instant::now() + commit_every, commit_every);
        commits.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut beat = Instant::now() + self.beat_every();
        let out = loop {
            let next = tokio::select! {
                event = next_of(self.line.as_mut()) => self.hear(event),
                Some(step) = self.work.join_next() => match step {
                    Ok(step) => self.step(step),
                    // A partition that was given up, or a hook that panicked.
                    Err(error) if error.is_cancelled() => Ok(()),
                    Err(error) => Err(Error::InvalidMessage(format!(
                        "a hook of the consumer group panicked: {error}"
                    ))),
                },
                () = tokio::time::sleep_until(beat) => {
                    beat = Instant::now() + self.beat_every();
                    self.speak();
                    Ok(())
                }
                _ = commits.tick() => {
                    self.commit();
                    Ok(())
                }
                deadline = group.stopped() => break Ok(deadline),
                () = tell.closed() => break Ok(Instant::now()),
                () = cluster.closed() => break Err(Error::Closed),
            };
            if let Err(error) = next {
                break Err(error);
            }
        };
        // Whoever reads what the task tells sees the end once `self` is gone.
        drop(tell);
        match out {
            Ok(deadline) => self.leave(deadline).await,
            Err(error) => {
                for seat in self.seats.values() {
                    seat.held.track.close();
                }
                let _ = self.tell.send(Told::Failed(error));
            }
        }
        lock(&group.held).clear();
        group.ended.send_replace(true);
    }

    fn beat_every(&self) -> Duration {
        let session = self.line.as_ref().map(|line| line.session);
        // Without a line there is nobody to talk to; joining says it all.
        (session.unwrap_or(Duration::from_secs(30)) / 3).max(Duration::from_millis(1))
    }

    // ---- the coordinator ----

    /// What came on the line: an assignment, or its end.
    fn hear(&mut self, event: Option<SubscriptionEvent>) -> Result<(), Error> {
        let Some(line) = &self.line else {
            return Ok(());
        };
        let address = line.open.address().to_owned();
        let broken = |message: String| Error::Protocol {
            address: address.clone(),
            message,
        };
        let out = match event {
            Some(SubscriptionEvent::Frame(frame)) if frame.header.kind == Kind::Push => {
                let push = wire::push::<JoinGroupPush<'_>>(&frame.meta).map_err(broken)?;
                let owned = push.partitions.iter().map(|p| (p.index, p.epoch));
                self.assignment = (push.assignment, owned.collect());
                self.reconcile();
                self.speak();
                return Ok(());
            }
            Some(SubscriptionEvent::Frame(frame)) => {
                let response = wire::response::<JoinGroupResponse<'_>>(&frame.meta);
                match response.map_err(broken)? {
                    Err(refusal) => refusal.into(),
                    Ok(response) => match Refusal::from_status(&response.status) {
                        Some(refusal) => refusal.into(),
                        None => Out::from(lost(&address)),
                    },
                }
            }
            Some(SubscriptionEvent::Lost(error)) => Out::from(error),
            None => Out::from(lost(&address)),
        };
        if !out.retry {
            return Err(out.error);
        }
        tracing::debug!(
            stream = %self.group.shared.stream,
            group = %self.group.name,
            error = %out.error,
            "the consumer group's coordinator is gone; joining again"
        );
        self.rejoin();
        Ok(())
    }

    fn rejoin(&mut self) {
        if self.line.take().is_some() {
            let group = Arc::clone(&self.group);
            self.work
                .spawn(async move { Step::Joined(group.join(None).await) });
        }
    }

    /// Tells the coordinator what the member holds, once the last word got
    /// there.
    fn speak(&mut self) {
        if self.line.is_none() {
            return;
        }
        if self.speaking {
            self.again = true;
            return;
        }
        self.speaking = true;
        let (group, seen) = (Arc::clone(&self.group), self.assignment.0);
        self.work
            .spawn(async move { Step::Heard(group.say(seen, false).await) });
    }

    fn step(&mut self, step: Step) -> Result<(), Error> {
        match step {
            Step::Joined(line) => self.line = Some(line?),
            Step::Heard(heard) => {
                self.speaking = false;
                match heard {
                    Err(error) if error.code() == Some(ErrorCode::UNKNOWN_MEMBER) => self.rejoin(),
                    Err(error) => {
                        tracing::debug!(%error, "a heartbeat of a consumer group failed");
                    }
                    Ok(()) => {}
                }
                if std::mem::take(&mut self.again) {
                    self.speak();
                }
            }
            Step::Found(found) => {
                self.finding = false;
                self.take(found?);
            }
            Step::Came(indexes) => {
                for index in indexes {
                    self.read(index);
                }
                self.reconcile();
            }
            Step::GaveUp(indexes) => {
                for index in indexes {
                    if let Some(seat) = self.seats.remove(&index)
                        && seat.held.lost.load(Ordering::Relaxed)
                    {
                        self.refused.insert(index, seat.held.epoch);
                    }
                    lock(&self.group.held).remove(&index);
                }
                self.divide();
                self.speak();
                self.reconcile();
            }
            Step::Ended(index, epoch, error) => {
                if error.code() != Some(ErrorCode::MEMBER_FENCED) {
                    return Err(error);
                }
                self.lose(index, epoch);
            }
            Step::Committed(index, epoch, committed) => {
                if let Some(held) = self.group.has(index, epoch) {
                    held.committing.store(false, Ordering::Relaxed);
                }
                match committed {
                    Err(error) if error.code() == Some(ErrorCode::MEMBER_FENCED) => {
                        self.lose(index, epoch);
                    }
                    Err(error) => {
                        tracing::warn!(
                            stream = %self.group.shared.stream,
                            group = %self.group.name,
                            partition = index,
                            %error,
                            "could not commit; trying again"
                        );
                    }
                    Ok(()) => {}
                }
            }
        }
        Ok(())
    }

    // ---- partitions ----

    /// Goes toward the newest assignment: gives up what is not in it, and
    /// takes what is new.
    fn reconcile(&mut self) {
        let wanted = self.assignment.1.clone();
        let mut going = Vec::new();
        for (index, seat) in &mut self.seats {
            if wanted.get(index) == Some(&seat.held.epoch) {
                continue;
            }
            // One that is still coming goes when it is there.
            if let Phase::Read(follower) = &seat.phase {
                follower.abort();
                seat.phase = Phase::Leaving;
                if wanted.contains_key(index) {
                    // It has another epoch, so it was somebody else's.
                    seat.held.lost.store(true, Ordering::Relaxed);
                }
                going.push((*index, Arc::clone(&seat.held)));
            }
        }
        if !going.is_empty() {
            self.give_up(going);
        }
        let new = wanted
            .iter()
            .filter(|(index, _)| !self.seats.contains_key(index));
        let new: Vec<_> = new.map(|(&index, &epoch)| (index, epoch)).collect();
        if new.is_empty() || self.finding {
            return;
        }
        let is_refused =
            |(index, epoch): &(u32, u64)| self.refused.get(index).is_some_and(|r| r >= epoch);
        if new.iter().any(is_refused) {
            // The coordinator does not know that it is somebody else's.
            // Joining without it says so.
            let refused = &self.refused;
            let is_mine =
                |index: &u32, epoch: &mut u64| refused.get(index).is_none_or(|r| r < epoch);
            self.assignment.1.retain(is_mine);
            self.rejoin();
            return;
        }
        self.finding = true;
        let group = Arc::clone(&self.group);
        self.work.spawn(async move {
            let mut found = Vec::with_capacity(new.len());
            for (index, epoch) in new {
                match group.route(index).await {
                    Ok(route) => found.push((OwnedPartition::new(index, epoch), route.uid)),
                    Err(error) => return Step::Found(Err(error)),
                }
            }
            Step::Found(Ok(found))
        });
    }

    /// Takes partitions, as far as they are still the member's, and tells
    /// the application before their first record comes.
    fn take(&mut self, found: Vec<(OwnedPartition, PartitionUid)>) {
        let mut came = Vec::new();
        for (owned, uid) in found {
            let (index, epoch) = (owned.index, owned.epoch);
            if self.assignment.1.get(&index) != Some(&epoch) || self.seats.contains_key(&index) {
                continue;
            }
            let held = Arc::new(Held {
                epoch,
                track: Arc::new(Track::new(index)),
                uid,
                committed: AtomicU64::new(0),
                committing: AtomicBool::new(false),
                lost: AtomicBool::new(false),
            });
            lock(&self.group.held).insert(index, Arc::clone(&held));
            let phase = Phase::Coming;
            self.seats.insert(index, Seat { held, phase });
            came.push(index);
        }
        if came.is_empty() {
            self.reconcile();
            return;
        }
        self.divide();
        let hook = self.group.hooks.assign.clone();
        self.work.spawn(async move {
            if let Some(hook) = hook {
                hook(came.clone()).await;
            }
            Step::Came(came)
        });
    }

    /// Shares what the consumer may hold among the partitions there are.
    fn divide(&self) {
        let count = u32::try_from(self.seats.len()).unwrap_or(u32::MAX);
        let partitions = &self.group.shared.partitions;
        partitions.store(count.max(1), Ordering::Relaxed);
    }

    fn read(&mut self, index: u32) {
        let Some(seat) = self.seats.get_mut(&index) else {
            return;
        };
        let held = &seat.held;
        let _ = self.tell.send(Told::Added(Arc::clone(&held.track)));
        let mut follower = Follower::for_group(
            Arc::clone(&self.group.shared),
            Arc::clone(&held.track),
            held.uid,
            GroupRead::new(self.group.uid, held.epoch),
            self.events.clone(),
        );
        let epoch = held.epoch;
        seat.phase = Phase::Read(self.work.spawn(async move {
            let error = follower.follow(None).await;
            Step::Ended(index, epoch, error)
        }));
    }

    /// The server does not take the epoch of a partition any more: somebody
    /// else has it.
    fn lose(&mut self, index: u32, epoch: u64) {
        let Some(seat) = self.seats.get_mut(&index) else {
            return;
        };
        if seat.held.epoch != epoch {
            return;
        }
        seat.held.lost.store(true, Ordering::Relaxed);
        if let Phase::Read(follower) = &seat.phase {
            follower.abort();
            seat.phase = Phase::Leaving;
            let held = Arc::clone(&seat.held);
            self.give_up(vec![(index, held)]);
        }
    }

    /// Has the application finish what it does on these partitions, commits
    /// it, and tells the application that they are gone.
    fn give_up(&mut self, going: Vec<(u32, Arc<Held>)>) {
        let group = Arc::clone(&self.group);
        let done = going.iter().map(|(_, held)| self.revoke(held)).collect();
        self.work.spawn(async move {
            let (indexes, held) = going.into_iter().unzip();
            part_with(&group, held, done).await;
            Step::GaveUp(indexes)
        });
    }

    fn revoke(&self, held: &Held) -> oneshot::Receiver<()> {
        held.track.close();
        let (sender, done) = oneshot::channel();
        let _ = self
            .tell
            .send(Told::Revoked(Arc::clone(&held.track), sender));
        done
    }

    fn commit(&mut self) {
        if !self.group.handles.load(Ordering::Relaxed) {
            return;
        }
        for (&index, seat) in &self.seats {
            let held = &seat.held;
            if matches!(seat.phase, Phase::Leaving)
                || held.due().is_none()
                || held.committing.swap(true, Ordering::Relaxed)
            {
                continue;
            }
            let (group, held) = (Arc::clone(&self.group), Arc::clone(held));
            self.work.spawn(async move {
                let committed = group.commit(&held).await;
                Step::Committed(index, held.epoch, committed)
            });
        }
    }

    /// Gives up everything and says goodbye.
    async fn leave(mut self, deadline: Instant) {
        let group = Arc::clone(&self.group);
        let mut held = Vec::new();
        let mut coming = false;
        for seat in self.seats.values_mut() {
            match &seat.phase {
                Phase::Read(follower) => follower.abort(),
                Phase::Coming => coming = true,
                Phase::Leaving => continue,
            }
            seat.phase = Phase::Leaving;
            held.push(Arc::clone(&seat.held));
        }
        let done = held.iter().map(|held| self.revoke(held)).collect();
        // What the application is told goes on in order: a hook that runs
        // ends before the next one begins.
        let mut waiting = coming || self.seats.len() > held.len();
        while waiting && let Some(step) = self.work.join_next().await {
            match step {
                Ok(Step::Came(_)) => coming = false,
                Ok(Step::GaveUp(indexes)) => {
                    for index in indexes {
                        self.seats.remove(&index);
                    }
                }
                _ => {}
            }
            waiting = coming || self.seats.len() > held.len();
        }
        let parting = part_with(&group, held, done);
        if timeout_at(
            deadline + group.shared.cluster.settings.request_timeout,
            parting,
        )
        .await
        .is_err()
        {
            tracing::warn!(group = %group.name, "gave up waiting for a consumer group's hooks");
        }
        lock(&group.held).clear();
        // Without this word the server finds out by itself.
        if let Err(error) = group.say(self.assignment.0, true).await {
            tracing::debug!(%error, "could not say goodbye to a consumer group");
        }
    }
}

/// Waits until the application is done with these partitions, commits what
/// it did if it left that to the consumer, and calls its hook.
async fn part_with(group: &Arc<Group>, held: Vec<Arc<Held>>, done: Vec<oneshot::Receiver<()>>) {
    let all_done = async {
        for done in done {
            let _ = done.await;
        }
    };
    // Without a handler the next call of `recv` says so, which may never
    // come once the member stops.
    let stopped = async {
        group.stopped().await;
        if group.handles.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        () = all_done => {}
        () = stopped => {}
    }
    let is_lost = |held: &Arc<Held>| held.lost.load(Ordering::Relaxed);
    if group.handles.load(Ordering::Relaxed) {
        let mine = held.iter().filter(|held| !is_lost(held)).cloned();
        if let Err(error) = group.commit_all(mine.collect()).await {
            tracing::warn!(
                stream = %group.shared.stream,
                group = %group.name,
                %error,
                "could not commit before a partition moved; its last records are handled again"
            );
        }
    }
    if let Some(hook) = group.hooks.revoke.as_ref().filter(|_| !held.is_empty()) {
        hook(Revoked::new(Arc::clone(group), held)).await;
    }
}

fn lost(address: &str) -> Error {
    Error::ConnectionLost {
        address: address.to_owned(),
        reason: "the server ended the membership".into(),
    }
}

/// What comes next on the line; nothing without one.
async fn next_of(line: Option<&mut Line>) -> Option<SubscriptionEvent> {
    match line {
        Some(line) => line.open.events.recv().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_says_whether_to_join_again() {
        let out = |code| Out::from(Refusal::new(code, None, None));
        let not_leader = out(ErrorCode::NOT_LEADER);
        assert!(not_leader.retry && not_leader.stale);
        let busy = out(ErrorCode::SERVER_BUSY);
        assert!(busy.retry && !busy.stale);
        assert!(out(ErrorCode::UNKNOWN_MEMBER).retry);
        assert!(!out(ErrorCode::MEMBER_FENCED).retry);
        assert!(!out(ErrorCode::new(60_000)).retry);
    }
}
