// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a shard's tasks share, and how its work reaches the other shards
//! (ADR 0012).
//!
//! A connection's session asks for work; [`Hub::dispatch`] hands each piece
//! to this shard's storage task, to another shard over the rings, or to the
//! metadata task on shard 0. Answers come back to the connection's mailbox,
//! from this shard's tasks or over the rings, and the connection hands them
//! to its session.
//!
//! Every queue is bounded. A shard keeps no more answered calls in flight to
//! another shard than one ring holds, so the answers always fit on the way
//! back; work past that is refused with a throttled error, as is work past
//! the storage task's queue.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Duration;

use deras_io::{Fs, Instant, SeededRng};
use deras_proto::error::ErrorCode;
use deras_proto::{PartitionUid, ShardId};

use super::Clock;
use crate::ahead::{self, Ahead};
use crate::conn::{
    AdminDone, AdminRequest, CallRef, Completion, OUTPUT_HIGH_WATER, Session, Target, Work, WorkOp,
};
use crate::engine::admin::{self, Shards};
use crate::engine::{
    self, Budget, Burial, DataConfig, DataOp, Done, Expired, Failure, Meta, OpenPartition,
    Partitions, Pool, StreamView, View,
};
use crate::log;
use crate::ring::{Lane, Port};
use crate::shutdown::first;

/// Admin requests the metadata task holds before it refuses more.
const MAX_ADMIN_QUEUE: usize = 1024;

/// How long the metadata task waits for room on a ring before it gives up
/// on a change, in tries a millisecond apart.
const MAX_ROOM_TRIES: u32 = 5000;

/// One connection of a shard, for as long as it is open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConnId {
    index: u32,
    generation: u32,
}

/// Where an answer goes: the shard and connection that asked, and the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Reply {
    shard: usize,
    conn: ConnId,
    call: CallRef,
}

/// A message on the rings.
#[derive(Debug)]
pub(crate) enum Envelope {
    /// Work for the receiving shard's partitions.
    Data { reply: Reply, op: DataOp },
    /// A change for the metadata task, on shard 0.
    Admin { reply: Reply, request: AdminRequest },
    /// The metadata task asks the receiving shard to change what it serves.
    Control(Control),
    /// The answer to [`Envelope::Data`].
    Done { reply: Reply, done: Done },
    /// The answer to [`Envelope::Admin`].
    AdminDone { reply: Reply, done: AdminDone },
    /// The answer to [`Envelope::Control`]: why it failed, if it did.
    Ack(Option<Failure>),
}

/// What the metadata task asks a shard to change.
#[derive(Debug)]
pub(crate) enum Control {
    Open(OpenPartition),
    Close {
        partition: PartitionUid,
        failure: Failure,
    },
    Share {
        partition: PartitionUid,
        stream: Arc<StreamView>,
    },
    Publish(Arc<View>),
}

/// One shard's end of the rings.
pub(crate) type Ring = Port<Box<Envelope>>;

/// Who a [`Control`] is acknowledged to.
#[derive(Clone, Copy, Debug)]
enum AckTo {
    /// The metadata task on this shard.
    Local,
    /// The metadata task on another shard.
    Shard(usize),
}

/// What a shard's tasks share.
pub(crate) struct Hub {
    index: usize,
    ring: Ring,
    clock: Clock,
    /// How far the partitions' clock is ahead of the connections'.
    ahead: Arc<Ahead>,
    pool: Pool,
    /// What this shard's connections took in and partitions did not write.
    unwritten: Budget,
    view: RefCell<Arc<View>>,
    /// Answered calls in flight to each shard, at most a ring's capacity.
    outstanding: Box<[Cell<usize>]>,
    storage: Storage,
    admin: Queue<(AdminRequest, Reply)>,
    acks: Acks,
    mailboxes: RefCell<Mailboxes>,
    /// Reused to answer work refused while a session's work is taken.
    refused: RefCell<Vec<(CallRef, Completion)>>,
    /// Dead letters on their way to their streams.
    burials: RefCell<Burials>,
    max_jobs: usize,
}

/// Dead letters on their way, each at its number.
#[derive(Default)]
struct Burials(Vec<Option<Burial>>);

impl Burials {
    /// Keeps `burial` and returns whom its answer goes to.
    fn add(&mut self, burial: Burial) -> ConnId {
        let free = self.0.iter().position(Option::is_none);
        let number = free.unwrap_or_else(|| {
            self.0.push(None);
            self.0.len() - 1
        });
        self.0[number] = Some(burial);
        ConnId {
            index: ConnId::BURIALS,
            generation: u32::try_from(number).unwrap_or(u32::MAX),
        }
    }

    fn take(&mut self, conn: ConnId) -> Option<Burial> {
        self.0.get_mut(conn.generation as usize)?.take()
    }
}

impl ConnId {
    /// Whoever nobody answers.
    const NOBODY: Self = Self {
        index: u32::MAX - 1,
        generation: 0,
    };
    /// The index that says that the answer is not for a connection, but for
    /// the dead letter whose number is the generation.
    const BURIALS: u32 = u32::MAX;
}

impl core::fmt::Debug for Hub {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Hub")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

/// Whether the shard's partitions are being closed for good.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Stopping {
    /// They are served.
    #[default]
    No,
    /// The storage task closes them next.
    Asked,
    /// They are closed, and this many could not be.
    Done(usize),
}

/// The storage task's queues.
#[derive(Default)]
struct Storage {
    ops: RefCell<VecDeque<(DataOp, Reply)>>,
    controls: RefCell<VecDeque<(Control, AckTo)>>,
    waker: RefCell<Option<Waker>>,
    stop: Cell<Stopping>,
    /// Woken once the partitions are closed.
    stopped: RefCell<Option<Waker>>,
}

impl Storage {
    fn wake(&self) {
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    fn is_empty(&self) -> bool {
        self.ops.borrow().is_empty()
            && self.controls.borrow().is_empty()
            && self.stop.get() != Stopping::Asked
    }
}

/// A queue one task waits on.
struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    waker: RefCell<Option<Waker>>,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self {
            items: RefCell::default(),
            waker: RefCell::default(),
        }
    }
}

impl<T> Queue<T> {
    fn push(&self, item: T) {
        self.items.borrow_mut().push_back(item);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    fn len(&self) -> usize {
        self.items.borrow().len()
    }

    async fn pop(&self) -> T {
        poll_fn(|cx| {
            if let Some(item) = self.items.borrow_mut().pop_front() {
                return Poll::Ready(item);
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

/// The acknowledgements the metadata task waits for: it makes one change
/// at a time.
#[derive(Default)]
struct Acks {
    pending: Cell<usize>,
    failure: RefCell<Option<Failure>>,
    waker: RefCell<Option<Waker>>,
}

impl Acks {
    fn expect(&self, count: usize) {
        assert_eq!(
            self.pending.get(),
            0,
            "the metadata task waits for one change at a time"
        );
        self.pending.set(count);
        *self.failure.borrow_mut() = None;
    }

    fn ack(&self, failure: Option<Failure>) {
        let pending = self.pending.get();
        assert!(
            pending > 0,
            "an acknowledgement came that nothing waits for"
        );
        self.pending.set(pending - 1);
        if let Some(failure) = failure {
            self.failure.borrow_mut().get_or_insert(failure);
        }
        if pending == 1
            && let Some(waker) = self.waker.borrow_mut().take()
        {
            waker.wake();
        }
    }

    async fn wait(&self) -> Option<Failure> {
        poll_fn(|cx| {
            if self.pending.get() == 0 {
                return Poll::Ready(self.failure.borrow_mut().take());
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

#[cfg(test)]
impl Hub {
    /// Refuses the oldest change that waits for the metadata task.
    pub(super) async fn refuse_admin(&self) {
        let (_, reply) = self.admin.pop().await;
        let failure = Failure::busy("refused by the test");
        self.answer(reply, Completion::Admin(AdminDone::Failed(failure)));
    }
}

/// The answers waiting for each open connection.
#[derive(Default)]
struct Mailboxes {
    slots: Vec<Mailbox>,
    free: Vec<u32>,
    /// Numbers sessions, so watch IDs of a connection are never reused.
    opened: u32,
}

#[derive(Default)]
struct Mailbox {
    generation: u32,
    open: bool,
    done: VecDeque<(CallRef, Completion)>,
    /// The view version the connection last took.
    view: u64,
    waker: Option<Waker>,
}

impl Mailboxes {
    fn get(&mut self, conn: ConnId) -> Option<&mut Mailbox> {
        self.slots
            .get_mut(conn.index as usize)
            .filter(|mailbox| mailbox.open && mailbox.generation == conn.generation)
    }
}

impl Hub {
    /// The hub of shard `ring.shard()`, routing by `view`.
    pub(crate) fn new(
        ring: Ring,
        (clock, ahead): (Clock, Arc<Ahead>),
        pool: Pool,
        view: Arc<View>,
        limits: &DataConfig,
    ) -> Self {
        let outstanding = (0..ring.shards()).map(|_| Cell::new(0)).collect();
        Self {
            index: ring.shard(),
            ring,
            clock,
            ahead,
            pool,
            unwritten: Budget::new(limits.max_unwritten_bytes),
            view: RefCell::new(view),
            outstanding,
            storage: Storage::default(),
            admin: Queue::default(),
            acks: Acks::default(),
            mailboxes: RefCell::default(),
            refused: RefCell::default(),
            burials: RefCell::default(),
            max_jobs: limits.max_jobs,
        }
    }

    /// The time the partitions go by, and the date.
    fn partition_time(&self) -> (Instant, i64) {
        let by = self.ahead.by();
        (ahead::later(self.clock.now(), by), super::wall_ms(by))
    }

    /// The buffers this shard's sessions and partitions share.
    pub(crate) const fn pool(&self) -> &Pool {
        &self.pool
    }

    /// Counts what this shard's connections took in and partitions did not
    /// write yet.
    pub(crate) const fn unwritten(&self) -> &Budget {
        &self.unwritten
    }

    /// The view this shard routes by now.
    pub(crate) fn view(&self) -> Arc<View> {
        Arc::clone(&self.view.borrow())
    }

    /// Registers a new connection, and returns it with the number its
    /// session takes.
    pub(crate) fn open(&self) -> (ConnId, u32) {
        let mut mailboxes = self.mailboxes.borrow_mut();
        mailboxes.opened = mailboxes.opened.wrapping_add(1);
        let number = mailboxes.opened;
        let view = self.view.borrow().version;
        let index = if let Some(index) = mailboxes.free.pop() {
            index
        } else {
            mailboxes.slots.push(Mailbox::default());
            u32::try_from(mailboxes.slots.len() - 1).unwrap_or(u32::MAX)
        };
        let mailbox = &mut mailboxes.slots[index as usize];
        mailbox.generation = mailbox.generation.wrapping_add(1);
        mailbox.open = true;
        mailbox.view = view;
        let conn = ConnId {
            index,
            generation: mailbox.generation,
        };
        (conn, number)
    }

    /// Forgets a closed connection: answers still on their way are dropped.
    pub(crate) fn close(&self, conn: ConnId) {
        let left: Vec<_> = {
            let mut mailboxes = self.mailboxes.borrow_mut();
            let Some(mailbox) = mailboxes.get(conn) else {
                return;
            };
            mailbox.open = false;
            mailbox.waker = None;
            let left = mailbox.done.drain(..).collect();
            mailboxes.free.push(conn.index);
            left
        };
        for (_, completion) in left {
            self.recycle(completion);
        }
    }

    /// Resolves once `conn` has answers, or a new view, to take.
    pub(crate) fn poll_mail(&self, conn: ConnId, cx: &mut std::task::Context<'_>) -> Poll<()> {
        let version = self.view.borrow().version;
        let mut mailboxes = self.mailboxes.borrow_mut();
        let Some(mailbox) = mailboxes.get(conn) else {
            return Poll::Pending;
        };
        if !mailbox.done.is_empty() || mailbox.view != version {
            return Poll::Ready(());
        }
        if !mailbox
            .waker
            .as_ref()
            .is_some_and(|w| w.will_wake(cx.waker()))
        {
            mailbox.waker = Some(cx.waker().clone());
        }
        Poll::Pending
    }

    /// Hands `session` what came for `conn`: a new view, then answers.
    pub(crate) fn deliver(&self, conn: ConnId, session: &mut Session, out: &mut Vec<u8>) {
        let version = self.view.borrow().version;
        let new_view = self
            .mailboxes
            .borrow_mut()
            .get(conn)
            .is_some_and(|mailbox| {
                let changed = mailbox.view != version;
                mailbox.view = version;
                changed
            });
        if new_view {
            session.set_view(self.view());
        }
        // What is left is delivered once this is sent, so a client that
        // reads slowly has its answers wait once, not twice.
        while out.len() < OUTPUT_HIGH_WATER {
            let next = self
                .mailboxes
                .borrow_mut()
                .get(conn)
                .and_then(|mailbox| mailbox.done.pop_front());
            let Some((call, completion)) = next else {
                break;
            };
            session.complete(self.clock.now(), call, completion, out);
        }
    }

    /// Hands each piece of work `session` asked for to where it runs.
    pub(crate) fn dispatch(&self, conn: ConnId, session: &mut Session, out: &mut Vec<u8>) {
        // Work refused at once is answered at once, which may ask for more:
        // a refusal ends its request, and the work that follows only
        // cancels, so a few rounds always finish it.
        for _ in 0..4 {
            if !session.has_work() {
                return;
            }
            let mut refused = self.refused.borrow_mut();
            for work in session.take_work() {
                refused.extend(self.route(conn, work));
            }
            let now = self.clock.now();
            for (call, completion) in refused.drain(..) {
                session.complete(now, call, completion, out);
            }
        }
    }

    /// Sends one piece of work on its way, or returns the answer that
    /// refuses it.
    fn route(&self, conn: ConnId, work: Work) -> Option<(CallRef, Completion)> {
        let reply = Reply {
            shard: self.index,
            conn,
            call: work.call,
        };
        match (work.target, work.op) {
            (Target::Shard(shard), WorkOp::Data(mut op)) => {
                if let DataOp::Watch { until, .. } = &mut op {
                    *until = ahead::later(*until, self.ahead.by());
                }
                let to = usize::from(shard.get());
                let refused = if to == self.index {
                    self.queue_data(op, reply).err()
                } else {
                    self.forward_data(to, op, reply).err()
                };
                let done = refused?.refused(engine::busy())?;
                Some((work.call, Completion::Data(done)))
            }
            (_, WorkOp::Admin(request)) => self.route_admin(request, reply).is_err().then(|| {
                let failure =
                    Failure::busy("the metadata shard has as many changes queued as it takes");
                (work.call, Completion::Admin(AdminDone::Failed(failure)))
            }),
            // Sessions send data work to the shard that serves it.
            (Target::Meta, WorkOp::Data(_)) => None,
        }
    }

    /// Queues work for this shard's partitions, unless its queue is full.
    fn queue_data(&self, op: DataOp, reply: Reply) -> Result<(), DataOp> {
        let mut ops = self.storage.ops.borrow_mut();
        // Work that ends or credits other work is never refused, but a
        // client could send credits, or settlements that need no answer,
        // without end: past twice the queue, those are dropped.
        let full = if op.refusable() {
            ops.len() >= self.max_jobs
        } else {
            matches!(op, DataOp::Credit { .. } | DataOp::Settle(_))
                && ops.len() >= 2 * self.max_jobs
        };
        if full {
            return Err(op);
        }
        ops.push_back((op, reply));
        drop(ops);
        self.storage.wake();
        Ok(())
    }

    /// Sends a change to the metadata shard, unless its queue is full.
    fn route_admin(&self, request: AdminRequest, reply: Reply) -> Result<(), ()> {
        if self.index == 0 {
            return self.queue_admin(request, reply).map_err(drop);
        }
        let envelope = Box::new(Envelope::Admin { reply, request });
        self.forward(0, true, envelope).map_err(drop)
    }

    fn queue_admin(&self, request: AdminRequest, reply: Reply) -> Result<(), AdminRequest> {
        if self.admin.len() >= MAX_ADMIN_QUEUE {
            return Err(request);
        }
        self.admin.push((request, reply));
        Ok(())
    }

    /// Forwards work to the shard that serves its partition.
    fn forward_data(&self, to: usize, op: DataOp, reply: Reply) -> Result<(), DataOp> {
        // Only the work a refusal can answer is answered at all.
        let answered = op.refusable();
        match self.forward(to, answered, Box::new(Envelope::Data { reply, op })) {
            Ok(()) => Ok(()),
            Err(envelope) => match *envelope {
                Envelope::Data { op, .. } => Err(op),
                Envelope::Admin { .. }
                | Envelope::Control(_)
                | Envelope::Done { .. }
                | Envelope::AdminDone { .. }
                | Envelope::Ack(_) => unreachable!("forward hands back the envelope it was given"),
            },
        }
    }

    /// Puts `envelope` on the ring to `to`. An `answered` call counts
    /// against the calls in flight to `to`, and is refused past a ring's
    /// worth of them.
    fn forward(
        &self,
        to: usize,
        answered: bool,
        envelope: Box<Envelope>,
    ) -> Result<(), Box<Envelope>> {
        let outstanding = &self.outstanding[to];
        if answered && outstanding.get() >= self.ring.capacity() {
            return Err(envelope);
        }
        self.ring.send(Lane::Call, to, envelope)?;
        if answered {
            outstanding.set(outstanding.get() + 1);
        }
        Ok(())
    }

    /// Sends an answer to the connection that asked, here or on its shard.
    fn answer(&self, reply: Reply, completion: Completion) {
        if reply.shard == self.index {
            self.deliver_local(reply.conn, reply.call, completion);
            return;
        }
        let envelope = match completion {
            Completion::Data(done) => Envelope::Done { reply, done },
            Completion::Admin(done) => Envelope::AdminDone { reply, done },
        };
        let sent = self
            .ring
            .send(Lane::Return, reply.shard, Box::new(envelope));
        assert!(
            sent.is_ok(),
            "a shard keeps no more calls in flight to another than a ring holds, \
             so every answer fits on the ring back"
        );
    }

    /// Brings a dead letter to its stream, on whichever shard.
    fn bury(&self, mut burial: Burial) {
        let batch = core::mem::take(&mut burial.batch);
        let to = burial.to;
        let route = self.view.borrow().route(to).map(|route| route.shard);
        let conn = self.burials.borrow_mut().add(burial);
        let reply = Reply {
            shard: self.index,
            conn,
            call: CallRef::NONE,
        };
        let claim = self.unwritten.claim(batch.capacity());
        let op = DataOp::bury(to, batch, claim);
        let sent = match route.map(|shard| usize::from(shard.get())) {
            Some(to) if to == self.index => self.queue_data(op, reply),
            Some(to) => self.forward_data(to, op, reply),
            None => {
                self.buried(conn, Some(Failure::unknown(to)));
                return;
            }
        };
        if sent.is_err() {
            let busy =
                Failure::busy("the shard of the dead-letter stream has as much to do as it takes");
            self.buried(conn, Some(busy));
        }
    }

    /// Has the metadata shard delete a consumer group that was idle for long
    /// enough. If it cannot now, the group asks again.
    fn expire(&self, expired: &Expired) {
        let Some(request) = expired.delete(&self.view()) else {
            return;
        };
        log::line(&format!(
            "deleting consumer group {}: it had no member for as long as its expire_after_ms says",
            expired.subscription
        ));
        let reply = Reply {
            shard: self.index,
            conn: ConnId::NOBODY,
            call: CallRef::NONE,
        };
        let _ = self.route_admin(request, reply);
    }

    /// Tells the partition a dead letter is of whether it is written.
    fn buried(&self, conn: ConnId, refused: Option<Failure>) {
        let burial = self.burials.borrow_mut().take(conn);
        if let Some(burial) = burial {
            let reply = Reply {
                shard: self.index,
                conn,
                call: CallRef::NONE,
            };
            // Never refused.
            let _ = self.queue_data(burial.done(refused), reply);
        }
    }

    fn deliver_local(&self, conn: ConnId, call: CallRef, completion: Completion) {
        if conn.index == ConnId::BURIALS {
            if let Completion::Data(Done::Produced(done)) = &completion {
                self.buried(conn, done.failure.clone());
            }
            self.recycle(completion);
            return;
        }
        let mut mailboxes = self.mailboxes.borrow_mut();
        if let Some(mailbox) = mailboxes.get(conn) {
            mailbox.done.push_back((call, completion));
            if let Some(waker) = mailbox.waker.take() {
                waker.wake();
            }
        } else {
            drop(mailboxes);
            self.recycle(completion);
        }
    }

    /// Gives the buffers of an answer nobody waits for back to the pool.
    fn recycle(&self, completion: Completion) {
        match completion {
            Completion::Data(Done::Read(read)) => self.pool.give(read.data),
            Completion::Data(Done::Pushed(push)) => self.pool.give(push.data),
            Completion::Data(Done::Produced(produced)) => self.pool.give(produced.batches),
            Completion::Data(Done::Handed(handed)) => self.pool.give(handed.data),
            Completion::Data(_) | Completion::Admin(_) => {}
        }
    }

    /// Closes every partition of the shard, once what was asked of them
    /// before is done, and returns how many could not be closed. What is
    /// asked later is refused.
    pub(crate) async fn stop(&self) -> usize {
        self.storage.stop.set(Stopping::Asked);
        self.storage.wake();
        poll_fn(|cx| {
            if let Stopping::Done(failed) = self.storage.stop.get() {
                return Poll::Ready(failed);
            }
            *self.storage.stopped.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Takes in what the other shards send, for as long as the shard runs.
    pub(crate) async fn receive(&self) {
        loop {
            let (lane, from, envelope) = self.ring.recv().await;
            self.take(lane, from, *envelope);
        }
    }

    fn take(&self, lane: Lane, from: usize, envelope: Envelope) {
        if lane == Lane::Return {
            let outstanding = &self.outstanding[from];
            assert!(
                outstanding.get() > 0,
                "an answer came for a call never made"
            );
            outstanding.set(outstanding.get() - 1);
        }
        match envelope {
            Envelope::Data { reply, op } => {
                if let Err(op) = self.queue_data(op, reply)
                    && let Some(done) = op.refused(engine::busy())
                {
                    self.answer(reply, Completion::Data(done));
                }
            }
            Envelope::Admin { reply, request } => {
                if self.queue_admin(request, reply).is_err() {
                    let failure =
                        Failure::busy("the metadata shard has as many changes queued as it takes");
                    self.answer(reply, Completion::Admin(AdminDone::Failed(failure)));
                }
            }
            Envelope::Control(control) => {
                self.storage
                    .controls
                    .borrow_mut()
                    .push_back((control, AckTo::Shard(from)));
                self.storage.wake();
            }
            Envelope::Done { reply, done } => {
                self.deliver_local(reply.conn, reply.call, Completion::Data(done));
            }
            Envelope::AdminDone { reply, done } => {
                self.deliver_local(reply.conn, reply.call, Completion::Admin(done));
            }
            Envelope::Ack(failure) => self.acks.ack(failure),
        }
    }

    fn ack(&self, to: AckTo, failure: Option<Failure>) {
        match to {
            AckTo::Local => self.acks.ack(failure),
            AckTo::Shard(shard) => {
                let sent = self
                    .ring
                    .send(Lane::Return, shard, Box::new(Envelope::Ack(failure)));
                assert!(
                    sent.is_ok(),
                    "the metadata task waits for each change before the next, \
                     so its acknowledgement always fits"
                );
            }
        }
    }

    /// Takes a new view: sessions take it with their next answers.
    fn publish(&self, view: Arc<View>) {
        *self.view.borrow_mut() = view;
        for mailbox in &mut self.mailboxes.borrow_mut().slots {
            if mailbox.open
                && let Some(waker) = mailbox.waker.take()
            {
                waker.wake();
            }
        }
    }
}

/// Runs this shard's partitions: the work its sessions and the other
/// shards send, and the changes the metadata task asks for.
pub(crate) async fn storage<S: Fs + Clone + 'static>(hub: Rc<Hub>, mut data: Partitions<S, Reply>) {
    loop {
        loop {
            let next = hub.storage.controls.borrow_mut().pop_front();
            let Some((control, to)) = next else {
                break;
            };
            let failure = apply(&hub, &mut data, control).await;
            answer_all(&hub, &mut data);
            hub.ack(to, failure);
        }
        loop {
            let next = hub.storage.ops.borrow_mut().pop_front();
            let Some((op, reply)) = next else {
                break;
            };
            if let Err((op, reply)) = data.submit(op, reply)
                && let Some(done) = op.refused(engine::busy())
            {
                hub.answer(reply, Completion::Data(done));
            }
        }
        let by = hub.ahead.by();
        let (now, wall_ms) = hub.partition_time();
        if hub.storage.stop.get() == Stopping::Asked {
            // Boxed, so that the task is not as large as this one step.
            let failure = shutting_down();
            let failed = Box::pin(data.stop(&failure, now, wall_ms)).await;
            hub.storage.stop.set(Stopping::Done(failed));
            if let Some(waker) = hub.storage.stopped.borrow_mut().take() {
                waker.wake();
            }
        }
        if data.has_work(now) {
            data.turn(now, wall_ms).await;
        }
        answer_all(&hub, &mut data);
        hub.ahead.follow(hub.index, by);
        if !hub.storage.is_empty() || data.has_work(hub.partition_time().0) {
            // A step that finds everything in memory finishes without
            // waiting, so the task lets the shard's others run before the
            // next round.
            super::yield_now().await;
        } else {
            let more = poll_fn(|cx| {
                if hub.storage.is_empty() && !hub.ahead.moved(hub.index, by, cx.waker()) {
                    *hub.storage.waker.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            });
            let deadline = data.next_deadline();
            let more = first(more, data.resumable());
            match deadline {
                Some(at) => {
                    let at = hub.clock.to_std(ahead::earlier(at, by));
                    let _ = first(more, compio::time::sleep_until(at)).await;
                }
                None => {
                    let _ = more.await;
                }
            }
        }
    }
}

/// What a request gets that comes to a partition closed for good.
fn shutting_down() -> Failure {
    Failure::new(
        ErrorCode::SHUTTING_DOWN,
        "the node is stopping; connect again once it runs",
    )
}

/// Logs what was found on the disk: a warning where data is or may be lost,
/// and a plain line where a crash was cleaned up after.
pub(super) fn log_notices<S: Fs + Clone + 'static>(data: &mut Partitions<S, Reply>) {
    for notice in data.take_notices() {
        if notice.is_warning() {
            log::warn(&notice.to_string());
        } else {
            log::line(&notice.to_string());
        }
    }
}

fn answer_all<S: Fs + Clone + 'static>(hub: &Hub, data: &mut Partitions<S, Reply>) {
    for (reply, done) in data.take_done() {
        hub.answer(reply, Completion::Data(done));
    }
    let burials: Vec<_> = data.take_burials().collect();
    for burial in burials {
        hub.bury(burial);
    }
    for expired in data.take_expired() {
        hub.expire(&expired);
    }
    log_notices(data);
    for event in data.take_space_events() {
        log_space(&event);
    }
    if let Some(error) = data.take_space_error() {
        log::warn(&error);
    }
}

/// Logs a change in whether the data disk takes writes, once: a warning
/// when writes stop, a plain line when they resume.
fn log_space(event: &deras_storage::SpaceEvent) {
    log::line(&space_line(event));
}

/// The log line of a space event: marked as a warning when writes stop.
fn space_line(event: &deras_storage::SpaceEvent) -> String {
    match event {
        deras_storage::SpaceEvent::Full(_) => format!("warning: {event}"),
        _ => event.to_string(),
    }
}

async fn apply<S: Fs + Clone + 'static>(
    hub: &Hub,
    data: &mut Partitions<S, Reply>,
    control: Control,
) -> Option<Failure> {
    let (now, wall_ms) = hub.partition_time();
    match control {
        Control::Open(_) if hub.storage.stop.get() != Stopping::No => Some(shutting_down()),
        Control::Open(partition) => {
            let uid = partition.uid;
            match data.open(partition, wall_ms, now).await {
                Ok(()) => None,
                Err(e) => {
                    log::line(&format!("cannot open partition {uid}: {e}"));
                    Some(engine::partition_failure(&e))
                }
            }
        }
        Control::Close { partition, failure } => {
            data.close(partition, &failure, now).await;
            None
        }
        Control::Share { partition, stream } => {
            let shared = data.share(partition, &stream, now, wall_ms);
            let failure = shared.await.err();
            if let Some(failure) = &failure {
                log::warn(&format!(
                    "partition {partition} does not follow its subscriptions: {}",
                    failure.message
                ));
            }
            failure
        }
        Control::Publish(view) => {
            data.gather(now).await;
            data.update_streams(|uid| view.route(uid).map(|route| &route.stream), now);
            hub.publish(view);
            None
        }
    }
}

/// Opens the partitions shard `hub` serves at startup.
pub(crate) async fn open_partitions<S: Fs + Clone + 'static>(
    hub: &Hub,
    data: &mut Partitions<S, Reply>,
    partitions: Vec<OpenPartition>,
) -> Result<(), String> {
    for partition in partitions {
        let uid = partition.uid;
        let (now, wall_ms) = hub.partition_time();
        data.open(partition, wall_ms, now)
            .await
            .map_err(|e| format!("cannot open partition {uid}: {e}"))?;
        log_notices(data);
    }
    Ok(())
}

/// Makes the node's changes, one at a time, on shard 0.
pub(crate) async fn metadata<S: Fs + Clone>(hub: Rc<Hub>, mut meta: Meta<S>, mut rng: SeededRng) {
    loop {
        let (request, reply) = hub.admin.pop().await;
        let mut shards = RingShards { hub: &hub };
        let (_, wall_ms) = hub.partition_time();
        let done = admin::run(&mut meta, &request, &mut rng, wall_ms, &mut shards).await;
        hub.pool.give(request.meta);
        hub.answer(reply, Completion::Admin(done));
    }
}

/// The shards as the metadata task reaches them: its own through the
/// storage queue, the others over the rings.
struct RingShards<'a> {
    hub: &'a Hub,
}

impl RingShards<'_> {
    /// Sends `control` to `to`, waiting for room on the ring if it must.
    async fn send(&self, to: usize, control: Control) -> Result<(), Failure> {
        if to == self.hub.index {
            self.hub
                .storage
                .controls
                .borrow_mut()
                .push_back((control, AckTo::Local));
            self.hub.storage.wake();
            return Ok(());
        }
        let mut envelope = Box::new(Envelope::Control(control));
        for _ in 0..MAX_ROOM_TRIES {
            match self.hub.forward(to, true, envelope) {
                Ok(()) => return Ok(()),
                Err(back) => envelope = back,
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        Err(Failure::busy(&format!(
            "shard {to} took no new work for {} seconds",
            MAX_ROOM_TRIES / 1000
        )))
    }

    async fn one(&self, to: usize, control: Control) -> Result<(), Failure> {
        self.hub.acks.expect(1);
        if let Err(failure) = self.send(to, control).await {
            self.hub.acks.ack(None);
            let _ = self.hub.acks.wait().await;
            return Err(failure);
        }
        self.hub.acks.wait().await.map_or(Ok(()), Err)
    }
}

impl Shards for RingShards<'_> {
    async fn open(&mut self, shard: ShardId, partition: OpenPartition) -> Result<(), Failure> {
        self.one(usize::from(shard.get()), Control::Open(partition))
            .await
    }

    async fn close(&mut self, shard: ShardId, partition: PartitionUid, failure: Failure) {
        let to = usize::from(shard.get());
        if let Err(failure) = self.one(to, Control::Close { partition, failure }).await {
            log::line(&format!(
                "cannot close partition {partition} on shard {to}: {}",
                failure.message
            ));
        }
    }

    async fn share(
        &mut self,
        shard: ShardId,
        partition: PartitionUid,
        stream: Arc<StreamView>,
    ) -> Result<(), Failure> {
        let to = usize::from(shard.get());
        self.one(to, Control::Share { partition, stream }).await
    }

    async fn publish(&mut self, view: Arc<View>) {
        let shards = self.hub.ring.shards();
        self.hub.acks.expect(shards);
        for to in 0..shards {
            if let Err(failure) = self.send(to, Control::Publish(Arc::clone(&view))).await {
                log::line(&format!(
                    "cannot give shard {to} the new streams: {}",
                    failure.message
                ));
                self.hub.acks.ack(None);
            }
        }
        let _ = self.hub.acks.wait().await;
    }
}

#[cfg(test)]
mod tests;
