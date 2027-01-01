// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One native protocol connection, without I/O (ADR 0002, ADR 0007,
//! ADR 0012).
//!
//! A [`Session`] is fed the bytes a client sent and writes its answers into
//! a buffer the caller sends. It checks the preamble, requires `Hello`
//! first, and enforces the frame limits. It answers `Hello`, `Ping`,
//! `Metadata` and `DescribeStream` at once, from the node's [`View`].
//!
//! Every other request becomes [`Work`]: operations on partitions, for the
//! shard that serves each one, and changes to the node's streams, for the
//! metadata shard. The caller takes the work with
//! [`take_work`](Session::take_work), runs it, and hands each answer back
//! with [`complete`](Session::complete), which writes the response once
//! every part of the request has its answer. Responses to different
//! requests come in any order (ADR 0007).
//!
//! A request in flight holds one of [`Limits::max_in_flight`] slots until
//! it is answered; past that, requests get `too_many_requests`. Each has a
//! deadline: the one the client asked for, at most
//! [`Limits::max_deadline`]. [`expire`](Session::expire) answers those past
//! it with `deadline_exceeded`, and an answer that arrives later is
//! dropped. A cancel ends a request the same way, with `cancelled`.
//!
//! Answering `Ping` allocates nothing once the output buffer has grown, and
//! neither do `Produce` and `Fetch` once the session's buffers have, which
//! the `connection` benchmark checks under DHAT.
//!
//! This module is public only for the benchmarks, fuzz targets and
//! simulator in this repository; it is not a stable API.

mod calls;
mod consume;
mod describe;
#[cfg(test)]
mod e2e;
mod group;
mod purge;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use deras_core::subject::SubjectFilter;
use deras_io::Instant;
use deras_proto::api::{
    Acks, ApiKey, ApiVersions, CreditRequest, DeleteStreamResponse, DeleteSubscriptionResponse,
    DescribeStreamRequest, ErrorResponse, ExpectOf, FetchPartitionResponse, FetchRequest,
    FetchResponse, HelloResponse, InitProducerIdResponse, List, MetadataRequest, PingResponse,
    Position, ProducePartitionResponse, ProduceRequest, ProduceResponse, ProducerIdentity, Request,
    Status, SubscribePush, SubscribeRequest, SubscribeResponse,
};
use deras_proto::batch;
use deras_proto::error::ErrorCode;
use deras_proto::frame::{
    self, DecodeError, Decoded, Flags, Frame, HEADER_LEN, Header, Kind, PREAMBLE, PREAMBLE_LEN,
    Preamble, RequestId,
};
use deras_proto::{ClusterId, NodeId, Offset, PartitionUid, ShardId, StreamUid, SubscriptionUid};

use crate::engine::{
    Budget, DataOp, Done, Expect, Failure, Pool, ProduceOp, ReadDone, ReadOp, SubscribeOp,
    SubscriptionId, View, last_offset,
};
use calls::{Kind as CallKind, Part, Slots};

pub use calls::CallRef;

/// The APIs this node serves, and their versions, as `Hello` announces
/// them. `Authenticate` is reserved until M5.
pub const SERVED: &[ApiVersions] = &[
    ApiVersions::new(ApiKey::HELLO, 0, 0),
    ApiVersions::new(ApiKey::PING, 0, 0),
    ApiVersions::new(ApiKey::METADATA, 0, 0),
    ApiVersions::new(ApiKey::CREATE_STREAM, 0, 0),
    ApiVersions::new(ApiKey::ALTER_STREAM, 0, 0),
    ApiVersions::new(ApiKey::DELETE_STREAM, 0, 0),
    ApiVersions::new(ApiKey::DESCRIBE_STREAM, 0, 0),
    ApiVersions::new(ApiKey::PRODUCE, 0, 0),
    ApiVersions::new(ApiKey::FETCH, 0, 0),
    ApiVersions::new(ApiKey::SUBSCRIBE, 0, 0),
    ApiVersions::new(ApiKey::CREDIT, 0, 0),
    ApiVersions::new(ApiKey::INIT_PRODUCER_ID, 0, 0),
    ApiVersions::new(ApiKey::CREATE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::ALTER_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::DELETE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::DESCRIBE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::LIST_SUBSCRIPTIONS, 0, 0),
    ApiVersions::new(ApiKey::CONSUME, 0, 0),
    ApiVersions::new(ApiKey::SETTLE, 0, 0),
    ApiVersions::new(ApiKey::PURGE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::JOIN_GROUP, 0, 0),
    ApiVersions::new(ApiKey::GROUP_HEARTBEAT, 0, 0),
    ApiVersions::new(ApiKey::COMMIT, 0, 0),
    ApiVersions::new(ApiKey::SEEK_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::PURGE_STREAM, 0, 0),
];

/// The most streams one `Metadata` page may hold, so that a small request
/// cannot make the node build a large answer.
pub const MAX_METADATA_STREAMS: usize = 1000;

/// The most partitions one `Produce` or `Fetch` request may name.
pub const MAX_REQUEST_PARTITIONS: usize = 1000;

/// Above this many bytes waiting to be sent, a session stops reading
/// requests until the caller has written them (see [`Step::Flush`]).
pub const OUTPUT_HIGH_WATER: usize = 256 * 1024;

/// How long a client waits before it retries a request refused for the
/// in-flight limit.
const IN_FLIGHT_RETRY_MS: u32 = 10;

/// The limits a node announces in `Hello` and enforces on each connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The largest frame a client may send, header included.
    pub max_frame_bytes: u32,
    /// The largest push the node sends.
    pub max_push_bytes: u32,
    /// Requests a client may have in flight on one connection.
    pub max_in_flight: u32,
    /// A connection that sends no frame for this long is closed.
    pub idle_timeout: Duration,
    /// A connection that has not completed `Hello` within this time is closed.
    pub handshake_timeout: Duration,
    /// The longest deadline a request may ask for, and the one it gets with 0.
    pub max_deadline: Duration,
}

impl Default for Limits {
    /// The defaults of ADR 0007.
    fn default() -> Self {
        Self {
            max_frame_bytes: frame::DEFAULT_MAX_FRAME_BYTES,
            max_push_bytes: 1024 * 1024,
            max_in_flight: 256,
            idle_timeout: Duration::from_mins(5),
            handshake_timeout: Duration::from_secs(10),
            max_deadline: Duration::from_mins(5),
        }
    }
}

/// What one shard tells its clients about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// The node's software version.
    pub version: &'static str,
    /// The shard that accepted the connection.
    pub shard: ShardId,
    /// The port every shard accepts on.
    pub port: u16,
    /// The port of each shard, in shard order.
    pub shard_ports: Vec<u16>,
    /// The limits this node enforces.
    pub limits: Limits,
}

/// What the caller does after [`Session::receive`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Send the output, then read until the unconsumed input holds at least
    /// `needed` bytes, and call [`Session::receive`] again.
    Read {
        /// Bytes the unconsumed input must hold.
        needed: usize,
    },
    /// The output is over [`OUTPUT_HIGH_WATER`]: send it, then call
    /// [`Session::receive`] again with the unconsumed input before reading.
    Flush,
    /// Send the output, then close the connection.
    Close,
}

/// The result of [`Session::receive`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// Bytes of the input that were handled; drop them before the next call.
    pub consumed: usize,
    /// What to do next.
    pub step: Step,
}

/// Where a piece of work runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The shard that serves the partition.
    Shard(ShardId),
    /// The shard that keeps the node's streams.
    Meta,
}

/// A change to the node's streams or producers, for the metadata shard. It
/// carries the request's encoded message, which that shard decodes again:
/// these requests are rare, and an owned copy of the message is simpler
/// than an owned copy of every field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminRequest {
    /// `CreateStream`, `AlterStream`, `DeleteStream`, the same for a
    /// subscription, or `InitProducerId`.
    pub api_key: ApiKey,
    /// The API's version.
    pub api_version: u16,
    /// The request's `meta`.
    pub meta: Vec<u8>,
    /// The subscription that the node itself deletes, and its epoch: it does
    /// so only while the name is that of this one, unchanged.
    pub only: Option<(SubscriptionUid, u64)>,
}

/// What a request needs done, and where.
#[derive(Debug)]
#[non_exhaustive]
pub enum WorkOp {
    /// An operation on a partition.
    Data(DataOp),
    /// A change for the metadata shard.
    Admin(AdminRequest),
}

/// One piece of a request's work.
#[derive(Debug)]
pub struct Work {
    /// Where the answer goes.
    pub call: CallRef,
    /// Where it runs.
    pub target: Target,
    /// What to do.
    pub op: WorkOp,
}

/// What the metadata shard did with an [`AdminRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AdminDone {
    /// The stream exists as the view now shows it.
    Stream(StreamUid),
    /// The subscription exists as the view now shows it.
    Subscription(StreamUid, SubscriptionUid),
    /// The stream or subscription is gone.
    Deleted,
    /// The producer's identity.
    Producer(ProducerIdentity),
    /// The request was refused or failed.
    Failed(Failure),
}

/// An answer to a piece of work.
#[derive(Debug)]
#[non_exhaustive]
pub enum Completion {
    /// From the shard that serves the partition.
    Data(Done),
    /// From the metadata shard.
    Admin(AdminDone),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Preamble,
    Hello,
    Ready,
    Closed,
}

/// One connection's protocol state.
#[derive(Debug)]
pub struct Session {
    node: Rc<Node>,
    view: Arc<View>,
    /// Unique among the shard's live sessions; part of every subscription
    /// and watch ID, so those are unique on any shard.
    id: u32,
    /// The address the client reached this node at, as `Metadata` reports it.
    host: Box<str>,
    phase: Phase,
    expires_at: Instant,
    /// Reused for error messages.
    message: String,
    calls: Slots,
    work: Vec<Work>,
    pool: Pool,
    /// Counts the batches taken in and not yet written.
    unwritten: Budget,
    /// How much the last read brought, as a guess at the next.
    typical_read: usize,
    /// Reused to encode responses with a part per partition.
    produce_parts: Vec<ProducePartitionResponse<'static>>,
    fetch_parts: Vec<FetchPartitionResponse>,
}

impl Session {
    /// A session for a connection accepted at `now` by a shard of `node`,
    /// which the client reached at `host`, with no streams to serve.
    #[must_use]
    pub fn new(node: Rc<Node>, host: &str, now: Instant) -> Self {
        Self::open(node, Arc::default(), 0, host, now)
    }

    /// A session numbered `id`, unique among the shard's live sessions,
    /// serving the streams of `view`.
    #[must_use]
    pub fn open(node: Rc<Node>, view: Arc<View>, id: u32, host: &str, now: Instant) -> Self {
        let expires_at = now.saturating_add(node.limits.handshake_timeout);
        let calls = Slots::new(node.limits.max_in_flight);
        Self {
            node,
            view,
            id,
            host: host.into(),
            phase: Phase::Preamble,
            expires_at,
            message: String::new(),
            calls,
            work: Vec::new(),
            pool: Pool::own(),
            unwritten: Budget::new(usize::MAX),
            typical_read: 0,
            produce_parts: Vec::new(),
            fetch_parts: Vec::new(),
        }
    }

    /// Serves the streams of `view` from now on.
    pub fn set_view(&mut self, view: Arc<View>) {
        self.view = view;
    }

    /// The version of the view the session serves.
    #[cfg(test)]
    pub(crate) fn view_version(&self) -> u64 {
        self.view.version
    }

    /// When the connection is to be closed if no frame arrives before: the
    /// handshake timeout from the accept until `Hello` is answered, then the
    /// idle timeout from the last frame. A live subscription keeps the
    /// connection open (ADR 0007).
    #[must_use]
    pub fn expires_at(&self) -> Instant {
        if self.calls.has_subscription() {
            Instant::from_nanos(u64::MAX)
        } else {
            self.expires_at
        }
    }

    /// Whether the connection has finished its handshake.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.phase == Phase::Ready
    }

    /// Requests in flight.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.calls.live()
    }

    /// The earliest deadline of a request in flight.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.calls.next_deadline()
    }

    /// Takes the work the requests read so far need done.
    pub fn take_work(&mut self) -> std::vec::Drain<'_, Work> {
        self.work.drain(..)
    }

    /// Whether work waits to be taken.
    #[must_use]
    pub fn has_work(&self) -> bool {
        !self.work.is_empty()
    }

    /// The session's buffers, for the driver to give back what it takes.
    #[must_use]
    pub const fn pool(&self) -> &Pool {
        &self.pool
    }

    /// Takes buffers from `pool`, and gives them back to it, from now on:
    /// the pool of the shard that serves the session.
    #[must_use]
    pub fn with_pool(mut self, pool: Pool) -> Self {
        self.pool = pool;
        self
    }

    /// Counts the batches it takes in against `unwritten` from now on. The
    /// driver reads no more requests while that is spent.
    #[must_use]
    pub fn with_budget(mut self, unwritten: Budget) -> Self {
        self.unwritten = unwritten;
        self
    }

    /// Handles what the client sent: `input` is everything received and not
    /// yet consumed. Answers go to the end of `out`.
    pub fn receive(&mut self, now: Instant, input: &[u8], out: &mut Vec<u8>) -> Progress {
        let mut consumed = 0;
        loop {
            let before = consumed;
            let rest = &input[consumed..];
            let step = match self.phase {
                Phase::Closed => Some(Step::Close),
                Phase::Preamble => self.preamble(rest, &mut consumed, out),
                Phase::Hello | Phase::Ready if out.len() >= OUTPUT_HIGH_WATER => Some(Step::Flush),
                Phase::Hello | Phase::Ready => {
                    match frame::decode(rest, self.node.limits.max_frame_bytes) {
                        Ok(Decoded::Incomplete { needed }) => Some(Step::Read { needed }),
                        Ok(Decoded::Frame(frame, len)) => {
                            consumed += len;
                            if self.phase == Phase::Ready {
                                self.expires_at = now.saturating_add(self.node.limits.idle_timeout);
                            }
                            self.frame(now, &frame, out);
                            None
                        }
                        // The length alone can be refused, but the answer
                        // waits for the whole header so that it names the
                        // request, however the bytes were cut.
                        Err(error) => match rest.first_chunk() {
                            Some(header) => {
                                self.refuse_header(header, &error, out);
                                Some(Step::Close)
                            }
                            None => Some(Step::Read { needed: HEADER_LEN }),
                        },
                    }
                }
            };
            if let Some(step) = step {
                if step == Step::Close {
                    self.phase = Phase::Closed;
                }
                return Progress { consumed, step };
            }
            // Every turn of the loop that does not stop handles some input.
            debug_assert!(consumed > before, "the session made no progress");
        }
    }

    /// The node is stopping: answers each whole request in `input` with
    /// `shutting_down`, so the client knows to reconnect elsewhere, and ends
    /// the session. Send the output, then close the connection. What waits for
    /// new records, such as a subscription, ends too, since it would never
    /// finish. Other requests in flight are left to finish;
    /// [`end_all`](Self::end_all) ends them.
    pub fn drain(&mut self, input: &[u8], out: &mut Vec<u8>) {
        let mut rest = input;
        if matches!(self.phase, Phase::Hello | Phase::Ready) {
            while let Ok(Decoded::Frame(frame, len)) =
                frame::decode(rest, self.node.limits.max_frame_bytes)
            {
                rest = &rest[len..];
                if frame.header.kind == Kind::Request
                    && !frame.header.flags.contains(Flags::NO_REPLY)
                {
                    error(
                        out,
                        &frame.header,
                        ErrorCode::SHUTTING_DOWN,
                        "the node is stopping; reconnect",
                    );
                }
            }
        }
        self.phase = Phase::Closed;
        for index in self.calls.idle_indexes() {
            self.finish_with(
                index,
                ErrorCode::SHUTTING_DOWN,
                "the node is stopping; reconnect",
                out,
            );
        }
    }

    /// Ends every request in flight with `code` and `message`, and queues
    /// the work that frees what they hold on their shards: what a session
    /// does when its node stops or its connection goes.
    pub fn end_all(&mut self, code: ErrorCode, message: &str, out: &mut Vec<u8>) {
        for index in self.calls.live_indexes() {
            self.finish_with(index, code, message, out);
        }
    }

    /// Answers every request past its deadline with `deadline_exceeded`.
    pub fn expire(&mut self, now: Instant, out: &mut Vec<u8>) {
        for index in self.calls.expired(now) {
            self.finish_with(
                index,
                ErrorCode::DEADLINE_EXCEEDED,
                "the deadline passed before the work finished; retry with a longer deadline",
                out,
            );
        }
    }

    /// Hands back the answer to a piece of work. Answers for requests that
    /// ended already, by deadline or cancel, are dropped.
    pub fn complete(&mut self, now: Instant, call: CallRef, done: Completion, out: &mut Vec<u8>) {
        let Some(index) = self.calls.find(call) else {
            self.recycle(done);
            return;
        };
        match done {
            Completion::Data(Done::Produced(done)) => {
                self.pool.give(done.batches);
                let slot = self.calls.get_mut(index);
                let Some(part) = slot.parts.get_mut(call.part as usize) else {
                    return;
                };
                part.failure = done.failure;
                part.base_offset = done.base_offset;
                part.log_append_time = done.log_append_time;
                part.log_start_offset = done.log_start_offset;
                slot.outstanding = slot.outstanding.saturating_sub(1);
                if slot.outstanding == 0 {
                    self.answer_produce(index, out);
                }
            }
            Completion::Data(Done::Read(done)) => self.read_done(now, index, call, done, out),
            Completion::Data(Done::Watched { fired }) => {
                self.watched(now, index, call, fired, out);
            }
            Completion::Data(Done::Subscribed(result)) => self.subscribed(index, result, out),
            Completion::Data(Done::Pushed(push)) => {
                let header = self.calls.get(index).header;
                let message =
                    SubscribePush::new(push.partition, push.batch_count, push.high_watermark);
                if frame::encode(
                    out,
                    header.request_id,
                    Flags::EMPTY,
                    0,
                    &message,
                    push.data.len(),
                )
                .is_ok()
                {
                    out.extend_from_slice(&push.data);
                }
                self.pool.give(push.data);
            }
            Completion::Data(Done::Consuming(result)) => self.consuming(index, result, out),
            Completion::Data(Done::Handed(handed)) => self.handed(index, *handed, out),
            Completion::Data(Done::Settled(done)) => {
                let slot = self.calls.get(index);
                match slot.kind {
                    CallKind::Purge => consume::answer_purge(out, &slot.header, &done),
                    _ => consume::answer_settle(out, &slot.header, &done),
                }
                self.release(index);
            }
            Completion::Data(Done::Joined(result)) => self.joined(index, result, out),
            Completion::Data(Done::Assigned(assignment)) => self.assigned(index, &assignment, out),
            Completion::Data(Done::Heard(result)) => self.heard(index, result, out),
            Completion::Data(Done::Committed(result)) => self.committed(index, result, out),
            Completion::Data(Done::Sought(result)) => self.sought(index, result, out),
            Completion::Data(Done::Erased(result)) => self.erased(index, result, out),
            Completion::Data(Done::Ended(failure)) => {
                let header = self.calls.get(index).header;
                send_failure(out, &header, &failure);
                self.release(index);
            }
            Completion::Admin(done) => self.admin_done(index, done, out),
        }
    }

    /// Gives the buffers of an answer nobody waits for back to the pool.
    fn recycle(&mut self, done: Completion) {
        match done {
            Completion::Data(Done::Read(read)) => self.pool.give(read.data),
            Completion::Data(Done::Pushed(push)) => self.pool.give(push.data),
            Completion::Data(Done::Produced(produced)) => self.pool.give(produced.batches),
            Completion::Data(Done::Handed(handed)) => self.pool.give(handed.data),
            Completion::Data(_) | Completion::Admin(_) => {}
        }
    }

    fn preamble(&mut self, rest: &[u8], consumed: &mut usize, out: &mut Vec<u8>) -> Option<Step> {
        match frame::read_preamble(rest) {
            Ok(Preamble::Incomplete { needed }) => Some(Step::Read { needed }),
            Ok(Preamble::Version(version)) => {
                // Our own preamble tells a client of another framing version
                // what this node speaks before it closes.
                out.extend_from_slice(&PREAMBLE);
                if version == frame::FRAMING_VERSION {
                    *consumed += PREAMBLE_LEN;
                    self.phase = Phase::Hello;
                    None
                } else {
                    Some(Step::Close)
                }
            }
            // Not a Deras client, such as HTTP on the wrong port: send it nothing.
            Err(_) => Some(Step::Close),
        }
    }

    /// Refuses a request for an API or version this node does not serve;
    /// true if it did.
    fn unserved(&mut self, header: &Header, reply: bool, out: &mut Vec<u8>) -> bool {
        let Some(served) = SERVED.iter().find(|api| api.key == header.api_key) else {
            self.message.clear();
            let _ = write!(
                self.message,
                "{} is not served by this node; Hello lists the APIs it serves",
                header.api_key
            );
            if reply {
                error(out, header, ErrorCode::UNSUPPORTED_API, &self.message);
            }
            return true;
        };
        if !(served.min..=served.max).contains(&header.api_version) {
            self.message.clear();
            let _ = write!(
                self.message,
                "version {} of {} is not served; this node serves {} to {}",
                header.api_version, header.api_key, served.min, served.max
            );
            if reply {
                error(out, header, ErrorCode::UNSUPPORTED_VERSION, &self.message);
            }
            return true;
        }
        false
    }

    /// Handles one whole frame, closing the session if it must.
    fn frame(&mut self, now: Instant, frame: &Frame<'_>, out: &mut Vec<u8>) {
        let header = &frame.header;
        match header.kind {
            Kind::Request => {}
            Kind::Cancel if self.phase == Phase::Ready => {
                self.cancel(header, out);
                return;
            }
            Kind::Cancel => {
                self.handshake_required(header, out);
                return;
            }
            _ => {
                error(
                    out,
                    header,
                    ErrorCode::MALFORMED_FRAME,
                    "a client sends only requests and cancels; the connection is closed",
                );
                self.phase = Phase::Closed;
                return;
            }
        }
        if self.phase == Phase::Hello && header.api_key != ApiKey::HELLO {
            self.handshake_required(header, out);
            return;
        }
        // With no_reply, nothing is sent back, not even an error (ADR 0007).
        let reply = !header.flags.contains(Flags::NO_REPLY);
        if self.unserved(header, reply, out) {
            return;
        }
        let request = match Request::decode(header.api_key, header.api_version, frame.meta) {
            Ok(request) => request,
            Err(problem) => {
                self.message.clear();
                let _ = write!(self.message, "{problem}");
                if problem.closes_connection() {
                    self.message.push_str("; the connection is closed");
                    self.phase = Phase::Closed;
                }
                if reply {
                    error(out, header, problem.code(), &self.message);
                }
                return;
            }
        };
        let silent = match &request {
            Request::Produce(produce) => produce.acks == Acks::None,
            Request::Credit(_) => true,
            // Either way, as the consumer likes.
            Request::Settle(_) => !reply,
            _ => false,
        };
        if !reply && !silent {
            // Only Produce with acks=none, Credit and Settle may set
            // no_reply; the node refuses the flag on anything else by not running it.
            return;
        }
        if reply && silent {
            let message = if matches!(request, Request::Credit(_)) {
                "Credit is never answered; send it with no_reply set"
            } else {
                "a produce with acks=none is never answered; send it with no_reply set"
            };
            error(out, header, ErrorCode::INVALID_REQUEST, message);
            return;
        }
        if !frame.data.is_empty() && !matches!(request, Request::Produce(_)) {
            error(
                out,
                header,
                ErrorCode::INVALID_REQUEST,
                "this request carries no record batches; send it without data",
            );
            return;
        }
        let deadline = self.deadline(now, header.deadline_ms);
        match &request {
            Request::Produce(produce) => self.produce(header, produce, frame, deadline, out),
            Request::Fetch(fetch) => self.fetch(now, header, fetch, deadline, out),
            Request::Settle(settle) => self.settle(header, settle, reply, deadline, out),
            Request::Credit(credit) => self.credit(credit),
            Request::Hello(_) => self.hello(now, header, out),
            Request::Ping(ping) => send(out, header, &PingResponse::new(Status::OK, ping.echo)),
            other => self.rarer(other, frame, deadline, out),
        }
    }

    /// Handles the requests that a connection makes now and then, kept apart
    /// so that the others stay small.
    fn rarer(
        &mut self,
        request: &Request<'_>,
        frame: &Frame<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let header = &frame.header;
        match request {
            Request::Metadata(metadata) => self.metadata(header, metadata, out),
            Request::DescribeStream(describe) => self.describe(header, describe, out),
            Request::CreateStream(_)
            | Request::AlterStream(_)
            | Request::DeleteStream(_)
            | Request::CreateSubscription(_)
            | Request::AlterSubscription(_)
            | Request::DeleteSubscription(_)
            | Request::InitProducerId(_) => self.admin(header, frame.meta, deadline, out),
            Request::Subscribe(subscribe) => self.subscribe(header, subscribe, deadline, out),
            Request::DescribeSubscription(describe) => {
                describe::describe_subscription(out, header, describe, &self.view);
            }
            Request::ListSubscriptions(list) => {
                describe::list_subscriptions(out, header, list, &self.view);
            }
            Request::Consume(consume) => self.consume(header, consume, deadline, out),
            Request::PurgeSubscription(purge) => self.purge(header, purge, deadline, out),
            Request::JoinGroup(join) => self.join(header, join, deadline, out),
            Request::GroupHeartbeat(heartbeat) => {
                self.heartbeat(header, heartbeat, deadline, out);
            }
            Request::Commit(commit) => self.commit(header, commit, deadline, out),
            Request::SeekSubscription(seek) => self.seek(header, seek, deadline, out),
            Request::PurgeStream(purge) => self.erase(header, purge, deadline, out),
            // Refused above: not in SERVED.
            _ => {}
        }
    }

    /// The deadline of a request received at `now` that asked for
    /// `deadline_ms`: at most the node's maximum, which 0 also means.
    fn deadline(&self, now: Instant, deadline_ms: u32) -> Instant {
        let max = self.node.limits.max_deadline;
        let asked = Duration::from_millis(u64::from(deadline_ms));
        let budget = if deadline_ms == 0 {
            max
        } else {
            asked.min(max)
        };
        now.saturating_add(budget)
    }

    fn hello(&mut self, now: Instant, header: &Header, out: &mut Vec<u8>) {
        let node = &*self.node;
        let limits = node.limits;
        let response = HelloResponse::new(
            Status::OK,
            node.version,
            ClusterId::new(0),
            NodeId::new(0),
            node.shard,
            List::new(SERVED),
            limits.max_frame_bytes,
            limits.max_push_bytes,
            limits.max_in_flight,
            millis(limits.idle_timeout),
            List::new(&[]),
        );
        send(out, header, &response);
        self.phase = Phase::Ready;
        self.expires_at = now.saturating_add(limits.idle_timeout);
    }

    /// Takes a slot for a request, or answers why it cannot have one.
    fn take_slot(
        &mut self,
        header: &Header,
        kind: CallKind,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) -> Option<usize> {
        if self.calls.find_request(header.request_id).is_some() {
            error(
                out,
                header,
                ErrorCode::INVALID_REQUEST,
                "another request in flight on this connection has this request_id; \
                 give each its own",
            );
            return None;
        }
        let Some(index) = self.calls.take(*header, kind, deadline) else {
            self.message.clear();
            let _ = write!(
                self.message,
                "{} requests are in flight on this connection, the most it takes; \
                 wait for an answer before sending more",
                self.node.limits.max_in_flight
            );
            let status = Status::error(ErrorCode::TOO_MANY_REQUESTS, &self.message)
                .with_retry_after_ms(IN_FLIGHT_RETRY_MS);
            status_only(out, header, status);
            return None;
        };
        Some(index)
    }

    fn admin(&mut self, header: &Header, meta: &[u8], deadline: Instant, out: &mut Vec<u8>) {
        let Some(index) = self.take_slot(header, CallKind::Admin, deadline, out) else {
            return;
        };
        let mut copy = self.pool.take(meta.len());
        copy.extend_from_slice(meta);
        let slot = self.calls.get_mut(index);
        slot.outstanding = 1;
        let call = slot.call_ref(0);
        self.work.push(Work {
            call,
            target: Target::Meta,
            op: WorkOp::Admin(AdminRequest {
                only: None,
                api_key: header.api_key,
                api_version: header.api_version,
                meta: copy,
            }),
        });
    }

    fn admin_done(&mut self, index: usize, done: AdminDone, out: &mut Vec<u8>) {
        let header = self.calls.get(index).header;
        self.release(index);
        match done {
            AdminDone::Failed(failure) => send_failure(out, &header, &failure),
            AdminDone::Stream(uid) => describe::answer_stream(out, &header, &self.view, uid),
            AdminDone::Subscription(stream, uid) => {
                describe::answer_subscription(out, &header, &self.view, stream, uid);
            }
            AdminDone::Deleted if header.api_key == ApiKey::DELETE_SUBSCRIPTION => {
                send(out, &header, &DeleteSubscriptionResponse::new(Status::OK));
            }
            AdminDone::Deleted => send(out, &header, &DeleteStreamResponse::new(Status::OK)),
            AdminDone::Producer(identity) => send(
                out,
                &header,
                &InitProducerIdResponse::new(Status::OK, Some(identity)),
            ),
        }
    }

    fn metadata(&mut self, header: &Header, request: &MetadataRequest<'_>, out: &mut Vec<u8>) {
        describe::metadata(
            out,
            header,
            request,
            &self.node,
            &self.host,
            &self.view,
            &mut self.message,
        );
    }

    fn describe(&self, header: &Header, request: &DescribeStreamRequest<'_>, out: &mut Vec<u8>) {
        describe::describe(out, header, request, &self.view);
    }

    /// Splits a produce into one append per partition, for the shard that
    /// serves each.
    fn produce(
        &mut self,
        header: &Header,
        request: &ProduceRequest<'_>,
        frame: &Frame<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let silent = request.acks == Acks::None;
        if let Err((code, message)) = check_produce(request, frame, &mut self.message) {
            if !silent {
                error(out, header, code, message.unwrap_or(&self.message));
            }
            return;
        }
        let index = if silent {
            None
        } else {
            let Some(index) = self.take_slot(header, CallKind::Produce, deadline, out) else {
                return;
            };
            Some(index)
        };
        let mut expect = request.expect.map(|expect| {
            Box::new(Expect {
                of_subject: expect.of == ExpectOf::Subject,
                last: expect.last_offset,
            })
        });
        let mut batches = frame.batches();
        let mut forwarded = Forwarded::None;
        for (part, partition) in request.partitions.iter().enumerate() {
            let count = partition.batch_count as usize;
            let len = batches.clone().take(count).flatten().map(<[u8]>::len).sum();
            let mut buffer = self.pool.take(len);
            for batch in batches.by_ref().take(count).flatten() {
                buffer.extend_from_slice(batch);
            }
            let call = match index {
                Some(index) => {
                    let slot = self.calls.get_mut(index);
                    slot.parts.push(Part::new(partition.partition_uid));
                    slot.call_ref(part)
                }
                None => CallRef::NONE,
            };
            let Some(shard) = self.view.route(partition.partition_uid).map(|r| r.shard) else {
                self.pool.give(buffer);
                if let Some(index) = index {
                    let slot = self.calls.get_mut(index);
                    slot.parts[part].failure = Some(unknown_partition(partition.partition_uid));
                }
                continue;
            };
            forwarded.note(shard, self.node.shard);
            if let Some(index) = index {
                self.calls.get_mut(index).outstanding += 1;
            }
            self.work.push(Work {
                call,
                target: Target::Shard(shard),
                op: WorkOp::Data(DataOp::Produce(ProduceOp {
                    partition: partition.partition_uid,
                    acks: request.acks,
                    claim: self.unwritten.claim(buffer.capacity()),
                    batches: buffer,
                    count: partition.batch_count,
                    // One that expects something has one batch.
                    expect: expect.take(),
                })),
            });
        }
        if let Some(index) = index {
            let slot = self.calls.get_mut(index);
            slot.hint = forwarded.hint();
            if slot.outstanding == 0 {
                self.answer_produce(index, out);
            }
        }
    }

    fn answer_produce(&mut self, index: usize, out: &mut Vec<u8>) {
        let slot = self.calls.get(index);
        let header = slot.header;
        let mut status = Status::OK;
        if let Some(shard) = slot.hint {
            status = status.with_shard_hint(shard);
        }
        if slot.parts.iter().all(|part| part.failure.is_none()) {
            // Every part succeeded: no message borrows from the slot, so the
            // reused list serves, and nothing is allocated.
            let mut parts = core::mem::take(&mut self.produce_parts);
            parts.clear();
            parts.extend(slot.parts.iter().map(|part| {
                ProducePartitionResponse::new(
                    part.partition,
                    ErrorCode::NONE,
                    None,
                    part.base_offset,
                    part.log_append_time,
                    part.log_start_offset,
                )
            }));
            send(
                out,
                &header,
                &ProduceResponse::new(status, List::new(&parts)),
            );
            self.produce_parts = parts;
        } else {
            let failures = slot.parts.iter().filter_map(|part| part.failure.as_ref());
            if let Some(ms) = failures.filter_map(|failure| failure.retry_after_ms).max() {
                status = status.with_retry_after_ms(ms);
            }
            let parts: Vec<_> = slot
                .parts
                .iter()
                .map(|part| {
                    let (code, message) = part
                        .failure
                        .as_ref()
                        .map_or((ErrorCode::NONE, None), |f| (f.code, Some(&*f.message)));
                    ProducePartitionResponse::new(
                        part.partition,
                        code,
                        message,
                        part.base_offset,
                        part.log_append_time,
                        part.log_start_offset,
                    )
                })
                .collect();
            let mut response = ProduceResponse::new(status, List::new(&parts));
            // Only a produce of one batch expects an offset.
            let first = slot.parts.first();
            response.last_offset =
                first.and_then(|part| last_offset(part.failure.as_ref(), part.base_offset));
            send(out, &header, &response);
        }
        self.release(index);
    }

    /// Starts a fetch: reads every partition, from the shard that serves
    /// each, without waiting.
    fn fetch(
        &mut self,
        now: Instant,
        header: &Header,
        request: &FetchRequest<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        if request.partitions.len() > MAX_REQUEST_PARTITIONS {
            error(
                out,
                header,
                ErrorCode::INVALID_REQUEST,
                "a fetch names at most 1000 partitions; split it",
            );
            return;
        }
        let filter = match request.filter.map(SubjectFilter::parse).transpose() {
            Ok(filter) => filter.map(Arc::new),
            Err(e) => {
                self.message.clear();
                let _ = write!(self.message, "{e}");
                error(out, header, ErrorCode::INVALID_REQUEST, &self.message);
                return;
            }
        };
        let wait = Duration::from_millis(u64::from(request.max_wait_ms));
        let kind = CallKind::Fetch {
            max_bytes: request.max_bytes,
            min_bytes: request.min_bytes,
            wait_until: now.saturating_add(wait).min(deadline),
            filter,
            watching: false,
        };
        let Some(index) = self.take_slot(header, kind, deadline, out) else {
            return;
        };
        let mut forwarded = Forwarded::None;
        for partition in request.partitions {
            let mut part = Part::new(partition.partition_uid);
            part.position = partition.position;
            part.max = partition.partition_max_bytes.min(request.max_bytes);
            match self.view.route(partition.partition_uid) {
                Some(route) => {
                    part.shard = route.shard;
                    forwarded.note(route.shard, self.node.shard);
                }
                None => part.failure = Some(unknown_partition(partition.partition_uid)),
            }
            self.calls.get_mut(index).parts.push(part);
        }
        self.calls.get_mut(index).hint = forwarded.hint();
        self.read_round(index, out);
    }

    /// Reads every partition of a fetch that can still return data.
    fn read_round(&mut self, index: usize, out: &mut Vec<u8>) {
        let slot = self.calls.get_mut(index);
        slot.round = slot.round.wrapping_add(1);
        let CallKind::Fetch {
            filter, watching, ..
        } = &mut slot.kind
        else {
            return;
        };
        *watching = false;
        let filter = filter.clone();
        let mut sent = 0;
        for part_index in 0..slot.parts.len() {
            let part = &slot.parts[part_index];
            if !part.can_take_more() {
                continue;
            }
            let held = u32::try_from(part.data.len()).unwrap_or(u32::MAX);
            let call = slot.call_ref(part_index);
            let op = DataOp::Read(ReadOp {
                partition: part.partition,
                position: part.position,
                max_bytes: part.max.saturating_sub(held),
                filter: filter.clone(),
                out: self.pool.take(self.typical_read),
            });
            self.work.push(Work {
                call,
                target: Target::Shard(part.shard),
                op: WorkOp::Data(op),
            });
            sent += 1;
        }
        slot.outstanding = sent;
        if sent == 0 {
            self.answer_fetch(index, out);
        }
    }

    fn read_done(
        &mut self,
        now: Instant,
        index: usize,
        call: CallRef,
        done: ReadDone,
        out: &mut Vec<u8>,
    ) {
        self.typical_read = done.data.len();
        let slot = self.calls.get_mut(index);
        // An answer from an earlier round of the fetch is stale.
        let part = slot.parts.get_mut(call.part as usize);
        let Some(part) = part.filter(|_| call.round == slot.round) else {
            self.pool.give(done.data);
            return;
        };
        part.high_watermark = done.high_watermark;
        part.log_start_offset = done.log_start_offset;
        let damaged = |failure: &Failure| failure.code == ErrorCode::DATA_DAMAGED;
        if !part.data.is_empty() && done.failure.as_ref().is_some_and(damaged) {
            // The fetch returns the batches before the damage, and the next
            // one, which starts at it, learns of it.
            part.full = true;
            slot.outstanding = slot.outstanding.saturating_sub(1);
            self.pool.give(done.data);
            if self.calls.get(index).outstanding == 0 {
                self.after_reads(now, index, out);
            }
            return;
        }
        part.failure = done.failure;
        part.position = Position::Offset(done.next_offset);
        part.next_offset = done.next_offset;
        slot.outstanding = slot.outstanding.saturating_sub(1);
        // The first read of a part keeps the buffer it came in; a later
        // round adds to it.
        if part.data.is_empty() {
            let empty = core::mem::replace(&mut part.data, done.data);
            part.claim = done.claim;
            self.pool.give(empty);
        } else {
            // Only the first batch of a part may go past its limit: what a
            // later read brings beyond it waits for the next fetch.
            let mut total = part.data.len();
            let (bytes, _) = keep_within(&done.data, &mut total, part.max as usize);
            let taken =
                match batch::decode(&done.data[bytes..], part.partition, &batch::Limits::DEFAULT) {
                    Ok(batch::Decoded::Batch(view, _)) => {
                        part.next_offset = view.base_offset();
                        part.position = Position::Offset(part.next_offset);
                        part.full = true;
                        &done.data[..bytes]
                    }
                    // Nothing was left out, or the batch left out is one this
                    // node cannot read here: the read is returned whole, so that
                    // the fetch never skips a batch.
                    _ => &done.data[..],
                };
            part.data.extend_from_slice(taken);
            part.claim.grow(taken.len());
            self.pool.give(done.data);
        }
        if self.calls.get(index).outstanding == 0 {
            self.after_reads(now, index, out);
        }
    }

    /// Answers a fetch that has enough, or waits for data on every
    /// partition it read from.
    fn after_reads(&mut self, now: Instant, index: usize, out: &mut Vec<u8>) {
        let slot = self.calls.get_mut(index);
        let CallKind::Fetch {
            min_bytes,
            wait_until,
            watching,
            ..
        } = &mut slot.kind
        else {
            return;
        };
        let total: usize = slot.parts.iter().map(|p| p.data.len()).sum();
        let enough = total >= (*min_bytes).max(1) as usize;
        // Only a part that can take more is worth waiting on: a full one
        // would wake the fetch for data it cannot return.
        let waitable = slot.parts.iter().filter(|p| p.can_take_more()).count();
        if enough || now >= *wait_until || waitable == 0 {
            self.answer_fetch(index, out);
            return;
        }
        *watching = true;
        let until = *wait_until;
        slot.round = slot.round.wrapping_add(1);
        for part_index in 0..slot.parts.len() {
            let part = &slot.parts[part_index];
            if !part.can_take_more() {
                continue;
            }
            let call = slot.call_ref(part_index);
            self.work.push(Work {
                call,
                target: Target::Shard(part.shard),
                op: WorkOp::Data(DataOp::Watch {
                    partition: part.partition,
                    offset: part.next_offset,
                    until,
                    id: watch_id(self.node.shard, self.id, call),
                }),
            });
        }
        slot.outstanding = u32::try_from(waitable).unwrap_or(u32::MAX);
    }

    fn watched(
        &mut self,
        now: Instant,
        index: usize,
        call: CallRef,
        fired: bool,
        out: &mut Vec<u8>,
    ) {
        let slot = self.calls.get_mut(index);
        // Every read and every set of watches starts a round, so an answer
        // from an earlier one, such as a watch cancelled when another fired,
        // is dropped here.
        if call.round != slot.round {
            return;
        }
        assert!(
            matches!(slot.kind, CallKind::Fetch { watching: true, .. }),
            "only a fetch watches, and only in the round that set its watches"
        );
        slot.outstanding = slot.outstanding.saturating_sub(1);
        if fired {
            // Data came on one partition: stop waiting on the others, and
            // read them all again.
            self.unwatch(index, Some(call.part));
            self.read_round(index, out);
        } else if slot.outstanding == 0 {
            let _ = now;
            self.answer_fetch(index, out);
        }
    }

    /// Cancels the watches of a fetch, all but `except`.
    fn unwatch(&mut self, index: usize, except: Option<u32>) {
        let slot = self.calls.get(index);
        if !matches!(slot.kind, CallKind::Fetch { watching: true, .. }) {
            return;
        }
        for (part_index, part) in slot.parts.iter().enumerate() {
            let call = slot.call_ref(part_index);
            // A part that was not watched is not found, which costs the
            // shard a lookup.
            if except == Some(call.part) {
                continue;
            }
            self.work.push(Work {
                call: CallRef::NONE,
                target: Target::Shard(part.shard),
                op: WorkOp::Data(DataOp::Unwatch {
                    partition: part.partition,
                    id: watch_id(self.node.shard, self.id, call),
                }),
            });
        }
    }

    fn answer_fetch(&mut self, index: usize, out: &mut Vec<u8>) {
        let slot = self.calls.get_mut(index);
        let header = slot.header;
        let max_bytes = match slot.kind {
            CallKind::Fetch { max_bytes, .. } => max_bytes as usize,
            _ => usize::MAX,
        };
        // Keep whole batches, in partition order, within `max_bytes`; the
        // first batch always goes, so a large batch is never stuck.
        let mut total = 0_usize;
        for part in &mut slot.parts {
            let (bytes, batches) = keep_within(&part.data, &mut total, max_bytes);
            // The next fetch starts with the first batch left out.
            if let Some(header) = part.data[bytes..].first_chunk()
                && let Ok(left_out) =
                    batch::decode_header(header, part.partition, &batch::Limits::DEFAULT)
            {
                part.next_offset = left_out.base_offset;
            }
            part.data.truncate(bytes);
            part.batch_count = batches;
        }
        let mut status = Status::OK;
        if let Some(shard) = slot.hint {
            status = status.with_shard_hint(shard);
        }
        let mut parts = core::mem::take(&mut self.fetch_parts);
        parts.clear();
        parts.extend(slot.parts.iter().map(|part| {
            FetchPartitionResponse::new(
                part.partition,
                part.failure.as_ref().map_or(ErrorCode::NONE, |f| f.code),
                part.high_watermark,
                part.log_start_offset,
                part.batch_count,
                part.next_offset,
            )
        }));
        let data_len: usize = slot.parts.iter().map(|p| p.data.len()).sum();
        let response = FetchResponse::new(status, List::new(&parts));
        if frame::encode(out, header.request_id, Flags::END, 0, &response, data_len).is_ok() {
            for part in &slot.parts {
                out.extend_from_slice(&part.data);
            }
        } else {
            error(
                out,
                &header,
                ErrorCode::INVALID_REQUEST,
                "the answer would be over the 1 MiB message limit; fetch fewer partitions",
            );
        }
        self.fetch_parts = parts;
        self.release(index);
    }

    /// Whether this shard serves `partition`. If it does not, the client is
    /// told where to go with a request that stays open.
    fn is_here(&mut self, header: &Header, partition: PartitionUid, out: &mut Vec<u8>) -> bool {
        let Some(route) = self.view.route(partition) else {
            send_failure(out, header, &unknown_partition(partition));
            return false;
        };
        let shard = route.shard;
        if shard == self.node.shard {
            return true;
        }
        self.message.clear();
        let _ = write!(
            self.message,
            "partition {partition} is served by shard {}; send {} to that shard's port",
            shard.get(),
            header.api_key
        );
        let status = Status::error(ErrorCode::WRONG_SHARD, &self.message).with_shard_hint(shard);
        status_only(out, header, status);
        false
    }

    fn subscribe(
        &mut self,
        header: &Header,
        request: &SubscribeRequest<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        if !self.is_here(header, request.partition_uid, out) {
            return;
        }
        let filter = match request.filter.map(SubjectFilter::parse).transpose() {
            Ok(filter) => filter.map(Arc::new),
            Err(e) => {
                self.message.clear();
                let _ = write!(self.message, "{e}");
                error(out, header, ErrorCode::INVALID_REQUEST, &self.message);
                return;
            }
        };
        let kind = CallKind::Subscribe {
            partition: request.partition_uid,
            started: false,
        };
        let Some(index) = self.take_slot(header, kind, deadline, out) else {
            return;
        };
        let slot = self.calls.get_mut(index);
        slot.outstanding = 1;
        let call = slot.call_ref(0);
        self.work.push(Work {
            call,
            target: Target::Shard(self.node.shard),
            op: WorkOp::Data(DataOp::Subscribe(SubscribeOp {
                partition: request.partition_uid,
                id: subscription_id(self.id, index),
                position: request.position,
                filter,
                records: request.credit.records,
                bytes: request.credit.bytes,
                group: request
                    .group
                    .map(|read| (read.subscription_uid, read.epoch)),
            })),
        });
    }

    fn subscribed(&mut self, index: usize, result: Result<Offset, Failure>, out: &mut Vec<u8>) {
        let slot = self.calls.get_mut(index);
        let header = slot.header;
        match result {
            Ok(offset) => {
                if let CallKind::Subscribe { started, .. } = &mut slot.kind {
                    *started = true;
                }
                slot.outstanding = 0;
                let response = SubscribeResponse::new(Status::OK, offset);
                let _ = frame::encode(out, header.request_id, Flags::EMPTY, 0, &response, 0);
            }
            Err(failure) => {
                send_failure(out, &header, &failure);
                // The shard holds nothing for a subscription it refused.
                self.release(index);
            }
        }
    }

    fn credit(&mut self, request: &CreditRequest) {
        let Some(index) = self.calls.find_request(request.subscription) else {
            return;
        };
        let CallKind::Subscribe { partition, .. } = self.calls.get(index).kind else {
            return;
        };
        self.work.push(Work {
            call: CallRef::NONE,
            target: Target::Shard(self.node.shard),
            op: WorkOp::Data(DataOp::Credit {
                partition,
                id: subscription_id(self.id, index),
                records: request.credit.records,
                bytes: request.credit.bytes,
            }),
        });
    }

    fn cancel(&mut self, header: &Header, out: &mut Vec<u8>) {
        // A request that already finished has nothing to cancel.
        if let Some(index) = self.calls.find_request(header.request_id) {
            // Whoever cancels is not at work on what it holds.
            let why = (ErrorCode::CANCELLED, "the request was cancelled");
            self.end(index, why, true, out);
        }
    }

    /// Ends the request in `index` with an error: answers it, and queues
    /// the work that frees what it holds on the shards.
    fn finish_with(&mut self, index: usize, code: ErrorCode, message: &str, out: &mut Vec<u8>) {
        // A consumer that is cut off may still be at work on what it holds.
        self.end(index, (code, message), false, out);
    }

    /// As [`finish_with`](Self::finish_with), and says whether a consumer
    /// gives back what it holds.
    fn end(
        &mut self,
        index: usize,
        (code, message): (ErrorCode, &str),
        releases: bool,
        out: &mut Vec<u8>,
    ) {
        let header = self.calls.get(index).header;
        error(out, &header, code, message);
        self.unwatch(index, None);
        if let CallKind::Subscribe { partition, .. } = self.calls.get(index).kind {
            self.work.push(Work {
                call: CallRef::NONE,
                target: Target::Shard(self.node.shard),
                op: WorkOp::Data(DataOp::Unsubscribe {
                    partition,
                    id: subscription_id(self.id, index),
                }),
            });
        }
        self.leave(index, releases);
        self.part(index);
        self.release(index);
    }

    /// Frees a slot and gives its buffers back.
    fn release(&mut self, index: usize) {
        for buffer in self.calls.free(index) {
            self.pool.give(buffer);
        }
    }

    fn handshake_required(&mut self, header: &Header, out: &mut Vec<u8>) {
        if !header.flags.contains(Flags::NO_REPLY) {
            error(
                out,
                header,
                ErrorCode::HANDSHAKE_REQUIRED,
                "send Hello before any other request; the connection is closed",
            );
        }
        self.phase = Phase::Closed;
    }

    /// Answers a frame header that can never be valid, then the caller
    /// closes. The request is named from the header's bytes, where they
    /// arrived.
    fn refuse_header(&mut self, h: &[u8; HEADER_LEN], problem: &DecodeError, out: &mut Vec<u8>) {
        let api_key = ApiKey::new(u16::from_le_bytes([h[8], h[9]]));
        let api_version = u16::from_le_bytes([h[10], h[11]]);
        let request_id = RequestId::new(u32::from_le_bytes([h[12], h[13], h[14], h[15]]));
        self.message.clear();
        let _ = write!(self.message, "{problem}; the connection is closed");
        let status = Status::error(problem.code(), &self.message);
        let _ = frame::encode_error(
            out,
            api_key,
            api_version,
            request_id,
            &ErrorResponse::new(status),
        );
    }
}

/// Checks a produce before any work is queued, so that a bad request
/// queues nothing: the partition count, then that the data splits into as
/// many batches as the request says.
fn check_produce(
    request: &ProduceRequest<'_>,
    frame: &Frame<'_>,
    message: &mut String,
) -> Result<(), (ErrorCode, Option<&'static str>)> {
    if request.partitions.len() > MAX_REQUEST_PARTITIONS {
        return Err((
            ErrorCode::INVALID_REQUEST,
            Some("a produce names at most 1000 partitions; split it"),
        ));
    }
    let wanted: u64 = request
        .partitions
        .iter()
        .map(|p| u64::from(p.batch_count))
        .sum();
    let mut found = 0_u64;
    for batch in frame.batches() {
        if let Err(e) = batch {
            message.clear();
            let _ = write!(message, "{e}");
            return Err((e.code(), None));
        }
        found += 1;
    }
    if found != wanted {
        message.clear();
        let _ = write!(
            message,
            "the request says its data holds {wanted} batches, but it holds {found}"
        );
        return Err((ErrorCode::INVALID_REQUEST, None));
    }
    if request.expect.is_some() && (request.partitions.len() != 1 || wanted != 1) {
        return Err((
            ErrorCode::INVALID_REQUEST,
            Some("a produce that expects an offset has one batch, for one partition"),
        ));
    }
    Ok(())
}

/// Which shards a request was sent to, to hint at the right one.
enum Forwarded {
    None,
    One(ShardId),
    Many,
}

impl Forwarded {
    /// A part went to `shard`, from the shard `here`.
    fn note(&mut self, shard: ShardId, here: ShardId) {
        if shard == here {
            return;
        }
        *self = match self {
            Self::None => Self::One(shard),
            Self::One(one) if *one == shard => Self::One(shard),
            Self::One(_) | Self::Many => Self::Many,
        };
    }

    /// The shard to name in `shard_hint`: the one every forwarded part
    /// went to, if there was one.
    const fn hint(&self) -> Option<ShardId> {
        match self {
            Self::One(shard) => Some(*shard),
            Self::None | Self::Many => None,
        }
    }
}

/// The ID of the subscription in slot `index` of session `session`.
fn subscription_id(session: u32, index: usize) -> SubscriptionId {
    SubscriptionId((u64::from(session) << 16) | (index as u64 & 0xFFFF))
}

/// A watch's ID, unique on any shard among live watches: the session's
/// shard and number, and the call's slot, generation, round and part.
fn watch_id(shard: ShardId, session: u32, call: CallRef) -> u64 {
    (u64::from(shard.get()) << 48)
        | (u64::from(session & 0x00FF_FFFF) << 24)
        | (u64::from(call.slot & 0xFF) << 16)
        | (u64::from(call.round & 0xFF) << 8)
        | u64::from(call.part & 0xFF)
}

/// How many bytes and whole batches of `data` fit, with `total` bytes
/// already kept, within `max`; the first batch of all always does.
fn keep_within(data: &[u8], total: &mut usize, max: usize) -> (usize, u32) {
    let mut kept = 0_usize;
    let mut count = 0_u32;
    let mut rest = data;
    while let Some(len) = rest
        .get(8..12)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(|b| u32::from_le_bytes(b) as usize)
    {
        if len == 0 || len > rest.len() || (*total > 0 && *total + len > max) {
            break;
        }
        *total += len;
        kept += len;
        count += 1;
        rest = &rest[len..];
    }
    (kept, count)
}

fn unknown_partition(partition: PartitionUid) -> Failure {
    Failure::new(
        ErrorCode::UNKNOWN_PARTITION,
        format!("no partition {partition} on this node; refresh the metadata and retry"),
    )
}

/// Appends a response to `header`'s request.
fn send<'m, M: deras_proto::api::Message<'m>>(out: &mut Vec<u8>, header: &Header, response: &M) {
    if frame::encode(out, header.request_id, Flags::END, 0, response, 0).is_err() {
        error(
            out,
            header,
            ErrorCode::INVALID_REQUEST,
            "the answer would be over the 1 MiB message limit; ask for less",
        );
    }
}

/// Appends an answer to `header`'s request that carries only a status.
fn error(out: &mut Vec<u8>, header: &Header, code: ErrorCode, message: &str) {
    status_only(out, header, Status::error(code, message));
}

fn status_only(out: &mut Vec<u8>, header: &Header, status: Status<'_>) {
    // A status alone fits in a frame: the message comes from this module,
    // short, or from a decode error that names a field and a number.
    let _ = frame::encode_error(
        out,
        header.api_key,
        header.api_version,
        header.request_id,
        &ErrorResponse::new(status),
    );
}

fn send_failure(out: &mut Vec<u8>, header: &Header, failure: &Failure) {
    let mut status = Status::error(failure.code, &failure.message);
    if let Some(ms) = failure.retry_after_ms {
        status = status.with_retry_after_ms(ms);
    }
    status_only(out, header, status);
}

/// `duration` in whole milliseconds, saturating at `u32::MAX`.
fn millis(duration: Duration) -> u32 {
    u32::try_from(duration.as_millis()).unwrap_or(u32::MAX)
}
