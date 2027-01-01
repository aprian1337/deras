// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Clients talk to a node of two shards in the native protocol, through
//! the server's own sessions and engines, while their connections are cut,
//! their bytes arrive in pieces, and the node crashes (issue #88).

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU16;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_meta::StoreOptions;
use deras_proto::api::{
    Acks, ApiKey, ApiVersions, ConfigEntry, CreateStreamRequest, ErrorResponse, FetchPartition,
    FetchRequest, HelloRequest, InitProducerIdRequest, List, Message, Position, ProducePartition,
    ProduceRequest, Response,
};
use deras_proto::batch::{self, Decoded, Limits as BatchLimits};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::{self, Flags, Header, Kind, PREAMBLE, RequestId};
use deras_proto::{Offset, PartitionUid, RequestToken, ShardId};
use deras_server::conn::{Limits, Node, Session, Step};
use deras_server::engine::local::Local;
use deras_server::engine::sample::{self, From};
use deras_server::engine::{DataConfig, MetaConfig};

use super::{Outcome, Violation, index};
use crate::TraceHash;

/// Virtual time between two rounds.
const TICK: Duration = Duration::from_millis(5);
/// Rounds in one run.
const ROUNDS: u64 = 400;
/// Batches a producer keeps in flight, as the SDK.
const IN_FLIGHT: usize = 5;
pub(super) const SHARDS: u16 = 2;
const PARTITIONS: u32 = 4;
const WALL: i64 = 1_700_000_000_000;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServingTally {
    /// Requests the clients sent.
    pub requests: u64,
    /// Batches acknowledged.
    pub acked: u64,
    /// Produce answers that named the shard to go to: the request was
    /// forwarded.
    pub forwarded: u64,
    /// Batches sent again after a cut connection or a crash.
    pub retries: u64,
    /// Fetches that waited for records and were woken by them.
    pub woken: u64,
    /// Records fetched.
    pub fetched: u64,
    /// Connections cut.
    pub cuts: u64,
    /// Node crashes.
    pub crashes: u64,
    /// Requests refused with a retryable error.
    pub refused: u64,
    /// Reads of blocks that were in no cache, made beside other work.
    pub file_reads: u64,
    /// Operations that waited for a commit of their partition.
    pub waits: u64,
}

/// The result of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServingOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: ServingTally,
}

/// A flaw to plant, to show the checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ServingPlant {
    /// No flaw: the run of [`serving`].
    Nothing,
    /// Producers retry without their producer ID, so a retry of a batch
    /// that was written is written again.
    PlainRetries,
    /// The stream syncs nothing, so a crash loses acknowledged batches.
    NoSync,
}

/// Runs the serving scenario for `seed`.
///
/// Producers, each with a producer ID, keep up to five batches in flight
/// to a partition, often through the shard that does not serve it. Fetchers
/// long-poll partitions from the start. Bytes reach either side in pieces;
/// connections are cut, losing what was in flight, and clients reconnect
/// to a random shard and send their unanswered batches again; the node
/// crashes and restarts.
///
/// - Every request is answered once on its connection, in order of the
///   work it needed, and a produce through the wrong shard names the right
///   one.
/// - An offset, once read, always holds the same batch.
/// - An acknowledged batch survives every crash, at the offsets it was
///   acknowledged with.
/// - At the end, each producer's batches are in the log once each, in
///   sequence order, with no gap: retries never wrote twice.
/// - Nothing waits in the node once every client is answered.
#[must_use]
pub fn serving(seed: u64) -> ServingOutcome {
    serving_with(seed, ServingPlant::Nothing)
}

/// Runs the scenario for `seed` with `plant` planted. With
/// [`ServingPlant::Nothing`] it is [`serving`]; with any other flaw, the
/// run fails.
#[must_use]
pub fn serving_with(seed: u64, plant: ServingPlant) -> ServingOutcome {
    block_on(run(seed, plant))
}

/// A batch a producer sent and has not heard back about.
struct InFlight {
    sequence: u32,
    records: u32,
    /// The request it went in, on the current connection.
    request: Option<u32>,
    /// Whether it was sent before, on this connection or an earlier one.
    sent: bool,
}

enum Role {
    Producer {
        id: i64,
        epoch: i16,
        partition: PartitionUid,
        next: u32,
        in_flight: VecDeque<InFlight>,
    },
    Fetcher {
        partition: PartitionUid,
        next: Offset,
        polling: Option<(u32, bool)>,
    },
}

struct Client {
    role: Role,
    shard: u16,
    /// Whether the node's preamble on this connection was read.
    greeted: bool,
    /// Bytes on their way to the node; on their way back; and arrived but
    /// not yet a whole frame.
    to_node: Vec<u8>,
    on_wire: Vec<u8>,
    from_node: Vec<u8>,
    next_id: u32,
    /// Requests whose batches were sent again on this connection: their
    /// answers, still on the way, are ignored.
    stale: BTreeSet<u32>,
}

struct State {
    rng: SeededRng,
    plant: ServingPlant,
    fs: MemFs,
    node: Local<MemFs>,
    sessions: Vec<Session>,
    outs: Vec<Vec<u8>>,
    clients: Vec<Client>,
    partitions: Vec<(PartitionUid, ShardId)>,
    now: Instant,
    /// What each offset was read to hold: the producer and sequence.
    read: BTreeMap<(PartitionUid, u64), (i64, u32)>,
    /// Every acknowledged batch: producer and sequence to its offset.
    acked: BTreeMap<(i64, u32), (PartitionUid, u64)>,
    trace: TraceHash,
    steps: u64,
    tally: ServingTally,
}

async fn run(seed: u64, plant: ServingPlant) -> ServingOutcome {
    let fs = MemFs::new();
    let result = match Box::pin(State::open(seed, plant, fs)).await {
        Ok(mut state) => {
            let result = Box::pin(state.run()).await;
            return ServingOutcome {
                outcome: Outcome {
                    seed,
                    trace: state.trace,
                    steps: state.steps,
                    result,
                },
                tally: state.tally,
            };
        }
        Err(violation) => Err(violation),
    };
    ServingOutcome {
        outcome: Outcome {
            seed,
            trace: TraceHash::new(),
            steps: 0,
            result,
        },
        tally: ServingTally::default(),
    }
}

/// The wall clock at `now`, in ms since the epoch.
pub(super) fn wall_ms(now: Instant) -> i64 {
    WALL + i64::try_from(now.as_nanos() / 1_000_000).unwrap_or(0)
}

pub(super) fn violation(at: Instant, message: String) -> Violation {
    Violation { at, message }
}

pub(super) async fn open_node(fs: &MemFs, seed: u64, now: Instant) -> Result<Local<MemFs>, String> {
    let mut store = StoreOptions::new(NonZeroU16::new(SHARDS).unwrap_or(NonZeroU16::MIN));
    // Small blocks and segments: the in-memory disk zeroes what a segment
    // reserves, and small segments roll during the run.
    let segment = &mut store.log.segment;
    segment.block_bytes = 512;
    segment.write_buffer_bytes = 1024;
    segment.preallocate_bytes = 2048;
    segment.index_interval_bytes = 1024;
    segment.limits.max_batch_len = 8 * 1024;
    segment.max_segment_bytes = 32 * 1024;
    Local::open(
        fs.clone(),
        "",
        MetaConfig::new(store),
        DataConfig::small(),
        seed,
        wall_ms(now),
        now,
    )
    .await
    .map_err(|e| format!("the node did not open: {e}"))
}

pub(super) fn node_info(shard: u16) -> Rc<Node> {
    Rc::new(Node {
        version: "0.0.0",
        shard: ShardId::new(shard),
        port: 7400,
        shard_ports: vec![7401, 7402],
        limits: Limits {
            max_in_flight: 16,
            ..Limits::default()
        },
    })
}

pub(super) fn hello() -> Vec<u8> {
    let apis = [ApiVersions::new(ApiKey::PING, 0, 0)];
    let mut out = PREAMBLE.to_vec();
    let hello = HelloRequest::new("sim", "0", "", "", List::new(&apis));
    let _ = frame::encode(&mut out, RequestId::new(0), Flags::EMPTY, 0, &hello, 0);
    out
}

impl State {
    async fn open(seed: u64, plant: ServingPlant, fs: MemFs) -> Result<Self, Violation> {
        let fail = |message: String| violation(Instant::ZERO, message);
        fs.create_dir(Path::new("")).await.ok();
        let node = open_node(&fs, seed, Instant::ZERO).await.map_err(fail)?;
        let mut state = Self {
            rng: SeededRng::new(seed),
            plant,
            fs,
            node,
            sessions: Vec::new(),
            outs: Vec::new(),
            clients: Vec::new(),
            partitions: Vec::new(),
            now: Instant::ZERO,
            read: BTreeMap::new(),
            acked: BTreeMap::new(),
            trace: TraceHash::new(),
            steps: 0,
            tally: ServingTally::default(),
        };
        Box::pin(state.setup()).await?;
        Ok(state)
    }

    fn fail(&self, message: String) -> Violation {
        violation(self.now, message)
    }

    fn wall_ms(&self) -> i64 {
        wall_ms(self.now)
    }

    /// One admin call on a connection of its own, run to its answer.
    async fn admin<'m, M: Message<'m>>(&mut self, message: &M) -> Result<Vec<u8>, Violation> {
        let mut session =
            Session::open(node_info(1), Arc::clone(self.node.view()), 0, "", self.now)
                .with_pool(self.node.pool().clone());
        let mut input = hello();
        let _ = frame::encode(&mut input, RequestId::new(1), Flags::EMPTY, 0, message, 0);
        let mut out = Vec::new();
        session.receive(self.now, &input, &mut out);
        let mut outs = [out];
        Box::pin(self.node.run(
            core::slice::from_mut(&mut session),
            &mut outs,
            self.now,
            self.wall_ms(),
        ))
        .await;
        let [out] = outs;
        let frames = frames(&out);
        let Some((_, meta, _)) = frames.into_iter().find(|(h, _, _)| h.request_id.get() == 1)
        else {
            return Err(self.fail(String::from("an admin request got no answer")));
        };
        Ok(meta)
    }

    async fn setup(&mut self) -> Result<(), Violation> {
        let subjects = ["orders.>"];
        let fsync = [ConfigEntry::new("fsync", "none")];
        let configs: &[ConfigEntry<'_>] = match self.plant {
            ServingPlant::NoSync => &fsync,
            ServingPlant::Nothing | ServingPlant::PlainRetries => &[],
        };
        let create = CreateStreamRequest::new(
            "orders",
            List::new(&subjects),
            PARTITIONS,
            List::new(configs),
            RequestToken::new(1),
        );
        let meta = self.admin(&create).await?;
        if !matches!(
            Response::decode(ApiKey::CREATE_STREAM, 0, &meta),
            Ok(Response::CreateStream(_))
        ) {
            let why = ErrorResponse::decode(&meta).map(|e| format!("{:?}", e.status));
            return Err(self.fail(format!("the stream was not created: {why:?}")));
        }
        let view = Arc::clone(self.node.view());
        self.partitions = view
            .streams()
            .flat_map(|s| s.partitions.iter().map(|p| (p.uid, p.shard)))
            .collect();
        let producers = 2 + index(self.rng.below(3));
        for n in 0..producers {
            let name = format!("producer-{n}");
            let meta = self
                .admin(&InitProducerIdRequest::new(Some(&name), None))
                .await?;
            let Ok(Response::InitProducerId(init)) =
                Response::decode(ApiKey::INIT_PRODUCER_ID, 0, &meta)
            else {
                return Err(self.fail(String::from("no producer ID")));
            };
            let Some(identity) = init.producer else {
                return Err(self.fail(String::from("no producer ID")));
            };
            let partition = self.partitions[index(self.rng.below(u64::from(PARTITIONS)))].0;
            self.add_client(Role::Producer {
                id: i64::try_from(identity.id.get()).unwrap_or(i64::MAX),
                epoch: i16::try_from(identity.epoch.get()).unwrap_or(i16::MAX),
                partition,
                next: 0,
                in_flight: VecDeque::new(),
            });
        }
        for &(partition, _) in &self.partitions.clone() {
            self.add_client(Role::Fetcher {
                partition,
                next: Offset::ZERO,
                polling: None,
            });
        }
        Ok(())
    }

    fn add_client(&mut self, role: Role) {
        let shard = u16::try_from(self.rng.below(u64::from(SHARDS))).unwrap_or(0);
        self.clients.push(Client {
            role,
            shard,
            greeted: false,
            to_node: hello(),
            on_wire: Vec::new(),
            from_node: Vec::new(),
            next_id: 1,
            stale: BTreeSet::new(),
        });
        let number = u32::try_from(self.sessions.len() + 1).unwrap_or(u32::MAX);
        self.sessions.push(
            Session::open(
                node_info(shard),
                Arc::clone(self.node.view()),
                number,
                "",
                self.now,
            )
            .with_pool(self.node.pool().clone()),
        );
        self.outs.push(Vec::new());
    }

    async fn run(&mut self) -> Result<(), Violation> {
        for _ in 0..ROUNDS {
            self.round(true).await?;
        }
        // No more faults or new work: everything in flight is answered.
        for _ in 0..400 {
            self.round(false).await?;
            if self.settled() {
                break;
            }
        }
        if !self.settled() {
            return Err(self.fail(String::from("requests were still unanswered after the run")));
        }
        self.count_work();
        self.finish().await
    }

    /// Counts what the node did beside its steps, before it goes.
    fn count_work(&mut self) {
        for shard in 0..usize::from(SHARDS) {
            self.tally.file_reads += self.node.shard(shard).file_reads();
            self.tally.waits += self.node.shard(shard).waits();
        }
    }

    fn settled(&self) -> bool {
        self.clients.iter().all(|c| match &c.role {
            Role::Producer { in_flight, .. } => in_flight.is_empty(),
            Role::Fetcher { polling, .. } => polling.is_none(),
        })
    }

    /// Every now and then the disk takes a while to sync, and the node goes
    /// on with what else there is meanwhile.
    fn slow_down(&mut self, chaos: bool) {
        let is_slow = chaos && self.rng.chance(1, 3);
        let polls = if is_slow { 1 + self.rng.below(8) } else { 0 };
        let polls = u32::try_from(polls).unwrap_or(0);
        self.fs.faults().slow_syncs(polls);
        self.node.leave_files(is_slow);
    }

    async fn round(&mut self, chaos: bool) -> Result<(), Violation> {
        self.now = self.now.saturating_add(TICK);
        self.steps += 1;
        for i in 0..self.clients.len() {
            self.act(i, chaos)?;
        }
        // Bytes reach the node, a piece at a time.
        for i in 0..self.clients.len() {
            let pending = self.clients[i].to_node.len();
            if pending == 0 {
                continue;
            }
            let take = if chaos && self.rng.chance(1, 3) {
                1 + index(self.rng.below(u64::try_from(pending).unwrap_or(1)))
            } else {
                pending
            };
            let mut input: Vec<u8> = self.clients[i].to_node.drain(..take).collect();
            let progress = self.sessions[i].receive(self.now, &input, &mut self.outs[i]);
            // What the session did not take goes back in front.
            let rest = input.split_off(progress.consumed);
            self.clients[i].to_node.splice(0..0, rest);
            if progress.step == Step::Close {
                return Err(self.fail(format!("the node closed client {i}'s connection")));
            }
        }
        for i in 0..self.sessions.len() {
            let mut out = core::mem::take(&mut self.outs[i]);
            self.sessions[i].expire(self.now, &mut out);
            self.outs[i] = out;
        }
        let wall = self.wall_ms();
        self.slow_down(chaos);
        Box::pin(
            self.node
                .run(&mut self.sessions, &mut self.outs, self.now, wall),
        )
        .await;
        self.slow_down(false);
        // Answers travel back a piece at a time too, so a cut loses some.
        for i in 0..self.clients.len() {
            let out = core::mem::take(&mut self.outs[i]);
            self.trace.write(&out);
            let client = &mut self.clients[i];
            client.on_wire.extend_from_slice(&out);
            let pending = client.on_wire.len();
            let take = if chaos && pending > 0 && self.rng.chance(1, 2) {
                index(self.rng.below(u64::try_from(pending).unwrap_or(1)))
            } else {
                pending
            };
            let arrived: Vec<u8> = client.on_wire.drain(..take).collect();
            client.from_node.extend_from_slice(&arrived);
            self.take_answers(i)?;
        }
        if chaos {
            if self.rng.chance(1, 15) {
                let i = index(
                    self.rng
                        .below(u64::try_from(self.clients.len()).unwrap_or(1)),
                );
                self.cut(i).await;
            }
            if self.rng.chance(1, 150) {
                self.crash().await?;
            }
        }
        Ok(())
    }

    /// What client `i` sends this round.
    fn act(&mut self, i: usize, chaos: bool) -> Result<(), Violation> {
        let plain = self.plant == ServingPlant::PlainRetries;
        let now_ms = self.wall_ms();
        let send_more = chaos && self.rng.chance(1, 2);
        let records = 1 + u32::try_from(self.rng.below(3)).unwrap_or(0);
        let client = &mut self.clients[i];
        match &mut client.role {
            Role::Producer {
                id,
                epoch,
                partition,
                next,
                in_flight,
            } => {
                if send_more && in_flight.len() < IN_FLIGHT {
                    in_flight.push_back(InFlight {
                        sequence: *next,
                        records,
                        request: None,
                        sent: false,
                    });
                    *next += records;
                }
                for batch in in_flight.iter_mut().filter(|b| b.request.is_none()) {
                    let from = From {
                        id: *id,
                        epoch: *epoch,
                        sequence: i32::try_from(batch.sequence).unwrap_or(i32::MAX),
                    };
                    // The planted flaw sends retries without the producer.
                    let retry = batch.sent && plain;
                    let value = format!("{id}:{}", batch.sequence);
                    let subjects = vec!["orders.sim"; index(u64::from(batch.records))];
                    let bytes = sample::batch(
                        *partition,
                        &subjects,
                        value.as_bytes(),
                        now_ms,
                        (!retry).then_some(from),
                    )
                    .map_err(|e| violation(self.now, format!("a batch did not encode: {e}")))?;
                    let parts = [ProducePartition::new(*partition, 1)];
                    let request = ProduceRequest::new(Acks::Quorum, List::new(&parts));
                    let id_now = client.next_id;
                    client.next_id += 1;
                    let _ = frame::encode(
                        &mut client.to_node,
                        RequestId::new(id_now),
                        Flags::EMPTY,
                        0,
                        &request,
                        bytes.len(),
                    );
                    client.to_node.extend_from_slice(&bytes);
                    batch.request = Some(id_now);
                    batch.sent = true;
                    self.tally.requests += 1;
                }
            }
            Role::Fetcher {
                partition,
                next,
                polling,
            } => {
                if polling.is_none() && chaos {
                    let parts = [FetchPartition::new(
                        *partition,
                        Position::Offset(*next),
                        1 << 16,
                    )];
                    let request = FetchRequest::new(1 << 16, 40, 1, None, List::new(&parts));
                    let id_now = client.next_id;
                    client.next_id += 1;
                    let _ = frame::encode(
                        &mut client.to_node,
                        RequestId::new(id_now),
                        Flags::EMPTY,
                        0,
                        &request,
                        0,
                    );
                    *polling = Some((id_now, false));
                    self.tally.requests += 1;
                }
            }
        }
        Ok(())
    }

    /// Reads the whole frames client `i` has and checks each answer.
    fn take_answers(&mut self, i: usize) -> Result<(), Violation> {
        let mut bytes = core::mem::take(&mut self.clients[i].from_node);
        if !self.clients[i].greeted {
            if bytes.len() < PREAMBLE.len() {
                self.clients[i].from_node = bytes;
                return Ok(());
            }
            if bytes[..PREAMBLE.len()] != PREAMBLE {
                return Err(self.fail(format!("client {i} got no preamble")));
            }
            bytes.drain(..PREAMBLE.len());
            self.clients[i].greeted = true;
        }
        let mut used = 0;
        while let Ok(frame::Decoded::Frame(frame, len)) = frame::decode(&bytes[used..], u32::MAX) {
            used += len;
            // Request 0 is the handshake.
            if frame.header.kind == Kind::Response && frame.header.request_id.get() != 0 {
                let (header, meta, data) = (frame.header, frame.meta.to_vec(), frame.data.to_vec());
                self.answer(i, &header, &meta, &data)?;
            }
        }
        bytes.drain(..used);
        self.clients[i].from_node = bytes;
        Ok(())
    }

    fn answer(
        &mut self,
        i: usize,
        header: &Header,
        meta: &[u8],
        data: &[u8],
    ) -> Result<(), Violation> {
        let id = header.request_id.get();
        let response = Response::decode(header.api_key, header.api_version, meta);
        let status = match &response {
            Ok(response) => response.status(),
            Err(_) => {
                ErrorResponse::decode(meta)
                    .map_err(|e| self.fail(format!("an answer did not decode: {e}")))?
                    .status
            }
        };
        let code = status.code;
        let hint = status.shard_hint;
        match response {
            Ok(Response::Produce(produce)) => {
                let part = produce.partitions.iter().next();
                let Some(part) = part else {
                    return Err(self.fail(String::from("a produce answer had no partition")));
                };
                self.produced(i, id, part.error_code, part.base_offset, hint)
            }
            Ok(Response::Fetch(fetch)) => {
                let Some(part) = fetch.partitions.iter().next() else {
                    return Err(self.fail(String::from("a fetch answer had no partition")));
                };
                self.fetched(i, id, part.error_code, part.high_watermark, data)
            }
            _ if matches!(
                code.class(),
                Some(ErrorClass::Retryable | ErrorClass::Throttled)
            ) =>
            {
                self.tally.refused += 1;
                self.resend_from(i, id)
            }
            _ => Err(self.fail(format!("client {i}'s request {id} failed: {code}"))),
        }
    }

    /// The batch, or fetch, that request `id` of client `i` carried is to
    /// be sent again, with every batch after it.
    fn resend_from(&mut self, i: usize, id: u32) -> Result<(), Violation> {
        let client = &mut self.clients[i];
        if client.stale.remove(&id) {
            return Ok(());
        }
        match &mut client.role {
            Role::Producer { in_flight, .. } => {
                let Some(at) = in_flight.iter().position(|b| b.request == Some(id)) else {
                    return Err(violation(
                        self.now,
                        format!("client {i} got an answer to {id} it never sent"),
                    ));
                };
                for batch in in_flight.iter_mut().skip(at) {
                    client.stale.extend(batch.request.take());
                }
                client.stale.remove(&id);
            }
            Role::Fetcher { polling, .. } => *polling = None,
        }
        Ok(())
    }

    fn produced(
        &mut self,
        i: usize,
        id: u32,
        code: ErrorCode,
        base_offset: Offset,
        hint: Option<ShardId>,
    ) -> Result<(), Violation> {
        let now = self.now;
        let client = &mut self.clients[i];
        let shard = client.shard;
        if client.stale.remove(&id) {
            return Ok(());
        }
        let Role::Producer {
            id: producer,
            partition,
            in_flight,
            ..
        } = &mut client.role
        else {
            return Err(violation(now, format!("fetcher {i} got a produce answer")));
        };
        let Some(at) = in_flight.iter().position(|b| b.request == Some(id)) else {
            return Err(violation(
                now,
                format!("client {i} got an answer to {id} it never sent"),
            ));
        };
        if code == ErrorCode::OUT_OF_ORDER_SEQUENCE
            || matches!(
                code.class(),
                Some(ErrorClass::Retryable | ErrorClass::Throttled)
            )
        {
            // An earlier batch was refused or lost: send again from here.
            for batch in in_flight.iter_mut().skip(at) {
                client.stale.extend(batch.request.take());
            }
            client.stale.remove(&id);
            self.tally.refused += 1;
            return Ok(());
        }
        if code != ErrorCode::NONE {
            return Err(violation(now, format!("a produce failed: {code}")));
        }
        if at != 0 {
            return Err(violation(
                now,
                format!("client {i}'s batches were answered out of order"),
            ));
        }
        let (producer, partition) = (*producer, *partition);
        let Some(batch) = in_flight.pop_front() else {
            return Err(violation(now, String::from("an answer for no batch")));
        };
        let serving = self
            .partitions
            .iter()
            .find(|(p, _)| *p == partition)
            .map(|(_, s)| *s);
        if serving != Some(ShardId::new(shard)) {
            if hint != serving {
                return Err(self.fail(String::from("a forwarded produce did not name its shard")));
            }
            self.tally.forwarded += 1;
        }
        let key = (producer, batch.sequence);
        let at_offset = (partition, base_offset.get());
        if let Some(first) = self.acked.insert(key, at_offset)
            && first != at_offset
        {
            return Err(self.fail(format!(
                "batch {key:?} was acknowledged at {first:?}, then at {at_offset:?}"
            )));
        }
        self.tally.acked += 1;
        Ok(())
    }

    fn fetched(
        &mut self,
        i: usize,
        id: u32,
        code: ErrorCode,
        high_watermark: Offset,
        data: &[u8],
    ) -> Result<(), Violation> {
        let now = self.now;
        let Role::Fetcher {
            partition,
            next,
            polling,
        } = &mut self.clients[i].role
        else {
            return Err(violation(now, format!("producer {i} got a fetch answer")));
        };
        if polling.map(|(r, _)| r) != Some(id) {
            return Err(violation(
                now,
                format!("fetcher {i} got an answer to {id} it never sent"),
            ));
        }
        *polling = None;
        let (partition, start) = (*partition, *next);
        if code != ErrorCode::NONE {
            return if matches!(
                code.class(),
                Some(ErrorClass::Retryable | ErrorClass::Throttled)
            ) {
                self.tally.refused += 1;
                Ok(())
            } else {
                Err(violation(now, format!("a fetch failed: {code}")))
            };
        }
        let mut offset = start;
        let mut rest = data;
        while !rest.is_empty() {
            let Ok(Decoded::Batch(view, len)) =
                batch::decode(rest, partition, &BatchLimits::DEFAULT)
            else {
                return Err(self.fail(String::from("a fetched batch did not decode")));
            };
            if view.base_offset() < offset {
                return Err(self.fail(String::from("a fetch went backwards")));
            }
            let who = first_value(&view).and_then(|v| parse(&v));
            let Some(who) = who else {
                return Err(self.fail(String::from(
                    "a fetched batch was not one the producers sent",
                )));
            };
            let key = (partition, view.base_offset().get());
            if let Some(first) = self.read.insert(key, who)
                && first != who
            {
                return Err(self.fail(format!("offset {key:?} held {first:?}, then {who:?}")));
            }
            offset = after(&view);
            self.tally.fetched += u64::try_from(view.record_count()).unwrap_or(0);
            rest = &rest[len..];
        }
        if high_watermark < offset {
            return Err(self.fail(String::from(
                "a fetch returned records past the high watermark",
            )));
        }
        if offset > start {
            self.tally.woken += 1;
        }
        if let Role::Fetcher { next, .. } = &mut self.clients[i].role {
            *next = offset;
        }
        Ok(())
    }

    /// Cuts client `i`'s connection: what was on the wire is lost, and the
    /// client reconnects to a random shard and sends again what it did not
    /// hear back about.
    async fn cut(&mut self, i: usize) {
        self.tally.cuts += 1;
        let mut out = Vec::new();
        self.sessions[i].end_all(ErrorCode::CANCELLED, "cut", &mut out);
        let wall = self.wall_ms();
        Box::pin(
            self.node
                .run(&mut self.sessions, &mut self.outs, self.now, wall),
        )
        .await;
        self.outs[i].clear();
        self.reconnect(i);
    }

    fn reconnect(&mut self, i: usize) {
        let shard = u16::try_from(self.rng.below(u64::from(SHARDS))).unwrap_or(0);
        let client = &mut self.clients[i];
        client.shard = shard;
        client.greeted = false;
        client.to_node = hello();
        client.on_wire.clear();
        client.from_node.clear();
        client.stale.clear();
        match &mut client.role {
            Role::Producer { in_flight, .. } => {
                for batch in in_flight.iter_mut() {
                    if batch.request.take().is_some() {
                        self.tally.retries += 1;
                    }
                }
            }
            Role::Fetcher { polling, .. } => *polling = None,
        }
        let number = u32::try_from(1000 + self.steps).unwrap_or(u32::MAX);
        self.sessions[i] = Session::open(
            node_info(shard),
            Arc::clone(self.node.view()),
            number,
            "",
            self.now,
        )
        .with_pool(self.node.pool().clone());
        self.outs[i].clear();
    }

    /// Crashes the node, losing what it did not sync, and starts it again.
    async fn crash(&mut self) -> Result<(), Violation> {
        self.tally.crashes += 1;
        self.count_work();
        self.fs.crash();
        let seed = self.rng.next_u64();
        self.node = open_node(&self.fs, seed, self.now)
            .await
            .map_err(|e| self.fail(e))?;
        for i in 0..self.clients.len() {
            self.reconnect(i);
        }
        // Every acknowledged batch is still where it was acknowledged.
        let committed: BTreeMap<PartitionUid, Offset> = self
            .partitions
            .iter()
            .filter_map(|(p, s)| {
                self.node
                    .shard(usize::from(s.get()))
                    .committed(*p)
                    .map(|c| (*p, c))
            })
            .collect();
        for (key, (partition, offset)) in &self.acked {
            let end = committed.get(partition).copied().unwrap_or(Offset::ZERO);
            if Offset::new(*offset) >= end {
                return Err(self.fail(format!(
                    "batch {key:?} was acknowledged at {offset} of {partition}, \
                     but the log ends at {end} after a crash"
                )));
            }
        }
        Ok(())
    }

    /// Reads every partition from the start and checks each producer's
    /// batches are there once each, in order, with no gap.
    async fn finish(&mut self) -> Result<(), Violation> {
        // Retention looks again on its own; anything else would be work
        // nobody asked for.
        if self.node.next_request_deadline().is_some() {
            return Err(self.fail(String::from(
                "the node still waits on work nobody asked for",
            )));
        }
        let mut seen: BTreeMap<i64, Vec<(u32, u32)>> = BTreeMap::new();
        for &(partition, shard) in &self.partitions.clone() {
            let mut next = Offset::ZERO;
            for _ in 0..10_000 {
                let mut session = Session::open(
                    node_info(shard.get()),
                    Arc::clone(self.node.view()),
                    9,
                    "",
                    self.now,
                )
                .with_pool(self.node.pool().clone());
                let mut input = hello();
                let parts = [FetchPartition::new(
                    partition,
                    Position::Offset(next),
                    1 << 20,
                )];
                let request = FetchRequest::new(1 << 20, 0, 1, None, List::new(&parts));
                let _ = frame::encode(&mut input, RequestId::new(1), Flags::EMPTY, 0, &request, 0);
                let mut out = Vec::new();
                session.receive(self.now, &input, &mut out);
                let mut outs = [out];
                let wall = self.wall_ms();
                Box::pin(self.node.run(
                    core::slice::from_mut(&mut session),
                    &mut outs,
                    self.now,
                    wall,
                ))
                .await;
                let [out] = outs;
                let Some((_, _, data)) = frames(&out)
                    .into_iter()
                    .find(|(h, _, _)| h.request_id.get() == 1)
                else {
                    return Err(self.fail(String::from("the final read got no answer")));
                };
                if data.is_empty() {
                    break;
                }
                let mut rest = &data[..];
                while !rest.is_empty() {
                    let Ok(Decoded::Batch(view, len)) =
                        batch::decode(rest, partition, &BatchLimits::DEFAULT)
                    else {
                        return Err(self.fail(String::from("a stored batch did not decode")));
                    };
                    let id = view.producer_id();
                    let sequence = u32::try_from(view.base_sequence()).unwrap_or(0);
                    let records = u32::try_from(view.record_count()).unwrap_or(0);
                    let value = first_value(&view).and_then(|v| parse(&v));
                    let Some((producer, first)) = value else {
                        return Err(self.fail(String::from("a stored batch was not ours")));
                    };
                    if id >= 0 && (id, sequence) != (producer, first) {
                        return Err(self.fail(String::from(
                            "a batch's producer fields do not match its value",
                        )));
                    }
                    seen.entry(producer).or_default().push((first, records));
                    next = after(&view);
                    rest = &rest[len..];
                }
            }
        }
        for (producer, batches) in &seen {
            let mut expect = 0;
            for &(first, records) in batches {
                if first != expect {
                    return Err(self.fail(format!(
                        "producer {producer}'s batches in the log jump from sequence {expect} to {first}: \
                         a retry was written twice, or a batch is missing"
                    )));
                }
                expect = first + records;
            }
        }
        for (producer, sequence) in self.acked.keys() {
            let found = seen
                .get(producer)
                .is_some_and(|b| b.iter().any(|(first, _)| first == sequence));
            if !found {
                return Err(self.fail(format!(
                    "acknowledged batch {producer}:{sequence} is not in the log"
                )));
            }
        }
        Ok(())
    }
}

/// The producer and sequence a value names.
fn parse(value: &[u8]) -> Option<(i64, u32)> {
    let text = core::str::from_utf8(value).ok()?;
    let (id, sequence) = text.split_once(':')?;
    Some((id.parse().ok()?, sequence.parse().ok()?))
}

/// The whole frames in `out`, after a preamble if it starts with one.
pub(super) fn frames(out: &[u8]) -> Vec<(Header, Vec<u8>, Vec<u8>)> {
    let mut rest = out.strip_prefix(&PREAMBLE[..]).unwrap_or(out);
    let mut frames = Vec::new();
    while let Ok(frame::Decoded::Frame(frame, len)) = frame::decode(rest, u32::MAX) {
        frames.push((frame.header, frame.meta.to_vec(), frame.data.to_vec()));
        rest = &rest[len..];
    }
    frames
}

/// The value of a batch's first record.
fn first_value(view: &batch::BatchView<'_>) -> Option<Vec<u8>> {
    let mut scratch = Vec::new();
    let mut records = view.records(&mut scratch, &BatchLimits::DEFAULT).ok()?;
    let record = records.next()?.ok()?;
    record.value.map(<[u8]>::to_vec)
}

/// The offset after a batch's last record.
pub(super) fn after(view: &batch::BatchView<'_>) -> Offset {
    let last = u64::try_from(view.last_offset_delta()).unwrap_or(0);
    Offset::new(view.base_offset().get() + last + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_names_its_producer_and_sequence() {
        assert_eq!(parse(b"7:42"), Some((7, 42)));
        assert_eq!(parse(b"nope"), None);
    }
}
