// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumers take the messages of a stream one by one through share groups
//! (ADR 0018), while connections break, locks run out, and the node loses
//! power in the middle of its writes (issue #198).

mod ledger;

use core::time::Duration;
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::api::{
    Acks, ApiKey, ConfigEntry, ConsumeRequest, ConsumerCapacity, CreateStreamRequest,
    CreateSubscriptionRequest, Credits, DescribeSubscriptionRequest, ErrorResponse, FetchPartition,
    FetchRequest, List, Message as Wire, Position, ProducePartition, ProduceRequest, Push,
    Response, SettleRequest, Settlement, StreamRef, SubscriptionMode, SubscriptionStart, Verdict,
};
use deras_proto::batch::{
    self, BatchBuilder, BatchEncoder, Compression, Decoded, Header as RecordHeader,
    Limits as BatchLimits, NewRecord, Seal, reserved,
};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::{self, Flags, Header, Kind, RequestId};
use deras_proto::{Offset, PartitionUid, RequestToken, ShardId, SubscriptionUid};
use deras_server::conn::{Session, Step};
use deras_server::engine::local::Local;

use self::ledger::{Handed, Holder, How, Ledger, Message, Place, Rules};
use super::serving::{SHARDS, after, frames, hello, node_info, open_node, violation, wall_ms};
use super::{Outcome, Violation, index};
use crate::TraceHash;

/// Virtual time between two rounds.
const TICK: Duration = Duration::from_millis(5);
/// How long the consumers stay away at once, which is longer than any lock,
/// wait or time to live.
const SILENCE: Duration = Duration::from_secs(1);
/// Rounds in one run.
const ROUNDS: u64 = 300;
/// Rounds after them in which everything has to come to an end.
const LAST_ROUNDS: u64 = 3000;
/// What a disk writes at once or not at all.
const BLOCK: usize = 512;
/// The client that asks for everything but messages.
const OPERATOR: usize = 0;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShareTally {
    /// Messages in the log.
    pub messages: u64,
    /// Messages handed out.
    pub handed: u64,
    /// Those that were handed out before.
    pub again: u64,
    /// Settlements that counted.
    pub settled: u64,
    /// Settlements that did not.
    pub refused: u64,
    /// Messages acked, for each subscription they were for.
    pub acked: u64,
    /// Messages that ended otherwise.
    pub dropped: u64,
    /// Copies in the dead-letter stream.
    pub letters: u64,
    /// Consumers that left in order.
    pub left: u64,
    /// Connections cut.
    pub cuts: u64,
    /// Node crashes.
    pub crashes: u64,
    /// Crashes in the middle of a write.
    pub halts: u64,
    /// Operations that waited for a commit of their partition.
    pub waits: u64,
    /// Times the disk was nearly full for a while.
    pub squeezes: u64,
    /// Settlements refused because the disk was full.
    pub no_room: u64,
    /// Times a subscription still rested once everything else was done.
    pub rests: u64,
    /// Messages whose time to live ended by the time every consumer had been
    /// away for a while.
    pub expired: u64,
}

/// The result of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: ShareTally,
}

/// A flaw to plant, to show the checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SharePlant {
    /// No flaw: the run of [`share_groups`].
    Nothing,
    /// Nothing is synced, so a crash loses settlements that were confirmed.
    NoSync,
    /// A crash takes the journals of the groups with it.
    LostJournals,
    /// A message is rejected and nobody hears of its copy.
    LostLetter,
}

/// Runs the share group scenario for `seed`.
///
/// Publishers write messages, some with a key, a time to wait for or a time
/// to live, to a stream with two subscriptions of random modes. Several
/// consumers on each partition ack, reject and give back what they get,
/// forget about it, come back late, leave, and are cut off; the node loses
/// power between steps and in the middle of a write.
///
/// - No message is handed out after its ack or its rejection was confirmed,
///   and none is settled for good twice.
/// - Nobody gets a message while another has it, and no attempt comes twice.
/// - A message is delivered at most `max_deliveries` times, across crashes.
/// - Messages of a lane go to one consumer, in order.
/// - None goes out before its time or past its time to live, and those whose
///   time is over go though nobody takes messages.
/// - An ack counts until the message goes to somebody else.
/// - At the end, every message was acked, or is gone for a reason that was
///   counted, with a copy in the dead-letter stream where one is due.
#[must_use]
pub fn share_groups(seed: u64) -> ShareOutcome {
    share_groups_with(seed, SharePlant::Nothing)
}

/// Runs the scenario for `seed` with `plant` planted. With
/// [`SharePlant::Nothing`] it is [`share_groups`]; with any other flaw, the
/// run fails.
#[must_use]
pub fn share_groups_with(seed: u64, plant: SharePlant) -> ShareOutcome {
    block_on(async {
        let mut trace = (TraceHash::new(), 0, ShareTally::default());
        let result = match Box::pin(State::open(seed, plant)).await {
            Ok(mut state) => {
                let result = Box::pin(state.run()).await;
                trace = (state.trace, state.steps, state.tally);
                result
            }
            Err(violation) => Err(violation),
        };
        let (trace, steps, tally) = trace;
        ShareOutcome {
            outcome: Outcome {
                seed,
                trace,
                steps,
                result,
            },
            tally,
        }
    })
}

/// A settlement on its way: the message, its attempt, and how it went.
type Said = (u64, u32, How);

/// What a client sends.
enum Sent {
    Frame(Vec<u8>),
    /// A `Settle`, whether it is answered, and what it says.
    Settle(Vec<u8>, u32, bool, Vec<Said>),
    /// The consumer leaves in order.
    Cancel(Vec<u8>),
}

enum Role {
    Operator,
    Publisher {
        partition: PartitionUid,
        /// The batch under way.
        batch: Option<(u32, Vec<Message>)>,
    },
    Consumer {
        sub: usize,
        partition: PartitionUid,
        records: u32,
        /// The `Consume` that is open.
        open: Option<u32>,
        /// What it works on, with the attempt.
        has: BTreeMap<u64, u32>,
        /// What it said and heard nothing back about.
        said: BTreeMap<u32, Vec<Said>>,
    },
}

struct Client {
    role: Role,
    shard: u16,
    /// Different for each connection of the run.
    connection: u64,
    next_id: u32,
    to_node: VecDeque<Sent>,
    /// Answers on their way back.
    on_wire: VecDeque<(Header, Vec<u8>, Vec<u8>)>,
}

/// A settlement the node has not answered: what it is about, and whether it
/// has to count.
type Asked = Vec<(How, u64, Vec<Place>, Option<bool>)>;

struct State {
    rng: SeededRng,
    plant: SharePlant,
    fs: MemFs,
    node: Local<MemFs>,
    sessions: Vec<Session>,
    outs: Vec<Vec<u8>>,
    clients: Vec<Client>,
    partitions: Vec<(PartitionUid, ShardId)>,
    subscriptions: Vec<SubscriptionUid>,
    ledger: Ledger,
    asked: BTreeMap<(Holder, u32), Asked>,
    now: Instant,
    serial: u64,
    connections: u64,
    /// Consumers stay away.
    silent: bool,
    /// Rounds for which something else on the disk takes nearly all of it.
    squeezed: u64,
    /// Until then the node may refuse settlements, and says so only if it
    /// was asked to answer.
    refuses_until: Instant,
    trace: TraceHash,
    steps: u64,
    tally: ShareTally,
}

impl State {
    async fn open(seed: u64, plant: SharePlant) -> Result<Self, Violation> {
        let fs = MemFs::new();
        fs.create_dir(Path::new("")).await.ok();
        let node = open_node(&fs, seed, Instant::ZERO)
            .await
            .map_err(|message| violation(Instant::ZERO, message))?;
        let mut state = Self {
            rng: SeededRng::new(seed),
            plant,
            fs,
            node,
            sessions: Vec::new(),
            outs: Vec::new(),
            clients: Vec::new(),
            partitions: Vec::new(),
            subscriptions: Vec::new(),
            ledger: Ledger::default(),
            asked: BTreeMap::new(),
            now: Instant::ZERO,
            serial: 0,
            connections: 0,
            silent: false,
            squeezed: 0,
            refuses_until: Instant::ZERO,
            trace: TraceHash::new(),
            steps: 0,
            tally: ShareTally::default(),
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

    fn below(&mut self, n: usize) -> usize {
        index(self.rng.below(u64::try_from(n).unwrap_or(1).max(1)))
    }

    async fn setup(&mut self) -> Result<(), Violation> {
        self.add_client(Role::Operator, 0);
        let subjects = ["jobs.>"];
        let mut configs = Vec::new();
        if self.plant == SharePlant::NoSync {
            configs.push(ConfigEntry::new("fsync", "none"));
        }
        if self.rng.chance(1, 2) {
            configs.push(ConfigEntry::new("delete_acked", "true"));
        }
        let count = 2 + u32::try_from(self.rng.below(2)).unwrap_or(0);
        let create = CreateStreamRequest::new(
            "jobs",
            List::new(&subjects),
            count,
            List::new(&configs),
            RequestToken::new(1),
        );
        let (code, _, _) = Box::pin(self.ask(&create)).await?;
        let view = Arc::clone(self.node.view());
        let Some(stream) = view.named("jobs") else {
            return Err(self.fail(format!("the stream was not created: {code}")));
        };
        self.partitions = stream.partitions.iter().map(|p| (p.uid, p.shard)).collect();
        for name in ["all", "some"] {
            let mode = match self.rng.below(5) {
                0 | 1 => SubscriptionMode::Shared,
                2 => SubscriptionMode::KeyShared,
                3 => SubscriptionMode::Failover,
                _ => SubscriptionMode::Exclusive,
            };
            let rules = Rules {
                name,
                mode,
                filtered: name == "some",
                max_deliveries: 2 + u32::try_from(self.rng.below(4)).unwrap_or(0),
                dead_letter: self.plant != SharePlant::Nothing || self.rng.chance(3, 4),
            };
            let deliveries = rules.max_deliveries.to_string();
            let in_flight = 4 + self.rng.below(60);
            // Not drawn, so that the seeds the tests know stay what they are.
            let failures = if in_flight.is_multiple_of(2) {
                "10"
            } else {
                "-1"
            };
            let in_flight = in_flight.to_string();
            let configs = [
                ConfigEntry::new(
                    "dead_letter",
                    if rules.dead_letter { "true" } else { "false" },
                ),
                ConfigEntry::new("lock_min_ms", "20"),
                ConfigEntry::new("max_deliveries", &deliveries),
                ConfigEntry::new("max_in_flight", &in_flight),
                ConfigEntry::new("pause_at_failures", failures),
                ConfigEntry::new("retry", "schedule:15,40"),
            ];
            let filter = rules.filtered.then_some("jobs.wanted.>");
            let subscribe = CreateSubscriptionRequest::new(
                stream.uid,
                name,
                mode,
                filter,
                SubscriptionStart::Earliest,
                List::new(&configs),
                RequestToken::new(2 + u128::from(rules.filtered)),
            );
            let (code, meta, _) = Box::pin(self.ask(&subscribe)).await?;
            let Ok(Response::CreateSubscription(created)) =
                Response::decode(ApiKey::CREATE_SUBSCRIPTION, 0, &meta)
            else {
                return Err(self.fail(format!("subscription {name} was not created: {code}")));
            };
            self.subscriptions
                .extend(created.subscription.map(|s| s.subscription_uid));
            self.ledger.rules.push(rules);
        }
        for (partition, shard) in self.partitions.clone() {
            let from = u16::try_from(self.rng.below(u64::from(SHARDS))).unwrap_or(0);
            let batch = None;
            self.add_client(Role::Publisher { partition, batch }, from);
            for sub in 0..self.subscriptions.len() {
                for _ in 0..=self.rng.below(3) {
                    let role = Role::Consumer {
                        sub,
                        partition,
                        records: 1 + u32::try_from(self.rng.below(20)).unwrap_or(0),
                        open: None,
                        has: BTreeMap::new(),
                        said: BTreeMap::new(),
                    };
                    self.add_client(role, shard.get());
                }
            }
        }
        Ok(())
    }

    fn add_client(&mut self, role: Role, shard: u16) {
        self.connections += 1;
        self.clients.push(Client {
            role,
            shard,
            connection: self.connections,
            next_id: 1,
            to_node: VecDeque::from([Sent::Frame(hello())]),
            on_wire: VecDeque::new(),
        });
        let session = self.session(shard);
        self.sessions.push(session);
        self.outs.push(Vec::new());
    }

    fn session(&self, shard: u16) -> Session {
        let number = u32::try_from(self.connections).unwrap_or(u32::MAX);
        let view = Arc::clone(self.node.view());
        Session::open(node_info(shard), view, number, "", self.now)
            .with_pool(self.node.pool().clone())
    }

    /// Client `i` sends `message` with `data` after it, as its next request.
    fn encode<'m, M: Wire<'m>>(
        client: &mut Client,
        flags: Flags,
        message: &M,
        data: &[u8],
    ) -> (u32, Vec<u8>) {
        let id = client.next_id;
        client.next_id += 1;
        let mut bytes = Vec::new();
        let _ = frame::encode(
            &mut bytes,
            RequestId::new(id),
            flags,
            0,
            message,
            data.len(),
        );
        bytes.extend_from_slice(data);
        (id, bytes)
    }

    /// The operator asks for something and gets its answer at once.
    async fn ask<'m, M: Wire<'m>>(
        &mut self,
        message: &M,
    ) -> Result<(ErrorCode, Vec<u8>, Vec<u8>), Violation> {
        let client = &mut self.clients[OPERATOR];
        let (id, bytes) = Self::encode(client, Flags::EMPTY, message, &[]);
        client.to_node.push_back(Sent::Frame(bytes));
        self.send(OPERATOR, usize::MAX)?;
        Box::pin(self.step()).await?;
        let answers = core::mem::take(&mut self.clients[OPERATOR].on_wire);
        let Some((header, meta, data)) = answers
            .into_iter()
            .find(|(header, _, _)| header.request_id.get() == id)
        else {
            return Err(self.fail(String::from("the operator got no answer")));
        };
        let code = self.code(&header, &meta)?;
        Ok((code, meta, data))
    }

    fn code(&self, header: &Header, meta: &[u8]) -> Result<ErrorCode, Violation> {
        if let Ok(response) = Response::decode(header.api_key, header.api_version, meta) {
            return Ok(response.status().code);
        }
        ErrorResponse::decode(meta)
            .map(|error| error.status.code)
            .map_err(|e| self.fail(format!("an answer did not decode: {e}")))
    }

    async fn run(&mut self) -> Result<(), Violation> {
        for _ in 0..ROUNDS {
            Box::pin(self.round(true)).await?;
        }
        // Not drawn, so that the seeds the tests know stay what they are.
        if self.clients.len().is_multiple_of(2) {
            Box::pin(self.silence()).await?;
        }
        // No more faults or new messages, and consumers that ack what they
        // get: everything comes to an end.
        for round in 0..LAST_ROUNDS {
            Box::pin(self.round(false)).await?;
            if round % 16 == 15 && self.quiet() && Box::pin(self.empty()).await? {
                return Box::pin(self.finish()).await;
            }
        }
        Err(self.fail(format!("messages were left at the end: {:?}", self.tally)))
    }

    /// Every consumer is away until each time to live is over: those
    /// messages go anyway.
    async fn silence(&mut self) -> Result<(), Violation> {
        self.silent = true;
        for i in 0..self.clients.len() {
            if matches!(self.clients[i].role, Role::Consumer { .. }) {
                Box::pin(self.cut(i)).await?;
            }
        }
        let until = self.now.saturating_add(SILENCE);
        while self.now < until {
            Box::pin(self.round(false)).await?;
        }
        for sub in 0..self.subscriptions.len() {
            let name = self.ledger.rules[sub].name;
            let describe = DescribeSubscriptionRequest::new(StreamRef::Name("jobs"), name);
            let (code, meta, _) = Box::pin(self.ask(&describe)).await?;
            let Ok(Response::DescribeSubscription(described)) =
                Response::decode(ApiKey::DESCRIBE_SUBSCRIPTION, 0, &meta)
            else {
                return Err(self.fail(format!("{name} was not described: {code}")));
            };
            let partitions = described
                .subscription
                .iter()
                .flat_map(|s| s.partitions.iter());
            for (standing, (partition, _)) in partitions.zip(self.partitions.clone()) {
                let (alive, over) = self.ledger.lives(sub, partition, self.wall_ms());
                // A journal that could not be opened on a full disk is opened
                // for the next consumer. Until then the node knows nothing.
                let unread = standing.backlog == self.ledger.written(partition);
                if unread && self.tally.squeezes > 0 {
                    continue;
                }
                self.tally.expired += over;
                // The group does not look past a full window.
                if alive <= 64 && standing.backlog > alive {
                    return Err(self.fail(format!(
                        "{name} on {partition}: {} messages are left, and {alive} of them have \
                         time left",
                        standing.backlog
                    )));
                }
            }
        }
        self.silent = false;
        Ok(())
    }

    /// Whether no client waits for anything.
    fn quiet(&self) -> bool {
        self.clients.iter().all(|client| {
            let idle = match &client.role {
                Role::Operator => true,
                Role::Publisher { batch, .. } => batch.is_none(),
                Role::Consumer { has, said, .. } => has.is_empty() && said.is_empty(),
            };
            idle && client.to_node.is_empty() && client.on_wire.is_empty()
        })
    }

    /// Whether the node says that no message is left.
    async fn empty(&mut self) -> Result<bool, Violation> {
        for sub in 0..self.subscriptions.len() {
            let name = self.ledger.rules[sub].name;
            let describe = DescribeSubscriptionRequest::new(StreamRef::Name("jobs"), name);
            let (code, meta, _) = Box::pin(self.ask(&describe)).await?;
            let Ok(Response::DescribeSubscription(described)) =
                Response::decode(ApiKey::DESCRIBE_SUBSCRIPTION, 0, &meta)
            else {
                return Err(self.fail(format!("{name} was not described: {code}")));
            };
            let mut troubles = described.troubles.iter().flat_map(List::iter);
            if troubles.any(|trouble| trouble.rests_until_ms != 0) {
                self.tally.rests += 1;
                self.now = self.now.saturating_add(Duration::from_mins(1));
                return Ok(false);
            }
            let left = described.subscription.is_none_or(|subscription| {
                subscription
                    .partitions
                    .iter()
                    .any(|p| p.backlog + p.in_flight + p.waiting + p.dying > 0)
            });
            if left {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Every now and then the disk takes a while to sync, and the node goes
    /// on with what else there is meanwhile: more is published. Returns
    /// whether it crashed before all was written.
    async fn overlap(&mut self) -> Result<bool, Violation> {
        if !self.rng.chance(1, 3) {
            return Ok(false);
        }
        let polls = u32::try_from(1 + self.rng.below(8)).unwrap_or(1);
        self.fs.faults().slow_syncs(polls);
        self.node.leave_files(true);
        Box::pin(self.step()).await?;
        for i in 0..self.clients.len() {
            if let Role::Publisher {
                partition,
                batch: None,
            } = &self.clients[i].role
            {
                let partition = *partition;
                self.publish(i, partition)?;
                self.send(i, usize::MAX)?;
            }
        }
        Box::pin(self.step()).await?;
        let crashes = self.rng.chance(1, 100);
        if crashes {
            Box::pin(self.crash()).await?;
        }
        // The rest of it is written before the clients go on.
        self.fs.faults().slow_syncs(0);
        self.node.leave_files(false);
        Ok(crashes)
    }

    async fn round(&mut self, chaos: bool) -> Result<(), Violation> {
        self.now = self.now.saturating_add(TICK);
        self.squeeze(chaos);
        for i in 0..self.clients.len() {
            self.act(i, chaos)?;
        }
        // Some of the frames arrive, in order; the rest is on its way.
        for i in 0..self.clients.len() {
            let waiting = self.clients[i].to_node.len();
            let arrive = if chaos && self.rng.chance(1, 4) {
                self.below(waiting + 1)
            } else {
                waiting
            };
            self.send(i, arrive)?;
        }
        if chaos && Box::pin(self.overlap()).await? {
            return Ok(());
        }
        let halts = chaos && self.rng.chance(1, 150);
        if halts {
            let changes = self.rng.below(12);
            self.fs.faults().halt_after(changes);
        }
        Box::pin(self.step()).await?;
        if halts {
            self.tally.halts += u64::from(self.fs.halted());
            return Box::pin(self.crash()).await;
        }
        for i in 0..self.clients.len() {
            let waiting = self.clients[i].on_wire.len();
            let arrive = if chaos && self.rng.chance(1, 4) {
                self.below(waiting + 1)
            } else {
                waiting
            };
            for _ in 0..arrive {
                let Some(answer) = self.clients[i].on_wire.pop_front() else {
                    break;
                };
                self.hear(i, &answer)?;
            }
        }
        if chaos && self.rng.chance(1, 12) {
            let i = 1 + self.below(self.clients.len() - 1);
            Box::pin(self.cut(i)).await?;
        }
        if chaos && self.rng.chance(1, 150) {
            Box::pin(self.crash()).await?;
        }
        Ok(())
    }

    // ---- what clients do ----

    fn act(&mut self, i: usize, chaos: bool) -> Result<(), Violation> {
        match &self.clients[i].role {
            Role::Operator => Ok(()),
            Role::Consumer { .. } if self.silent => Ok(()),
            Role::Publisher { partition, batch } => {
                let partition = *partition;
                if batch.is_none() && chaos && self.rng.chance(1, 4) {
                    return self.publish(i, partition);
                }
                Ok(())
            }
            Role::Consumer { open, .. } => {
                if open.is_none() {
                    self.consume(i);
                }
                self.work(i, chaos);
                Ok(())
            }
        }
    }

    fn publish(&mut self, i: usize, partition: PartitionUid) -> Result<(), Violation> {
        let wall = self.wall_ms();
        let mut builder = BatchBuilder::new();
        let mut messages = Vec::new();
        for _ in 0..=self.rng.below(5) {
            self.serial += 1;
            let later = |rng: &mut SeededRng, odds, ms| {
                let wait = i64::try_from(rng.below(ms)).unwrap_or(0);
                if rng.chance(1, odds) { wall + wait } else { 0 }
            };
            let message = Message {
                serial: self.serial,
                key: self
                    .rng
                    .chance(3, 4)
                    .then(|| u8::try_from(self.rng.below(5)).unwrap_or(0)),
                wanted: self.rng.chance(1, 2),
                deliver_at: later(&mut self.rng, 10, 100),
                expires_at: later(&mut self.rng, 12, 200),
            };
            let deliver_at = reserved::timestamp_value(message.deliver_at);
            let expires_at = reserved::timestamp_value(message.expires_at);
            let subject: &[u8] = if message.wanted {
                b"jobs.wanted.x"
            } else {
                b"jobs.other.x"
            };
            let headers = [
                Some((reserved::SUBJECT, subject)),
                (message.deliver_at != 0).then_some((reserved::DELIVER_AT, &deliver_at[..])),
                (message.expires_at != 0).then_some((reserved::EXPIRES_AT, &expires_at[..])),
            ];
            let headers: Vec<_> = headers
                .into_iter()
                .flatten()
                .map(|(key, value)| RecordHeader {
                    key,
                    value: Some(value),
                })
                .collect();
            let key = message.key.map(|key| [key]);
            let value = message.value();
            let record = NewRecord {
                timestamp_ms: wall,
                key: key.as_ref().map(|key| &key[..]),
                value: Some(value.as_bytes()),
            };
            builder
                .push(&record, headers.iter().copied())
                .map_err(|e| self.fail(format!("a message did not encode: {e}")))?;
            self.ledger.sent(&message);
            messages.push(message);
        }
        let seal = Seal {
            partition_uid: partition,
            compression: Compression::None,
            producer: None,
        };
        let bytes = builder
            .finish(&seal, &mut BatchEncoder::new())
            .map_err(|e| self.fail(format!("a batch did not encode: {e}")))?;
        let parts = [ProducePartition::new(partition, 1)];
        let request = ProduceRequest::new(Acks::Quorum, List::new(&parts));
        let client = &mut self.clients[i];
        let (id, bytes) = Self::encode(client, Flags::EMPTY, &request, &bytes);
        client.to_node.push_back(Sent::Frame(bytes));
        if let Role::Publisher { batch, .. } = &mut client.role {
            *batch = Some((id, messages));
        }
        Ok(())
    }

    fn consume(&mut self, i: usize) {
        let lock_ms = 20 + u32::try_from(self.rng.below(100)).unwrap_or(0);
        let client = &mut self.clients[i];
        let Role::Consumer {
            sub,
            partition,
            records,
            ..
        } = client.role
        else {
            return;
        };
        let capacity = Credits::new(records, 1 << 20);
        let request = ConsumeRequest::new(partition, self.subscriptions[sub], capacity, lock_ms);
        let (id, bytes) = Self::encode(client, Flags::EMPTY, &request, &[]);
        client.to_node.push_back(Sent::Frame(bytes));
        if let Role::Consumer { open, .. } = &mut client.role {
            *open = Some(id);
        }
    }

    /// Consumer `i` settles some of what it has, or all of it at the end.
    fn work(&mut self, i: usize, chaos: bool) {
        let client = &mut self.clients[i];
        let Role::Consumer {
            sub,
            partition,
            records,
            open,
            has,
            said,
        } = &mut client.role
        else {
            return;
        };
        if chaos && self.rng.chance(1, 2) || has.is_empty() {
            return;
        }
        let one_active = matches!(
            self.ledger.rules[*sub].mode,
            SubscriptionMode::Failover | SubscriptionMode::Exclusive
        );
        let answered = !chaos || self.rng.chance(3, 4);
        let through = one_active && chaos && answered && self.rng.chance(1, 4);
        let mut settlements = Vec::new();
        if through {
            let last = has.iter().next_back().map(|(&at, &attempt)| (at, attempt));
            settlements.extend(last.map(|(at, attempt)| (at, attempt, How::AckThrough)));
            has.clear();
        } else {
            for (&at, &attempt) in &*has {
                let how = match self.rng.below(20) {
                    _ if !chaos => How::Ack,
                    0..=10 => How::Ack,
                    11 | 12 => How::Nack,
                    13 => How::Release,
                    14 => How::Reject,
                    15 => How::Touch,
                    // It is slow.
                    _ => continue,
                };
                settlements.push((at, attempt, how));
            }
            has.retain(|at, _| {
                let done = settlements.iter().find(|(offset, _, _)| offset == at);
                done.is_none_or(|(_, _, how)| *how == How::Touch)
            });
            // It forgets about something.
            if chaos && self.rng.chance(1, 10) {
                has.pop_first();
            }
        }
        if settlements.is_empty() {
            return;
        }
        let list = settlements_of(&settlements);
        let capacity = open.filter(|_| self.rng.chance(1, 8)).map(|consumer| {
            *records = 1 + u32::try_from(self.rng.below(20)).unwrap_or(0);
            ConsumerCapacity::new(RequestId::new(consumer), Credits::new(*records, 1 << 20))
        });
        let request = SettleRequest::new(
            *partition,
            self.subscriptions[*sub],
            List::new(&list),
            capacity,
        );
        if answered {
            said.insert(client.next_id, settlements.clone());
        }
        let flags = if answered {
            Flags::EMPTY
        } else {
            Flags::NO_REPLY
        };
        let (id, bytes) = Self::encode(client, flags, &request, &[]);
        client
            .to_node
            .push_back(Sent::Settle(bytes, id, answered, settlements));
        if chaos
            && self.rng.chance(1, 60)
            && let Role::Consumer { open, has, .. } = &mut client.role
            && let Some(consumer) = open.take()
        {
            // It leaves in order, and comes back.
            has.clear();
            let header = Header::cancel(ApiKey::CONSUME, RequestId::new(consumer));
            if let Ok(bytes) = header.encode(0, 0) {
                client.to_node.push_back(Sent::Cancel(bytes.to_vec()));
            }
        }
    }

    /// The first `count` frames of client `i` reach the node.
    fn send(&mut self, i: usize, count: usize) -> Result<(), Violation> {
        for _ in 0..count {
            let client = &mut self.clients[i];
            let holder = (i, client.connection);
            let Some(sent) = client.to_node.pop_front() else {
                break;
            };
            let bytes = match sent {
                Sent::Frame(bytes) => bytes,
                Sent::Cancel(bytes) => {
                    let refuses = self.refuses();
                    self.ledger.left(holder, refuses);
                    self.tally.left += 1;
                    bytes
                }
                Sent::Settle(bytes, id, answered, said) => {
                    let Role::Consumer { sub, partition, .. } = client.role else {
                        continue;
                    };
                    let times = (self.now, self.wall_ms());
                    let refuses = self.refuses();
                    let mut asked = Vec::new();
                    for (offset, attempt, how) in said {
                        let place = (sub, partition, offset);
                        let (about, counts) =
                            self.ledger.settling(place, attempt, how, times, refuses);
                        if answered {
                            asked.push((how, offset, about, counts));
                        } else if let Some(sure) = counts {
                            self.ledger
                                .settled(place, how, (false, sure))
                                .map_err(|e| self.fail(e))?;
                        }
                    }
                    if answered {
                        self.asked.insert((holder, id), asked);
                    }
                    bytes
                }
            };
            let progress = self.sessions[i].receive(self.now, &bytes, &mut self.outs[i]);
            if progress.step == Step::Close || progress.consumed != bytes.len() {
                return Err(self.fail(format!("the node closed client {i}'s connection")));
            }
        }
        Ok(())
    }

    // ---- what the node does ----

    /// The node works until it rests, and all that leaves it is checked,
    /// whether or not anybody gets it.
    async fn step(&mut self) -> Result<(), Violation> {
        self.steps += 1;
        if self.refuses() {
            self.ledger.lapse();
        }
        // What was asked for comes before the time that passed.
        self.ledger.pass(self.now);
        let wall = self.wall_ms();
        for (session, out) in self.sessions.iter_mut().zip(&mut self.outs) {
            session.expire(self.now, out);
        }
        Box::pin(
            self.node
                .run(&mut self.sessions, &mut self.outs, self.now, wall),
        )
        .await;
        let mut pushes = Vec::new();
        if self.refuses() {
            self.ledger.lapse();
        }
        for i in 0..self.clients.len() {
            let out = core::mem::take(&mut self.outs[i]);
            self.trace.write(&out);
            for (header, meta, data) in frames(&out) {
                if header.kind == Kind::Push {
                    pushes.push((i, meta.clone(), data.clone()));
                } else {
                    self.check_answer(i, &header, &meta)?;
                }
                self.clients[i].on_wire.push_back((header, meta, data));
            }
        }
        for (i, meta, data) in pushes {
            self.check_push(i, &meta, &data)?;
        }
        if self.refuses() {
            self.ledger.lapse();
        }
        Ok(())
    }

    fn check_answer(&mut self, i: usize, header: &Header, meta: &[u8]) -> Result<(), Violation> {
        let id = header.request_id.get();
        let client = &mut self.clients[i];
        match Response::decode(header.api_key, header.api_version, meta) {
            Ok(Response::Produce(answer)) => {
                let Role::Publisher { partition, batch } = &client.role else {
                    return Ok(());
                };
                let part = answer.partitions.iter().next();
                let base = part
                    .filter(|part| part.error_code == ErrorCode::NONE)
                    .map(|part| part.base_offset.get());
                if let (Some(base), Some((_, messages))) =
                    (base, batch.as_ref().filter(|(sent, _)| *sent == id))
                {
                    self.tally.messages += u64::try_from(messages.len()).unwrap_or(0);
                    for (offset, message) in (base..).zip(messages) {
                        self.ledger
                            .stored(*partition, offset, *message)
                            .map_err(|e| violation(self.now, e))?;
                    }
                }
                Ok(())
            }
            Ok(Response::Settle(answer)) => {
                let holder = (i, client.connection);
                let Some(asked) = self.asked.remove(&(holder, id)) else {
                    return Err(self.fail(format!("client {i} got an answer to {id} twice")));
                };
                let code = answer.status.code;
                if !matches!(code, ErrorCode::NONE | ErrorCode::LOCK_LOST) {
                    return Err(self.fail(format!("a settlement failed: {code}")));
                }
                for (how, offset, about, counts) in asked {
                    let lost = answer.lost.iter().any(|range| {
                        let base = range.base_offset.get();
                        (base..base + u64::from(range.count)).contains(&offset)
                    });
                    if lost {
                        self.tally.refused += 1;
                        if counts == Some(true) && self.ledger.free(about[0].0) {
                            return Err(self.fail(format!(
                                "{how:?} of {:?} was refused though nobody else had it",
                                about[0]
                            )));
                        }
                        continue;
                    }
                    for place in about {
                        self.tally.settled += 1;
                        self.ledger
                            .settled(place, how, (true, true))
                            .map_err(|e| self.fail(e))?;
                    }
                }
                Ok(())
            }
            // The disk is full: the node wrote nothing down.
            _ if header.api_key == ApiKey::SETTLE
                && self.code(header, meta)? == ErrorCode::STORAGE_FULL =>
            {
                self.asked.remove(&((i, self.clients[i].connection), id));
                self.tally.no_room += 1;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn check_push(&mut self, i: usize, meta: &[u8], data: &[u8]) -> Result<(), Violation> {
        let holder = (i, self.clients[i].connection);
        let Role::Consumer { sub, partition, .. } = self.clients[i].role else {
            return Err(self.fail(format!("client {i} is no consumer and got messages")));
        };
        let Ok(Push::Consume(push)) = Push::decode(ApiKey::CONSUME, 0, meta) else {
            return Err(self.fail(String::from("a push did not decode")));
        };
        let messages = self.messages(partition, data)?;
        let mut messages = messages.into_iter();
        let times = (self.now, self.wall_ms());
        let lock = Duration::from_millis(push.lock_ms.into());
        if self.refuses() {
            self.ledger.lapse();
        }
        for delivery in &push.deliveries {
            let base = delivery.base_offset.get();
            for offset in base..base + u64::from(delivery.count) {
                let Some((_, message, _)) = messages.next().filter(|(at, _, _)| *at == offset)
                else {
                    return Err(self.fail(format!("a push lists offset {offset} and has none")));
                };
                let handed = Handed {
                    offset,
                    attempt: delivery.attempt,
                    deliveries: delivery.deliveries,
                    message,
                };
                self.tally.handed += 1;
                self.tally.again += u64::from(delivery.attempt > 1);
                self.ledger
                    .handed((sub, partition), holder, handed, lock, times)
                    .map_err(|e| self.fail(e))?;
            }
        }
        if messages.next().is_some() {
            return Err(self.fail(String::from("a push has messages it does not list")));
        }
        Ok(())
    }

    /// The messages of `data`, with their offsets and what says where a dead
    /// letter is from.
    fn messages(
        &self,
        partition: PartitionUid,
        data: &[u8],
    ) -> Result<Vec<(u64, Message, Origin)>, Violation> {
        let mut found = Vec::new();
        let mut scratch = Vec::new();
        let mut rest = data;
        while !rest.is_empty() {
            let Ok(Decoded::Batch(view, len)) =
                batch::decode(rest, partition, &BatchLimits::DEFAULT)
            else {
                return Err(self.fail(String::from("a batch did not decode")));
            };
            let base = view.base_offset().get();
            let records = view.records(&mut scratch, &BatchLimits::DEFAULT);
            let records = records.map_err(|e| self.fail(format!("a batch did not open: {e}")))?;
            for record in records {
                let Ok(record) = record else {
                    return Err(self.fail(String::from("a record did not decode")));
                };
                let Some(message) = record.value.and_then(Message::parse) else {
                    return Err(self.fail(String::from("a message is not one that was published")));
                };
                let offset = base + u64::try_from(record.offset_delta).unwrap_or(0);
                let mut origin = Origin::default();
                for header in record.headers.clone() {
                    let text = || {
                        let value = header.value.unwrap_or_default();
                        String::from_utf8_lossy(value).into_owned()
                    };
                    match header.key {
                        b"x-deras-origin-partition" => origin.partition = text(),
                        b"x-deras-origin-offset" => origin.offset = text(),
                        b"x-deras-origin-subscription" => origin.subscription = text(),
                        b"x-deras-origin-reason" => origin.reason = text(),
                        _ => {}
                    }
                }
                found.push((offset, message, origin));
            }
            rest = &rest[len..];
        }
        Ok(found)
    }

    // ---- what clients hear ----

    fn hear(
        &mut self,
        i: usize,
        (header, meta, data): &(Header, Vec<u8>, Vec<u8>),
    ) -> Result<(), Violation> {
        let id = header.request_id.get();
        if id == 0 {
            return Ok(());
        }
        if header.kind == Kind::Push {
            let Role::Consumer {
                partition, open, ..
            } = self.clients[i].role
            else {
                return Ok(());
            };
            if open != Some(id) {
                return Ok(());
            }
            let messages = self.messages(partition, data)?;
            let Ok(Push::Consume(push)) = Push::decode(ApiKey::CONSUME, 0, meta) else {
                return Ok(());
            };
            let attempts = push
                .deliveries
                .iter()
                .flat_map(|d| (0..d.count).map(move |_| d.attempt));
            if let Role::Consumer { has, .. } = &mut self.clients[i].role {
                has.extend(messages.into_iter().map(|(at, _, _)| at).zip(attempts));
            }
            return Ok(());
        }
        let code = self.code(header, meta)?;
        let retry = matches!(
            code.class(),
            Some(ErrorClass::Retryable | ErrorClass::Throttled)
        );
        match &mut self.clients[i].role {
            Role::Operator => {}
            Role::Publisher { batch, .. } => {
                *batch = None;
                if code != ErrorCode::NONE && !retry {
                    return Err(self.fail(format!("a produce failed: {code}")));
                }
            }
            Role::Consumer { open, said, .. } => {
                if said.remove(&id).is_some() || *open != Some(id) {
                    return Ok(());
                }
                if code != ErrorCode::NONE {
                    *open = None;
                }
                let taken = code == ErrorCode::SUBSCRIPTION_IN_USE;
                if code != ErrorCode::NONE && !retry && !taken {
                    return Err(self.fail(format!("a consumer was refused: {code}")));
                }
            }
        }
        Ok(())
    }

    // ---- what goes wrong ----

    /// Whether the groups may go back to what they had written, or refuse
    /// what they are asked.
    fn refuses(&self) -> bool {
        self.squeezed > 0 || self.now < self.refuses_until
    }

    /// Now and then the disk has hardly any room for a while.
    fn squeeze(&mut self, chaos: bool) {
        if self.squeezed > 0 {
            // The groups rest for a second after a write that failed.
            self.refuses_until = self.now.saturating_add(Duration::from_millis(1100));
        }
        let ends = self.squeezed == 1 || !chaos;
        self.squeezed = self.squeezed.saturating_sub(1);
        if ends {
            self.squeezed = 0;
            self.fs.set_capacity(None);
        } else if self.squeezed == 0 && self.rng.chance(1, 150) {
            self.squeezed = 5 + self.rng.below(40);
            let left = self.rng.below(16 * 1024);
            let used = self.fs.used_bytes();
            self.fs.set_capacity(Some(used + left));
            self.tally.squeezes += 1;
        }
    }

    /// Cuts client `i`'s connection. What was on the wire is lost.
    async fn cut(&mut self, i: usize) -> Result<(), Violation> {
        self.tally.cuts += 1;
        let mut out = Vec::new();
        self.sessions[i].end_all(ErrorCode::SHUTTING_DOWN, "cut", &mut out);
        // The node hears of it before the client is back.
        Box::pin(self.step()).await?;
        self.reconnect(i);
        Ok(())
    }

    fn reconnect(&mut self, i: usize) {
        self.connections += 1;
        // It may still know what it has, and says again what it heard
        // nothing back about.
        let remembers = self.rng.chance(1, 2);
        let client = &mut self.clients[i];
        client.connection = self.connections;
        client.next_id = 1;
        client.to_node = VecDeque::from([Sent::Frame(hello())]);
        client.on_wire.clear();
        match &mut client.role {
            Role::Operator => {}
            Role::Publisher { batch, .. } => *batch = None,
            Role::Consumer {
                open, has, said, ..
            } => {
                *open = None;
                if remembers {
                    let again = said.values().flatten();
                    has.extend(again.map(|&(at, attempt, _)| (at, attempt)));
                } else {
                    has.clear();
                }
                said.clear();
            }
        }
        let shard = client.shard;
        self.sessions[i] = self.session(shard);
        self.outs[i].clear();
    }

    /// The node loses power, and with it some of what it did not sync, and
    /// starts again.
    async fn crash(&mut self) -> Result<(), Violation> {
        self.tally.crashes += 1;
        self.count_waits();
        let rng = &mut self.rng;
        self.fs.crash_with(BLOCK, || rng.chance(1, 2));
        if self.plant == SharePlant::LostJournals {
            self.lose_journals().await;
        }
        let asked = core::mem::take(&mut self.asked);
        let asked = asked.into_values().flatten();
        self.ledger
            .crashed(asked.flat_map(|(_, _, about, _)| about));
        let seed = self.rng.next_u64();
        self.node = Box::pin(open_node(&self.fs, seed, self.now))
            .await
            .map_err(|e| self.fail(e))?;
        for i in 0..self.clients.len() {
            self.reconnect(i);
        }
        Ok(())
    }

    /// Counts what waited in the node, before it goes.
    fn count_waits(&mut self) {
        for shard in 0..usize::from(SHARDS) {
            self.tally.waits += self.node.shard(shard).waits();
        }
    }

    /// The planted flaw: every directory `share` is emptied.
    async fn lose_journals(&self) {
        let mut dirs = vec![PathBuf::new()];
        while let Some(dir) = dirs.pop() {
            for name in self.fs.list_dirs(&dir).await.unwrap_or_default() {
                dirs.push(dir.join(name));
            }
            if dir.ends_with("share") {
                for name in self.fs.list(&dir).await.unwrap_or_default() {
                    self.fs.remove(&dir.join(name)).await.ok();
                }
                self.fs.sync_dir(&dir).await.ok();
            }
        }
    }

    // ---- the end ----

    /// Reads the logs and the dead letters, and closes the books.
    async fn finish(&mut self) -> Result<(), Violation> {
        self.count_waits();
        for (partition, _) in self.partitions.clone() {
            for (offset, message, _) in Box::pin(self.read(partition)).await? {
                self.ledger
                    .stored(partition, offset, message)
                    .map_err(|e| self.fail(e))?;
            }
        }
        let letters = Arc::clone(self.node.view());
        let letters = letters.named("jobs.dlq").map(|s| s.partitions[0].uid);
        let mut found = match letters {
            Some(partition) => Box::pin(self.read(partition)).await?,
            None => Vec::new(),
        };
        if self.plant == SharePlant::LostLetter {
            found.pop();
        }
        self.tally.letters = u64::try_from(found.len()).unwrap_or(0);
        let crashed = self.tally.crashes > 0;
        // Then a copy can be written and what says so not, too.
        let repeats = crashed || self.tally.squeezes > 0;
        for (_, message, origin) in found {
            let place = self.origin(&origin).ok_or_else(|| {
                self.fail(format!(
                    "a dead letter does not say where it is from: {origin:?}"
                ))
            })?;
            self.ledger
                .buried(place, message, &origin.reason, repeats)
                .map_err(|e| self.fail(e))?;
        }
        let totals = self
            .ledger
            .close(self.wall_ms())
            .map_err(|e| self.fail(e))?;
        for (sub, [acked, dropped, either]) in totals.into_iter().enumerate() {
            self.tally.acked += acked;
            self.tally.dropped += dropped;
            let uid = self.subscriptions[sub];
            let mut counted = (0, 0);
            for shard in 0..usize::from(SHARDS) {
                for shared in self.node.shard(shard).shared() {
                    if shared.subscription == uid {
                        counted.0 += shared.counts.acked;
                        counted.1 += shared.counts.dropped.iter().sum::<u64>();
                    }
                }
            }
            // The counts begin again with the node.
            let right = (acked..=acked + either).contains(&counted.0)
                && counted.0 + counted.1 == acked + dropped + either;
            if !crashed && !right {
                return Err(self.fail(format!(
                    "{}: {acked} acked, {dropped} dropped and {either} either, but {counted:?} counted",
                    self.ledger.rules[sub].name
                )));
            }
        }
        Ok(())
    }

    fn origin(&self, origin: &Origin) -> Option<Place> {
        let rules = &self.ledger.rules;
        let sub = rules.iter().position(|r| r.name == origin.subscription)?;
        let partition = origin.partition.parse::<usize>().ok()?;
        let (partition, _) = *self.partitions.get(partition)?;
        Some((sub, partition, origin.offset.parse().ok()?))
    }

    /// Everything a partition still has.
    async fn read(
        &mut self,
        partition: PartitionUid,
    ) -> Result<Vec<(u64, Message, Origin)>, Violation> {
        let mut found = Vec::new();
        let mut position = Position::Earliest;
        loop {
            let parts = [FetchPartition::new(partition, position, 1 << 20)];
            let request = FetchRequest::new(1 << 20, 0, 1, None, List::new(&parts));
            let (code, _, data) = Box::pin(self.ask(&request)).await?;
            if code != ErrorCode::NONE {
                return Err(self.fail(format!("a read failed: {code}")));
            }
            if data.is_empty() {
                return Ok(found);
            }
            found.extend(self.messages(partition, &data)?);
            let mut rest = &data[..];
            while let Ok(Decoded::Batch(view, len)) =
                batch::decode(rest, partition, &BatchLimits::DEFAULT)
            {
                position = Position::Offset(after(&view));
                rest = &rest[len..];
            }
        }
    }
}

/// What a dead letter says of where it is from.
#[derive(Debug, Default)]
struct Origin {
    partition: String,
    offset: String,
    subscription: String,
    reason: String,
}

/// Neighbours that went the same way are settled as one.
fn settlements_of(said: &[Said]) -> Vec<Settlement<'static>> {
    let mut list: Vec<(u64, u32, u32, How)> = Vec::new();
    for &(at, attempt, how) in said {
        match list.last_mut() {
            Some((base, count, same, way))
                if (*same, *way) == (attempt, how) && *base + u64::from(*count) == at =>
            {
                *count += 1;
            }
            _ => list.push((at, 1, attempt, how)),
        }
    }
    list.into_iter()
        .map(|(base, count, attempt, how)| {
            let verdict = match how {
                How::Ack => Verdict::Ack,
                How::AckThrough => Verdict::AckThrough,
                How::Nack => Verdict::Nack(None),
                How::Release => Verdict::Release,
                How::Reject => Verdict::Reject(Some("no use")),
                How::Touch => Verdict::Touch(None),
            };
            Settlement::new(Offset::new(base), count, attempt, verdict)
        })
        .collect()
}
