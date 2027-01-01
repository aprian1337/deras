// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Members of a consumer group read a stream together (ADR 0019), while they
//! come, go, hang and crash, connections break, and the node loses power in
//! the middle of its writes (issue #200).

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::api::{
    Acks, ApiKey, CommitRequest, ConfigEntry, CreateStreamRequest, CreateSubscriptionRequest,
    Credits, DescribeSubscriptionRequest, ErrorResponse, FetchPartition, FetchRequest,
    GroupHeartbeatRequest, GroupRead, JoinGroupRequest, List, Message as Wire, OwnedPartition,
    Position, ProducePartition, ProduceRequest, Push, Response, StreamRef, SubscribeRequest,
    SubscriptionMode, SubscriptionStart,
};
use deras_proto::batch::{
    self, BatchBuilder, BatchEncoder, Compression, Decoded, Header as RecordHeader,
    Limits as BatchLimits, NewRecord, Seal, reserved,
};
use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::frame::{self, Flags, Header, Kind, RequestId};
use deras_proto::{MemberId, Offset, PartitionUid, RequestToken, ShardId, SubscriptionUid};
use deras_server::conn::{Session, Step};
use deras_server::engine::local::Local;

use super::serving::{SHARDS, after, frames, hello, node_info, open_node, violation, wall_ms};
use super::{Outcome, Violation, index};
use crate::TraceHash;

/// Virtual time between two rounds.
const TICK: Duration = Duration::from_millis(50);
/// Rounds in one run.
const ROUNDS: u64 = 500;
/// Rounds after them in which everything has to come to an end.
const LAST_ROUNDS: u64 = 2000;
/// How long a member may be silent.
const SESSION: Duration = Duration::from_millis(2000);
/// How long a member may take to give up a partition.
const REBALANCE: Duration = Duration::from_millis(3000);
/// What a disk writes at once or not at all.
const BLOCK: usize = 512;
/// The connection that sets everything up and writes the records.
const OPERATOR: usize = 0;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupTally {
    /// Records in the log.
    pub records: u64,
    /// Records handled.
    pub handled: u64,
    /// Those that were handled before.
    pub again: u64,
    /// Times a member began to read a partition.
    pub taken: u64,
    /// Times a member gave one up in order.
    pub given_up: u64,
    /// Commits that counted.
    pub committed: u64,
    /// Requests refused because somebody else had the partition.
    pub fenced: u64,
    /// Members that left in order.
    pub left: u64,
    /// Members that crashed.
    pub died: u64,
    /// Members that hung for a while.
    pub hung: u64,
    /// Members whose place was taken by one with the same name.
    pub replaced: u64,
    /// Connections cut.
    pub cuts: u64,
    /// Node crashes.
    pub crashes: u64,
    /// Crashes in the middle of a write.
    pub halts: u64,
}

/// The result of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: GroupTally,
}

/// A flaw to plant, to show the checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupPlant {
    /// No flaw: the run of [`consumer_groups`].
    Nothing,
    /// A crash takes the journals of the groups with it.
    LostJournals,
    /// Members commit what they did not handle yet.
    EagerCommits,
    /// Members attach to partitions with epochs that they were not given.
    MadeUpEpochs,
}

/// Runs the consumer group scenario for `seed`.
///
/// Records go to a stream with a few partitions, which up to five members
/// of a group read. They handle records at their own pace, commit now and
/// then, leave, crash, hang, and come back, some with a name that stays the
/// same; their connections break, and the node loses power between steps and
/// in the middle of a write.
///
/// - A partition is given to one member per epoch, and epochs only go up,
///   across crashes.
/// - Once somebody attached with an epoch, nobody with a lower one gets a
///   record or commits.
/// - A member begins at an offset that was committed, not before one that
///   was confirmed, and not past what was handled.
/// - At the end every member has its share of the partitions, every record
///   was handled, and all is committed.
#[must_use]
pub fn consumer_groups(seed: u64) -> GroupOutcome {
    consumer_groups_with(seed, GroupPlant::Nothing)
}

/// Runs the scenario for `seed` with `plant` planted. With
/// [`GroupPlant::Nothing`] it is [`consumer_groups`]; with any other flaw,
/// the run fails.
#[must_use]
pub fn consumer_groups_with(seed: u64, plant: GroupPlant) -> GroupOutcome {
    block_on(async {
        let mut trace = (TraceHash::new(), 0, GroupTally::default());
        let result = match Box::pin(State::open(seed, plant)).await {
            Ok(mut state) => {
                let result = Box::pin(state.run()).await;
                trace = (state.trace, state.steps, state.tally);
                result
            }
            Err(violation) => Err(violation),
        };
        let (trace, steps, tally) = trace;
        GroupOutcome {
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

/// A connection to one shard.
struct Line {
    shard: u16,
    next_id: u32,
    to_node: VecDeque<Vec<u8>>,
    /// Answers on their way back.
    on_wire: VecDeque<(Header, Vec<u8>, Vec<u8>)>,
}

/// What a member asked and has no answer to: on which of its lines, and with
/// which number.
type Asked = (usize, u32);

/// A `Subscribe` as the checks follow it.
struct Reading {
    partition: usize,
    epoch: u64,
    member: u128,
    /// The offset after the last batch that left the node, once it accepted
    /// it.
    sent: Option<u64>,
}

/// A partition a member has.
#[derive(Clone, Debug)]
struct Held {
    epoch: u64,
    /// The `Subscribe`, once it was sent.
    read: Option<Asked>,
    /// Whether the node accepted that.
    reads: bool,
    /// Records that came and wait to be handled.
    got: VecDeque<u64>,
    /// The offset after the last record of the last batch.
    next: u64,
    /// The offset after the last record handled.
    done: u64,
    /// The offset the node said is committed.
    committed: u64,
    /// The commit on its way.
    commit: Option<(Asked, u64)>,
    /// Another member gets it once this one is done with it.
    leaving: bool,
}

/// A member of the group, as the process that it is.
struct Member {
    id: u128,
    name: Option<String>,
    /// One connection to each shard: the numbers of its lines.
    lines: Vec<usize>,
    join: Option<Asked>,
    joined: bool,
    assignment: (u64, BTreeMap<u32, u64>),
    holds: BTreeMap<u32, Held>,
    /// Partitions whose epoch the node refused.
    refused: BTreeSet<(u32, u64)>,
    beat: Option<Asked>,
    /// When it says again that it is there.
    beat_at: Instant,
    /// Until then it does nothing.
    hangs_until: Instant,
}

/// What everybody together did on a partition.
#[derive(Debug)]
struct Book {
    uid: PartitionUid,
    shard: u16,
    /// The records, and whether the group's filter lets each through.
    wanted: Vec<bool>,
    /// Everything before this was handled, or is not for the group.
    handled: u64,
    /// The highest offset somebody heard to be committed.
    confirmed: u64,
    /// Who got it with which epoch.
    given: BTreeMap<u64, u128>,
    /// The highest epoch the node took.
    attached: u64,
}

struct State {
    rng: SeededRng,
    plant: GroupPlant,
    fs: MemFs,
    node: Local<MemFs>,
    /// The node's side of each line, and what it has to say there.
    sessions: Vec<Session>,
    outs: Vec<Vec<u8>>,
    lines: Vec<Line>,
    /// What was asked for on the lines, for the checks.
    reads: BTreeMap<Asked, Reading>,
    commits: BTreeMap<Asked, (usize, u64, u64)>,
    connections: u32,
    members: Vec<Member>,
    books: Vec<Book>,
    group: SubscriptionUid,
    filtered: bool,
    now: Instant,
    ids: u128,
    /// The batch on its way: partition, request and what is in it.
    batch: Option<(usize, u32, Vec<bool>)>,
    trace: TraceHash,
    steps: u64,
    tally: GroupTally,
}

fn since(now: Instant, by: Duration) -> Instant {
    now.saturating_add(by)
}

impl State {
    async fn open(seed: u64, plant: GroupPlant) -> Result<Self, Violation> {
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
            lines: Vec::new(),
            reads: BTreeMap::new(),
            commits: BTreeMap::new(),
            connections: 0,
            members: Vec::new(),
            books: Vec::new(),
            group: SubscriptionUid::new(0),
            filtered: false,
            now: Instant::ZERO,
            ids: 0,
            batch: None,
            trace: TraceHash::new(),
            steps: 0,
            tally: GroupTally::default(),
        };
        Box::pin(state.setup()).await?;
        Ok(state)
    }

    fn fail(&self, message: String) -> Violation {
        violation(self.now, message)
    }

    fn below(&mut self, n: usize) -> usize {
        index(self.rng.below(u64::try_from(n).unwrap_or(1).max(1)))
    }

    async fn setup(&mut self) -> Result<(), Violation> {
        self.add_line(0);
        let subjects = ["jobs.>"];
        let count = 2 + u32::try_from(self.rng.below(5)).unwrap_or(0);
        let create = CreateStreamRequest::new(
            "jobs",
            List::new(&subjects),
            count,
            List::new(&[]),
            RequestToken::new(1),
        );
        let (code, _, _) = Box::pin(self.ask(&create)).await?;
        let view = Arc::clone(self.node.view());
        let Some(stream) = view.named("jobs") else {
            return Err(self.fail(format!("the stream was not created: {code}")));
        };
        self.books = stream
            .partitions
            .iter()
            .map(|p| Book {
                uid: p.uid,
                shard: ShardId::get(p.shard),
                wanted: Vec::new(),
                handled: 0,
                confirmed: 0,
                given: BTreeMap::new(),
                attached: 0,
            })
            .collect();
        self.filtered = self.rng.chance(1, 3);
        let ms = |time: Duration| time.as_millis().to_string();
        let (session, rebalance) = (ms(SESSION), ms(REBALANCE));
        let configs = [
            ConfigEntry::new("rebalance_timeout_ms", &rebalance),
            ConfigEntry::new("session_timeout_ms", &session),
        ];
        let group = CreateSubscriptionRequest::new(
            stream.uid,
            "team",
            SubscriptionMode::Group,
            self.filtered.then_some("jobs.wanted.>"),
            SubscriptionStart::Earliest,
            List::new(&configs),
            RequestToken::new(2),
        );
        let (code, meta, _) = Box::pin(self.ask(&group)).await?;
        let made = match Response::decode(ApiKey::CREATE_SUBSCRIPTION, 0, &meta) {
            Ok(Response::CreateSubscription(made)) => made.subscription,
            _ => None,
        };
        let Some(made) = made else {
            return Err(self.fail(format!("the group was not created: {code}")));
        };
        self.group = made.subscription_uid;
        for number in 0..2 + self.rng.below(4) {
            let name = self.rng.chance(1, 3).then(|| format!("member-{number}"));
            let lines = (0..SHARDS).map(|shard| self.add_line(shard)).collect();
            let member = self.member(name, lines);
            self.members.push(member);
        }
        Ok(())
    }

    fn member(&mut self, name: Option<String>, lines: Vec<usize>) -> Member {
        self.ids += 1;
        Member {
            id: self.ids,
            name,
            lines,
            join: None,
            joined: false,
            assignment: (0, BTreeMap::new()),
            holds: BTreeMap::new(),
            refused: BTreeSet::new(),
            beat: None,
            beat_at: Instant::ZERO,
            hangs_until: Instant::ZERO,
        }
    }

    fn add_line(&mut self, shard: u16) -> usize {
        let session = self.session(shard);
        self.sessions.push(session);
        self.outs.push(Vec::new());
        self.lines.push(Self::line(shard));
        self.lines.len() - 1
    }

    fn session(&mut self, shard: u16) -> Session {
        self.connections += 1;
        let view = Arc::clone(self.node.view());
        Session::open(node_info(shard), view, self.connections, "", self.now)
            .with_pool(self.node.pool().clone())
    }

    fn line(shard: u16) -> Line {
        Line {
            shard,
            next_id: 1,
            to_node: VecDeque::from([hello()]),
            on_wire: VecDeque::new(),
        }
    }

    /// Sends `message` as the next request of line `at`.
    fn queue<'m, M: Wire<'m>>(&mut self, at: usize, message: &M, data: &[u8]) -> Asked {
        let line = &mut self.lines[at];
        let id = line.next_id;
        line.next_id += 1;
        let mut bytes = Vec::new();
        let request = RequestId::new(id);
        let _ = frame::encode(&mut bytes, request, Flags::EMPTY, 0, message, data.len());
        bytes.extend_from_slice(data);
        line.to_node.push_back(bytes);
        (at, id)
    }

    /// The operator asks for something and gets its answer at once.
    async fn ask<'m, M: Wire<'m>>(
        &mut self,
        message: &M,
    ) -> Result<(ErrorCode, Vec<u8>, Vec<u8>), Violation> {
        let (_, id) = self.queue(OPERATOR, message, &[]);
        self.send(OPERATOR, usize::MAX)?;
        Box::pin(self.step()).await?;
        let answers = core::mem::take(&mut self.lines[OPERATOR].on_wire);
        let mut answers = answers.into_iter();
        match answers.find(|(header, _, _)| header.request_id.get() == id) {
            Some((header, meta, data)) => Ok((self.code(&header, &meta)?, meta, data)),
            None => Err(self.fail(String::from("the operator got no answer"))),
        }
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
        // No more faults or new records: everything comes to an end.
        let mut left = String::from("a batch is on its way");
        for round in 0..LAST_ROUNDS {
            Box::pin(self.round(false)).await?;
            if round % 16 == 15 && self.batch.is_none() {
                match Box::pin(self.what_is_left()).await? {
                    None => return Ok(()),
                    Some(what) => left = what,
                }
            }
        }
        let holds: Vec<_> = self.members.iter().map(|m| (m.id, &m.holds)).collect();
        Err(self.fail(format!(
            "the group did not finish, {left}: {:?}, {holds:?}, {:?}",
            self.books, self.tally
        )))
    }

    /// What is left to do by the node's account, until everything is handled
    /// and everybody has a share.
    async fn what_is_left(&mut self) -> Result<Option<String>, Violation> {
        let describe = DescribeSubscriptionRequest::new(StreamRef::Name("jobs"), "team");
        let (code, meta, _) = Box::pin(self.ask(&describe)).await?;
        let described = match Response::decode(ApiKey::DESCRIBE_SUBSCRIPTION, 0, &meta) {
            Ok(Response::DescribeSubscription(described)) => described.subscription,
            _ => None,
        };
        let Some(group) = described else {
            return Err(self.fail(format!("the group was not described: {code}")));
        };
        let backlogs: Vec<_> = group.partitions.iter().map(|p| p.backlog).collect();
        if backlogs.iter().any(|&backlog| backlog > 0) {
            return Ok(Some(format!("with backlogs of {backlogs:?}")));
        }
        let shares: Vec<_> = group.members.iter().map(|m| m.partitions.len()).collect();
        let most = shares.iter().max().copied().unwrap_or(0);
        let least = shares.iter().min().copied().unwrap_or(0);
        let given: usize = shares.iter().sum();
        if shares.len() != self.members.len() || given != self.books.len() || most > least + 1 {
            let members = group.members.iter();
            let members: Vec<_> = members
                .map(|m| (m.member_id.get(), m.instance_id))
                .collect();
            return Ok(Some(format!("with shares of {shares:?} for {members:?}")));
        }
        for (index, book) in self.books.iter().enumerate() {
            if book.wanted[self::index(book.handled)..].contains(&true) {
                return Err(self.fail(format!(
                    "partition {index} is committed to its end, and handled to {} of {}",
                    book.handled,
                    book.wanted.len()
                )));
            }
        }
        Ok(None)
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
        if self.batch.is_none() && self.rng.chance(1, 4) {
            self.publish()?;
            self.send(OPERATOR, usize::MAX)?;
        }
        Box::pin(self.step()).await?;
        let crashes = self.rng.chance(1, 400);
        if crashes {
            Box::pin(self.crash()).await?;
        }
        // The rest of it is written before the clients go on.
        self.fs.faults().slow_syncs(0);
        self.node.leave_files(false);
        Ok(crashes)
    }

    async fn round(&mut self, chaos: bool) -> Result<(), Violation> {
        self.now = since(self.now, TICK);
        if chaos && self.batch.is_none() && self.rng.chance(1, 2) {
            self.publish()?;
        }
        for i in 0..self.members.len() {
            self.act(i, chaos)?;
        }
        // Some of the frames arrive, in order; the rest is on its way.
        for at in 0..self.lines.len() {
            let waiting = self.lines[at].to_node.len();
            let arrive = self.some_of(waiting, chaos);
            self.send(at, arrive)?;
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
        for i in 0..self.members.len() {
            if self.members[i].hangs_until > self.now {
                continue;
            }
            for at in self.members[i].lines.clone() {
                let waiting = self.lines[at].on_wire.len();
                for _ in 0..self.some_of(waiting, chaos) {
                    let Some(answer) = self.lines[at].on_wire.pop_front() else {
                        break;
                    };
                    self.hear(i, at, &answer)?;
                }
            }
        }
        self.lines[OPERATOR].on_wire.clear();
        if chaos {
            Box::pin(self.go_wrong()).await?;
        }
        Ok(())
    }

    fn some_of(&mut self, waiting: usize, chaos: bool) -> usize {
        if chaos && self.rng.chance(1, 4) {
            self.below(waiting + 1)
        } else {
            waiting
        }
    }

    fn publish(&mut self) -> Result<(), Violation> {
        let partition = self.below(self.books.len());
        let mut builder = BatchBuilder::new();
        let mut wanted = Vec::new();
        for _ in 0..=self.rng.below(6) {
            let is_wanted = !self.filtered || self.rng.chance(1, 2);
            wanted.push(is_wanted);
            let subject: &[u8] = if is_wanted {
                b"jobs.wanted.x"
            } else {
                b"jobs.other.x"
            };
            let record = NewRecord {
                timestamp_ms: wall_ms(self.now),
                key: None,
                value: Some(b"x"),
            };
            let subject = RecordHeader {
                key: reserved::SUBJECT,
                value: Some(subject),
            };
            builder
                .push(&record, core::iter::once(subject))
                .map_err(|e| self.fail(format!("a record did not encode: {e}")))?;
        }
        let uid = self.books[partition].uid;
        let seal = Seal {
            partition_uid: uid,
            compression: Compression::None,
            producer: None,
        };
        let bytes = builder
            .finish(&seal, &mut BatchEncoder::new())
            .map_err(|e| self.fail(format!("a batch did not encode: {e}")))?;
        let parts = [ProducePartition::new(uid, 1)];
        let request = ProduceRequest::new(Acks::Quorum, List::new(&parts));
        let (_, id) = self.queue(OPERATOR, &request, &bytes);
        self.batch = Some((partition, id, wanted));
        Ok(())
    }

    /// Notes what the operator's answers say of the batch on its way.
    fn stored(&mut self, header: &Header, meta: &[u8]) -> Result<(), Violation> {
        let Ok(Response::Produce(answer)) =
            Response::decode(header.api_key, header.api_version, meta)
        else {
            return Ok(());
        };
        let id = header.request_id.get();
        let Some((partition, _, wanted)) = self.batch.take_if(|(_, sent, _)| *sent == id) else {
            return Ok(());
        };
        let part = answer.partitions.iter().next();
        if let Some(part) = part.filter(|part| part.error_code == ErrorCode::NONE) {
            let end = part.base_offset.get() + wanted.len() as u64;
            self.log(partition, part.base_offset.get(), &wanted);
            if self.books[partition].wanted.len() as u64 != end {
                return Err(self.fail(format!("partition {partition} does not end at {end}")));
            }
        }
        Ok(())
    }

    /// Notes records of a partition, as an answer or a push shows them.
    fn log(&mut self, partition: usize, base: u64, wanted: &[bool]) {
        let book = &mut self.books[partition];
        for (offset, &wanted) in (base..).zip(wanted) {
            if offset == book.wanted.len() as u64 {
                book.wanted.push(wanted);
                self.tally.records += 1;
            }
        }
    }

    // ---- what members do ----

    fn act(&mut self, i: usize, chaos: bool) -> Result<(), Violation> {
        if self.members[i].hangs_until > self.now {
            return Ok(());
        }
        let line_of = |state: &Self, shard: u16| state.members[i].lines[usize::from(shard)];
        let coordinator = line_of(self, self.books[0].shard);
        let first = self.books[0].uid;
        let id = MemberId::new(self.members[i].id);
        if self.members[i].join.is_none() {
            let holds = self.owned(i);
            let name = self.members[i].name.clone();
            let holds = List::new(&holds);
            let join = JoinGroupRequest::new(first, self.group, id, name.as_deref(), holds);
            let asked = self.queue(coordinator, &join, &[]);
            let member = &mut self.members[i];
            (member.join, member.joined) = (Some(asked), false);
            (member.beat, member.beat_at) = (None, since(self.now, SESSION / 3));
        }
        self.follow(i);
        let indexes: Vec<_> = self.members[i].holds.keys().copied().collect();
        let mut said = false;
        for index in indexes {
            said |= self.work(i, index, chaos)?;
        }
        let member = &self.members[i];
        if member.joined && member.beat.is_none() && (said || member.beat_at <= self.now) {
            let holds = self.owned(i);
            let seen = self.members[i].assignment.0;
            let holds = List::new(&holds);
            let beat = GroupHeartbeatRequest::new(first, self.group, id, seen, holds, false);
            let asked = self.queue(coordinator, &beat, &[]);
            let member = &mut self.members[i];
            member.beat = Some(asked);
            member.beat_at = since(self.now, SESSION / 3);
        }
        Ok(())
    }

    fn owned(&self, i: usize) -> Vec<OwnedPartition> {
        let holds = self.members[i].holds.iter();
        holds
            .map(|(&index, held)| OwnedPartition::new(index, held.epoch))
            .collect()
    }

    /// Member `i` begins to give up what is not in its assignment, and takes
    /// what is new.
    fn follow(&mut self, i: usize) {
        let member = &mut self.members[i];
        let wanted = &member.assignment.1;
        for (index, held) in &mut member.holds {
            held.leaving |= wanted.get(index) != Some(&held.epoch);
        }
        for (&index, &epoch) in wanted {
            if member.refused.contains(&(index, epoch)) {
                continue;
            }
            member.holds.entry(index).or_insert_with(|| Held {
                epoch,
                read: None,
                reads: false,
                got: VecDeque::new(),
                next: 0,
                done: 0,
                committed: 0,
                commit: None,
                leaving: false,
            });
        }
    }

    /// Member `i` reads, handles and commits on one partition. Returns
    /// whether it gave the partition up.
    fn work(&mut self, i: usize, index: u32, chaos: bool) -> Result<bool, Violation> {
        let at = index as usize;
        let (uid, shard) = (self.books[at].uid, self.books[at].shard);
        let line = self.members[i].lines[usize::from(shard)];
        let count = self.rng.below(8);
        let commits = !chaos || self.rng.chance(1, 4);
        let Some(held) = self.members[i].holds.get_mut(&index) else {
            return Ok(false);
        };
        if held.leaving && held.reads {
            // It is at work on the first, at most, and drops the rest.
            held.got.truncate(1);
        }
        let epoch = held.epoch;
        for _ in 0..count {
            let Some(offset) = held.got.pop_front() else {
                break;
            };
            if offset < held.done {
                // From before its connection broke.
                continue;
            }
            held.done = offset + 1;
            let book = &mut self.books[at];
            self.tally.handled += 1;
            if offset < book.handled {
                self.tally.again += 1;
                continue;
            }
            let skipped = (book.handled..offset).find(|&o| book.wanted[self::index(o)]);
            if let Some(skipped) = skipped {
                return Err(self.fail(format!(
                    "member {i} handled {offset} of partition {index}, and nobody {skipped}"
                )));
            }
            book.handled = offset + 1;
        }
        if held.got.is_empty() && held.reads && !held.leaving {
            // With a filter, it is done with what was left out, too.
            held.done = held.done.max(held.next);
            let book = &mut self.books[at];
            let rest = book.handled..held.next;
            if rest.clone().all(|o| !book.wanted[self::index(o)]) {
                book.handled = book.handled.max(rest.end);
            }
        }
        if held.read.is_none() && !held.leaving {
            let made_up = u64::from(self.plant == GroupPlant::MadeUpEpochs);
            let epoch = epoch + made_up;
            let group = GroupRead::new(self.group, epoch);
            let credit = Credits::new(1 << 20, 1 << 30);
            let start = Position::Earliest;
            let read = SubscribeRequest::new(uid, start, None, credit, Some(group));
            let asked = self.queue(line, &read, &[]);
            let reading = Reading {
                partition: at,
                epoch,
                member: self.members[i].id,
                sent: None,
            };
            self.reads.insert(asked, reading);
            if let Some(held) = self.members[i].holds.get_mut(&index) {
                (held.read, held.reads) = (Some(asked), false);
                held.got.clear();
            }
            return Ok(false);
        }
        let eager = self.plant == GroupPlant::EagerCommits;
        let done = if eager {
            held.done.max(held.next)
        } else {
            held.done
        };
        let news = held.reads && done > held.committed;
        if held.commit.is_none() && news && (commits || held.leaving) {
            let commit = CommitRequest::new(uid, self.group, epoch, Offset::new(done));
            let asked = self.queue(line, &commit, &[]);
            self.commits.insert(asked, (at, epoch, done));
            if let Some(held) = self.members[i].holds.get_mut(&index) {
                held.commit = Some((asked, done));
            }
            return Ok(false);
        }
        if held.leaving && held.got.is_empty() && held.commit.is_none() {
            let read = held.read;
            self.members[i].holds.remove(&index);
            if let Some((line, id)) = read {
                self.cancel(line, ApiKey::SUBSCRIBE, id);
            }
            self.tally.given_up += 1;
            return Ok(true);
        }
        Ok(false)
    }

    fn cancel(&mut self, line: usize, api: ApiKey, id: u32) {
        if let Ok(bytes) = Header::cancel(api, RequestId::new(id)).encode(0, 0) {
            self.lines[line].to_node.push_back(bytes.to_vec());
        }
    }

    /// The first `count` frames of a line reach the node.
    fn send(&mut self, at: usize, count: usize) -> Result<(), Violation> {
        for _ in 0..count {
            let line = &mut self.lines[at];
            let Some(bytes) = line.to_node.pop_front() else {
                break;
            };
            let session = &mut self.sessions[at];
            let progress = session.receive(self.now, &bytes, &mut self.outs[at]);
            if progress.step == Step::Close || progress.consumed != bytes.len() {
                return Err(self.fail(format!("the node closed connection {at}")));
            }
        }
        Ok(())
    }

    // ---- what the node does ----

    /// The node works until it rests, and all that leaves it is checked,
    /// whether or not anybody gets it.
    async fn step(&mut self) -> Result<(), Violation> {
        self.steps += 1;
        let wall = wall_ms(self.now);
        for (session, out) in self.sessions.iter_mut().zip(&mut self.outs) {
            session.expire(self.now, out);
        }
        Box::pin(
            self.node
                .run(&mut self.sessions, &mut self.outs, self.now, wall),
        )
        .await;
        let mut left = Vec::new();
        for at in 0..self.lines.len() {
            let out = core::mem::take(&mut self.outs[at]);
            self.trace.write(&out);
            for (header, meta, data) in frames(&out) {
                if at == OPERATOR {
                    self.stored(&header, &meta)?;
                } else {
                    left.push((at, header, meta.clone(), data.clone()));
                }
                self.lines[at].on_wire.push_back((header, meta, data));
            }
        }
        // Which of two connections got its frame first within one step is
        // not known, so who attaches now counts for others from the next
        // step on.
        let before: Vec<_> = self
            .books
            .iter()
            .map(|b| (b.attached, b.confirmed))
            .collect();
        for (at, header, meta, data) in &left {
            self.check(*at, header, meta, data, &before)?;
        }
        Ok(())
    }

    fn check(
        &mut self,
        at: usize,
        header: &Header,
        meta: &[u8],
        data: &[u8],
        before: &[(u64, u64)],
    ) -> Result<(), Violation> {
        let asked = (at, header.request_id.get());
        if header.kind == Kind::Push {
            return match Push::decode(header.api_key, header.api_version, meta) {
                Ok(Push::JoinGroup(push)) => {
                    let owned = push.partitions.iter().map(|p| (p.index, p.epoch));
                    self.check_given(at, owned.collect())
                }
                Ok(Push::Subscribe(_)) => self.check_records(asked, data, before),
                _ => Err(self.fail(String::from("a push did not decode"))),
            };
        }
        match Response::decode(header.api_key, header.api_version, meta) {
            Ok(Response::Subscribe(answer)) => {
                let ends = answer.status.code != ErrorCode::NONE
                    || self.reads.get(&asked).is_none_or(|r| r.sent.is_some());
                if ends {
                    self.reads.remove(&asked);
                    return Ok(());
                }
                self.check_start(asked, answer.offset.get(), before)
            }
            Ok(Response::Commit(answer)) => {
                let Some((partition, epoch, offset)) = self.commits.remove(&asked) else {
                    return Err(self.fail(String::from("a commit was answered twice")));
                };
                let now = answer.offset.get();
                if answer.status.code != ErrorCode::NONE {
                    return Ok(());
                }
                if epoch < before[partition].0 || now < offset {
                    return Err(self.fail(format!(
                        "a commit of {offset} with epoch {epoch} on partition {partition} was \
                         answered with {now}, after epoch {} attached",
                        before[partition].0
                    )));
                }
                let book = &mut self.books[partition];
                book.confirmed = book.confirmed.max(now);
                self.tally.committed += 1;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// An assignment left the node: nobody else ever got any of these.
    fn check_given(&mut self, at: usize, owned: Vec<(u32, u64)>) -> Result<(), Violation> {
        let member = self
            .members
            .iter()
            .find(|member| member.lines.contains(&at));
        let Some(id) = member.map(|member| member.id) else {
            return Ok(());
        };
        for (index, epoch) in owned {
            let given = &mut self.books[index as usize].given;
            let highest = given.last_key_value().map_or(0, |(&epoch, _)| epoch);
            let is_new = !given.contains_key(&epoch);
            let to = *given.entry(epoch).or_insert(id);
            if to != id || (is_new && epoch < highest) {
                return Err(self.fail(format!(
                    "partition {index} was given to {id} with epoch {epoch}, which {to} had; \
                     the highest was {highest}"
                )));
            }
        }
        Ok(())
    }

    /// The node accepted a `Subscribe` and says where it starts.
    fn check_start(
        &mut self,
        asked: Asked,
        start: u64,
        before: &[(u64, u64)],
    ) -> Result<(), Violation> {
        let Some(read) = self.reads.get_mut(&asked) else {
            return Ok(());
        };
        read.sent = Some(start);
        let (partition, epoch, member) = (read.partition, read.epoch, read.member);
        let (attached, confirmed) = before[partition];
        let book = &mut self.books[partition];
        let is_theirs = book.given.get(&epoch) == Some(&member);
        let skipped = (book.handled..start).find(|&o| book.wanted.get(index(o)) != Some(&false));
        book.attached = book.attached.max(epoch);
        let problem = if !is_theirs {
            format!("which was given to {:?}", book.given.get(&epoch))
        } else if epoch < attached {
            format!("after epoch {attached}")
        } else if start < confirmed {
            format!("at {start}, though {confirmed} was committed")
        } else if let Some(skipped) = skipped {
            format!("at {start}, though nobody handled {skipped}")
        } else {
            self.tally.taken += 1;
            return Ok(());
        };
        Err(self.fail(format!(
            "member {member} attached to partition {partition} with epoch {epoch}, {problem}"
        )))
    }

    /// Records left the node: they follow on the ones before, and leave out
    /// none that the group wants.
    fn check_records(
        &mut self,
        asked: Asked,
        data: &[u8],
        before: &[(u64, u64)],
    ) -> Result<(), Violation> {
        let Some(read) = self.reads.get(&asked) else {
            return Err(self.fail(String::from("records came without a subscription")));
        };
        let (partition, epoch) = (read.partition, read.epoch);
        let Some(sent) = read.sent else {
            return Err(self.fail(String::from("records came before the subscription")));
        };
        if epoch < before[partition].0 {
            return Err(self.fail(format!(
                "partition {partition} sent records to epoch {epoch} after {} attached",
                before[partition].0
            )));
        }
        let (records, next) = self.records(partition, data)?;
        let wanted = &self.books[partition].wanted;
        let expected = (sent..next).filter(|&o| wanted.get(index(o)) != Some(&false));
        // The first batch is sent whole: a client drops what is before.
        let new = records.iter().map(|(offset, _)| *offset);
        if !expected.eq(new.filter(|&offset| offset >= sent)) {
            return Err(self.fail(format!(
                "partition {partition} sent {records:?} for {sent} to {next}"
            )));
        }
        if let Some(read) = self.reads.get_mut(&asked) {
            read.sent = Some(next);
        }
        Ok(())
    }

    /// The offsets in `data`, whether the group wants each, and the offset
    /// after the last batch.
    fn records(&self, partition: usize, data: &[u8]) -> Result<(Vec<(u64, bool)>, u64), Violation> {
        let uid = self.books[partition].uid;
        let (mut found, mut next) = (Vec::new(), 0);
        let mut scratch = Vec::new();
        let mut rest = data;
        while !rest.is_empty() {
            let Ok(Decoded::Batch(view, len)) = batch::decode(rest, uid, &BatchLimits::DEFAULT)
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
                let is_wanted = !self.filtered
                    || record
                        .headers
                        .clone()
                        .any(|header| header.value == Some(&b"jobs.wanted.x"[..]));
                found.push((
                    base + u64::from(record.offset_delta.unsigned_abs()),
                    is_wanted,
                ));
            }
            next = after(&view).get();
            rest = &rest[len..];
        }
        Ok((found, next))
    }

    // ---- what members hear ----

    fn hear(
        &mut self,
        i: usize,
        at: usize,
        (header, meta, data): &(Header, Vec<u8>, Vec<u8>),
    ) -> Result<(), Violation> {
        let asked = Some((at, header.request_id.get()));
        if header.kind == Kind::Push {
            match Push::decode(header.api_key, header.api_version, meta) {
                Ok(Push::JoinGroup(push)) if self.members[i].join == asked => {
                    let owned = push.partitions.iter().map(|p| (p.index, p.epoch));
                    let member = &mut self.members[i];
                    member.assignment = (push.assignment, owned.collect());
                    // It answers at once.
                    member.beat_at = self.now;
                }
                Ok(Push::Subscribe(_)) => {
                    let mut holds = self.members[i].holds.iter();
                    let Some(index) = holds.find(|(_, held)| held.read == asked) else {
                        return Ok(());
                    };
                    let index = *index.0;
                    let (records, next) = self.records(index as usize, data)?;
                    let mut holds = self.members[i].holds.get_mut(&index);
                    // What comes once it is on its way out is dropped.
                    if let Some(held) = holds.take_if(|held| !held.leaving) {
                        held.next = next;
                        let offsets = records.into_iter().map(|(offset, _)| offset);
                        held.got.extend(offsets);
                    }
                }
                _ => {}
            }
            return Ok(());
        }
        let code = self.code(header, meta)?;
        let is_fatal = !matches!(
            code.class(),
            Some(ErrorClass::Retryable | ErrorClass::Throttled | ErrorClass::RefreshAndRetry)
        );
        let known = matches!(
            code,
            ErrorCode::NONE
                | ErrorCode::MEMBER_FENCED
                | ErrorCode::UNKNOWN_MEMBER
                | ErrorCode::CANCELLED
        );
        if is_fatal && !known {
            return Err(self.fail(format!("member {i} was refused: {code}")));
        }
        let ends = header.flags.contains(Flags::END) || code != ErrorCode::NONE;
        let member = &mut self.members[i];
        if member.join == asked {
            member.joined = !ends;
            if ends {
                member.join = None;
            }
            return Ok(());
        }
        if member.beat == asked {
            member.beat = None;
            if code == ErrorCode::UNKNOWN_MEMBER {
                self.rejoin(i);
            }
            return Ok(());
        }
        let mut lost = None;
        for (&index, held) in &mut member.holds {
            if held.read == asked {
                if ends {
                    (held.read, held.reads) = (None, false);
                    held.got.clear();
                } else if let Ok(Response::Subscribe(answer)) =
                    Response::decode(header.api_key, header.api_version, meta)
                {
                    let start = answer.offset.get();
                    held.reads = true;
                    (held.next, held.committed) = (start, start);
                    held.done = held.done.max(start);
                }
            } else if let Some((_, offset)) = held.commit.filter(|(id, _)| Some(*id) == asked) {
                held.commit = None;
                if code == ErrorCode::NONE {
                    held.committed = held.committed.max(offset);
                }
            } else {
                continue;
            }
            lost = (code == ErrorCode::MEMBER_FENCED).then_some((index, held.epoch));
        }
        if let Some((index, epoch)) = lost {
            // Somebody else has it. If the node says it is still this
            // member's, joining without it tells it otherwise.
            self.tally.fenced += 1;
            let member = &mut self.members[i];
            member.refused.insert((index, epoch));
            if let Some(held) = member.holds.remove(&index)
                && let Some((line, id)) = held.read
            {
                self.cancel(line, ApiKey::SUBSCRIBE, id);
            }
            if self.members[i].assignment.1.get(&index) == Some(&epoch) {
                self.members[i].assignment.1.remove(&index);
                self.rejoin(i);
            }
        }
        Ok(())
    }

    fn rejoin(&mut self, i: usize) {
        if let Some((line, id)) = self.members[i].join.take() {
            self.cancel(line, ApiKey::JOIN_GROUP, id);
        }
        self.members[i].joined = false;
    }

    // ---- what goes wrong ----

    async fn go_wrong(&mut self) -> Result<(), Violation> {
        if self.rng.chance(1, 15) {
            let i = self.below(self.members.len());
            let shard = self.below(usize::from(SHARDS));
            let at = self.members[i].lines[shard];
            self.tally.cuts += 1;
            Box::pin(self.cut(&[at])).await?;
        }
        if self.rng.chance(1, 50) {
            let i = self.below(self.members.len());
            self.members[i].hangs_until = self.soon(SESSION * 3);
            self.tally.hung += 1;
        }
        if self.rng.chance(1, 40) {
            let i = self.below(self.members.len());
            let in_order = self.members[i].joined && self.rng.chance(1, 2);
            if in_order {
                self.tally.left += 1;
                self.say_goodbye(i)?;
            } else {
                self.tally.died += 1;
            }
            let lines = self.members[i].lines.clone();
            Box::pin(self.cut(&lines)).await?;
            let name = self.members[i].name.clone();
            let mut next = self.member(name, lines);
            next.hangs_until = self.soon(SESSION);
            self.tally.replaced += u64::from(next.name.is_some());
            self.members[i] = next;
        }
        if self.rng.chance(1, 150) {
            Box::pin(self.crash()).await?;
        }
        Ok(())
    }

    fn soon(&mut self, within: Duration) -> Instant {
        let within = u64::try_from(within.as_millis()).unwrap_or(1);
        let wait = Duration::from_millis(self.rng.below(within));
        since(self.now, wait)
    }

    /// Member `i` leaves in order, with what it has not committed left to
    /// others.
    fn say_goodbye(&mut self, i: usize) -> Result<(), Violation> {
        let first = &self.books[0];
        let (uid, shard) = (first.uid, usize::from(first.shard));
        let member = &self.members[i];
        let (line, id) = (member.lines[shard], MemberId::new(member.id));
        let seen = member.assignment.0;
        let none = List::new(&[]);
        let leave = GroupHeartbeatRequest::new(uid, self.group, id, seen, none, true);
        self.queue(line, &leave, &[]);
        self.send(line, usize::MAX)
    }

    /// Cuts these connections. What was on the wire is lost.
    async fn cut(&mut self, lines: &[usize]) -> Result<(), Violation> {
        for &at in lines {
            let out = &mut self.outs[at];
            self.sessions[at].end_all(ErrorCode::SHUTTING_DOWN, "cut", out);
        }
        // The node hears of it before the member is back.
        Box::pin(self.step()).await?;
        for &at in lines {
            self.reconnect(at);
        }
        Ok(())
    }

    fn reconnect(&mut self, at: usize) {
        let shard = self.lines[at].shard;
        self.lines[at] = Self::line(shard);
        self.sessions[at] = self.session(shard);
        self.outs[at].clear();
        self.reads.retain(|asked, _| asked.0 != at);
        self.commits.retain(|asked, _| asked.0 != at);
        for member in &mut self.members {
            if !member.lines.contains(&at) {
                continue;
            }
            if member.join.is_some_and(|asked| asked.0 == at) {
                (member.join, member.joined) = (None, false);
            }
            member.beat.take_if(|asked| asked.0 == at);
            for held in member.holds.values_mut() {
                if held.read.is_some_and(|asked| asked.0 == at) {
                    (held.read, held.reads) = (None, false);
                    held.got.clear();
                }
                held.commit.take_if(|(asked, _)| asked.0 == at);
            }
        }
    }

    /// The node loses power, and with it some of what it did not sync, and
    /// starts again.
    async fn crash(&mut self) -> Result<(), Violation> {
        self.tally.crashes += 1;
        let rng = &mut self.rng;
        self.fs.crash_with(BLOCK, || rng.chance(1, 2));
        if self.plant == GroupPlant::LostJournals {
            self.lose_journals().await;
        }
        let seed = self.rng.next_u64();
        self.node = Box::pin(open_node(&self.fs, seed, self.now))
            .await
            .map_err(|e| self.fail(e))?;
        self.batch = None;
        for at in 0..self.lines.len() {
            self.reconnect(at);
        }
        for partition in 0..self.books.len() {
            Box::pin(self.learn(partition)).await?;
        }
        Ok(())
    }

    /// Reads what a crash left at the end of a partition.
    async fn learn(&mut self, partition: usize) -> Result<(), Violation> {
        loop {
            let (uid, known) = (
                self.books[partition].uid,
                self.books[partition].wanted.len() as u64,
            );
            let from = Position::Offset(Offset::new(known));
            let parts = [FetchPartition::new(uid, from, 1 << 20)];
            let request = FetchRequest::new(1 << 20, 0, 1, None, List::new(&parts));
            let (code, _, data) = Box::pin(self.ask(&request)).await?;
            if code != ErrorCode::NONE {
                return Err(self.fail(format!("a read failed: {code}")));
            }
            if data.is_empty() {
                return Ok(());
            }
            let (records, _) = self.records(partition, &data)?;
            for (offset, is_wanted) in records {
                self.log(partition, offset, &[is_wanted]);
            }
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
}
