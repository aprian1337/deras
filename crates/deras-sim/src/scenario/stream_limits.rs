// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition with limits, purges and publishes that expect something
//! (ADR 0020), against a model that remembers every record, while the power
//! goes in the middle of its writes (issue #201).

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use deras_core::cut::{Limits, Overflow};
use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_meta::{Explicit, StreamSettings};
use deras_proto::api::{Acks, Position};
use deras_proto::batch::{self, Decoded, Limits as BatchLimits};
use deras_proto::error::ErrorCode;
use deras_proto::subject::{Pattern, Subject};
use deras_proto::{Offset, PartitionUid, StreamUid};
use deras_server::engine::{
    Claim, DataConfig, DataOp, Done, EraseOp, Expect, Offsets, OpenPartition, Partitions,
    ProduceDone, ProduceOp, ReadOp, StreamView, sample,
};
use deras_storage::{CUT_FILE, LogConfig, Partition, PartitionConfig, ProducerConfig, TailCache};

use super::{Outcome, Violation, index};
use crate::TraceHash;

const PARTITION: PartitionUid = PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_5100_0201);
const DIR: &str = "partition";
/// Wall time, in milliseconds, at virtual time zero.
const WALL_START_MS: i64 = 1_800_000_000_000;
/// Steps in one run.
const STEPS: usize = 100;
/// What a disk writes at once or not at all.
const BLOCK: usize = 512;
/// The longest a message stays that is too old by its rule.
const SWEEP: Duration = Duration::from_millis(1100);

const SUBJECTS: [&str; 5] = ["a.x", "a.y", "b.x", "b.y", "c"];
const PATTERNS: [&str; 4] = ["a.*", "*.x", "c", ">"];
const RULES: [&str; 5] = [
    "",
    "a.* messages=1",
    "a.x messages=2; > messages=4",
    "*.x age=1500",
    "c messages=1; b.* messages=3 age=4000",
];

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LimitTally {
    /// Batches written.
    pub published: u64,
    /// Batches refused since the stream was full.
    pub full: u64,
    /// Publishes that expected a last message, and found it.
    pub expected: u64,
    /// Those that found another one.
    pub outrun: u64,
    /// Purges.
    pub purges: u64,
    /// Messages that a limit took.
    pub limited: u64,
    /// Messages that a purge took.
    pub purged: u64,
    /// Times the stream got other limits.
    pub changes: u64,
    /// Crashes.
    pub crashes: u64,
    /// Those in the middle of a write.
    pub halts: u64,
    /// Purges that a crash cut short and that took effect all the same.
    pub kept_purges: u64,
}

/// The result of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: LimitTally,
}

/// A bug to plant, to show that the scenario's checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LimitPlant {
    /// No bug: the run of [`stream_limits`].
    Nothing,
    /// The file that says what is gone is lost in a crash.
    LostCut,
    /// The partition is not told what a publish expects.
    BlindPublish,
    /// The partition is not told the limits of its stream.
    NoLimits,
    /// A purge is answered and not done.
    LazyPurge,
}

/// Runs the scenario for `seed`.
///
/// Publishers write a few batches in each step, now and then several with the
/// same expectation of what the last message is. Somebody purges the stream,
/// or gives it other limits, and the power goes, at times in the middle of a
/// write. After each step a reader reads all there is.
///
/// - Exactly one of the publishers that race with an expectation wins, and
///   only if the expectation was right.
/// - What a limit or a purge took never comes back.
/// - The partition holds no more than its limits, and no less than it has to.
/// - Each subject keeps the newest messages that its rule names.
/// - A full stream that drops nothing refuses, and only when it is full.
#[must_use]
pub fn stream_limits(seed: u64) -> LimitOutcome {
    stream_limits_with(seed, LimitPlant::Nothing)
}

/// Runs the scenario for `seed` with `plant` planted.
#[must_use]
pub fn stream_limits_with(seed: u64, plant: LimitPlant) -> LimitOutcome {
    block_on(async {
        let mut run = Run::new(seed, plant);
        let result = run.drive().await;
        LimitOutcome {
            outcome: Outcome {
                seed,
                trace: run.trace,
                steps: run.steps,
                result,
            },
            tally: run.tally,
        }
    })
}

/// A record the log has.
#[derive(Clone, Copy, Debug)]
struct Record {
    subject: &'static str,
    timestamp_ms: i64,
    /// The offset of its batch.
    base: u64,
    is_gone: bool,
    /// A purge with a pattern took it, which the partition does not count.
    is_uncounted: bool,
    /// It could go under the limits that were changed in this step, which a
    /// crash may have come before.
    was_due: bool,
}

/// A batch to publish.
#[derive(Clone, Debug)]
struct Publish {
    subjects: Vec<&'static str>,
    expect: Option<Expect>,
}

/// What was under way when the power went.
#[derive(Debug)]
enum UnderWay {
    Nothing,
    Publishes(Vec<Publish>),
    Purge {
        below: u64,
        pattern: Option<Pattern>,
    },
}

struct Run {
    rng: SeededRng,
    plant: LimitPlant,
    fs: MemFs,
    shard: Partitions<MemFs, usize>,
    settings: Vec<(&'static str, String)>,
    limits: Limits,
    records: Vec<Record>,
    /// Where the log started before the step.
    before: u64,
    now: Instant,
    trace: TraceHash,
    steps: u64,
    tally: LimitTally,
}

fn settings(rng: &mut SeededRng) -> Vec<(&'static str, String)> {
    let mut settings = vec![
        ("retention_ms", "-1".to_owned()),
        ("subject_limits", RULES[index(rng.below(5))].to_owned()),
        ("subject_index", rng.chance(2, 3).to_string()),
    ];
    if rng.chance(1, 2) {
        settings.push(("max_messages", (5 + rng.below(30)).to_string()));
    }
    if rng.chance(1, 4) {
        settings.push(("max_bytes", (2000 + rng.below(4000)).to_string()));
    }
    if rng.chance(1, 2) {
        settings.push(("overflow", "reject-publish".to_owned()));
    }
    settings
}

fn log_config() -> LogConfig {
    let mut log = LogConfig::default();
    log.segment.block_bytes = 512;
    log.segment.write_buffer_bytes = 1024;
    log.segment.preallocate_bytes = 1024;
    log.segment.index_interval_bytes = 512;
    log.segment.max_segment_bytes = 12 * 1024;
    log.segment.limits.max_batch_len = 2048;
    log
}

fn shard_on(fs: &MemFs) -> Partitions<MemFs, usize> {
    let mut config = DataConfig::DEFAULT;
    config.scrub_bytes_per_sec = 0;
    config.tail_cache_bytes = 16 * 1024;
    Partitions::new(fs.clone(), config).unwrap_or_else(|e| unreachable!("valid settings: {e}"))
}

impl Run {
    fn new(seed: u64, plant: LimitPlant) -> Self {
        let mut rng = SeededRng::new(seed);
        let fs = MemFs::new();
        let settings = settings(&mut rng);
        let mut run = Self {
            shard: shard_on(&fs),
            rng,
            plant,
            fs,
            limits: Limits::default(),
            settings: Vec::new(),
            records: Vec::new(),
            before: 0,
            now: Instant::ZERO,
            trace: TraceHash::new(),
            steps: 0,
            tally: LimitTally::default(),
        };
        run.set(settings);
        run
    }

    fn violation(&self, message: impl Into<String>) -> Violation {
        Violation {
            at: self.now,
            message: message.into(),
        }
    }

    fn wall_ms(&self) -> i64 {
        let ms = i64::try_from(self.now.as_nanos() / 1_000_000).unwrap_or(i64::MAX);
        WALL_START_MS.saturating_add(ms)
    }

    fn end(&self) -> u64 {
        self.records.len() as u64
    }

    fn set(&mut self, settings: Vec<(&'static str, String)>) {
        self.trace.write_debug(&settings);
        // Under new limits it counts again what its log has.
        for at in 0..self.records.len() {
            self.records[at].was_due = self.is_ruled_out(at).1;
            self.records[at].is_uncounted |= self.records[at].is_gone;
        }
        self.settings = settings;
        self.limits = self.explicit().limits().unwrap_or_default();
    }

    fn explicit(&self) -> Explicit {
        let settings = self.settings.iter();
        let settings = settings.map(|(name, value)| (*name, value.as_str()));
        Explicit::parse(settings).unwrap_or_else(|e| unreachable!("valid settings: {e}"))
    }

    /// The stream, as the metadata shard describes it.
    fn stream(&self) -> Arc<StreamView> {
        let explicit = self.explicit();
        let limits = if self.plant == LimitPlant::NoLimits {
            Limits::default()
        } else {
            self.limits.clone()
        };
        Arc::new(StreamView {
            uid: StreamUid::new(1),
            name: "events".into(),
            epoch: 1,
            subjects: Pattern::new(">").into_iter().collect(),
            settings: StreamSettings::resolve(&explicit),
            limits: Arc::new(limits),
            explicit,
            partitions: Vec::new(),
            subscriptions: Vec::new(),
            dead_letters: Vec::new(),
        })
    }

    async fn drive(&mut self) -> Result<(), Violation> {
        self.create().await?;
        for _ in 0..STEPS {
            self.steps += 1;
            self.now = self
                .now
                .saturating_add(Duration::from_millis(1 + self.rng.below(200)));
            let halts = self.rng.chance(1, 40);
            if halts {
                self.fs.faults().halt_after(self.rng.below(12));
            }
            let under_way = match self.rng.below(40) {
                0..=2 => self.purge(halts).await?,
                3 | 4 => {
                    let settings = settings(&mut self.rng);
                    self.set(settings);
                    self.tally.changes += 1;
                    let stream = self.stream();
                    self.shard.update_streams(|_| Some(&stream), self.now);
                    UnderWay::Nothing
                }
                5 => {
                    let pause = Duration::from_millis(self.rng.below(5000));
                    self.now = self.now.saturating_add(pause);
                    UnderWay::Nothing
                }
                _ => self.publish(halts).await?,
            };
            if halts {
                self.settle().await;
                self.tally.halts += 1;
            }
            if halts || self.rng.chance(1, 40) {
                self.crash(under_way).await?;
            }
            self.observe().await?;
        }
        Ok(())
    }

    async fn create(&mut self) -> Result<(), Violation> {
        let failed = |e: &dyn core::fmt::Display| Violation {
            at: Instant::ZERO,
            message: format!("the partition could not be made: {e}"),
        };
        self.fs
            .create_dir(Path::new(DIR))
            .await
            .map_err(|e| failed(&e))?;
        self.fs
            .sync_dir(Path::new(""))
            .await
            .map_err(|e| failed(&e))?;
        let mut cache = TailCache::new(0);
        let config = PartitionConfig::new(log_config(), ProducerConfig::DEFAULT);
        let wall_ms = self.wall_ms();
        let fs = self.fs.clone();
        let made = Partition::create(fs, DIR, PARTITION, config, wall_ms, &mut cache).await;
        let made = made.map_err(|e| failed(&e))?;
        made.close(self.now, &mut cache)
            .await
            .map_err(|e| failed(&e))?;
        self.open().await
    }

    async fn open(&mut self) -> Result<(), Violation> {
        self.shard = shard_on(&self.fs);
        let open = OpenPartition {
            uid: PARTITION,
            dir: DIR.into(),
            log: log_config(),
            stream: self.stream(),
            offsets: Arc::new(Offsets::new()),
        };
        let opened = self.shard.open(open, self.wall_ms(), self.now).await;
        opened.map_err(|e| self.violation(format!("the partition does not open: {e}")))?;
        // A write that the power cut short is no news.
        let found = self
            .shard
            .take_notices()
            .find(deras_server::engine::Notice::is_warning);
        if let Some(notice) = found {
            return Err(self.violation(format!("opening it found: {notice}")));
        }
        Ok(())
    }

    /// Has the shard do all it has to do, and returns its answers in the
    /// order of what they answer.
    async fn settle(&mut self) -> Vec<(usize, Done)> {
        let mut all = Vec::new();
        for _ in 0..1000 {
            Box::pin(self.shard.step(self.now, self.wall_ms())).await;
            all.extend(self.shard.take_done());
            if self.fs.halted() || !self.shard.has_work(self.now) {
                break;
            }
        }
        all.sort_by_key(|&(at, _)| at);
        all
    }

    fn submit(&mut self, op: DataOp, reply: usize) -> Result<(), Violation> {
        let refused = self.shard.submit(op, reply).is_err();
        if refused {
            return Err(self.violation("the shard takes no more work"));
        }
        Ok(())
    }

    // ---- what is done ----

    /// The offset of the newest record that is there, of a subject or of all.
    fn last(&self, subject: Option<&str>) -> Option<u64> {
        let found = self.records.iter().rposition(|record| {
            !record.is_gone && subject.is_none_or(|subject| subject == record.subject)
        });
        found.map(|at| at as u64)
    }

    fn draw(&mut self) -> Publish {
        self.before = self.start();
        let has_expectation = self.rng.chance(1, 3);
        let count = 1 + index(self.rng.below(4));
        let one = SUBJECTS[index(self.rng.below(5))];
        let subjects = (0..count)
            .map(|_| {
                if has_expectation {
                    one
                } else {
                    SUBJECTS[index(self.rng.below(5))]
                }
            })
            .collect();
        let of_subject = self.knows(one) && self.rng.chance(2, 3);
        let expect = has_expectation.then(|| {
            // The partition counts what is gone as well while its newest
            // record is above the start, so the end is what to expect.
            let right = if of_subject {
                self.last(Some(one))
            } else {
                self.last_of_all()
            };
            let last = if self.rng.chance(4, 5) {
                right
            } else {
                Some(self.rng.below(self.end() + 1))
            };
            Expect {
                of_subject,
                last: last.map(Offset::new),
            }
        });
        Publish { subjects, expect }
    }

    /// Whether the partition knows the last message of a subject.
    fn knows(&self, subject: &str) -> bool {
        let rules = &self.limits.rules;
        self.limits.index
            || Subject::new(subject).is_ok_and(|subject| rules.position(subject).is_some())
    }

    /// The newest record at or above the partition's start, there or not.
    fn last_of_all(&self) -> Option<u64> {
        self.end()
            .checked_sub(1)
            .filter(|&last| last >= self.before)
    }

    fn start(&self) -> u64 {
        let offsets = self.shard.offsets(PARTITION);
        offsets.map_or(0, |(start, _)| start.get())
    }

    async fn publish(&mut self, halts: bool) -> Result<UnderWay, Violation> {
        let first = self.draw();
        let mut publishes = vec![first];
        for _ in 0..self.rng.below(4) {
            let next = if self.rng.chance(1, 2) {
                publishes[0].clone()
            } else {
                self.draw()
            };
            publishes.push(next);
        }
        self.trace.write_debug(&publishes);
        self.before = self.start();
        for (reply, publish) in publishes.iter().enumerate() {
            let wall_ms = self.wall_ms();
            let batch = sample::batch(PARTITION, &publish.subjects, &[b'v'; 60], wall_ms, None)
                .map_err(|e| self.violation(format!("a batch could not be made: {e}")))?;
            let expect = publish
                .expect
                .filter(|_| self.plant != LimitPlant::BlindPublish);
            let op = ProduceOp {
                partition: PARTITION,
                acks: Acks::Quorum,
                batches: batch,
                claim: Claim::none(),
                count: 1,
                expect: expect.map(Box::new),
            };
            self.submit(DataOp::Produce(op), reply)?;
        }
        if halts {
            return Ok(UnderWay::Publishes(publishes));
        }
        let done = self.settle().await;
        let start = self.records.len();
        for ((_, done), publish) in done.iter().zip(&publishes) {
            let Done::Produced(done) = done else {
                return Err(self.violation(format!("a publish was answered with {done:?}")));
            };
            self.published(publish, done, start)?;
        }
        if done.len() != publishes.len() {
            return Err(self.violation("a publish got no answer"));
        }
        Ok(UnderWay::Nothing)
    }

    /// Checks the answer to a publish against the records before it, those
    /// of the same step included, which begin at `start`.
    fn published(
        &mut self,
        publish: &Publish,
        done: &ProduceDone,
        start: usize,
    ) -> Result<(), Violation> {
        let code = done.failure.as_ref().map(|failure| failure.code);
        self.trace.write_debug(&(code, done.base_offset));
        let last = self.found(publish);
        let is_right = last.is_none_or(|(expected, last)| expected == last);
        match code {
            Some(ErrorCode::WRONG_LAST_OFFSET) => {
                self.tally.outrun += 1;
                let known = last.and_then(|(_, last)| last);
                if is_right || known != done.last_offset() {
                    return Err(self.violation(format!(
                        "{publish:?} was refused for {:?}, and the last is {known:?}",
                        done.last_offset()
                    )));
                }
                return Ok(());
            }
            _ if !is_right => {
                return Err(self.violation(format!(
                    "{publish:?} went on to {code:?}, though it expects {last:?}"
                )));
            }
            Some(ErrorCode::STREAM_FULL) => {
                self.tally.full += 1;
                return self.is_full(publish);
            }
            Some(code) => {
                return Err(self.violation(format!("{publish:?} was refused with {code:?}")));
            }
            None => {}
        }
        if done.base_offset.get() != self.end() {
            return Err(self.violation(format!(
                "a batch is at {}, and the log ended at {}",
                done.base_offset,
                self.end()
            )));
        }
        self.tally.published += 1;
        self.tally.expected += u64::from(publish.expect.is_some());
        self.wrote(publish);
        if self.limits.overflow == Overflow::RejectPublish
            && self.records.len() > start
            && let Some(limit) = self.limits.messages
            && self.there() > limit.get()
            && self.limits.rules.is_empty()
        {
            return Err(self.violation(format!(
                "the partition took a batch and holds {} messages of {limit}",
                self.there()
            )));
        }
        Ok(())
    }

    fn wrote(&mut self, publish: &Publish) {
        let base = self.end();
        let timestamp_ms = self.wall_ms();
        self.records
            .extend(publish.subjects.iter().map(|subject| Record {
                subject,
                timestamp_ms,
                base,
                is_gone: false,
                is_uncounted: false,
                was_due: false,
            }));
    }

    fn there(&self) -> u64 {
        let there = self.records.iter().filter(|record| !record.is_gone);
        there.count() as u64
    }

    /// A publish was refused as if the partition were full, which it has to
    /// be, by its own count.
    fn is_full(&self, publish: &Publish) -> Result<(), Violation> {
        let start = index(self.before);
        let rest = self.records.get(start..).unwrap_or_default();
        let counted = rest.iter().filter(|r| !r.is_gone || r.is_uncounted);
        // It does not know what is left of a batch that a purge cut in two.
        let counted = counted.count() as u64 + publish.subjects.len() as u64 + 3;
        let over = self.limits.messages.is_some_and(|n| counted > n.get());
        // What a batch takes is more than its records' values.
        let batches: BTreeSet<_> = rest.iter().map(|record| record.base).collect();
        let bytes = 300 * (batches.len() as u64 + 1) + 200 * counted;
        let over_bytes = self.limits.bytes.is_some_and(|n| bytes > n.get());
        if self.limits.overflow == Overflow::RejectPublish && (over || over_bytes) {
            return Ok(());
        }
        Err(self.violation(format!(
            "a publish was refused at {counted} messages, about {bytes} bytes, of {:?}",
            self.limits
        )))
    }

    async fn purge(&mut self, halts: bool) -> Result<UnderWay, Violation> {
        let start = self.start();
        let below = start + self.rng.below(self.end() - start + 1);
        let pattern = self.rng.chance(1, 2).then(|| {
            let pattern = PATTERNS[index(self.rng.below(4))];
            Pattern::new(pattern).unwrap_or_else(|e| unreachable!("a pattern: {e}"))
        });
        self.trace.write_debug(&(below, &pattern));
        self.tally.purges += 1;
        let op = EraseOp {
            partition: PARTITION,
            to: Position::Offset(Offset::new(below)),
            pattern: pattern.clone(),
        };
        if self.plant != LimitPlant::LazyPurge {
            self.submit(DataOp::Erase(op), 0)?;
        }
        if halts {
            return Ok(UnderWay::Purge { below, pattern });
        }
        let done = self.settle().await;
        if let Some((_, done)) = done.first()
            && !matches!(done, Done::Erased(Ok(_)))
        {
            return Err(self.violation(format!("a purge was answered with {done:?}")));
        }
        self.purged(below, pattern.as_ref());
        Ok(UnderWay::Nothing)
    }

    fn purged(&mut self, below: u64, pattern: Option<&Pattern>) {
        for record in &mut self.records[..index(below)] {
            let matches = |pattern: &Pattern| {
                Subject::new(record.subject).is_ok_and(|subject| pattern.matches(subject))
            };
            if !record.is_gone && pattern.is_none_or(matches) {
                record.is_gone = true;
                record.is_uncounted = pattern.is_some();
                self.tally.purged += 1;
            }
        }
    }

    // ---- crashes ----

    async fn crash(&mut self, under_way: UnderWay) -> Result<(), Violation> {
        self.tally.crashes += 1;
        let keep_unsynced = self.rng.chance(1, 2);
        let rng = &mut self.rng;
        self.fs
            .crash_with(BLOCK, || keep_unsynced && rng.chance(1, 2));
        if self.plant == LimitPlant::LostCut {
            let _ = self.fs.remove(&Path::new(DIR).join(CUT_FILE)).await;
        }
        self.open().await?;
        let end = self.shard.committed(PARTITION).map_or(0, Offset::get);
        if end < self.end() {
            return Err(self.violation(format!(
                "the log ends at {end} after a crash, and {} were written",
                self.end()
            )));
        }
        match under_way {
            UnderWay::Publishes(publishes) => self.recovered(&publishes, end).await,
            UnderWay::Purge { below, pattern } => {
                // It took effect or it did not, for all of its messages.
                let there = self.read().await?;
                let before = self.records.clone();
                self.purged(below, pattern.as_ref());
                let took = there.iter().all(|&at| !self.records[index(at)].is_gone);
                self.tally.kept_purges += u64::from(took);
                if !took {
                    self.records = before;
                }
                Ok(())
            }
            UnderWay::Nothing if end > self.end() => {
                Err(self.violation(format!("the log grew to {end} in a crash")))
            }
            UnderWay::Nothing => Ok(()),
        }
    }

    /// Finds what became of the publishes that nobody was answered.
    async fn recovered(&mut self, publishes: &[Publish], end: u64) -> Result<(), Violation> {
        let there = self.read_subjects().await?;
        let base = self.end();
        // Those that were refused left nothing, so any of them may be there.
        for written in 0..1_u32 << publishes.len() {
            let is_right = self.wrote_all(publishes, written);
            if is_right && self.end() == end && self.explains(&there, base) {
                return Ok(());
            }
            self.records.truncate(index(base));
        }
        Err(self.violation(format!(
            "the log ends at {end} after a crash, which no publish explains from {base}"
        )))
    }

    /// Whether the records from `base` on are those that are `there`, but
    /// for what a limit may have taken since.
    fn explains(&self, there: &[(u64, String)], base: u64) -> bool {
        let there: BTreeMap<_, _> = there.iter().map(|(at, subject)| (*at, subject)).collect();
        (base..self.end()).all(|offset| match there.get(&offset) {
            Some(subject) => *subject == self.records[index(offset)].subject,
            None => offset < self.start() || self.is_ruled_out(index(offset)).1,
        })
    }

    /// Notes those of `publishes` whose bit in `written` is set. Returns
    /// whether each of them found what it expects.
    fn wrote_all(&mut self, publishes: &[Publish], written: u32) -> bool {
        for (at, publish) in publishes.iter().enumerate() {
            if written >> at & 1 == 0 {
                continue;
            }
            if self
                .found(publish)
                .is_some_and(|(expected, last)| expected != last)
            {
                return false;
            }
            self.wrote(publish);
        }
        true
    }

    /// What a publish expects to be the last message, and what is.
    fn found(&self, publish: &Publish) -> Option<(Option<Offset>, Option<Offset>)> {
        let expect = publish.expect?;
        let last = if expect.of_subject {
            self.last(Some(publish.subjects[0]))
        } else {
            self.last_of_all()
        };
        Some((expect.last, last.map(Offset::new)))
    }

    // ---- what is there ----

    async fn read(&mut self) -> Result<Vec<u64>, Violation> {
        let read = self.read_subjects().await?;
        Ok(read.into_iter().map(|(at, _)| at).collect())
    }

    /// Reads all there is: the offset and the subject of each record.
    async fn read_subjects(&mut self) -> Result<Vec<(u64, String)>, Violation> {
        let mut read = Vec::new();
        let mut position = Position::Earliest;
        for _ in 0..10_000 {
            let op = ReadOp {
                partition: PARTITION,
                position,
                max_bytes: 4096,
                filter: None,
                out: Vec::new(),
            };
            self.submit(DataOp::Read(op), 0)?;
            let done = self.settle().await;
            let Some((_, Done::Read(done))) = done.into_iter().next() else {
                return Err(self.violation("a read got no answer"));
            };
            if let Some(failure) = done.failure {
                return Err(self.violation(format!("a read failed: {}", failure.message)));
            }
            read.extend(records_of(&done.data));
            if done.next_offset >= done.high_watermark {
                let start = done.log_start_offset.get();
                read.retain(|&(at, _)| at >= start);
                return Ok(read);
            }
            position = Position::Offset(done.next_offset);
        }
        Err(self.violation("a reader does not come to the end"))
    }

    /// Whether the rule of its subject wants the record at `at` gone: for
    /// sure, or perhaps, since age is looked at now and then only.
    fn is_ruled_out(&self, at: usize) -> (bool, bool) {
        let record = &self.records[at];
        let rules = &self.limits.rules;
        let rule = Subject::new(record.subject)
            .ok()
            .and_then(|subject| rules.position(subject))
            .and_then(|at| rules.get(at));
        let Some(rule) = rule else {
            return (false, false);
        };
        let newer = self.records[at + 1..].iter();
        let newer = newer.filter(|other| other.subject == record.subject && !other.is_gone);
        let is_over = rule
            .messages
            .is_some_and(|most| newer.count() as u64 >= most.get());
        let age = self.wall_ms() - record.timestamp_ms;
        let sweep = i64::try_from(SWEEP.as_millis()).unwrap_or(0);
        let limit = rule
            .age_ms
            .map(|ms| i64::try_from(ms.get()).unwrap_or(i64::MAX));
        let is_old = limit.is_some_and(|limit| age > limit);
        let is_long_old = limit.is_some_and(|limit| age > limit + sweep);
        (is_over || is_long_old, is_over || is_old)
    }

    /// Reads all there is, and compares it with what there has to be.
    async fn observe(&mut self) -> Result<(), Violation> {
        // Twice, since the first look for old messages only sets the time of
        // the next.
        for wait in [0, 1050] {
            self.now = self.now.saturating_add(Duration::from_millis(wait));
            self.settle().await;
        }
        let there = self.read().await?;
        self.trace.write_debug(&there);
        let start = self.start();
        let has: BTreeSet<u64> = there.iter().copied().collect();
        let (mut dropped, mut went) = (Vec::new(), 0);
        for at in (0..self.records.len()).rev() {
            let offset = at as u64;
            let record = self.records[at];
            let is_there = has.contains(&offset);
            let (must_go, may_go) = self.is_ruled_out(at);
            if is_there && record.is_gone {
                return Err(self.violation(format!("{offset} was gone and is there again")));
            }
            if is_there && must_go {
                return Err(self.violation(format!(
                    "{offset} is there, against the rule of {} in {}",
                    record.subject, self.limits.rules
                )));
            }
            if is_there || record.is_gone {
                continue;
            }
            if !may_go && !record.was_due {
                if offset >= start {
                    return Err(self.violation(format!(
                        "{offset} of {} is not there, and the log starts at {start}",
                        record.subject
                    )));
                }
                dropped.push(offset);
            }
            self.records[at].is_gone = true;
            self.tally.limited += 1;
            went += 1;
        }
        for record in &mut self.records {
            record.was_due = false;
        }
        self.check_limits(&dropped, went)
    }

    /// The partition holds no more than its limits, and let nothing go that
    /// it did not have to.
    fn check_limits(&self, dropped: &[u64], went: u64) -> Result<(), Violation> {
        let there = self.there();
        let drops = self.limits.overflow == Overflow::DropOldest;
        if drops && self.limits.messages.is_some_and(|n| there > n.get()) {
            return Err(self.violation(format!(
                "the partition holds {there} messages, against {:?}",
                self.limits
            )));
        }
        let Some(&newest) = dropped.first() else {
            return Ok(());
        };
        let start = index(self.start());
        let rest = self.records.get(start..).unwrap_or_default();
        let counted = rest.iter().filter(|r| !r.is_gone || r.is_uncounted);
        // It takes whole batches, and a rule may have taken more since.
        let counted = counted.count() as u64 + went + 4;
        let over = self.limits.messages.is_some_and(|n| counted > n.get());
        if drops && (over || self.limits.bytes.is_some()) {
            return Ok(());
        }
        Err(self.violation(format!(
            "{newest} went although {there} messages are there, of {:?}",
            self.limits
        )))
    }
}

/// The offset and the subject of each record in the batches of `data`.
fn records_of(data: &[u8]) -> Vec<(u64, String)> {
    let (mut found, mut rest) = (Vec::new(), data);
    let limits = BatchLimits::DEFAULT;
    while let Ok(Decoded::Batch(view, len)) = batch::decode(rest, PARTITION, &limits) {
        let base = view.base_offset().get();
        let mut scratch = Vec::new();
        for record in view
            .records(&mut scratch, &limits)
            .into_iter()
            .flatten()
            .flatten()
        {
            let fields = batch::reserved::Reserved::parse(record.headers).unwrap_or_default();
            let at = base.saturating_add_signed(record.offset_delta.into());
            found.push((at, fields.subject.unwrap_or_default().to_owned()));
        }
        rest = &rest[len..];
    }
    found
}
