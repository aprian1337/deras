// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Retention under load: a shard loop appends and commits producers' batches
//! and runs retention only between them, one segment at a time under an I/O
//! budget, while consumers read and the process crashes now and then
//! (issue #83).

use core::cmp::Ordering;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, EncodeError, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    FileKind, FsyncPolicy, IoBudget, LogConfig, PartitionLog, RemovedSegment, Retained, Retention,
    RetentionReason, SEGMENT_DELETE_OPS, SegmentCache, SegmentCacheConfig, StorageError, TailCache,
    parse_file_name,
};

use super::{Outcome, Violation, index, nanos};
use crate::TraceHash;

const PARTITION: PartitionUid = PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_5100_0083);
const DIR: &str = "partition";
const TERM: Term = Term::new(1);
/// Producers, consumers and crashes arrive during the first three seconds.
const RUN: Duration = Duration::from_secs(3);
/// Then the shard idles long enough for retention to catch up.
const SETTLE: Duration = Duration::from_secs(10);
/// Wall time, in milliseconds, at virtual time zero.
const WALL_START_MS: i64 = 1_800_000_000_000;
/// Upper bound on loop rounds; a run needs far fewer.
const MAX_ROUNDS: usize = 200_000;
/// Bytes each read asks for when the whole log is read back.
const READ_BACK: usize = 65_536;
/// What a retention step that deletes nothing costs: at most one small read.
const PROBE_COST: Duration = Duration::from_micros(20);

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetentionTally {
    /// Batches appended, including those a crash lost.
    pub appends: u64,
    /// Retention steps run.
    pub steps: u64,
    /// Segments deleted because the log was over its size limit.
    pub removed_by_size: u64,
    /// Segments deleted because their newest record was too old.
    pub removed_by_time: u64,
    /// Steps the budget held back.
    pub throttled: u64,
    /// Producers that arrived while a deletion ran and waited for it.
    pub waited_for_retention: u64,
    /// Reads below the start offset, refused with the start offset named.
    pub reads_below_start: u64,
    /// Crashes.
    pub crashes: u64,
    /// Blocks reads below the tail found in the segment cache.
    pub segment_hits: u64,
    /// Blocks the segment cache read from a file.
    pub segment_misses: u64,
    /// Blocks the segment cache evicted to make room.
    pub segment_evictions: u64,
}

/// The result of one retention run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: RetentionTally,
}

/// A bug to plant in a retention run, to show that the scenario's checks
/// catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RetentionPlant {
    /// No bug: the run of [`retention`].
    Nothing,
    /// The shard runs a retention step that is due before a producer
    /// arriving at that moment.
    RetainFirst,
    /// After a deletion, the shard runs one more retention step before the
    /// producers that arrived during it.
    RetainOnce,
    /// The shard ignores the I/O budget and retries a throttled step at once.
    IgnoreBudget,
    /// The shard hands retention a wall clock ten minutes fast.
    FastClock,
    /// A consumer read returns its last byte flipped.
    FlipReadByte,
    /// Retention stops once producers do, with segments still due.
    StopEarly,
}

/// Runs the retention scenario for `seed`.
///
/// Segment sizes, the retention limits (time, size, or both), the I/O
/// budget, and the costs of fsyncs and deletions are drawn from the seed.
/// Producers arrive in bursts and stamp records with the wall clock, some
/// a little late and a few far in the future. A shard loop appends whatever
/// has arrived and commits it with one fsync; only when no producer waits
/// does it run one retention step, and when the budget is spent it waits
/// for the time the budget names. Consumers read at random offsets, below
/// the start offset too, and now and then the process crashes.
///
/// - Retention yields: no deletion starts while a producer waits, so a
///   producer waits at most for the one deletion running when it arrived.
/// - The budget holds: deletions never outrun its rate and burst.
/// - Every deleted segment was the oldest, sealed, and due by the rule it
///   names; the log keeps an unbroken run of offsets from its start.
/// - Reads below the start offset fail and name it; reads from it on
///   return the model's batches.
/// - After a crash the log starts no earlier than after the last finished
///   deletion and holds every acknowledged batch from its start on.
/// - At the end, with time to catch up, the oldest sealed segment is not due.
#[must_use]
pub fn retention(seed: u64) -> RetentionOutcome {
    retention_with(seed, RetentionPlant::Nothing)
}

/// Runs the retention scenario for `seed` with `plant` planted.
#[must_use]
pub fn retention_with(seed: u64, plant: RetentionPlant) -> RetentionOutcome {
    block_on(run(seed, plant))
}

/// A batch the model holds.
#[derive(Debug)]
struct Held {
    /// The batch as written, stamped with its position.
    bytes: Vec<u8>,
    base: u64,
    last: u64,
    /// Its largest record timestamp.
    max_ms: i64,
}

/// What one retention step did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Removed,
    Throttled,
    Done,
    Crashed,
}

#[derive(Clone, Copy, Debug)]
enum Event {
    /// A producer's batch: records, value bytes, and how far its producer's
    /// clock is off the wall clock.
    Produce {
        records: usize,
        value_len: usize,
        skew_ms: i64,
    },
    Read,
    Crash,
}

/// The settings a seed draws.
#[derive(Clone, Copy, Debug)]
struct Setup {
    config: LogConfig,
    retention: Retention,
    rate: NonZeroU32,
    burst: NonZeroU32,
    fsync_latency: Duration,
    delete_cost: Duration,
    check_every: Duration,
}

struct State {
    rng: SeededRng,
    fs: MemFs,
    cache: TailCache,
    /// A small segment cache, so reads below the tail hit blocks of
    /// segments that retention deletes.
    segments: SegmentCache,
    setup: Setup,
    budget: IoBudget,
    /// The budget as the scenario sees it, to check deletions against.
    allowance: IoBudget,
    log: Option<PartitionLog<MemFs>>,
    held: Vec<Held>,
    /// When each producer appended and waiting for a commit arrived.
    waiting: Vec<Instant>,
    /// Batches acknowledged to their producers.
    acked: usize,
    /// Model index of the first batch the log still holds.
    start: usize,
    /// When retention runs next.
    retain_at: Instant,
    /// When the latest deletion started and ended.
    last_deletion: Option<(Instant, Instant)>,
    now: Instant,
    trace: TraceHash,
    steps: u64,
    tally: RetentionTally,
    plant: RetentionPlant,
}

async fn run(seed: u64, plant: RetentionPlant) -> RetentionOutcome {
    let mut rng = SeededRng::new(seed);
    let setup = setup(&mut rng);
    let events = events(&mut rng, setup.fsync_latency);
    let mut state = State {
        rng,
        fs: MemFs::new(),
        cache: TailCache::new(64 * 1024),
        segments: segment_cache(seed),
        setup,
        budget: IoBudget::new(setup.rate, setup.burst),
        allowance: IoBudget::new(setup.rate, setup.burst),
        log: None,
        held: Vec::new(),
        waiting: Vec::new(),
        acked: 0,
        start: 0,
        retain_at: Instant::ZERO,
        last_deletion: None,
        now: Instant::ZERO,
        trace: TraceHash::new(),
        steps: 0,
        tally: RetentionTally::default(),
        plant,
    };
    state.trace.write_debug(&setup);
    let result = state.drive(&events).await;
    let segments = state.segments.stats();
    state.tally.segment_hits = segments.hits;
    state.tally.segment_misses = segments.misses;
    state.tally.segment_evictions = segments.evictions;
    RetentionOutcome {
        outcome: Outcome {
            seed,
            trace: state.trace,
            steps: state.steps,
            result,
        },
        tally: state.tally,
    }
}

fn setup(rng: &mut SeededRng) -> Setup {
    let mut config = LogConfig::default();
    // Every acknowledged batch is durable, so a crash may lose none.
    config.fsync = FsyncPolicy::PerBatch;
    let block = if rng.chance(1, 2) { 512 } else { 4096 };
    config.segment.block_bytes = block;
    config.segment.write_buffer_bytes = block * (1 + below_u32(rng, 8));
    config.segment.preallocate_bytes = block * (1 + below_u32(rng, 16));
    config.segment.index_interval_bytes = 256 + below_u32(rng, 4096);
    config.segment.limits.max_batch_len = 8 * 1024;
    config.segment.max_segment_bytes = 16 * 1024 * (1 + below_u32(rng, 4));
    config.segment_ms = 200 + rng.below(1_500);
    // At least one limit, so retention has work to do.
    let (ms, bytes) = match rng.below(3) {
        0 => (Some(300 + rng.below(2_500)), None),
        1 => (None, Some(24 * 1024 + rng.below(200 * 1024))),
        _ => (
            Some(300 + rng.below(2_500)),
            Some(24 * 1024 + rng.below(200 * 1024)),
        ),
    };
    let retention = Retention::new(
        ms.and_then(NonZeroU64::new),
        bytes.and_then(NonZeroU64::new),
    );
    Setup {
        config,
        retention,
        rate: NonZeroU32::MIN.saturating_add(40 + below_u32(rng, 400)),
        burst: NonZeroU32::MIN.saturating_add(SEGMENT_DELETE_OPS - 1 + below_u32(rng, 28)),
        fsync_latency: Duration::from_micros(200 + rng.below(4_000)),
        delete_cost: Duration::from_micros(100 + rng.below(3_000)),
        check_every: Duration::from_millis(5 + rng.below(100)),
    }
}

/// A small segment cache, with settings from a generator of their own so
/// the rest of the run stays as the seed made it.
fn segment_cache(seed: u64) -> SegmentCache {
    let mut rng = SeededRng::new(seed ^ 0x5e9c_ac4e_0000_0083);
    let block = 4096 << rng.below(3);
    let mut config = SegmentCacheConfig::DEFAULT;
    config.capacity_bytes = block * index(rng.below(24));
    config.block_bytes = block;
    config.read_bytes = block * (1 + index(rng.below(8)));
    config.read_ahead_bytes = block * index(rng.below(3));
    SegmentCache::new(config).unwrap_or_else(|e| unreachable!("valid settings: {e}"))
}

fn events(rng: &mut SeededRng, fsync_latency: Duration) -> Vec<(Instant, Event)> {
    let run = nanos(RUN);
    let bursts: Vec<u64> = (0..=rng.below(30)).map(|_| rng.below(run)).collect();
    let spread = nanos(fsync_latency).saturating_mul(4).max(1);
    let mut events = Vec::new();
    for _ in 0..200 + rng.below(800) {
        let records = index(1 + rng.below(8));
        let value_len = index(rng.below(800));
        let skew_ms = match rng.below(20) {
            // Far in the future: keeps its segment, and those after it.
            0 => i64::try_from(rng.below(4_000)).unwrap_or(0),
            1..=3 => -i64::try_from(rng.below(1_000)).unwrap_or(0),
            _ => 0,
        };
        let at = match bursts.get(index(rng.below(2 * bursts.len() as u64))) {
            Some(&center) => center.saturating_add(rng.below(spread)),
            None => rng.below(run),
        };
        events.push((
            Instant::from_nanos(at),
            Event::Produce {
                records,
                value_len,
                skew_ms,
            },
        ));
    }
    for _ in 0..30 + rng.below(100) {
        events.push((Instant::from_nanos(rng.below(run)), Event::Read));
    }
    for _ in 0..rng.below(4) {
        events.push((Instant::from_nanos(rng.below(run)), Event::Crash));
    }
    events.sort_by_key(|&(at, _)| at);
    events
}

/// A producer's batch, position not set: `records` records of `value_len`
/// bytes, the first stamped `first_ms` and each next 1 ms later.
fn encode(records: usize, value_len: usize, first_ms: i64) -> Result<Vec<u8>, EncodeError> {
    let value: Vec<u8> = (0..value_len)
        .map(|i| u8::try_from((i * 17 + records) % 251).unwrap_or(0))
        .collect();
    let list: Vec<Record<'_>> = (0..records)
        .map(|i| Record {
            attributes: 0,
            timestamp_delta: i64::try_from(i).unwrap_or(0),
            offset_delta: i32::try_from(i).unwrap_or(0),
            key: None,
            value: Some(&value),
            headers: &[],
        })
        .collect();
    let last_delta = i32::try_from(records.saturating_sub(1)).unwrap_or(0);
    let info = BatchInfo {
        base_offset: Offset::ZERO,
        term: Term::ZERO,
        prev_link: Link::new(0),
        partition_uid: PARTITION,
        attributes: Attributes::default(),
        last_offset_delta: last_delta,
        base_timestamp: first_ms,
        max_timestamp: first_ms + i64::from(last_delta),
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };
    let mut out = Vec::new();
    BatchEncoder::new().encode(&info, &list, &mut out)?;
    Ok(out)
}

fn below_u32(rng: &mut SeededRng, bound: u32) -> u32 {
    u32::try_from(rng.below(u64::from(bound))).unwrap_or(0)
}

impl State {
    fn violation(&self, message: String) -> Violation {
        Violation {
            at: self.now,
            message,
        }
    }

    fn planted(&self, plant: RetentionPlant) -> bool {
        self.plant == plant
    }

    fn wall_ms(&self) -> i64 {
        // Virtual time stays far below the 292 years an i64 of milliseconds
        // holds.
        WALL_START_MS
            .saturating_add(i64::try_from(self.now.as_nanos() / 1_000_000).unwrap_or(i64::MAX))
    }

    fn next_offset(&self) -> u64 {
        self.held.last().map_or(0, |h| h.last + 1)
    }

    fn start_offset(&self) -> u64 {
        self.held
            .get(self.start)
            .map_or_else(|| self.next_offset(), |h| h.base)
    }

    fn log(&mut self) -> Result<&mut PartitionLog<MemFs>, Violation> {
        let now = self.now;
        self.log.as_mut().ok_or_else(|| Violation {
            at: now,
            message: "the log is not open".into(),
        })
    }

    async fn drive(&mut self, events: &[(Instant, Event)]) -> Result<(), Violation> {
        self.fs
            .create_dir(Path::new(DIR))
            .await
            .map_err(|e| self.violation(format!("create directory failed: {e}")))?;
        self.fs
            .sync_dir(Path::new(""))
            .await
            .map_err(|e| self.violation(format!("sync directory failed: {e}")))?;
        let wall_ms = self.wall_ms();
        let log = PartitionLog::create(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.setup.config,
            wall_ms,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("create failed: {e}")))?;
        self.log = Some(log);
        let end = Instant::from_nanos(nanos(RUN).saturating_add(nanos(SETTLE)));

        let mut next = 0;
        // Whether the last round deleted a segment.
        let mut removed_last = false;
        for _ in 0..MAX_ROUNDS {
            // Planted: retention goes before a producer that arrives just
            // as it is due, or before those that arrived during a deletion.
            let planted = match events.get(next).map(|&(at, _)| at.cmp(&self.now)) {
                Some(Ordering::Equal) => self.planted(RetentionPlant::RetainFirst),
                Some(Ordering::Less) => removed_last && self.planted(RetentionPlant::RetainOnce),
                Some(Ordering::Greater) | None => false,
            };
            if planted {
                self.retain_step().await?;
            }
            removed_last = false;
            // Foreground first: whatever has arrived, then its commit.
            while let Some(&(at, event)) = events.get(next) {
                if at > self.now {
                    break;
                }
                next += 1;
                self.steps += 1;
                self.trace.write_debug(&(at, event));
                match event {
                    Event::Produce {
                        records,
                        value_len,
                        skew_ms,
                    } => self.produce(at, records, value_len, skew_ms).await?,
                    Event::Read => self.read().await?,
                    Event::Crash => {
                        let changes = self.rng.below(10);
                        self.fs.faults().halt_after(changes);
                    }
                }
            }
            if !self.waiting.is_empty() {
                self.commit().await?;
                continue;
            }
            // Idle: one retention step, then back to the producers.
            // Planted: retention stops with the load.
            let stopped = next == events.len() && self.planted(RetentionPlant::StopEarly);
            if self.retain_at <= self.now && !stopped {
                removed_last = self.retain_step().await? == Step::Removed;
                continue;
            }
            let wake = match events.get(next) {
                Some(&(at, _)) => at.min(self.retain_at),
                None if self.now < end && stopped => end,
                None if self.now < end => self.retain_at.min(end),
                None => return self.finish().await,
            };
            self.now = self.now.max(wake);
        }
        Err(self.violation(format!("did not finish in {MAX_ROUNDS} rounds")))
    }

    async fn produce(
        &mut self,
        arrived: Instant,
        records: usize,
        value_len: usize,
        skew_ms: i64,
    ) -> Result<(), Violation> {
        let first_ms = self.wall_ms() + skew_ms;
        // Each record is stamped 1 ms after the one before it.
        let max_ms = first_ms + i64::try_from(records - 1).unwrap_or(0);
        self.trace.write_debug(&(first_ms, max_ms));
        let mut bytes = encode(records, value_len, first_ms)
            .map_err(|e| self.violation(format!("encoding a batch failed: {e}")))?;
        let wall_ms = self.wall_ms();
        let Some(log) = self.log.as_mut() else {
            return Err(self.violation("the log is not open".into()));
        };
        match log.append(&mut bytes, TERM, wall_ms, &mut self.cache).await {
            Ok(appended) => {
                let base = self.next_offset();
                let last = base + u64::try_from(records).unwrap_or(1) - 1;
                if (appended.base_offset, appended.last_offset)
                    != (Offset::new(base), Offset::new(last))
                {
                    return Err(self.violation(format!(
                        "append got offsets {}..={}, expected {base}..={last}",
                        appended.base_offset, appended.last_offset
                    )));
                }
                self.trace.write(&bytes);
                self.held.push(Held {
                    bytes,
                    base,
                    last,
                    max_ms,
                });
                self.tally.appends += 1;
                self.waiting.push(arrived);
                self.check_wait(arrived)
            }
            Err(e) => self.failed(&e).await,
        }
    }

    /// A producer that arrived at `arrived` is served now. It may have
    /// waited for the deletion running when it arrived, but no deletion may
    /// have started since: retention runs only when no producer waits.
    fn check_wait(&mut self, arrived: Instant) -> Result<(), Violation> {
        let Some((start, end)) = self.last_deletion else {
            return Ok(());
        };
        if start >= arrived {
            return Err(self.violation(format!(
                "a retention step started at {start} while a producer that arrived at {arrived} \
                 waited"
            )));
        }
        let waited = end.saturating_duration_since(arrived);
        self.trace.write_debug(&waited);
        self.tally.waited_for_retention += u64::from(!waited.is_zero());
        Ok(())
    }

    async fn commit(&mut self) -> Result<(), Violation> {
        let now = self.now;
        let committed = match self.log()?.commit(now).await {
            Ok(committed) => committed,
            Err(e) => return self.failed(&e).await,
        };
        if committed != Offset::new(self.next_offset()) {
            return Err(self.violation(format!(
                "a commit returned {committed}, not the next offset {}",
                self.next_offset()
            )));
        }
        self.trace.write_debug(&committed);
        self.acked += self.waiting.len();
        self.waiting.clear();
        // Producers arriving while the fsync runs wait for the next round.
        self.now = self.now.saturating_add(self.setup.fsync_latency);
        Ok(())
    }

    /// Runs one retention step and checks it.
    async fn retain_step(&mut self) -> Result<Step, Violation> {
        let wall_ms = self.wall_ms();
        let shard_wall_ms = wall_ms
            + if self.planted(RetentionPlant::FastClock) {
                600_000
            } else {
                0
            };
        let now = self.now;
        let retention = self.setup.retention;
        if self.planted(RetentionPlant::IgnoreBudget) {
            self.budget = IoBudget::new(NonZeroU32::MAX, NonZeroU32::MAX);
        }
        let size_before = self.held_bytes(self.start..self.held.len());
        let Some(log) = self.log.as_mut() else {
            return Err(self.violation("the log is not open".into()));
        };
        let step = log
            .retain(&retention, shard_wall_ms, now, &mut self.budget)
            .await;
        self.tally.steps += 1;
        self.trace.write_debug(&step);
        match step {
            Ok(Retained::Removed(segment)) => {
                let start = self.now;
                self.now = self.now.saturating_add(self.setup.delete_cost);
                self.last_deletion = Some((start, self.now));
                self.check_removed(&segment, size_before, wall_ms, start)?;
                self.retain_at = self.now;
                Ok(Step::Removed)
            }
            Ok(Retained::Throttled { ready_at }) => {
                if ready_at <= now {
                    return Err(self.violation(format!(
                        "retention was throttled until {ready_at}, which is not after now"
                    )));
                }
                self.tally.throttled += 1;
                self.now = self.now.saturating_add(PROBE_COST);
                self.retain_at = ready_at;
                Ok(Step::Throttled)
            }
            Ok(_) => {
                self.now = self.now.saturating_add(PROBE_COST);
                self.retain_at = self.now.saturating_add(self.setup.check_every);
                Ok(Step::Done)
            }
            Err(e) => {
                self.failed(&e).await?;
                Ok(Step::Crashed)
            }
        }
    }

    fn held_bytes(&self, range: core::ops::Range<usize>) -> u64 {
        self.held[range].iter().map(|h| h.bytes.len() as u64).sum()
    }

    /// Checks a deleted segment against the model and moves its start.
    fn check_removed(
        &mut self,
        segment: &RemovedSegment,
        size_before: u64,
        wall_ms: i64,
        at: Instant,
    ) -> Result<(), Violation> {
        let base = segment.base_offset.get();
        let next = segment.next_offset.get();
        if base != self.start_offset() {
            return Err(self.violation(format!(
                "retention deleted the segment at {base}, but the log started at {}",
                self.start_offset()
            )));
        }
        let end = self.held[self.start..]
            .iter()
            .position(|h| h.last + 1 == next)
            .map(|i| self.start + i + 1)
            .ok_or_else(|| {
                self.violation(format!("a deleted segment ended at {next}, inside a batch"))
            })?;
        // The active segment stays. Usually it holds the last batches, so
        // nothing up to the next offset goes. After a crash that kept a new
        // segment but none of its batches it is empty, and the sealed ones
        // before it may all go.
        let segments = self.log()?.segment_count();
        if next == self.next_offset() && segments != 1 {
            return Err(self.violation("retention deleted the active segment".into()));
        }
        let bytes = self.held_bytes(self.start..end);
        let max_ms = self.held[self.start..end].iter().map(|h| h.max_ms).max();
        let retention = self.setup.retention;
        let due = match segment.reason {
            RetentionReason::Size => retention.over_size(size_before, bytes),
            RetentionReason::Time => max_ms.is_none_or(|ms| retention.expired(ms, wall_ms)),
            _ => false,
        };
        if segment.bytes != bytes || !due {
            return Err(self.violation(format!(
                "retention deleted {segment:?}, which the model says holds {bytes} bytes up to \
                 {max_ms:?} and was not due by its reason"
            )));
        }
        match segment.reason {
            RetentionReason::Size => self.tally.removed_by_size += 1,
            _ => self.tally.removed_by_time += 1,
        }
        self.start = end;
        // A budget of its own, which the shard's must agree with.
        if let Err(ready_at) = self.allowance.try_take(at, SEGMENT_DELETE_OPS) {
            return Err(self.violation(format!(
                "a segment was deleted at {at}, more than the budget of {} operations a second \
                 and {} saved allows before {ready_at}",
                self.setup.rate, self.setup.burst
            )));
        }
        Ok(())
    }

    /// A consumer reads at a random offset, sometimes below the start.
    async fn read(&mut self) -> Result<(), Violation> {
        let committed = self.log()?.committed_offset().get();
        let from = self.rng.below(committed + 1);
        let start = self.start_offset();
        let mut out = Vec::new();
        let Some(log) = self.log.as_mut() else {
            return Err(self.violation("the log is not open".into()));
        };
        let result = log
            .read(
                Offset::new(from),
                16 * 1024,
                &mut out,
                &mut self.cache,
                &mut self.segments,
            )
            .await;
        let below = from < start;
        match (result, below) {
            (Err(StorageError::OffsetOutOfRange { start: named, .. }), true) => {
                if named.get() != start {
                    return Err(self.violation(format!(
                        "a read at {from} below the start named {named}, not {start}"
                    )));
                }
                self.tally.reads_below_start += 1;
                Ok(())
            }
            (Ok(read), false) => {
                self.trace.write_debug(&read);
                if self.planted(RetentionPlant::FlipReadByte)
                    && let Some(byte) = out.last_mut()
                {
                    *byte = !*byte;
                }
                // Whole batches from the one holding `from`.
                let first = self.held.iter().position(|h| h.last >= from);
                let returned = first
                    .and_then(|first| self.held.get(first..first + read.count))
                    .unwrap_or(&[]);
                if !returned.iter().flat_map(|h| h.bytes.iter()).eq(out.iter()) {
                    return Err(self.violation(format!(
                        "a read at {from} returned {read:?}, which the model does not hold"
                    )));
                }
                Ok(())
            }
            (Ok(read), true) => Err(self.violation(format!(
                "a read at {from}, below the start {start}, returned {read:?}"
            ))),
            (Err(e), _) => self.failed(&e).await,
        }
    }

    /// An operation failed: a crash if the file system halted, a bug otherwise.
    async fn failed(&mut self, error: &StorageError) -> Result<(), Violation> {
        if !self.fs.halted() {
            return Err(self.violation(format!("an operation failed with no fault: {error}")));
        }
        self.trace.write_debug(&error.to_string());
        self.recover().await
    }

    /// Crashes, reopens, and checks what the log kept.
    async fn recover(&mut self) -> Result<(), Violation> {
        self.tally.crashes += 1;
        drop(self.log.take());
        self.waiting.clear();
        let keep_unsynced = self.rng.chance(1, 2);
        let block = index(u64::from(self.setup.config.segment.block_bytes));
        let rng = &mut self.rng;
        self.fs
            .crash_with(block, || keep_unsynced && rng.chance(1, 2));
        let wall_ms = self.wall_ms();
        let (mut log, _) = PartitionLog::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.setup.config,
            wall_ms,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("recovery failed: {e}")))?;
        let start = log.start_offset().get();
        let next = log.next_offset().get();
        let keep = self.held.iter().take_while(|h| h.last < next).count();
        let boundary = keep
            .checked_sub(1)
            .and_then(|i| self.held.get(i))
            .map_or(0, |h| h.last + 1);
        if boundary != next {
            return Err(self.violation(format!(
                "after a crash the log ends at {next}, which is not where a batch ends"
            )));
        }
        if keep < self.acked {
            return Err(self.violation(format!(
                "after a crash the log keeps {keep} batches, but {} were acknowledged",
                self.acked
            )));
        }
        // A deletion that finished was synced; one cut short by the crash
        // may have happened or not, so the start may be one segment later.
        let first = if start == next {
            Some(keep)
        } else {
            self.held.iter().position(|h| h.base == start)
        };
        let Some(first) = first.filter(|&first| first >= self.start) else {
            return Err(self.violation(format!(
                "after a crash the log starts at {start}, not a segment at or after {}",
                self.start_offset()
            )));
        };
        self.held.truncate(keep);
        self.acked = keep;
        self.start = first;
        let mut out = Vec::new();
        let mut from = start;
        for _ in 0..=keep {
            if from >= next {
                break;
            }
            let read = log
                .read(
                    Offset::new(from),
                    READ_BACK,
                    &mut out,
                    &mut self.cache,
                    &mut self.segments,
                )
                .await
                .map_err(|e| self.violation(format!("reading back after a crash: {e}")))?;
            from = read.next_offset.get();
        }
        if !self.held[first..]
            .iter()
            .flat_map(|h| h.bytes.iter())
            .eq(out.iter())
        {
            return Err(
                self.violation("after a crash the log differs from the batches appended".into())
            );
        }
        self.log = Some(log);
        self.retain_at = self.now;
        Ok(())
    }

    /// Runs retention until nothing is due.
    async fn catch_up(&mut self) -> Result<(), Violation> {
        if self.planted(RetentionPlant::StopEarly) {
            return Ok(());
        }
        for _ in 0..MAX_ROUNDS {
            self.now = self.now.max(self.retain_at);
            if self.retain_step().await? == Step::Done {
                return Ok(());
            }
        }
        Err(self.violation(format!("retention did not catch up in {MAX_ROUNDS} steps")))
    }

    /// With the load gone, retention catches up at the budget's pace, and
    /// then the oldest sealed segment is not due.
    async fn finish(&mut self) -> Result<(), Violation> {
        self.catch_up().await?;
        // The file system may halt with retention's last change, which then
        // still succeeds: the crash comes before anything else is done.
        if self.fs.halted() {
            self.recover().await?;
            self.catch_up().await?;
        }
        let mut bases: Vec<u64> = self
            .fs
            .list(Path::new(DIR))
            .await
            .map_err(|e| self.violation(format!("listing segments failed: {e}")))?
            .iter()
            .filter_map(|n| parse_file_name(n.to_str()?))
            .filter(|&(_, kind)| kind == FileKind::Log)
            .map(|(base, _)| base.get())
            .collect();
        bases.sort_unstable();
        if bases.first().copied() != Some(self.start_offset()) {
            return Err(self.violation(format!(
                "the oldest segment file starts at {:?}, but the log at {}",
                bases.first(),
                self.start_offset()
            )));
        }
        let Some(&second) = bases.get(1) else {
            return Ok(());
        };
        let end = self.held[self.start..]
            .iter()
            .position(|h| h.last + 1 == second)
            .map_or(self.held.len(), |i| self.start + i + 1);
        let total = self.held_bytes(self.start..self.held.len());
        let bytes = self.held_bytes(self.start..end);
        let max_ms = self.held[self.start..end].iter().map(|h| h.max_ms).max();
        let retention = self.setup.retention;
        let wall_ms = self.wall_ms();
        let by_size = retention.over_size(total, bytes);
        let by_time = max_ms.is_some_and(|ms| retention.expired(ms, wall_ms));
        if by_size || by_time {
            return Err(self.violation(format!(
                "retention reports it is done, but the oldest sealed segment, {bytes} bytes up \
                 to {max_ms:?}, is due under {retention}"
            )));
        }
        let size = self.log()?.size_bytes();
        if size != total {
            return Err(self.violation(format!(
                "the log counts {size} bytes of batches, the model {total}"
            )));
        }
        self.trace.write_debug(&(bases.len(), total));
        Ok(())
    }
}
