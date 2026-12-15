// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One partition log driven by a group-commit loop, with producers arriving
//! while fsyncs run, consumers reading, and crashes at random operations
//! (issue #79).

use core::num::NonZeroU32;
use core::time::Duration;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, EncodeError, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    FsyncPolicy, LogConfig, PartitionLog, PendingAppends, SegmentCache, SegmentCacheConfig,
    TailCache,
};

use super::{Outcome, Violation, index, nanos};
use crate::TraceHash;

const PARTITION: PartitionUid = PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_5100_0079);
const DIR: &str = "partition";
const TERM: Term = Term::new(1);
/// Producers and consumers arrive during the first three seconds.
const RUN: Duration = Duration::from_secs(3);
/// Upper bound on loop rounds; a run needs far fewer.
const MAX_ROUNDS: usize = 100_000;
/// Upper bound on crashes during one recovery.
const MAX_RECOVERY_CRASHES: usize = 4;
/// Timestamp of the first record produced.
const FIRST_RECORD_MS: i64 = 1_000;
/// Bytes each read asks for when the whole log is read back.
const READ_BACK: usize = 65_536;
/// Most bytes one consumer read asks for.
const MAX_READ: u64 = 16 * 1024;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LogTally {
    /// Batches appended, including those a crash lost.
    pub appends: u64,
    /// Commit rounds that had appends waiting.
    pub rounds: u64,
    /// Fsyncs those rounds made.
    pub round_fsyncs: u64,
    /// Most appends one fsync committed.
    pub largest_group: u64,
    /// Crashes, including those during recovery.
    pub crashes: u64,
    /// Reads of the newest batch served from memory.
    pub tail_reads: u64,
    /// Consumer reads the tail cache could not serve.
    pub cold_reads: u64,
    /// Blocks the segment cache served from memory.
    pub segment_hits: u64,
    /// Blocks the segment cache dropped to make room.
    pub segment_evictions: u64,
}

/// The result of one partition log run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: LogTally,
}

/// Runs the partition log scenario for `seed`.
///
/// Settings, fsync policy, and fsync latency are drawn from the seed.
/// Producers arrive at random times; a shard loop appends whatever has
/// arrived, commits with one fsync, and acknowledges the producers waiting
/// on it, while the next producers queue up behind the fsync. Consumers read
/// by offset, from the start, from the newest batch, and by time. Now and
/// then the file system halts after a few more changes, the process
/// crashes, sometimes tearing writes, and the log recovers, sometimes
/// crashing again during recovery.
///
/// - After every recovery: the log holds a prefix of the batches appended,
///   byte for byte, ending on a batch boundary, and never less than what was
///   synced; under `per-batch` that is every acknowledged batch.
/// - After every commit round: `per-batch` made exactly one fsync for all
///   the appends that arrived since the last round and acknowledged them all;
///   `interval` made at most one and `none` made none.
/// - Every read returns the model's batches from the one holding the offset,
///   never past the committed offset; reading the newest batch touches no
///   file, and a read the segment cache serves touches none either; reads
///   by time match the model.
/// - At the end, after a clean close and a crash, every batch is there.
#[must_use]
pub fn partition_log(seed: u64) -> LogOutcome {
    partition_log_with(seed, Plant::Nothing)
}

/// A bug to plant in the run, to show that the scenario's checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Plant {
    /// No bug: the run of [`partition_log`].
    Nothing,
    /// The first commit fails though nothing crashed.
    FailWithoutCrash,
    /// Opening the log after the first crash fails though nothing crashed.
    FailRecovery,
    /// Reading back after the first recovery fails though nothing crashed.
    FailReadBack,
    /// A consumer read sees one byte other than the log returned.
    FlipReadByte,
    /// A consumer read sees one batch fewer than the log returned.
    DropReadBatch,
    /// A consumer read sees one byte more counted than the log returned.
    MiscountReadBytes,
    /// A consumer read returns a batch that is not written yet: the newest
    /// written batch is taken for one that is not.
    ReadPastCommitted,
    /// A read of the newest batch is seen to touch a file.
    ColdTail,
}

/// Runs the partition log scenario for `seed` with `plant` planted. With
/// [`Plant::Nothing`] it is [`partition_log`]; with any other bug, a run that
/// meets the bug fails.
#[must_use]
pub fn partition_log_with(seed: u64, plant: Plant) -> LogOutcome {
    block_on(run(seed, plant))
}

/// A batch the model holds.
#[derive(Debug)]
struct Held {
    /// The batch as written, stamped with its position.
    bytes: Vec<u8>,
    base: u64,
    last: u64,
    /// Timestamp of its first record; each next record is 1 ms later.
    first_ms: i64,
}

#[derive(Clone, Copy, Debug)]
enum Event {
    Produce { records: usize, value_len: usize },
    Read,
    Crash,
}

struct State {
    rng: SeededRng,
    fs: MemFs,
    cache: TailCache,
    segments: SegmentCache,
    config: LogConfig,
    log: Option<PartitionLog<MemFs>>,
    held: Vec<Held>,
    /// Model indexes of appended batches whose producers wait for a commit.
    pending: PendingAppends<usize>,
    /// Batches whose producers were answered: told they are committed, or,
    /// for those waiting at a crash, that their batch may be lost.
    acked: usize,
    /// Highest durable offset seen before a crash.
    durable: u64,
    /// First offset appended since the log was last opened; later batches
    /// are in the tail cache.
    cached_from: u64,
    now: Instant,
    fsync_latency: Duration,
    trace: TraceHash,
    steps: u64,
    tally: LogTally,
    /// Timestamps of produced records only grow, so reads by time have one answer.
    next_record_ms: i64,
    /// The bug planted in this run, if any.
    plant: Plant,
}

async fn run(seed: u64, plant: Plant) -> LogOutcome {
    let mut rng = SeededRng::new(seed);
    let config = config(&mut rng);
    let fsync_latency = Duration::from_micros(200 + rng.below(8_000));
    let events = events(&mut rng, fsync_latency);
    // Now and then the first batch fills the cache exactly.
    let first = events.iter().find_map(|&(_, event)| match event {
        Event::Produce { records, value_len } => encode(records, value_len, FIRST_RECORD_MS).ok(),
        Event::Read | Event::Crash => None,
    });
    let capacity = match first {
        Some(batch) if rng.chance(1, 4) => batch.len(),
        Some(_) | None => index(512 + rng.below(32 * 1024)),
    };
    let mut state = State {
        rng,
        fs: MemFs::new(),
        cache: TailCache::new(capacity),
        segments: segment_cache(seed),
        config,
        log: None,
        held: Vec::new(),
        pending: PendingAppends::new(64),
        acked: 0,
        durable: 0,
        cached_from: 0,
        now: Instant::ZERO,
        fsync_latency,
        trace: TraceHash::new(),
        steps: 0,
        tally: LogTally::default(),
        next_record_ms: FIRST_RECORD_MS,
        plant,
    };
    state
        .trace
        .write_debug(&(config.fsync, config.segment, fsync_latency, capacity));
    let result = state.drive(&events).await;
    let segments = state.segments.stats();
    state.tally.segment_hits = segments.hits;
    state.tally.segment_evictions = segments.evictions;
    LogOutcome {
        outcome: Outcome {
            seed,
            trace: state.trace,
            steps: state.steps,
            result,
        },
        tally: state.tally,
    }
}

fn config(rng: &mut SeededRng) -> LogConfig {
    let mut config = LogConfig::default();
    let block = if rng.chance(1, 2) { 512 } else { 4096 };
    config.segment.block_bytes = block;
    config.segment.write_buffer_bytes = block * (1 + below_u32(rng, 8));
    config.segment.preallocate_bytes = block * (1 + below_u32(rng, 16));
    config.segment.index_interval_bytes = 256 + below_u32(rng, 4096);
    config.segment.limits.max_batch_len = 16 * 1024;
    config.segment.max_segment_bytes = match rng.below(3) {
        0 => 24 * 1024,
        1 => 64 * 1024,
        _ => 1024 * 1024,
    };
    config.segment_ms = 100 + rng.below(2_000);
    config.fsync = match rng.below(10) {
        0 => FsyncPolicy::None,
        1 => FsyncPolicy::Interval {
            interval_ms: NonZeroU32::MIN.saturating_add(below_u32(rng, 50)),
        },
        _ => FsyncPolicy::PerBatch,
    };
    config
}

/// A small segment cache, so reads away from the tail both hit and evict.
/// Its settings come from a generator of their own, so they leave the
/// rest of the run as the seed always made it.
fn segment_cache(seed: u64) -> SegmentCache {
    let mut rng = SeededRng::new(seed ^ 0x5e9c_ac4e_0000_0082);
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
    // Half the producers come in bursts, many during one fsync, so commits
    // have groups to batch.
    let bursts: Vec<u64> = (0..=rng.below(30)).map(|_| rng.below(run)).collect();
    let spread = nanos(fsync_latency).saturating_mul(2).max(1);
    let mut events = Vec::new();
    for _ in 0..50 + rng.below(350) {
        let records = index(1 + rng.below(8));
        let value_len = index(rng.below(400));
        let at = match bursts.get(index(rng.below(2 * bursts.len() as u64))) {
            Some(&center) => center.saturating_add(rng.below(spread)),
            None => rng.below(run),
        };
        events.push((
            Instant::from_nanos(at),
            Event::Produce { records, value_len },
        ));
    }
    for _ in 0..20 + rng.below(80) {
        events.push((Instant::from_nanos(rng.below(run)), Event::Read));
    }
    for _ in 0..rng.below(5) {
        events.push((Instant::from_nanos(rng.below(run)), Event::Crash));
    }
    // A stable sort keeps the drawing order for equal times.
    events.sort_by_key(|&(at, _)| at);
    events
}

/// A producer's batch of `records` records with values of `value_len` bytes,
/// the first timestamped `first_ms` and each next 1 ms later, position not set.
fn encode(records: usize, value_len: usize, first_ms: i64) -> Result<Vec<u8>, EncodeError> {
    let value: Vec<u8> = (0..value_len)
        .map(|i| u8::try_from((i * 31 + records) % 251).unwrap_or(0))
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

    /// Whether `plant` is the bug planted in this run.
    fn planted(&self, plant: Plant) -> bool {
        self.plant == plant
    }

    fn wall_ms(&self) -> i64 {
        i64::try_from(self.now.as_nanos() / 1_000_000).unwrap_or(i64::MAX)
    }

    fn next_offset(&self) -> u64 {
        self.held.last().map_or(0, |h| h.last + 1)
    }

    fn log(&mut self) -> Result<&mut PartitionLog<MemFs>, Violation> {
        let now = self.now;
        self.log.as_mut().ok_or_else(|| Violation {
            at: now,
            message: "the log is not open".into(),
        })
    }

    async fn drive(&mut self, events: &[(Instant, Event)]) -> Result<(), Violation> {
        // Whoever places partitions creates their directories, durably.
        self.fs
            .create_dir(Path::new(DIR))
            .await
            .map_err(|e| self.violation(format!("create directory failed: {e}")))?;
        self.fs
            .sync_dir(Path::new(""))
            .await
            .map_err(|e| self.violation(format!("sync directory failed: {e}")))?;
        let log = PartitionLog::create(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            0,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("create failed: {e}")))?;
        self.log = Some(log);

        let mut next = 0;
        for _ in 0..MAX_ROUNDS {
            let mut appended = 0;
            while let Some(&(at, event)) = events.get(next) {
                if at > self.now {
                    break;
                }
                next += 1;
                self.steps += 1;
                self.trace.write_debug(&(at, event));
                match event {
                    Event::Produce { records, value_len } => {
                        if self.produce(records, value_len).await? {
                            appended += 1;
                        }
                    }
                    Event::Read => self.read().await?,
                    Event::Crash => {
                        let changes = self.rng.below(12);
                        self.fs.faults().halt_after(changes);
                    }
                }
            }
            let sync_due = self.log()?.sync_due().is_some_and(|due| due <= self.now);
            if appended > 0 || !self.pending.is_empty() || sync_due {
                self.commit().await?;
                continue;
            }
            // Nothing to do now: wait for the next event or a due sync.
            let due = self.log()?.sync_due();
            let wake = match (events.get(next).map(|e| e.0), due) {
                (Some(at), Some(due)) => at.min(due),
                (Some(at), None) => at,
                (None, Some(due)) => due,
                (None, None) => return self.finish().await,
            };
            self.now = self.now.max(wake);
        }
        Err(self.violation(format!("did not finish in {MAX_ROUNDS} rounds")))
    }

    /// Appends one producer's batch. Returns whether it was appended.
    async fn produce(&mut self, records: usize, value_len: usize) -> Result<bool, Violation> {
        if self.pending.is_full() {
            // The shard pushes back on producers until the next commit.
            return Ok(false);
        }
        let first_ms = self.next_record_ms;
        self.next_record_ms += i64::try_from(records).unwrap_or(0);
        let mut bytes = self.batch(records, value_len, first_ms)?;
        let wall_ms = self.wall_ms();
        let log = self.log.as_mut();
        let Some(log) = log else {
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
                self.trace.write_debug(&appended);
                self.held.push(Held {
                    bytes,
                    base,
                    last,
                    first_ms,
                });
                self.tally.appends += 1;
                let waiter = self.held.len() - 1;
                if self.pending.push(appended.last_offset, waiter).is_err() {
                    return Err(self.violation("the waiter queue refused a waiter".into()));
                }
                Ok(true)
            }
            Err(e) => {
                self.failed(&e.to_string()).await?;
                Ok(false)
            }
        }
    }

    fn batch(&self, records: usize, value_len: usize, first_ms: i64) -> Result<Vec<u8>, Violation> {
        encode(records, value_len, first_ms)
            .map_err(|e| self.violation(format!("encoding a batch failed: {e}")))
    }

    async fn commit(&mut self) -> Result<(), Violation> {
        let waiting = self.pending.len();
        let before = self.fs.stats().syncs;
        let now = self.now;
        if self.planted(Plant::FailWithoutCrash) {
            self.fs.faults().fail_next_sync(std::io::ErrorKind::Other);
        }
        let committed = match self.log()?.commit(now).await {
            Ok(committed) => committed,
            Err(e) => return self.failed(&e.to_string()).await,
        };
        let syncs = self.fs.stats().syncs - before;
        self.trace.write_debug(&(committed, syncs));
        let fsync = self.config.fsync;
        let expected = match fsync {
            FsyncPolicy::PerBatch => u64::from(waiting > 0),
            FsyncPolicy::Interval { .. } => syncs.min(1),
            _ => 0,
        };
        if syncs != expected {
            return Err(self.violation(format!(
                "a commit round with {waiting} appends waiting under {fsync} made {syncs} fsyncs"
            )));
        }
        // Every policy counts each appended batch as written once committed.
        if committed != Offset::new(self.next_offset()) {
            return Err(self.violation(format!(
                "a commit under {fsync} returned {committed}, not the next offset {}",
                self.next_offset()
            )));
        }
        let mut group = 0;
        while let Some(waiter) = self.pending.pop_committed(committed) {
            if waiter != self.acked {
                return Err(self.violation(format!(
                    "batch {waiter} was acknowledged before batch {}",
                    self.acked
                )));
            }
            self.acked += 1;
            group += 1;
        }
        if !self.pending.is_empty() {
            return Err(self.violation(format!(
                "{} appends were left waiting after a commit",
                self.pending.len()
            )));
        }
        if waiting > 0 {
            self.tally.rounds += 1;
            self.tally.round_fsyncs += syncs;
            if syncs == 1 {
                self.tally.largest_group = self.tally.largest_group.max(group);
            }
        }
        let durable = self.log()?.durable_offset().get();
        self.durable = self.durable.max(durable);
        if syncs > 0 {
            // Producers arriving while the fsync runs wait for the next round.
            self.now = self.now.saturating_add(self.fsync_latency);
        } else {
            self.now = self.now.saturating_add(Duration::from_micros(20));
        }
        self.read_newest().await
    }

    /// Reads the newest batch, now committed, which comes from memory
    /// exactly when it was appended since the log was opened and fits in the
    /// cache.
    async fn read_newest(&mut self) -> Result<(), Violation> {
        let Some(newest) = self.held.last() else {
            return Ok(());
        };
        let (base, len) = (newest.base, newest.bytes.len());
        let in_cache = base >= self.cached_from && len <= self.cache.capacity();
        let before = self.fs.stats().reads;
        let misses = self.segments.stats().misses;
        let mut out = Vec::new();
        let read = self.read_at(base, 1, &mut out).await?;
        let Some(read) = read else {
            return Ok(());
        };
        let mut reads = self.fs.stats().reads - before;
        if self.planted(Plant::ColdTail) {
            reads += 1;
        }
        // Out of the tail cache, the segment cache serves the batch when it
        // holds its blocks, and reads the file exactly when it does not.
        let from_memory = in_cache || self.segments.stats().misses == misses;
        if (reads == 0, read.cached) != (from_memory, in_cache) {
            return Err(self.violation(format!(
                "reading the newest batch at {base}, of {len} bytes, made {reads} file reads \
                 and came from the cache: {}",
                read.cached
            )));
        }
        self.tally.tail_reads += u64::from(in_cache);
        Ok(())
    }

    /// A consumer reads by offset, from the start, or by time.
    async fn read(&mut self) -> Result<(), Violation> {
        let committed = self.log()?.committed_offset().get();
        let max_bytes = index(1 + self.rng.below(MAX_READ));
        let mut out = Vec::new();
        match self.rng.below(5) {
            0 => {
                // Often the newest batch's time, which may not be committed.
                let ts = match self.held.last() {
                    Some(h) if self.rng.chance(1, 2) => h.first_ms,
                    _ => 900 + i64::try_from(self.rng.below(4_000)).unwrap_or(0),
                };
                self.read_time(ts).await
            }
            1 => self.read_at(0, max_bytes, &mut out).await.map(drop),
            2 => {
                // Exactly two batches' worth, from a written batch.
                let written = self.held.iter().take_while(|h| h.last < committed);
                let pairs: Vec<(u64, usize)> = written
                    .clone()
                    .zip(written.skip(1))
                    .map(|(a, b)| (a.base, a.bytes.len() + b.bytes.len()))
                    .collect();
                match pairs.get(index(self.rng.below(pairs.len() as u64))) {
                    Some(&(from, both)) => self.read_at(from, both, &mut out).await.map(drop),
                    None => Ok(()),
                }
            }
            _ => {
                let from = self.rng.below(committed + 2);
                self.read_at(from, max_bytes, &mut out).await.map(drop)
            }
        }
    }

    /// Reads at `from` and checks the answer against the model. Returns
    /// `None` if a crash interrupted the read.
    async fn read_at(
        &mut self,
        from: u64,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<Option<deras_storage::LogRead>, Violation> {
        let committed = self.log()?.committed_offset().get();
        let Some(log) = self.log.as_mut() else {
            return Err(self.violation("the log is not open".into()));
        };
        let result = log
            .read(
                Offset::new(from),
                max_bytes,
                out,
                &mut self.cache,
                &mut self.segments,
            )
            .await;
        let past = from > committed;
        let mut read = match (result, past) {
            (Ok(read), false) => read,
            (Ok(_), true) => {
                return Err(self.violation(format!(
                    "a read at {from} past the committed offset {committed} succeeded"
                )));
            }
            (Err(deras_storage::StorageError::OffsetOutOfRange { .. }), true) => return Ok(None),
            (Err(e), _) => {
                self.failed(&e.to_string()).await?;
                return Ok(None);
            }
        };
        self.trace.write_debug(&read);
        self.tally.cold_reads += u64::from(!read.cached);
        if from == committed {
            return if read.count == 0 {
                Ok(Some(read))
            } else {
                Err(self.violation(format!(
                    "a read at the committed offset {from} returned data"
                )))
            };
        }
        if self.planted(Plant::FlipReadByte)
            && let Some(byte) = out.last_mut()
        {
            *byte = !*byte;
        }
        if self.planted(Plant::DropReadBatch) {
            read.count = read.count.saturating_sub(1);
        }
        if self.planted(Plant::MiscountReadBytes) {
            read.bytes = read.bytes.wrapping_add(1);
        }
        // A batch is written once its last record is below the committed
        // offset. Planted: the newest committed record counts as not written.
        let written_end = committed - u64::from(self.planted(Plant::ReadPastCommitted));
        let Some(first) = self
            .held
            .iter()
            .position(|h| h.base <= from && from <= h.last)
        else {
            return Err(self.violation(format!("the model has no batch holding {from}")));
        };
        let returned = self.held.get(first..first + read.count).unwrap_or(&[]);
        let bytes: usize = returned.iter().map(|h| h.bytes.len()).sum();
        let next = returned.last().map(|h| Offset::new(h.last + 1));
        // Whole batches, at least one, none past the committed offset, and
        // more than one only within `max_bytes`.
        let fits = read.count == 1 || bytes <= max_bytes;
        let written = returned.iter().all(|h| h.last < written_end);
        let same = returned.iter().flat_map(|h| h.bytes.iter()).eq(out.iter());
        if (returned.len(), next, read.bytes, fits, written, same)
            != (read.count, Some(read.next_offset), bytes, true, true, true)
        {
            return Err(self.violation(format!(
                "a read at {from} of {max_bytes} bytes returned {read:?}, which the model does not hold"
            )));
        }
        Ok(Some(read))
    }

    async fn read_time(&mut self, ts: i64) -> Result<(), Violation> {
        let committed = self.log()?.committed_offset().get();
        let expected = self
            .held
            .iter()
            .filter(|h| h.base < committed)
            .find(|h| h.first_ms + i64::try_from(h.last - h.base).unwrap_or(0) >= ts)
            .map(|h| Offset::new(h.base + u64::try_from(ts - h.first_ms).unwrap_or(0)));
        let found = match self.log()?.offset_for_time(ts).await {
            Ok(found) => found,
            Err(e) => return self.failed(&e.to_string()).await,
        };
        self.trace.write_debug(&found);
        if found != expected {
            return Err(self.violation(format!(
                "the offset for time {ts} is {found:?}, but the model says {expected:?}"
            )));
        }
        Ok(())
    }

    /// An operation failed: a crash if the file system halted, a bug otherwise.
    async fn failed(&mut self, error: &str) -> Result<(), Violation> {
        if !self.fs.halted() {
            return Err(self.violation(format!("an operation failed with no fault: {error}")));
        }
        self.trace.write_debug(&error);
        self.recover().await
    }

    fn crash(&mut self) {
        self.tally.crashes += 1;
        if self.rng.chance(1, 2) {
            let block = index(u64::from(self.config.segment.block_bytes));
            let rng = &mut self.rng;
            self.fs.crash_with(block, || rng.chance(1, 2));
        } else {
            self.fs.crash();
        }
    }

    /// Crashes, recovers, and checks what the log kept.
    async fn recover(&mut self) -> Result<(), Violation> {
        if let Some(log) = self.log.take() {
            self.durable = self.durable.max(log.durable_offset().get());
            drop(log);
        }
        // Producers still waiting learn their batches may be lost.
        let lost = self.pending.drain().count();
        self.trace.write_debug(&lost);
        // Recovery itself may crash a few times.
        for _ in 1..MAX_RECOVERY_CRASHES {
            self.crash();
            if self.rng.chance(1, 4) {
                let changes = self.rng.below(8);
                self.fs.faults().halt_after(changes);
            }
            match self.reopen_after_crash().await {
                Ok(log) => {
                    self.log = Some(log);
                    return Ok(());
                }
                Err(None) => {}
                Err(Some(violation)) => return Err(violation),
            }
        }
        // The last attempt runs with no halt armed.
        self.crash();
        match self.reopen_after_crash().await {
            Ok(log) => {
                self.log = Some(log);
                Ok(())
            }
            Err(None) => Err(self.violation("recovery halted with no halt armed".into())),
            Err(Some(violation)) => Err(violation),
        }
    }

    /// Opens the log after a crash and checks it against the model. Fails
    /// with `None` if the file system halted again.
    async fn reopen_after_crash(&mut self) -> Result<PartitionLog<MemFs>, Option<Violation>> {
        let wall_ms = self.wall_ms();
        if self.planted(Plant::FailRecovery) {
            self.fs.faults().fail_next_sync(std::io::ErrorKind::Other);
        }
        let opened = PartitionLog::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            wall_ms,
            &mut self.cache,
        )
        .await;
        let (mut log, recovery) = match opened {
            Ok(opened) => opened,
            Err(_) if self.fs.halted() => return Err(None),
            Err(e) => return Err(Some(self.violation(format!("recovery failed: {e}")))),
        };
        self.trace.write_debug(&recovery);
        let next = log.next_offset().get();
        let keep = self.held.iter().take_while(|h| h.last < next).count();
        let boundary = keep
            .checked_sub(1)
            .and_then(|i| self.held.get(i))
            .map_or(0, |h| h.last + 1);
        if boundary != next {
            return Err(Some(self.violation(format!(
                "recovery ended at offset {next}, which is not where a batch ends"
            ))));
        }
        if next < self.durable {
            return Err(Some(self.violation(format!(
                "recovery kept offsets below {next}, but offsets below {} were synced",
                self.durable
            ))));
        }
        if self.config.fsync == FsyncPolicy::PerBatch && keep < self.acked {
            return Err(Some(self.violation(format!(
                "recovery kept {keep} batches, but {} were acknowledged",
                self.acked
            ))));
        }
        if (log.committed_offset().get(), log.durable_offset().get()) != (next, next) {
            return Err(Some(self.violation(format!(
                "after recovery the committed offset is {} and the durable one {}, not {next}",
                log.committed_offset(),
                log.durable_offset()
            ))));
        }
        self.held.truncate(keep);
        // Producers of batches past the acknowledged ones were told of the
        // crash; new producers wait behind every batch the log kept.
        self.acked = keep;
        // Recovery synced what it kept.
        self.durable = next;
        self.cached_from = next;
        // Read everything back from the files. Reads may rebuild index
        // files, so they too can meet the halted file system.
        if self.planted(Plant::FailReadBack) {
            self.fs.faults().short_next_read(0);
        }
        let mut out = Vec::new();
        let mut from = 0;
        for _ in 0..=keep {
            if from >= next {
                break;
            }
            match log
                .read(
                    Offset::new(from),
                    READ_BACK,
                    &mut out,
                    &mut self.cache,
                    &mut self.segments,
                )
                .await
            {
                Ok(read) => from = read.next_offset.get(),
                Err(_) if self.fs.halted() => return Err(None),
                Err(e) => {
                    return Err(Some(
                        self.violation(format!("reading back after recovery: {e}")),
                    ));
                }
            }
        }
        if !self.held.iter().flat_map(|h| h.bytes.iter()).eq(out.iter()) {
            return Err(Some(self.violation(
                "the recovered log differs from the batches appended".into(),
            )));
        }
        Ok(log)
    }

    /// Closes cleanly, crashes, and checks that every batch survived.
    async fn finish(&mut self) -> Result<(), Violation> {
        // A halt armed near the end can interrupt the close: recover and close again.
        for _ in 0..3 {
            let Some(log) = self.log.take() else {
                return Err(self.violation("the log is not open".into()));
            };
            match log.close(&mut self.cache).await {
                Ok(()) => return self.reopen().await,
                Err(e) => self.failed(&e.to_string()).await?,
            }
        }
        Err(self.violation("the log never closed".into()))
    }

    /// After a clean close, a crash loses nothing.
    async fn reopen(&mut self) -> Result<(), Violation> {
        self.fs.crash();
        let wall_ms = self.wall_ms();
        let (mut log, _) = PartitionLog::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            wall_ms,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("reopening after close failed: {e}")))?;
        let next = log.next_offset().get();
        if next != self.next_offset() {
            return Err(self.violation(format!(
                "after a clean close the log ends at {next}, not {}",
                self.next_offset()
            )));
        }
        let mut out = Vec::new();
        let mut from = 0;
        for _ in 0..=self.held.len() {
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
                .map_err(|e| self.violation(format!("reading back after close: {e}")))?;
            from = read.next_offset.get();
        }
        if !self.held.iter().flat_map(|h| h.bytes.iter()).eq(out.iter()) {
            return Err(self.violation("the reopened log differs from the batches appended".into()));
        }
        self.trace.write_debug(&next);
        Ok(())
    }
}
