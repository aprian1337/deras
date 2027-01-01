// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A consumer replays a partition log many times larger than the segment
//! cache while other consumers keep reading its recent data (issue #82).

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, EncodeError, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    FsyncPolicy, LogConfig, LogRead, PartitionLog, SegmentCache, SegmentCacheConfig, StorageError,
    TailCache,
};

use super::{Outcome, Violation, index};
use crate::TraceHash;

const PARTITION: PartitionUid = PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_5100_0082);
const DIR: &str = "partition";
const TERM: Term = Term::new(1);
/// The tail cache is off, so every read of the recent data, the newest
/// batches included, goes to the segment cache.
const TAIL_BYTES: usize = 0;
/// The log is at least this many times larger than the segment cache.
const LOG_PER_CACHE: usize = 8;
/// Times the hot consumers read the recent data before the replay starts.
const WARM_ROUNDS: usize = 3;
/// Most bytes one read asks for.
const MAX_READ: u64 = 16 * 1024;
/// Most bytes in one batch. The smallest cache's recent data still holds
/// several of them past the part a read may walk through.
const MAX_BATCH: usize = 5 * 1024;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReplayTally {
    /// Bytes of the log.
    pub log_bytes: u64,
    /// Bytes the segment cache may hold.
    pub cache_bytes: u64,
    /// Reads of the replay.
    pub replay_reads: u64,
    /// Reads of the recent data while the replay ran.
    pub hot_reads: u64,
    /// Of those, the ones that read a file.
    pub hot_file_reads: u64,
    /// Blocks the segment cache dropped to make room.
    pub evictions: u64,
}

/// The result of one replay run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: ReplayTally,
}

/// Runs the replay scenario for `seed`.
///
/// Segment, index and cache settings are drawn from the seed, and the tail
/// cache is off. A log is written until it is at least eight times the
/// segment cache's limit. Hot
/// consumers read its most recent part, a quarter of the cache, a few times
/// over. Then a consumer replays the log from the start in small reads,
/// some of them cut short by the file system, and between those reads the
/// hot consumers go on reading the recent part.
///
/// - Every read returns the log's batches from the one holding the offset.
/// - No hot read during the replay reads a file: the replay does not push
///   the recent data out of the segment cache.
/// - After the replay the cache holds exactly its limit: never more.
#[must_use]
pub fn cold_reads(seed: u64) -> ReplayOutcome {
    cold_reads_with(seed, ReplayPlant::Nothing)
}

/// A flaw to plant in the run, to show that the scenario's checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReplayPlant {
    /// No flaw: the run of [`cold_reads`].
    Nothing,
    /// The cache is a sixteenth of the size the recent data was chosen
    /// for, too small to hold it.
    SmallCache,
    /// A read sees one byte other than the log returned.
    FlipByte,
}

/// Runs the replay scenario for `seed` with `plant` planted. With
/// [`ReplayPlant::Nothing`] it is [`cold_reads`]; with any other flaw, the
/// run fails.
#[must_use]
pub fn cold_reads_with(seed: u64, plant: ReplayPlant) -> ReplayOutcome {
    block_on(run(seed, plant))
}

struct State {
    rng: SeededRng,
    plant: ReplayPlant,
    fs: MemFs,
    log: PartitionLog<MemFs>,
    tail: TailCache,
    segments: SegmentCache,
    /// Every batch as the log holds it, with its first and last offsets.
    held: Vec<(Vec<u8>, u64, u64)>,
    /// The first batch of the recent data.
    hot_from: usize,
    /// The first batch a hot read starts at: far enough into the recent
    /// data that finding it reads nothing before the recent data.
    hot_reads_from: usize,
    trace: TraceHash,
    steps: u64,
    tally: ReplayTally,
}

async fn run(seed: u64, plant: ReplayPlant) -> ReplayOutcome {
    let (trace, steps, tally, result) = match State::new(seed, plant).await {
        Ok(mut state) => {
            let result = state.replay().await;
            (state.trace, state.steps, state.tally, result)
        }
        Err(violation) => (TraceHash::new(), 0, ReplayTally::default(), Err(violation)),
    };
    ReplayOutcome {
        outcome: Outcome {
            seed,
            trace,
            steps,
            result,
        },
        tally,
    }
}

fn violation(message: String) -> Violation {
    // Nothing here waits on time; every check happens at its start.
    Violation {
        at: Instant::from_nanos(0),
        message,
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
        0 => 64 * 1024,
        1 => 256 * 1024,
        _ => 1024 * 1024,
    };
    // Segments roll by size only.
    config.segment_ms = 1 << 40;
    config.fsync = FsyncPolicy::None;
    config
}

fn cache_config(rng: &mut SeededRng) -> SegmentCacheConfig {
    let block = 4096 << rng.below(2);
    let mut config = SegmentCacheConfig::DEFAULT;
    config.capacity_bytes = block * (32 + index(rng.below(64)));
    config.block_bytes = block;
    config.read_bytes = block * (1 + index(rng.below(8)));
    config.read_ahead_bytes = block * index(rng.below(4));
    config
}

/// A batch of `records` records with values of `value_len` bytes, the
/// first timestamped `first_ms`, position not set.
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
    /// Writes the log, and picks its recent data.
    async fn new(seed: u64, plant: ReplayPlant) -> Result<Self, Violation> {
        let mut rng = SeededRng::new(seed);
        let config = config(&mut rng);
        let mut cache = cache_config(&mut rng);
        let hot_bytes = cache.capacity_bytes / 4;
        let log_bytes = LOG_PER_CACHE * cache.capacity_bytes;
        if plant == ReplayPlant::SmallCache {
            cache.capacity_bytes /= 16;
        }
        let segments = SegmentCache::new(cache)
            .map_err(|e| violation(format!("cache settings refused: {e}")))?;
        let fs = MemFs::new();
        // Whoever places partitions creates their directories, durably.
        fs.create_dir(Path::new(DIR))
            .await
            .map_err(|e| violation(format!("create directory failed: {e}")))?;
        fs.sync_dir(Path::new(""))
            .await
            .map_err(|e| violation(format!("sync directory failed: {e}")))?;
        let mut tail = TailCache::new(TAIL_BYTES);
        let mut log = PartitionLog::create(fs.clone(), DIR, PARTITION, config, 0, &mut tail)
            .await
            .map_err(|e| violation(format!("create failed: {e}")))?;
        let mut held = Vec::new();
        // Every byte the log holds is in the trace, so a change to what the
        // run writes shows in it as much as a change to what it reads.
        let mut trace = TraceHash::new();
        let mut written = 0;
        let mut first_ms = 1_000;
        while written < log_bytes {
            let records = 1 + index(rng.below(4));
            let value_len = 200 + index(rng.below(1_000));
            let mut bytes = encode(records, value_len, first_ms)
                .map_err(|e| violation(format!("encode failed: {e}")))?;
            let appended = log
                .append(&mut bytes, TERM, first_ms, &mut tail)
                .await
                .map_err(|e| violation(format!("append failed: {e}")))?;
            if held.len() % 8 == 7 {
                log.commit(Instant::from_nanos(0))
                    .await
                    .map_err(|e| violation(format!("commit failed: {e}")))?;
            }
            if bytes.len() > MAX_BATCH {
                return Err(violation(format!("a batch of {} bytes", bytes.len())));
            }
            written += bytes.len();
            trace.write(&bytes);
            held.push((
                bytes,
                appended.base_offset.get(),
                appended.last_offset.get(),
            ));
            first_ms += 10;
        }
        log.commit(Instant::from_nanos(0))
            .await
            .map_err(|e| violation(format!("commit failed: {e}")))?;
        let tail_from = |bytes: usize| {
            let mut sum = 0;
            held.iter()
                .rposition(|(b, ..)| {
                    sum += b.len();
                    sum >= bytes
                })
                .unwrap_or(0)
        };
        let hot_from = tail_from(hot_bytes);
        // Finding an offset walks from the index entry before it.
        let walk = config.segment.index_interval_bytes as usize + 2 * MAX_BATCH;
        let hot_reads_from = tail_from(hot_bytes.saturating_sub(walk)).max(hot_from);
        let tally = ReplayTally {
            log_bytes: written as u64,
            cache_bytes: segments.capacity_bytes() as u64,
            ..ReplayTally::default()
        };
        if hot_reads_from + 4 > held.len() {
            return Err(violation(format!(
                "the recent data holds too few batches to read: {tally:?}"
            )));
        }
        Ok(Self {
            rng,
            plant,
            fs,
            log,
            tail,
            segments,
            held,
            hot_from,
            hot_reads_from,
            trace,
            steps: 0,
            tally,
        })
    }

    async fn replay(&mut self) -> Result<(), Violation> {
        for _ in 0..WARM_ROUNDS {
            self.read_recent().await?;
        }
        let stop = self.held[self.hot_from].1;
        let mut next = 0;
        while next < stop {
            if self.rng.chance(1, 8) {
                let max = 1 + index(self.rng.below(2 * 16 * 1024));
                self.fs.faults().short_next_read(max);
            }
            let max_bytes = index(1 + self.rng.below(MAX_READ));
            let read = self.read(next, max_bytes).await?;
            self.tally.replay_reads += 1;
            next = read.next_offset.get();
            for _ in 0..self.rng.below(3) {
                self.hot_read().await?;
            }
        }
        let stats = self.segments.stats();
        self.tally.evictions = stats.evictions;
        self.trace.write_debug(&stats);
        // A replay of eight times the cache fills it, and no further.
        if self.segments.used_bytes() != self.segments.capacity_bytes() {
            return Err(violation(format!(
                "after the replay the segment cache holds {} bytes, not its limit of {}",
                self.segments.used_bytes(),
                self.segments.capacity_bytes()
            )));
        }
        if stats.evictions == 0 {
            return Err(violation(format!(
                "the replay did not go through the cache: {stats:?}"
            )));
        }
        Ok(())
    }

    /// Reads the recent data from its start to the end of the log.
    async fn read_recent(&mut self) -> Result<(), Violation> {
        let end = self.held.last().map_or(0, |h| h.2 + 1);
        let mut next = self.held[self.hot_from].1;
        while next < end {
            let max_bytes = index(1 + self.rng.below(MAX_READ));
            next = self.read(next, max_bytes).await?.next_offset.get();
        }
        Ok(())
    }

    /// A hot consumer reads from a batch of the recent data; the file
    /// system sees no read.
    async fn hot_read(&mut self) -> Result<(), Violation> {
        let batches = (self.held.len() - self.hot_reads_from) as u64;
        let at = self.hot_reads_from + index(self.rng.below(batches));
        let (_, base, last) = self.held[at];
        let from = base + self.rng.below(last - base + 1);
        let max_bytes = index(1 + self.rng.below(MAX_READ));
        let before = self.fs.stats().reads;
        self.read(from, max_bytes).await?;
        let reads = self.fs.stats().reads - before;
        self.tally.hot_reads += 1;
        if reads > 0 {
            self.tally.hot_file_reads += 1;
            return Err(violation(format!(
                "a read of recent data at offset {from} during the replay made {reads} file \
                 reads: {:?}",
                self.segments.stats()
            )));
        }
        Ok(())
    }

    /// Reads at `from` and checks the batches against what was written.
    async fn read(&mut self, from: u64, max_bytes: usize) -> Result<LogRead, Violation> {
        let mut out = Vec::new();
        self.steps += 1;
        let read = self
            .log
            .read(
                Offset::new(from),
                max_bytes,
                &mut out,
                &mut self.tail,
                &mut self.segments,
            )
            .await
            .map_err(|e: StorageError| violation(format!("a read at {from} failed: {e}")))?;
        self.trace.write_debug(&(from, max_bytes, read));
        if self.plant == ReplayPlant::FlipByte
            && let Some(byte) = out.last_mut()
        {
            *byte = !*byte;
        }
        let first = self.held.partition_point(|h| h.2 < from);
        let Some(batches) = self.held.get(first..first + read.count) else {
            return Err(violation(format!(
                "a read at {from} returned {} batches, past the end of the log",
                read.count
            )));
        };
        let want: Vec<u8> = batches.iter().flat_map(|h| h.0.iter().copied()).collect();
        let next = batches.last().map_or(from, |h| h.2 + 1);
        // One comparison of everything a read returns.
        let returned = (read.count > 0, &out, read.bytes, read.next_offset.get());
        if returned != (true, &want, want.len(), next) {
            return Err(violation(format!(
                "a read at {from} of up to {max_bytes} bytes returned {} batches, {} bytes, next \
                 offset {}, not the log's batches from the one holding it",
                read.count,
                out.len(),
                read.next_offset
            )));
        }
        Ok(read)
    }
}
