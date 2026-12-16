// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Producers retry batches whose answers were dropped, across crashes,
//! restarts and fenced instances, and no batch is written twice or left
//! out (issue #86).

use core::time::Duration;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::api::{ProducerEpoch, ProducerIdentity, Sequence};
use deras_proto::batch::{
    self, Attributes, BatchEncoder, BatchInfo, Decoded, EncodeError, Link, Record,
};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    FsyncPolicy, LogConfig, Partition, PartitionConfig, PartitionError, Produced, ProducerConfig,
    ProducerError, SegmentCache, SegmentCacheConfig, TailCache, snapshot_dir,
};

use super::{Outcome, Violation, index};
use crate::TraceHash;

const PARTITION: PartitionUid = PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_1d00_0086);
const DIR: &str = "partition";
const TERM: Term = Term::new(1);
/// Virtual time between two rounds of the run.
const TICK: Duration = Duration::from_millis(20);
/// Rounds in one run.
const ROUNDS: u64 = 600;
/// Batches a producer may have in flight to one partition, as the SDK.
const IN_FLIGHT: usize = 5;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerTally {
    /// Batches sent, retries included.
    pub sent: u64,
    /// Batches the partition appended.
    pub appended: u64,
    /// Retries answered with the offsets of the first write.
    pub duplicates: u64,
    /// Answers the network dropped.
    pub dropped: u64,
    /// Batches acknowledged to their producer.
    pub acked: u64,
    /// New producers refused because the partition was full of producers
    /// not yet idle long enough to forget.
    pub full: u64,
    /// Older instances of a producer fenced by a newer one.
    pub fenced: u64,
    /// Producers the partition forgot after they were idle too long.
    pub expired: u64,
    /// Idle producers the partition forgot to make room for new ones.
    pub evicted: u64,
    /// Crashes, torn or not.
    pub crashes: u64,
    /// Clean restarts.
    pub restarts: u64,
    /// Batches replayed from the log after a crash or a restart.
    pub replayed: u64,
}

/// The result of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: ProducerTally,
}

/// A flaw to plant in the run, to show that the scenario's checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProducerPlant {
    /// No flaw: the run of [`idempotent_producer`].
    Nothing,
    /// Retries go straight to the log, past the producer check.
    Bypass,
    /// Producers are forgotten after one round idle, while they still
    /// have batches in flight.
    ShortExpiry,
}

/// Runs the idempotent producer scenario for `seed`.
///
/// Producers come and go, each sending batches to one partition with up
/// to five in flight. The network drops answers, and a producer whose
/// answer is late sends every batch it has not heard back about again.
/// Some producers restart under the same identity at the next epoch while
/// the older instance sends one more batch. The partition crashes, at
/// times tearing what was not synced, and restarts cleanly. Few producers
/// fit in the partition's state, so new ones wait while it is full of
/// producers not idle long enough to forget.
///
/// - A retry is answered with the offsets its first write got, if that
///   write survived.
/// - No active producer is refused, except a fenced older instance and a
///   new producer while the partition is full.
/// - The partition never remembers more producers than its limit.
/// - At the end, each instance's batches in the log run from sequence 0
///   with no gap and no repeat, and every acknowledged batch is at the
///   offsets it was acknowledged with.
/// - The state the log alone rebuilds, as when every snapshot is lost,
///   agrees with the state the snapshots rebuild on every producer both
///   remember, and remembers every producer that could still be sending.
#[must_use]
pub fn idempotent_producer(seed: u64) -> ProducerOutcome {
    idempotent_producer_with(seed, ProducerPlant::Nothing)
}

/// Runs the scenario for `seed` with `plant` planted. With
/// [`ProducerPlant::Nothing`] it is [`idempotent_producer`]; with any other
/// flaw, the run fails.
#[must_use]
pub fn idempotent_producer_with(seed: u64, plant: ProducerPlant) -> ProducerOutcome {
    block_on(run(seed, plant))
}

/// A batch a producer sent and has not been acknowledged.
struct Sent {
    first: u32,
    records: u32,
    /// The batch as the producer sends it.
    bytes: Vec<u8>,
    /// The offsets of the first write the producer was told of, kept when
    /// the answer is dropped and cleared when a crash lost the write.
    written: Option<(u64, u64)>,
    /// An answer is on its way: it arrives once its write is durable.
    answered: bool,
}

/// One instance of a producer.
struct Instance {
    id: u64,
    epoch: u16,
    next: u32,
    in_flight: VecDeque<Sent>,
    /// Batches still to send before it stops.
    remaining: u32,
    /// Rounds until it sends every unanswered batch again.
    timeout: u32,
}

struct State {
    rng: SeededRng,
    plant: ProducerPlant,
    fs: MemFs,
    config: PartitionConfig,
    partition: Option<Partition<MemFs>>,
    tail: TailCache,
    segments: SegmentCache,
    now: Instant,
    live: Vec<Instance>,
    next_id: u64,
    /// Most producers sending at once.
    live_limit: usize,
    /// One in how many rounds a new producer comes.
    arrivals: u64,
    /// Every acknowledged batch: (id, epoch, first sequence) to offsets.
    acked: BTreeMap<(u64, u16, u32), (u64, u64)>,
    trace: TraceHash,
    steps: u64,
    tally: ProducerTally,
}

async fn run(seed: u64, plant: ProducerPlant) -> ProducerOutcome {
    let mut state = State::new(seed, plant);
    let result = state.run().await;
    ProducerOutcome {
        outcome: Outcome {
            seed,
            trace: state.trace,
            steps: state.steps,
            result,
        },
        tally: state.tally,
    }
}

fn log_config(rng: &mut SeededRng) -> LogConfig {
    let mut config = LogConfig::default();
    let block = if rng.chance(1, 2) { 512 } else { 4096 };
    config.segment.block_bytes = block;
    config.segment.write_buffer_bytes = block * 2;
    config.segment.preallocate_bytes = block * 4;
    config.segment.index_interval_bytes = 1024;
    config.segment.limits.max_batch_len = 4_096;
    // Small segments roll often, so snapshots are written along the way.
    config.segment.max_segment_bytes = [16 * 1024, 64 * 1024][index(rng.below(2))];
    config.segment_ms = 1 << 40;
    config.fsync = FsyncPolicy::PerBatch;
    config
}

/// A batch of `records` records from `producer`, starting at `first`.
fn encode(
    (id, epoch): (u64, u16),
    first: u32,
    records: u32,
    at_ms: i64,
) -> Result<Vec<u8>, EncodeError> {
    let value = [u8::try_from(first % 251).unwrap_or(0); 64];
    let list: Vec<Record<'_>> = (0..records)
        .map(|i| Record {
            attributes: 0,
            timestamp_delta: 0,
            offset_delta: i32::try_from(i).unwrap_or(0),
            key: None,
            value: Some(&value),
            headers: &[],
        })
        .collect();
    let info = BatchInfo {
        base_offset: Offset::ZERO,
        term: Term::ZERO,
        prev_link: Link::new(0),
        partition_uid: PARTITION,
        attributes: Attributes::default(),
        last_offset_delta: i32::try_from(records - 1).unwrap_or(0),
        base_timestamp: at_ms,
        max_timestamp: at_ms,
        // IDs, epochs and sequences here are small; the fallbacks are
        // never taken.
        producer_id: i64::try_from(id).unwrap_or(i64::MAX),
        producer_epoch: i16::try_from(epoch).unwrap_or(i16::MAX),
        base_sequence: i32::try_from(first).unwrap_or(i32::MAX),
    };
    let mut out = Vec::new();
    BatchEncoder::new().encode(&info, &list, &mut out)?;
    Ok(out)
}

fn violation(at: Instant, message: String) -> Violation {
    Violation { at, message }
}

/// What the partition remembers of each producer: its epoch, how long it
/// has been idle, and its batches.
type Remembered = BTreeMap<u64, (ProducerIdentity, Duration, Vec<(u32, u32, u64, u64)>)>;

fn remembered(partition: &Partition<MemFs>, now: Instant) -> Remembered {
    partition
        .producers()
        .entries(now)
        .map(|e| {
            let batches = e
                .batches
                .iter()
                .map(|b| {
                    (
                        b.first.get(),
                        b.last.get(),
                        b.base_offset.get(),
                        b.last_offset.get(),
                    )
                })
                .collect();
            (e.producer.id.get(), (e.producer, e.idle, batches))
        })
        .collect()
}

impl State {
    fn new(seed: u64, plant: ProducerPlant) -> Self {
        let mut rng = SeededRng::new(seed);
        let log = log_config(&mut rng);
        let max_producers = 2 + u32::try_from(rng.below(5)).unwrap_or(0);
        let (expiry_ms, evict_idle_ms) = match plant {
            ProducerPlant::ShortExpiry => (20, 0),
            // Below how long a producer with a batch in flight waits: the
            // run is long enough for producers that left to be forgotten.
            ProducerPlant::Nothing | ProducerPlant::Bypass => (1_500, 800),
        };
        // Half the seeds have one producer more than fits, so new ones
        // wait; the others few enough that idle ones expire.
        let max = index(u64::from(max_producers));
        let live_limit = if rng.chance(1, 2) {
            max + 1
        } else {
            max / 2 + 1
        };
        let arrivals = 4 + rng.below(30);
        let producers = ProducerConfig::DEFAULT
            .with_max_producers(max_producers)
            .with_idle_limits(expiry_ms, evict_idle_ms);
        let mut cache = SegmentCacheConfig::DEFAULT;
        cache.capacity_bytes = 64 * 4096;
        let segments = SegmentCache::new(cache)
            .unwrap_or_else(|e| unreachable!("a cache of 64 default blocks is valid: {e}"));
        Self {
            rng,
            plant,
            fs: MemFs::new(),
            config: PartitionConfig::new(log, producers),
            partition: None,
            tail: TailCache::new(1 << 16),
            segments,
            now: Instant::ZERO,
            live: Vec::new(),
            next_id: 1,
            live_limit,
            arrivals,
            acked: BTreeMap::new(),
            trace: TraceHash::new(),
            steps: 0,
            tally: ProducerTally::default(),
        }
    }

    fn fail(&self, message: String) -> Violation {
        violation(self.now, message)
    }

    fn wall_ms(&self) -> i64 {
        i64::try_from(self.now.as_nanos() / 1_000_000).unwrap_or(i64::MAX)
    }

    fn partition(&mut self) -> &mut Partition<MemFs> {
        self.partition
            .as_mut()
            .unwrap_or_else(|| unreachable!("the partition is open between rounds"))
    }

    async fn run(&mut self) -> Result<(), Violation> {
        self.create().await?;
        for _ in 0..ROUNDS {
            self.now = self.now.saturating_add(TICK);
            self.round().await?;
        }
        // Every producer still sending gets its last answers.
        for _ in 0..50 {
            self.now = self.now.saturating_add(TICK);
            self.commit().await?;
            self.answer(0)?;
            for i in 0..self.live.len() {
                self.retry(i, true).await?;
            }
            if self.live.iter().all(|p| p.in_flight.is_empty()) {
                break;
            }
        }
        self.finish().await
    }

    async fn create(&mut self) -> Result<(), Violation> {
        let fs = self.fs.clone();
        let setup = async {
            fs.create_dir(Path::new(DIR)).await?;
            fs.sync_dir(Path::new("")).await
        };
        setup
            .await
            .map_err(|e| self.fail(format!("create directory failed: {e}")))?;
        let partition = Partition::create(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            self.wall_ms(),
            &mut self.tail,
        )
        .await
        .map_err(|e| self.fail(format!("create failed: {e}")))?;
        self.partition = Some(partition);
        Ok(())
    }

    async fn round(&mut self) -> Result<(), Violation> {
        if self.live.len() < self.live_limit && self.rng.chance(1, self.arrivals) {
            let id = self.next_id;
            self.next_id += 1;
            let remaining = 3 + u32::try_from(self.rng.below(40)).unwrap_or(0);
            self.live.push(Instance {
                id,
                epoch: 0,
                next: 0,
                in_flight: VecDeque::new(),
                remaining,
                timeout: 0,
            });
        }
        for i in 0..self.live.len() {
            if self.rng.chance(2, 3) {
                self.send_next(i).await?;
            }
            self.retry(i, false).await?;
        }
        if self.rng.chance(1, 2) {
            self.commit().await?;
        }
        let drop_ppm = 150_000;
        self.answer(drop_ppm)?;
        if self.rng.chance(1, 40) {
            self.fence().await?;
        }
        // Producers done with every batch leave, and go idle.
        self.live
            .retain(|p| p.remaining > 0 || !p.in_flight.is_empty());
        let count = self.partition().producers().len();
        let max = index(u64::from(self.config.producers.max_producers));
        if count > max {
            return Err(self.fail(format!(
                "the partition remembers {count} producers, more than its limit of {max}"
            )));
        }
        if self.rng.chance(1, 60) {
            let now = self.now;
            self.partition().expire(now);
        }
        if self.rng.chance(1, 50) {
            self.crash().await?;
        } else if self.rng.chance(1, 80) {
            self.restart().await?;
        }
        Ok(())
    }

    /// Sends the producer's next batch, if it has one and room for it.
    async fn send_next(&mut self, i: usize) -> Result<(), Violation> {
        let p = &self.live[i];
        // A batch not written yet, because the partition refused it or a
        // crash took it, goes again before anything after it: the next
        // batch would not follow on.
        let unwritten = p.in_flight.iter().any(|s| s.written.is_none());
        if p.remaining == 0 || p.in_flight.len() >= IN_FLIGHT || unwritten {
            return Ok(());
        }
        let records = 1 + u32::try_from(self.rng.below(4)).unwrap_or(0);
        let (id, epoch, first) = (p.id, p.epoch, p.next);
        let bytes = encode((id, epoch), first, records, self.wall_ms())
            .map_err(|e| self.fail(format!("encode failed: {e}")))?;
        let p = &mut self.live[i];
        p.next += records;
        p.remaining -= 1;
        p.in_flight.push_back(Sent {
            first,
            records,
            bytes,
            written: None,
            answered: false,
        });
        let at = p.in_flight.len() - 1;
        if p.in_flight.len() == 1 {
            p.timeout = 3;
        }
        self.send(i, at, false).await.map(|_| ())
    }

    /// Sends every batch the producer has not heard back about again, once
    /// its wait for an answer runs out, or now if `now`.
    async fn retry(&mut self, i: usize, now: bool) -> Result<(), Violation> {
        let p = &mut self.live[i];
        if p.in_flight.is_empty() {
            return Ok(());
        }
        if !now && p.timeout > 0 {
            p.timeout -= 1;
            return Ok(());
        }
        p.timeout = 3;
        for at in 0..p.in_flight.len() {
            // In order, and no further than a refusal: the batches after
            // it would not follow on.
            if !self.live[i].in_flight[at].answered && !self.send(i, at, true).await? {
                break;
            }
        }
        Ok(())
    }

    /// Sends batch `at` of producer `i` to the partition, and checks the
    /// answer. Returns whether the partition took it.
    async fn send(&mut self, i: usize, at: usize, retry: bool) -> Result<bool, Violation> {
        self.steps += 1;
        self.tally.sent += 1;
        let (id, epoch) = (self.live[i].id, self.live[i].epoch);
        let sent = &self.live[i].in_flight[at];
        let (first, records) = (sent.first, sent.records);
        let mut bytes = sent.bytes.clone();
        let (now, wall_ms) = (self.now, self.wall_ms());
        let bypass = retry && self.plant == ProducerPlant::Bypass;
        let mut tail = core::mem::replace(&mut self.tail, TailCache::new(0));
        let partition = self.partition();
        let result = if bypass {
            partition
                .log_mut()
                .append(&mut bytes, TERM, wall_ms, &mut tail)
                .await
                .map(Produced::Appended)
                .map_err(PartitionError::from)
        } else {
            partition
                .append(&mut bytes, TERM, wall_ms, now, &mut tail)
                .await
        };
        self.tail = tail;
        self.trace
            .write_debug(&(id, epoch, first, records, &result));
        let what = format!("producer {id} epoch {epoch} sequence {first}");
        let offsets = match result {
            Ok(Produced::Appended(appended)) => {
                self.tally.appended += 1;
                (appended.base_offset.get(), appended.last_offset.get())
            }
            Ok(Produced::Duplicate(written)) => {
                self.tally.duplicates += 1;
                (written.base_offset.get(), written.last_offset.get())
            }
            Ok(other) => return Err(self.fail(format!("{what}: an unknown answer {other:?}"))),
            Err(PartitionError::Producer(ProducerError::Full { .. })) => {
                // Throttled: it waits longer and sends again.
                self.tally.full += 1;
                self.live[i].timeout = 10;
                return Ok(false);
            }
            Err(e) => return Err(self.fail(format!("{what} was refused: {e}"))),
        };
        let sent = &mut self.live[i].in_flight[at];
        if let Some(written) = sent.written
            && written != offsets
        {
            return Err(self.fail(format!(
                "{what} was first written at {written:?}, and its retry answered {offsets:?}"
            )));
        }
        if records != u32::try_from(offsets.1 - offsets.0 + 1).unwrap_or(0) {
            return Err(self.fail(format!("{what}: {records} records at {offsets:?}")));
        }
        sent.written = Some(offsets);
        sent.answered = true;
        Ok(true)
    }

    async fn commit(&mut self) -> Result<(), Violation> {
        let now = self.now;
        self.partition()
            .log_mut()
            .commit(now)
            .await
            .map(|_| ())
            .map_err(|e| violation(now, format!("commit failed: {e}")))
    }

    /// Delivers, in order, the answers whose writes are durable; the
    /// network drops each with `drop_ppm` in a million.
    fn answer(&mut self, drop_ppm: u64) -> Result<(), Violation> {
        let committed = self.partition().log().committed_offset().get();
        for i in 0..self.live.len() {
            while let Some(sent) = self.live[i].in_flight.front_mut() {
                let Some((base, last)) = sent.written.filter(|_| sent.answered) else {
                    break;
                };
                if last >= committed {
                    break;
                }
                if self.rng.chance(drop_ppm, 1_000_000) {
                    sent.answered = false;
                    self.tally.dropped += 1;
                    break;
                }
                let first = sent.first;
                let p = &mut self.live[i];
                p.in_flight.pop_front();
                p.timeout = 3;
                self.tally.acked += 1;
                if self
                    .acked
                    .insert((p.id, p.epoch, first), (base, last))
                    .is_some()
                {
                    return Err(violation(
                        self.now,
                        format!("producer {} acknowledged sequence {first} twice", p.id),
                    ));
                }
            }
        }
        Ok(())
    }

    /// A producer restarts at the next epoch; its older instance sends one
    /// more batch and is fenced.
    async fn fence(&mut self) -> Result<(), Violation> {
        let started: Vec<usize> = (0..self.live.len())
            .filter(|&i| {
                self.live[i]
                    .in_flight
                    .front()
                    .is_none_or(|s| s.first > 0 || s.answered)
            })
            .filter(|&i| self.live[i].next > 0)
            .collect();
        if started.is_empty() {
            return Ok(());
        }
        let i = started[index(self.rng.below(started.len() as u64))];
        let old = &self.live[i];
        let (id, epoch, next) = (old.id, old.epoch, old.next);
        if epoch == ProducerEpoch::MAX.get() {
            return Ok(());
        }
        let p = &mut self.live[i];
        p.epoch += 1;
        p.next = 0;
        p.in_flight.clear();
        p.remaining = p.remaining.max(1);
        self.send_next(i).await?;
        if !self.live[i].in_flight.front().is_some_and(|s| s.answered) {
            // The partition was full; the new instance sends again later.
            return Ok(());
        }
        let mut zombie = encode((id, epoch), next, 1, self.wall_ms())
            .map_err(|e| self.fail(format!("encode failed: {e}")))?;
        let (now, wall_ms) = (self.now, self.wall_ms());
        let mut tail = core::mem::replace(&mut self.tail, TailCache::new(0));
        let result = self
            .partition()
            .append(&mut zombie, TERM, wall_ms, now, &mut tail)
            .await;
        self.tail = tail;
        self.steps += 1;
        self.trace.write_debug(&(id, epoch, next, &result));
        match result {
            Err(PartitionError::Producer(ProducerError::Fenced { .. })) => {
                self.tally.fenced += 1;
                Ok(())
            }
            other => Err(self.fail(format!(
                "producer {id}'s instance at epoch {epoch} was not fenced by epoch {}: {other:?}",
                epoch + 1
            ))),
        }
    }

    /// Loses power, at times tearing what was not synced, and opens the
    /// partition again.
    /// Counts what the partition forgot, before it goes away.
    fn harvest(&mut self) {
        let stats = self.partition().producers().stats();
        self.tally.expired += stats.expired;
        self.tally.evicted += stats.evicted;
    }

    async fn crash(&mut self) -> Result<(), Violation> {
        self.tally.crashes += 1;
        self.harvest();
        self.partition = None;
        if self.rng.chance(1, 2) {
            let mut keep = SeededRng::new(self.rng.below(u64::MAX));
            self.fs.crash_with(512, || keep.chance(1, 2));
        } else {
            self.fs.crash();
        }
        self.open().await
    }

    async fn restart(&mut self) -> Result<(), Violation> {
        self.tally.restarts += 1;
        self.harvest();
        let now = self.now;
        let partition = self
            .partition
            .take()
            .unwrap_or_else(|| unreachable!("the partition is open between rounds"));
        partition
            .close(now, &mut self.tail)
            .await
            .map_err(|e| violation(now, format!("close failed: {e}")))?;
        self.open().await?;
        Ok(())
    }

    async fn open(&mut self) -> Result<(), Violation> {
        let (partition, recovery) = Partition::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            self.wall_ms(),
            self.now,
            &mut self.tail,
            &mut self.segments,
        )
        .await
        .map_err(|e| self.fail(format!("open failed: {e}")))?;
        self.tally.replayed += recovery.batches_replayed;
        self.trace.write_debug(&recovery);
        let next = partition.log().next_offset().get();
        self.partition = Some(partition);
        // Writes the crash took are written again by the retries.
        for p in &mut self.live {
            for sent in &mut p.in_flight {
                if sent.written.is_some_and(|(_, last)| last >= next) {
                    sent.written = None;
                    sent.answered = false;
                }
            }
        }
        Ok(())
    }

    /// Stops cleanly, crashes, and checks the log and the state.
    async fn finish(&mut self) -> Result<(), Violation> {
        self.restart().await?;
        let now = self.now;
        let from_snapshot = remembered(self.partition(), now);
        self.partition = None;
        self.fs.crash();
        // The same state from the log alone.
        let dir = snapshot_dir(Path::new(DIR));
        let names = self
            .fs
            .list(&dir)
            .await
            .map_err(|e| self.fail(format!("list snapshots failed: {e}")))?;
        for name in names {
            self.fs
                .remove(&dir.join(name))
                .await
                .map_err(|e| self.fail(format!("remove snapshot failed: {e}")))?;
        }
        self.open().await?;
        let from_log = remembered(self.partition(), now);
        // The log alone knows nothing of time: it may bring back producers
        // that expired. But what both remember agrees, and every producer
        // that could still be sending is remembered.
        let recent = Duration::from_millis(self.config.producers.evict_idle_ms);
        for (id, (producer, idle, batches)) in &from_snapshot {
            match from_log.get(id) {
                Some((p, _, b)) if (p, b) == (producer, batches) => {}
                None if *idle >= recent => {}
                other => {
                    return Err(self.fail(format!(
                        "the snapshots rebuild producer {id} as {:?}, the log alone as {other:?}",
                        (producer, batches)
                    )));
                }
            }
        }
        self.check_log().await
    }

    /// Each instance's batches run from 0 with no gap or repeat, and every
    /// acknowledged batch is where it was acknowledged.
    async fn check_log(&mut self) -> Result<(), Violation> {
        let limits = self.config.log.segment.limits;
        let mut next_seq: BTreeMap<(u64, u16), u32> = BTreeMap::new();
        let mut found = BTreeMap::new();
        let mut from = Offset::ZERO;
        let mut buf = Vec::new();
        let partition = self
            .partition
            .as_mut()
            .unwrap_or_else(|| unreachable!("the partition is open after the restart"));
        let end = partition.log().committed_offset();
        let now = self.now;
        // A segment at a time.
        let read_bytes =
            usize::try_from(self.config.log.segment.max_segment_bytes).unwrap_or(usize::MAX);
        while from < end {
            buf.clear();
            let read = partition
                .log_mut()
                .read(
                    from,
                    read_bytes,
                    &mut buf,
                    &mut self.tail,
                    &mut self.segments,
                )
                .await
                .map_err(|e| violation(now, format!("a read at {from} failed: {e}")))?;
            let mut rest = buf.as_slice();
            while !rest.is_empty() {
                let Ok(Decoded::Batch(view, len)) = batch::decode(rest, PARTITION, &limits) else {
                    return Err(violation(
                        now,
                        format!("the log holds a bad batch near {from}"),
                    ));
                };
                let producer = batch::producer_of(&rest[..len])
                    .ok()
                    .flatten()
                    .ok_or_else(|| violation(now, "a batch has no producer".to_owned()))?;
                let key = (producer.producer.id.get(), producer.producer.epoch.get());
                let expected = next_seq.entry(key).or_insert(0);
                if producer.first != Sequence::new(*expected).unwrap_or(Sequence::ZERO) {
                    return Err(violation(
                        now,
                        format!(
                            "producer {key:?} wrote {} after sequence {expected}: a gap or a repeat",
                            producer.first
                        ),
                    ));
                }
                *expected = producer.last.get() + 1;
                let base = view.base_offset().get();
                let last = base + u64::from(view.last_offset_delta().unsigned_abs());
                found.insert((key.0, key.1, producer.first.get()), (base, last));
                rest = &rest[len..];
            }
            from = read.next_offset;
        }
        for (key, offsets) in &self.acked {
            if found.get(key) != Some(offsets) {
                return Err(violation(
                    now,
                    format!(
                        "batch {key:?} was acknowledged at {offsets:?} and the log has {:?}",
                        found.get(key)
                    ),
                ));
            }
        }
        self.trace.write_debug(&found);
        Ok(())
    }
}
