// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One partition log on a data disk that fills up and empties again
//! (issue #81).

use core::time::Duration;
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::{Offset, Term};
use deras_storage::{
    FsyncPolicy, FullCause, LogConfig, PartitionLog, PendingAppends, SpaceConfig, SpaceEvent,
    SpaceGuard, StorageError, TailCache,
};

use super::partition_log::{PARTITION, config, encode};
use super::{Outcome, Violation, index, nanos};
use crate::TraceHash;

const DIR: &str = "partition";
const TERM: Term = Term::new(1);
/// Producers, consumers and the disk's changes come during the first three
/// seconds.
const RUN: Duration = Duration::from_secs(3);
/// After the run, space returns and producers go on this long.
const SETTLE: Duration = Duration::from_millis(500);
/// Producers during the settle time, every one of which must be appended.
const SETTLE_PRODUCERS: u64 = 20;
/// Upper bound on loop rounds; a run needs far fewer.
const MAX_ROUNDS: usize = 100_000;
/// Timestamp of the first record produced.
const FIRST_RECORD_MS: i64 = 1_000;
/// Bytes each read asks for when the whole log is read back.
const READ_BACK: usize = 65_536;
/// Most bytes one consumer read asks for.
const MAX_READ: u64 = 16 * 1024;

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiskTally {
    /// Batches appended, including those later discarded or lost in a crash.
    pub appends: u64,
    /// Produces the guard refused because free space was under the reserve.
    pub refused_by_guard: u64,
    /// Writes the file system refused for lack of space.
    pub refused_by_disk: u64,
    /// Batches the log discarded after the file system refused a write.
    pub discarded: u64,
    /// Times writes stopped.
    pub times_full: u64,
    /// Times writes resumed.
    pub resumes: u64,
    /// Consumer reads, every one answered.
    pub reads: u64,
    /// Crashes, all on a disk that was full or close to it.
    pub crashes: u64,
}

/// The result of one disk-full run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiskOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: DiskTally,
}

/// A bug to plant in a disk-full run, to show that the scenario's checks
/// catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DiskPlant {
    /// No bug: the run of [`disk_full`].
    Nothing,
    /// Batches the log discarded are taken as still there.
    KeepDiscarded,
    /// Producers of discarded batches are told their batch is written.
    AnswerDiscarded,
    /// Free space is never read again once the disk is full, so writes
    /// never resume.
    NeverResume,
    /// The first write the file system refuses breaks the log: its next
    /// sync fails.
    BreakOnFull,
}

/// Runs the disk-full scenario for `seed`.
///
/// The log's settings, the disk's size, the reserve and how often free
/// space is read are drawn from the seed. Producers arrive faster than the
/// disk has room for; a shard loop asks a [`SpaceGuard`] before each
/// append and commits in rounds. Now and then something else on the disk
/// takes all but a few blocks, so the file system itself refuses a write in
/// the middle of a batch, a buffer, a seal or a new segment; now and then
/// retention frees space; now and then the process crashes.
///
/// - A produce on a full disk fails with a retryable error that names the
///   disk; no other error happens without a crash, and the log never
///   breaks.
/// - When the file system refuses a write, the log discards only batches
///   nobody was told are written, and ends on a batch boundary.
/// - Every consumer read succeeds and returns the model's batches, full
///   disk or not.
/// - After a crash, the log holds every synced batch, under `per-batch`
///   every acknowledged one, and no discarded one.
/// - Once space returns, writes resume: every producer of the settle time
///   is appended.
/// - At the end, after a clean close and a crash, the log holds exactly the
///   acknowledged batches.
#[must_use]
pub fn disk_full(seed: u64) -> DiskOutcome {
    disk_full_with(seed, DiskPlant::Nothing)
}

/// Runs the disk-full scenario for `seed` with `plant` planted. With
/// [`DiskPlant::Nothing`] it is [`disk_full`]; with any other bug, a run
/// that meets the bug fails.
#[must_use]
pub fn disk_full_with(seed: u64, plant: DiskPlant) -> DiskOutcome {
    block_on(run(seed, plant))
}

/// A batch the model holds.
#[derive(Debug)]
struct Held {
    bytes: Vec<u8>,
    base: u64,
    last: u64,
}

#[derive(Clone, Copy, Debug)]
enum Event {
    /// A producer; `settle` marks those after space returned for good.
    Produce {
        records: usize,
        value_len: usize,
        settle: bool,
    },
    Read,
    /// Something else on the disk takes all but `left` bytes.
    Squeeze {
        left: u64,
    },
    /// Retention frees `bytes`.
    Free {
        bytes: u64,
    },
    Crash,
}

struct State {
    rng: SeededRng,
    fs: MemFs,
    cache: TailCache,
    config: LogConfig,
    guard: SpaceGuard,
    /// The disk's size now; `None` once space returned for good.
    capacity: Option<u64>,
    log: Option<PartitionLog<MemFs>>,
    held: Vec<Held>,
    /// Model indexes of appended batches whose producers wait for a commit.
    pending: PendingAppends<usize>,
    /// Batches whose producers were told they are written.
    acked: usize,
    now: Instant,
    trace: TraceHash,
    steps: u64,
    tally: DiskTally,
    next_record_ms: i64,
    /// Whether space returned for good.
    settling: bool,
    /// Batches of the settle-time producers appended.
    settled: u64,
    plant: DiskPlant,
}

async fn run(seed: u64, plant: DiskPlant) -> DiskOutcome {
    let mut rng = SeededRng::new(seed);
    let config = config(&mut rng);
    let mut space = SpaceConfig::default();
    space.reserve_percent = [0, 1, 5, 10][index(rng.below(4))];
    space.check_interval = Duration::from_millis(1 + rng.below(100));
    let capacity = 16 * 1024 + rng.below(256 * 1024);
    let events = events(&mut rng, config.segment.block_bytes);
    let guard = SpaceGuard::new(Path::new(DIR), space);
    let mut state = State {
        rng,
        fs: MemFs::new(),
        cache: TailCache::new(64 * 1024),
        config,
        // The reserve drawn is in range, so the guard is built.
        guard: match guard {
            Ok(guard) => guard,
            Err(e) => unreachable!("a reserve of {}% is valid: {e}", space.reserve_percent),
        },
        capacity: Some(capacity),
        log: None,
        held: Vec::new(),
        pending: PendingAppends::new(64),
        acked: 0,
        now: Instant::ZERO,
        trace: TraceHash::new(),
        steps: 0,
        tally: DiskTally::default(),
        next_record_ms: FIRST_RECORD_MS,
        settling: false,
        settled: 0,
        plant,
    };
    state
        .trace
        .write_debug(&(config.fsync, config.segment, space, capacity));
    state.fs.set_capacity(Some(capacity));
    let result = state.drive(&events).await;
    DiskOutcome {
        outcome: Outcome {
            seed,
            trace: state.trace,
            steps: state.steps,
            result,
        },
        tally: state.tally,
    }
}

fn events(rng: &mut SeededRng, block: u32) -> Vec<(Instant, Event)> {
    let run = nanos(RUN);
    let mut events = Vec::new();
    for _ in 0..300 + rng.below(500) {
        let records = index(1 + rng.below(8));
        let value_len = index(rng.below(600));
        events.push((
            Instant::from_nanos(rng.below(run)),
            Event::Produce {
                records,
                value_len,
                settle: false,
            },
        ));
    }
    for _ in 0..20 + rng.below(60) {
        events.push((Instant::from_nanos(rng.below(run)), Event::Read));
    }
    for _ in 0..rng.below(6) {
        let left = rng.below(3 * u64::from(block));
        events.push((Instant::from_nanos(rng.below(run)), Event::Squeeze { left }));
    }
    for _ in 0..rng.below(6) {
        let bytes = 4 * 1024 + rng.below(64 * 1024);
        events.push((Instant::from_nanos(rng.below(run)), Event::Free { bytes }));
    }
    for _ in 0..rng.below(3) {
        events.push((Instant::from_nanos(rng.below(run)), Event::Crash));
    }
    // Space returns for good; the producers after it must all get in.
    let settle = nanos(SETTLE);
    for i in 0..SETTLE_PRODUCERS {
        let at = run + settle * (i + 1) / (SETTLE_PRODUCERS + 1);
        events.push((
            Instant::from_nanos(at),
            Event::Produce {
                records: 1 + index(i % 4),
                value_len: index(rng.below(600)),
                settle: true,
            },
        ));
    }
    // A stable sort keeps the drawing order for equal times.
    events.sort_by_key(|&(at, _)| at);
    events
}

/// Whether `out` is exactly `batches`, one after another. Compares whole
/// slices: a byte at a time is too slow for every read of every seed.
fn same_bytes(batches: &[Held], out: &[u8]) -> bool {
    let mut rest = out;
    for held in batches {
        match rest.split_at_checked(held.bytes.len()) {
            Some((batch, after)) if batch == held.bytes.as_slice() => rest = after,
            _ => return false,
        }
    }
    rest.is_empty()
}

impl State {
    fn violation(&self, message: String) -> Violation {
        Violation {
            at: self.now,
            message,
        }
    }

    fn planted(&self, plant: DiskPlant) -> bool {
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
        let made = async {
            self.fs.create_dir(Path::new(DIR)).await?;
            self.fs.sync_dir(Path::new("")).await
        };
        made.await
            .map_err(|e| self.violation(format!("create directory failed: {e}")))?;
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
        let run_end = Instant::from_nanos(nanos(RUN));
        let mut next = 0;
        for _ in 0..MAX_ROUNDS {
            if !self.settling && self.now >= run_end {
                self.settle();
            }
            let mut appended = false;
            while let Some(&(at, event)) = events.get(next) {
                if at > self.now {
                    break;
                }
                next += 1;
                self.steps += 1;
                self.trace.write_debug(&(at, event));
                appended |= self.step(event).await?;
            }
            if self.log()?.is_poisoned() {
                return Err(self.violation("a full disk broke the log".into()));
            }
            let sync_due = self.log()?.sync_due().is_some_and(|due| due <= self.now);
            if appended || !self.pending.is_empty() || sync_due {
                self.commit().await?;
                continue;
            }
            let due = self.log()?.sync_due();
            let wake = match (events.get(next).map(|e| e.0), due) {
                (Some(at), Some(due)) => at.min(due),
                (Some(at), None) => at,
                (None, Some(due)) => due,
                (None, None) => return self.finish().await,
            };
            self.now = self
                .now
                .max(wake)
                .max(self.now.saturating_add(Duration::from_micros(1)));
        }
        Err(self.violation(format!("did not finish in {MAX_ROUNDS} rounds")))
    }

    /// Handles one event. Returns whether a batch was appended.
    async fn step(&mut self, event: Event) -> Result<bool, Violation> {
        match event {
            Event::Produce {
                records,
                value_len,
                settle,
            } => return self.produce(records, value_len, settle).await,
            Event::Read => self.read().await?,
            Event::Squeeze { left } => {
                if !self.settling {
                    let squeezed = self.fs.used_bytes().saturating_add(left);
                    self.capacity = Some(squeezed);
                    self.fs.set_capacity(self.capacity);
                }
            }
            Event::Free { bytes } => {
                if let Some(capacity) = self.capacity {
                    self.capacity = Some(capacity.saturating_add(bytes));
                    self.fs.set_capacity(self.capacity);
                }
            }
            Event::Crash => self.crash().await?,
        }
        Ok(false)
    }

    /// Space returns for good.
    fn settle(&mut self) {
        self.settling = true;
        self.capacity = None;
        self.fs.set_capacity(None);
        self.trace.write_debug(&"settle");
    }

    /// Reads free space when the guard asks for it.
    async fn measure(&mut self) -> Result<(), Violation> {
        if !self.guard.measure_due(self.now) {
            return Ok(());
        }
        if self.planted(DiskPlant::NeverResume) && self.guard.is_full() {
            return Ok(());
        }
        let event = self
            .guard
            .check(&self.fs, self.now)
            .await
            .map_err(|e| self.violation(format!("reading free space failed: {e}")))?;
        if let Some(event) = event {
            self.saw(&event)?;
        }
        Ok(())
    }

    /// Checks a change in whether writes are admitted.
    fn saw(&mut self, event: &SpaceEvent) -> Result<(), Violation> {
        self.trace.write_debug(&event.to_string());
        let gauges = self.guard.gauges();
        match event {
            SpaceEvent::Full(full) => {
                self.tally.times_full += 1;
                if let FullCause::Reserve {
                    available_bytes, ..
                } = full.cause
                    && available_bytes >= gauges.reserve_bytes
                {
                    return Err(self.violation(format!(
                        "writes stopped with {available_bytes} bytes free, not under the reserve \
                         of {}",
                        gauges.reserve_bytes
                    )));
                }
            }
            SpaceEvent::Resumed {
                available_bytes, ..
            } => {
                self.tally.resumes += 1;
                if *available_bytes < gauges.reserve_bytes {
                    return Err(self.violation(format!(
                        "writes resumed with {available_bytes} bytes free, under the reserve of {}",
                        gauges.reserve_bytes
                    )));
                }
            }
            _ => {}
        }
        if gauges.full != matches!(event, SpaceEvent::Full(_)) {
            return Err(self.violation(format!("the gauges disagree with the event: {event}")));
        }
        Ok(())
    }

    /// Appends one producer's batch, unless the disk is full. Returns
    /// whether it was appended.
    async fn produce(
        &mut self,
        records: usize,
        value_len: usize,
        settle: bool,
    ) -> Result<bool, Violation> {
        if self.pending.is_full() {
            // The shard pushes back on producers until the next commit.
            return Ok(false);
        }
        let first_ms = self.next_record_ms;
        self.next_record_ms += i64::try_from(records).unwrap_or(0);
        let mut bytes = encode(records, value_len, first_ms)
            .map_err(|e| self.violation(format!("encoding a batch failed: {e}")))?;
        self.measure().await?;
        if let Err(full) = self.guard.admit(bytes.len() as u64) {
            // The producer's answer: a retryable error naming the disk.
            self.trace.write_debug(&full.to_string());
            if &*full.path != Path::new(DIR) {
                return Err(self.violation(format!("a refusal names another disk: {full}")));
            }
            self.tally.refused_by_guard += 1;
            if settle {
                return Err(
                    self.violation(format!("writes did not resume once space returned: {full}"))
                );
            }
            return Ok(false);
        }
        let wall_ms = self.wall_ms();
        let Some(log) = self.log.as_mut() else {
            return Err(self.violation("the log is not open".into()));
        };
        match log.append(&mut bytes, TERM, wall_ms, &mut self.cache).await {
            Ok(appended) => {
                let base = self.next_offset();
                let last = base + records as u64 - 1;
                if (appended.base_offset, appended.last_offset)
                    != (Offset::new(base), Offset::new(last))
                {
                    return Err(self.violation(format!(
                        "append got offsets {}..={}, expected {base}..={last}",
                        appended.base_offset, appended.last_offset
                    )));
                }
                self.trace.write_debug(&appended);
                self.held.push(Held { bytes, base, last });
                self.tally.appends += 1;
                self.settled += u64::from(settle);
                let waiter = self.held.len() - 1;
                if self.pending.push(appended.last_offset, waiter).is_err() {
                    return Err(self.violation("the waiter queue refused a waiter".into()));
                }
                Ok(true)
            }
            Err(e) => {
                if self.settling {
                    return Err(self.violation(format!("a write failed after space returned: {e}")));
                }
                self.refused(e).await?;
                Ok(false)
            }
        }
    }

    /// The file system refused a write: the error is retryable, names the
    /// disk, and the log discarded only batches nobody was told are
    /// written.
    async fn refused(&mut self, error: StorageError) -> Result<(), Violation> {
        self.trace.write_debug(&error.to_string());
        let StorageError::DiskFull {
            full,
            discarded_from,
        } = &error
        else {
            return Err(self.violation(format!("a write failed with no fault: {error}")));
        };
        if !error.is_retryable()
            || &*full.path != Path::new(DIR)
            || full.cause != FullCause::NoSpace
        {
            return Err(self.violation(format!("a full disk gave the wrong error: {error}")));
        }
        self.tally.refused_by_disk += 1;
        let newly_full = self.guard.no_space();
        if let Some(event) = &newly_full {
            self.saw(event)?;
        }
        if self.planted(DiskPlant::BreakOnFull) {
            self.fs.faults().fail_next_sync(std::io::ErrorKind::Other);
        }
        let next = self.log()?.next_offset().get();
        if let Some(from) = *discarded_from {
            let from = from.get();
            let keep = self.held.iter().take_while(|h| h.base < from).count();
            if keep < self.acked || self.held.get(keep).map(|h| h.base) != Some(from) {
                return Err(self.violation(format!(
                    "the log discarded batches from offset {from}, which is not the start of a \
                     batch nobody was told is written"
                )));
            }
            let mut answered = 0;
            while self.pending.pop_discarded(Offset::new(from)).is_some() {
                answered += 1;
            }
            self.tally.discarded += (self.held.len() - keep) as u64;
            if self.planted(DiskPlant::AnswerDiscarded) {
                self.acked += answered;
            }
            if !self.planted(DiskPlant::KeepDiscarded) {
                self.held.truncate(keep);
            }
        }
        if next != self.next_offset() {
            return Err(self.violation(format!(
                "after a refused write the log ends at {next}, the model at {}",
                self.next_offset()
            )));
        }
        // Consumers read on: the whole log when writes just stopped, one
        // read at a time while they stay stopped.
        if newly_full.is_some() {
            self.read_back().await
        } else {
            self.read().await
        }
    }

    async fn commit(&mut self) -> Result<(), Violation> {
        self.measure().await?;
        let now = self.now;
        let result = self.log()?.commit(now).await;
        let committed = match result {
            Ok(committed) => committed,
            Err(e) => return self.refused(e).await,
        };
        self.trace.write_debug(&committed);
        while let Some(waiter) = self.pending.pop_committed(committed) {
            if waiter != self.acked {
                return Err(self.violation(format!(
                    "batch {waiter} was acknowledged before batch {}",
                    self.acked
                )));
            }
            self.acked += 1;
        }
        self.now = self.now.saturating_add(Duration::from_micros(200));
        Ok(())
    }

    /// A consumer reads from a random committed offset.
    async fn read(&mut self) -> Result<(), Violation> {
        let committed = self.log()?.committed_offset().get();
        let from = self.rng.below(committed + 1);
        let max_bytes = index(1 + self.rng.below(MAX_READ));
        let mut out = Vec::new();
        self.read_at(from, max_bytes, &mut out).await.map(drop)
    }

    /// Reads at `from` and checks the answer against the model. Returns the
    /// next offset to read.
    async fn read_at(
        &mut self,
        from: u64,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<u64, Violation> {
        let committed = self.log()?.committed_offset().get();
        let start = out.len();
        let Some(log) = self.log.as_mut() else {
            return Err(self.violation("the log is not open".into()));
        };
        let read = log
            .read(Offset::new(from), max_bytes, out, &mut self.cache)
            .await
            .map_err(|e| Violation {
                at: self.now,
                message: format!("a read at {from} failed: {e}"),
            })?;
        self.tally.reads += 1;
        self.trace.write_debug(&read);
        if from == committed {
            return if read.count == 0 {
                Ok(from)
            } else {
                Err(self.violation(format!(
                    "a read at the committed offset {from} returned data"
                )))
            };
        }
        let first = self
            .held
            .iter()
            .position(|h| h.base <= from && from <= h.last);
        let returned = first.map_or(&[][..], |first| {
            self.held.get(first..first + read.count).unwrap_or(&[])
        });
        let same = same_bytes(returned, out.get(start..).unwrap_or(&[]));
        let written = returned.iter().all(|h| h.last < committed);
        if read.count == 0 || returned.len() != read.count || !same || !written {
            return Err(self.violation(format!(
                "a read at {from} returned {read:?}, which the model does not hold"
            )));
        }
        Ok(read.next_offset.get())
    }

    /// Reads every committed batch from the start.
    async fn read_back(&mut self) -> Result<(), Violation> {
        let committed = self.log()?.committed_offset().get();
        let mut out = Vec::new();
        let mut from = 0;
        for _ in 0..=self.held.len() {
            if from >= committed {
                return Ok(());
            }
            from = self.read_at(from, READ_BACK, &mut out).await?;
        }
        Err(self.violation("reading back never reached the committed offset".into()))
    }

    /// Crashes and checks what the log kept: every acknowledged batch, and
    /// nothing the model does not hold.
    async fn crash(&mut self) -> Result<(), Violation> {
        self.tally.crashes += 1;
        let durable = self.log()?.durable_offset().get();
        drop(self.log.take());
        // Producers still waiting learn their batches may be lost.
        let lost = self.pending.drain().count();
        self.trace.write_debug(&lost);
        if self.rng.chance(1, 2) {
            let block = index(u64::from(self.config.segment.block_bytes));
            let rng = &mut self.rng;
            self.fs.crash_with(block, || rng.chance(1, 2));
        } else {
            self.fs.crash();
        }
        let wall_ms = self.wall_ms();
        let (log, recovery) = PartitionLog::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            wall_ms,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("recovery on a full disk failed: {e}")))?;
        self.trace.write_debug(&recovery);
        self.log = Some(log);
        let next = self.log()?.next_offset().get();
        let keep = self.held.iter().take_while(|h| h.last < next).count();
        let boundary = keep
            .checked_sub(1)
            .and_then(|i| self.held.get(i))
            .map_or(0, |h| h.last + 1);
        // Under `per-batch` an acknowledged batch is synced; under the
        // other policies only what was synced survives for sure.
        let per_batch = self.config.fsync == FsyncPolicy::PerBatch;
        if boundary != next || next < durable || (per_batch && keep < self.acked) {
            return Err(self.violation(format!(
                "recovery ended at offset {next} with {keep} batches, but offsets below \
                 {durable} were synced and {} batches acknowledged",
                self.acked
            )));
        }
        self.held.truncate(keep);
        self.acked = keep;
        self.read_back().await
    }

    /// Closes cleanly, crashes, and checks that the log holds exactly the
    /// acknowledged batches.
    async fn finish(&mut self) -> Result<(), Violation> {
        let writes = self.tally.appends;
        if self.settled != SETTLE_PRODUCERS {
            return Err(self.violation(format!(
                "writes did not resume once space returned: {} of {SETTLE_PRODUCERS} producers \
                 got in",
                self.settled
            )));
        }
        if self.acked != self.held.len() {
            return Err(self.violation(format!(
                "{} batches were acknowledged, {} held",
                self.acked,
                self.held.len()
            )));
        }
        let Some(log) = self.log.take() else {
            return Err(self.violation("the log is not open".into()));
        };
        log.close(&mut self.cache)
            .await
            .map_err(|e| self.violation(format!("closing failed: {e}")))?;
        self.fs.crash();
        let wall_ms = self.wall_ms();
        let (log, _) = PartitionLog::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            wall_ms,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("reopening after close failed: {e}")))?;
        self.log = Some(log);
        let next = self.log()?.next_offset().get();
        if next != self.next_offset() {
            return Err(self.violation(format!(
                "after a clean close the log ends at {next}, not {}",
                self.next_offset()
            )));
        }
        self.read_back().await?;
        self.trace.write_debug(&(next, writes));
        Ok(())
    }
}
