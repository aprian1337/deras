// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One partition log on a disk that fails: a bit flips at rest, a write is
//! torn, lands in the wrong place or is lost, or a sync fails; then the
//! machine crashes and the log opens again (issue #80).

use core::fmt;
use std::io;
use std::path::{Path, PathBuf};

use deras_io::mem::MemFs;
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{
    Corruption, Damage, FsyncPolicy, LogConfig, PartitionLog, SegmentCache, StorageError, TailCache,
};

use super::partition_log::segment_cache;
use super::{Outcome, Violation, index};
use crate::TraceHash;

const PARTITION: PartitionUid = PartitionUid::new(0x00de_7a50_0000_0000_0000_0000_5100_0080);
const DIR: &str = "partition";
const TERM: Term = Term::new(1);
/// Where a segment's first batch starts: after its 4 KiB header.
const DATA_START: u32 = 4096;
/// Bytes each read asks for when the log is read back.
const READ_BACK: usize = 16 * 1024;
/// Bytes each call of the scrubber checks.
const SCRUB_STEP: u64 = 8 * 1024;

/// A fault the disk injects once in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DiskFault {
    /// A bit of a file flips at rest, in a log, an index or the Raft state.
    BitFlip,
    /// The crash keeps some unsynced blocks and loses others.
    TornWrite,
    /// A write lands up to a few blocks away from where it was aimed.
    MisdirectedWrite,
    /// A write reports success but never reaches the storage.
    LostWrite,
    /// A sync fails: what it covered may or may not be on disk.
    FailedFsync,
}

impl DiskFault {
    /// Every fault, in the order runs take them.
    pub const ALL: [Self; 5] = [
        Self::BitFlip,
        Self::TornWrite,
        Self::MisdirectedWrite,
        Self::LostWrite,
        Self::FailedFsync,
    ];

    /// The fault a seed exercises: the seeds take each in turn.
    #[must_use]
    pub const fn of_seed(seed: u64) -> Self {
        // The index is below 5.
        #[allow(clippy::cast_possible_truncation, reason = "below 5")]
        Self::ALL[(seed % 5) as usize]
    }
}

impl fmt::Display for DiskFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BitFlip => "bit flip",
            Self::TornWrite => "torn write",
            Self::MisdirectedWrite => "misdirected write",
            Self::LostWrite => "lost write",
            Self::FailedFsync => "failed fsync",
        })
    }
}

/// A bug planted in how the scenario sees the log, to show that its checks
/// catch what they claim to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FaultPlant {
    /// No bug: the scenario as it runs in CI.
    None,
    /// A byte of every batch read back changes, as if the log served a
    /// damaged batch.
    FlipReadByte,
    /// The damage the log, its reads and the scrubber report is ignored, as
    /// if the log had not noticed it.
    HideDamage,
    /// The log forgets damage a read was refused with, as if it kept no
    /// record of it.
    ForgetDamage,
}

/// What a run saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultTally {
    /// Batches acknowledged: committed by a sync that succeeded.
    pub acked: u64,
    /// Acknowledged batches the log reads back byte for byte after the crash.
    pub kept: u64,
    /// Acknowledged batches reported as damaged: refused, never served.
    pub damaged: u64,
    /// Acknowledged batches that the restart cut as it cuts a torn tail: the
    /// last one synced before the crash, which no later write speaks for
    /// (ADR 0017).
    pub cut: u64,
    /// Damaged ranges reported, by reads and the scrubber together.
    pub damages: u64,
    /// Runs whose fault the log met: it reported damage, rebuilt an index,
    /// read an older Raft state, or cut its tail.
    pub detected: u64,
    /// Bytes the scrubber checked.
    pub scrubbed: u64,
}

/// The result of one run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// The fault injected.
    pub fault: DiskFault,
    /// What happened along the way.
    pub tally: FaultTally,
}

/// Runs the storage fault scenario for `seed`, with the fault the seed
/// picks.
#[must_use]
pub fn storage_faults(seed: u64) -> FaultOutcome {
    storage_faults_with(seed, DiskFault::of_seed(seed))
}

/// Runs the storage fault scenario for `seed` with `fault`.
///
/// Batches of random sizes are appended and each is committed with a sync,
/// with segments and recovery points small enough that a run has several of
/// each. Then the fault strikes: a bit flips in a random file at a random
/// place, or the next write or sync goes wrong while more batches are
/// appended. The machine crashes, keeping some unsynced blocks for a torn
/// write, and the log opens again.
///
/// - The log opens, and holds every acknowledged batch, whole or reported as
///   damaged, except that it may cut the one synced last before the crash:
///   nothing written later says that it was there. If that one was written
///   over others past the last recovery point, those may go with it.
/// - Reading the whole log back returns every batch byte for byte as it
///   was appended, or refuses a range with [`StorageError::Damaged`]: no
///   damaged batch is ever served, and nothing outside the model appears.
/// - A full pass of the scrubber finds no damage in a range that was read
///   back whole.
/// - A torn write and a failed sync lose no acknowledged batch and leave no
///   damage. A bit flip in the batches of a sealed segment, or before the
///   last recovery point, is reported as damage covering that batch alone,
///   and loses nothing else.
/// - After the fault the log takes appends again, and after a clean close
///   it opens with every batch still there.
#[must_use]
pub fn storage_faults_with(seed: u64, fault: DiskFault) -> FaultOutcome {
    storage_faults_planted(seed, fault, FaultPlant::None)
}

/// Runs the storage fault scenario for `seed` with `fault` and a planted
/// bug, which the scenario's checks must catch.
#[must_use]
pub fn storage_faults_planted(seed: u64, fault: DiskFault, plant: FaultPlant) -> FaultOutcome {
    deras_io::mem::block_on(run(seed, fault, plant))
}

/// A batch the model holds.
#[derive(Debug)]
struct Held {
    /// The batch as written, stamped by the append.
    bytes: Vec<u8>,
    base: u64,
    last: u64,
    /// Base offset of the segment it went to, and its place there.
    segment: u64,
    position: u32,
    /// Whether a sync that succeeded covered it.
    acked: bool,
}

impl Held {
    const fn end(&self) -> u32 {
        // Batches are at most 16 KiB and segments at most 1 MiB.
        #[allow(clippy::cast_possible_truncation, reason = "a batch fits in a segment")]
        let len = self.bytes.len() as u32;
        self.position + len
    }
}

/// Where the flip went: the file and the byte.
#[derive(Debug, Clone)]
struct Flip {
    path: PathBuf,
    pos: u64,
    /// How many batches the model held when the bit flipped: later ones
    /// were written over it.
    written: usize,
}

struct State {
    rng: SeededRng,
    fs: MemFs,
    cache: TailCache,
    segments: SegmentCache,
    config: LogConfig,
    held: Vec<Held>,
    trace: TraceHash,
    steps: u64,
    tally: FaultTally,
    next_ms: i64,
    plant: FaultPlant,
}

async fn run(seed: u64, fault: DiskFault, plant: FaultPlant) -> FaultOutcome {
    let mut rng = SeededRng::new(seed);
    let config = config(&mut rng);
    let mut state = State {
        rng,
        fs: MemFs::new(),
        cache: TailCache::new(64 * 1024),
        segments: segment_cache(seed),
        config,
        held: Vec::new(),
        trace: TraceHash::new(),
        steps: 0,
        tally: FaultTally::default(),
        next_ms: 1_000,
        plant,
    };
    state
        .trace
        .write_debug(&(fault, config.segment, config.checkpoint_bytes));
    let result = state.drive(fault).await;
    FaultOutcome {
        outcome: Outcome {
            seed,
            trace: state.trace,
            steps: state.steps,
            result,
        },
        fault,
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
        _ => 256 * 1024,
    };
    config.checkpoint_bytes = 1024 + below_u32(rng, 32 * 1024);
    config.fsync = FsyncPolicy::PerBatch;
    config
}

fn below_u32(rng: &mut SeededRng, bound: u32) -> u32 {
    u32::try_from(rng.below(u64::from(bound))).unwrap_or(0)
}

impl State {
    fn violation(&self, message: String) -> Violation {
        Violation {
            at: Instant::from_nanos(self.steps),
            message,
        }
    }

    fn next_offset(&self) -> u64 {
        self.held.last().map_or(0, |h| h.last + 1)
    }

    async fn open(&mut self) -> Result<PartitionLog<MemFs>, Violation> {
        PartitionLog::open(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            0,
            &mut self.cache,
        )
        .await
        .map(|(log, _)| log)
        .map_err(|e| self.violation(format!("the log did not open: {e}")))
    }

    /// Appends one batch of random size; returns its model index.
    async fn append(&mut self, log: &mut PartitionLog<MemFs>) -> Result<usize, StorageError> {
        let records = index(1 + self.rng.below(6));
        let value_len = index(self.rng.below(1200));
        let mut bytes = encode(records, value_len, self.next_ms);
        self.next_ms += i64::try_from(records).unwrap_or(1);
        let appended = log.append(&mut bytes, TERM, 0, &mut self.cache).await?;
        self.steps += 1;
        self.trace.write_debug(&appended);
        let position = appended.position.get();
        let segment = if position == DATA_START {
            appended.base_offset.get()
        } else {
            self.held.last().map_or(0, |h| h.segment)
        };
        self.held.push(Held {
            bytes,
            base: appended.base_offset.get(),
            last: appended.last_offset.get(),
            segment,
            position,
            acked: false,
        });
        Ok(self.held.len() - 1)
    }

    /// Appends and commits `count` batches, one sync each, acknowledging
    /// each whose sync succeeded. Stops at the first error, which a fault
    /// may cause.
    async fn write(
        &mut self,
        log: &mut PartitionLog<MemFs>,
        count: u64,
    ) -> Result<(), StorageError> {
        for _ in 0..count {
            let at = self.append(log).await?;
            log.commit(Instant::ZERO).await?;
            self.held[at].acked = true;
        }
        Ok(())
    }

    async fn drive(&mut self, fault: DiskFault) -> Result<(), Violation> {
        // Whoever places partitions creates their directories, durably.
        self.fs
            .create_dir(Path::new(DIR))
            .await
            .map_err(|e| self.violation(format!("create directory failed: {e}")))?;
        self.fs
            .sync_dir(Path::new(""))
            .await
            .map_err(|e| self.violation(format!("sync directory failed: {e}")))?;
        let mut log = PartitionLog::create(
            self.fs.clone(),
            DIR,
            PARTITION,
            self.config,
            0,
            &mut self.cache,
        )
        .await
        .map_err(|e| self.violation(format!("create failed: {e}")))?;
        let before = 20 + self.rng.below(150);
        self.write(&mut log, before)
            .await
            .map_err(|e| self.violation(format!("writing failed with no fault: {e}")))?;
        let after = 1 + self.rng.below(20);
        let mut flip = None;
        match fault {
            DiskFault::BitFlip => {
                flip = self.flip().await?;
                // The log goes on, not knowing.
                self.write(&mut log, after).await.ok();
            }
            DiskFault::TornWrite => {
                // Batches appended with no sync are torn by the crash.
                for _ in 0..after {
                    if self.append(&mut log).await.is_err() {
                        break;
                    }
                }
            }
            DiskFault::MisdirectedWrite => {
                let block = i64::from(self.config.segment.block_bytes);
                let shift = 1 + i64::try_from(self.rng.below(4 * 4096)).unwrap_or(0);
                let shift = if self.rng.chance(1, 2) {
                    -shift
                } else {
                    shift.max(block)
                };
                self.fs.faults().misdirect_next_write(shift);
                self.write(&mut log, after).await.ok();
            }
            DiskFault::LostWrite => {
                self.fs.faults().lose_next_write();
                self.write(&mut log, after).await.ok();
            }
            DiskFault::FailedFsync => {
                self.fs.faults().fail_next_sync(io::ErrorKind::Other);
                if self.write(&mut log, after).await.is_ok() {
                    return Err(self.violation("a failed sync went unnoticed".into()));
                }
                // The log refuses to go on until it is opened again.
                if self.write(&mut log, 1).await.is_ok() {
                    return Err(self.violation("a poisoned log took an append".into()));
                }
            }
        }
        let protected = log.recovery_offset().get();
        drop(log);
        if fault == DiskFault::TornWrite {
            let rng = &mut self.rng;
            let block = usize::try_from(self.config.segment.block_bytes).unwrap_or(512);
            self.fs.crash_with(block, || rng.chance(1, 2));
        } else {
            self.fs.crash();
        }
        self.steps += 1;
        let mut log = self.open().await?;
        let last_misplaced = fault == DiskFault::MisdirectedWrite && after == 1;
        self.check(&mut log, fault, protected, last_misplaced, flip.as_ref())
            .await?;
        // The log takes appends after the fault, and keeps them over a
        // clean close.
        self.held.retain(|h| h.base < log.next_offset().get());
        self.write(&mut log, 5)
            .await
            .map_err(|e| self.violation(format!("appending after recovery failed: {e}")))?;
        log.close(&mut self.cache)
            .await
            .map_err(|e| self.violation(format!("closing failed: {e}")))?;
        let mut log = self.open().await?;
        if log.next_offset().get() != self.next_offset() {
            return Err(self.violation(format!(
                "after a clean close the log ends at {}, the model at {}",
                log.next_offset(),
                self.next_offset()
            )));
        }
        let (_, damaged) = self.read_back(&mut log).await?;
        if fault != DiskFault::BitFlip && !damaged.is_empty() && self.tally.damages == 0 {
            return Err(self.violation(format!("damage appeared after a clean close: {damaged:?}")));
        }
        Ok(())
    }

    /// Flips a bit of a random file at rest. Returns where, if the file
    /// held the byte.
    async fn flip(&mut self) -> Result<Option<Flip>, Violation> {
        let names = self
            .fs
            .list(Path::new(DIR))
            .await
            .map_err(|e| self.violation(format!("listing failed: {e}")))?;
        let name = &names[index(self.rng.below(names.len() as u64))];
        let path = Path::new(DIR).join(name);
        let file = self
            .fs
            .open(&path, deras_io::OpenMode::Existing)
            .await
            .map_err(|e| self.violation(format!("open failed: {e}")))?;
        let size = deras_io::File::size(&file)
            .await
            .map_err(|e| self.violation(format!("size failed: {e}")))?;
        if size == 0 {
            return Ok(None);
        }
        let pos = self.rng.below(size);
        let bit = u8::try_from(self.rng.below(8)).unwrap_or(0);
        self.trace.write_debug(&(&path, pos, bit));
        Ok(self.fs.faults().flip_bit(&path, pos, bit).then_some(Flip {
            path,
            pos,
            written: self.held.len(),
        }))
    }

    /// Reads the whole log back. Returns the model batches read whole and
    /// the damage met.
    async fn read_back(
        &mut self,
        log: &mut PartitionLog<MemFs>,
    ) -> Result<(Vec<usize>, Vec<Damage>), Violation> {
        let end = log.committed_offset().get();
        let mut from = log.start_offset().get();
        let mut whole = Vec::new();
        let mut damaged = Vec::new();
        let mut out = Vec::new();
        while from < end {
            self.steps += 1;
            out.clear();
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
                Ok(read) => {
                    if self.plant == FaultPlant::FlipReadByte
                        && let Some(byte) = out.get_mut(read.bytes / 2)
                    {
                        *byte ^= 1;
                    }
                    let first = self
                        .held
                        .iter()
                        .position(|h| h.base <= from && from <= h.last)
                        .ok_or_else(|| self.violation(format!("read at {from}: no such batch")))?;
                    let mut rest = out.as_slice();
                    for at in first..first + read.count {
                        let h = self.held.get(at).ok_or_else(|| {
                            self.violation(format!(
                                "read at {from} returned a batch past the model"
                            ))
                        })?;
                        let Some(bytes) = rest.get(..h.bytes.len()).filter(|b| *b == h.bytes)
                        else {
                            return Err(self.violation(format!(
                                "read at {from} returned other bytes for offsets {}..={}",
                                h.base, h.last
                            )));
                        };
                        rest = &rest[bytes.len()..];
                        whole.push(at);
                    }
                    if !rest.is_empty() || read.count == 0 {
                        return Err(self.violation(format!(
                            "read at {from} returned {} batches and {} bytes past them",
                            read.count,
                            rest.len()
                        )));
                    }
                    from = read.next_offset.get();
                }
                Err(StorageError::Damaged(damage)) => {
                    if damage.first.get() > from || damage.resume.get() <= from {
                        return Err(self.violation(format!(
                            "read at {from} refused with damage that does not hold it: {damage}"
                        )));
                    }
                    damaged.push(*damage);
                    from = damage.resume.get();
                }
                Err(e) => return Err(self.violation(format!("read at {from} failed: {e}"))),
            }
        }
        Ok((whole, damaged))
    }

    /// Checks the log after the crash.
    async fn check(
        &mut self,
        log: &mut PartitionLog<MemFs>,
        fault: DiskFault,
        protected: u64,
        last_misplaced: bool,
        flip: Option<&Flip>,
    ) -> Result<(), Violation> {
        let next = log.next_offset().get();
        if !self.held.iter().any(|h| h.base == next) && next != self.next_offset() {
            return Err(self.violation(format!("the log ends at {next}, inside a batch")));
        }
        let acked: Vec<usize> = (0..self.held.len())
            .filter(|&i| self.held[i].acked)
            .collect();
        self.tally.acked = acked.len() as u64;
        for &i in &acked {
            let h = &self.held[i];
            if h.last >= next {
                // The last flush, written over the ones before it, takes
                // them along, and nothing written later tells of them.
                let untold = Some(&i) == acked.last() || last_misplaced;
                if h.base < protected || !untold {
                    return Err(self.violation(format!(
                        "{fault}: acknowledged offsets {}..={} were cut and not reported",
                        h.base, h.last
                    )));
                }
                if matches!(fault, DiskFault::TornWrite | DiskFault::FailedFsync) {
                    return Err(self.violation(format!(
                        "{fault}: acknowledged offsets {}..={} were cut",
                        h.base, h.last
                    )));
                }
                self.tally.cut += 1;
            }
        }
        let (whole, mut damaged) = self.read_back(log).await?;
        if self.plant == FaultPlant::HideDamage {
            damaged.clear();
        }
        // A full pass of the scrubber.
        loop {
            self.steps += 1;
            let done = log
                .scrub(SCRUB_STEP)
                .await
                .map_err(|e| self.violation(format!("scrub failed: {e}")))?;
            self.tally.scrubbed += done.bytes;
            if done.pass_finished {
                break;
            }
        }
        let reported = if matches!(
            self.plant,
            FaultPlant::HideDamage | FaultPlant::ForgetDamage
        ) {
            Vec::new()
        } else {
            log.damages()
        };
        self.tally.damages = reported.len() as u64;
        // A read that was refused names damage the log keeps reporting.
        if let Some(damage) = damaged.iter().find(|d| !reported.contains(d)) {
            return Err(self.violation(format!(
                "a read was refused with damage the log does not report: {damage}"
            )));
        }
        for damage in &reported {
            if let Some(&i) = whole.iter().find(|&&i| {
                self.held[i].base < damage.resume.get() && damage.first.get() <= self.held[i].last
            }) {
                return Err(self.violation(format!(
                    "the scrubber found damage in offsets {}..={}, which read back whole: {damage}",
                    self.held[i].base, self.held[i].last
                )));
            }
        }
        for &i in &acked {
            let h = &self.held[i];
            if whole.contains(&i) {
                self.tally.kept += 1;
            } else if reported
                .iter()
                .any(|d| d.first.get() <= h.base && h.last < d.resume.get())
            {
                self.tally.damaged += 1;
            } else if h.last < next {
                return Err(self.violation(format!(
                    "acknowledged offsets {}..={} were neither read back nor reported damaged",
                    h.base, h.last
                )));
            }
        }
        if matches!(fault, DiskFault::TornWrite | DiskFault::FailedFsync) && !reported.is_empty() {
            return Err(self.violation(format!("{fault} left damage: {reported:?}")));
        }
        if let Some(flip) = flip {
            self.check_flip(flip, protected, &reported)?;
        }
        let met = !reported.is_empty()
            || self.tally.cut > 0
            || log.stats().indexes_rebuilt > 0
            || self.held.iter().any(|h| !h.acked);
        self.tally.detected = u64::from(met);
        Ok(())
    }

    /// A flip in the batches of a sealed segment, or before the recovery
    /// point, is damage that holds that batch and loses nothing else.
    fn check_flip(&self, flip: &Flip, protected: u64, damages: &[Damage]) -> Result<(), Violation> {
        let name = flip.path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let Some(segment) = name
            .strip_suffix(".log")
            .and_then(|b| b.parse::<u64>().ok())
        else {
            return Ok(());
        };
        let newest = self.held.iter().map(|h| h.segment).max().unwrap_or(0);
        let before = &self.held[..flip.written];
        let Some(hit) = before.iter().find(|h| {
            h.segment == segment
                && u64::from(h.position) <= flip.pos
                && flip.pos < u64::from(h.end())
        }) else {
            return Ok(());
        };
        if segment == newest && hit.last >= protected {
            return Ok(());
        }
        // The active segment writes its last partial block again, whole,
        // with the next batch: a flip there is healed, not damage.
        let block = u64::from(self.config.segment.block_bytes);
        if let Some(last) = before.last()
            && last.segment == segment
            && flip.written < self.held.len()
            && flip.pos >= u64::from(last.end()) / block * block
        {
            return Ok(());
        }
        let holds = |d: &&Damage| d.first.get() <= hit.base && hit.last < d.resume.get();
        let Some(damage) = damages.iter().find(holds) else {
            return Err(self.violation(format!(
                "a bit flipped at {} of {name}, in offsets {}..={}, and no damage was reported",
                flip.pos, hit.base, hit.last
            )));
        };
        // A sealed segment whose trailer is fine keeps all but the batch.
        let lost = matches!(
            damage.corruption,
            Corruption::Seal(_) | Corruption::Header(_)
        );
        if !lost && (damage.first.get() != hit.base || damage.resume.get() != hit.last + 1) {
            return Err(self.violation(format!(
                "a bit flipped in offsets {}..={}, and the damage reported is wider: {damage}",
                hit.base, hit.last
            )));
        }
        if damages.len() != 1 {
            return Err(self.violation(format!("one flip, {} damaged ranges", damages.len())));
        }
        Ok(())
    }
}

/// A producer's batch: `records` records with values of `value_len` bytes,
/// the first timestamped `first_ms` and each next 1 ms later.
fn encode(records: usize, value_len: usize, first_ms: i64) -> Vec<u8> {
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
    // Records this small always encode.
    BatchEncoder::new()
        .encode(&info, &list, &mut out)
        .unwrap_or_else(|e| unreachable!("a small batch encodes: {e}"));
    out
}
