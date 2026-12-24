// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The run: start a writer, kill it at a seeded point, recover the log and
//! check it against everything the writer acknowledged, then start the next
//! writer on the same log.
//!
//! In `kill` mode the writer only loses its process: the kernel keeps what
//! it wrote, so the runs check recovery of torn appends, interrupted segment
//! rolls and deletions, and the recovery points. In `power-loss` mode the
//! log lives on LazyFS: after the kill, every write not synced is dropped,
//! and some cycles tear one write and stop the file system in the middle of
//! it instead, so the runs also check that every acknowledged batch was
//! synced before it was acknowledged.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use deras_io::compio::{CompioFs, Driver, runtime};
use deras_io::{Rng, SeededRng};
use deras_proto::Offset;
use deras_proto::batch::{Decoded, decode};
use deras_storage::{PartitionLog, SegmentCache, SegmentCacheConfig, StorageError, TailCache};

use crate::args::{Args, driver_name};
use crate::lazyfs::LazyFs;
use crate::sync::Changed;
use crate::workload::{self, PARTITION, PARTITION_DIR};
use crate::writer::{TAIL_CACHE, wall_ms};

/// Longest a cycle waits for its writer to reach the kill point.
const CYCLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Most acknowledgements a cycle waits for before its kill.
const MAX_KILL_ACKS: u64 = 48;
/// Longest extra wait after them, in microseconds.
const MAX_KILL_DELAY_US: u64 = 3_000;
/// Bytes a check reads at a time.
const READ_BYTES: usize = 1 << 20;

/// Why a run stopped.
pub(crate) enum Failure {
    /// The log lost an acknowledged batch, returned something invalid, or
    /// did not recover: what the run exists to find.
    Check(String),
    /// The run itself could not go on: a missing tool, a full disk.
    Harness(String),
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self::Harness(message)
    }
}

/// The run's settings, from its command line.
struct Options {
    work: PathBuf,
    driver: Driver,
    cycles: u64,
    seed: u64,
    lazyfs: Option<PathBuf>,
    drop_data_sync: bool,
    /// The run must find lost data: it passes on the first failed check,
    /// and fails if every cycle passes.
    expect_loss: bool,
}

impl Options {
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut args = Args::parse(args)?;
        let options = Self {
            work: args.path("work")?,
            driver: args.driver()?,
            cycles: args.number("cycles")?.unwrap_or(200),
            seed: match args.number("seed")? {
                Some(seed) => seed,
                None => deras_io::compio::os_seeded_rng()
                    .map_err(|e| format!("no seed: {e}"))?
                    .next_u64(),
            },
            lazyfs: args.text("lazyfs")?.map(PathBuf::from),
            drop_data_sync: args.flag("drop-data-sync"),
            expect_loss: args.flag("expect-loss"),
        };
        args.finish()?;
        Ok(options)
    }

    /// The command that runs the same cycles again, up to `cycles`.
    fn replay(&self, cycles: u64) -> String {
        let mut line = format!(
            "deras-crash run --work <empty dir> --driver {} --seed {} --cycles {cycles}",
            driver_name(self.driver),
            self.seed
        );
        if let Some(lazyfs) = &self.lazyfs {
            // Writing to a String does not fail.
            let _written = write!(line, " --lazyfs {}", lazyfs.display());
        }
        if self.drop_data_sync {
            line.push_str(" --drop-data-sync");
        }
        if self.expect_loss {
            line.push_str(" --expect-loss");
        }
        line
    }

    /// Where cycle `cycle` kills its writer, and the writer's seed. Each
    /// comes from the run's seed and the cycle alone, so a replay of the
    /// first cycles kills at the same points.
    fn kill_point(&self, cycle: u64) -> (KillPoint, u64) {
        let mut rng = SeededRng::new(self.seed ^ cycle.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let kill = KillPoint {
            // One cycle in six kills the writer while the log opens and
            // recovers, the rest while it writes.
            acks: if rng.chance(1, 6) {
                0
            } else {
                1 + rng.below(MAX_KILL_ACKS)
            },
            delay_us: rng.below(MAX_KILL_DELAY_US),
            torn: (self.lazyfs.is_some() && rng.chance(1, 4)).then(|| {
                let persist = ["1", "2", "3", "1,3", "1,2"];
                let pick = usize::try_from(rng.below(5)).unwrap_or(0);
                (1 + rng.below(6), persist[pick])
            }),
        };
        (kill, rng.next_u64())
    }
}

/// Where a cycle kills its writer.
#[derive(Clone, Copy, Debug)]
struct KillPoint {
    /// Acknowledgements read before the kill; 0 kills while the log opens.
    acks: u64,
    /// Then this many microseconds.
    delay_us: u64,
    /// In `power-loss` mode, a torn write instead: the write to tear,
    /// counted from the writer's start, and which of its three parts land.
    torn: Option<(u64, &'static str)>,
}

impl std::fmt::Display for KillPoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "after {} acknowledgements and {} µs",
            self.acks, self.delay_us
        )?;
        if let Some((occurrence, persist)) = self.torn {
            write!(
                f,
                ", or at write {occurrence}, torn with parts {persist} landing"
            )?;
        }
        Ok(())
    }
}

/// Counts for the summary line.
#[derive(Default)]
struct Totals {
    acks: u64,
    killed_opening: u64,
    torn: u64,
    exited: u64,
    batches_checked: u64,
}

/// Everything acknowledged so far, by base offset: last offset and checksum.
type Acked = BTreeMap<Offset, (Offset, u32)>;

/// Runs the cycles with the arguments after `run`, and prints a summary.
pub(crate) fn main(args: &[String]) -> Result<(), Failure> {
    let options = Options::parse(args)?;
    prepare(&options.work)?;
    let mode = if options.lazyfs.is_some() {
        "power-loss"
    } else {
        "kill"
    };
    eprintln_line(&format!(
        "deras-crash: {} {mode} cycles on the {} driver, seed {}, in {}",
        options.cycles,
        driver_name(options.driver),
        options.seed,
        options.work.display()
    ));
    let mut run = Run::start(options)?;
    for cycle in 0..run.options.cycles {
        let (kill, writer_seed) = run.options.kill_point(cycle);
        match (run.cycle(kill, writer_seed), run.options.expect_loss) {
            (Ok(()), _) => {}
            (Err(Failure::Check(message)), true) => {
                eprintln_line(&format!(
                    "deras-crash: cycle {cycle} found the loss it was expected to find: {message}"
                ));
                return Ok(());
            }
            (Err(failure), _) => {
                let kind = match failure {
                    Failure::Check(_) => "failed",
                    Failure::Harness(_) => "could not run",
                };
                eprintln_line(&format!(
                    "deras-crash: cycle {cycle} {kind}; seed {}, kill point {kill}\n  \
                     the log and acks.log are kept in {}\n  replay: {}",
                    run.options.seed,
                    run.options.work.display(),
                    run.options.replay(cycle + 1)
                ));
                return Err(failure);
            }
        }
    }
    run.finish()
}

/// Makes `work`, which must be empty if it exists.
fn prepare(work: &Path) -> Result<(), String> {
    fs::create_dir_all(work).map_err(|e| format!("{} cannot be made: {e}", work.display()))?;
    let mut entries =
        fs::read_dir(work).map_err(|e| format!("{} cannot be read: {e}", work.display()))?;
    if entries.next().is_some() {
        return Err(format!(
            "{} is not empty; give an empty directory",
            work.display()
        ));
    }
    Ok(())
}

/// One line on standard error.
fn eprintln_line(line: &str) {
    let mut err = io::stderr().lock();
    // Nothing better can be done if standard error is gone.
    let _written = writeln!(err, "{line}");
}

/// A line the writer printed, or the end of its output.
enum Line {
    Ready,
    Ack(Offset, Offset, u32),
    Eof,
}

fn parse_line(line: &str) -> Result<Line, String> {
    let mut words = line.split(' ');
    let bad = || format!("the writer printed `{line}`");
    match words.next() {
        Some("ready") => Ok(Line::Ready),
        Some("ack") => {
            let mut next = || -> Result<u64, String> {
                words.next().and_then(|w| w.parse().ok()).ok_or_else(bad)
            };
            let base = Offset::new(next()?);
            let last = Offset::new(next()?);
            let crc = u32::try_from(next()?).map_err(|_| bad())?;
            Ok(Line::Ack(base, last, crc))
        }
        _ => Err(bad()),
    }
}

/// Reads the writer's standard output into a channel until it closes.
fn read_lines(out: impl Read + Send + 'static) -> (Receiver<Result<Line, String>>, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        for line in BufReader::new(out).lines() {
            let parsed = line
                .map_err(|e| format!("the writer's output cannot be read: {e}"))
                .and_then(|l| parse_line(&l));
            if tx.send(parsed).is_err() {
                return;
            }
        }
        // The receiver may be gone; then nobody waits for this.
        let _sent = tx.send(Ok(Line::Eof));
    });
    (rx, handle)
}

/// Reads the writer's standard error, for its last words.
fn read_all(mut err: impl Read + Send + 'static) -> JoinHandle<String> {
    thread::spawn(move || {
        let mut text = String::new();
        // A partial message is still worth reporting.
        let _read = err.read_to_string(&mut text);
        text
    })
}

/// The newest segment file in the partition directory `dir`, or, when
/// `pick` says so, another of its files, for a torn write to hit.
fn torn_target(dir: &Path, pick: u64) -> Option<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    files.sort();
    if pick.is_multiple_of(4) && !files.is_empty() {
        let index = usize::try_from(pick / 4).unwrap_or(0) % files.len();
        return files.get(index).cloned();
    }
    files
        .iter()
        .rev()
        .find(|p| p.extension().is_some_and(|e| e == "log"))
        .cloned()
}

/// A running writer and what it has printed so far.
struct Writer {
    child: Child,
    lines: Receiver<Result<Line, String>>,
    reader: Option<JoinHandle<()>>,
    errors: Option<JoinHandle<String>>,
    acks: u64,
    opened: bool,
    eof: bool,
}

impl Writer {
    /// Its standard error, once it has ended.
    fn stderr(&mut self) -> String {
        if let Some(reader) = self.reader.take() {
            // A reader thread that panicked has nothing more to give.
            let _joined = reader.join();
        }
        self.errors
            .take()
            .and_then(|e| e.join().ok())
            .unwrap_or_default()
    }
}

/// How a writer ended.
struct Ended {
    status: ExitStatus,
    /// It stopped before it was killed.
    by_itself: bool,
    /// It made no progress before the cycle's time ran out.
    timed_out: bool,
}

/// The state that lasts from cycle to cycle.
struct Run {
    options: Options,
    lazy: Option<LazyFs>,
    /// The data directory the writer is given.
    data: PathBuf,
    ack_log: File,
    acked: Acked,
    /// The log's start offset at the last check.
    start: Offset,
    totals: Totals,
}

impl Run {
    fn start(options: Options) -> Result<Self, Failure> {
        let lazy = match &options.lazyfs {
            Some(binary) => Some(LazyFs::start(binary, &options.work)?),
            None => None,
        };
        let data = match &lazy {
            Some(lazy) => lazy.mount_point().join("data"),
            None => options.work.join("data"),
        };
        fs::create_dir_all(&data).map_err(|e| format!("{} cannot be made: {e}", data.display()))?;
        let ack_log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(options.work.join("acks.log"))
            .map_err(|e| format!("the acknowledgement log cannot be opened: {e}"))?;
        Ok(Self {
            options,
            lazy,
            data,
            ack_log,
            acked: Acked::new(),
            start: Offset::ZERO,
            totals: Totals::default(),
        })
    }

    /// The summary, or why a run that passed every cycle still fails.
    fn finish(self) -> Result<(), Failure> {
        let Self {
            options,
            lazy,
            start,
            totals,
            ..
        } = self;
        if options.expect_loss {
            return Err(Failure::Check(format!(
                "{} cycles passed, but this run was expected to lose acknowledged data: \
                 the checks no longer see a missing sync",
                options.cycles
            )));
        }
        // Torn writes come from a LazyFS command that its releases up to
        // 0.3.1 do not take; a LazyFS without it would quietly test less.
        if lazy.is_some() && options.cycles >= 40 && totals.torn == 0 {
            return Err(Failure::Harness(format!(
                "LazyFS tore no write in {} cycles: it does not take `lazyfs::torn-op` commands; \
                 build it from the commit CI pins",
                options.cycles
            )));
        }
        eprintln_line(&format!(
            "deras-crash: {} cycles passed: {} batches acknowledged, {} checked after recovery, \
             {} kills while opening, {} torn writes, {} writers stopped by the file system; \
             log starts at {start}",
            options.cycles,
            totals.acks,
            totals.batches_checked,
            totals.killed_opening,
            totals.torn,
            totals.exited,
        ));
        Ok(())
    }

    /// One cycle: write, kill, lose what a power loss loses, check.
    fn cycle(&mut self, kill: KillPoint, writer_seed: u64) -> Result<(), Failure> {
        let armed = self.arm_torn_write(kill, writer_seed)?;
        let mut writer = self.spawn(writer_seed)?;
        let ended = self.kill_at(&mut writer, kill)?;
        self.totals.acks += writer.acks;
        if !writer.opened {
            self.totals.killed_opening += 1;
        }
        let fs_stopped = self.lose_unsynced(armed)?;
        if ended.timed_out && !fs_stopped {
            return Err(Failure::Check(format!(
                "the writer made no progress for {CYCLE_TIMEOUT:?} ({} acknowledgements)",
                writer.acks
            )));
        }
        if ended.by_itself {
            if !fs_stopped {
                return Err(Failure::Check(format!(
                    "the writer stopped by itself ({}): {}",
                    ended.status,
                    writer.stderr().trim()
                )));
            }
            self.totals.exited += 1;
        }
        self.start = self.check()?;
        Ok(())
    }

    /// Asks LazyFS to tear a write to come, if the kill point says so and
    /// the log has a file to tear. Returns whether it did.
    fn arm_torn_write(&self, kill: KillPoint, pick: u64) -> Result<bool, Failure> {
        let (Some(lazy), Some((occurrence, persist))) = (&self.lazy, kill.torn) else {
            return Ok(false);
        };
        let dir = lazy.root().join("data").join(PARTITION_DIR);
        let Some(file) = torn_target(&dir, pick) else {
            return Ok(false);
        };
        lazy.torn_write(&file, occurrence, persist)?;
        Ok(true)
    }

    fn spawn(&self, writer_seed: u64) -> Result<Writer, Failure> {
        let exe =
            std::env::current_exe().map_err(|e| format!("this program cannot find itself: {e}"))?;
        let mut command = Command::new(exe);
        command
            .arg("write")
            .arg("--data")
            .arg(&self.data)
            .args(["--driver", driver_name(self.options.driver)])
            .args(["--seed", &writer_seed.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if self.options.drop_data_sync {
            command.arg("--drop-data-sync");
        }
        if self.lazy.is_some() {
            command.arg("--buffered-reads");
        }
        let mut child = command
            .spawn()
            .map_err(|e| format!("the writer does not start: {e}"))?;
        let (Some(out), Some(err)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(Failure::Harness("the writer has no output".to_owned()));
        };
        let (lines, reader) = read_lines(out);
        Ok(Writer {
            child,
            lines,
            reader: Some(reader),
            errors: Some(read_all(err)),
            acks: 0,
            opened: false,
            eof: false,
        })
    }

    /// Records one line from the writer.
    fn take(&mut self, writer: &mut Writer, line: Result<Line, String>) -> Result<(), Failure> {
        match line? {
            Line::Ready => writer.opened = true,
            Line::Ack(base, last, crc) => {
                writeln!(self.ack_log, "{base} {last} {crc}")
                    .map_err(|e| format!("the acknowledgement log cannot be written: {e}"))?;
                self.acked.insert(base, (last, crc));
                writer.acks += 1;
            }
            Line::Eof => writer.eof = true,
        }
        Ok(())
    }

    /// Waits for the kill point, kills the writer, and reads every line it
    /// printed: each acknowledgement is a promise the check holds it to.
    fn kill_at(&mut self, writer: &mut Writer, kill: KillPoint) -> Result<Ended, Failure> {
        let deadline = Instant::now() + CYCLE_TIMEOUT;
        let mut timed_out = false;
        while kill.acks > 0 && writer.acks < kill.acks && !writer.eof {
            let left = deadline.saturating_duration_since(Instant::now());
            match writer.lines.recv_timeout(left) {
                Ok(line) => self.take(writer, line)?,
                Err(RecvTimeoutError::Timeout) => {
                    timed_out = true;
                    break;
                }
                Err(RecvTimeoutError::Disconnected) => writer.eof = true,
            }
        }
        thread::sleep(Duration::from_micros(kill.delay_us));
        let by_itself = writer.eof || matches!(writer.child.try_wait(), Ok(Some(_)));
        // The writer may have stopped already; the wait below says how.
        let _killed = writer.child.kill();
        let status = writer
            .child
            .wait()
            .map_err(|e| format!("the writer cannot be waited on: {e}"))?;
        while let Ok(line) = writer.lines.recv() {
            self.take(writer, line)?;
        }
        Ok(Ended {
            status,
            by_itself,
            timed_out,
        })
    }

    /// In `power-loss` mode, drops what was not synced. Returns whether
    /// LazyFS stopped itself on a torn write.
    fn lose_unsynced(&mut self, armed: bool) -> Result<bool, Failure> {
        let Some(lazy) = &mut self.lazy else {
            return Ok(false);
        };
        let stopped = lazy.crashed()?;
        if stopped {
            self.totals.torn += 1;
        }
        // A torn write that did not happen is still armed: only a restart
        // takes it away. A restart also loses the cache, as clearing it does.
        if armed || stopped {
            lazy.restart()?;
        } else {
            lazy.clear_cache()?;
        }
        Ok(stopped)
    }

    /// Opens the log as a restart would and checks it: every acknowledged
    /// batch still there, every batch it returns the one written at its
    /// offset, and retention never past its limit. Returns the log's start
    /// offset.
    fn check(&mut self) -> Result<Offset, Failure> {
        let rt = runtime(self.options.driver).map_err(|e| format!("no runtime: {e}"))?;
        let fs = Changed {
            fs: CompioFs::new(&self.data),
            drop_data_sync: false,
            buffered_reads: self.lazy.is_some(),
        };
        rt.block_on(async {
            let mut cache = TailCache::new(TAIL_CACHE);
            let config = workload::log_config();
            let opened =
                PartitionLog::open(fs, PARTITION_DIR, PARTITION, config, wall_ms(), &mut cache)
                    .await;
            let mut log = match opened {
                Ok((log, _)) => log,
                Err(StorageError::Io { source, .. })
                    if source.kind() == io::ErrorKind::NotFound && self.acked.is_empty() =>
                {
                    // Killed before the first segment was synced.
                    return Ok(self.start);
                }
                Err(e) => return Err(Failure::Check(format!("the log does not recover: {e}"))),
            };
            let start = log.start_offset();
            self.check_bounds(start, log.committed_offset(), log.size_bytes())?;
            self.totals.batches_checked += read_back(&mut log, &mut cache, &self.acked).await?;
            // Dropped, not closed: a clean stop would let the next writer
            // skip the recovery this run exists to test.
            drop(log);
            Ok(start)
        })
    }

    /// The checks on where the log starts and ends.
    fn check_bounds(&mut self, start: Offset, committed: Offset, size: u64) -> Result<(), Failure> {
        if start < self.start {
            return Err(Failure::Check(format!(
                "the log starts at offset {start}, before {} where it started earlier",
                self.start
            )));
        }
        if start > Offset::ZERO && size < workload::retention_bytes() {
            return Err(Failure::Check(format!(
                "retention deleted past its limit: {size} bytes left, the limit is {}",
                workload::retention_bytes()
            )));
        }
        // Acknowledged batches below the start were deleted by retention.
        self.acked = self.acked.split_off(&start);
        if let Some((&base, &(last, _))) = self.acked.last_key_value()
            && last >= committed
        {
            return Err(Failure::Check(format!(
                "acknowledged batch at offsets {base} to {last} is lost: \
                 the log recovered to offset {committed}"
            )));
        }
        Ok(())
    }
}

/// Decodes the batch at `at` of a read that started at offset `next`.
fn batch_in(
    out: &[u8],
    at: usize,
    next: Offset,
) -> Result<(deras_proto::batch::BatchView<'_>, usize), Failure> {
    match decode(&out[at..], PARTITION, &workload::limits()) {
        Ok(Decoded::Batch(view, len)) => Ok((view, len)),
        Ok(Decoded::Incomplete { .. }) => Err(Failure::Check(format!(
            "the read at offset {next} returned part of a batch"
        ))),
        Err(e) => Err(Failure::Check(format!(
            "the read at offset {next} returned an invalid batch: {e}"
        ))),
    }
}

/// Reads every batch from the log's start to its committed offset and
/// checks each against what was written and acknowledged there. Returns
/// how many batches it checked.
async fn read_back<F: deras_io::Fs>(
    log: &mut PartitionLog<F>,
    cache: &mut TailCache,
    acked: &Acked,
) -> Result<u64, Failure> {
    let committed = log.committed_offset();
    let mut segments = SegmentCache::new(SegmentCacheConfig::default())
        .map_err(|e| format!("no segment cache: {e}"))?;
    let mut out = Vec::with_capacity(READ_BYTES);
    let mut scratch = Vec::new();
    let mut next = log.start_offset();
    let mut checked = 0;
    while next < committed {
        out.clear();
        let read = log
            .read(next, READ_BYTES, &mut out, cache, &mut segments)
            .await
            .map_err(|e| Failure::Check(format!("the read at offset {next} failed: {e}")))?;
        if read.count == 0 {
            return Err(Failure::Check(format!(
                "the read at offset {next} returned nothing, below the committed offset {committed}"
            )));
        }
        let mut at = 0;
        while at < out.len() {
            let (view, len) = batch_in(&out, at, next)?;
            if view.base_offset() != next {
                return Err(Failure::Check(format!(
                    "expected the batch at offset {next}, the log returned one at {}",
                    view.base_offset()
                )));
            }
            let crc = workload::check(&view, &mut scratch).map_err(Failure::Check)?;
            let last = Offset::new(next.get() + workload::RECORDS - 1);
            if acked.get(&next).is_some_and(|&acked| acked != (last, crc)) {
                return Err(Failure::Check(format!(
                    "the batch at offset {next} is not the one acknowledged there"
                )));
            }
            next = Offset::new(last.get() + 1);
            checked += 1;
            at += len;
        }
        if next != read.next_offset {
            return Err(Failure::Check(format!(
                "the read said to go on at offset {}, its batches end at {next}",
                read.next_offset
            )));
        }
    }
    if next != committed {
        return Err(Failure::Check(format!(
            "the batches end at offset {next}, the committed offset is {committed}"
        )));
    }
    Ok(checked)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(seed: u64) -> Options {
        Options {
            work: PathBuf::new(),
            driver: Driver::Polling,
            cycles: 9,
            seed,
            lazyfs: None,
            drop_data_sync: false,
            expect_loss: false,
        }
    }

    #[test]
    fn writer_lines_are_read() {
        assert!(matches!(parse_line("ready 0"), Ok(Line::Ready)));
        let Ok(Line::Ack(base, last, crc)) = parse_line("ack 8 11 4294967295") else {
            panic!("an ack line is refused");
        };
        assert_eq!(
            (base, last, crc),
            (Offset::new(8), Offset::new(11), u32::MAX)
        );
        assert!(parse_line("ack 8").is_err());
        assert!(parse_line("ack 8 11 4294967296").is_err());
        assert!(parse_line("hello").is_err());
    }

    #[test]
    fn kill_points_follow_the_seed_and_the_cycle() {
        let run = options(7);
        let point = |o: &Options, c| format!("{:?}", o.kill_point(c));
        assert_eq!(point(&run, 3), point(&options(7), 3));
        assert_ne!(point(&run, 3), point(&run, 4));
        // Without LazyFS there are no torn writes, and some cycles kill
        // while the log opens.
        let points: Vec<KillPoint> = (0..200).map(|c| run.kill_point(c).0).collect();
        assert!(points.iter().all(|k| k.torn.is_none()));
        assert!(points.iter().any(|k| k.acks == 0));
        assert!(points.iter().all(|k| k.acks <= MAX_KILL_ACKS));
        let lazy = Options {
            lazyfs: Some(PathBuf::from("lazyfs")),
            ..options(7)
        };
        assert!((0..200).any(|c| lazy.kill_point(c).0.torn.is_some()));
    }

    #[test]
    fn the_replay_names_every_setting() {
        let run = Options {
            lazyfs: Some(PathBuf::from("/opt/lazyfs")),
            drop_data_sync: true,
            expect_loss: true,
            ..options(42)
        };
        assert_eq!(
            run.replay(3),
            "deras-crash run --work <empty dir> --driver polling --seed 42 --cycles 3 \
             --lazyfs /opt/lazyfs --drop-data-sync --expect-loss"
        );
    }
}
