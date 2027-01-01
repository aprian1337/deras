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
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use deras_io::compio::{CompioFs, runtime};
use deras_proto::Offset;
use deras_proto::batch::{Decoded, decode};
use deras_storage::{PartitionLog, SegmentCache, SegmentCacheConfig, StorageError, TailCache};

use crate::args::driver_name;
use crate::plan::{self, CYCLE_TIMEOUT, Crash, Failure, KillPoint, Options, Target, Totals};
use crate::power::Power;
use crate::sync::Changed;
use crate::workload::{self, PARTITION, PARTITION_DIR};
use crate::writer::{TAIL_CACHE, wall_ms};

/// Bytes a check reads at a time.
const READ_BYTES: usize = 1 << 20;

/// Everything acknowledged so far, by base offset: last offset and checksum.
type Acked = BTreeMap<Offset, (Offset, u32)>;

/// Runs the cycles with the arguments after `run`, and prints a summary.
pub(crate) fn main(args: &[String]) -> Result<(), Failure> {
    let options = Options::parse(Target::Log, args)?;
    plan::begin(&options)?;
    Run::start(options)?.run()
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
    power: Option<Power>,
    /// The data directory the writer is given.
    data: PathBuf,
    ack_log: File,
    acked: Acked,
    /// The log's start offset at the last check.
    start: Offset,
    totals: Totals,
}

impl Crash for Run {
    fn options(&self) -> &Options {
        &self.options
    }

    fn totals(&self) -> &Totals {
        &self.totals
    }

    fn cycle(&mut self, kill: KillPoint, seed: u64) -> Result<(), Failure> {
        if let Some(power) = &mut self.power {
            power.arm(kill, seed)?;
        }
        let mut writer = self.spawn(seed)?;
        let ended = self.kill_at(&mut writer, kill)?;
        self.totals.acks += writer.acks;
        if !writer.opened {
            self.totals.killed_opening += 1;
        }
        let fs_stopped = match &mut self.power {
            Some(power) => power.lose(seed)?,
            None => false,
        };
        if fs_stopped {
            self.totals.torn += 1;
        }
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

    fn end(&mut self) -> Result<String, Failure> {
        Ok(format!("log starts at {}", self.start))
    }
}

impl Run {
    fn start(options: Options) -> Result<Self, Failure> {
        let power = match &options.lazyfs {
            Some(binary) => Some(Power::start(binary, &options.work)?),
            None => None,
        };
        let data = match &power {
            Some(power) => power.data().to_owned(),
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
            power,
            data,
            ack_log,
            acked: Acked::new(),
            start: Offset::ZERO,
            totals: Totals::default(),
        })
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
        if self.options.drop_dir_sync {
            command.arg("--drop-dir-sync");
        }
        if let Some(power) = &self.power {
            command.arg("--journal").arg(power.journal());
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

    /// Opens the log as a restart would and checks it: every acknowledged
    /// batch still there, every batch it returns the one written at its
    /// offset, and retention never past its limit. Returns the log's start
    /// offset.
    fn check(&mut self) -> Result<Offset, Failure> {
        let rt = runtime(self.options.driver).map_err(|e| format!("no runtime: {e}"))?;
        let fs = Changed {
            buffered_reads: self.power.is_some(),
            ..Changed::new(CompioFs::new(&self.data))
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
            self.totals.checked += read_back(&mut log, &mut cache, &self.acked).await?;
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
}
