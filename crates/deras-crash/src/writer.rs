// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The writer process: opens the partition log in a data directory (or
//! creates it), then appends and commits batches until it is killed, and
//! acknowledges each committed batch on standard output.
//!
//! A line on standard output is written only after `commit` returned an
//! offset past the batch, which under `per-batch` fsync means the batch was
//! synced: this is the promise the run checks after every crash. The lines
//! are:
//!
//! - `ready <next offset>` once the log is open;
//! - `ack <base offset> <last offset> <checksum>` for each committed batch.
//!
//! The parent reads them through a pipe, so they outlive the process.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use deras_io::compio::{CompioFs, Driver, runtime};
use deras_io::{Fs, Instant, Rng, SeededRng};
use deras_proto::{Offset, Term};
use deras_storage::{IoBudget, PartitionLog, StorageError, TailCache};

use crate::args::Args;
use crate::sync::Changed;
use crate::workload::{self, PARTITION, PARTITION_DIR};

/// Rounds of appends a writer makes before it stops by itself, so a writer
/// whose parent died does not run forever.
const MAX_ROUNDS: u64 = 1_000_000;
/// Tail cache of the writer and of the checks.
pub(crate) const TAIL_CACHE: usize = 4 << 20;

/// The writer's settings, from its command line.
struct Options {
    data: PathBuf,
    driver: Driver,
    seed: u64,
    drop_data_sync: bool,
    buffered_reads: bool,
}

/// Runs the writer with the arguments after `write`.
pub(crate) fn main(args: &[String]) -> Result<(), String> {
    let mut args = Args::parse(args)?;
    let options = Options {
        data: args.path("data")?,
        driver: args.driver()?,
        seed: args.number("seed")?.unwrap_or(0),
        drop_data_sync: args.flag("drop-data-sync"),
        buffered_reads: args.flag("buffered-reads"),
    };
    args.finish()?;
    let rt = runtime(options.driver).map_err(|e| format!("no runtime: {e}"))?;
    let fs = Changed {
        fs: CompioFs::new(&options.data),
        drop_data_sync: options.drop_data_sync,
        buffered_reads: options.buffered_reads,
    };
    rt.block_on(write(fs, options.seed))
}

/// Milliseconds since the Unix epoch.
pub(crate) fn wall_ms() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Opens the log in the partition directory, or creates it where a crash
/// left no segment yet.
///
/// # Errors
///
/// What failed, for the parent to report.
pub(crate) async fn open_or_create<F: Fs + Clone>(
    fs: &F,
    cache: &mut TailCache,
) -> Result<PartitionLog<F>, String> {
    let dir = Path::new(PARTITION_DIR);
    match fs.create_dir(dir).await {
        Ok(()) => fs
            .sync_dir(Path::new(""))
            .await
            .map_err(|e| format!("the data directory does not sync: {e}"))?,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(format!("the partition directory cannot be made: {e}")),
    }
    let config = workload::log_config();
    match PartitionLog::open(fs.clone(), dir, PARTITION, config, wall_ms(), cache).await {
        Ok((log, _)) => Ok(log),
        // A crash after the directory was made and before the first segment
        // was synced into it.
        Err(StorageError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
            PartitionLog::create(fs.clone(), dir, PARTITION, config, wall_ms(), cache)
                .await
                .map_err(|e| format!("the log cannot be created: {e}"))
        }
        Err(e) => Err(format!("the log does not open: {e}")),
    }
}

/// Appends and commits until killed.
async fn write<F: Fs + Clone>(fs: F, seed: u64) -> Result<(), String> {
    let started = std::time::Instant::now();
    let now = || {
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        Instant::from_nanos(nanos)
    };
    let mut cache = TailCache::new(TAIL_CACHE);
    let mut log = open_or_create(&fs, &mut cache).await?;
    let mut out = io::stdout().lock();
    let failed_out = |e: io::Error| format!("standard output is gone: {e}");
    writeln!(out, "ready {}", log.next_offset()).map_err(failed_out)?;
    out.flush().map_err(failed_out)?;
    let Some(mut n) = workload::batch_at(log.next_offset()) else {
        return Err(format!(
            "the log ends at offset {}, inside a batch",
            log.next_offset()
        ));
    };
    let mut rng = SeededRng::new(seed);
    let retention = workload::retention();
    let rate = std::num::NonZeroU32::MAX;
    let mut budget = IoBudget::new(rate, rate);
    let mut waiting: Vec<(Offset, Offset, u32)> = Vec::new();
    for round in 0..MAX_ROUNDS {
        // Several batches per commit, as a group commit gets them.
        for _ in 0..=rng.below(4) {
            let values = workload::values(n);
            let mut batch = workload::encode(n, &values)?;
            let appended = log
                .append(&mut batch, Term::new(1), wall_ms(), &mut cache)
                .await
                .map_err(|e| format!("append of batch {n} failed: {e}"))?;
            if appended.base_offset != workload::offset_of(n) {
                return Err(format!(
                    "batch {n} was given offset {}, expected {}",
                    appended.base_offset,
                    workload::offset_of(n)
                ));
            }
            waiting.push((
                appended.base_offset,
                appended.last_offset,
                workload::checksum(&values),
            ));
            n += 1;
        }
        let committed = log
            .commit(now())
            .await
            .map_err(|e| format!("commit failed: {e}"))?;
        let mut acked = 0;
        for &(base, last, crc) in &waiting {
            if last >= committed {
                break;
            }
            writeln!(out, "ack {base} {last} {crc}").map_err(failed_out)?;
            acked += 1;
        }
        waiting.drain(..acked);
        out.flush().map_err(failed_out)?;
        if round % 4 == 0 {
            log.retain(&retention, wall_ms(), now(), &mut budget)
                .await
                .map_err(|e| format!("retention failed: {e}"))?;
        }
    }
    Ok(())
}
