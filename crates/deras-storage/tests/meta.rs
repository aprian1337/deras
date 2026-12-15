// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The metadata log crashed at every point of a workload of appends and
//! compactions, with torn writes, and recovered: every acknowledged record
//! is there, in order, and at most the one in flight besides (ADR 0009).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly, as clippy.toml lets them"
)]

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{Fs, Rng, SeededRng};
use deras_storage::{MetaError, MetaLog, Replay};

const DIR: &str = "meta";

fn fs() -> MemFs {
    let fs = MemFs::new();
    block_on(async {
        fs.create_dir(Path::new(DIR)).await.unwrap();
        fs.sync_dir(Path::new("")).await.unwrap();
    });
    fs
}

/// Record `i`, long enough that some records span blocks.
fn record(i: usize) -> String {
    format!("record {i} {}", "x".repeat(i * 37 % 150))
}

/// A snapshot that stands for `records`.
fn snapshot(records: &[String]) -> Vec<u8> {
    records.join("\n").into_bytes()
}

/// The records a replay stands for.
fn records(replay: &Replay) -> Vec<String> {
    let mut out: Vec<String> = match &replay.snapshot {
        Some(s) if s.is_empty() => Vec::new(),
        Some(s) => String::from_utf8(s.clone())
            .unwrap()
            .split('\n')
            .map(str::to_owned)
            .collect(),
        None => Vec::new(),
    };
    out.extend(
        replay
            .entries
            .iter()
            .map(|e| String::from_utf8(e.clone()).unwrap()),
    );
    out
}

/// What a workload did before it stopped.
#[derive(Debug, Default)]
struct Run {
    created: bool,
    /// Records whose append returned.
    acked: usize,
    /// Records passed to an append, the last perhaps not acknowledged.
    attempted: usize,
    completed: bool,
}

/// Appends 40 records, compacting every 9, until the file system halts.
async fn workload(fs: &MemFs, run: &mut Run) -> Result<(), MetaError> {
    let mut log = MetaLog::create(fs.clone(), DIR).await?;
    run.created = true;
    let mut written = Vec::new();
    for i in 0..40 {
        let r = record(i);
        run.attempted = i + 1;
        log.append(r.as_bytes()).await?;
        written.push(r);
        run.acked = i + 1;
        if i % 9 == 8 {
            log.compact(&snapshot(&written)).await?;
        }
    }
    run.completed = true;
    Ok(())
}

fn expected(n: usize) -> Vec<String> {
    (0..n).map(record).collect()
}

/// Opens the log and checks it holds what `run` acknowledged, and at most
/// the record in flight besides.
fn check(fs: &MemFs, run: &Run, context: &str) -> Option<usize> {
    match block_on(MetaLog::open(fs.clone(), DIR)) {
        Ok((_, replay)) => {
            let held = records(&replay);
            assert!(
                held.len() >= run.acked && held.len() <= run.attempted.max(run.acked),
                "{context}: held {} of {} acked, {} attempted",
                held.len(),
                run.acked,
                run.attempted
            );
            assert_eq!(held, expected(held.len()), "{context}");
            Some(held.len())
        }
        Err(MetaError::Missing) if !run.created => None,
        Err(e) => panic!("{context}: {e}"),
    }
}

fn crash_everywhere(seed: u64, torn: bool) {
    let mut rng = SeededRng::new(seed);
    for halt in 0..100_000 {
        let fs = fs();
        fs.faults().halt_after(halt);
        let mut run = Run::default();
        let _ = block_on(workload(&fs, &mut run));
        let context = format!("seed {seed}, torn {torn}, halt after {halt}");
        let crash = |rng: &mut SeededRng| {
            if torn {
                fs.crash_with(64, || rng.chance(1, 2));
            } else {
                fs.crash();
            }
        };
        crash(&mut rng);
        if rng.chance(1, 3) {
            // The first recovery is cut short too.
            fs.faults().halt_after(rng.below(8));
            drop(block_on(MetaLog::open(fs.clone(), DIR)));
            crash(&mut rng);
        }
        if let Some(held) = check(&fs, &run, &context) {
            // Recovery left both copies whole: a second recovery changes
            // nothing, and appends go on.
            block_on(async {
                let (mut log, replay) = MetaLog::open(fs.clone(), DIR).await.unwrap();
                assert_eq!(replay.repaired, [false, false], "{context}");
                log.append(record(held).as_bytes()).await.unwrap();
            });
            fs.crash();
            let (_, replay) = block_on(MetaLog::open(fs.clone(), DIR)).unwrap();
            assert_eq!(records(&replay), expected(held + 1), "{context}");
        }
        if run.completed {
            assert!(halt > 100, "the workload changes files many times");
            return;
        }
    }
    panic!("seed {seed}: the workload never completed");
}

#[test]
fn every_acknowledged_record_survives_any_crash() {
    crash_everywhere(0, false);
    for seed in 0..4 {
        crash_everywhere(seed, true);
    }
}

#[test]
fn a_compacted_log_survives_a_crash_and_keeps_compacting() {
    let fs = fs();
    let mut run = Run::default();
    block_on(workload(&fs, &mut run)).unwrap();
    fs.crash();
    let (mut log, replay) = block_on(MetaLog::open(fs.clone(), DIR)).unwrap();
    assert_eq!(records(&replay), expected(40));
    assert!(replay.snapshot.is_some());
    assert!(replay.entries.len() < 9);
    block_on(log.compact(&snapshot(&expected(40)))).unwrap();
    fs.crash();
    let (_, replay) = block_on(MetaLog::open(fs.clone(), DIR)).unwrap();
    assert_eq!((records(&replay), replay.entries.len()), (expected(40), 0));
}
