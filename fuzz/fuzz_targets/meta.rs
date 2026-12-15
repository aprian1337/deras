// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Opens metadata logs whose two copies hold arbitrary or damaged bytes, as
//! after a crash or a bad disk (ADR 0009). Opening must return an answer or
//! an error, never panic; an answer must leave both copies the same and
//! open again unchanged.
//!
//! The first byte picks a mode. In even modes the rest of the input becomes
//! the two copies as they are. In odd modes the input describes appends,
//! compactions, and a crash that keeps some writes and tears others, then
//! flips up to three bits in one copy: the log opened again must hold every
//! acknowledged record, and at most the one in flight besides.

#![no_main]

use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, OpenMode};
use deras_storage::{META_FILES, MetaError, MetaLog, Replay};
use libfuzzer_sys::fuzz_target;

const DIR: &str = "meta";

/// Reads the input from the front; past its end every read is zero.
struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let Some((&first, rest)) = self.0.split_first() else {
            return 0;
        };
        self.0 = rest;
        first
    }

    fn u16(&mut self) -> u16 {
        u16::from_le_bytes([self.byte(), self.byte()])
    }

    fn take(&mut self, len: usize) -> &[u8] {
        let (taken, rest) = self.0.split_at(len.min(self.0.len()));
        self.0 = rest;
        taken
    }
}

fn fs() -> MemFs {
    let fs = MemFs::new();
    block_on(async {
        fs.create_dir(Path::new(DIR)).await.unwrap();
        fs.sync_dir(Path::new("")).await.unwrap();
    });
    fs
}

fn read(fs: &MemFs, i: usize) -> Option<Vec<u8>> {
    block_on(async {
        let file = fs
            .open(&Path::new(DIR).join(META_FILES[i]), OpenMode::Existing)
            .await
            .ok()?;
        let len = usize::try_from(file.size().await.unwrap()).unwrap();
        let mut bytes = Vec::with_capacity(len);
        while bytes.len() < len {
            let at = bytes.len() as u64;
            let (read, back) = file.read_at(bytes, at).await;
            bytes = back;
            assert!(read.unwrap() > 0, "a read inside the file returns bytes");
        }
        Some(bytes)
    })
}

fn write(fs: &MemFs, i: usize, bytes: &[u8]) {
    block_on(async {
        let file = fs
            .open(&Path::new(DIR).join(META_FILES[i]), OpenMode::Create)
            .await
            .unwrap();
        let (result, _) = deras_io::write_all_at(&file, bytes.to_vec(), 0).await;
        result.unwrap();
        file.set_len(bytes.len() as u64).await.unwrap();
        file.sync_data().await.unwrap();
    });
}

/// Opens the log and checks that an answer is a stable one.
fn open(fs: &MemFs) -> Result<Replay, MetaError> {
    let (_, replay) = block_on(MetaLog::open(fs.clone(), DIR))?;
    let copies = (read(fs, 0), read(fs, 1));
    assert_eq!(copies.0, copies.1, "recovery leaves both copies the same");
    let (_, again) = block_on(MetaLog::open(fs.clone(), DIR)).expect("a repaired log opens");
    assert_eq!(again.repaired, [false, false], "a repaired log needs no repair");
    assert_eq!((&again.snapshot, &again.entries), (&replay.snapshot, &replay.entries));
    Ok(replay)
}

/// The records a replay stands for: a snapshot holds them one per byte
/// pair, as the workload writes it.
fn records(replay: &Replay) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = replay
        .snapshot
        .iter()
        .flat_map(|s| s.chunks(2).map(<[u8]>::to_vec))
        .collect();
    out.extend(replay.entries.iter().cloned());
    out
}

fn raw(mut input: Input<'_>) {
    let fs = fs();
    let len = usize::from(input.u16());
    let first = input.take(len).to_vec();
    let second = input.0.to_vec();
    write(&fs, 0, &first);
    if !second.is_empty() || len % 2 == 0 {
        write(&fs, 1, &second);
    }
    drop(open(&fs));
}

fn crashed(mut input: Input<'_>) {
    let fs = fs();
    let ops = usize::from(input.byte() % 64);
    let halt = u64::from(input.u16() % 512);
    fs.faults().halt_after(halt);
    // Every record passed to an append, the last perhaps not acknowledged.
    let mut written: Vec<Vec<u8>> = Vec::new();
    let mut acked = 0;
    let created = block_on(async {
        let mut log = MetaLog::create(fs.clone(), DIR).await.ok()?;
        for i in 0..ops {
            let op = input.byte();
            if op % 5 == 0 && acked > 0 {
                // Each record is two bytes, so the snapshot splits back.
                if log.compact(&written[..acked].concat()).await.is_err() {
                    break;
                }
                continue;
            }
            let record = [op, u8::try_from(i).unwrap()];
            written.push(record.to_vec());
            if log.append(&record).await.is_err() {
                break;
            }
            acked = written.len();
        }
        Some(())
    });
    let mut keep = Input(input.take(64));
    fs.crash_with(16, || keep.byte() % 2 == 0);
    let which = usize::from(input.byte() % 2);
    if let Some(mut bytes) = read(&fs, which) {
        for _ in 0..input.byte() % 4 {
            if bytes.is_empty() {
                break;
            }
            let at = usize::from(input.u16()) % bytes.len();
            bytes[at] ^= 1 << (input.byte() % 8);
        }
        write(&fs, which, &bytes);
    }
    match open(&fs) {
        Ok(replay) => {
            let held = records(&replay);
            assert!(
                held.len() >= acked && held.len() <= written.len(),
                "held {} records, {acked} acknowledged, {} attempted",
                held.len(),
                written.len()
            );
            assert_eq!(held, written[..held.len()]);
        }
        Err(MetaError::Missing) if created.is_none() => {}
        Err(e) => panic!("damage to one copy is repaired from the other: {e}"),
    }
}

fuzz_target!(|data: &[u8]| {
    let mut input = Input(data);
    if input.byte() % 2 == 0 {
        raw(input);
    } else {
        crashed(input);
    }
});
