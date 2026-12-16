// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads producer state snapshots that hold arbitrary or damaged bytes, as
//! after a bad disk (ADR 0011). Reading must return a snapshot or an error,
//! never panic, and a snapshot read back must encode to the same bytes.
//!
//! The first byte picks a mode. In even modes the rest of the input is the
//! file as it is. In odd modes the input describes producers and their
//! batches, which are encoded; up to three bits of the result are then
//! flipped. With no flip the snapshot must read back as written; with any,
//! it must be refused.

#![no_main]

use core::time::Duration;

use deras_proto::api::{ProducerEpoch, ProducerId, ProducerIdentity, Sequence};
use deras_proto::{Offset, PartitionUid};
use deras_storage::{ProducerEntry, ProducerSnapshot, WrittenBatch};
use libfuzzer_sys::fuzz_target;

const PARTITION: PartitionUid = PartitionUid::new(0x0086);
const OFFSET: Offset = Offset::new(1 << 40);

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

    fn u32(&mut self) -> u32 {
        u32::from_le_bytes([self.byte(), self.byte(), self.byte(), self.byte()])
    }
}

/// Producers with increasing IDs, each with one to five batches that
/// follow each other, all below [`OFFSET`].
fn entries(input: &mut Input<'_>) -> Vec<ProducerEntry> {
    let count = input.byte() % 32;
    let mut id = 0_u64;
    let mut offset = 0_u64;
    let mut entries = Vec::new();
    for _ in 0..count {
        id += u64::from(input.u32()) + 1;
        let (Some(producer), Some(epoch)) = (
            ProducerId::new(id),
            ProducerEpoch::new(u16::from(input.byte()) << 7),
        ) else {
            break;
        };
        let mut sequence = Sequence::new(input.u32() & Sequence::MAX.get())
            .unwrap_or(Sequence::ZERO);
        let mut batches = Vec::new();
        for _ in 0..=input.byte() % 5 {
            let records = u32::from(input.byte() % 16);
            let last = sequence.add(records);
            let base = offset;
            offset += u64::from(records) + 1 + u64::from(input.byte());
            batches.push(WrittenBatch::new(
                sequence,
                last,
                Offset::new(base),
                Offset::new(base + u64::from(records)),
            ));
            sequence = last.next();
        }
        let idle = Duration::from_millis(u64::from(input.u32()));
        entries.push(ProducerEntry::new(
            ProducerIdentity::new(producer, epoch),
            idle,
            batches,
        ));
    }
    entries
}

fuzz_target!(|data: &[u8]| {
    let mut input = Input(data);
    if input.byte() % 2 == 0 {
        if let Ok(snapshot) = ProducerSnapshot::decode(input.0, PARTITION, OFFSET) {
            let again = ProducerSnapshot::encode(PARTITION, OFFSET, &snapshot.entries);
            assert_eq!(again, input.0, "a snapshot read back encodes to the same bytes");
        }
        return;
    }
    let entries = entries(&mut input);
    let mut bytes = ProducerSnapshot::encode(PARTITION, OFFSET, &entries);
    let flips = input.byte() % 4;
    for _ in 0..flips {
        let bit = usize::try_from(input.u32()).unwrap_or(0) % (bytes.len() * 8);
        bytes[bit / 8] ^= 1 << (bit % 8);
    }
    let decoded = ProducerSnapshot::decode(&bytes, PARTITION, OFFSET);
    // Two flips of the same bit cancel out.
    if bytes == ProducerSnapshot::encode(PARTITION, OFFSET, &entries) {
        assert_eq!(decoded.map(|s| s.entries), Ok(entries));
    } else {
        assert!(decoded.is_err(), "a damaged snapshot is refused");
    }
});
