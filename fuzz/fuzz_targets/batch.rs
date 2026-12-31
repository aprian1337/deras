// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to the record batch decoder as if they came off a
//! disk or a socket. It must never panic, and every batch whose records all
//! read must encode again to the same records: to the same bytes when they
//! are not compressed.
//!
//! The first byte picks a mode. In odd modes the target sets `batch_len` and
//! both checksums to match the rest of the input, so the fuzzer reaches the
//! records and the decompressors instead of stopping at a checksum.
//!
//! LZ4 records are read by the crate's own frame reader, which writes into
//! the caller's buffer; whatever it accepts must read the same through
//! `lz4_flex`'s frame reader, the reference.

#![no_main]

use deras_proto::PartitionUid;
use std::io::Read;

use deras_proto::batch::{
    BatchEncoder, BatchInfo, BatchView, Compression, Decoded, HEADER_LEN, Header, Limits,
    MIN_BATCH_LEN, Record, RecordView, decode, set_position, set_synced_before,
};
use libfuzzer_sys::fuzz_target;

/// Small enough that the fuzzer reaches the limits often.
const LIMITS: Limits = Limits {
    max_batch_len: 1 << 20,
    max_records_len: 1 << 20,
    max_compression_ratio: 1024,
    ratio_free_len: 1 << 20,
};

fn fix_checksums(bytes: &mut [u8]) {
    let Ok(len) = u32::try_from(bytes.len()) else {
        return;
    };
    bytes[8..12].copy_from_slice(&len.to_le_bytes());
    let body_crc = crc32c(&bytes[HEADER_LEN..]);
    bytes[16..20].copy_from_slice(&body_crc.to_le_bytes());
    let header: &mut [u8; HEADER_LEN] = bytes.first_chunk_mut().unwrap();
    // set_position recomputes header_crc; keep the position as it is.
    let view = header.to_owned();
    let field = |at: usize| u64::from_le_bytes(view[at..at + 8].try_into().unwrap());
    set_position(
        header,
        deras_proto::Offset::new(field(24)),
        deras_proto::Term::new(field(32)),
        deras_proto::batch::Link::new(field(40)),
    );
}

/// CRC32C, bit by bit, so the target does not trust the code it tests.
fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82f6_3b78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

fn info(view: &BatchView<'_>) -> BatchInfo {
    BatchInfo {
        base_offset: view.base_offset(),
        term: view.term(),
        prev_link: view.prev_link(),
        partition_uid: view.partition_uid(),
        attributes: view.attributes(),
        last_offset_delta: view.last_offset_delta(),
        base_timestamp: view.base_timestamp(),
        max_timestamp: view.max_timestamp(),
        producer_id: view.producer_id(),
        producer_epoch: view.producer_epoch(),
        base_sequence: view.base_sequence(),
    }
}

fn read_all<'a: 's, 's>(
    view: &BatchView<'a>,
    scratch: &'s mut Vec<u8>,
) -> Option<Vec<RecordView<'s>>> {
    view.records(scratch, &LIMITS)
        .ok()?
        .collect::<Result<_, _>>()
        .ok()
}

/// Encodes the records again and checks the result.
fn check_re_encoding(view: &BatchView<'_>, bytes: &[u8]) {
    let mut scratch = Vec::new();
    let Some(records) = read_all(view, &mut scratch) else {
        return;
    };
    let mut header_lists: Vec<Vec<Header<'_>>> = vec![Vec::new(); records.len()];
    let owned: Vec<Record<'_>> = records
        .iter()
        .zip(header_lists.iter_mut())
        .map(|(record, headers)| record.to_record(headers))
        .collect();
    let mut wire = Vec::new();
    if BatchEncoder::new()
        .encode(&info(view), &owned, &mut wire)
        .is_err()
    {
        // A batch over the default limits, or one that compresses better than
        // the original encoder managed.
        return;
    }
    // The log says that a batch was synced before, not the encoder.
    if let Some(header) = wire.first_chunk_mut() {
        set_synced_before(header, view.synced_before());
        set_position(header, view.base_offset(), view.term(), view.prev_link());
    }
    let Ok(Decoded::Batch(again, _)) = decode(&wire, view.partition_uid(), &Limits::DEFAULT) else {
        panic!("a re-encoded batch does not decode");
    };
    if view.attributes().compression() == Ok(Compression::None)
        && again.has_queue_fields() == view.has_queue_fields()
    {
        assert_eq!(
            wire, bytes,
            "an uncompressed batch re-encodes to its own bytes"
        );
    }
    let mut again_scratch = Vec::new();
    let again_records = read_all(&again, &mut again_scratch).expect("re-encoded records read");
    assert_eq!(again_records, records);
}

/// Records the crate's LZ4 reader accepts read the same through `lz4_flex`.
fn check_lz4(view: &BatchView<'_>, compressed: &[u8]) {
    if view.attributes().compression() != Ok(Compression::Lz4) {
        return;
    }
    let mut ours = Vec::new();
    // Records that do not decompress, or not within the limits, fail here
    // and are not compared.
    if view.records(&mut ours, &LIMITS).is_err() {
        return;
    }
    let mut reference = Vec::new();
    let read = lz4_flex::frame::FrameDecoder::new(compressed).read_to_end(&mut reference);
    assert!(read.is_ok(), "the reference refuses records the crate accepts");
    assert_eq!(ours, reference, "the two LZ4 readers disagree");
}

fuzz_target!(|data: &[u8]| {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let mut bytes = rest.to_vec();
    if mode & 1 == 1 && bytes.len() >= MIN_BATCH_LEN {
        fix_checksums(&mut bytes);
    }
    let partition = bytes
        .get(48..64)
        .and_then(|uid| uid.try_into().ok())
        .map_or(PartitionUid::new(0), PartitionUid::from_le_bytes);
    match decode(&bytes, partition, &LIMITS) {
        Ok(Decoded::Batch(view, used)) => {
            assert!((MIN_BATCH_LEN..=bytes.len()).contains(&used));
            let _ = view.validate(&mut Vec::new(), &LIMITS);
            check_lz4(&view, &bytes[MIN_BATCH_LEN..used]);
            check_re_encoding(&view, &bytes[..used]);
        }
        Ok(Decoded::Incomplete { needed }) => assert!(needed > bytes.len()),
        Err(_) => {}
    }
});
