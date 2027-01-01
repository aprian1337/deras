// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What the writer writes, so that whoever checks a log can tell, for any
//! offset, what must be stored there.
//!
//! Batch `n` holds [`RECORDS`] records at offsets `n * RECORDS` onwards, and
//! its contents depend on `n` alone. A batch the writer appended but never
//! got acknowledged may be lost in a crash; the next writer then appends
//! batch `n` again at the same offset, with the same contents, so a batch
//! found in the log is always checked against the same expectation.

use std::num::NonZeroU64;

use deras_io::{Rng, SeededRng};
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, BatchView, Limits, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};
use deras_storage::{FsyncPolicy, LogConfig, Retention};

/// The partition every run writes.
pub(crate) const PARTITION: PartitionUid = PartitionUid::new(121);
/// Records in each batch.
pub(crate) const RECORDS: u64 = 4;
/// The partition's directory, under the data directory.
pub(crate) const PARTITION_DIR: &str = "p";
/// Largest batch the log accepts, so segments can be small.
const MAX_BATCH: u32 = 64 << 10;
/// Retention by size: segments past this many bytes of batches are deleted,
/// so a long run stays small and crashes also hit deletions.
const RETENTION_BYTES: u64 = 2 << 20;

/// The log's settings: `per-batch` fsync (PLAN 5.18 item 1), with small
/// segments and frequent recovery points, so a run of a few hundred batches
/// crosses every kind of write the log makes: appends, index and recovery
/// point writes, segment rolls with their directory syncs, and deletions.
pub(crate) fn log_config() -> LogConfig {
    let mut config = LogConfig::default();
    config.fsync = FsyncPolicy::PerBatch;
    config.segment.limits.max_batch_len = MAX_BATCH;
    config.segment.max_segment_bytes = 256 << 10;
    config.segment.write_buffer_bytes = 128 << 10;
    config.segment.preallocate_bytes = 64 << 10;
    config.segment.index_interval_bytes = 4 << 10;
    config.checkpoint_bytes = 32 << 10;
    config
}

/// Limits batches are read back with.
pub(crate) fn limits() -> Limits {
    log_config().segment.limits
}

/// Retention by size only, at [`RETENTION_BYTES`].
pub(crate) fn retention() -> Retention {
    Retention::new(None, NonZeroU64::new(RETENTION_BYTES))
}

/// The size limit retention keeps the log above once it deletes a segment.
pub(crate) const fn retention_bytes() -> u64 {
    RETENTION_BYTES
}

/// The batch whose first record is at `offset`, if a batch starts there.
pub(crate) const fn batch_at(offset: Offset) -> Option<u64> {
    if offset.get().is_multiple_of(RECORDS) {
        Some(offset.get() / RECORDS)
    } else {
        None
    }
}

/// The offset batch `n` starts at.
pub(crate) const fn offset_of(n: u64) -> Offset {
    Offset::new(n * RECORDS)
}

/// The value of record `i` of batch `n`: mostly small, sometimes several
/// blocks long, so batches cross block and buffer boundaries.
pub(crate) fn value(n: u64, i: u64) -> Vec<u8> {
    let mut rng = SeededRng::new(n.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ i);
    let len = if rng.chance(1, 32) {
        8 << 10
    } else {
        16 + rng.below(1 << 10)
    };
    let mut out = vec![0; usize::try_from(len).unwrap_or(16)];
    rng.fill_bytes(&mut out);
    out
}

/// The values of batch `n`'s records.
pub(crate) fn values(n: u64) -> Vec<Vec<u8>> {
    (0..RECORDS).map(|i| value(n, i)).collect()
}

/// The checksum the writer acknowledges batch `n` with: CRC32C of its
/// values, in order.
pub(crate) fn checksum(values: &[Vec<u8>]) -> u32 {
    values
        .iter()
        .fold(0, |crc, v| crc32c::crc32c_append(crc, v))
}

/// Batch `n` as a producer sends it, with no position yet: the log sets
/// its offset and link.
///
/// # Errors
///
/// If the encoder refuses it, which would be a bug here.
pub(crate) fn encode(n: u64, values: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    let key = n.to_be_bytes();
    let records: Vec<Record<'_>> = (0_i32..)
        .zip(values)
        .map(|(delta, value)| Record {
            attributes: 0,
            timestamp_delta: i64::from(delta),
            offset_delta: delta,
            key: Some(&key),
            value: Some(value),
            headers: &[],
        })
        .collect();
    let last = i32::try_from(RECORDS - 1).map_err(|e| e.to_string())?;
    let ts = 1_700_000_000_000 + i64::try_from(n).map_err(|e| e.to_string())?;
    let info = BatchInfo {
        base_offset: Offset::ZERO,
        term: Term::ZERO,
        prev_link: Link::new(0),
        partition_uid: PARTITION,
        attributes: Attributes::default(),
        last_offset_delta: last,
        base_timestamp: ts,
        max_timestamp: ts + i64::from(last),
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };
    let mut out = Vec::new();
    BatchEncoder::with_limits(limits())
        .encode(&info, &records, &mut out)
        .map_err(|e| format!("batch {n} does not encode: {e}"))?;
    Ok(out)
}

/// Checks a batch read back from the log against what the writer wrote
/// there, and returns its checksum.
///
/// # Errors
///
/// What differs.
pub(crate) fn check(view: &BatchView<'_>, scratch: &mut Vec<u8>) -> Result<u32, String> {
    let base = view.base_offset();
    let Some(n) = batch_at(base) else {
        return Err(format!(
            "a batch starts at offset {base}, between two batches"
        ));
    };
    let expected = values(n);
    if u64::try_from(view.record_count()).ok() != Some(RECORDS) {
        return Err(format!(
            "the batch at offset {base} holds {} records, expected {RECORDS}",
            view.record_count()
        ));
    }
    let records = view
        .records(scratch, &limits())
        .map_err(|e| format!("the batch at offset {base} does not decode: {e}"))?;
    let mut found = 0;
    for (record, want) in records.zip(&expected) {
        let record =
            record.map_err(|e| format!("a record at offset {base} does not decode: {e}"))?;
        if record.value != Some(want.as_slice()) {
            return Err(format!(
                "record {} of the batch at offset {base} holds other bytes than were written",
                record.offset_delta
            ));
        }
        found += 1;
    }
    if found != expected.len() {
        return Err(format!(
            "the batch at offset {base} returned {found} records, expected {RECORDS}"
        ));
    }
    Ok(checksum(&expected))
}

#[cfg(test)]
mod tests {
    use deras_proto::batch::{Decoded, decode};

    use super::*;

    #[test]
    fn a_batch_reads_back_as_the_batch_it_was() {
        for n in [0, 1, 7, 1000] {
            let values = values(n);
            let mut bytes = encode(n, &values).unwrap();
            let header = bytes.first_chunk_mut().unwrap();
            deras_proto::batch::set_position(header, offset_of(n), Term::new(1), Link::new(0));
            let Ok(Decoded::Batch(view, _)) = decode(&bytes, PARTITION, &limits()) else {
                panic!("batch {n} does not decode");
            };
            assert_eq!(check(&view, &mut Vec::new()).unwrap(), checksum(&values));
        }
    }

    #[test]
    fn a_batch_at_another_offset_is_found_out() {
        let mut bytes = encode(3, &values(3)).unwrap();
        let header = bytes.first_chunk_mut().unwrap();
        deras_proto::batch::set_position(header, offset_of(4), Term::new(1), Link::new(0));
        let Ok(Decoded::Batch(view, _)) = decode(&bytes, PARTITION, &limits()) else {
            panic!("the batch does not decode");
        };
        assert!(check(&view, &mut Vec::new()).is_err());
    }

    #[test]
    fn the_settings_are_valid() {
        log_config().validate().unwrap();
        assert!(log_config().segment.max_segment_bytes > MAX_BATCH);
    }
}
