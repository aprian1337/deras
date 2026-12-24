// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Batches as a producer sends them, for tests, the simulator and the
//! benchmarks.

use deras_proto::batch::reserved;
use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, EncodeError, Header, Link, Record};
use deras_proto::{Offset, PartitionUid, Term};

/// Who sent a batch, for the idempotent producer (ADR 0011).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct From {
    /// The producer ID.
    pub id: i64,
    /// Its epoch.
    pub epoch: i16,
    /// The sequence of the batch's first record.
    pub sequence: i32,
}

/// A batch for `partition` with one record per subject, each with
/// `value`, stamped at `at_ms`, from `from` if given, with its position
/// unset as a producer sends it.
///
/// # Errors
///
/// [`EncodeError`] if the records do not fit a batch.
pub fn batch(
    partition: PartitionUid,
    subjects: &[&str],
    value: &[u8],
    at_ms: i64,
    from: Option<From>,
) -> Result<Vec<u8>, EncodeError> {
    let headers: Vec<[Header<'_>; 1]> = subjects
        .iter()
        .map(|subject| {
            [Header {
                key: reserved::SUBJECT,
                value: Some(subject.as_bytes()),
            }]
        })
        .collect();
    let records: Vec<Record<'_>> = headers
        .iter()
        .enumerate()
        .map(|(i, headers)| Record {
            attributes: 0,
            timestamp_delta: 0,
            offset_delta: i32::try_from(i).unwrap_or(i32::MAX),
            key: None,
            value: Some(value),
            headers,
        })
        .collect();
    let (id, epoch, sequence) = from.map_or((-1, -1, -1), |f| (f.id, f.epoch, f.sequence));
    let info = BatchInfo {
        base_offset: Offset::ZERO,
        term: Term::ZERO,
        prev_link: Link::new(0),
        partition_uid: partition,
        attributes: Attributes::default(),
        last_offset_delta: i32::try_from(subjects.len().saturating_sub(1)).unwrap_or(i32::MAX),
        base_timestamp: at_ms,
        max_timestamp: at_ms,
        producer_id: id,
        producer_epoch: epoch,
        base_sequence: sequence,
    };
    let mut out = Vec::new();
    BatchEncoder::new().encode(&info, &records, &mut out)?;
    Ok(out)
}
