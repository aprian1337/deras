// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The idempotent producer fields of a batch (ADR 0011).

use super::encode::put;
use super::{BODY_FIXED_LEN, BatchError, HEADER_LEN, MIN_BATCH_LEN, at, field, header_crc};
use crate::api::{ProducerEpoch, ProducerId, ProducerIdentity, Sequence};

/// The records of one idempotent producer's batch: who wrote them and which
/// sequences they carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerBatch {
    /// The producer's ID and epoch.
    pub producer: ProducerIdentity,
    /// The sequence of the first record.
    pub first: Sequence,
    /// The sequence of the last record.
    pub last: Sequence,
}

impl ProducerBatch {
    /// A batch of `producer` with sequences `first` to `first + last_offset_delta`.
    #[must_use]
    pub const fn new(producer: ProducerIdentity, first: Sequence, last_offset_delta: u32) -> Self {
        Self {
            producer,
            first,
            last: first.add(last_offset_delta),
        }
    }
}

/// Reads the producer fields of the batch at the start of `batch`: `None`
/// for a batch with no idempotent producer (`producer_id` -1), or the
/// producer and the sequences its records take.
///
/// Only the fields are read: the checksums are not verified, so the answer
/// is a claim until [`decode`](super::decode) or an append checks the batch.
/// This lets a partition look up the producer before it pays for the body
/// checksum, which the append computes anyway.
///
/// A batch either has no producer, with `producer_id`, `producer_epoch` and
/// `base_sequence` all -1, or has one, with each in its range; the sequences
/// of its records follow `base_sequence` by `last_offset_delta`, past
/// [`Sequence::MAX`] from [`Sequence::ZERO`] again.
///
/// # Errors
///
/// [`BatchError::TooShort`] if `batch` cannot hold the fixed fields, and
/// [`BatchError::ProducerFields`] if the fields are none of the above.
pub fn producer_of(batch: &[u8]) -> Result<Option<ProducerBatch>, BatchError> {
    let Some(fixed) = batch
        .get(HEADER_LEN..)
        .and_then(<[u8]>::first_chunk::<BODY_FIXED_LEN>)
    else {
        let length = u32::try_from(batch.len().min(MIN_BATCH_LEN)).unwrap_or(0);
        return Err(BatchError::TooShort { length });
    };
    let producer_id = i64::from_be_bytes(field(fixed, at::body::PRODUCER_ID));
    let producer_epoch = i16::from_be_bytes(field(fixed, at::body::PRODUCER_EPOCH));
    let base_sequence = i32::from_be_bytes(field(fixed, at::body::BASE_SEQUENCE));
    let last_offset_delta = i32::from_be_bytes(field(fixed, at::body::LAST_OFFSET_DELTA));
    let invalid = BatchError::ProducerFields {
        producer_id,
        producer_epoch,
        base_sequence,
    };
    if (producer_id, producer_epoch, base_sequence) == (-1, -1, -1) {
        return Ok(None);
    }
    let id = u64::try_from(producer_id).ok().and_then(ProducerId::new);
    let epoch = u16::try_from(producer_epoch)
        .ok()
        .and_then(ProducerEpoch::new);
    let first = u32::try_from(base_sequence).ok().and_then(Sequence::new);
    let (Some(id), Some(epoch), Some(first)) = (id, epoch, first) else {
        return Err(invalid);
    };
    // A batch's records span at least one offset; decode checks the rest.
    let Ok(delta) = u32::try_from(last_offset_delta) else {
        return Err(invalid);
    };
    Ok(Some(ProducerBatch::new(
        ProducerIdentity { id, epoch },
        first,
        delta,
    )))
}

/// Gives the whole batch in `batch` another producer and first sequence, and
/// recomputes `body_crc` and `header_crc`: nothing else in it changes.
///
/// A producer does this to a batch the server refused, before it sends the
/// batch again under a new identity (ADR 0011, ADR 0014).
///
/// # Panics
///
/// If `batch` is shorter than [`MIN_BATCH_LEN`]: the caller passes a batch
/// it encoded.
pub fn set_producer(batch: &mut [u8], producer: ProducerIdentity, first: Sequence) {
    assert!(
        batch.len() >= MIN_BATCH_LEN,
        "an encoded batch holds its header and fixed body fields"
    );
    let (header, body) = batch.split_at_mut(HEADER_LEN);
    let fields: [(usize, &[u8]); 3] = [
        // Both are below the sign bit, as their types keep them.
        (at::body::PRODUCER_ID, &producer.id.get().to_be_bytes()),
        (
            at::body::PRODUCER_EPOCH,
            &producer.epoch.get().to_be_bytes(),
        ),
        (at::body::BASE_SEQUENCE, &first.get().to_be_bytes()),
    ];
    for (at, bytes) in fields {
        body[at..at + bytes.len()].copy_from_slice(bytes);
    }
    let crc = crc32c::crc32c(body);
    let mut whole = [0; HEADER_LEN];
    whole.copy_from_slice(header);
    put(&mut whole, at::BODY_CRC, &crc.to_le_bytes());
    let crc = header_crc(&whole);
    put(&mut whole, at::HEADER_CRC, &crc.to_le_bytes());
    header.copy_from_slice(&whole);
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::batch::{
        Attributes, BatchEncoder, BatchInfo, Decoded, Limits, Link, Record, decode,
    };
    use crate::{Offset, PartitionUid, Term};

    fn batch(producer_id: i64, producer_epoch: i16, base_sequence: i32, records: u8) -> Vec<u8> {
        let partition = PartitionUid::new(3);
        let info = BatchInfo {
            base_offset: Offset::ZERO,
            term: Term::ZERO,
            prev_link: Link::genesis(partition),
            partition_uid: partition,
            attributes: Attributes::default(),
            last_offset_delta: i32::from(records) - 1,
            base_timestamp: 1,
            max_timestamp: 1,
            producer_id,
            producer_epoch,
            base_sequence,
        };
        let records: Vec<_> = (0..records)
            .map(|i| Record {
                attributes: 0,
                timestamp_delta: 0,
                offset_delta: i32::from(i),
                key: None,
                value: Some(b"v"),
                headers: &[],
            })
            .collect();
        let mut out = Vec::new();
        BatchEncoder::new()
            .encode(&info, &records, &mut out)
            .expect("a valid batch");
        out
    }

    fn identity(id: u64, epoch: u16) -> ProducerIdentity {
        ProducerIdentity {
            id: ProducerId::new(id).expect("an id"),
            epoch: ProducerEpoch::new(epoch).expect("an epoch"),
        }
    }

    #[test]
    fn a_batch_without_a_producer_has_none() {
        assert_eq!(producer_of(&batch(-1, -1, -1, 3)), Ok(None));
    }

    #[test]
    fn a_producer_batch_spans_its_records() {
        let found = producer_of(&batch(7, 2, 10, 3)).expect("valid fields");
        let expected = ProducerBatch {
            producer: identity(7, 2),
            first: Sequence::new(10).expect("a sequence"),
            last: Sequence::new(12).expect("a sequence"),
        };
        assert_eq!(found, Some(expected));
    }

    #[test]
    fn sequences_start_again_at_zero_after_the_largest() {
        let found = producer_of(&batch(7, 0, i32::MAX - 1, 4))
            .expect("valid fields")
            .expect("a producer");
        assert_eq!(
            found.first,
            Sequence::new(Sequence::MAX.get() - 1).expect("a sequence")
        );
        assert_eq!(found.last, Sequence::new(1).expect("a sequence"));
    }

    #[test]
    fn mixed_or_negative_fields_are_refused() {
        for (id, epoch, sequence) in [
            (-1, -1, 0),
            (-1, 0, -1),
            (0, -1, -1),
            (0, 0, -1),
            (0, -1, 0),
            (-1, 0, 0),
            (-2, 0, 0),
            (i64::MIN, 0, 0),
            (5, i16::MIN, 0),
            (5, 0, i32::MIN),
        ] {
            assert_eq!(
                producer_of(&batch(id, epoch, sequence, 1)),
                Err(BatchError::ProducerFields {
                    producer_id: id,
                    producer_epoch: epoch,
                    base_sequence: sequence,
                }),
                "{id} {epoch} {sequence}"
            );
        }
    }

    #[test]
    fn a_negative_last_offset_delta_is_refused() {
        let mut bytes = batch(1, 0, 0, 1);
        let at = HEADER_LEN + at::body::LAST_OFFSET_DELTA;
        bytes[at..at + 4].copy_from_slice(&(-1_i32).to_be_bytes());
        assert!(matches!(
            producer_of(&bytes),
            Err(BatchError::ProducerFields { .. })
        ));
    }

    #[test]
    fn a_buffer_too_short_for_the_fields_is_refused() {
        let bytes = batch(1, 0, 0, 1);
        for len in [0, HEADER_LEN, MIN_BATCH_LEN - 1] {
            assert!(
                matches!(producer_of(&bytes[..len]), Err(BatchError::TooShort { .. })),
                "{len}"
            );
        }
        assert!(producer_of(&bytes[..MIN_BATCH_LEN]).is_ok());
    }

    proptest! {
        #[test]
        fn the_fields_match_what_decode_reads(
            id in 0..=i64::MAX,
            epoch in 0..=i16::MAX,
            sequence in 0..=i32::MAX,
            records in 1_u8..20,
        ) {
            let bytes = batch(id, epoch, sequence, records);
            let Ok(Decoded::Batch(view, _)) = decode(&bytes, PartitionUid::new(3), &Limits::DEFAULT) else {
                panic!("an encoded batch decodes");
            };
            let found = producer_of(&bytes).expect("valid fields").expect("a producer");
            prop_assert_eq!(i64::try_from(found.producer.id.get()), Ok(view.producer_id()));
            prop_assert_eq!(i16::try_from(found.producer.epoch.get()), Ok(view.producer_epoch()));
            prop_assert_eq!(i32::try_from(found.first.get()), Ok(view.base_sequence()));
            let count = u32::try_from(view.last_offset_delta()).expect("a delta");
            prop_assert_eq!(found.last, found.first.add(count));
        }

        #[test]
        fn any_bytes_give_an_answer_without_panicking(bytes in proptest::collection::vec(any::<u8>(), 0..160)) {
            let _ = producer_of(&bytes);
        }
    }
}
