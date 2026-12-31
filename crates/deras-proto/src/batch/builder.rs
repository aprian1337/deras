// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Building a batch one record at a time, as a producer does.

use super::encode::{header_of, write_body_fixed};
use super::record::Fields;
use super::{
    Attributes, BODY_FIXED_LEN, BatchEncoder, BatchInfo, Compression, EncodeError, HEADER_LEN,
    Header, Link, MIN_BATCH_LEN, compression, reserved,
};
use crate::api::{ProducerIdentity, Sequence};
use crate::{Offset, PartitionUid, Term};

/// A record to add to a [`BatchBuilder`]. Its headers are passed beside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewRecord<'a> {
    /// When the record was made, in milliseconds since the Unix epoch.
    pub timestamp_ms: i64,
    /// The record key, or `None` for null.
    pub key: Option<&'a [u8]>,
    /// The record value, or `None` for null.
    pub value: Option<&'a [u8]>,
}

/// What a producer decides when it closes a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seal {
    /// The partition the batch goes to.
    pub partition_uid: PartitionUid,
    /// The codec to try. A batch it does not make smaller is sent as it is.
    pub compression: Compression,
    /// The idempotent producer and the sequence of the batch's first record.
    pub producer: Option<(ProducerIdentity, Sequence)>,
}

/// Collects records into one batch, each encoded once, straight into the
/// buffer the batch is made of.
///
/// Records get the offsets 0, 1, 2 and on within the batch; the server gives
/// the batch its place in the partition ([`set_position`](super::set_position)).
///
/// ```
/// use deras_proto::batch::{
///     BatchBuilder, BatchEncoder, Compression, Decoded, Header, Limits, NewRecord, Seal, decode,
/// };
/// use deras_proto::PartitionUid;
///
/// let mut builder = BatchBuilder::new();
/// let subject = [Header { key: b"__deras.subject", value: Some(b"orders.eu") }];
/// for total in [b"12", b"30"] {
///     let record = NewRecord { timestamp_ms: 1_700_000_000_000, key: None, value: Some(total) };
///     builder.push(&record, subject.iter().copied())?;
/// }
/// assert_eq!(builder.record_count(), 2);
///
/// let partition = PartitionUid::new(7);
/// let seal = Seal { partition_uid: partition, compression: Compression::None, producer: None };
/// let batch = builder.finish(&seal, &mut BatchEncoder::new())?;
/// let Ok(Decoded::Batch(view, _)) = decode(&batch, partition, &Limits::DEFAULT) else {
///     panic!("a batch the builder made decodes");
/// };
/// assert_eq!(view.record_count(), 2);
/// # Ok::<(), deras_proto::batch::EncodeError>(())
/// ```
#[derive(Debug, Default)]
pub struct BatchBuilder {
    /// Room for the header and the fixed body fields, then the records.
    /// Empty until the first record.
    buf: Vec<u8>,
    count: i32,
    base_timestamp: i64,
    max_timestamp: i64,
    queue_fields: bool,
}

impl BatchBuilder {
    /// A batch with no records yet.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            buf: Vec::new(),
            count: 0,
            base_timestamp: 0,
            max_timestamp: 0,
            queue_fields: false,
        }
    }

    /// A batch with no records yet, and room for one of `bytes`, so that it
    /// does not move as it grows.
    #[must_use]
    pub fn with_capacity(bytes: usize) -> Self {
        Self {
            buf: Vec::with_capacity(bytes),
            ..Self::new()
        }
    }

    /// The records added so far.
    #[must_use]
    pub fn record_count(&self) -> u32 {
        // Counted up from zero, so never negative.
        self.count.unsigned_abs()
    }

    /// Whether no record was added yet.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Bytes the batch takes as it stands, before compression, with its
    /// header.
    #[must_use]
    pub fn batch_len(&self) -> usize {
        self.buf.len().max(MIN_BATCH_LEN)
    }

    fn fields<'a>(&self, record: &NewRecord<'a>) -> Fields<'a> {
        Fields {
            attributes: 0,
            timestamp_delta: if self.count == 0 {
                0
            } else {
                record.timestamp_ms.saturating_sub(self.base_timestamp)
            },
            offset_delta: self.count,
            key: record.key,
            value: record.value,
        }
    }

    /// Bytes `record` would add to the batch, before compression.
    ///
    /// # Errors
    ///
    /// [`EncodeError::FieldTooLong`] if a field does not fit Kafka's 32-bit
    /// lengths.
    pub fn len_of<'h>(
        &self,
        record: &NewRecord<'_>,
        headers: impl ExactSizeIterator<Item = Header<'h>>,
    ) -> Result<usize, EncodeError> {
        self.fields(record).encoded_len(headers)
    }

    /// Adds `record` with `headers` and returns its place in the batch.
    ///
    /// # Errors
    ///
    /// [`EncodeError::FieldTooLong`] if a field or the record count does not
    /// fit Kafka's 32-bit counts. The batch is unchanged then.
    pub fn push<'h>(
        &mut self,
        record: &NewRecord<'_>,
        headers: impl ExactSizeIterator<Item = Header<'h>> + Clone,
    ) -> Result<u32, EncodeError> {
        let next = self.count.checked_add(1).ok_or(EncodeError::FieldTooLong)?;
        let fields = self.fields(record);
        if self.buf.is_empty() {
            self.buf.resize(MIN_BATCH_LEN, 0);
        }
        let queue_fields = headers.clone().any(|h| reserved::is_queue_field(h.key));
        // `write` checks every length before it appends the first byte.
        fields.write(headers, &mut self.buf)?;
        if self.count == 0 {
            self.base_timestamp = record.timestamp_ms;
            self.max_timestamp = record.timestamp_ms;
        }
        self.max_timestamp = self.max_timestamp.max(record.timestamp_ms);
        self.queue_fields |= queue_fields;
        let index = self.record_count();
        self.count = next;
        Ok(index)
    }

    /// Closes the batch and returns its bytes, ready to send. The builder is
    /// empty again and keeps its buffer when the batch was compressed.
    ///
    /// Records the codec does not make smaller, or that would compress past
    /// the ratio readers accept, are sent uncompressed. `encoder` holds what
    /// compression reuses between batches, and the limits.
    ///
    /// # Errors
    ///
    /// [`EncodeError::TooLong`] if the batch is over the encoder's limits.
    /// The builder is empty then too: the batch can never be sent.
    pub fn finish(
        &mut self,
        seal: &Seal,
        encoder: &mut BatchEncoder,
    ) -> Result<Vec<u8>, EncodeError> {
        let Self {
            mut buf,
            count,
            base_timestamp,
            max_timestamp,
            queue_fields,
        } = core::mem::take(self);
        if buf.is_empty() {
            buf.resize(MIN_BATCH_LEN, 0);
        }
        let limits = encoder.limits;
        let max_records = usize::try_from(limits.max_records_len).unwrap_or(usize::MAX);
        let records_len = buf.len() - MIN_BATCH_LEN;
        if records_len > max_records {
            return Err(EncodeError::TooLong {
                len: records_len,
                max: max_records,
            });
        }
        let mut codec = Compression::None;
        if !matches!(seal.compression, Compression::None) {
            let mut packed = Vec::with_capacity(MIN_BATCH_LEN + records_len / 2);
            packed.resize(MIN_BATCH_LEN, 0);
            compression::compress(
                seal.compression,
                &buf[MIN_BATCH_LEN..],
                &mut packed,
                &mut encoder.lz4,
            );
            let compressed = packed.len() - MIN_BATCH_LEN;
            if compressed < records_len && records_len <= limits.inflated_limit(compressed) {
                codec = seal.compression;
                core::mem::swap(&mut buf, &mut packed);
                // Keep the larger buffer for the next batch's records.
                packed.clear();
                self.buf = packed;
            }
        }
        let max_batch = usize::try_from(limits.max_batch_len).unwrap_or(usize::MAX);
        if buf.len() > max_batch {
            return Err(EncodeError::TooLong {
                len: buf.len(),
                max: max_batch,
            });
        }
        let (producer_id, producer_epoch, base_sequence) = seal
            .producer
            .map_or((-1, -1, -1), |(producer, first)| raw(producer, first));
        let info = BatchInfo {
            base_offset: Offset::ZERO,
            term: Term::ZERO,
            prev_link: Link::new(0),
            partition_uid: seal.partition_uid,
            attributes: Attributes::default().with_compression(codec),
            last_offset_delta: (count - 1).max(0),
            base_timestamp,
            max_timestamp,
            producer_id,
            producer_epoch,
            base_sequence,
        };
        let mut fixed = Vec::with_capacity(BODY_FIXED_LEN);
        write_body_fixed(&mut fixed, &info, count);
        buf[HEADER_LEN..MIN_BATCH_LEN].copy_from_slice(&fixed);
        let (header, _) = header_of(&info, &buf[HEADER_LEN..], queue_fields);
        buf[..HEADER_LEN].copy_from_slice(&header);
        Ok(buf)
    }
}

/// The producer fields as a batch holds them. The types keep each value
/// within its signed field.
fn raw(producer: ProducerIdentity, first: Sequence) -> (i64, i16, i32) {
    (
        i64::try_from(producer.id.get()).unwrap_or(i64::MAX),
        i16::try_from(producer.epoch.get()).unwrap_or(i16::MAX),
        i32::try_from(first.get()).unwrap_or(i32::MAX),
    )
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::api::{ProducerEpoch, ProducerId};
    use crate::batch::{Decoded, Limits, Record, decode, producer_of, set_producer};

    const PARTITION: PartitionUid = PartitionUid::new(3);

    fn producer(id: u64, epoch: u16) -> ProducerIdentity {
        ProducerIdentity {
            id: ProducerId::new(id).unwrap(),
            epoch: ProducerEpoch::new(epoch).unwrap(),
        }
    }

    fn seal(compression: Compression) -> Seal {
        Seal {
            partition_uid: PARTITION,
            compression,
            producer: Some((producer(9, 2), Sequence::new(40).unwrap())),
        }
    }

    fn text(value: &[u8]) -> NewRecord<'_> {
        NewRecord {
            timestamp_ms: 5,
            key: None,
            value: Some(value),
        }
    }

    const NONE: core::iter::Empty<Header<'static>> = core::iter::empty();

    /// The builder writes the same bytes as [`BatchEncoder::encode`].
    #[test]
    fn a_built_batch_equals_an_encoded_one() {
        let subject = [Header {
            key: reserved::SUBJECT,
            value: Some(b"a.b"),
        }];
        let records = [
            NewRecord {
                timestamp_ms: 100,
                key: Some(b"k"),
                value: Some(b"one"),
            },
            NewRecord {
                timestamp_ms: 90,
                key: None,
                value: Some(b"two"),
            },
            NewRecord {
                timestamp_ms: 130,
                key: None,
                value: None,
            },
        ];
        for codec in Compression::ALL {
            let mut builder = BatchBuilder::new();
            let value = [b'x'; 200];
            let mut encoded = Vec::new();
            for (i, record) in (0..).zip(&records) {
                let record = NewRecord {
                    value: record.value.map(|_| &value[..]),
                    ..*record
                };
                let before = builder.batch_len();
                let len = builder.len_of(&record, subject.iter().copied()).unwrap();
                assert_eq!(builder.push(&record, subject.iter().copied()), Ok(i));
                assert_eq!(builder.batch_len(), before + len);
            }
            assert_eq!(builder.record_count(), 3);
            assert!(!builder.is_empty());
            let built = builder
                .finish(&seal(codec), &mut BatchEncoder::new())
                .unwrap();
            assert!(builder.is_empty());

            let info = BatchInfo {
                base_offset: Offset::ZERO,
                term: Term::ZERO,
                prev_link: Link::new(0),
                partition_uid: PARTITION,
                attributes: Attributes::default().with_compression(codec),
                last_offset_delta: 2,
                base_timestamp: 100,
                max_timestamp: 130,
                producer_id: 9,
                producer_epoch: 2,
                base_sequence: 40,
            };
            let slices: Vec<_> = (0..)
                .zip(&records)
                .map(|(i, r)| Record {
                    attributes: 0,
                    timestamp_delta: r.timestamp_ms - 100,
                    offset_delta: i,
                    key: r.key,
                    value: r.value.map(|_| &value[..]),
                    headers: &subject,
                })
                .collect();
            BatchEncoder::new()
                .encode(&info, &slices, &mut encoded)
                .unwrap();
            assert_eq!(built, encoded, "{codec}");
        }
    }

    #[test]
    fn a_codec_is_used_as_soon_as_it_saves_a_byte() {
        let codec = |value: Option<&[u8]>| {
            let mut builder = BatchBuilder::new();
            if let Some(value) = value {
                builder.push(&text(value), NONE).unwrap();
            }
            let batch = builder
                .finish(&seal(Compression::Lz4), &mut BatchEncoder::new())
                .unwrap();
            let Ok(Decoded::Batch(view, _)) = decode(&batch, PARTITION, &Limits::DEFAULT) else {
                panic!("the batch decodes");
            };
            view.attributes().compression().unwrap()
        };
        assert_eq!(codec(Some(b"ab")), Compression::None);
        assert_eq!(codec(None), Compression::None);
        // A few bytes saved, less than the header is long.
        assert_eq!(codec(Some(&[0; 60])), Compression::Lz4);
    }

    #[test]
    fn records_past_the_ratio_limit_go_as_they_are() {
        let limits = Limits {
            max_compression_ratio: 2,
            ratio_free_len: 0,
            ..Limits::DEFAULT
        };
        let mut builder = BatchBuilder::new();
        builder.push(&text(&[0; 4096]), NONE).unwrap();
        let batch = builder
            .finish(
                &seal(Compression::Lz4),
                &mut BatchEncoder::with_limits(limits),
            )
            .unwrap();
        assert!(batch.len() > 4096);
        assert!(matches!(
            decode(&batch, PARTITION, &limits),
            Ok(Decoded::Batch(..))
        ));
    }

    #[test]
    fn a_batch_over_the_limit_is_refused_and_the_builder_starts_over() {
        // 104 bytes of header and fixed fields, then a 13-byte record.
        let at = |max| Limits {
            max_batch_len: max,
            ..Limits::DEFAULT
        };
        let build = |limits| {
            let mut builder = BatchBuilder::new();
            builder.push(&text(b"ten bytes!"), NONE).unwrap();
            let len = builder.batch_len();
            let result = builder.finish(
                &seal(Compression::None),
                &mut BatchEncoder::with_limits(limits),
            );
            assert!(builder.is_empty());
            assert_eq!(builder.batch_len(), MIN_BATCH_LEN);
            (len, result.map(|batch| batch.len()))
        };
        let (len, result) = build(Limits::DEFAULT);
        assert_eq!(result, Ok(len));
        let len_u32 = u32::try_from(len).unwrap();
        assert_eq!(build(at(len_u32)).1, Ok(len));
        assert_eq!(
            build(at(len_u32 - 1)).1,
            Err(EncodeError::TooLong { len, max: len - 1 })
        );
        let records = Limits {
            max_records_len: len_u32 - 105,
            ..Limits::DEFAULT
        };
        assert!(matches!(build(records).1, Err(EncodeError::TooLong { .. })));
        let records = Limits {
            max_records_len: len_u32 - 104,
            ..Limits::DEFAULT
        };
        assert_eq!(build(records).1, Ok(len));
    }

    #[test]
    fn queue_fields_set_the_flag() {
        let priority = [Header {
            key: reserved::PRIORITY,
            value: Some(&[3]),
        }];
        let mut builder = BatchBuilder::new();
        builder.push(&text(b"a"), priority.iter().copied()).unwrap();
        builder.push(&text(b"b"), NONE).unwrap();
        let batch = builder
            .finish(&seal(Compression::None), &mut BatchEncoder::new())
            .unwrap();
        let Ok(Decoded::Batch(view, _)) = decode(&batch, PARTITION, &Limits::DEFAULT) else {
            panic!("the batch decodes");
        };
        assert!(view.has_queue_fields());
        assert_eq!(view.validate(&mut Vec::new(), &Limits::DEFAULT), Ok(()));
    }

    proptest! {
        /// Changing the producer of a batch gives the batch that producer
        /// would have sent.
        #[test]
        fn a_batch_given_another_producer_is_that_producers_batch(
            values in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..20),
            id in 0..=ProducerId::MAX.get(),
            epoch in 0..=ProducerEpoch::MAX.get(),
            first in 0..=Sequence::MAX.get(),
            codec in prop::sample::select(Compression::ALL.to_vec()),
        ) {
            let build = |producer| {
                let mut builder = BatchBuilder::new();
                for value in &values {
                    builder.push(&text(value), NONE).unwrap();
                }
                let seal = Seal { producer, ..seal(codec) };
                builder.finish(&seal, &mut BatchEncoder::new()).unwrap()
            };
            let identity = producer(id, epoch);
            let first = Sequence::new(first).unwrap();
            let mut batch = build(None);
            prop_assert_eq!(producer_of(&batch), Ok(None));
            set_producer(&mut batch, identity, first);
            prop_assert_eq!(&batch, &build(Some((identity, first))));
            let read = producer_of(&batch).unwrap().unwrap();
            prop_assert_eq!(read.producer, identity);
            prop_assert_eq!(read.first, first);
        }
    }
}
