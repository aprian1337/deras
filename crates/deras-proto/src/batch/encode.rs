// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Writing batches.

use super::lz4::Lz4Encoder;
use super::{
    BODY_FIXED_LEN, BatchInfo, Compression, EncodeError, FLAG_QUEUE_FIELDS, FLAG_SYNCED_BEFORE,
    HEADER_LEN, HEADER_VERSION, Limits, Link, MAGIC, Record, at, compression, header_crc, reserved,
};
use crate::{Offset, Term};

/// Writes batches, keeping a buffer for compression between them, and the
/// LZ4 compressor's table, so that encoding a compressed batch does not
/// allocate once the buffers have grown.
#[derive(Debug, Default)]
pub struct BatchEncoder {
    scratch: Vec<u8>,
    pub(super) lz4: Lz4Encoder,
    pub(super) limits: Limits,
}

impl BatchEncoder {
    /// Creates an encoder with an empty buffer that keeps to
    /// [`Limits::DEFAULT`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_limits(Limits::DEFAULT)
    }

    /// Creates an encoder that refuses batches readers with `limits` would
    /// refuse.
    #[must_use]
    pub const fn with_limits(limits: Limits) -> Self {
        Self {
            scratch: Vec::new(),
            lz4: Lz4Encoder::new(),
            limits,
        }
    }

    /// Appends a batch holding `records` to `out` and returns its link.
    ///
    /// The encoder fills in the lengths, both checksums, `record_count`, and
    /// flag bit 0, which it sets when a record has a queue field header.
    ///
    /// # Errors
    ///
    /// [`EncodeError`] if the batch would break the encoder's [`Limits`], a count
    /// or length does not fit Kafka's 32-bit fields, or the codec is not
    /// supported. `out` is unchanged then.
    pub fn encode(
        &mut self,
        info: &BatchInfo,
        records: &[Record<'_>],
        out: &mut Vec<u8>,
    ) -> Result<Link, EncodeError> {
        let start = out.len();
        let queue_fields = records.iter().any(has_queue_field);
        let kept = (records.len(), queue_fields);
        let result = self.encode_at(start, info, kept, out, |out, start, max| {
            write_records(records, out, start, max)
        });
        if result.is_err() {
            out.truncate(start);
        }
        result
    }

    /// Appends a batch holding `records` as they are stored in another batch
    /// ([`Records::raw`](super::Records::raw)) with the same base offset and
    /// base timestamp. Each of `parts` holds one or more that follow each
    /// other, `count` in all, and `queue_fields` says whether one of them has
    /// a queue field header.
    ///
    /// # Errors
    ///
    /// As for [`encode`](Self::encode).
    pub fn encode_raw(
        &mut self,
        info: &BatchInfo,
        parts: &[&[u8]],
        (count, queue_fields): (usize, bool),
        out: &mut Vec<u8>,
    ) -> Result<Link, EncodeError> {
        let start = out.len();
        let result = self.encode_at(
            start,
            info,
            (count, queue_fields),
            out,
            |out, start, max| {
                for part in parts {
                    out.extend_from_slice(part);
                }
                let len = out.len() - start;
                (len <= max)
                    .then_some(())
                    .ok_or(EncodeError::TooLong { len, max })
            },
        );
        if result.is_err() {
            out.truncate(start);
        }
        result
    }

    fn encode_at(
        &mut self,
        start: usize,
        info: &BatchInfo,
        (count, queue_fields): (usize, bool),
        out: &mut Vec<u8>,
        write: impl FnOnce(&mut Vec<u8>, usize, usize) -> Result<(), EncodeError>,
    ) -> Result<Link, EncodeError> {
        let codec =
            info.attributes
                .compression()
                .map_err(|_| EncodeError::UnsupportedCompression {
                    codec: info.attributes.get().to_le_bytes()[0] & 0b111,
                })?;
        let count = i32::try_from(count).map_err(|_| EncodeError::FieldTooLong)?;

        out.resize(start + HEADER_LEN, 0);
        write_body_fixed(out, info, count);
        let limits = self.limits;
        let max_records = usize::try_from(limits.max_records_len).unwrap_or(usize::MAX);
        match codec {
            Compression::None => {
                write(out, start + HEADER_LEN + BODY_FIXED_LEN, max_records)?;
            }
            Compression::Lz4 | Compression::Zstd => {
                self.scratch.clear();
                write(&mut self.scratch, 0, max_records)?;
                let records_at = out.len();
                compression::compress(codec, &self.scratch, out, &mut self.lz4);
                let compressed = out.len() - records_at;
                if self.scratch.len() > limits.inflated_limit(compressed) {
                    return Err(EncodeError::CompressionRatio {
                        inflated: self.scratch.len(),
                        compressed,
                    });
                }
            }
        }

        let batch_len = out.len() - start;
        let max_batch = usize::try_from(limits.max_batch_len).unwrap_or(usize::MAX);
        if batch_len > max_batch {
            return Err(EncodeError::TooLong {
                len: batch_len,
                max: max_batch,
            });
        }
        let (header, link) = header_of(info, &out[start + HEADER_LEN..], queue_fields);
        out[start..start + HEADER_LEN].copy_from_slice(&header);
        Ok(link)
    }
}

/// The header of a batch with this `body`, and its link. The caller checked
/// that the batch is within a `u32`.
pub(super) fn header_of(
    info: &BatchInfo,
    body: &[u8],
    queue_fields: bool,
) -> ([u8; HEADER_LEN], Link) {
    let mut header = [0; HEADER_LEN];
    header[..4].copy_from_slice(&MAGIC);
    header[at::VERSION] = HEADER_VERSION;
    header[at::FLAGS] = if queue_fields { FLAG_QUEUE_FIELDS } else { 0 };
    put(&mut header, at::HEADER_LEN, &64_u16.to_le_bytes());
    let batch_len = u32::try_from(HEADER_LEN + body.len()).unwrap_or(u32::MAX);
    put(&mut header, at::BATCH_LEN, &batch_len.to_le_bytes());
    put(
        &mut header,
        at::BODY_CRC,
        &crc32c::crc32c(body).to_le_bytes(),
    );
    put(
        &mut header,
        at::PARTITION_UID,
        &info.partition_uid.to_le_bytes(),
    );
    let link = set_position(&mut header, info.base_offset, info.term, info.prev_link);
    (header, link)
}

/// Writes a batch's position in its partition into its header, recomputes
/// `header_crc`, and returns the batch's new link.
///
/// The server does this to a produced batch once it has assigned offsets
/// (ADR 0007). The body and `body_crc` do not change.
pub fn set_position(
    header: &mut [u8; HEADER_LEN],
    base_offset: Offset,
    term: Term,
    prev_link: Link,
) -> Link {
    put(header, at::BASE_OFFSET, &base_offset.get().to_le_bytes());
    put(header, at::TERM, &term.get().to_le_bytes());
    put(header, at::PREV_LINK, &prev_link.get().to_le_bytes());
    let crc = header_crc(header);
    put(header, at::HEADER_CRC, &crc.to_le_bytes());
    Link::of_header(header)
}

/// Whether the header of `batch` says that some record carries a queue field.
/// Anything shorter than a header has none.
#[must_use]
pub fn has_queue_fields(batch: &[u8]) -> bool {
    batch.len() >= HEADER_LEN && batch[at::FLAGS] & FLAG_QUEUE_FIELDS != 0
}

/// Says in a batch's header whether every batch before it is durable (ADR
/// 0017). [`set_position`] has to follow, which computes the checksum.
pub const fn set_synced_before(header: &mut [u8; HEADER_LEN], synced: bool) {
    if synced {
        header[at::FLAGS] |= FLAG_SYNCED_BEFORE;
    } else {
        header[at::FLAGS] &= !FLAG_SYNCED_BEFORE;
    }
}

/// Marks a whole, checked batch as timestamped by the node at `wall_ms`:
/// sets the log-append-time attribute and `max_timestamp`, then recomputes
/// `body_crc` and `header_crc`. Every record then carries `wall_ms` as its
/// timestamp, as in Kafka's `LogAppendTime`.
///
/// The server does this to a produced batch for a stream whose
/// `timestamp_type` is `append`; it is the one change it makes to a body.
///
/// # Panics
///
/// If `batch` is shorter than [`MIN_BATCH_LEN`](super::MIN_BATCH_LEN): the
/// caller passes a batch it has decoded.
pub fn set_log_append_time(batch: &mut [u8], wall_ms: i64) {
    assert!(
        batch.len() >= super::MIN_BATCH_LEN,
        "a decoded batch holds its header and fixed body fields"
    );
    let (header, body) = batch.split_at_mut(HEADER_LEN);
    let fixed: &mut [u8; BODY_FIXED_LEN] = body
        .first_chunk_mut()
        .unwrap_or_else(|| unreachable!("the batch holds its fixed body fields"));
    let attributes = super::field(fixed, at::body::ATTRIBUTES);
    let attributes = super::Attributes::new(i16::from_be_bytes(attributes)).with_log_append_time();
    put(fixed, at::body::ATTRIBUTES, &attributes.get().to_be_bytes());
    put(fixed, at::body::MAX_TIMESTAMP, &wall_ms.to_be_bytes());
    let crc = crc32c::crc32c(body);
    let header: &mut [u8; HEADER_LEN] = header
        .try_into()
        .unwrap_or_else(|_| unreachable!("the split is HEADER_LEN bytes"));
    put(header, at::BODY_CRC, &crc.to_le_bytes());
    let header_crc = header_crc(header);
    put(header, at::HEADER_CRC, &header_crc.to_le_bytes());
}

pub(super) fn put<const N: usize>(block: &mut [u8; N], at: usize, bytes: &[u8]) {
    block[at..at + bytes.len()].copy_from_slice(bytes);
}

pub(super) fn write_body_fixed(out: &mut Vec<u8>, info: &BatchInfo, count: i32) {
    let before = out.len();
    out.extend_from_slice(&info.attributes.get().to_be_bytes());
    out.extend_from_slice(&info.last_offset_delta.to_be_bytes());
    out.extend_from_slice(&info.base_timestamp.to_be_bytes());
    out.extend_from_slice(&info.max_timestamp.to_be_bytes());
    out.extend_from_slice(&info.producer_id.to_be_bytes());
    out.extend_from_slice(&info.producer_epoch.to_be_bytes());
    out.extend_from_slice(&info.base_sequence.to_be_bytes());
    out.extend_from_slice(&count.to_be_bytes());
    assert_eq!(
        out.len() - before,
        BODY_FIXED_LEN,
        "the body's fixed fields take 40 bytes"
    );
}

/// Appends `records`, failing once they take more than `max` bytes after `start`.
fn write_records(
    records: &[Record<'_>],
    out: &mut Vec<u8>,
    start: usize,
    max: usize,
) -> Result<(), EncodeError> {
    for record in records {
        record.write(out)?;
        let len = out.len() - start;
        if len > max {
            return Err(EncodeError::TooLong { len, max });
        }
    }
    Ok(())
}

fn has_queue_field(record: &Record<'_>) -> bool {
    record
        .headers
        .iter()
        .any(|header| reserved::is_queue_field(header.key))
}
