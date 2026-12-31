// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reading batches in place.

use super::{
    Attributes, BODY_FIXED_LEN, BatchError, Compression, FLAG_QUEUE_FIELDS, FLAG_SYNCED_BEFORE,
    HEADER_LEN, HEADER_VERSION, KNOWN_FLAGS, Limits, Link, MAGIC, MIN_BATCH_LEN, Records, at,
    compression, field, header_crc, reserved::Reserved,
};
use crate::{Offset, PartitionUid, Term};

/// The result of decoding from the start of a buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decoded<'a> {
    /// A whole, checked batch, and how many bytes of the buffer it used.
    Batch(BatchView<'a>, usize),
    /// The buffer holds part of a batch; read until it has `needed` bytes.
    Incomplete {
        /// Total bytes the buffer must hold to decode the next step.
        needed: usize,
    },
}

/// Decodes the batch at the start of `buf`, which must belong to `partition`.
///
/// The header is checked before any length in it is used, and the body
/// before it is returned: magic, version, `header_crc`, the header's own
/// fields, `batch_len` against `limits`, `partition_uid`, then `body_crc`
/// and the body's fixed fields. Records are checked as they are read; see
/// [`BatchView::records`] and [`BatchView::validate`].
///
/// # Errors
///
/// [`BatchError`] for a batch that can never be valid. A short buffer is not
/// an error: it returns [`Decoded::Incomplete`].
pub fn decode<'a>(
    buf: &'a [u8],
    partition: PartitionUid,
    limits: &Limits,
) -> Result<Decoded<'a>, BatchError> {
    let Some(header) = buf.first_chunk::<HEADER_LEN>() else {
        return Ok(Decoded::Incomplete { needed: HEADER_LEN });
    };
    let batch_len = check_header(header, partition, limits)?;
    let Some(batch) = buf.get(..batch_len) else {
        return Ok(Decoded::Incomplete { needed: batch_len });
    };
    let Some(view) = view_again(batch) else {
        // check_header made sure batch_len covers the fixed fields.
        return Err(BatchError::TooShort {
            length: u32::try_from(batch_len).unwrap_or(u32::MAX),
        });
    };
    let stored = view.body_crc();
    let computed = crc32c::crc32c(&batch[HEADER_LEN..]);
    if stored != computed {
        return Err(BatchError::BodyChecksum { stored, computed });
    }
    let count = view.record_count();
    if count < 0 {
        return Err(BatchError::NegativeRecordCount { count });
    }
    view.attributes().compression()?;
    Ok(Decoded::Batch(view, batch_len))
}

/// A view of `batch`, which [`decode`] returned a view of before, and which
/// nobody changed since: nothing is checked again. `None` if it is too short
/// to be one.
#[must_use]
pub fn view_again(batch: &[u8]) -> Option<BatchView<'_>> {
    let (header, body) = batch.split_first_chunk::<HEADER_LEN>()?;
    let (fixed, records) = body.split_first_chunk::<BODY_FIXED_LEN>()?;
    Some(BatchView {
        header,
        fixed,
        records,
    })
}

/// A view of the first of the batches in `buf`, and its length. All of them
/// were [`decode`]d before and nobody changed them since: nothing is checked
/// again. `None` once there is none.
#[must_use]
pub fn next_again(buf: &[u8]) -> Option<(BatchView<'_>, usize)> {
    let header = buf.first_chunk::<HEADER_LEN>()?;
    let length = u32::from_le_bytes(field(header, at::BATCH_LEN));
    let length = usize::try_from(length).ok()?;
    let view = view_again(buf.get(..length)?)?;
    Some((view, length))
}

/// What a batch's header says of its place in the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct HeaderInfo {
    /// Offset of the batch's first record.
    pub base_offset: Offset,
    /// Raft term the batch was written in.
    pub term: Term,
    /// Link of the previous batch in the partition.
    pub prev_link: Link,
    /// Whether every batch before this one was durable when it was written
    /// (ADR 0017).
    pub synced_before: bool,
}

/// Decodes the header of a batch of `partition` alone. The body may be
/// damaged, or not there: a header that passes its checks was written whole.
///
/// # Errors
///
/// As for [`decode`], for the checks that need no body.
pub fn decode_header(
    header: &[u8; HEADER_LEN],
    partition: PartitionUid,
    limits: &Limits,
) -> Result<HeaderInfo, BatchError> {
    check_header(header, partition, limits)?;
    Ok(HeaderInfo {
        base_offset: Offset::new(u64::from_le_bytes(field(header, at::BASE_OFFSET))),
        term: Term::new(u64::from_le_bytes(field(header, at::TERM))),
        prev_link: Link::new(u64::from_le_bytes(field(header, at::PREV_LINK))),
        synced_before: header[at::FLAGS] & FLAG_SYNCED_BEFORE != 0,
    })
}

/// Checks the header alone and returns `batch_len`.
fn check_header(
    header: &[u8; HEADER_LEN],
    partition: PartitionUid,
    limits: &Limits,
) -> Result<usize, BatchError> {
    if header[..4] != MAGIC {
        return Err(BatchError::BadMagic);
    }
    // A version this build does not know may lay out the rest differently,
    // so it is reported as such rather than as a checksum failure, which
    // recovery would treat as a torn write.
    let version = header[at::VERSION];
    if version != HEADER_VERSION {
        return Err(BatchError::UnknownVersion { found: version });
    }
    let stored = u32::from_le_bytes(field(header, at::HEADER_CRC));
    let computed = header_crc(header);
    if stored != computed {
        return Err(BatchError::HeaderChecksum { stored, computed });
    }
    let header_len = u16::from_le_bytes(field(header, at::HEADER_LEN));
    if usize::from(header_len) != HEADER_LEN {
        return Err(BatchError::HeaderLen { found: header_len });
    }
    let flags = header[at::FLAGS];
    if flags & !KNOWN_FLAGS != 0 {
        return Err(BatchError::UnknownFlags { flags });
    }
    if field::<4, HEADER_LEN>(header, at::RESERVED) != [0; 4] {
        return Err(BatchError::ReservedNotZero);
    }
    let length = u32::from_le_bytes(field(header, at::BATCH_LEN));
    if usize::try_from(length).is_ok_and(|length| length < MIN_BATCH_LEN) {
        return Err(BatchError::TooShort { length });
    }
    if length > limits.max_batch_len {
        return Err(BatchError::TooLong {
            length,
            max: limits.max_batch_len,
        });
    }
    let found = PartitionUid::from_le_bytes(field(header, at::PARTITION_UID));
    if found != partition {
        return Err(BatchError::WrongPartition {
            expected: partition,
            found,
        });
    }
    usize::try_from(length).map_err(|_| BatchError::TooLong {
        length,
        max: limits.max_batch_len,
    })
}

/// A batch whose header and body checksums are verified, read in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchView<'a> {
    header: &'a [u8; HEADER_LEN],
    fixed: &'a [u8; BODY_FIXED_LEN],
    records: &'a [u8],
}

impl<'a> BatchView<'a> {
    /// The 64 header bytes.
    #[must_use]
    pub const fn header(&self) -> &'a [u8; HEADER_LEN] {
        self.header
    }

    /// The records as stored, compressed or not.
    #[must_use]
    pub const fn raw_records(&self) -> &'a [u8] {
        self.records
    }

    /// The link of this batch: what the next batch stores as `prev_link`.
    #[must_use]
    pub fn link(&self) -> Link {
        Link::of_header(self.header)
    }

    /// Whether flag bit 0 says some record carries a queue field.
    #[must_use]
    pub const fn has_queue_fields(&self) -> bool {
        self.header[at::FLAGS] & FLAG_QUEUE_FIELDS != 0
    }

    /// Bytes the whole batch takes.
    #[must_use]
    pub fn batch_len(&self) -> u32 {
        u32::from_le_bytes(field(self.header, at::BATCH_LEN))
    }

    /// CRC32C of the body, which is Kafka's batch `crc`.
    #[must_use]
    pub fn body_crc(&self) -> u32 {
        u32::from_le_bytes(field(self.header, at::BODY_CRC))
    }

    /// Offset of the first record.
    #[must_use]
    pub fn base_offset(&self) -> Offset {
        Offset::new(u64::from_le_bytes(field(self.header, at::BASE_OFFSET)))
    }

    /// Raft term the batch was written in.
    #[must_use]
    pub fn term(&self) -> Term {
        Term::new(u64::from_le_bytes(field(self.header, at::TERM)))
    }

    /// Whether every batch of the partition before this one was durable when
    /// this one was written, as its log said (ADR 0017).
    #[must_use]
    pub const fn synced_before(&self) -> bool {
        self.header[at::FLAGS] & FLAG_SYNCED_BEFORE != 0
    }

    /// Link of the previous batch in the partition.
    #[must_use]
    pub fn prev_link(&self) -> Link {
        Link::new(u64::from_le_bytes(field(self.header, at::PREV_LINK)))
    }

    /// The partition the batch belongs to.
    #[must_use]
    pub fn partition_uid(&self) -> PartitionUid {
        PartitionUid::from_le_bytes(field(self.header, at::PARTITION_UID))
    }

    /// Kafka's attributes. The codec in them is one this build supports.
    #[must_use]
    pub fn attributes(&self) -> Attributes {
        Attributes::new(i16::from_be_bytes(field(self.fixed, at::body::ATTRIBUTES)))
    }

    /// Offset of the last record, relative to [`Self::base_offset`].
    #[must_use]
    pub fn last_offset_delta(&self) -> i32 {
        i32::from_be_bytes(field(self.fixed, at::body::LAST_OFFSET_DELTA))
    }

    /// Timestamp of the first record, in milliseconds since the Unix epoch.
    #[must_use]
    pub fn base_timestamp(&self) -> i64 {
        i64::from_be_bytes(field(self.fixed, at::body::BASE_TIMESTAMP))
    }

    /// Largest timestamp in the batch, in milliseconds since the Unix epoch.
    #[must_use]
    pub fn max_timestamp(&self) -> i64 {
        i64::from_be_bytes(field(self.fixed, at::body::MAX_TIMESTAMP))
    }

    /// Idempotent producer id, or -1.
    #[must_use]
    pub fn producer_id(&self) -> i64 {
        i64::from_be_bytes(field(self.fixed, at::body::PRODUCER_ID))
    }

    /// Idempotent producer epoch, or -1.
    #[must_use]
    pub fn producer_epoch(&self) -> i16 {
        i16::from_be_bytes(field(self.fixed, at::body::PRODUCER_EPOCH))
    }

    /// Sequence number of the first record, or -1.
    #[must_use]
    pub fn base_sequence(&self) -> i32 {
        i32::from_be_bytes(field(self.fixed, at::body::BASE_SEQUENCE))
    }

    /// Records the batch announces; [`decode`] checked it is not negative.
    #[must_use]
    pub fn record_count(&self) -> i32 {
        i32::from_be_bytes(field(self.fixed, at::body::RECORD_COUNT))
    }

    /// The records, read in place when they are not compressed, and otherwise
    /// decompressed once into `scratch`, which the caller keeps and reuses.
    ///
    /// # Errors
    ///
    /// [`BatchError`] if the records cannot be decompressed within `limits`.
    /// Errors in a record come from the iterator.
    pub fn records<'s>(
        &self,
        scratch: &'s mut Vec<u8>,
        limits: &Limits,
    ) -> Result<Records<'s>, BatchError>
    where
        'a: 's,
    {
        let packed = self.packed();
        if !packed.is_compressed() {
            return packed.records(self.records);
        }
        packed.decompress(self.records, scratch, limits)?;
        packed.records(scratch)
    }

    /// How the bytes of [`raw_records`](Self::raw_records) are to be read,
    /// for a reader that keeps them and reads the records later.
    #[must_use]
    pub fn packed(&self) -> PackedRecords {
        PackedRecords {
            attributes: self.attributes(),
            count: self.record_count(),
        }
    }

    /// Reads every record and its reserved headers, and checks flag bit 0
    /// against them: what the server does once for each produced batch.
    ///
    /// # Errors
    ///
    /// The first [`BatchError`] in the records.
    pub fn validate(&self, scratch: &mut Vec<u8>, limits: &Limits) -> Result<(), BatchError> {
        let mut present = false;
        for record in self.records(scratch, limits)? {
            let fields = Reserved::parse(record?.headers)?;
            present |= fields.has_queue_fields();
        }
        let flag = self.has_queue_fields();
        if flag != present {
            return Err(BatchError::QueueFlag { flag, present });
        }
        Ok(())
    }
}

/// How the records of a checked batch are packed, apart from their bytes.
///
/// A reader that queues batches keeps this beside the bytes, so it checks
/// each batch once and still decompresses it only when its turn comes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedRecords {
    attributes: Attributes,
    count: i32,
}

impl PackedRecords {
    /// Whether the records must be decompressed before they are read.
    #[must_use]
    pub fn is_compressed(&self) -> bool {
        !matches!(self.attributes.compression(), Ok(Compression::None))
    }

    /// Decompresses `raw`, the batch's
    /// [`raw_records`](BatchView::raw_records), into `out`, replacing what it
    /// held.
    ///
    /// # Errors
    ///
    /// [`BatchError`] if `raw` cannot be decompressed within `limits`.
    pub fn decompress(
        &self,
        raw: &[u8],
        out: &mut Vec<u8>,
        limits: &Limits,
    ) -> Result<(), BatchError> {
        match self.attributes.compression()? {
            Compression::None => {
                out.clear();
                out.extend_from_slice(raw);
                Ok(())
            }
            codec @ (Compression::Lz4 | Compression::Zstd) => {
                compression::decompress(codec, raw, out, limits.inflated_limit(raw.len()))
            }
        }
    }

    /// The records in `plain`, the batch's records once decompressed.
    ///
    /// # Errors
    ///
    /// [`BatchError`] if the batch counts fewer than no records. Errors in a
    /// record come from the iterator.
    pub fn records<'a>(&self, plain: &'a [u8]) -> Result<Records<'a>, BatchError> {
        let count = u32::try_from(self.count)
            .map_err(|_| BatchError::NegativeRecordCount { count: self.count })?;
        Ok(Records::new(plain, count))
    }
}
