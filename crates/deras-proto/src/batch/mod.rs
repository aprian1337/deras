// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Record batches as ADR 0006 lays them out on disk and on the wire.
//!
//! A batch is a 64-byte Deras header, little-endian, followed by a body that is
//! byte for byte Kafka's record batch v2 from `attributes` to the end,
//! big-endian:
//!
//! | Bytes  | Header field     | Bytes  | Body field          |
//! |--------|------------------|--------|---------------------|
//! | 0..4   | magic `DRSB`     | 0..2   | `attributes`        |
//! | 4      | `header_version` | 2..6   | `last_offset_delta` |
//! | 5      | `flags`          | 6..14  | `base_timestamp`    |
//! | 6..8   | `header_len`     | 14..22 | `max_timestamp`     |
//! | 8..12  | `batch_len`      | 22..30 | `producer_id`       |
//! | 12..16 | `header_crc`     | 30..32 | `producer_epoch`    |
//! | 16..20 | `body_crc`       | 32..36 | `base_sequence`     |
//! | 20..24 | reserved, zero   | 36..40 | `record_count`      |
//! | 24..32 | `base_offset`    | 40..   | records             |
//! | 32..40 | `term`           |        |                     |
//! | 40..48 | `prev_link`      |        |                     |
//! | 48..64 | `partition_uid`  |        |                     |
//!
//! [`BatchEncoder`] writes batches, [`decode`] checks one and returns a
//! [`BatchView`] that reads fields in place, and [`BatchView::records`]
//! iterates the records without allocating per record. A compressed batch is
//! inflated once into a buffer the caller owns and reuses.
//!
//! ```
//! use deras_proto::batch::{
//!     Attributes, BatchEncoder, BatchInfo, Compression, Decoded, Header, Limits, Link, Record,
//!     decode,
//! };
//! use deras_proto::{Offset, PartitionUid, Term};
//!
//! let partition = PartitionUid::new(7);
//! let info = BatchInfo {
//!     base_offset: Offset::new(100),
//!     term: Term::ZERO,
//!     prev_link: Link::genesis(partition),
//!     partition_uid: partition,
//!     attributes: Attributes::default().with_compression(Compression::Lz4),
//!     last_offset_delta: 0,
//!     base_timestamp: 1_700_000_000_000,
//!     max_timestamp: 1_700_000_000_000,
//!     producer_id: -1,
//!     producer_epoch: -1,
//!     base_sequence: -1,
//! };
//! let headers = [Header { key: b"__deras.subject", value: Some(b"orders.eu") }];
//! let records = [Record {
//!     attributes: 0,
//!     timestamp_delta: 0,
//!     offset_delta: 0,
//!     key: Some(b"customer-7"),
//!     value: Some(b"{\"total\":12}"),
//!     headers: &headers,
//! }];
//!
//! let mut wire = Vec::new();
//! let link = BatchEncoder::new().encode(&info, &records, &mut wire).unwrap();
//!
//! let Ok(Decoded::Batch(batch, used)) = decode(&wire, partition, &Limits::DEFAULT) else {
//!     panic!("a batch the encoder wrote decodes");
//! };
//! assert_eq!(used, wire.len());
//! assert_eq!(batch.link(), link);
//! assert_eq!(batch.base_offset(), Offset::new(100));
//!
//! let mut scratch = Vec::new();
//! let record = batch.records(&mut scratch, &Limits::DEFAULT).unwrap().next().unwrap().unwrap();
//! assert_eq!(record.value, Some(&b"{\"total\":12}"[..]));
//! ```

use core::fmt;

use crate::{Offset, PartitionUid, Term};

mod builder;
mod compression;
mod encode;
mod lz4;
mod producer;
mod record;
pub mod reserved;
#[cfg(test)]
mod tests;
mod varint;
mod view;

pub use builder::{BatchBuilder, NewRecord, Seal};
pub use encode::{
    BatchEncoder, has_queue_fields, set_log_append_time, set_position, set_synced_before,
};
pub use producer::{ProducerBatch, producer_of, set_producer};
pub use record::{Header, Headers, Layout, RawRecord, RawRecords, Record, RecordView, Records};
pub use view::{
    BatchView, Decoded, HeaderInfo, PackedRecords, decode, decode_header, next_again, view_again,
};

/// The magic every batch starts with.
pub const MAGIC: [u8; 4] = *b"DRSB";

/// The header version this build writes and reads.
pub const HEADER_VERSION: u8 = 1;

/// Size of the Deras header.
pub const HEADER_LEN: usize = 64;

/// Size of the body's fixed fields, from `attributes` to `record_count`.
pub const BODY_FIXED_LEN: usize = 40;

/// The smallest possible batch: a header and the body's fixed fields.
pub const MIN_BATCH_LEN: usize = HEADER_LEN + BODY_FIXED_LEN;

/// Flag bit 0: some record carries a queue field (see [`reserved`]).
pub const FLAG_QUEUE_FIELDS: u8 = 0b1;

/// Flag bit 1: every batch of the partition before this one was durable when
/// this one was written (ADR 0017). The log that stores the batch sets it, or
/// clears it, whatever the producer sent.
pub const FLAG_SYNCED_BEFORE: u8 = 0b10;

/// Every flag this build knows.
const KNOWN_FLAGS: u8 = FLAG_QUEUE_FIELDS | FLAG_SYNCED_BEFORE;

/// Default limit on `batch_len`: 64 MiB of messages, the largest
/// `max_message_bytes`, plus 1 MiB for headers and record framing.
pub const MAX_BATCH_LEN: u32 = 65 * 1024 * 1024;

/// Default bytes a compressed batch may inflate to whatever its compression ratio.
const RATIO_FREE_LEN: u32 = 1024 * 1024;

/// Limits a decoder enforces before it does the work they bound, and an
/// encoder enforces so it never writes a batch a reader would refuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Largest `batch_len` accepted.
    pub max_batch_len: u32,
    /// Largest size of the records once decompressed.
    pub max_records_len: u32,
    /// Largest ratio of decompressed to compressed records.
    pub max_compression_ratio: u32,
    /// Size records may always inflate to, whatever their ratio, so small
    /// batches of repetitive data are not refused.
    pub ratio_free_len: u32,
}

impl Limits {
    /// The defaults: 65 MiB batches, records that inflate at most 1024 to 1,
    /// and 1 MiB that may inflate at any ratio.
    pub const DEFAULT: Self = Self {
        max_batch_len: MAX_BATCH_LEN,
        max_records_len: MAX_BATCH_LEN,
        max_compression_ratio: 1024,
        ratio_free_len: RATIO_FREE_LEN,
    };

    /// How large `compressed` bytes of records may become.
    pub(crate) fn inflated_limit(&self, compressed: usize) -> usize {
        let by_ratio = compressed
            .saturating_mul(usize::try_from(self.max_compression_ratio).unwrap_or(usize::MAX))
            .max(usize::try_from(self.ratio_free_len).unwrap_or(usize::MAX));
        by_ratio.min(usize::try_from(self.max_records_len).unwrap_or(usize::MAX))
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A link in a partition's hash chain: `xxh3_64` of a batch's 64 header bytes.
///
/// Each batch stores the link of the batch before it in `prev_link`, so a
/// batch's link commits to its content and to the whole chain before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Link(u64);

impl Link {
    /// Creates a link from its numeric value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this link.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The link the first batch of a partition stores: `xxh3_64` of the
    /// partition's 16 id bytes, little-endian.
    #[must_use]
    pub fn genesis(partition: PartitionUid) -> Self {
        Self(twox_hash::XxHash3_64::oneshot(&partition.to_le_bytes()))
    }

    /// The link of the batch with this header.
    #[must_use]
    pub fn of_header(header: &[u8; HEADER_LEN]) -> Self {
        Self(twox_hash::XxHash3_64::oneshot(header))
    }
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// How the records of a batch are compressed, as bits 0 to 2 of `attributes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Compression {
    /// Records are stored as they are.
    None,
    /// The LZ4 frame format (codec 3).
    Lz4,
    /// Zstandard (codec 4).
    Zstd,
}

impl Compression {
    /// Every codec this build reads and writes.
    pub const ALL: [Self; 3] = [Self::None, Self::Lz4, Self::Zstd];

    /// The codec's number in Kafka's `attributes`.
    #[must_use]
    pub const fn id(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Lz4 => 3,
            Self::Zstd => 4,
        }
    }
}

impl fmt::Display for Compression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        })
    }
}

/// Kafka's batch `attributes`.
///
/// ```
/// use deras_proto::batch::{Attributes, Compression};
///
/// let attributes = Attributes::default().with_compression(Compression::Zstd);
/// assert_eq!(attributes.get(), 4);
/// assert_eq!(attributes.compression(), Ok(Compression::Zstd));
/// assert!(!attributes.is_transactional());
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Attributes(i16);

impl Attributes {
    const CODEC_MASK: i16 = 0b111;
    const LOG_APPEND_TIME: i16 = 1 << 3;
    const TRANSACTIONAL: i16 = 1 << 4;
    const CONTROL: i16 = 1 << 5;

    /// Creates attributes from their numeric value.
    #[must_use]
    pub const fn new(value: i16) -> Self {
        Self(value)
    }

    /// Returns the numeric value.
    #[must_use]
    pub const fn get(self) -> i16 {
        self.0
    }

    /// The codec the records are compressed with.
    ///
    /// # Errors
    ///
    /// [`BatchError::UnsupportedCompression`] for gzip, snappy, and codec
    /// numbers Kafka has not assigned.
    pub const fn compression(self) -> Result<Compression, BatchError> {
        // The mask keeps three bits, so the value fits in a u8.
        let codec = self.0.to_le_bytes()[0] & 0b111;
        match codec {
            0 => Ok(Compression::None),
            3 => Ok(Compression::Lz4),
            4 => Ok(Compression::Zstd),
            _ => Err(BatchError::UnsupportedCompression { codec }),
        }
    }

    /// The same attributes with `codec` in bits 0 to 2.
    #[must_use]
    pub const fn with_compression(self, codec: Compression) -> Self {
        // Codec ids are at most 7, so the cast is exact.
        Self((self.0 & !Self::CODEC_MASK) | codec.id() as i16)
    }

    /// Bit 3: the broker set the timestamps when it appended the batch.
    #[must_use]
    pub const fn is_log_append_time(self) -> bool {
        self.0 & Self::LOG_APPEND_TIME != 0
    }

    /// The same attributes with bit 3 set: the broker set the timestamps.
    #[must_use]
    pub const fn with_log_append_time(self) -> Self {
        Self(self.0 | Self::LOG_APPEND_TIME)
    }

    /// Bit 4: the batch belongs to a transaction.
    #[must_use]
    pub const fn is_transactional(self) -> bool {
        self.0 & Self::TRANSACTIONAL != 0
    }

    /// Bit 5: the batch holds a control record, such as a transaction marker.
    #[must_use]
    pub const fn is_control(self) -> bool {
        self.0 & Self::CONTROL != 0
    }
}

/// Every field of a batch except its records, its lengths, its checksums,
/// and its flags, which the encoder derives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchInfo {
    /// Offset of the first record.
    pub base_offset: Offset,
    /// Raft term the batch is written in.
    pub term: Term,
    /// Link of the previous batch in the partition, or [`Link::genesis`].
    pub prev_link: Link,
    /// The partition the batch belongs to.
    pub partition_uid: PartitionUid,
    /// Kafka's attributes, including the compression codec.
    pub attributes: Attributes,
    /// Offset of the last record, relative to `base_offset`.
    pub last_offset_delta: i32,
    /// Timestamp of the first record, in milliseconds since the Unix epoch.
    pub base_timestamp: i64,
    /// Largest timestamp in the batch, in milliseconds since the Unix epoch.
    pub max_timestamp: i64,
    /// Idempotent producer id, or -1.
    pub producer_id: i64,
    /// Idempotent producer epoch, or -1.
    pub producer_epoch: i16,
    /// Sequence number of the first record, or -1.
    pub base_sequence: i32,
}

/// A batch that cannot be read. Nothing in it can be trusted past the check
/// that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum BatchError {
    /// The first four bytes are not `DRSB`. Zeroed space after the end of a
    /// log fails here.
    #[error("batch does not start with the magic DRSB")]
    BadMagic,
    /// The header is from a format this build cannot read.
    #[error("batch header version {found} is not supported; this build reads version 1")]
    UnknownVersion {
        /// The version in the header.
        found: u8,
    },
    /// The header does not match its checksum: a torn or corrupted header.
    #[error("batch header checksum is {computed:#010x} but the header records {stored:#010x}")]
    HeaderChecksum {
        /// The checksum the header records.
        stored: u32,
        /// The checksum of the header as read.
        computed: u32,
    },
    /// `header_len` is not 64.
    #[error("batch header length is {found}; version 1 headers are 64 bytes")]
    HeaderLen {
        /// The length the header records.
        found: u16,
    },
    /// A flag this build does not know is set.
    #[error("batch flags {flags:#04x} include bits this version does not define")]
    UnknownFlags {
        /// The flags as read.
        flags: u8,
    },
    /// The reserved header bytes are not zero.
    #[error("the reserved bytes of the batch header are not zero")]
    ReservedNotZero,
    /// `batch_len` cannot hold a header and the body's fixed fields.
    #[error("batch length {length} is shorter than the 104 bytes every batch has")]
    TooShort {
        /// The length the header records.
        length: u32,
    },
    /// `batch_len` is over the limit.
    #[error("batch length {length} is over the limit of {max}")]
    TooLong {
        /// The length the header records.
        length: u32,
        /// The limit in force.
        max: u32,
    },
    /// The batch belongs to another partition: a misdirected write.
    #[error("batch belongs to partition {found}, expected {expected}")]
    WrongPartition {
        /// The partition being read.
        expected: PartitionUid,
        /// The partition the batch records.
        found: PartitionUid,
    },
    /// The body does not match its checksum: a torn or corrupted body.
    #[error("batch body checksum is {computed:#010x} but the header records {stored:#010x}")]
    BodyChecksum {
        /// The checksum the header records.
        stored: u32,
        /// The checksum of the body as read.
        computed: u32,
    },
    /// `record_count` is negative.
    #[error("record count {count} is negative")]
    NegativeRecordCount {
        /// The count as read.
        count: i32,
    },
    /// The records use a codec this build does not support.
    #[error("compression codec {codec} is not supported; use none, lz4 (3), or zstd (4)")]
    UnsupportedCompression {
        /// The codec number from `attributes`.
        codec: u8,
    },
    /// The compressed records are not valid for their codec.
    #[error("the {codec} records of the batch cannot be decompressed")]
    Decompression {
        /// The codec in use.
        codec: Compression,
    },
    /// The records inflate past the limit.
    #[error("the records decompress to more than the limit of {max} bytes")]
    DecompressedTooLong {
        /// The limit in force for this batch.
        max: usize,
    },
    /// A record or field runs past the end of the records.
    #[error("a record runs past the end of the batch")]
    Truncated,
    /// A variable-length integer is malformed, overlong, or too wide.
    #[error("a variable-length integer in a record is malformed")]
    Varint,
    /// A record's fields do not fill its length exactly, or a length is invalid.
    #[error("a record is malformed")]
    Record,
    /// Bytes follow the last record that `record_count` announces.
    #[error("bytes follow the last record of the batch")]
    TrailingBytes,
    /// A `__deras.` header is unknown, repeated, or has a malformed value.
    #[error("a reserved __deras. record header is unknown, repeated, or malformed")]
    ReservedHeader,
    /// The producer fields are not all -1 (no producer) and not all in
    /// range, or `last_offset_delta` is negative (ADR 0011).
    #[error(
        "producer fields id {producer_id}, epoch {producer_epoch}, sequence {base_sequence} are invalid: \
         send all -1 for no producer, or an id, epoch and sequence from 0 up"
    )]
    ProducerFields {
        /// `producer_id` as read.
        producer_id: i64,
        /// `producer_epoch` as read.
        producer_epoch: i16,
        /// `base_sequence` as read.
        base_sequence: i32,
    },
    /// Flag bit 0 disagrees with whether any record carries a queue field.
    #[error("the queue fields flag is {flag} but records with queue fields: {present}")]
    QueueFlag {
        /// Whether flag bit 0 is set.
        flag: bool,
        /// Whether a record carries a queue field.
        present: bool,
    },
}

/// A batch that cannot be encoded. The output buffer is left as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum EncodeError {
    /// The batch is over the encoder's [`Limits`].
    #[error("the batch is {len} bytes, over the limit of {max}")]
    TooLong {
        /// Bytes the batch, or its records before compression, would take.
        len: usize,
        /// The limit it is over.
        max: usize,
    },
    /// The records compress better than the encoder's [`Limits`] let a reader accept.
    #[error("the records compress from {inflated} to {compressed} bytes, past the ratio limit")]
    CompressionRatio {
        /// Bytes before compression.
        inflated: usize,
        /// Bytes after compression.
        compressed: usize,
    },
    /// More records, or a longer key, value, or header, than Kafka's 32-bit counts allow.
    #[error("a record count, key, value, or header is too long for its 32-bit length")]
    FieldTooLong,
    /// The attributes name a codec this build does not support.
    #[error("compression codec {codec} is not supported; use none, lz4 (3), or zstd (4)")]
    UnsupportedCompression {
        /// The codec number from `attributes`.
        codec: u8,
    },
    /// The compressor failed.
    #[error("the {codec} compressor failed")]
    Compression {
        /// The codec in use.
        codec: Compression,
    },
}

/// Field positions in the header.
mod at {
    pub(super) const VERSION: usize = 4;
    pub(super) const FLAGS: usize = 5;
    pub(super) const HEADER_LEN: usize = 6;
    pub(super) const BATCH_LEN: usize = 8;
    pub(super) const HEADER_CRC: usize = 12;
    pub(super) const BODY_CRC: usize = 16;
    pub(super) const RESERVED: usize = 20;
    pub(super) const BASE_OFFSET: usize = 24;
    pub(super) const TERM: usize = 32;
    pub(super) const PREV_LINK: usize = 40;
    pub(super) const PARTITION_UID: usize = 48;

    /// Positions in the body's fixed fields.
    pub(super) mod body {
        pub(crate) const ATTRIBUTES: usize = 0;
        pub(crate) const LAST_OFFSET_DELTA: usize = 2;
        pub(crate) const BASE_TIMESTAMP: usize = 6;
        pub(crate) const MAX_TIMESTAMP: usize = 14;
        pub(crate) const PRODUCER_ID: usize = 22;
        pub(crate) const PRODUCER_EPOCH: usize = 30;
        pub(crate) const BASE_SEQUENCE: usize = 32;
        pub(crate) const RECORD_COUNT: usize = 36;
    }
}

/// Copies `N` bytes at `at` out of a fixed-size block. Callers pass
/// positions from [`at`], which lie inside the block.
fn field<const N: usize, const LEN: usize>(block: &[u8; LEN], at: usize) -> [u8; N] {
    let mut out = [0; N];
    if let Some(bytes) = block.get(at..at + N) {
        out.copy_from_slice(bytes);
    }
    out
}

/// CRC32C of a header, taken with `header_crc` as zero.
fn header_crc(header: &[u8; HEADER_LEN]) -> u32 {
    let crc = crc32c::crc32c(&header[..at::HEADER_CRC]);
    let crc = crc32c::crc32c_append(crc, &[0; 4]);
    crc32c::crc32c_append(crc, &header[at::HEADER_CRC + 4..])
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn genesis_link_hashes_the_partition_id() {
        let partition = PartitionUid::new(0x0102);
        let mut bytes = [0_u8; 16];
        bytes[0] = 2;
        bytes[1] = 1;
        assert_eq!(
            Link::genesis(partition),
            Link::new(twox_hash::XxHash3_64::oneshot(&bytes))
        );
        assert_ne!(
            Link::genesis(partition),
            Link::genesis(PartitionUid::new(1))
        );
        assert_eq!(Link::new(0xab).to_string(), "00000000000000ab");
        assert_eq!(Link::new(5).get(), 5);
    }

    #[test]
    fn attributes_name_codecs_and_flags() {
        for codec in Compression::ALL {
            let attributes = Attributes::new(-1).with_compression(codec);
            assert_eq!(attributes.compression(), Ok(codec));
            assert_eq!(attributes.get() & !0b111, -8, "other bits are kept");
        }
        for codec in [1, 2, 5, 6, 7] {
            assert_eq!(
                Attributes::new(codec).compression(),
                Err(BatchError::UnsupportedCompression {
                    codec: u8::try_from(codec).unwrap()
                })
            );
        }
        assert!(Attributes::new(0b1000).is_log_append_time());
        let stamped = Attributes::new(0b0100).with_log_append_time();
        assert_eq!(stamped.get(), 0b1100, "only bit 3 is added");
        assert_eq!(
            stamped.with_log_append_time(),
            stamped,
            "stamping twice changes nothing"
        );
        assert!(Attributes::new(0b1_0000).is_transactional());
        assert!(Attributes::new(0b10_0000).is_control());
        let none = Attributes::default();
        assert!(!none.is_log_append_time() && !none.is_transactional() && !none.is_control());
        assert_eq!(Compression::Lz4.to_string(), "lz4");
        assert_eq!(Compression::Zstd.to_string(), "zstd");
        assert_eq!(Compression::None.to_string(), "none");
    }

    #[test]
    fn small_batches_may_inflate_to_one_mib() {
        let limits = Limits::DEFAULT;
        assert_eq!(limits.inflated_limit(10), 1024 * 1024);
        assert_eq!(limits.inflated_limit(4096), 4096 * 1024);
        assert_eq!(
            limits.inflated_limit(usize::MAX),
            usize::try_from(MAX_BATCH_LEN).unwrap()
        );
        assert_eq!(Limits::default(), Limits::DEFAULT);
        let strict = Limits {
            max_compression_ratio: 4,
            ratio_free_len: 0,
            ..Limits::DEFAULT
        };
        assert_eq!(strict.inflated_limit(10), 40);
    }

    #[test]
    fn errors_explain_themselves() {
        assert_eq!(
            BatchError::TooLong { length: 9, max: 8 }.to_string(),
            "batch length 9 is over the limit of 8"
        );
        assert_eq!(
            BatchError::WrongPartition {
                expected: PartitionUid::new(1),
                found: PartitionUid::new(2),
            }
            .to_string(),
            "batch belongs to partition 00000000000000000000000000000002, \
             expected 00000000000000000000000000000001"
        );
        assert_eq!(
            BatchError::HeaderChecksum {
                stored: 1,
                computed: 2
            }
            .to_string(),
            "batch header checksum is 0x00000002 but the header records 0x00000001"
        );
    }
}
