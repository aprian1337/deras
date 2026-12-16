// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The 4 KiB block at the start of every segment file, and file names.
//!
//! | Bytes      | Field                                        |
//! |------------|----------------------------------------------|
//! | 0..4       | magic `DRSG`                                 |
//! | 4          | `format_version`, 2                          |
//! | 5..8       | reserved, zero                               |
//! | 8..16      | `base_offset`                                |
//! | 16..24     | `prev_link`: last link of the segment before |
//! | 24..32     | `created_at_ms`                              |
//! | 32..48     | `partition_uid`                              |
//! | 48..4092   | reserved, zero                               |
//! | 4092..4096 | CRC32C of bytes 0..4092                      |
//!
//! Integers are little-endian (ADR 0006).

use deras_proto::batch::Link;
use deras_proto::{Offset, PartitionUid};

/// The magic every segment file starts with.
pub const SEGMENT_MAGIC: [u8; 4] = *b"DRSG";

/// The segment and index format version this build writes and reads.
///
/// Version 2 ends every sealed log with a seal trailer (ADR 0008). Version 1
/// had none and was never released, so it is not read.
pub const FORMAT_VERSION: u8 = 2;

/// Size of the segment header. Batches start right after it.
pub const SEGMENT_HEADER_LEN: usize = 4096;

mod at {
    pub(super) const VERSION: usize = 4;
    pub(super) const RESERVED: usize = 5;
    pub(super) const BASE_OFFSET: usize = 8;
    pub(super) const PREV_LINK: usize = 16;
    pub(super) const CREATED_AT: usize = 24;
    pub(super) const PARTITION_UID: usize = 32;
    pub(super) const PADDING: usize = 48;
    pub(super) const CRC: usize = super::SEGMENT_HEADER_LEN - 4;
}

/// What a segment file records about itself.
///
/// `prev_link` chains segments the way each batch's `prev_link` chains
/// batches, so a missing or swapped segment file is detected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentHeader {
    /// The partition the segment belongs to.
    pub partition_uid: PartitionUid,
    /// Offset of the first batch the segment holds; also its file name.
    pub base_offset: Offset,
    /// Link of the last batch of the previous segment, or the genesis link.
    pub prev_link: Link,
    /// When the segment was created, in milliseconds since the Unix epoch.
    pub created_at_ms: i64,
}

impl SegmentHeader {
    /// A header for a segment of `partition_uid` starting at `base_offset`.
    #[must_use]
    pub const fn new(
        partition_uid: PartitionUid,
        base_offset: Offset,
        prev_link: Link,
        created_at_ms: i64,
    ) -> Self {
        Self {
            partition_uid,
            base_offset,
            prev_link,
            created_at_ms,
        }
    }

    /// The header block, ready to write at position 0.
    #[must_use]
    pub fn encode(&self) -> [u8; SEGMENT_HEADER_LEN] {
        let mut block = [0; SEGMENT_HEADER_LEN];
        block[..4].copy_from_slice(&SEGMENT_MAGIC);
        block[at::VERSION] = FORMAT_VERSION;
        put(
            &mut block,
            at::BASE_OFFSET,
            &self.base_offset.get().to_le_bytes(),
        );
        put(
            &mut block,
            at::PREV_LINK,
            &self.prev_link.get().to_le_bytes(),
        );
        put(
            &mut block,
            at::CREATED_AT,
            &self.created_at_ms.to_le_bytes(),
        );
        put(
            &mut block,
            at::PARTITION_UID,
            &self.partition_uid.to_le_bytes(),
        );
        let crc = crc32c::crc32c(&block[..at::CRC]);
        put(&mut block, at::CRC, &crc.to_le_bytes());
        block
    }

    /// Whether the block's checksum holds, whatever its version: a header
    /// written whole by any format version keeps its checksum in the same
    /// place.
    #[must_use]
    pub(crate) fn checksum_holds(block: &[u8; SEGMENT_HEADER_LEN]) -> bool {
        u32::from_le_bytes(field(block, at::CRC)) == crc32c::crc32c(&block[..at::CRC])
    }

    /// Checks a header block read from the segment named `base_offset` of
    /// `partition` and returns what it records.
    ///
    /// # Errors
    ///
    /// [`HeaderError`] for the first check that fails, in this order: magic,
    /// version, checksum, reserved bytes, partition, base offset.
    pub fn decode(
        block: &[u8; SEGMENT_HEADER_LEN],
        partition: PartitionUid,
        base_offset: Offset,
    ) -> Result<Self, HeaderError> {
        if block[..4] != SEGMENT_MAGIC {
            return Err(HeaderError::BadMagic);
        }
        let version = block[at::VERSION];
        if version != FORMAT_VERSION {
            return Err(HeaderError::UnknownVersion { found: version });
        }
        let stored = u32::from_le_bytes(field(block, at::CRC));
        let computed = crc32c::crc32c(&block[..at::CRC]);
        if stored != computed {
            return Err(HeaderError::Checksum { stored, computed });
        }
        if block[at::RESERVED..at::BASE_OFFSET] != [0; 3]
            || block[at::PADDING..at::CRC].iter().any(|&b| b != 0)
        {
            return Err(HeaderError::ReservedNotZero);
        }
        let found = PartitionUid::from_le_bytes(field(block, at::PARTITION_UID));
        if found != partition {
            return Err(HeaderError::WrongPartition {
                expected: partition,
                found,
            });
        }
        let found = Offset::new(u64::from_le_bytes(field(block, at::BASE_OFFSET)));
        if found != base_offset {
            return Err(HeaderError::WrongBaseOffset {
                expected: base_offset,
                found,
            });
        }
        Ok(Self {
            partition_uid: partition,
            base_offset,
            prev_link: Link::new(u64::from_le_bytes(field(block, at::PREV_LINK))),
            created_at_ms: i64::from_le_bytes(field(block, at::CREATED_AT)),
        })
    }
}

/// A segment header that cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum HeaderError {
    /// The file does not start with `DRSG`.
    #[error("segment does not start with the magic DRSG")]
    BadMagic,
    /// The header is from a format this build cannot read.
    #[error("segment format version {found} is not supported; this build reads version 2")]
    UnknownVersion {
        /// The version in the header.
        found: u8,
    },
    /// The header does not match its checksum.
    #[error("segment header checksum is {computed:#010x} but the header records {stored:#010x}")]
    Checksum {
        /// The checksum the header records.
        stored: u32,
        /// The checksum of the header as read.
        computed: u32,
    },
    /// Reserved bytes are not zero.
    #[error("the reserved bytes of the segment header are not zero")]
    ReservedNotZero,
    /// The segment belongs to another partition.
    #[error("segment belongs to partition {found}, expected {expected}")]
    WrongPartition {
        /// The partition being opened.
        expected: PartitionUid,
        /// The partition the header records.
        found: PartitionUid,
    },
    /// The header's base offset is not the one in the file name.
    #[error("segment header records base offset {found}, but its file name says {expected}")]
    WrongBaseOffset {
        /// The base offset from the file name.
        expected: Offset,
        /// The base offset the header records.
        found: Offset,
    },
}

/// The three files of a segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FileKind {
    /// `.log`: the segment header, then batches.
    Log,
    /// `.idx`: the sparse offset index.
    OffsetIndex,
    /// `.tix`: the sparse time index.
    TimeIndex,
}

impl FileKind {
    /// The file name extension, without the dot.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::OffsetIndex => "idx",
            Self::TimeIndex => "tix",
        }
    }
}

/// Digits of a segment file name: enough for any `u64`, so names sort in offset order.
const NAME_DIGITS: usize = 20;

/// The name of a segment file: its base offset in 20 zero-padded digits.
///
/// ```
/// use deras_proto::Offset;
/// use deras_storage::{FileKind, file_name};
///
/// assert_eq!(file_name(Offset::new(4_194_304), FileKind::Log), "00000000000004194304.log");
/// ```
#[must_use]
pub fn file_name(base_offset: Offset, kind: FileKind) -> String {
    format!("{:0NAME_DIGITS$}.{}", base_offset.get(), kind.extension())
}

/// Reads a segment file name back into its base offset and kind.
///
/// Only names [`file_name`] writes are accepted: exactly 20 digits, a dot,
/// and a known extension.
///
/// ```
/// use deras_proto::Offset;
/// use deras_storage::{FileKind, parse_file_name};
///
/// assert_eq!(
///     parse_file_name("00000000000000000042.tix"),
///     Some((Offset::new(42), FileKind::TimeIndex))
/// );
/// assert_eq!(parse_file_name("42.log"), None);
/// ```
#[must_use]
pub fn parse_file_name(name: &str) -> Option<(Offset, FileKind)> {
    let (digits, extension) = name.split_once('.')?;
    if digits.len() != NAME_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let kind = [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex]
        .into_iter()
        .find(|kind| kind.extension() == extension)?;
    digits.parse().ok().map(|base| (Offset::new(base), kind))
}

pub(crate) fn put(block: &mut [u8], at: usize, bytes: &[u8]) {
    block[at..at + bytes.len()].copy_from_slice(bytes);
}

/// Copies `N` bytes at `at`; callers pass positions inside the block.
pub(crate) fn field<const N: usize>(block: &[u8], at: usize) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&block[at..at + N]);
    out
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);

    fn header() -> SegmentHeader {
        SegmentHeader::new(PARTITION, Offset::new(1 << 40), Link::new(0xfeed), -5)
    }

    /// Rewrites the checksum after a change, so later checks are reached.
    fn resealed(mut block: [u8; SEGMENT_HEADER_LEN]) -> [u8; SEGMENT_HEADER_LEN] {
        let crc = crc32c::crc32c(&block[..at::CRC]);
        put(&mut block, at::CRC, &crc.to_le_bytes());
        block
    }

    #[test]
    fn the_layout_is_the_documented_one() {
        let block = header().encode();
        assert_eq!(&block[..4], b"DRSG");
        assert_eq!(block[4], 2);
        assert_eq!(block[5..8], [0; 3]);
        assert_eq!(block[8..16], (1_u64 << 40).to_le_bytes());
        assert_eq!(block[16..24], 0xfeed_u64.to_le_bytes());
        assert_eq!(block[24..32], (-5_i64).to_le_bytes());
        assert_eq!(block[32..48], PARTITION.to_le_bytes());
        assert!(block[48..4092].iter().all(|&b| b == 0));
        assert_eq!(block[4092..], crc32c::crc32c(&block[..4092]).to_le_bytes());
    }

    #[test]
    fn each_check_has_its_error() {
        let good = header().encode();
        let decode = |block: &[u8; SEGMENT_HEADER_LEN]| {
            SegmentHeader::decode(block, PARTITION, Offset::new(1 << 40))
        };
        assert_eq!(decode(&good), Ok(header()));

        let mut block = good;
        block[0] = b'X';
        assert_eq!(decode(&resealed(block)), Err(HeaderError::BadMagic));

        // Version 1 was never released and has no seal trailer.
        for version in [1, 3] {
            let mut block = good;
            block[4] = version;
            assert_eq!(
                decode(&resealed(block)),
                Err(HeaderError::UnknownVersion { found: version })
            );
        }

        let mut block = good;
        block[100] = 1;
        let stored = u32::from_le_bytes(field(&good, at::CRC));
        assert_eq!(
            decode(&block),
            Err(HeaderError::Checksum {
                stored,
                computed: crc32c::crc32c(&block[..at::CRC])
            })
        );

        for at in [5, 7, 48, 4091] {
            let mut block = good;
            block[at] = 1;
            assert_eq!(
                decode(&resealed(block)),
                Err(HeaderError::ReservedNotZero),
                "byte {at}"
            );
        }

        let other = PartitionUid::new(9);
        assert_eq!(
            SegmentHeader::decode(&good, other, Offset::new(1 << 40)),
            Err(HeaderError::WrongPartition {
                expected: other,
                found: PARTITION
            })
        );
        assert_eq!(
            SegmentHeader::decode(&good, PARTITION, Offset::ZERO),
            Err(HeaderError::WrongBaseOffset {
                expected: Offset::ZERO,
                found: Offset::new(1 << 40)
            })
        );
    }

    proptest! {
        #[test]
        fn headers_round_trip(uid: u128, base: u64, link: u64, created: i64) {
            let header = SegmentHeader::new(PartitionUid::new(uid), Offset::new(base), Link::new(link), created);
            prop_assert_eq!(
                SegmentHeader::decode(&header.encode(), PartitionUid::new(uid), Offset::new(base)),
                Ok(header)
            );
        }

        #[test]
        fn file_names_round_trip_and_sort_by_offset(a: u64, b: u64) {
            for kind in [FileKind::Log, FileKind::OffsetIndex, FileKind::TimeIndex] {
                let name = file_name(Offset::new(a), kind);
                prop_assert_eq!(name.len(), 24);
                prop_assert_eq!(parse_file_name(&name), Some((Offset::new(a), kind)));
            }
            let (na, nb) = (file_name(Offset::new(a), FileKind::Log), file_name(Offset::new(b), FileKind::Log));
            prop_assert_eq!(na.cmp(&nb), a.cmp(&b));
        }
    }

    #[test]
    fn other_names_are_not_segment_files() {
        assert_eq!(
            file_name(Offset::ZERO, FileKind::OffsetIndex),
            "00000000000000000000.idx"
        );
        assert_eq!(
            parse_file_name("18446744073709551615.log"),
            Some((Offset::MAX, FileKind::Log))
        );
        for name in [
            "18446744073709551616.log",
            "0000000000000000000.log",
            "000000000000000000000.log",
            "0000000000000000000a.log",
            "+0000000000000000001.log",
            "00000000000000000001.txt",
            "00000000000000000001.log.tmp",
            "00000000000000000001",
            "00000000000000000001.",
            "",
        ] {
            assert_eq!(parse_file_name(name), None, "{name}");
        }
    }
}
