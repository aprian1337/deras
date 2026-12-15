// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The 64 bytes that end a sealed log: where its batches end, and the offset
//! and link they end with (ADR 0008).
//!
//! Without them a sealed log cut back to a batch boundary, by a file system
//! that lost the end of the file or by hand, looks like a shorter segment
//! that is whole, and lookups would answer "not here" for batches that were
//! written. The trailer is the last thing a seal writes, so a log that does
//! not end with one was cut or was never sealed.
//!
//! | Bytes  | Field                                          |
//! |--------|------------------------------------------------|
//! | 0..4   | magic `DRSE`                                   |
//! | 4      | `format_version`, 2                            |
//! | 5..8   | reserved, zero                                 |
//! | 8..12  | `end`: position of the trailer, past the last batch |
//! | 12..16 | reserved, zero                                 |
//! | 16..24 | `base_offset`                                  |
//! | 24..32 | `next_offset`: the offset after the last batch |
//! | 32..40 | `last_link`: link of the last batch, or the header's `prev_link` |
//! | 40..56 | `partition_uid`                                |
//! | 56..60 | padding, zero                                  |
//! | 60..64 | CRC32C of bytes 0..60                          |
//!
//! Integers are little-endian (ADR 0006).

use deras_proto::batch::Link;
use deras_proto::{Offset, PartitionUid};

use crate::error::Position;
use crate::header::{FORMAT_VERSION, field, put};

/// The magic a seal trailer starts with.
pub const SEAL_MAGIC: [u8; 4] = *b"DRSE";

/// Size of the seal trailer at the end of a sealed log.
pub const SEAL_LEN: usize = 64;

mod at {
    pub(super) const VERSION: usize = 4;
    pub(super) const RESERVED: usize = 5;
    pub(super) const END: usize = 8;
    pub(super) const RESERVED_2: usize = 12;
    pub(super) const BASE_OFFSET: usize = 16;
    pub(super) const NEXT_OFFSET: usize = 24;
    pub(super) const LAST_LINK: usize = 32;
    pub(super) const PARTITION_UID: usize = 40;
    pub(super) const PADDING: usize = 56;
    pub(super) const CRC: usize = super::SEAL_LEN - 4;
}

/// What a sealed log records about how its batches end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SealTrailer {
    /// The partition the segment belongs to.
    pub partition_uid: PartitionUid,
    /// Offset of the segment's first batch; also its file name.
    pub base_offset: Offset,
    /// Position just past the last batch, where the trailer starts.
    pub end: Position,
    /// The offset after the last batch, or the base offset if there is none.
    pub next_offset: Offset,
    /// Link of the last batch, or the header's `prev_link` if there is none.
    pub last_link: Link,
}

impl SealTrailer {
    /// A trailer for a segment of `partition_uid` starting at `base_offset`
    /// whose batches end at `end`, before `next_offset`, with `last_link`.
    #[must_use]
    pub const fn new(
        partition_uid: PartitionUid,
        base_offset: Offset,
        end: Position,
        next_offset: Offset,
        last_link: Link,
    ) -> Self {
        Self {
            partition_uid,
            base_offset,
            end,
            next_offset,
            last_link,
        }
    }

    /// The trailer, ready to write at `end`.
    #[must_use]
    pub fn encode(&self) -> [u8; SEAL_LEN] {
        let mut block = [0; SEAL_LEN];
        block[..4].copy_from_slice(&SEAL_MAGIC);
        block[at::VERSION] = FORMAT_VERSION;
        put(&mut block, at::END, &self.end.get().to_le_bytes());
        put(
            &mut block,
            at::BASE_OFFSET,
            &self.base_offset.get().to_le_bytes(),
        );
        put(
            &mut block,
            at::NEXT_OFFSET,
            &self.next_offset.get().to_le_bytes(),
        );
        put(
            &mut block,
            at::LAST_LINK,
            &self.last_link.get().to_le_bytes(),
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

    /// Checks the last [`SEAL_LEN`] bytes of a sealed log of `partition`
    /// named `base_offset`, read from position `end`, and returns what they
    /// record.
    ///
    /// # Errors
    ///
    /// [`SealError`] for the first check that fails, in this order: magic,
    /// version, checksum, reserved bytes, partition, base offset, end.
    pub fn decode(
        block: &[u8; SEAL_LEN],
        partition: PartitionUid,
        base_offset: Offset,
        end: Position,
    ) -> Result<Self, SealError> {
        if block[..4] != SEAL_MAGIC {
            return Err(SealError::Missing);
        }
        let version = block[at::VERSION];
        if version != FORMAT_VERSION {
            return Err(SealError::UnknownVersion { found: version });
        }
        let stored = u32::from_le_bytes(field(block, at::CRC));
        let computed = crc32c::crc32c(&block[..at::CRC]);
        if stored != computed {
            return Err(SealError::Checksum { stored, computed });
        }
        if block[at::RESERVED..at::END] != [0; 3]
            || block[at::RESERVED_2..at::BASE_OFFSET] != [0; 4]
            || block[at::PADDING..at::CRC] != [0; 4]
        {
            return Err(SealError::ReservedNotZero);
        }
        let found = PartitionUid::from_le_bytes(field(block, at::PARTITION_UID));
        if found != partition {
            return Err(SealError::WrongPartition {
                expected: partition,
                found,
            });
        }
        let found = Offset::new(u64::from_le_bytes(field(block, at::BASE_OFFSET)));
        if found != base_offset {
            return Err(SealError::WrongBaseOffset {
                expected: base_offset,
                found,
            });
        }
        let found = u32::from_le_bytes(field(block, at::END));
        if found != end.get() {
            return Err(SealError::WrongEnd {
                expected: end,
                found: Position::new(found),
            });
        }
        Ok(Self {
            partition_uid: partition,
            base_offset,
            end,
            next_offset: Offset::new(u64::from_le_bytes(field(block, at::NEXT_OFFSET))),
            last_link: Link::new(u64::from_le_bytes(field(block, at::LAST_LINK))),
        })
    }
}

/// A sealed log whose end cannot be trusted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SealError {
    /// The log does not end with `DRSE`: it was cut short, or never sealed.
    #[error(
        "the log does not end with a seal trailer (magic DRSE); it was cut short or never sealed"
    )]
    Missing,
    /// The trailer is from a format this build cannot read.
    #[error("seal trailer format version {found} is not supported; this build reads version 2")]
    UnknownVersion {
        /// The version in the trailer.
        found: u8,
    },
    /// The trailer does not match its checksum.
    #[error("seal trailer checksum is {computed:#010x} but the trailer records {stored:#010x}")]
    Checksum {
        /// The checksum the trailer records.
        stored: u32,
        /// The checksum of the trailer as read.
        computed: u32,
    },
    /// Reserved bytes are not zero.
    #[error("the reserved bytes of the seal trailer are not zero")]
    ReservedNotZero,
    /// The trailer belongs to another partition.
    #[error("seal trailer belongs to partition {found}, expected {expected}")]
    WrongPartition {
        /// The partition being opened.
        expected: PartitionUid,
        /// The partition the trailer records.
        found: PartitionUid,
    },
    /// The trailer's base offset is not the one in the file name.
    #[error("seal trailer records base offset {found}, but its file name says {expected}")]
    WrongBaseOffset {
        /// The base offset from the file name.
        expected: Offset,
        /// The base offset the trailer records.
        found: Offset,
    },
    /// The trailer records another position than the one it was read at:
    /// bytes were added to or removed from the log before it.
    #[error("seal trailer at {expected} records that it starts at {found}")]
    WrongEnd {
        /// Where the trailer was read.
        expected: Position,
        /// Where the trailer records it starts.
        found: Position,
    },
    /// The batches end at another offset than the seal recorded.
    #[error("the segment was sealed with next offset {sealed}, but its batches end before {found}")]
    NextOffset {
        /// The next offset the trailer records.
        sealed: Offset,
        /// The offset after the last batch read.
        found: Offset,
    },
    /// The last batch is not the one the seal recorded.
    #[error(
        "the segment was sealed after the batch with link {sealed}, but its last batch has link {found}"
    )]
    LastLink {
        /// The link the trailer records.
        sealed: Link,
        /// The link of the last batch read.
        found: Link,
    },
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);

    fn seal() -> SealTrailer {
        SealTrailer {
            partition_uid: PARTITION,
            base_offset: Offset::new(1 << 40),
            end: Position::new(0x0001_2345),
            next_offset: Offset::new((1 << 40) + 77),
            last_link: Link::new(0xfeed),
        }
    }

    fn decode(block: &[u8; SEAL_LEN]) -> Result<SealTrailer, SealError> {
        SealTrailer::decode(
            block,
            PARTITION,
            Offset::new(1 << 40),
            Position::new(0x0001_2345),
        )
    }

    /// Rewrites the checksum after a change, so later checks are reached.
    fn resealed(mut block: [u8; SEAL_LEN]) -> [u8; SEAL_LEN] {
        let crc = crc32c::crc32c(&block[..at::CRC]);
        put(&mut block, at::CRC, &crc.to_le_bytes());
        block
    }

    #[test]
    fn the_layout_is_the_documented_one() {
        let block = seal().encode();
        assert_eq!(&block[..4], b"DRSE");
        assert_eq!(block[4], 2);
        assert_eq!(block[5..8], [0; 3]);
        assert_eq!(block[8..12], 0x0001_2345_u32.to_le_bytes());
        assert_eq!(block[12..16], [0; 4]);
        assert_eq!(block[16..24], (1_u64 << 40).to_le_bytes());
        assert_eq!(block[24..32], ((1_u64 << 40) + 77).to_le_bytes());
        assert_eq!(block[32..40], 0xfeed_u64.to_le_bytes());
        assert_eq!(block[40..56], PARTITION.to_le_bytes());
        assert_eq!(block[56..60], [0; 4]);
        assert_eq!(block[60..], crc32c::crc32c(&block[..60]).to_le_bytes());
    }

    #[test]
    fn each_check_has_its_error() {
        let good = seal().encode();
        assert_eq!(decode(&good), Ok(seal()));

        let mut block = good;
        block[0] = b'X';
        assert_eq!(decode(&resealed(block)), Err(SealError::Missing));
        assert_eq!(decode(&[0; SEAL_LEN]), Err(SealError::Missing));

        let mut block = good;
        block[4] = 1;
        assert_eq!(
            decode(&resealed(block)),
            Err(SealError::UnknownVersion { found: 1 })
        );

        let mut block = good;
        block[30] ^= 1;
        let stored = u32::from_le_bytes(field(&good, at::CRC));
        assert_eq!(
            decode(&block),
            Err(SealError::Checksum {
                stored,
                computed: crc32c::crc32c(&block[..at::CRC])
            })
        );

        for at in [5, 7, 12, 15, 56, 59] {
            let mut block = good;
            block[at] = 1;
            assert_eq!(
                decode(&resealed(block)),
                Err(SealError::ReservedNotZero),
                "byte {at}"
            );
        }

        let other = PartitionUid::new(9);
        assert_eq!(
            SealTrailer::decode(
                &good,
                other,
                Offset::new(1 << 40),
                Position::new(0x0001_2345)
            ),
            Err(SealError::WrongPartition {
                expected: other,
                found: PARTITION
            })
        );
        assert_eq!(
            SealTrailer::decode(&good, PARTITION, Offset::ZERO, Position::new(0x0001_2345)),
            Err(SealError::WrongBaseOffset {
                expected: Offset::ZERO,
                found: Offset::new(1 << 40)
            })
        );
        assert_eq!(
            SealTrailer::decode(
                &good,
                PARTITION,
                Offset::new(1 << 40),
                Position::new(0x0001_2346)
            ),
            Err(SealError::WrongEnd {
                expected: Position::new(0x0001_2346),
                found: Position::new(0x0001_2345)
            })
        );
    }

    proptest! {
        #[test]
        fn seals_round_trip(uid: u128, base: u64, end: u32, next: u64, link: u64) {
            let end = Position::new(end);
            let seal = SealTrailer::new(
                PartitionUid::new(uid), Offset::new(base), end, Offset::new(next), Link::new(link),
            );
            prop_assert_eq!(
                SealTrailer::decode(&seal.encode(), PartitionUid::new(uid), Offset::new(base), end),
                Ok(seal)
            );
        }
    }
}
