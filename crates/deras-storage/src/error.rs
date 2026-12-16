// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Positions and errors.

use core::fmt;
use std::io;

use deras_proto::batch::{BatchError, Link};
use deras_proto::{Offset, Term};

use crate::config::ConfigError;
use crate::header::HeaderError;
use crate::seal::SealError;
use crate::space::DiskFull;

/// A byte position in a segment file. Segments hold at most 4 GiB (ADR 0006).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(u32);

impl Position {
    /// Creates a position from its byte value.
    #[must_use]
    pub const fn new(bytes: u32) -> Self {
        Self(bytes)
    }

    /// Returns the position in bytes from the start of the file.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "byte {}", self.0)
    }
}

/// A batch an active segment refused. The segment is unchanged and usable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AppendError {
    /// The batch failed a check of the codec.
    #[error("the batch is invalid: {0}")]
    Batch(#[from] BatchError),
    /// The bytes are not exactly one batch.
    #[error("{len} bytes were given, but the batch they start with is {batch_len} bytes")]
    NotOneBatch {
        /// Bytes given.
        len: usize,
        /// Length of the batch they start with.
        batch_len: usize,
    },
    /// The batch does not start at the segment's next offset.
    #[error("the batch starts at offset {found}, but the next offset is {expected}")]
    OffsetMismatch {
        /// The next offset of the segment.
        expected: Offset,
        /// The batch's base offset.
        found: Offset,
    },
    /// The batch does not link to the segment's last batch.
    #[error("the batch links to {found}, but the last batch's link is {expected}")]
    ChainBroken {
        /// Link of the last batch, or the segment's `prev_link`.
        expected: Link,
        /// The batch's `prev_link`.
        found: Link,
    },
    /// The batch has a smaller term than the batch before it.
    #[error("the batch has term {found}, below the last batch's {last}")]
    TermWentBack {
        /// Term of the last batch.
        last: Term,
        /// The batch's term.
        found: Term,
    },
    /// `last_offset_delta` is negative.
    #[error("the batch's last offset delta {delta} is negative")]
    NegativeOffsetDelta {
        /// The delta as read.
        delta: i32,
    },
    /// The batch would pass `u64::MAX` offsets.
    #[error("the batch's offsets run past the largest offset")]
    OffsetsExhausted,
    /// The batch does not fit: the file would pass `max_segment_bytes`, or
    /// a relative offset would not fit in 32 bits. Roll to a new segment.
    #[error(
        "the batch would end the segment at {end} bytes, over the limit of {max}; roll the segment"
    )]
    SegmentFull {
        /// End position the batch would reach.
        end: u64,
        /// The limit in force.
        max: u32,
    },
}

/// Why bytes read from a segment file cannot be trusted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Corruption {
    /// A batch failed a check of the codec.
    #[error("{0}")]
    Batch(#[from] BatchError),
    /// The segment header failed a check.
    #[error("{0}")]
    Header(#[from] HeaderError),
    /// A sealed log does not end with a valid seal trailer, or its batches do
    /// not end the way the trailer records.
    #[error("{0}")]
    Seal(#[from] SealError),
    /// A batch runs past the end of the segment.
    #[error("a batch needs {needed} bytes but only {available} remain")]
    Truncated {
        /// Bytes the batch needs.
        needed: u64,
        /// Bytes left in the segment.
        available: u64,
    },
    /// A batch does not start where the one before it ended.
    #[error("a batch starts at offset {found}, expected {expected}")]
    OffsetGap {
        /// The offset after the batch before.
        expected: Offset,
        /// The batch's base offset.
        found: Offset,
    },
    /// A batch does not link to the batch before it.
    #[error("a batch links to {found}, expected {expected}")]
    ChainBroken {
        /// Link of the batch before.
        expected: Link,
        /// The batch's `prev_link`.
        found: Link,
    },
    /// A batch's `last_offset_delta` is negative.
    #[error("a batch's last offset delta {delta} is negative")]
    NegativeOffsetDelta {
        /// The delta as read.
        delta: i32,
    },
    /// The log ends before a batch holding an offset the segment counts as
    /// written.
    #[error("no batch holds offset {offset}, which the segment counts as written")]
    OffsetMissing {
        /// The offset sought.
        offset: Offset,
    },
    /// A batch holds an offset no segment can: more than `u32::MAX` past the
    /// segment's base offset, or the largest offset of all.
    #[error("a batch holds offset {offset}, which this segment cannot hold")]
    OffsetRange {
        /// The batch's last offset.
        offset: Offset,
    },
    /// The file is shorter than its header or longer than a segment can be.
    #[error("the segment file is {len} bytes")]
    FileSize {
        /// Size of the file.
        len: u64,
    },
}

/// An operation on a segment that failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StorageError {
    /// The settings cannot be used.
    #[error("invalid segment settings: {0}")]
    Config(#[from] ConfigError),
    /// The batch was refused; nothing was written.
    #[error("append refused: {0}")]
    Append(#[from] AppendError),
    /// The file system failed. If the segment was writing, it is poisoned.
    #[error("{op} failed: {source}")]
    Io {
        /// What was being done.
        op: &'static str,
        /// The error from the file system.
        #[source]
        source: io::Error,
    },
    /// An earlier write or sync failed, or was cancelled, so what is on disk
    /// is unknown. The segment must be recovered from disk before it is used
    /// again; a failed sync is never retried (ADR 0006, PLAN 5.18).
    #[error("the segment is poisoned by an earlier failed write or sync; recover it from disk")]
    Poisoned,
    /// What the segment file holds at `position` cannot be trusted.
    #[error("the segment is corrupt at {position}: {corruption}")]
    Corrupt {
        /// Where the bad bytes start.
        position: Position,
        /// What is wrong.
        corruption: Corruption,
    },
    /// A read or lookup asked for an offset the partition does not hold:
    /// below its first offset, or past its committed offset.
    #[error(
        "offset {offset} is outside the partition's readable offsets, \
         from {start} (the earliest it still holds) up to {end}"
    )]
    OffsetOutOfRange {
        /// The offset asked for.
        offset: Offset,
        /// The partition's first offset.
        start: Offset,
        /// The partition's committed offset: the one after the last batch
        /// that counts as written.
        end: Offset,
    },
    /// The disk is full: the batch was not written. Batches appended before
    /// it and not yet committed may have been discarded with it, from
    /// `discarded_from` on; they never count as written, and the next batch
    /// takes the offset of the first one discarded. The log stays usable:
    /// reads go on, and appends succeed again once space is freed.
    #[error("{full}{}", Discarded(*.discarded_from))]
    DiskFull {
        /// The disk and why it is full.
        full: DiskFull,
        /// The first offset discarded, when appended batches were.
        discarded_from: Option<Offset>,
    },
    /// A read started at a position that is not inside the readable batches.
    #[error("{position} is not inside the readable batches, which end at {end}")]
    OutOfRange {
        /// The position asked for.
        position: Position,
        /// End of the readable batches.
        end: Position,
    },
}

/// The end of a disk-full message: which batches were discarded.
struct Discarded(Option<Offset>);

impl fmt::Display for Discarded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(from) => write!(f, "; batches from offset {from} on were discarded"),
            None => Ok(()),
        }
    }
}

impl StorageError {
    /// Whether the operation may succeed if retried later, with the log as
    /// it is: only when the disk is full.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::DiskFull { .. })
    }

    pub(crate) fn io(op: &'static str) -> impl FnOnce(io::Error) -> Self {
        move |source| Self::Io { op, source }
    }

    pub(crate) fn corrupt(position: u64, corruption: Corruption) -> Self {
        // Positions in a segment fit in 32 bits; anything past that is reported at the limit.
        let position = u32::try_from(position).unwrap_or(u32::MAX);
        Self::Corrupt {
            position: Position(position),
            corruption,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use super::*;
    use crate::space::FullCause;

    const CUT: Corruption = Corruption::Truncated {
        needed: 9,
        available: 4,
    };

    #[test]
    fn positions_read_as_bytes() {
        assert_eq!(Position::new(4096).to_string(), "byte 4096");
        let err = StorageError::corrupt(4100, CUT);
        assert!(
            err.to_string()
                .starts_with("the segment is corrupt at byte 4100: a batch needs 9 bytes"),
            "{err}"
        );
    }

    #[test]
    fn only_a_full_disk_is_worth_retrying() {
        let full = StorageError::DiskFull {
            full: DiskFull {
                path: Arc::from(Path::new("/var/lib/deras")),
                cause: FullCause::NoSpace,
            },
            discarded_from: None,
        };
        assert!(full.is_retryable());
        for other in [
            StorageError::Poisoned,
            StorageError::corrupt(7, CUT),
            StorageError::io("write log")(io::ErrorKind::StorageFull.into()),
        ] {
            assert!(!other.is_retryable(), "{other}");
        }
    }

    #[test]
    fn corruption_past_32_bits_is_reported_at_the_limit() {
        let at = |position| match StorageError::corrupt(position, CUT) {
            StorageError::Corrupt { position, .. } => position.get(),
            other => panic!("{other:?}"),
        };
        assert_eq!(at(7), 7);
        assert_eq!(at(u64::from(u32::MAX)), u32::MAX);
        assert_eq!(at(u64::from(u32::MAX) + 1), u32::MAX);
        assert_eq!(at(u64::MAX), u32::MAX);
    }
}
