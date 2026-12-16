// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Settings of one segment and the limits they must keep.

use deras_proto::batch::Limits;

use crate::header::SEGMENT_HEADER_LEN;

/// The largest size of a segment file: positions are 32-bit (ADR 0006).
pub const MAX_SEGMENT_END: u32 = u32::MAX;

/// Static settings of a segment, chosen when the partition opens it.
///
/// ```
/// use deras_storage::SegmentConfig;
///
/// let config = SegmentConfig::default();
/// assert_eq!(config.index_interval_bytes, 4096);
/// assert!(config.validate().is_ok());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentConfig {
    /// Bytes of batches between two sparse index entries.
    pub index_interval_bytes: u32,
    /// Direct-I/O alignment: every write starts and ends on a multiple of it.
    /// A power of two from 512 to 4096, so the 4 KiB segment header is whole blocks.
    pub block_bytes: u32,
    /// Size of the aligned buffer appends are staged in. A multiple of `block_bytes`.
    pub write_buffer_bytes: u32,
    /// The log file grows in chunks of this size, so most writes do not change
    /// file metadata and `fdatasync` stays cheap. A multiple of `block_bytes`.
    pub preallocate_bytes: u32,
    /// Largest end position of the log file. At most [`MAX_SEGMENT_END`].
    pub max_segment_bytes: u32,
    /// Limits batches are checked against when written and read.
    pub limits: Limits,
}

impl SegmentConfig {
    /// The defaults of ADR 0006: 4 KiB index interval, 4 KiB blocks, a
    /// 1 MiB write buffer, 32 MiB preallocation, and segments up to 4 GiB.
    pub const DEFAULT: Self = Self {
        index_interval_bytes: 4096,
        block_bytes: 4096,
        write_buffer_bytes: 1024 * 1024,
        preallocate_bytes: 32 * 1024 * 1024,
        max_segment_bytes: MAX_SEGMENT_END,
        limits: Limits::DEFAULT,
    };

    /// Checks that the settings can be used together.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] names the first setting that is out of range.
    pub const fn validate(&self) -> Result<(), ConfigError> {
        let block = self.block_bytes;
        if !block.is_power_of_two() || block < 512 || block > 4096 {
            return Err(ConfigError::BlockBytes { found: block });
        }
        if self.index_interval_bytes == 0 {
            return Err(ConfigError::IndexInterval);
        }
        if self.write_buffer_bytes == 0 || !self.write_buffer_bytes.is_multiple_of(block) {
            return Err(ConfigError::WriteBuffer {
                found: self.write_buffer_bytes,
                block,
            });
        }
        if self.preallocate_bytes == 0 || !self.preallocate_bytes.is_multiple_of(block) {
            return Err(ConfigError::Preallocate {
                found: self.preallocate_bytes,
                block,
            });
        }
        // SEGMENT_HEADER_LEN is 4096, which fits in a u32.
        #[expect(clippy::cast_possible_truncation, reason = "4096 fits in a u32")]
        if self.max_segment_bytes <= SEGMENT_HEADER_LEN as u32 {
            return Err(ConfigError::MaxSegment {
                found: self.max_segment_bytes,
            });
        }
        Ok(())
    }
}

impl Default for SegmentConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A [`SegmentConfig`] setting that is out of range.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// `block_bytes` is not a power of two from 512 to 4096.
    #[error("block_bytes is {found}; use a power of two from 512 to 4096")]
    BlockBytes {
        /// The value given.
        found: u32,
    },
    /// `index_interval_bytes` is zero.
    #[error("index_interval_bytes is 0; use at least 1 (the default is 4096)")]
    IndexInterval,
    /// `write_buffer_bytes` is zero or not a multiple of `block_bytes`.
    #[error("write_buffer_bytes is {found}; use a non-zero multiple of block_bytes ({block})")]
    WriteBuffer {
        /// The value given.
        found: u32,
        /// The block size in force.
        block: u32,
    },
    /// `preallocate_bytes` is zero or not a multiple of `block_bytes`.
    #[error("preallocate_bytes is {found}; use a non-zero multiple of block_bytes ({block})")]
    Preallocate {
        /// The value given.
        found: u32,
        /// The block size in force.
        block: u32,
    },
    /// `max_segment_bytes` leaves no room after the segment header.
    #[error("max_segment_bytes is {found}; use more than the 4096-byte segment header")]
    MaxSegment {
        /// The value given.
        found: u32,
    },
    /// A partition's segments cannot hold its largest batch after the header.
    #[error(
        "max_segment_bytes is {found}, too small for the header and the largest batch; use at least {min}"
    )]
    SegmentBytes {
        /// The value given.
        found: u32,
        /// The smallest value that holds the header and a batch of
        /// `limits.max_batch_len` bytes.
        min: u64,
    },
    /// A partition's `segment_ms` is zero.
    #[error("segment_ms is 0; use at least 1 (the default is 604800000, 7 days)")]
    SegmentMs,
    /// The disk reserve is over [`MAX_RESERVE_PERCENT`](crate::MAX_RESERVE_PERCENT).
    #[error("the disk reserve is {found}%; use 0 to 50 (the default is 5)")]
    ReservePercent {
        /// The value given.
        found: u8,
    },
    /// Free space would never be read.
    #[error("the free-space check interval is 0; use at least 1 ms (the default is 1 s)")]
    CheckInterval,
    /// The segment cache's `block_bytes` is not a power of two of at least
    /// 4096, the alignment of direct reads.
    #[error("segment cache block_bytes is {found}; use a power of two of at least 4096")]
    CacheBlock {
        /// The value given.
        found: usize,
    },
    /// The segment cache's `read_bytes` is zero or not a multiple of its
    /// `block_bytes`.
    #[error(
        "segment cache read_bytes is {found}; use a non-zero multiple of block_bytes ({block})"
    )]
    CacheRead {
        /// The value given.
        found: usize,
        /// The block size in force.
        block: usize,
    },
    /// The segment cache's `read_ahead_bytes` is not a multiple of its
    /// `block_bytes`.
    #[error("segment cache read_ahead_bytes is {found}; use a multiple of block_bytes ({block})")]
    CacheReadAhead {
        /// The value given.
        found: usize,
        /// The block size in force.
        block: usize,
    },
    /// A partition's `checkpoint_bytes` is zero.
    #[error("checkpoint_bytes is 0; use at least 1 (the default is 524288, 512 KiB)")]
    CheckpointBytes,
    /// The newest segment holds synced batches past `max_segment_bytes`,
    /// which was lowered since they were written. Opening would cut them.
    #[error(
        "max_segment_bytes is {found}, but the newest segment holds synced batches up to byte {synced}; use at least {synced}"
    )]
    BelowSynced {
        /// The value given.
        found: u32,
        /// Where the synced batches end.
        synced: u32,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(change: impl FnOnce(&mut SegmentConfig)) -> Result<(), ConfigError> {
        let mut config = SegmentConfig::DEFAULT;
        change(&mut config);
        config.validate()
    }

    #[test]
    fn the_defaults_and_the_edges_of_each_range_are_accepted() {
        assert_eq!(SegmentConfig::default(), SegmentConfig::DEFAULT);
        assert_eq!(with(|_| {}), Ok(()));
        for block in [512, 1024, 2048, 4096] {
            assert_eq!(
                with(|c| {
                    c.block_bytes = block;
                    c.write_buffer_bytes = block;
                    c.preallocate_bytes = block;
                }),
                Ok(())
            );
        }
        assert_eq!(with(|c| c.index_interval_bytes = 1), Ok(()));
        assert_eq!(with(|c| c.max_segment_bytes = 4097), Ok(()));
    }

    #[test]
    fn each_setting_out_of_range_is_named() {
        for found in [0, 256, 768, 8192] {
            assert_eq!(
                with(|c| c.block_bytes = found),
                Err(ConfigError::BlockBytes { found })
            );
        }
        assert_eq!(
            with(|c| c.index_interval_bytes = 0),
            Err(ConfigError::IndexInterval)
        );
        for found in [0, 4096 + 512] {
            assert_eq!(
                with(|c| c.write_buffer_bytes = found),
                Err(ConfigError::WriteBuffer { found, block: 4096 })
            );
            assert_eq!(
                with(|c| c.preallocate_bytes = found),
                Err(ConfigError::Preallocate { found, block: 4096 })
            );
        }
        assert_eq!(
            with(|c| c.max_segment_bytes = 4096),
            Err(ConfigError::MaxSegment { found: 4096 })
        );
    }
}
