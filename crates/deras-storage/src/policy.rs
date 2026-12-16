// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Settings of a partition log: when to roll segments and when to sync.

use core::fmt;
use core::num::NonZeroU32;
use core::str::FromStr;

use crate::config::{ConfigError, SegmentConfig};
use crate::index::DATA_START;

/// When a partition makes appended batches durable, and so when they count
/// as written (PLAN 5.4).
///
/// ```
/// use deras_storage::FsyncPolicy;
///
/// let policy: FsyncPolicy = "interval:50".parse()?;
/// assert_eq!(policy.to_string(), "interval:50");
/// assert!(policy.trade_off().is_some());
/// assert_eq!(FsyncPolicy::default(), FsyncPolicy::PerBatch);
/// # Ok::<_, deras_storage::ParsePolicyError>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FsyncPolicy {
    /// A batch counts as written only once it is on disk. One sync covers
    /// every batch that arrived while the previous sync ran (group commit).
    #[default]
    PerBatch,
    /// A batch counts as written once the file system has it; the log is
    /// synced at most this many milliseconds after a batch arrives.
    Interval {
        /// The longest time an acknowledged batch waits to be synced.
        interval_ms: NonZeroU32,
    },
    /// A batch counts as written once the file system has it, and the
    /// operating system decides when it reaches the disk.
    None,
}

impl FsyncPolicy {
    /// What a policy other than `per-batch` gives up, for the log line and
    /// the metric that report it (PLAN 5.18); `None` for `per-batch`.
    #[must_use]
    pub const fn trade_off(self) -> Option<&'static str> {
        match self {
            Self::PerBatch => None,
            Self::Interval { .. } => Some(
                "acknowledged batches not yet synced are lost if the machine loses power; \
                 at most one interval of them",
            ),
            Self::None => Some(
                "acknowledged batches are lost if the machine loses power before the \
                 operating system writes them",
            ),
        }
    }
}

impl fmt::Display for FsyncPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PerBatch => f.write_str("per-batch"),
            Self::Interval { interval_ms } => write!(f, "interval:{interval_ms}"),
            Self::None => f.write_str("none"),
        }
    }
}

/// A string that names no [`FsyncPolicy`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{found:?} is not an fsync policy; use per-batch, interval:<milliseconds> or none")]
#[non_exhaustive]
pub struct ParsePolicyError {
    /// The string given.
    pub found: String,
}

impl FromStr for FsyncPolicy {
    type Err = ParsePolicyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let invalid = || ParsePolicyError {
            found: s.to_owned(),
        };
        match s {
            "per-batch" => Ok(Self::PerBatch),
            "none" => Ok(Self::None),
            _ => {
                let ms = s.strip_prefix("interval:").ok_or_else(invalid)?;
                // Only plain digits: no sign, space or leading plus.
                if ms.is_empty() || !ms.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid());
                }
                let interval_ms = ms.parse::<NonZeroU32>().map_err(|_| invalid())?;
                Ok(Self::Interval { interval_ms })
            }
        }
    }
}

/// Settings of one partition log.
///
/// ```
/// use deras_storage::{FsyncPolicy, LogConfig};
///
/// let config = LogConfig::default();
/// assert_eq!(config.segment.max_segment_bytes, 1 << 30);
/// assert_eq!(config.segment_ms, 7 * 24 * 60 * 60 * 1000);
/// assert_eq!(config.fsync, FsyncPolicy::PerBatch);
/// assert_eq!(config.checkpoint_bytes, 512 * 1024);
/// assert!(config.validate().is_ok());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LogConfig {
    /// Settings of each segment. Its `max_segment_bytes` is the partition's
    /// `segment_bytes`: a segment rolls before a batch would pass it.
    pub segment: SegmentConfig,
    /// A segment rolls before a batch arrives this many milliseconds of wall
    /// time after it was created, so retention can drop old data.
    pub segment_ms: u64,
    /// When appended batches count as written.
    pub fsync: FsyncPolicy,
    /// Bytes of batches synced to the active segment between recovery
    /// points (ADR 0010). A restart after a crash reads about this much of
    /// the active segment, and each point costs a sync of the index files
    /// and of the Raft state.
    pub checkpoint_bytes: u32,
}

impl LogConfig {
    /// The defaults of PLAN 5.4: 1 GiB segments rolled after 7 days at the
    /// latest, `per-batch` fsync, the segment defaults of ADR 0006, and a
    /// recovery point every 512 KiB, so a restart reads at most about 1 MiB
    /// of each partition (ADR 0010).
    pub const DEFAULT: Self = Self {
        segment: SegmentConfig {
            max_segment_bytes: 1 << 30,
            ..SegmentConfig::DEFAULT
        },
        segment_ms: 7 * 24 * 60 * 60 * 1000,
        fsync: FsyncPolicy::PerBatch,
        checkpoint_bytes: 512 * 1024,
    };

    /// Checks that the settings can be used together: those of the segment,
    /// and a segment size that holds the largest batch, so every batch fits
    /// in an empty segment.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] names the first setting that is out of range.
    pub const fn validate(&self) -> Result<(), ConfigError> {
        if let Err(e) = self.segment.validate() {
            return Err(e);
        }
        let min = DATA_START as u64 + self.segment.limits.max_batch_len as u64;
        if (self.segment.max_segment_bytes as u64) < min {
            return Err(ConfigError::SegmentBytes {
                found: self.segment.max_segment_bytes,
                min,
            });
        }
        if self.segment_ms == 0 {
            return Err(ConfigError::SegmentMs);
        }
        if self.checkpoint_bytes == 0 {
            return Err(ConfigError::CheckpointBytes);
        }
        Ok(())
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use deras_proto::batch::Limits;

    use super::*;

    fn interval(ms: u32) -> FsyncPolicy {
        FsyncPolicy::Interval {
            interval_ms: NonZeroU32::new(ms).unwrap(),
        }
    }

    #[test]
    fn policies_read_back_as_written() {
        for policy in [
            FsyncPolicy::PerBatch,
            FsyncPolicy::None,
            interval(1),
            interval(u32::MAX),
        ] {
            assert_eq!(policy.to_string().parse::<FsyncPolicy>(), Ok(policy));
        }
        assert_eq!("interval:0050".parse(), Ok(interval(50)));
    }

    #[test]
    fn other_strings_are_refused_by_name() {
        for found in [
            "",
            "per_batch",
            "Per-Batch",
            "always",
            "interval",
            "interval:",
            "interval:0",
            "interval:-5",
            "interval:+5",
            "interval: 5",
            "interval:5ms",
            "interval:4294967296",
            " none",
        ] {
            let err = found.parse::<FsyncPolicy>().unwrap_err();
            assert_eq!(err.found, found);
            assert!(err.to_string().contains("per-batch, interval:"), "{err}");
        }
    }

    #[test]
    fn only_policies_that_give_up_durability_name_a_trade_off() {
        assert_eq!(FsyncPolicy::PerBatch.trade_off(), None);
        assert!(interval(5).trade_off().unwrap().contains("one interval"));
        assert!(
            FsyncPolicy::None
                .trade_off()
                .unwrap()
                .contains("operating system")
        );
    }

    fn with(change: impl FnOnce(&mut LogConfig)) -> Result<(), ConfigError> {
        let mut config = LogConfig::DEFAULT;
        change(&mut config);
        config.validate()
    }

    #[test]
    fn the_defaults_are_those_of_plan_5_4() {
        let config = LogConfig::default();
        assert_eq!(config, LogConfig::DEFAULT);
        assert_eq!(config.segment.max_segment_bytes, 1_073_741_824);
        assert_eq!(config.segment_ms, 604_800_000);
        assert_eq!(config.fsync, FsyncPolicy::PerBatch);
        assert_eq!(
            config.segment.block_bytes,
            SegmentConfig::DEFAULT.block_bytes
        );
    }

    #[test]
    fn segments_must_hold_the_largest_batch() {
        assert_eq!(LogConfig::default(), LogConfig::DEFAULT);
        assert_eq!(with(|_| {}), Ok(()));
        let limits = Limits {
            max_batch_len: 1000,
            ..Limits::DEFAULT
        };
        assert_eq!(
            with(|c| {
                c.segment.limits = limits;
                c.segment.max_segment_bytes = 5096;
            }),
            Ok(())
        );
        assert_eq!(
            with(|c| {
                c.segment.limits = limits;
                c.segment.max_segment_bytes = 5095;
            }),
            Err(ConfigError::SegmentBytes {
                found: 5095,
                min: 5096
            })
        );
        assert_eq!(
            with(|c| c.segment.block_bytes = 3),
            Err(ConfigError::BlockBytes { found: 3 })
        );
        assert_eq!(with(|c| c.segment_ms = 0), Err(ConfigError::SegmentMs));
        assert_eq!(with(|c| c.segment_ms = 1), Ok(()));
    }
}
