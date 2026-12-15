// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A full data disk as a normal condition (PLAN 5.18 item 5, issue #81).
//!
//! A [`SpaceGuard`] watches the free space of one data disk for one shard.
//! While free space stays above a reserve, by default 5% of the disk,
//! writes are admitted; below it, every write is refused with a
//! [`DiskFull`] that names the disk, and the node keeps serving reads. A
//! write the file system itself refuses for lack of space
//! ([`deras_io::is_no_space`]) stops writes the same way, and the
//! [`PartitionLog`](crate::PartitionLog) discards the batch it was writing,
//! so the segment stays whole. Writes resume once free space is back above
//! the reserve by one more percent of the disk, so a disk hovering at the
//! line does not flip writes on and off with every batch.
//!
//! Nothing is deleted to make room: only retention frees space.
//!
//! The guard does no I/O and reads no clock. The shard asks it whether a
//! measurement is due, reads [`Fs::space`] itself or through
//! [`check`](SpaceGuard::check), and hands the result back. Measurements
//! are due once a check interval has passed, once enough bytes were
//! admitted to eat a share of the headroom left, and while the disk is
//! full, so a fast writer cannot fill the disk between two readings and a
//! full disk is seen to empty again.
//!
//! ```
//! use core::time::Duration;
//! use std::path::Path;
//!
//! use deras_io::{Instant, Space};
//! use deras_storage::{SpaceConfig, SpaceEvent, SpaceGuard};
//!
//! let mut guard = SpaceGuard::new(Path::new("/var/lib/deras"), SpaceConfig::default())?;
//! let now = Instant::ZERO;
//! assert!(guard.measure_due(now), "nothing is known before the first reading");
//!
//! // 4 of 100 bytes free is under the 5% reserve: writes stop.
//! let event = guard.measured(Space::new(100, 4), now);
//! assert!(matches!(event, Some(SpaceEvent::Full(_))));
//! let refused = guard.admit(10).unwrap_err();
//! assert_eq!(
//!     refused.to_string(),
//!     "the disk holding /var/lib/deras is full: 4 bytes of 100 bytes free, under the 5% \
//!      reserve; writes resume once 6 bytes are free"
//! );
//!
//! // Retention freed space: writes resume.
//! let later = now.saturating_add(Duration::from_secs(1));
//! let event = guard.measured(Space::new(100, 50), later);
//! assert!(matches!(event, Some(SpaceEvent::Resumed { .. })));
//! assert!(guard.admit(10).is_ok());
//! # Ok::<_, deras_storage::ConfigError>(())
//! ```

use core::fmt;
use core::time::Duration;
use std::path::Path;
use std::sync::Arc;

use deras_io::{Fs, Instant, Space};

use crate::config::ConfigError;
use crate::error::StorageError;

/// The largest reserve: more would leave half of every disk unused.
pub const MAX_RESERVE_PERCENT: u8 = 50;

/// Bytes admitted between readings never pass this share of the headroom
/// left above the reserve: other shards write to the same disk.
const HEADROOM_SHARE: u64 = 8;

/// Writes resume this many hundredths of the disk above the reserve.
const RESUME_MARGIN_PERCENT: u64 = 1;

/// How a [`SpaceGuard`] runs.
///
/// ```
/// use deras_storage::SpaceConfig;
///
/// let config = SpaceConfig::default();
/// assert_eq!(config.reserve_percent, 5);
/// assert!(config.validate().is_ok());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SpaceConfig {
    /// Writes stop when free space drops below this share of the disk, in
    /// percent, from 0 to [`MAX_RESERVE_PERCENT`]. At 0, writes stop only
    /// when the file system refuses one.
    pub reserve_percent: u8,
    /// Free space is read at least this often.
    pub check_interval: Duration,
}

impl SpaceConfig {
    /// A 5% reserve, read every second (PLAN 5.18).
    pub const DEFAULT: Self = Self {
        reserve_percent: 5,
        check_interval: Duration::from_secs(1),
    };

    /// Checks that the settings can be used.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] names the first setting that is out of range.
    pub const fn validate(&self) -> Result<(), ConfigError> {
        if self.reserve_percent > MAX_RESERVE_PERCENT {
            return Err(ConfigError::ReservePercent {
                found: self.reserve_percent,
            });
        }
        if self.check_interval.is_zero() {
            return Err(ConfigError::CheckInterval);
        }
        Ok(())
    }
}

impl Default for SpaceConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Why writes to a disk stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FullCause {
    /// A reading found free space under the reserve.
    Reserve {
        /// Bytes free at the reading.
        available_bytes: u64,
        /// Size of the disk.
        total_bytes: u64,
        /// The reserve in force, in percent.
        reserve_percent: u8,
        /// Free bytes at which writes resume.
        resume_bytes: u64,
    },
    /// The file system refused a write for lack of space.
    NoSpace,
}

/// Writes to a data disk stopped because it is full. Reads go on, and
/// writes resume by themselves once space is freed: retry later.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the disk holding {} is full: {cause}", path.display())]
#[non_exhaustive]
pub struct DiskFull {
    /// A path on the disk: the data directory or the partition's directory.
    pub path: Arc<Path>,
    /// Why writes stopped.
    pub cause: FullCause,
}

impl fmt::Display for FullCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Reserve {
                available_bytes,
                total_bytes,
                reserve_percent,
                resume_bytes,
            } => write!(
                f,
                "{} of {} free, under the {reserve_percent}% reserve; writes resume once {} are free",
                Bytes(available_bytes),
                Bytes(total_bytes),
                Bytes(resume_bytes),
            ),
            Self::NoSpace => f.write_str(
                "the file system has no space left for a write; writes resume once space is freed",
            ),
        }
    }
}

/// A change in whether a disk takes writes: the line to log and alert on.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SpaceEvent {
    /// Writes stopped.
    Full(DiskFull),
    /// Writes resumed.
    Resumed {
        /// A path on the disk.
        path: Arc<Path>,
        /// Bytes free at the reading.
        available_bytes: u64,
        /// Size of the disk.
        total_bytes: u64,
    },
}

impl fmt::Display for SpaceEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(full) => write!(f, "{full}; writes are refused and reads go on"),
            Self::Resumed {
                path,
                available_bytes,
                total_bytes,
            } => write!(
                f,
                "the disk holding {} has {} of {} free again; writes resume",
                path.display(),
                Bytes(*available_bytes),
                Bytes(*total_bytes),
            ),
        }
    }
}

/// What a [`SpaceGuard`] last read, for gauges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SpaceGauges {
    /// Size of the disk at the last reading, or 0 before the first.
    pub total_bytes: u64,
    /// Bytes free at the last reading, or 0 before the first.
    pub available_bytes: u64,
    /// The reserve in bytes at the last reading.
    pub reserve_bytes: u64,
    /// Whether writes are refused now: the gauge to alert on.
    pub full: bool,
}

/// Counts of a [`SpaceGuard`]'s work since it was made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SpaceStats {
    /// Readings of free space.
    pub measurements: u64,
    /// Times writes stopped.
    pub times_full: u64,
    /// Writes refused while the disk was full.
    pub refused_writes: u64,
    /// Bytes of the writes refused.
    pub refused_bytes: u64,
    /// Writes the file system refused for lack of space.
    pub no_space_errors: u64,
}

/// Watches the free space of one data disk for one shard. See the
/// [module docs](self).
#[derive(Debug)]
pub struct SpaceGuard {
    path: Arc<Path>,
    config: SpaceConfig,
    /// The last reading and when it was taken.
    last: Option<(Space, Instant)>,
    /// Bytes admitted since the last reading.
    admitted: u64,
    /// Bytes that may be admitted before the next reading is due.
    budget: u64,
    full: Option<FullCause>,
    stats: SpaceStats,
}

impl SpaceGuard {
    /// A guard for the disk holding `path`, with nothing read yet: writes
    /// are admitted until a reading says otherwise.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] for unusable settings.
    pub fn new(path: &Path, config: SpaceConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(Self {
            path: Arc::from(path),
            config,
            last: None,
            admitted: 0,
            budget: 0,
            full: None,
            stats: SpaceStats::default(),
        })
    }

    /// The path whose disk the guard watches.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The settings the guard runs with.
    #[must_use]
    pub const fn config(&self) -> &SpaceConfig {
        &self.config
    }

    /// Whether writes are refused now.
    #[must_use]
    pub const fn is_full(&self) -> bool {
        self.full.is_some()
    }

    /// Whether free space should be read now: never read yet, the check
    /// interval passed, the disk is full, or the bytes admitted since the
    /// last reading may have eaten a share of the headroom.
    #[must_use]
    pub fn measure_due(&self, now: Instant) -> bool {
        let Some((_, at)) = self.last else {
            return true;
        };
        self.full.is_some()
            || self.admitted >= self.budget
            || now.saturating_duration_since(at) >= self.config.check_interval
    }

    /// Takes a reading of free space taken at `now`, and returns the change
    /// in whether writes are admitted, if there is one.
    pub fn measured(&mut self, space: Space, now: Instant) -> Option<SpaceEvent> {
        self.stats.measurements += 1;
        self.last = Some((space, now));
        self.admitted = 0;
        let total = space.total_bytes();
        let available = space.available_bytes();
        let reserve = percent_of(total, u64::from(self.config.reserve_percent));
        let resume = reserve
            .saturating_add(percent_of(total, RESUME_MARGIN_PERCENT))
            .min(total);
        self.budget = (available.saturating_sub(reserve) / HEADROOM_SHARE).max(1);
        match self.full {
            Some(_) if available >= resume => {
                self.full = None;
                Some(SpaceEvent::Resumed {
                    path: Arc::clone(&self.path),
                    available_bytes: available,
                    total_bytes: total,
                })
            }
            None if available < reserve => {
                let cause = FullCause::Reserve {
                    available_bytes: available,
                    total_bytes: total,
                    reserve_percent: self.config.reserve_percent,
                    resume_bytes: resume,
                };
                Some(self.stop(cause))
            }
            Some(_) | None => None,
        }
    }

    /// Notes that the file system refused a write for lack of space, and
    /// returns the change in whether writes are admitted, if there is one.
    /// A reading is due at once: it tells when writes may resume.
    pub fn no_space(&mut self) -> Option<SpaceEvent> {
        self.stats.no_space_errors += 1;
        match self.full {
            Some(_) => None,
            None => Some(self.stop(FullCause::NoSpace)),
        }
    }

    fn stop(&mut self, cause: FullCause) -> SpaceEvent {
        self.stats.times_full += 1;
        self.full = Some(cause);
        SpaceEvent::Full(DiskFull {
            path: Arc::clone(&self.path),
            cause,
        })
    }

    /// Admits a write of `bytes`, or refuses it while the disk is full.
    ///
    /// # Errors
    ///
    /// [`DiskFull`] while writes are refused: retry later.
    pub fn admit(&mut self, bytes: u64) -> Result<(), DiskFull> {
        if let Some(cause) = self.full {
            self.stats.refused_writes += 1;
            self.stats.refused_bytes = self.stats.refused_bytes.saturating_add(bytes);
            return Err(DiskFull {
                path: Arc::clone(&self.path),
                cause,
            });
        }
        self.admitted = self.admitted.saturating_add(bytes);
        Ok(())
    }

    /// Reads free space with `fs` if a reading is due (see
    /// [`measure_due`](Self::measure_due)), and returns the change in
    /// whether writes are admitted, if there is one.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if free space cannot be read. Nothing changes
    /// then: writes go on being admitted or refused as before.
    pub async fn check<S: Fs>(
        &mut self,
        fs: &S,
        now: Instant,
    ) -> Result<Option<SpaceEvent>, StorageError> {
        if !self.measure_due(now) {
            return Ok(None);
        }
        let space = fs
            .space(&self.path)
            .await
            .map_err(StorageError::io("read free space"))?;
        Ok(self.measured(space, now))
    }

    /// What the guard last read, for gauges.
    #[must_use]
    pub fn gauges(&self) -> SpaceGauges {
        let (total, available) = self.last.map_or((0, 0), |(space, _)| {
            (space.total_bytes(), space.available_bytes())
        });
        SpaceGauges {
            total_bytes: total,
            available_bytes: available,
            reserve_bytes: percent_of(total, u64::from(self.config.reserve_percent)),
            full: self.full.is_some(),
        }
    }

    /// Counts of the guard's work since it was made.
    #[must_use]
    pub const fn stats(&self) -> SpaceStats {
        self.stats
    }
}

/// `percent` hundredths of `total`, rounded down.
fn percent_of(total: u64, percent: u64) -> u64 {
    let share = u128::from(total) * u128::from(percent) / 100;
    u64::try_from(share).unwrap_or(u64::MAX)
}

/// A byte count for people: exact under 1 KiB, else in binary units with
/// one decimal.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Bytes(pub(crate) u64);

impl fmt::Display for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const UNITS: [&str; 6] = ["KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
        let bytes = self.0;
        if bytes < 1024 {
            return if bytes == 1 {
                f.write_str("1 byte")
            } else {
                write!(f, "{bytes} bytes")
            };
        }
        // Tenths of the unit, rounded down so a value never reads as more
        // free space than there is.
        let mut unit = 0;
        let mut scaled = u128::from(bytes) * 10 / 1024;
        while scaled >= 10 * 1024 && unit + 1 < UNITS.len() {
            scaled /= 1024;
            unit += 1;
        }
        write!(f, "{}.{} {}", scaled / 10, scaled % 10, UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn guard(reserve_percent: u8) -> SpaceGuard {
        let config = SpaceConfig {
            reserve_percent,
            ..SpaceConfig::DEFAULT
        };
        SpaceGuard::new(Path::new("/data"), config).unwrap()
    }

    fn at(seconds: u64) -> Instant {
        Instant::ZERO.saturating_add(Duration::from_secs(seconds))
    }

    #[test]
    fn settings_out_of_range_are_named() {
        let with = |reserve_percent, check_interval| {
            SpaceConfig {
                reserve_percent,
                check_interval,
            }
            .validate()
        };
        assert_eq!(with(0, SECOND), Ok(()));
        assert_eq!(with(MAX_RESERVE_PERCENT, SECOND), Ok(()));
        assert_eq!(
            with(MAX_RESERVE_PERCENT + 1, SECOND),
            Err(ConfigError::ReservePercent { found: 51 })
        );
        assert_eq!(with(5, Duration::ZERO), Err(ConfigError::CheckInterval));
        assert_eq!(SpaceConfig::default(), SpaceConfig::DEFAULT);
        assert!(
            SpaceGuard::new(
                Path::new("/d"),
                SpaceConfig {
                    reserve_percent: 99,
                    ..SpaceConfig::DEFAULT
                }
            )
            .is_err()
        );
    }

    #[test]
    fn writes_stop_just_under_the_reserve_and_resume_one_percent_above_it() {
        let mut guard = guard(5);
        assert!(guard.admit(1).is_ok(), "writes go on before any reading");
        assert_eq!(guard.measured(Space::new(1000, 50), at(0)), None);
        assert!(!guard.is_full(), "exactly the reserve is not under it");
        let Some(SpaceEvent::Full(full)) = guard.measured(Space::new(1000, 49), at(1)) else {
            panic!("one byte under the reserve stops writes");
        };
        assert_eq!(
            full.cause,
            FullCause::Reserve {
                available_bytes: 49,
                total_bytes: 1000,
                reserve_percent: 5,
                resume_bytes: 60,
            }
        );
        assert_eq!(guard.measured(Space::new(1000, 59), at(2)), None);
        assert!(guard.is_full(), "writes stay stopped inside the margin");
        assert!(matches!(
            guard.measured(Space::new(1000, 60), at(3)),
            Some(SpaceEvent::Resumed {
                available_bytes: 60,
                total_bytes: 1000,
                ..
            })
        ));
        assert!(!guard.is_full());
        assert_eq!(guard.measured(Space::new(1000, 55), at(4)), None);
        assert!(!guard.is_full(), "inside the margin, writes stay on too");
        let stats = guard.stats();
        assert_eq!((stats.measurements, stats.times_full), (5, 1));
    }

    #[test]
    fn refused_writes_name_the_disk_and_are_counted() {
        let mut guard = guard(5);
        guard.measured(Space::new(10 << 30, 100 << 20), at(0));
        let refused = guard.admit(4096).unwrap_err();
        assert_eq!(&*refused.path, Path::new("/data"));
        assert_eq!(
            refused.to_string(),
            "the disk holding /data is full: 100.0 MiB of 10.0 GiB free, under the 5% \
             reserve; writes resume once 614.3 MiB are free"
        );
        assert!(guard.admit(10).is_err());
        let stats = guard.stats();
        assert_eq!((stats.refused_writes, stats.refused_bytes), (2, 4106));
        let gauges = guard.gauges();
        assert!(gauges.full);
        assert_eq!(gauges.reserve_bytes, (10 << 30) / 20);
        assert_eq!(gauges.available_bytes, 100 << 20);
        assert_eq!(gauges.total_bytes, 10 << 30);
    }

    #[test]
    fn a_refused_write_stops_writes_until_a_reading_finds_space() {
        let mut guard = guard(0);
        guard.measured(Space::new(1000, 900), at(0));
        assert!(!guard.measure_due(at(0)));
        let Some(event) = guard.no_space() else {
            panic!("the first refusal stops writes");
        };
        assert_eq!(
            event.to_string(),
            "the disk holding /data is full: the file system has no space left for a write; \
             writes resume once space is freed; writes are refused and reads go on"
        );
        assert_eq!(guard.no_space(), None, "a second refusal changes nothing");
        assert!(guard.measure_due(at(0)), "a full disk is read at once");
        assert!(guard.admit(1).is_err());
        assert_eq!(guard.measured(Space::new(1000, 9), at(0)), None);
        let event = guard.measured(Space::new(1000, 10), at(1)).unwrap();
        assert_eq!(
            event.to_string(),
            "the disk holding /data has 10 bytes of 1000 bytes free again; writes resume"
        );
        assert!(guard.admit(1).is_ok());
        assert_eq!(guard.stats().no_space_errors, 2);
    }

    #[test]
    fn readings_come_due_by_time_and_by_bytes_admitted() {
        let mut guard = guard(10);
        assert!(guard.measure_due(Instant::ZERO));
        // 900 bytes of headroom above the 100-byte reserve: an eighth of it
        // may be admitted before the next reading.
        guard.measured(Space::new(1000, 1000), at(0));
        assert!(!guard.measure_due(at(0)));
        guard.admit(111).unwrap();
        assert!(!guard.measure_due(at(0)));
        guard.admit(1).unwrap();
        assert!(guard.measure_due(at(0)), "112 bytes is an eighth of 900");
        guard.measured(Space::new(1000, 1000), at(0));
        assert!(!guard.measure_due(at(0)), "a reading resets the count");
        assert!(!guard.measure_due(Instant::ZERO.saturating_add(SECOND / 2)));
        assert!(guard.measure_due(at(1)), "a second passed");
    }

    #[test]
    fn a_disk_with_no_headroom_is_read_before_every_write() {
        let mut guard = guard(0);
        guard.measured(Space::new(1000, 0), at(0));
        assert!(!guard.is_full(), "no reserve: only a refusal stops writes");
        assert!(!guard.measure_due(at(0)));
        guard.admit(1).unwrap();
        assert!(guard.measure_due(at(0)));
    }

    #[test]
    fn the_guard_reads_free_space_through_the_file_system() {
        use deras_io::mem::{MemFs, block_on};
        let fs = MemFs::new();
        fs.set_capacity(Some(1000));
        let mut guard = SpaceGuard::new(Path::new(""), SpaceConfig::default()).unwrap();
        block_on(async {
            assert_eq!(guard.check(&fs, at(0)).await.unwrap(), None);
            let file = fs
                .open(Path::new("f"), deras_io::OpenMode::Create)
                .await
                .unwrap();
            deras_io::write_all_at(&file, vec![1; 960], 0)
                .await
                .0
                .unwrap();
            assert_eq!(
                guard.check(&fs, at(0)).await.unwrap(),
                None,
                "no reading is due yet"
            );
            assert!(matches!(
                guard.check(&fs, at(1)).await.unwrap(),
                Some(SpaceEvent::Full(_))
            ));
            let mut missing = SpaceGuard::new(Path::new("gone"), SpaceConfig::default()).unwrap();
            assert!(matches!(
                missing.check(&fs, at(0)).await,
                Err(StorageError::Io { .. })
            ));
            assert!(!missing.is_full(), "a failed reading changes nothing");
        });
    }

    #[test]
    fn byte_counts_read_for_people() {
        let shown = |bytes: u64| Bytes(bytes).to_string();
        assert_eq!(shown(0), "0 bytes");
        assert_eq!(shown(1), "1 byte");
        assert_eq!(shown(1023), "1023 bytes");
        assert_eq!(shown(1024), "1.0 KiB");
        assert_eq!(shown(1535), "1.4 KiB");
        assert_eq!(shown(1536), "1.5 KiB");
        assert_eq!(shown((1 << 20) - 1), "1023.9 KiB");
        assert_eq!(shown(1 << 20), "1.0 MiB");
        assert_eq!(shown(5 << 30), "5.0 GiB");
        assert_eq!(shown(u64::MAX), "15.9 EiB");
    }

    proptest! {
        /// Whatever the readings, writes are refused exactly while the last
        /// reading put the disk under the reserve, or inside the margin
        /// after it was, or the file system refused a write since.
        #[test]
        fn writes_are_refused_only_while_the_disk_is_full(
            reserve in 0..=MAX_RESERVE_PERCENT,
            total in 1..u64::MAX,
            steps in proptest::collection::vec((any::<u64>(), any::<bool>()), 1..64),
        ) {
            let mut guard = guard(reserve);
            let reserve_bytes = percent_of(total, u64::from(reserve));
            let resume = (reserve_bytes + total / 100).min(total);
            let mut full = false;
            for (i, (available, refused)) in steps.into_iter().enumerate() {
                let space = Space::new(total, available);
                let available = space.available_bytes();
                let event = if refused {
                    guard.no_space()
                } else {
                    guard.measured(space, at(i as u64))
                };
                let was = full;
                if refused {
                    full = true;
                } else if full {
                    full = available < resume;
                } else {
                    full = available < reserve_bytes;
                }
                prop_assert_eq!(guard.is_full(), full);
                prop_assert_eq!(guard.admit(1).is_err(), full);
                prop_assert_eq!(guard.gauges().full, full);
                match event {
                    Some(SpaceEvent::Full(_)) => prop_assert!(!was && full),
                    Some(SpaceEvent::Resumed { .. }) => prop_assert!(was && !full),
                    None => prop_assert_eq!(was, full),
                }
            }
        }
    }
}
