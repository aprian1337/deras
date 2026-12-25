// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `--disk`: measures what the disk of a data directory can do.
//!
//! One thread for each request that is under way at a time, each reading or
//! writing its own places of one file, past the page cache where the file
//! system allows it. The file is as large as fits the free space, up to
//! [`FILE_BYTES`], and is gone when this ends, however it ends.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use deras_server::io_profile::{IoProfile, Rate};

/// The size of a small request, the unit disks count IOPS in.
const SMALL: usize = 4096;
/// The size of a large one.
const LARGE: usize = 1024 * 1024;
/// Larger than the cache inside a disk.
const FILE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// How many requests at a time are tried.
const DEPTHS: [u64; 4] = [1, 4, 16, 64];
/// How many large ones: enough for the bandwidth of any disk.
const LARGE_DEPTH: u64 = 8;

/// How long to measure and on how much.
#[derive(Clone, Copy, Debug)]
pub(super) struct Plan {
    /// The size of the file.
    pub(super) bytes: u64,
    /// The time for each number.
    pub(super) each: Duration,
}

impl Plan {
    /// A plan for a disk with this many bytes free: a tenth of them at
    /// most, so a node that runs beside it is not disturbed.
    pub(super) fn new(free: u64) -> Result<Self, String> {
        let bytes = (free / 10).min(FILE_BYTES) / LARGE as u64 * LARGE as u64;
        if bytes < 64 * LARGE as u64 {
            return Err(format!(
                "{free} bytes are free, and measuring takes 640 MiB"
            ));
        }
        Ok(Self {
            bytes,
            each: Duration::from_secs(5),
        })
    }
}

/// Memory that starts at a multiple of 4 KiB, which direct I/O needs.
struct Aligned {
    bytes: Vec<u8>,
    start: usize,
}

impl Aligned {
    /// `len` bytes that do not compress, as some disks would.
    fn random(len: usize) -> Self {
        let mut bytes = vec![0; len + SMALL];
        fastrand::fill(&mut bytes);
        let start = bytes.as_ptr().align_offset(SMALL).min(SMALL);
        Self { bytes, start }
    }

    fn get(&mut self) -> &mut [u8] {
        let end = self.bytes.len() - SMALL + self.start;
        self.bytes.get_mut(self.start..end).unwrap_or_default()
    }
}

/// Opens the file without the page cache, or with it where the file system
/// has no other way.
fn open(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        let direct = i32::try_from(rustix::fs::OFlags::DIRECT.bits()).unwrap_or_default();
        if let Ok(file) = options.clone().custom_flags(direct).open(path) {
            return Ok(file);
        }
    }
    options.open(path)
}

#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, at)
}

#[cfg(unix)]
fn write_at(file: &File, buf: &[u8], at: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, buf, at)
}

#[cfg(not(unix))]
fn read_at(_: &File, _: &mut [u8], _: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(not(unix))]
fn write_at(_: &File, _: &[u8], _: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

/// Requests per second, or `unit` times as much, with `depth` under way at
/// a time, each made by `request` for the number it is given. A thread makes
/// one however slow the disk is.
fn rate(
    each: Duration,
    depth: u64,
    size: usize,
    unit: u64,
    request: impl Fn(&mut [u8], u64) -> io::Result<()> + Sync,
) -> io::Result<u64> {
    let next = AtomicU64::new(0);
    let started = Instant::now();
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..depth)
            .map(|_| {
                scope.spawn(|| {
                    let mut buffer = Aligned::random(size);
                    loop {
                        request(buffer.get(), next.fetch_add(1, Ordering::Relaxed))?;
                        if started.elapsed() >= each {
                            return Ok(());
                        }
                    }
                })
            })
            .collect();
        for worker in workers {
            worker
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("a thread panicked")))?;
        }
        io::Result::Ok(())
    })?;
    Ok(per_second(next.into_inner() * unit, started.elapsed()))
}

fn per_second(count: u64, time: Duration) -> u64 {
    let nanos = time.as_nanos().max(1);
    u64::try_from(u128::from(count) * 1_000_000_000 / nanos).unwrap_or(u64::MAX)
}

/// The middle of `times`.
fn median(times: &mut [Duration]) -> Duration {
    times.sort_unstable();
    times.get(times.len() / 2).copied().unwrap_or_default()
}

/// Measures the disk `directory` is on. `step` hears what comes next.
pub(super) fn measure(
    directory: &Path,
    plan: Plan,
    disk: String,
    measured: String,
    step: impl Fn(&str),
) -> io::Result<IoProfile> {
    let place = tempfile::Builder::new()
        .prefix(".deras-tune-")
        .tempfile_in(directory)?;
    let file = open(place.path())?;
    let blocks = plan.bytes / LARGE as u64;

    step("writing large blocks");
    // Written once from start to end: reads need something to read, and a
    // disk that gives out space as it is written is slower then.
    let started = Instant::now();
    let mut block = Aligned::random(LARGE);
    for at in 0..blocks {
        write_at(&file, block.get(), at * LARGE as u64)?;
    }
    file.sync_data()?;
    let filled = per_second(blocks * LARGE as u64, started.elapsed());
    let large = |n: u64| (n % blocks) * LARGE as u64;
    let writes = rate(plan.each, LARGE_DEPTH, LARGE, LARGE as u64, |buf, n| {
        write_at(&file, buf, large(n))
    })?;
    step("reading large blocks");
    let reads = rate(plan.each, LARGE_DEPTH, LARGE, LARGE as u64, |buf, n| {
        read_at(&file, buf, large(n))
    })?;

    let small = || fastrand::u64(..plan.bytes / SMALL as u64) * SMALL as u64;
    let mut depths = Vec::new();
    for depth in DEPTHS {
        step(&format!(
            "reading and writing small blocks, {depth} at a time"
        ));
        let read = rate(plan.each, depth, SMALL, 1, |buf, _| {
            read_at(&file, buf, small())
        })?;
        let write = rate(plan.each, depth, SMALL, 1, |buf, _| {
            write_at(&file, buf, small())
        })?;
        depths.push((depth, read, write));
    }

    step("syncing");
    let mut times = Vec::new();
    let started = Instant::now();
    let mut block = Aligned::random(SMALL);
    while started.elapsed() < plan.each {
        let one = Instant::now();
        write_at(&file, block.get(), small())?;
        file.sync_data()?;
        times.push(one.elapsed());
    }
    let best = |of: fn(&(u64, u64, u64)) -> u64| depths.iter().map(of).max().unwrap_or(0);
    Ok(IoProfile {
        disk,
        measured,
        read: Rate {
            bytes_per_second: reads,
            iops: best(|depth| depth.1),
        },
        write: Rate {
            bytes_per_second: writes.max(filled),
            iops: best(|depth| depth.2),
        },
        sync_us: u64::try_from(median(&mut times).as_micros()).unwrap_or(u64::MAX),
        depths,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_leaves_most_of_the_free_space() {
        const GIB: u64 = 1024 * 1024 * 1024;
        assert_eq!(Plan::new(1000 * GIB).unwrap().bytes, 4 * GIB);
        assert_eq!(Plan::new(20 * GIB).unwrap().bytes, 2 * GIB);
        assert_eq!(
            Plan::new(640 * 1024 * 1024).unwrap().bytes,
            64 * 1024 * 1024
        );
        let error = Plan::new(640 * 1024 * 1024 - 1).unwrap_err();
        assert_eq!(
            error,
            "671088639 bytes are free, and measuring takes 640 MiB"
        );
    }

    #[test]
    fn rates_and_medians() {
        assert_eq!(per_second(500, Duration::from_millis(250)), 2000);
        assert_eq!(per_second(5, Duration::ZERO), 5_000_000_000);
        let ms = Duration::from_millis;
        assert_eq!(median(&mut [ms(9), ms(1), ms(5)]), ms(5));
        assert_eq!(median(&mut [5, 4, 3, 2, 1].map(ms)), ms(3));
        assert_eq!(median(&mut []), Duration::ZERO);
        let mut buffer = Aligned::random(SMALL);
        assert_eq!(buffer.get().len(), SMALL);
        assert_eq!(buffer.get().as_ptr().align_offset(SMALL), 0);
    }

    #[test]
    fn a_rate_counts_what_was_done_and_an_error_ends_it() {
        let done = AtomicU64::new(0);
        let started = Instant::now();
        let each = Duration::from_millis(20);
        let counted = rate(each, 2, SMALL, 1000, |_, _| {
            done.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        let least = per_second(done.into_inner() * 1000, started.elapsed());
        assert!(counted.unwrap() >= least && least > 0);
        let error = rate(each, 2, SMALL, 1, |_, n| match n {
            0 => Ok(()),
            _ => Err(io::ErrorKind::StorageFull.into()),
        });
        assert_eq!(error.unwrap_err().kind(), io::ErrorKind::StorageFull);
    }

    #[test]
    #[cfg(unix)]
    fn what_is_written_is_read_back() {
        let place = tempfile::NamedTempFile::new().unwrap();
        let file = open(place.path()).unwrap();
        let (mut written, mut read) = (Aligned::random(SMALL), Aligned::random(SMALL));
        write_at(&file, written.get(), SMALL as u64).unwrap();
        read_at(&file, read.get(), SMALL as u64).unwrap();
        assert_eq!(written.get(), read.get());
        assert!(read_at(&file, read.get(), 2 * SMALL as u64).is_err());
    }

    #[test]
    #[cfg(unix)]
    fn a_disk_is_measured_and_left_as_it_was() {
        let directory = tempfile::tempdir().unwrap();
        let plan = Plan {
            bytes: 4 * LARGE as u64,
            each: Duration::from_millis(20),
        };
        let steps = std::cell::Cell::new(0);
        let profile = measure(directory.path(), plan, "sda".into(), "today".into(), |_| {
            steps.set(steps.get() + 1);
        });
        let profile = profile.unwrap();
        assert_eq!((profile.disk.as_str(), steps.get()), ("sda", 7));
        for rate in [profile.read, profile.write] {
            assert!(rate.bytes_per_second > 0 && rate.iops > 0, "{profile:?}");
        }
        assert!(profile.sync_us > 0);
        assert_eq!(profile.depths.len(), DEPTHS.len());
        let most = profile.depths.iter().map(|depth| depth.1).max();
        assert_eq!(most, Some(profile.read.iops));
        let left = std::fs::read_dir(directory.path()).unwrap().count();
        assert_eq!(left, 0);
    }
}
