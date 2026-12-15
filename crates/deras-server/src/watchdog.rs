// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The systemd watchdog, fed only while every shard makes progress.
//!
//! A ping from a thread that only proves the process exists would keep a
//! node with a stuck shard alive forever. Instead each shard bumps its own
//! heartbeat from a task on its event loop, and the main thread sends
//! `WATCHDOG=1` only when every heartbeat moved since its last check. A shard
//! whose loop is blocked stops the pings, and systemd restarts the node
//! (crash-only, PLAN 16.2).

use std::ffi::OsStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The variable with the watchdog interval in microseconds.
pub(crate) const USEC_VAR: &str = "WATCHDOG_USEC";
/// The variable with the process the watchdog belongs to.
pub(crate) const PID_VAR: &str = "WATCHDOG_PID";
/// Shortest period for checks and heartbeats, so a tiny interval cannot spin.
const MIN_PERIOD: Duration = Duration::from_millis(1);

/// The watchdog the service manager asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Watchdog {
    /// How long systemd waits for a ping before it kills the node.
    interval: Duration,
}

impl Watchdog {
    /// The watchdog from the values of [`USEC_VAR`] and [`PID_VAR`]: `None`
    /// when there is none for process `own_pid`, an error message when the
    /// interval cannot be read. As in `sd_watchdog_enabled(3)`, a watchdog
    /// for another process is not ours, and an interval of 0 means none.
    pub(crate) fn from_env(
        usec: Option<&OsStr>,
        pid: Option<&OsStr>,
        own_pid: u32,
    ) -> Result<Option<Self>, String> {
        let Some(usec) = usec else {
            return Ok(None);
        };
        if let Some(pid) = pid {
            let pid = pid
                .to_str()
                .and_then(|p| p.parse::<u32>().ok())
                .ok_or_else(|| format!("{PID_VAR} `{}` is not a process ID", pid.display()))?;
            if pid != own_pid {
                return Ok(None);
            }
        }
        let micros = usec
            .to_str()
            .and_then(|u| u.parse::<u64>().ok())
            .ok_or_else(|| {
                format!(
                    "{USEC_VAR} `{}` is not a whole number of microseconds",
                    usec.display()
                )
            })?;
        Ok((micros > 0).then(|| Self {
            interval: Duration::from_micros(micros),
        }))
    }

    pub(crate) fn interval(self) -> Duration {
        self.interval
    }

    /// How often the main thread checks the heartbeats and pings: half the
    /// interval, as `sd_watchdog_enabled(3)` advises, so one late check
    /// does not cost a restart.
    pub(crate) fn check_every(self) -> Duration {
        (self.interval / 2).max(MIN_PERIOD)
    }

    /// When to check next, after a check (or the start) at `now`: a full
    /// period later, even after a late wake-up, since checks in a row would
    /// find no beats between them.
    pub(crate) fn next_check(self, now: Instant) -> Instant {
        now + self.check_every()
    }

    /// How often each shard beats: twice per check, so a healthy shard
    /// always moves between two checks even when a timer fires late.
    pub(crate) fn beat_every(self) -> Duration {
        (self.interval / 4).max(MIN_PERIOD)
    }
}

/// One progress counter per shard.
#[derive(Debug)]
pub(crate) struct Heartbeats {
    beats: Box<[Beat]>,
}

/// A counter on its own cache line, so shards beating never contend on one
/// line (128 bytes covers the adjacent-line prefetcher on x86 and Apple
/// silicon's line size).
#[derive(Debug, Default)]
#[repr(align(128))]
struct Beat(AtomicU64);

impl Heartbeats {
    pub(crate) fn new(shards: usize) -> Arc<Self> {
        Arc::new(Self {
            beats: (0..shards).map(|_| Beat::default()).collect(),
        })
    }

    /// The pulse shard `index` beats with.
    pub(crate) fn pulse(self: &Arc<Self>, index: usize, every: Duration) -> Pulse {
        assert!(index < self.beats.len(), "shard {index} has no heartbeat");
        Pulse {
            heartbeats: Arc::clone(self),
            index,
            every,
        }
    }

    /// Compares every counter with `seen`, the values at the last check, and
    /// stores the current ones there. A shard whose entry is `None` has
    /// stopped cleanly and is skipped: its event loop is gone, so it no
    /// longer beats. Returns the first other shard whose counter did not
    /// move, or `None` when all of them did.
    pub(crate) fn stalled(&self, seen: &mut [Option<u64>]) -> Option<usize> {
        assert_eq!(seen.len(), self.beats.len(), "one seen value per shard");
        let mut stalled = None;
        for (index, (beat, seen)) in self.beats.iter().zip(seen.iter_mut()).enumerate() {
            let Some(seen) = seen else { continue };
            let now = beat.0.load(Ordering::Relaxed);
            if now == *seen && stalled.is_none() {
                stalled = Some(index);
            }
            *seen = now;
        }
        stalled
    }
}

/// What one shard beats with.
#[derive(Clone, Debug)]
pub(crate) struct Pulse {
    heartbeats: Arc<Heartbeats>,
    index: usize,
    every: Duration,
}

impl Pulse {
    /// Records progress. Only this shard writes its counter, so a plain load
    /// and store does, without a locked read-modify-write.
    pub(crate) fn beat(&self) {
        let beat = &self.heartbeats.beats[self.index].0;
        beat.store(
            beat.load(Ordering::Relaxed).wrapping_add(1),
            Ordering::Relaxed,
        );
    }

    /// How often to call [`Pulse::beat`].
    pub(crate) fn every(&self) -> Duration {
        self.every
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watchdog(usec: &str, pid: Option<&str>) -> Result<Option<Watchdog>, String> {
        Watchdog::from_env(Some(OsStr::new(usec)), pid.map(OsStr::new), 42)
    }

    #[test]
    fn reads_the_interval_for_this_process() {
        let dog = watchdog("30000000", Some("42")).unwrap().unwrap();
        assert_eq!(dog.interval(), Duration::from_secs(30));
        assert_eq!(dog.check_every(), Duration::from_secs(15));
        assert_eq!(dog.beat_every(), Duration::from_millis(7500));
        // Without a process ID, the watchdog belongs to whoever reads it.
        let dog = watchdog("400000", None).unwrap().unwrap();
        assert_eq!(dog.check_every(), Duration::from_millis(200));
        assert_eq!(dog.beat_every(), Duration::from_millis(100));
    }

    #[test]
    fn the_next_check_is_a_full_period_away() {
        let dog = watchdog("400000", None).unwrap().unwrap();
        let now = Instant::now();
        assert_eq!(dog.next_check(now), now + Duration::from_millis(200));
    }

    #[test]
    fn no_watchdog_when_unset_zero_or_for_another_process() {
        assert_eq!(Watchdog::from_env(None, None, 42), Ok(None));
        assert_eq!(
            Watchdog::from_env(None, Some(OsStr::new("42")), 42),
            Ok(None)
        );
        assert_eq!(watchdog("0", None), Ok(None));
        assert_eq!(watchdog("30000000", Some("43")), Ok(None));
    }

    #[test]
    fn rejects_values_that_are_not_numbers() {
        let error = watchdog("30s", None).unwrap_err();
        assert!(error.contains("WATCHDOG_USEC `30s`"), "{error}");
        let error = watchdog("30000000", Some("init")).unwrap_err();
        assert!(error.contains("WATCHDOG_PID `init`"), "{error}");
        assert!(watchdog("-1", None).is_err());
    }

    #[test]
    fn tiny_intervals_do_not_spin() {
        let dog = watchdog("3", None).unwrap().unwrap();
        assert_eq!(dog.check_every(), MIN_PERIOD);
        assert_eq!(dog.beat_every(), MIN_PERIOD);
    }

    #[test]
    fn a_shard_that_did_not_beat_is_reported() {
        let heartbeats = Heartbeats::new(3);
        let pulses: Vec<_> = (0..3)
            .map(|i| heartbeats.pulse(i, Duration::from_millis(5)))
            .collect();
        assert_eq!(pulses[2].every(), Duration::from_millis(5));
        let mut seen = vec![Some(0); 3];

        // Nobody has beaten since the start.
        assert_eq!(heartbeats.stalled(&mut seen), Some(0));

        for pulse in &pulses {
            pulse.beat();
        }
        assert_eq!(heartbeats.stalled(&mut seen), None);
        assert_eq!(seen, [Some(1), Some(1), Some(1)]);

        // Shard 1 is stuck: it is the one reported, and the others' new values
        // are still recorded, so the next check judges only what follows.
        pulses[0].beat();
        pulses[2].beat();
        pulses[2].beat();
        assert_eq!(heartbeats.stalled(&mut seen), Some(1));
        assert_eq!(seen, [Some(2), Some(1), Some(3)]);

        pulses[1].beat();
        pulses[2].beat();
        assert_eq!(heartbeats.stalled(&mut seen), Some(0));
        assert_eq!(seen, [Some(2), Some(2), Some(4)]);
    }

    #[test]
    fn the_first_stalled_shard_is_reported() {
        let heartbeats = Heartbeats::new(3);
        let mut seen = vec![Some(0); 3];
        heartbeats.pulse(0, MIN_PERIOD).beat();
        assert_eq!(heartbeats.stalled(&mut seen), Some(1));
    }

    #[test]
    fn a_stopped_shard_is_skipped() {
        let heartbeats = Heartbeats::new(3);
        let pulses: Vec<_> = (0..3).map(|i| heartbeats.pulse(i, MIN_PERIOD)).collect();
        // Shard 0 stopped; the others beat, so all is well.
        let mut seen = vec![None, Some(0), Some(0)];
        pulses[1].beat();
        pulses[2].beat();
        assert_eq!(heartbeats.stalled(&mut seen), None);
        assert_eq!(seen, [None, Some(1), Some(1)]);
        // A stopped shard is still not counted, and a live one still is.
        pulses[1].beat();
        assert_eq!(heartbeats.stalled(&mut seen), Some(2));
        // Every shard stopped: nothing is stalled.
        assert_eq!(heartbeats.stalled(&mut [None, None, None]), None);
    }

    #[test]
    fn counters_sit_on_separate_cache_lines() {
        assert_eq!(std::mem::align_of::<Beat>(), 128);
        assert_eq!(std::mem::size_of::<Beat>(), 128);
    }
}
