// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a run measured: histograms of the whole window, and what happened in
//! each second.
//!
//! A latency counts from when a record was due to be sent, not from when it
//! was. A node that stalls delays the sends after it, and counting from the
//! send would hide that from all of them (coordinated omission).

use std::sync::{Mutex, MutexGuard, PoisonError};

use hdrhistogram::Histogram;

/// Latencies are kept in nanoseconds, from a microsecond to ten minutes,
/// with three significant digits.
const SMALLEST: u64 = 1_000;
const LARGEST: u64 = 600_000_000_000;

pub(crate) type Latencies = Histogram<u64>;

pub(crate) fn latencies() -> Latencies {
    Histogram::new_with_bounds(SMALLEST, LARGEST, 3)
        .unwrap_or_else(|_| unreachable!("the bounds are constants"))
}

/// When records count, in nanoseconds on the run's clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) from: u64,
    pub(crate) to: u64,
}

impl Window {
    pub(crate) const fn holds(self, due: u64) -> bool {
        self.from <= due && due < self.to
    }
}

/// What came in since somebody last looked.
#[derive(Debug)]
pub(crate) struct Tally {
    pub(crate) latencies: Latencies,
    pub(crate) records: u64,
}

impl Tally {
    pub(crate) fn new() -> Self {
        Self {
            latencies: latencies(),
            records: 0,
        }
    }
}

/// One producer's or consumer's measurements.
#[derive(Debug)]
pub(crate) struct Recorder {
    windows: Vec<Window>,
    inner: Mutex<Inner>,
}

#[derive(Debug)]
struct Inner {
    /// Records due in each window, whenever they arrived.
    windows: Vec<Tally>,
    /// Records that arrived since the last look, whenever they were due.
    recent: Tally,
}

impl Recorder {
    pub(crate) fn new(window: Window) -> Self {
        Self::over(vec![window])
    }

    /// Measures several windows apart from each other.
    pub(crate) fn over(windows: Vec<Window>) -> Self {
        let inner = Inner {
            windows: windows.iter().map(|_| Tally::new()).collect(),
            recent: Tally::new(),
        };
        Self {
            windows,
            inner: Mutex::new(inner),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A record that was due at `due` arrived at `now`.
    pub(crate) fn record(&self, due: u64, now: u64) {
        self.record_all(&[due], now);
    }

    /// Records that were due at `dues` arrived at `now`.
    pub(crate) fn record_all(&self, dues: &[u64], now: u64) {
        let mut inner = self.lock();
        for &due in dues {
            let took = now.saturating_sub(due).max(SMALLEST);
            inner.recent.latencies.saturating_record(took);
            inner.recent.records += 1;
            let holds = self.windows.iter().position(|window| window.holds(due));
            if let Some(window) = holds.and_then(|at| inner.windows.get_mut(at)) {
                window.latencies.saturating_record(took);
                window.records += 1;
            }
        }
    }

    /// Adds what arrived since the last call to `sum`.
    pub(crate) fn drain_recent(&self, sum: &mut Tally) {
        let mut inner = self.lock();
        merge(sum, &inner.recent);
        inner.recent.latencies.reset();
        inner.recent.records = 0;
    }

    fn add_window(&self, at: usize, sum: &mut Tally) {
        if let Some(window) = self.lock().windows.get(at) {
            merge(sum, window);
        }
    }
}

pub(crate) fn merge(sum: &mut Tally, more: &Tally) {
    sum.latencies
        .add(&more.latencies)
        .unwrap_or_else(|_| unreachable!("every histogram has the same bounds"));
    sum.records += more.records;
}

/// Everything `recorders` got since the last look.
pub(crate) fn recent<'a>(recorders: impl IntoIterator<Item = &'a Recorder>) -> Tally {
    let mut sum = Tally::new();
    for recorder in recorders {
        recorder.drain_recent(&mut sum);
    }
    sum
}

/// The windows of `recorders` together, if each has one.
pub(crate) fn window<'a>(recorders: impl IntoIterator<Item = &'a Recorder>) -> Tally {
    window_at(recorders, 0)
}

/// Window number `at` of `recorders` together.
pub(crate) fn window_at<'a>(recorders: impl IntoIterator<Item = &'a Recorder>, at: usize) -> Tally {
    let mut sum = Tally::new();
    for recorder in recorders {
        recorder.add_window(at, &mut sum);
    }
    sum
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    #[test]
    fn the_window_goes_by_when_a_record_was_due() {
        let window_of = Window {
            from: 10 * MS,
            to: 20 * MS,
        };
        let recorders = [Recorder::new(window_of), Recorder::new(window_of)];
        // Before the window, though it came in it.
        recorders[0].record(9 * MS, 15 * MS);
        // In the window, though it came after it: a late record is the one
        // that must not be missing.
        recorders[0].record(19 * MS, 119 * MS);
        recorders[1].record(10 * MS, 12 * MS);
        recorders[1].record(20 * MS, 21 * MS);
        let all = window(&recorders);
        assert_eq!(all.records, 2);
        assert!((all.latencies.max() / MS).abs_diff(100) <= 1);
        assert!((all.latencies.min() / MS).abs_diff(2) <= 1);

        assert_eq!(recent(&recorders).records, 4);
        assert_eq!(recent(&recorders).records, 0, "each look starts anew");
        assert_eq!(window(&recorders).records, 2, "the window stays");
    }

    #[test]
    fn windows_are_apart_from_each_other() {
        let to = |from: u64| Window {
            from: from * MS,
            to: (from + 10) * MS,
        };
        let recorder = Recorder::over(vec![to(0), to(20)]);
        recorder.record_all(&[5 * MS, 15 * MS, 25 * MS, 26 * MS], 30 * MS);
        assert_eq!(window([&recorder]).records, 1);
        assert_eq!(window_at([&recorder], 1).records, 2, "15 ms is in neither");
        assert_eq!(window_at([&recorder], 2).records, 0);
    }

    #[test]
    fn a_latency_past_the_bounds_counts_as_the_largest() {
        let recorder = Recorder::new(Window { from: 0, to: 1 });
        recorder.record(0, u64::MAX);
        recorder.record(0, 0);
        let all = window([&recorder]);
        assert!(all.latencies.max() >= LARGEST);
        assert_eq!(all.records, 2);
    }
}
