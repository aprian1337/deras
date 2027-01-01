// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Counters of a producer.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Counts since the producer was built, updated without locks.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    pub(crate) records: AtomicU64,
    pub(crate) failed: AtomicU64,
    pub(crate) batches: AtomicU64,
    pub(crate) bytes: AtomicU64,
    pub(crate) retries: AtomicU64,
    pub(crate) throttled: AtomicU64,
    pub(crate) blocked_us: AtomicU64,
}

impl Metrics {
    pub(crate) fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, buffered_bytes: u64) -> ProducerMetrics {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        ProducerMetrics {
            records_confirmed: read(&self.records),
            records_failed: read(&self.failed),
            batches_confirmed: read(&self.batches),
            bytes_confirmed: read(&self.bytes),
            retries: read(&self.retries),
            throttled: read(&self.throttled),
            blocked: Duration::from_micros(read(&self.blocked_us)),
            buffered_bytes,
        }
    }
}

/// What a producer did since it was built, to tune its options by.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerMetrics {
    /// Records the server confirmed.
    pub records_confirmed: u64,
    /// Records given up.
    pub records_failed: u64,
    /// Batches the server confirmed. Few records per batch mean that a
    /// longer `producer.linger_ms` would help throughput.
    pub batches_confirmed: u64,
    /// Bytes of those batches as they traveled, compressed.
    pub bytes_confirmed: u64,
    /// Batches sent again.
    pub retries: u64,
    /// Batches the server refused for being overloaded or out of room.
    pub throttled: u64,
    /// How long publishes waited for room in the buffer, summed.
    pub blocked: Duration,
    /// Bytes in the buffer now, out of `producer.buffer_max_bytes`.
    pub buffered_bytes: u64,
}
