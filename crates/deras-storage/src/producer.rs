// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a partition remembers of its idempotent producers, so that a batch
//! sent again after a lost response is not written twice (ADR 0011).
//!
//! For each producer ID the partition keeps the epoch it last wrote with
//! and the sequences and offsets of its last [`BATCHES_PER_PRODUCER`]
//! batches. A batch is then one of:
//!
//! - the next in sequence: it is appended;
//! - one of the remembered batches: it was written already, and its offsets
//!   are returned instead of writing it again;
//! - from an older epoch: the producer was fenced by a newer instance;
//! - anything else: a gap or a reordering, refused.
//!
//! The state is bounded: a producer idle for [`ProducerConfig::expiry_ms`]
//! is forgotten, and no more than [`ProducerConfig::max_producers`] are
//! kept. When a new producer finds the partition full, the one idle longest
//! makes room, but only once it has been idle for
//! [`ProducerConfig::evict_idle_ms`], longer than any producer keeps
//! retrying a batch; until then the new producer is refused. Forgetting a
//! producer that still retries could let a retry of its first batch, which
//! starts at sequence 0 like any new producer's, be written twice.
//!
//! Everything here is pure: time comes in as a monotonic [`Instant`], and a
//! known producer's batch is checked and recorded without allocating.

use core::time::Duration;
use std::collections::BTreeMap;

use deras_io::Instant;
use deras_proto::Offset;
use deras_proto::api::{ProducerEpoch, ProducerId, ProducerIdentity, Sequence};
use deras_proto::batch::ProducerBatch;
use deras_proto::error::ErrorCode;

/// Batches remembered per producer: a producer may have at most this many
/// batches in flight to a partition, so a retry is always among them.
pub const BATCHES_PER_PRODUCER: usize = 5;

/// The most producers a partition may be set to keep.
pub const MAX_PRODUCERS_LIMIT: u32 = 1 << 20;

/// How many producers a partition keeps, and for how long.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerConfig {
    /// The most producers the partition keeps state for.
    pub max_producers: u32,
    /// A producer idle this long is forgotten.
    pub expiry_ms: u64,
    /// A producer idle at least this long may be forgotten early to make
    /// room for a new one. Producers stop retrying a batch well before.
    pub evict_idle_ms: u64,
}

impl ProducerConfig {
    /// 4096 producers, forgotten after a day idle, or after 15 minutes idle
    /// when a new producer needs the room.
    pub const DEFAULT: Self = Self {
        max_producers: 4096,
        expiry_ms: 24 * 60 * 60 * 1000,
        evict_idle_ms: 15 * 60 * 1000,
    };

    /// These settings, with `max_producers` changed.
    #[must_use]
    pub const fn with_max_producers(self, max_producers: u32) -> Self {
        Self {
            max_producers,
            ..self
        }
    }

    /// These settings, with `expiry_ms` and `evict_idle_ms` changed.
    #[must_use]
    pub const fn with_idle_limits(self, expiry_ms: u64, evict_idle_ms: u64) -> Self {
        Self {
            expiry_ms,
            evict_idle_ms,
            ..self
        }
    }

    /// Checks the settings.
    ///
    /// # Errors
    ///
    /// [`ProducerConfigError`] naming the setting out of range.
    pub const fn validate(&self) -> Result<(), ProducerConfigError> {
        if self.max_producers == 0 || self.max_producers > MAX_PRODUCERS_LIMIT {
            return Err(ProducerConfigError::MaxProducers {
                found: self.max_producers,
            });
        }
        if self.evict_idle_ms > self.expiry_ms {
            return Err(ProducerConfigError::EvictAfterExpiry {
                evict_idle_ms: self.evict_idle_ms,
                expiry_ms: self.expiry_ms,
            });
        }
        Ok(())
    }
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A [`ProducerConfig`] that cannot be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProducerConfigError {
    /// `max_producers` is 0 or over [`MAX_PRODUCERS_LIMIT`].
    #[error("max_producers is {found}; set it from 1 to 1048576")]
    MaxProducers {
        /// The value given.
        found: u32,
    },
    /// `evict_idle_ms` is longer than `expiry_ms`.
    #[error(
        "evict_idle_ms is {evict_idle_ms} but expiry_ms is {expiry_ms}; \
         a producer cannot be kept for room longer than it is kept at all"
    )]
    EvictAfterExpiry {
        /// The value given for `evict_idle_ms`.
        evict_idle_ms: u64,
        /// The value given for `expiry_ms`.
        expiry_ms: u64,
    },
}

/// Why a producer's batch was refused. Nothing was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProducerError {
    /// The batch is from an older epoch of the producer: a newer instance
    /// took over.
    #[error(
        "{producer} wrote with {found}, but {current} has written since; \
         this instance was replaced and must stop"
    )]
    Fenced {
        /// The producer.
        producer: ProducerId,
        /// The epoch of the batch.
        found: ProducerEpoch,
        /// The epoch the partition has seen.
        current: ProducerEpoch,
    },
    /// The batch does not follow the producer's last batch, and is not one
    /// of its last batches.
    #[error(
        "{producer} {epoch} sent a batch from {found}, but the next batch must start at \
         {expected}; call InitProducerId and send again from sequence 0"
    )]
    OutOfOrder {
        /// The producer.
        producer: ProducerId,
        /// Its epoch.
        epoch: ProducerEpoch,
        /// The sequence the batch starts at.
        found: Sequence,
        /// The sequence the next batch must start at.
        expected: Sequence,
    },
    /// The partition holds no state for the producer, and the batch does
    /// not start at sequence 0: the state expired.
    #[error(
        "{producer} {epoch} sent a batch from {found}, but the partition has no state for it; \
         its state expired after it was idle, so call InitProducerId and send again"
    )]
    Unknown {
        /// The producer.
        producer: ProducerId,
        /// Its epoch.
        epoch: ProducerEpoch,
        /// The sequence the batch starts at.
        found: Sequence,
    },
    /// The partition keeps as many producers as it may, and none has been
    /// idle long enough to be forgotten.
    #[error(
        "the partition keeps state for {max} producers, the most it may, and none has been \
         idle long enough to drop; retry later, or raise the limit"
    )]
    Full {
        /// The limit.
        max: u32,
    },
}

impl ProducerError {
    /// The error code a client gets for it (ADR 0007).
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Fenced { .. } => ErrorCode::PRODUCER_FENCED,
            Self::OutOfOrder { .. } => ErrorCode::OUT_OF_ORDER_SEQUENCE,
            Self::Unknown { .. } => ErrorCode::UNKNOWN_PRODUCER,
            Self::Full { .. } => ErrorCode::TOO_MANY_PRODUCERS,
        }
    }
}

/// Where a producer's batch was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WrittenBatch {
    /// The sequence of its first record.
    pub first: Sequence,
    /// The sequence of its last record.
    pub last: Sequence,
    /// The offset of its first record.
    pub base_offset: Offset,
    /// The offset of its last record.
    pub last_offset: Offset,
}

impl WrittenBatch {
    /// A batch with these sequences, written at these offsets.
    #[must_use]
    pub const fn new(
        first: Sequence,
        last: Sequence,
        base_offset: Offset,
        last_offset: Offset,
    ) -> Self {
        Self {
            first,
            last,
            base_offset,
            last_offset,
        }
    }
}

/// What to do with a producer's batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Verdict {
    /// Append it, then [`ProducerState::record`] it.
    Append,
    /// It was written already, here; answer with these offsets.
    Duplicate(WrittenBatch),
}

/// Counts of what the producer checks found since the partition opened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerStats {
    /// Batches recognized as written already.
    pub duplicates: u64,
    /// Batches refused because a newer epoch wrote.
    pub fenced: u64,
    /// Batches refused for a gap or reordering.
    pub out_of_order: u64,
    /// Batches refused because the producer's state was gone.
    pub unknown: u64,
    /// New producers refused because the partition was full.
    pub refused_full: u64,
    /// Producers forgotten after `expiry_ms` idle.
    pub expired: u64,
    /// Producers forgotten early to make room.
    pub evicted: u64,
}

/// The remembered batches of one producer, oldest first, at most
/// [`BATCHES_PER_PRODUCER`], in a fixed ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Recent {
    slots: [WrittenBatch; BATCHES_PER_PRODUCER],
    /// Index of the oldest.
    head: u8,
    len: u8,
}

impl Recent {
    const EMPTY: WrittenBatch =
        WrittenBatch::new(Sequence::ZERO, Sequence::ZERO, Offset::ZERO, Offset::ZERO);

    const fn new() -> Self {
        Self {
            slots: [Self::EMPTY; BATCHES_PER_PRODUCER],
            head: 0,
            len: 0,
        }
    }

    fn push(&mut self, batch: WrittenBatch) {
        let n = BATCHES_PER_PRODUCER;
        let (head, len) = (usize::from(self.head), usize::from(self.len));
        if len == n {
            self.slots[head] = batch;
            self.head = u8::try_from((head + 1) % n).unwrap_or(0);
        } else {
            self.slots[(head + len) % n] = batch;
            self.len += 1;
        }
    }

    fn iter(&self) -> impl Iterator<Item = &WrittenBatch> + '_ {
        let n = BATCHES_PER_PRODUCER;
        (0..usize::from(self.len)).map(move |i| &self.slots[(usize::from(self.head) + i) % n])
    }

    fn newest(&self) -> Option<&WrittenBatch> {
        let len = usize::from(self.len);
        let index = (usize::from(self.head) + len.checked_sub(1)?) % BATCHES_PER_PRODUCER;
        Some(&self.slots[index])
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    epoch: ProducerEpoch,
    last_active: Instant,
    recent: Recent,
}

/// One producer as a snapshot holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerEntry {
    /// The producer and the epoch it last wrote with.
    pub producer: ProducerIdentity,
    /// How long it had been idle.
    pub idle: Duration,
    /// Its last batches, oldest first, at most [`BATCHES_PER_PRODUCER`].
    pub batches: Vec<WrittenBatch>,
}

impl ProducerEntry {
    /// A producer with these batches, idle for `idle`.
    #[must_use]
    pub const fn new(
        producer: ProducerIdentity,
        idle: Duration,
        batches: Vec<WrittenBatch>,
    ) -> Self {
        Self {
            producer,
            idle,
            batches,
        }
    }
}

/// The idempotent producers of one partition.
#[derive(Clone, Debug)]
pub struct ProducerState {
    config: ProducerConfig,
    producers: BTreeMap<ProducerId, Entry>,
    stats: ProducerStats,
}

impl ProducerState {
    /// No producers yet.
    ///
    /// # Errors
    ///
    /// [`ProducerConfigError`] for settings out of range.
    pub fn new(config: ProducerConfig) -> Result<Self, ProducerConfigError> {
        config.validate()?;
        Ok(Self {
            config,
            producers: BTreeMap::new(),
            stats: ProducerStats::default(),
        })
    }

    /// The settings it runs with.
    #[must_use]
    pub const fn config(&self) -> &ProducerConfig {
        &self.config
    }

    /// Producers it keeps state for.
    #[must_use]
    pub fn len(&self) -> usize {
        self.producers.len()
    }

    /// Whether it keeps no producer.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.producers.is_empty()
    }

    /// Counts since it was created.
    #[must_use]
    pub const fn stats(&self) -> ProducerStats {
        self.stats
    }

    /// The epoch the partition last saw `producer` write with.
    #[must_use]
    pub fn epoch(&self, producer: ProducerId) -> Option<ProducerEpoch> {
        self.producers.get(&producer).map(|entry| entry.epoch)
    }

    /// Checks a producer's batch against what the partition remembers,
    /// changing nothing but the counts.
    ///
    /// # Errors
    ///
    /// [`ProducerError`] if the batch must be refused.
    pub fn check(&mut self, batch: &ProducerBatch, now: Instant) -> Result<Verdict, ProducerError> {
        let result = self.verdict(batch, now);
        let stats = &mut self.stats;
        match result {
            Ok(Verdict::Append) => {}
            Ok(Verdict::Duplicate(_)) => stats.duplicates += 1,
            Err(ProducerError::Fenced { .. }) => stats.fenced += 1,
            Err(ProducerError::OutOfOrder { .. }) => stats.out_of_order += 1,
            Err(ProducerError::Unknown { .. }) => stats.unknown += 1,
            Err(ProducerError::Full { .. }) => stats.refused_full += 1,
        }
        result
    }

    pub(crate) fn verdict(
        &self,
        batch: &ProducerBatch,
        now: Instant,
    ) -> Result<Verdict, ProducerError> {
        let (id, epoch) = (batch.producer.id, batch.producer.epoch);
        let Some(entry) = self.producers.get(&id) else {
            if batch.first != Sequence::ZERO {
                return Err(ProducerError::Unknown {
                    producer: id,
                    epoch,
                    found: batch.first,
                });
            }
            if self.is_full() && self.victim(now).is_none() {
                return Err(ProducerError::Full {
                    max: self.config.max_producers,
                });
            }
            return Ok(Verdict::Append);
        };
        if epoch < entry.epoch {
            return Err(ProducerError::Fenced {
                producer: id,
                found: epoch,
                current: entry.epoch,
            });
        }
        let expected = if epoch > entry.epoch {
            // A new epoch starts its sequences again.
            Sequence::ZERO
        } else {
            if let Some(written) = entry
                .recent
                .iter()
                .find(|written| written.first == batch.first && written.last == batch.last)
            {
                return Ok(Verdict::Duplicate(*written));
            }
            entry
                .recent
                .newest()
                .map_or(Sequence::ZERO, |newest| newest.last.next())
        };
        if batch.first == expected {
            Ok(Verdict::Append)
        } else {
            Err(ProducerError::OutOfOrder {
                producer: id,
                epoch,
                found: batch.first,
                expected,
            })
        }
    }

    /// Records a batch that [`check`](Self::check) said to append, now that
    /// it is appended at `base_offset` to `last_offset`.
    ///
    /// # Panics
    ///
    /// If the batch is not one `check` lets through at `now`: recording it
    /// would make the partition's memory of the producer disagree with its
    /// log.
    pub fn record(
        &mut self,
        batch: &ProducerBatch,
        base_offset: Offset,
        last_offset: Offset,
        now: Instant,
    ) {
        assert_eq!(
            self.verdict(batch, now),
            Ok(Verdict::Append),
            "only a batch the producer check lets through is recorded"
        );
        if !self.producers.contains_key(&batch.producer.id) && self.is_full() {
            let victim = self
                .victim(now)
                .unwrap_or_else(|| unreachable!("the check found room"));
            self.evict(victim);
        }
        self.apply(batch, base_offset, last_offset, now);
    }

    /// Records a batch read back from the log at startup, as written then:
    /// the batch the log holds is what the producer last wrote, whatever
    /// the state said, so nothing is checked and nothing is refused.
    ///
    /// The partition may hold more producers than `max_producers` while it
    /// replays; [`finish_replay`](Self::finish_replay) trims them.
    pub fn replay(
        &mut self,
        batch: &ProducerBatch,
        base_offset: Offset,
        last_offset: Offset,
        now: Instant,
    ) {
        self.apply(batch, base_offset, last_offset, now);
        // Bound memory during a long replay: trim once it is well past
        // the limit, keeping the producers that wrote last.
        let limit = self.limit();
        if self.producers.len() >= limit.saturating_mul(2) {
            self.trim_to(limit);
        }
    }

    /// Ends a replay: keeps the `max_producers` producers that wrote last.
    pub fn finish_replay(&mut self) {
        self.trim_to(self.limit());
    }

    fn apply(
        &mut self,
        batch: &ProducerBatch,
        base_offset: Offset,
        last_offset: Offset,
        now: Instant,
    ) {
        let (id, epoch) = (batch.producer.id, batch.producer.epoch);
        let written = WrittenBatch::new(batch.first, batch.last, base_offset, last_offset);
        let entry = self.producers.entry(id).or_insert(Entry {
            epoch,
            last_active: now,
            recent: Recent::new(),
        });
        let follows = entry
            .recent
            .newest()
            .is_some_and(|newest| newest.last.next() == batch.first);
        if entry.epoch != epoch || !follows {
            // A new epoch, or a replayed batch after a state the runtime
            // had forgotten: the batch starts the producer afresh.
            entry.recent = Recent::new();
        }
        entry.epoch = epoch;
        entry.last_active = now;
        entry.recent.push(written);
    }

    /// Forgets producers idle for `expiry_ms` or longer, and returns how
    /// many it forgot.
    pub fn expire(&mut self, now: Instant) -> usize {
        let expiry = Duration::from_millis(self.config.expiry_ms);
        let before = self.producers.len();
        self.producers
            .retain(|_, entry| now.saturating_duration_since(entry.last_active) < expiry);
        let gone = before - self.producers.len();
        self.stats.expired += gone as u64;
        gone
    }

    /// Every producer, by ID, as a snapshot at `now` holds it.
    pub fn entries(&self, now: Instant) -> impl ExactSizeIterator<Item = ProducerEntry> + '_ {
        self.producers
            .iter()
            .map(move |(&id, entry)| ProducerEntry {
                producer: ProducerIdentity::new(id, entry.epoch),
                idle: now.saturating_duration_since(entry.last_active),
                batches: entry.recent.iter().copied().collect(),
            })
    }

    /// Restores a producer a snapshot held, idle for `entry.idle` at `now`.
    /// Batches past [`BATCHES_PER_PRODUCER`] keep only the newest.
    pub fn restore(&mut self, entry: &ProducerEntry, now: Instant) {
        let idle = u64::try_from(entry.idle.as_nanos()).unwrap_or(u64::MAX);
        let mut recent = Recent::new();
        for batch in &entry.batches {
            recent.push(*batch);
        }
        self.producers.insert(
            entry.producer.id,
            Entry {
                epoch: entry.producer.epoch,
                last_active: Instant::from_nanos(now.as_nanos().saturating_sub(idle)),
                recent,
            },
        );
    }

    fn limit(&self) -> usize {
        usize::try_from(self.config.max_producers).unwrap_or(usize::MAX)
    }

    fn is_full(&self) -> bool {
        self.producers.len() >= self.limit()
    }

    /// The producer to forget for a new one: the one idle longest, if it
    /// has been idle for `evict_idle_ms`. Producers replayed at startup
    /// share one start time; among them it is the one that wrote first.
    fn victim(&self, now: Instant) -> Option<ProducerId> {
        let (&id, entry) = self.producers.iter().min_by_key(|&(&id, entry)| {
            let wrote = entry.recent.newest().map(|b| b.last_offset);
            (entry.last_active, wrote, id)
        })?;
        let idle = now.saturating_duration_since(entry.last_active);
        (idle >= Duration::from_millis(self.config.evict_idle_ms)).then_some(id)
    }

    fn evict(&mut self, id: ProducerId) {
        if self.producers.remove(&id).is_some() {
            self.stats.evicted += 1;
        }
    }

    /// Keeps the `limit` producers that wrote last.
    fn trim_to(&mut self, limit: usize) {
        let extra = self.producers.len().saturating_sub(limit);
        if extra == 0 {
            return;
        }
        let mut order: Vec<(Instant, Offset, ProducerId)> = self
            .producers
            .iter()
            .map(|(&id, entry)| {
                let last = entry
                    .recent
                    .newest()
                    .map_or(Offset::ZERO, |b| b.last_offset);
                (entry.last_active, last, id)
            })
            .collect();
        order.sort_unstable();
        for &(_, _, id) in &order[..extra] {
            self.evict(id);
        }
    }
}

pub(crate) mod snapshot;
#[cfg(test)]
mod tests;
