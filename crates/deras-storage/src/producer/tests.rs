// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use proptest::prelude::*;

use super::*;

const SECOND: u64 = 1_000_000_000;

fn at(seconds: u64) -> Instant {
    Instant::from_nanos(seconds * SECOND)
}

fn id(value: u64) -> ProducerId {
    ProducerId::new(value).expect("an id")
}

fn epoch(value: u16) -> ProducerEpoch {
    ProducerEpoch::new(value).expect("an epoch")
}

fn seq(value: u32) -> Sequence {
    Sequence::new(value).expect("a sequence")
}

fn batch(producer: u64, e: u16, first: u32, records: u32) -> ProducerBatch {
    ProducerBatch::new(
        ProducerIdentity::new(id(producer), epoch(e)),
        seq(first),
        records - 1,
    )
}

fn state(config: ProducerConfig) -> ProducerState {
    ProducerState::new(config).expect("valid settings")
}

/// A partition's producer checks in front of a log that is only a counter.
struct Partition {
    state: ProducerState,
    next: u64,
}

impl Partition {
    fn new(config: ProducerConfig) -> Self {
        Self {
            state: state(config),
            next: 0,
        }
    }

    /// Sends `batch`; returns its offsets, written now or before.
    fn send(
        &mut self,
        batch: &ProducerBatch,
        now: Instant,
    ) -> Result<(u64, u64, bool), ProducerError> {
        match self.state.check(batch, now)? {
            Verdict::Append => {
                let count = u64::from(
                    batch.last.get().wrapping_sub(batch.first.get()) & Sequence::MAX.get(),
                ) + 1;
                let base = self.next;
                let last = base + count - 1;
                self.next = last + 1;
                self.state
                    .record(batch, Offset::new(base), Offset::new(last), now);
                Ok((base, last, true))
            }
            Verdict::Duplicate(written) => {
                Ok((written.base_offset.get(), written.last_offset.get(), false))
            }
        }
    }
}

#[test]
fn batches_in_sequence_are_appended() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    assert_eq!(p.send(&batch(1, 0, 0, 3), at(0)), Ok((0, 2, true)));
    assert_eq!(p.send(&batch(1, 0, 3, 2), at(0)), Ok((3, 4, true)));
    assert_eq!(p.send(&batch(2, 0, 0, 1), at(0)), Ok((5, 5, true)));
    assert_eq!(p.send(&batch(1, 0, 5, 1), at(0)), Ok((6, 6, true)));
    assert_eq!(p.state.len(), 2);
    assert_eq!(p.state.epoch(id(1)), Some(epoch(0)));
}

#[test]
fn a_retry_of_any_of_the_last_five_batches_returns_its_offsets() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    for i in 0..7 {
        p.send(&batch(1, 0, i * 2, 2), at(0)).expect("in sequence");
    }
    // Batches 2 to 6 are remembered; 0 and 1 are not.
    for i in 2..7 {
        let offsets = (u64::from(i) * 2, u64::from(i) * 2 + 1, false);
        assert_eq!(p.send(&batch(1, 0, i * 2, 2), at(1)), Ok(offsets));
    }
    for i in 0..2 {
        assert_eq!(
            p.send(&batch(1, 0, i * 2, 2), at(1)),
            Err(ProducerError::OutOfOrder {
                producer: id(1),
                epoch: epoch(0),
                found: seq(i * 2),
                expected: seq(14),
            })
        );
    }
    assert_eq!(p.state.stats().duplicates, 5);
    assert_eq!(p.state.stats().out_of_order, 2);
    assert_eq!(p.next, 14, "nothing was written twice");
}

#[test]
fn a_batch_that_overlaps_a_written_one_is_out_of_order() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    p.send(&batch(1, 0, 0, 4), at(0)).expect("first");
    for wrong in [batch(1, 0, 0, 3), batch(1, 0, 0, 5), batch(1, 0, 1, 3)] {
        assert!(matches!(
            p.send(&wrong, at(0)),
            Err(ProducerError::OutOfOrder { expected, .. }) if expected == seq(4)
        ));
    }
}

#[test]
fn a_gap_is_refused_with_the_sequence_expected() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    p.send(&batch(1, 0, 0, 2), at(0)).expect("first");
    let refused = p.send(&batch(1, 0, 3, 1), at(0));
    assert_eq!(
        refused,
        Err(ProducerError::OutOfOrder {
            producer: id(1),
            epoch: epoch(0),
            found: seq(3),
            expected: seq(2),
        })
    );
    assert_eq!(
        refused.unwrap_err().code(),
        ErrorCode::OUT_OF_ORDER_SEQUENCE
    );
    assert_eq!(p.send(&batch(1, 0, 2, 1), at(0)), Ok((2, 2, true)));
}

#[test]
fn an_older_epoch_is_fenced_and_a_newer_one_starts_at_zero() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    p.send(&batch(1, 3, 0, 2), at(0)).expect("first");
    let fenced = p.send(&batch(1, 2, 2, 1), at(0));
    assert_eq!(
        fenced,
        Err(ProducerError::Fenced {
            producer: id(1),
            found: epoch(2),
            current: epoch(3),
        })
    );
    assert_eq!(fenced.unwrap_err().code(), ErrorCode::PRODUCER_FENCED);
    // A retry from the old epoch is fenced too, not taken as a duplicate.
    assert!(matches!(
        p.send(&batch(1, 2, 0, 2), at(0)),
        Err(ProducerError::Fenced { .. })
    ));
    assert!(matches!(
        p.send(&batch(1, 4, 2, 1), at(0)),
        Err(ProducerError::OutOfOrder { expected, .. }) if expected == Sequence::ZERO
    ));
    assert_eq!(p.send(&batch(1, 4, 0, 1), at(0)), Ok((2, 2, true)));
    // The new epoch's batches are the ones remembered.
    assert_eq!(p.send(&batch(1, 4, 0, 1), at(0)), Ok((2, 2, false)));
    assert!(matches!(
        p.send(&batch(1, 3, 0, 2), at(0)),
        Err(ProducerError::Fenced { .. })
    ));
    assert_eq!(p.state.stats().fenced, 3);
}

#[test]
fn an_unknown_producer_must_start_at_zero() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    let refused = p.send(&batch(9, 0, 5, 1), at(0));
    assert_eq!(
        refused,
        Err(ProducerError::Unknown {
            producer: id(9),
            epoch: epoch(0),
            found: seq(5),
        })
    );
    assert_eq!(refused.unwrap_err().code(), ErrorCode::UNKNOWN_PRODUCER);
    assert_eq!(p.state.stats().unknown, 1);
    assert!(p.state.is_empty());
}

#[test]
fn sequences_wrap_from_the_largest_to_zero() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    p.send(&batch(1, 0, 0, 1), at(0)).expect("first");
    // Walk the sequence close to the end in big batches.
    let mut first = 1_u32;
    while first < Sequence::MAX.get() - 1000 {
        let records = (Sequence::MAX.get() - 1000 - first).min(1 << 30) + 1;
        let records = records.min(i32::MAX.unsigned_abs());
        let b = ProducerBatch::new(
            ProducerIdentity::new(id(1), epoch(0)),
            seq(first),
            records - 1,
        );
        assert_eq!(p.state.check(&b, at(0)), Ok(Verdict::Append));
        p.state.record(&b, Offset::ZERO, Offset::ZERO, at(0));
        first = b.last.next().get();
    }
    let to_end = Sequence::MAX.get() - first + 1;
    let crossing = ProducerBatch::new(
        ProducerIdentity::new(id(1), epoch(0)),
        seq(first),
        to_end + 1,
    );
    assert_eq!(crossing.last, seq(1));
    assert_eq!(p.state.check(&crossing, at(0)), Ok(Verdict::Append));
    p.state
        .record(&crossing, Offset::new(10), Offset::new(20), at(0));
    assert_eq!(
        p.state.check(&batch(1, 0, 2, 1), at(0)),
        Ok(Verdict::Append)
    );
    assert!(matches!(
        p.state.check(&crossing, at(0)),
        Ok(Verdict::Duplicate(_))
    ));
}

#[test]
fn a_full_partition_refuses_new_producers_until_one_is_idle_long_enough() {
    let config = ProducerConfig::DEFAULT
        .with_max_producers(2)
        .with_idle_limits(3600 * 1000, 60 * 1000);
    let mut p = Partition::new(config);
    p.send(&batch(1, 0, 0, 1), at(0)).expect("room");
    p.send(&batch(2, 0, 0, 1), at(10)).expect("room");
    let refused = p.send(&batch(3, 0, 0, 1), at(59));
    assert_eq!(refused, Err(ProducerError::Full { max: 2 }));
    assert_eq!(refused.unwrap_err().code(), ErrorCode::TOO_MANY_PRODUCERS);
    // Known producers still write.
    p.send(&batch(2, 0, 1, 1), at(59)).expect("known");
    // Producer 1 has been idle for 60 seconds: it makes room.
    assert_eq!(p.send(&batch(3, 0, 0, 1), at(60)), Ok((3, 3, true)));
    assert_eq!(p.state.epoch(id(1)), None);
    assert_eq!(p.state.len(), 2);
    let stats = p.state.stats();
    assert_eq!((stats.refused_full, stats.evicted), (1, 1));
    // Its state is gone: a later batch from it is not taken for new.
    assert!(matches!(
        p.send(&batch(1, 0, 1, 1), at(61)),
        Err(ProducerError::Unknown { .. })
    ));
}

#[test]
fn among_producers_replayed_together_the_one_that_wrote_first_makes_room() {
    let config = ProducerConfig::DEFAULT
        .with_max_producers(2)
        .with_idle_limits(3600 * 1000, 60 * 1000);
    let mut p = state(config);
    // Replayed at one start time: producer 2 wrote first, producer 1 last.
    p.replay(&batch(2, 0, 0, 1), Offset::new(0), Offset::new(0), at(0));
    p.replay(&batch(1, 0, 0, 1), Offset::new(1), Offset::new(1), at(0));
    p.finish_replay();
    let new = batch(3, 0, 0, 1);
    assert_eq!(p.check(&new, at(60)), Ok(Verdict::Append));
    p.record(&new, Offset::new(2), Offset::new(2), at(60));
    assert_eq!(p.epoch(id(2)), None, "the earlier writer made room");
    assert_eq!(p.epoch(id(1)), Some(epoch(0)));
}

#[test]
fn producers_idle_for_the_expiry_are_forgotten() {
    let config = ProducerConfig::DEFAULT.with_idle_limits(100 * 1000, 10 * 1000);
    let mut p = Partition::new(config);
    p.send(&batch(1, 0, 0, 1), at(0)).expect("first");
    p.send(&batch(2, 0, 0, 1), at(50)).expect("first");
    assert_eq!(p.state.expire(at(99)), 0);
    assert_eq!(p.state.expire(at(100)), 1);
    assert_eq!(p.state.epoch(id(1)), None);
    assert_eq!(p.state.epoch(id(2)), Some(epoch(0)));
    // A duplicate does not count as activity: only a write does.
    assert_eq!(p.send(&batch(2, 0, 0, 1), at(140)), Ok((1, 1, false)));
    assert_eq!(p.state.expire(at(150)), 1);
    assert!(p.state.is_empty());
    assert_eq!(p.state.stats().expired, 2);
}

#[test]
fn a_snapshot_restores_the_same_answers() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    for producer in 1..=3 {
        for i in 0..(producer * 3) {
            p.send(
                &batch(producer, 1, u32::try_from(i).unwrap(), 1),
                at(producer),
            )
            .expect("in sequence");
        }
    }
    let entries: Vec<_> = p.state.entries(at(10)).collect();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].idle, Duration::from_secs(9));
    assert!(
        entries
            .iter()
            .all(|e| e.batches.len() <= BATCHES_PER_PRODUCER)
    );
    let mut restored = state(ProducerConfig::DEFAULT);
    for entry in &entries {
        restored.restore(entry, at(1000));
    }
    let again: Vec<_> = restored.entries(at(1000)).collect();
    assert_eq!(again, entries, "idle times carry over from the snapshot");
    for producer in 1..=3 {
        for first in 0..12 {
            let b = batch(producer, 1, first, 1);
            assert_eq!(
                p.state.verdict(&b, at(10)),
                restored.verdict(&b, at(1000)),
                "{producer} {first}"
            );
        }
    }
}

#[test]
fn restoring_more_batches_than_remembered_keeps_the_newest() {
    let mut s = state(ProducerConfig::DEFAULT);
    let written: Vec<_> = (0..8)
        .map(|i| {
            WrittenBatch::new(
                seq(i),
                seq(i),
                Offset::new(u64::from(i)),
                Offset::new(u64::from(i)),
            )
        })
        .collect();
    let identity = ProducerIdentity::new(id(1), epoch(0));
    s.restore(
        &ProducerEntry::new(identity, Duration::ZERO, written.clone()),
        at(0),
    );
    let entry = s.entries(at(0)).next().expect("one producer");
    assert_eq!(entry.batches, written[3..]);
}

#[test]
fn replay_takes_the_log_as_written_and_trims_to_the_limit() {
    let config = ProducerConfig::DEFAULT.with_max_producers(3);
    let mut s = state(config);
    let mut offset = 0;
    let mut replay = |s: &mut ProducerState, b: ProducerBatch| {
        s.replay(&b, Offset::new(offset), Offset::new(offset), at(5));
        offset += 1;
    };
    // A producer whose state the runtime had forgotten starts afresh at 0.
    replay(&mut s, batch(1, 0, 0, 1));
    replay(&mut s, batch(1, 0, 1, 1));
    replay(&mut s, batch(1, 0, 0, 1));
    assert_eq!(s.verdict(&batch(1, 0, 1, 1), at(5)), Ok(Verdict::Append));
    // An older epoch after a newer one, as after a forgotten state, wins too.
    replay(&mut s, batch(1, 2, 0, 1));
    replay(&mut s, batch(1, 1, 0, 1));
    assert_eq!(s.epoch(id(1)), Some(epoch(1)));
    for producer in 2..=8 {
        replay(&mut s, batch(producer, 0, 0, 1));
    }
    assert!(s.len() <= 6, "trimmed once it reaches twice the limit");
    s.finish_replay();
    let kept: Vec<_> = s.entries(at(5)).map(|e| e.producer.id.get()).collect();
    assert_eq!(kept, [6, 7, 8], "the producers that wrote last");
}

#[test]
#[should_panic(expected = "only a batch the producer check lets through is recorded")]
fn recording_a_refused_batch_panics() {
    let mut s = state(ProducerConfig::DEFAULT);
    s.record(&batch(1, 0, 3, 1), Offset::ZERO, Offset::ZERO, at(0));
}

#[test]
fn settings_out_of_range_are_refused() {
    assert_eq!(
        ProducerConfig::DEFAULT.with_max_producers(0).validate(),
        Err(ProducerConfigError::MaxProducers { found: 0 })
    );
    assert!(
        ProducerConfig::DEFAULT
            .with_max_producers(MAX_PRODUCERS_LIMIT)
            .validate()
            .is_ok()
    );
    assert!(
        ProducerConfig::DEFAULT
            .with_max_producers(MAX_PRODUCERS_LIMIT + 1)
            .validate()
            .is_err()
    );
    assert_eq!(
        ProducerConfig::DEFAULT.with_idle_limits(10, 11).validate(),
        Err(ProducerConfigError::EvictAfterExpiry {
            evict_idle_ms: 11,
            expiry_ms: 10
        })
    );
    assert!(ProducerState::new(ProducerConfig::DEFAULT.with_idle_limits(10, 10)).is_ok());
    assert_eq!(ProducerConfig::default(), ProducerConfig::DEFAULT);
}

#[test]
fn errors_say_what_to_do() {
    let full = ProducerError::Full { max: 4096 }.to_string();
    assert!(full.contains("retry later"), "{full}");
    let unknown = ProducerError::Unknown {
        producer: id(1),
        epoch: epoch(0),
        found: seq(5),
    }
    .to_string();
    assert!(unknown.contains("InitProducerId"), "{unknown}");
}

/// What a producer does next in the property test.
#[derive(Clone, Debug)]
enum Step {
    /// Sends its next batch of this many records.
    Send { producer: u8, records: u8 },
    /// Sends again one of its batches still in flight.
    Retry { producer: u8, back: u8 },
    /// Learns that its in-flight batches were written.
    Ack { producer: u8 },
    /// Restarts with a new epoch.
    Bump { producer: u8 },
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0_u8..4, 1_u8..5).prop_map(|(producer, records)| Step::Send { producer, records }),
        3 => (0_u8..4, 0_u8..8).prop_map(|(producer, back)| Step::Retry { producer, back }),
        2 => (0_u8..4).prop_map(|producer| Step::Ack { producer }),
        1 => (0_u8..4).prop_map(|producer| Step::Bump { producer }),
    ]
}

#[derive(Clone, Debug, Default)]
struct Client {
    epoch: u16,
    next: u32,
    /// Batches sent and not acknowledged, oldest first: (first, records).
    in_flight: Vec<(u32, u32)>,
}

/// A batch written: first and last sequence, base and last offset.
type Write = (u32, u32, u64, u64);

proptest! {
    /// Producers send, retry any batch in flight, and restart with new
    /// epochs; the log ends up with each epoch's records exactly once, in
    /// order, and every retry gets the offsets of the first write.
    #[test]
    fn retries_never_write_twice(steps in proptest::collection::vec(step(), 1..300)) {
        let mut p = Partition::new(ProducerConfig::DEFAULT);
        let mut clients = vec![Client::default(); 4];
        // Per producer and epoch: the sequences written, and where.
        let mut log: BTreeMap<(u8, u16), Vec<Write>> = BTreeMap::new();
        for step in steps {
            match step {
                Step::Send { producer, records } => {
                    let c = &mut clients[usize::from(producer)];
                    if c.in_flight.len() == BATCHES_PER_PRODUCER {
                        continue;
                    }
                    let records = u32::from(records);
                    let b = batch(u64::from(producer), c.epoch, c.next, records);
                    let (base, last, fresh) = p.send(&b, at(0)).expect("the next batch is taken");
                    prop_assert!(fresh);
                    log.entry((producer, c.epoch)).or_default().push((c.next, records, base, last));
                    c.in_flight.push((c.next, records));
                    c.next += records;
                }
                Step::Retry { producer, back } => {
                    let c = &clients[usize::from(producer)];
                    let Some(&(first, records)) = c.in_flight.iter().rev().nth(usize::from(back)) else {
                        continue;
                    };
                    let b = batch(u64::from(producer), c.epoch, first, records);
                    let (base, last, fresh) = p.send(&b, at(0)).expect("a retry is answered");
                    prop_assert!(!fresh, "a retry is never written again");
                    let written = log[&(producer, c.epoch)]
                        .iter()
                        .find(|w| w.0 == first)
                        .copied()
                        .expect("written before");
                    prop_assert_eq!((base, last), (written.2, written.3));
                }
                Step::Ack { producer } => clients[usize::from(producer)].in_flight.clear(),
                Step::Bump { producer } => {
                    let c = &mut clients[usize::from(producer)];
                    *c = Client { epoch: c.epoch + 1, ..Client::default() };
                }
            }
        }
        for written in log.values() {
            let mut expected = 0;
            for &(first, records, base, last) in written {
                prop_assert_eq!(first, expected, "no gap and no repeat");
                prop_assert_eq!(last - base + 1, u64::from(records));
                expected += records;
            }
        }
        let total: u64 = log.values().flatten().map(|w| u64::from(w.1)).sum();
        prop_assert_eq!(total, p.next, "the log holds every record once");
    }
}

#[test]
fn the_default_settings_are_the_documented_ones() {
    let config = ProducerConfig::DEFAULT;
    assert_eq!(config.max_producers, 4096);
    assert_eq!(config.expiry_ms, 86_400_000, "a day");
    assert_eq!(config.evict_idle_ms, 900_000, "15 minutes");
}

#[test]
fn a_state_with_a_producer_is_not_empty() {
    let mut p = Partition::new(ProducerConfig::DEFAULT);
    assert!(p.state.is_empty());
    p.send(&batch(1, 0, 0, 1), at(0)).expect("first");
    assert!(!p.state.is_empty());
}

#[test]
fn a_replay_trims_only_once_twice_past_the_limit() {
    let config = ProducerConfig::DEFAULT.with_max_producers(2);
    let mut p = state(config);
    // Producer 1 writes, two others write, then producer 1 again. Below
    // twice the limit nothing is trimmed, so producer 1 keeps both of its
    // batches and the retry of its first is still answered.
    p.replay(&batch(1, 0, 0, 1), Offset::new(0), Offset::new(0), at(0));
    p.replay(&batch(2, 0, 0, 1), Offset::new(1), Offset::new(1), at(0));
    p.replay(&batch(3, 0, 0, 1), Offset::new(2), Offset::new(2), at(0));
    p.replay(&batch(1, 0, 1, 1), Offset::new(3), Offset::new(3), at(0));
    p.finish_replay();
    assert_eq!(p.epoch(id(2)), None, "producer 2 wrote longest ago");
    assert_eq!(p.epoch(id(3)), Some(epoch(0)));
    assert!(matches!(
        p.check(&batch(1, 0, 0, 1), at(1)),
        Ok(Verdict::Duplicate(_))
    ));
    // Twice the limit is trimmed during the replay, so memory stays bounded.
    let mut q = state(config);
    for producer in 1..=10 {
        let offset = Offset::new(producer);
        q.replay(&batch(producer, 0, 0, 1), offset, offset, at(0));
        assert!(q.len() < 4, "{} producers", q.len());
    }
}
