// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What an active segment knows about its batches, with no I/O.

use deras_proto::batch::{Decoded, Link, decode};
use deras_proto::{Offset, Term};

use crate::config::SegmentConfig;
use crate::error::{AppendError, Position};
use crate::header::SegmentHeader;
use crate::index::{DATA_START, IndexBuilder, IndexMark, SparseIndex};

/// A batch that was accepted by an active segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Appended {
    /// Where the batch starts in the segment file.
    pub position: Position,
    /// Offset of its first record.
    pub base_offset: Offset,
    /// Offset of its last record.
    pub last_offset: Offset,
    /// Its link, which the next batch must store as `prev_link`.
    pub link: Link,
}

/// The tail of a segment's chain of batches: what the next batch must follow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tail {
    pub(crate) next_offset: Offset,
    pub(crate) last_link: Link,
    pub(crate) last_term: Option<Term>,
    /// Position just past the last batch.
    pub(crate) end: u32,
}

/// The batches of an active segment, as far as appends have gone.
#[derive(Debug)]
pub(crate) struct ActiveState {
    header: SegmentHeader,
    config: SegmentConfig,
    tail: Tail,
    index: IndexBuilder,
}

impl ActiveState {
    pub(crate) fn new(header: SegmentHeader, config: SegmentConfig) -> Self {
        Self {
            header,
            config,
            tail: Tail {
                next_offset: header.base_offset,
                last_link: header.prev_link,
                last_term: None,
                end: DATA_START,
            },
            index: IndexBuilder::new(config.index_interval_bytes),
        }
    }

    /// The state of a segment whose batches were read back from disk.
    pub(crate) const fn resume(
        header: SegmentHeader,
        config: SegmentConfig,
        tail: Tail,
        index: IndexBuilder,
    ) -> Self {
        Self {
            header,
            config,
            tail,
            index,
        }
    }

    pub(crate) const fn tail(&self) -> Tail {
        self.tail
    }

    pub(crate) const fn index(&self) -> &SparseIndex {
        self.index.index()
    }

    /// Where the index stands now, to [`rewind`](Self::rewind) to.
    pub(crate) fn index_mark(&self) -> IndexMark {
        self.index.mark()
    }

    /// Forgets every batch after `tail`, where the batches stood when the
    /// index was at `mark`.
    pub(crate) fn rewind(&mut self, tail: Tail, mark: IndexMark) {
        assert!(
            tail.end <= self.tail.end && tail.next_offset <= self.tail.next_offset,
            "a rewind goes back"
        );
        self.tail = tail;
        self.index.rewind(mark);
    }

    /// The largest timestamp of the segment's batches, or `i64::MIN`.
    pub(crate) const fn max_timestamp_ms(&self) -> i64 {
        self.index.max_timestamp_ms()
    }

    pub(crate) fn into_index(self) -> SparseIndex {
        self.index.into_index()
    }

    /// Checks `batch` and records it as the next batch of the segment.
    ///
    /// The batch must be exactly one whole batch of this partition whose
    /// checksums hold, that starts at the next offset, links to the last
    /// batch, has no smaller term, and fits in the segment. Nothing changes
    /// when it is refused.
    pub(crate) fn append(&mut self, batch: &[u8]) -> Result<Appended, AppendError> {
        let view = match decode(batch, self.header.partition_uid, &self.config.limits)? {
            Decoded::Batch(view, used) if used == batch.len() => view,
            Decoded::Batch(_, used) => {
                return Err(AppendError::NotOneBatch {
                    len: batch.len(),
                    batch_len: used,
                });
            }
            Decoded::Incomplete { needed } => {
                return Err(AppendError::NotOneBatch {
                    len: batch.len(),
                    batch_len: needed,
                });
            }
        };
        let tail = self.tail;
        if view.base_offset() != tail.next_offset {
            return Err(AppendError::OffsetMismatch {
                expected: tail.next_offset,
                found: view.base_offset(),
            });
        }
        if view.prev_link() != tail.last_link {
            return Err(AppendError::ChainBroken {
                expected: tail.last_link,
                found: view.prev_link(),
            });
        }
        if let Some(last) = tail.last_term
            && view.term() < last
        {
            return Err(AppendError::TermWentBack {
                last,
                found: view.term(),
            });
        }
        let delta = u64::try_from(view.last_offset_delta()).map_err(|_| {
            AppendError::NegativeOffsetDelta {
                delta: view.last_offset_delta(),
            }
        })?;
        let full = AppendError::SegmentFull {
            end: u64::from(tail.end) + batch.len() as u64,
            max: self.config.max_segment_bytes,
        };
        let last_offset = view
            .base_offset()
            .get()
            .checked_add(delta)
            .ok_or(AppendError::OffsetsExhausted)?;
        let next_offset = Offset::new(last_offset)
            .next()
            .ok_or(AppendError::OffsetsExhausted)?;
        // The base offset is the next offset, which is at or after the
        // segment's, so the subtraction is exact. Every record's relative
        // offset must fit in 32 bits, not only the first one's.
        let rel_last =
            u32::try_from(last_offset - self.header.base_offset.get()).map_err(|_| full)?;
        let rel = rel_last - u32::try_from(delta).map_err(|_| full)?;
        let end = u32::try_from(batch.len())
            .ok()
            .and_then(|len| tail.end.checked_add(len))
            .filter(|&end| end <= self.config.max_segment_bytes)
            .ok_or(full)?;

        let position = tail.end;
        self.index.observe(rel, position, view.max_timestamp());
        let link = view.link();
        self.tail = Tail {
            next_offset,
            last_link: link,
            last_term: Some(view.term()),
            end,
        };
        assert!(
            self.tail.next_offset > tail.next_offset && self.tail.end > tail.end,
            "an append moves the next offset and the end forward"
        );
        Ok(Appended {
            position: Position::new(position),
            base_offset: view.base_offset(),
            last_offset: Offset::new(last_offset),
            link,
        })
    }
}

#[cfg(test)]
mod tests {
    use deras_proto::PartitionUid;
    use deras_proto::batch::{Attributes, BatchEncoder, BatchError, BatchInfo, Record};

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(0x0078_0000_0000_0000_0000_0000_0000_0078);

    fn state(base: u64) -> ActiveState {
        let header = SegmentHeader::new(PARTITION, Offset::new(base), Link::genesis(PARTITION), 0);
        ActiveState::new(header, SegmentConfig::DEFAULT)
    }

    /// One record whose batch claims `last_offset_delta`, which the codec
    /// leaves to the server to check against the records.
    fn batch(base: Offset, prev_link: Link, term: u64, last_offset_delta: i32) -> Vec<u8> {
        batch_of(PARTITION, base, prev_link, term, last_offset_delta)
    }

    fn batch_of(
        partition_uid: PartitionUid,
        base_offset: Offset,
        prev_link: Link,
        term: u64,
        last_offset_delta: i32,
    ) -> Vec<u8> {
        let info = BatchInfo {
            base_offset,
            term: Term::new(term),
            prev_link,
            partition_uid,
            attributes: Attributes::default(),
            last_offset_delta,
            base_timestamp: 7,
            max_timestamp: 7,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
        };
        let records = [Record {
            attributes: 0,
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"value"),
            headers: &[],
        }];
        let mut out = Vec::new();
        BatchEncoder::new()
            .encode(&info, &records, &mut out)
            .unwrap();
        out
    }

    /// Appends the next batch with `delta`, returning what was accepted.
    fn next(state: &mut ActiveState, delta: i32) -> Result<Appended, AppendError> {
        let tail = state.tail();
        state.append(&batch(tail.next_offset, tail.last_link, 1, delta))
    }

    #[track_caller]
    fn refused(state: &mut ActiveState, bytes: &[u8]) -> AppendError {
        let before = state.tail();
        let entries = state.index().offsets().len();
        let err = state.append(bytes).unwrap_err();
        assert_eq!(state.tail(), before, "a refused batch changes nothing");
        assert_eq!(state.index().offsets().len(), entries);
        err
    }

    #[test]
    fn accepted_batches_move_the_tail() {
        let mut state = state(100);
        let first = next(&mut state, 4).unwrap();
        assert_eq!(first.position, Position::new(DATA_START));
        assert_eq!(first.base_offset, Offset::new(100));
        assert_eq!(first.last_offset, Offset::new(104));
        let tail = state.tail();
        assert_eq!(tail.next_offset, Offset::new(105));
        assert_eq!(tail.last_link, first.link);
        assert_eq!(tail.last_term, Some(Term::new(1)));
        let len = u32::try_from(batch(Offset::new(100), first.link, 1, 4).len()).unwrap();
        assert_eq!(tail.end, DATA_START + len);

        let second = next(&mut state, 0).unwrap();
        assert_eq!(second.position, Position::new(DATA_START + len));
        assert_eq!(second.last_offset, Offset::new(105));
        assert_eq!(
            state.index().offsets().len(),
            1,
            "the first batch is always indexed"
        );
        assert_eq!(state.into_index().offsets()[0].position, DATA_START);
    }

    #[test]
    fn batches_that_do_not_follow_are_refused() {
        let mut state = state(100);
        let first = next(&mut state, 0).unwrap();
        let at = Offset::new(101);

        let err = refused(&mut state, &batch(Offset::new(102), first.link, 1, 0));
        assert_eq!(
            err,
            AppendError::OffsetMismatch {
                expected: at,
                found: Offset::new(102)
            }
        );
        let other = Link::genesis(PARTITION);
        let err = refused(&mut state, &batch(at, other, 1, 0));
        assert_eq!(
            err,
            AppendError::ChainBroken {
                expected: first.link,
                found: other
            }
        );
        let err = refused(&mut state, &batch(at, first.link, 0, 0));
        assert_eq!(
            err,
            AppendError::TermWentBack {
                last: Term::new(1),
                found: Term::new(0)
            }
        );
        let err = refused(&mut state, &batch(at, first.link, 1, -1));
        assert_eq!(err, AppendError::NegativeOffsetDelta { delta: -1 });
        let other = PartitionUid::new(1);
        let err = refused(&mut state, &batch_of(other, at, first.link, 1, 0));
        assert!(
            matches!(err, AppendError::Batch(BatchError::WrongPartition { .. })),
            "{err:?}"
        );
        // The same term, and a later one, are fine.
        state.append(&batch(at, first.link, 1, 0)).unwrap();
        let tail = state.tail();
        state
            .append(&batch(tail.next_offset, tail.last_link, 9, 0))
            .unwrap();
    }

    #[test]
    fn exactly_one_whole_batch_is_taken() {
        let mut state = state(0);
        let one = batch(Offset::new(0), Link::genesis(PARTITION), 1, 0);
        let err = refused(&mut state, &one[..one.len() - 1]);
        assert_eq!(
            err,
            AppendError::NotOneBatch {
                len: one.len() - 1,
                batch_len: one.len()
            }
        );
        let mut two = one.clone();
        two.extend_from_slice(&one);
        let err = refused(&mut state, &two);
        assert_eq!(
            err,
            AppendError::NotOneBatch {
                len: one.len() * 2,
                batch_len: one.len()
            }
        );
        state.append(&one).unwrap();
    }

    #[test]
    fn relative_offsets_must_fit_in_32_bits() {
        let mut state = state(1 << 40);
        let max = i32::MAX;
        next(&mut state, max).unwrap();
        next(&mut state, max - 1).unwrap();
        // The next offset is now base + 2^32 - 1: one more record fits.
        assert_eq!(
            state.tail().next_offset.get(),
            (1 << 40) + u64::from(u32::MAX)
        );
        let tail = state.tail();
        let err = refused(&mut state, &batch(tail.next_offset, tail.last_link, 1, 1));
        assert!(matches!(err, AppendError::SegmentFull { .. }), "{err:?}");
        let last = next(&mut state, 0).unwrap();
        assert_eq!(last.last_offset.get(), (1 << 40) + u64::from(u32::MAX));
        // A batch starting at relative offset 2^32 cannot fit either.
        let err = next(&mut state, 0).unwrap_err();
        assert!(matches!(err, AppendError::SegmentFull { .. }), "{err:?}");
    }

    #[test]
    fn the_last_offsets_are_never_used() {
        let mut state = state(u64::MAX - 1);
        let tail = state.tail();
        let err = refused(&mut state, &batch(tail.next_offset, tail.last_link, 1, 2));
        assert_eq!(err, AppendError::OffsetsExhausted);
        // Offset u64::MAX would leave no next offset.
        let err = refused(&mut state, &batch(tail.next_offset, tail.last_link, 1, 1));
        assert_eq!(err, AppendError::OffsetsExhausted);
        let last = next(&mut state, 0).unwrap();
        assert_eq!(last.last_offset.get(), u64::MAX - 1);
    }

    #[test]
    fn segments_have_a_size_limit() {
        let one = batch(Offset::new(0), Link::genesis(PARTITION), 1, 0);
        let len = u32::try_from(one.len()).unwrap();
        let header = SegmentHeader::new(PARTITION, Offset::new(0), Link::genesis(PARTITION), 0);
        let config = SegmentConfig {
            max_segment_bytes: DATA_START + len * 2 - 1,
            ..SegmentConfig::DEFAULT
        };
        let mut state = ActiveState::new(header, config);
        next(&mut state, 0).unwrap();
        let tail = state.tail();
        let err = refused(&mut state, &batch(tail.next_offset, tail.last_link, 1, 0));
        assert_eq!(
            err,
            AppendError::SegmentFull {
                end: u64::from(DATA_START + len * 2),
                max: DATA_START + len * 2 - 1
            }
        );

        let config = SegmentConfig {
            max_segment_bytes: DATA_START + len,
            ..SegmentConfig::DEFAULT
        };
        let mut state = ActiveState::new(header, config);
        next(&mut state, 0).unwrap();
        assert_eq!(
            state.tail().end,
            DATA_START + len,
            "a batch may end exactly at the limit"
        );
    }
}
