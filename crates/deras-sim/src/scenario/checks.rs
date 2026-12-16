// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Checks the partition log scenarios share, as plain functions over the
//! model, so a test can hand each one a wrong answer and see it caught.
//!
//! Each returns why the answer is wrong, for the scenario to report as a
//! violation.

/// A batch a scenario's model holds. The model holds batches one after
/// another from offset 0, so a batch starts after the one before it ends.
pub(super) trait Batch {
    /// The batch as written.
    fn bytes(&self) -> &[u8];
    /// Its last offset.
    fn last(&self) -> u64;
}

/// The offset after the first `count` batches.
fn end_of<B: Batch>(held: &[B], count: usize) -> u64 {
    count
        .checked_sub(1)
        .and_then(|i| held.get(i))
        .map_or(0, |h| h.last() + 1)
}

/// What a read of the log returned, as the checks need it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Answer {
    pub(super) count: usize,
    pub(super) bytes: usize,
    pub(super) next_offset: u64,
}

impl From<deras_storage::LogRead> for Answer {
    fn from(read: deras_storage::LogRead) -> Self {
        Self {
            count: read.count,
            bytes: read.bytes,
            next_offset: read.next_offset.get(),
        }
    }
}

/// A read at `from`, below the committed offset, returned whole batches the
/// model holds, starting with the one holding `from`: at least one, none
/// ending at or past `written_end`, more than one only within `max_bytes`,
/// and `out` holds exactly their bytes.
pub(super) fn read<B: Batch>(
    held: &[B],
    from: u64,
    written_end: u64,
    max_bytes: usize,
    answer: Answer,
    out: &[u8],
) -> Result<(), String> {
    let Some(first) = held.iter().position(|h| from <= h.last()) else {
        return Err(format!("the model has no batch holding {from}"));
    };
    let returned = held.get(first..first + answer.count).unwrap_or(&[]);
    let bytes: usize = returned.iter().map(|h| h.bytes().len()).sum();
    let next = returned.last().map(|h| h.last() + 1);
    let fits = answer.count == 1 || bytes <= max_bytes;
    let written = returned.iter().all(|h| h.last() < written_end);
    let same = same_bytes(returned, out);
    // Compared as one tuple: every part must hold.
    if (returned.len(), next, answer.bytes, fits, written, same)
        != (
            answer.count,
            Some(answer.next_offset),
            bytes,
            true,
            true,
            true,
        )
    {
        return Err(format!(
            "a read at {from} of {max_bytes} bytes returned {answer:?}, which the model does \
             not hold"
        ));
    }
    Ok(())
}

/// Whether `out` is exactly the bytes of `batches`, one after another.
pub(super) fn same_bytes<B: Batch>(batches: &[B], out: &[u8]) -> bool {
    let mut rest = out;
    for batch in batches {
        match rest.split_at_checked(batch.bytes().len()) {
            Some((head, tail)) if head == batch.bytes() => rest = tail,
            _ => return false,
        }
    }
    rest.is_empty()
}

/// After a crash the log ends at `next`: at the end of a batch the model
/// holds, with every offset below `durable` kept and, when `acked_kept` is
/// set, the first `acked` batches. Returns how many batches it kept.
pub(super) fn recovery<B: Batch>(
    held: &[B],
    next: u64,
    durable: u64,
    acked: usize,
    acked_kept: bool,
) -> Result<usize, String> {
    let keep = held.iter().take_while(|h| h.last() < next).count();
    if end_of(held, keep) != next {
        return Err(format!(
            "recovery ended at offset {next}, which is not where a batch ends"
        ));
    }
    if next < durable {
        return Err(format!(
            "recovery kept offsets below {next}, but offsets below {durable} were synced"
        ));
    }
    if acked_kept && keep < acked {
        return Err(format!(
            "recovery kept {keep} batches, but {acked} were acknowledged"
        ));
    }
    Ok(keep)
}

/// A full disk discarded the batches from offset `from` on: `from` is where
/// a held batch starts, and none of the first `acked` batches is among
/// them. Returns how many batches are left.
pub(super) fn discard<B: Batch>(held: &[B], acked: usize, from: u64) -> Result<usize, String> {
    let keep = held.iter().take_while(|h| h.last() < from).count();
    if (keep < held.len(), end_of(held, keep), keep >= acked) != (true, from, true) {
        return Err(format!(
            "the log discarded batches from offset {from}, which is not the start of a batch \
             nobody was told is written"
        ));
    }
    Ok(keep)
}

/// Writes stopped for the reserve with `available` bytes free.
pub(super) fn stopped(available: u64, reserve: u64) -> Result<(), String> {
    if available >= reserve {
        return Err(format!(
            "writes stopped with {available} bytes free, not under the reserve of {reserve}"
        ));
    }
    Ok(())
}

/// Writes resumed with `available` bytes free.
pub(super) fn resumed(available: u64, reserve: u64) -> Result<(), String> {
    if available < reserve {
        return Err(format!(
            "writes resumed with {available} bytes free, under the reserve of {reserve}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Held(Vec<u8>, u64);

    impl Batch for Held {
        fn bytes(&self) -> &[u8] {
            &self.0
        }
        fn last(&self) -> u64 {
            self.1
        }
    }

    /// Batches holding offsets 0 to 1, 2 to 4 and 5, of 10, 20 and 30 bytes.
    fn model() -> Vec<Held> {
        vec![
            Held(vec![1; 10], 1),
            Held(vec![2; 20], 4),
            Held(vec![3; 30], 5),
        ]
    }

    fn bytes_of(held: &[Held]) -> Vec<u8> {
        held.iter().flat_map(|h| h.0.iter().copied()).collect()
    }

    const fn answer(count: usize, bytes: usize, next_offset: u64) -> Answer {
        Answer {
            count,
            bytes,
            next_offset,
        }
    }

    #[test]
    fn reads_of_what_the_model_holds_pass() {
        let held = model();
        let all = bytes_of(&held);
        // From the first, middle and last offset of a batch.
        for from in [2, 3, 4] {
            read(&held, from, 6, 20, answer(1, 20, 5), &all[10..30]).unwrap();
        }
        read(&held, 0, 6, 100, answer(3, 60, 6), &all).unwrap();
        read(&held, 0, 6, 30, answer(2, 30, 5), &all[..30]).unwrap();
        // One batch is returned whole even past `max_bytes`.
        read(&held, 5, 6, 1, answer(1, 30, 6), &all[30..]).unwrap();
    }

    #[test]
    fn each_wrong_read_is_caught() {
        let held = model();
        let all = bytes_of(&held);
        let mut flipped = all[10..30].to_vec();
        flipped[19] ^= 1;
        let cases: [(u64, u64, usize, Answer, &[u8]); 10] = [
            // Nothing returned below the committed offset.
            (2, 6, 20, answer(0, 0, 2), &[]),
            // The wrong batch: the one before or after the offset.
            (2, 6, 20, answer(1, 10, 2), &all[..10]),
            (4, 6, 30, answer(1, 30, 6), &all[30..]),
            // A byte changed, missing or extra.
            (2, 6, 20, answer(1, 20, 5), &flipped),
            (2, 6, 20, answer(1, 20, 5), &all[10..29]),
            (2, 6, 20, answer(1, 20, 5), &all[10..31]),
            // Bytes or the next offset miscounted.
            (2, 6, 20, answer(1, 21, 5), &all[10..30]),
            (2, 6, 20, answer(1, 20, 6), &all[10..30]),
            // Past `max_bytes` with more than one batch.
            (0, 6, 29, answer(2, 30, 5), &all[..30]),
            // A batch not written yet: its last offset is not below the end.
            (2, 4, 20, answer(1, 20, 5), &all[10..30]),
        ];
        for (from, written_end, max_bytes, answer, out) in cases {
            let result = read(&held, from, written_end, max_bytes, answer, out);
            assert!(result.is_err(), "{from} {answer:?} passed");
        }
        assert!(read(&held, 6, 7, 20, answer(1, 30, 6), &all[30..]).is_err());
    }

    #[test]
    fn a_recovery_must_end_on_a_batch_and_keep_what_was_synced_and_acknowledged() {
        let held = model();
        assert_eq!(recovery(&held, 0, 0, 0, true), Ok(0));
        assert_eq!(recovery(&held, 5, 5, 2, true), Ok(2));
        assert_eq!(recovery(&held, 6, 6, 3, true), Ok(3));
        assert_eq!(recovery(&held, 2, 0, 2, false), Ok(1));
        for (next, durable, acked) in [(3, 0, 0), (1, 0, 0), (2, 5, 0), (2, 0, 2)] {
            assert!(
                recovery(&held, next, durable, acked, true).is_err(),
                "{next} {durable} {acked}"
            );
        }
    }

    #[test]
    fn a_discard_must_start_on_a_batch_nobody_was_told_is_written() {
        let held = model();
        assert_eq!(discard(&held, 1, 2), Ok(1));
        assert_eq!(discard(&held, 0, 0), Ok(0));
        assert_eq!(discard(&held, 2, 5), Ok(2));
        for (acked, from) in [(2, 2), (0, 3), (0, 6), (3, 5)] {
            assert!(discard(&held, acked, from).is_err(), "{acked} {from}");
        }
    }

    #[test]
    fn writes_stop_under_the_reserve_and_resume_at_it_or_above() {
        assert_eq!(stopped(99, 100), Ok(()));
        assert!(stopped(100, 100).is_err());
        assert_eq!(resumed(100, 100), Ok(()));
        assert!(resumed(99, 100).is_err());
    }
}
