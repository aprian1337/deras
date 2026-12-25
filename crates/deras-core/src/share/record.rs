// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The life of one message in a share group: ADR 0017's table of states,
//! apart from everything around it, so that the model checker runs the same
//! code as the engine.

/// Where a message stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum State {
    /// Ready for any consumer. While `open`, the newest delivery can still
    /// be settled: its lock ran out and nobody got the message since.
    Available {
        /// Whether the newest delivery can still be settled.
        open: bool,
    },
    /// Not before a time the group keeps beside it.
    Waiting,
    /// Out with a consumer.
    Acquired,
    /// On its way to the dead-letter stream.
    Dying,
    /// Acked, or dropped for a counted reason.
    #[default]
    Done,
}

/// How a delivery ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Settle {
    /// The work is done.
    Ack,
    /// It failed: the message comes again after a backoff.
    Nack,
    /// It was not begun: the message comes again, and the delivery does not
    /// count.
    Release,
    /// It can never succeed: the message goes to the dead-letter stream.
    Reject,
}

/// What a settlement or an expired lock leaves to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// The message is done.
    Done,
    /// It is available at once.
    Again,
    /// It waits for its backoff.
    Backoff,
    /// It is dying: rejected, or out of deliveries.
    Dying,
}

/// One message's state and counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Record {
    /// Where it stands.
    pub state: State,
    /// How often it was acquired: the newest attempt's number.
    pub attempt: u32,
    /// How many of those came back unused.
    pub returned: u32,
}

impl Record {
    /// A message nobody got yet.
    pub const NEW: Self = Self {
        state: State::Available { open: false },
        attempt: 0,
        returned: 0,
    };

    /// The deliveries that count towards the limit.
    #[must_use]
    pub const fn deliveries(&self) -> u32 {
        self.attempt.saturating_sub(self.returned)
    }

    /// Whether `max` deliveries, or no limit when it is 0, are used up.
    const fn exhausted(&self, max: u32) -> bool {
        max != 0 && self.deliveries() >= max
    }

    /// Hands an available message out and returns the attempt's number.
    ///
    /// # Panics
    ///
    /// If it is not available: the group picked a message it may not.
    pub fn acquire(&mut self) -> u32 {
        assert!(
            matches!(self.state, State::Available { .. }),
            "only an available message is handed out, not {self:?}"
        );
        self.state = State::Acquired;
        self.attempt += 1;
        self.attempt
    }

    /// Whether a settlement of `attempt` still counts: it is the newest, and
    /// nothing else settled it.
    #[must_use]
    pub const fn is_open(&self, attempt: u32) -> bool {
        self.attempt == attempt
            && matches!(
                self.state,
                State::Acquired | State::Available { open: true }
            )
    }

    /// Settles the newest attempt, which must be open.
    pub fn settle(&mut self, how: Settle, max_deliveries: u32) -> Outcome {
        debug_assert!(self.is_open(self.attempt), "{self:?} is not open");
        let (state, outcome) = match how {
            Settle::Ack => (State::Done, Outcome::Done),
            Settle::Release => {
                self.returned += 1;
                (State::Available { open: false }, Outcome::Again)
            }
            Settle::Nack if !self.exhausted(max_deliveries) => (State::Waiting, Outcome::Backoff),
            Settle::Nack | Settle::Reject => (State::Dying, Outcome::Dying),
        };
        self.state = state;
        outcome
    }

    /// Takes the message back from whoever has it, because an earlier one of
    /// its lane goes first: the delivery can no longer be settled, and does
    /// not count if its lock still ran. Returns whether anything changed.
    pub fn take_back(&mut self) -> bool {
        match self.state {
            State::Acquired => self.returned += 1,
            State::Available { open: true } => {}
            _ => return false,
        }
        self.state = State::Available { open: false };
        true
    }

    /// Ends the lock of an acquired message, as time or a restart does.
    pub fn lose_lock(&mut self, max_deliveries: u32) -> Outcome {
        debug_assert_eq!(self.state, State::Acquired);
        if self.exhausted(max_deliveries) {
            self.state = State::Dying;
            Outcome::Dying
        } else {
            self.state = State::Available { open: true };
            Outcome::Again
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn out() -> Record {
        let mut record = Record::NEW;
        assert_eq!(record.acquire(), 1);
        record
    }

    #[test]
    fn each_settlement_goes_where_the_table_says() {
        for (how, outcome, state) in [
            (Settle::Ack, Outcome::Done, State::Done),
            (Settle::Nack, Outcome::Backoff, State::Waiting),
            (
                Settle::Release,
                Outcome::Again,
                State::Available { open: false },
            ),
            (Settle::Reject, Outcome::Dying, State::Dying),
        ] {
            let mut record = out();
            assert!(record.is_open(1) && !record.is_open(0) && !record.is_open(2));
            assert_eq!(record.settle(how, 10), outcome);
            assert_eq!(record.state, state);
            assert!(!record.is_open(1), "{how:?} settles once");
        }
    }

    #[test]
    fn only_a_release_gives_the_delivery_back() {
        let mut record = out();
        record.settle(Settle::Release, 1);
        assert_eq!((record.attempt, record.deliveries()), (1, 0));
        assert_eq!(record.acquire(), 2);
        assert_eq!(record.settle(Settle::Nack, 1), Outcome::Dying, "the limit");
    }

    #[test]
    fn a_lost_lock_leaves_the_delivery_open_until_the_next() {
        let mut record = out();
        assert_eq!(record.lose_lock(2), Outcome::Again);
        assert!(record.is_open(1));
        assert_eq!(record.acquire(), 2);
        assert!(!record.is_open(1));
        assert_eq!(record.lose_lock(2), Outcome::Dying);
        assert!(!record.is_open(2));
    }

    #[test]
    fn what_is_taken_back_cannot_be_settled() {
        let mut record = out();
        assert!(record.take_back());
        assert_eq!((record.is_open(1), record.deliveries()), (false, 0));
        assert!(!record.take_back(), "it is back already");
        record.acquire();
        record.lose_lock(9);
        assert!(record.take_back());
        assert_eq!((record.is_open(2), record.deliveries()), (false, 1));
    }

    #[test]
    fn no_limit_never_ends_a_message() {
        let mut record = Record::NEW;
        for attempt in 1..100 {
            assert_eq!(record.acquire(), attempt);
            assert_eq!(record.lose_lock(0), Outcome::Again);
        }
    }

    #[test]
    #[should_panic(expected = "only an available message")]
    fn an_acquired_message_is_not_handed_out_again() {
        let _ = out().acquire();
    }
}
