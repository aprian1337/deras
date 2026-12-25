// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The batches of one partition on their way to the server, without I/O:
//! which to send next, and what an answer means for the others.
//!
//! The server takes an idempotent producer's batches only in the order of
//! their sequences, and answers a batch it already has with its first
//! offsets (ADR 0011). So a batch whose answer was lost is sent again
//! unchanged, as often as it takes. Two rules keep that safe:
//!
//! - The server remembers a producer's last 5 batches. The window never
//!   spans more than that, counted from the oldest batch without an answer,
//!   so a retry is always among them.
//! - A batch that is given up may or may not have been written, so its
//!   sequences are spent and the ones after it can never follow. The window
//!   is then broken: it takes nothing new until every batch sent under the
//!   old identity has an answer, and goes on under a new identity from
//!   sequence 0. A batch moves to the new identity only once the server
//!   refused it for the gap before it, which shows it was not written.
//!
//! A batch that was given up while its request was still on the way can be
//! written after batches published later. Its caller was told that it may
//! have been written, and nobody waits for its place.

use std::collections::VecDeque;

use deras_proto::api::{ProducerIdentity, Sequence};

/// Names a batch in the window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BatchId(u64);

/// Who sends a batch and the sequence of its first record.
pub(crate) type Stamp = (ProducerIdentity, Sequence);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// To be sent, for the first time or again.
    Waiting,
    /// Sent, with no answer yet.
    InFlight,
    /// Answered for good. It stays until every batch before it is too, so
    /// the window keeps counting it.
    Done,
}

#[derive(Debug)]
struct Entry<T> {
    id: BatchId,
    records: u32,
    /// The batch itself, until it is done.
    batch: Option<T>,
    /// `None` until a batch refused for a gap gets a new identity.
    stamp: Option<Stamp>,
    state: State,
    /// Whether it was ever handed to a connection.
    sent: bool,
    /// Whether every batch before it was confirmed when it was last sent.
    /// Requests can overtake each other on two connections, and so can their
    /// answers, so only then does a gap mean more than that it was early.
    in_turn: bool,
}

/// Why the server, or the network, did not take a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// It may work again later, or its answer was lost.
    Retry,
    /// `out_of_order_sequence`: a batch before it is missing.
    Gap,
    /// `unknown_producer`: the server forgot the producer, or never knew it.
    UnknownProducer,
    /// It never will.
    Never,
}

/// What a refused batch comes to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Verdict<T> {
    /// It will be sent again.
    Again,
    /// It is given up: tell whoever waits for it.
    GiveUp(T),
}

/// The batches of one partition between their first send and their answer.
#[derive(Debug)]
pub(crate) struct Window<T> {
    entries: VecDeque<Entry<T>>,
    max: usize,
    idempotent: bool,
    identity: Option<ProducerIdentity>,
    next: Sequence,
    broken: bool,
    ids: u64,
}

impl<T> Window<T> {
    /// An empty window for `max` batches. Without idempotence batches carry
    /// no sequences, and nothing is ever out of order.
    pub(crate) const fn new(max: usize, idempotent: bool) -> Self {
        Self {
            entries: VecDeque::new(),
            max,
            idempotent,
            identity: None,
            next: Sequence::ZERO,
            broken: false,
            ids: 0,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether the window takes one more batch now.
    pub(crate) fn has_room(&self) -> bool {
        self.entries.len() < self.max
            && !self.broken
            && (!self.idempotent || self.identity.is_some())
    }

    /// Whether the window waits for a new identity: it has none, or the one
    /// it had is spent and nothing sent under it is unanswered.
    pub(crate) fn needs_identity(&self) -> bool {
        self.idempotent
            && (self.identity.is_none() || self.broken)
            && self
                .entries
                .iter()
                .all(|entry| entry.stamp.is_none() || entry.state == State::Done)
    }

    /// Goes on under `identity`, from sequence 0. Batches refused under the
    /// old one are stamped again, in their order.
    pub(crate) fn set_identity(&mut self, identity: ProducerIdentity) {
        self.identity = Some(identity);
        self.next = Sequence::ZERO;
        self.broken = false;
        self.entries.retain(|entry| entry.state != State::Done);
        for entry in &mut self.entries {
            entry.stamp = Some((identity, self.next));
            entry.sent = false;
            self.next = self.next.add(entry.records);
        }
    }

    /// The stamp the next batch gets, or `None` without idempotence.
    pub(crate) fn next_stamp(&self) -> Option<Stamp> {
        self.identity
            .filter(|_| self.idempotent)
            .map(|identity| (identity, self.next))
    }

    /// Takes in a batch of `records` records, stamped with
    /// [`next_stamp`](Self::next_stamp). The caller made sure there is room.
    pub(crate) fn admit(&mut self, batch: T, records: u32) -> BatchId {
        assert!(
            self.has_room(),
            "a batch is admitted only when there is room"
        );
        self.ids += 1;
        let id = BatchId(self.ids);
        self.entries.push_back(Entry {
            id,
            records,
            batch: Some(batch),
            stamp: self.next_stamp(),
            state: State::Waiting,
            sent: false,
            in_turn: false,
        });
        self.next = self.next.add(records);
        id
    }

    /// Whether a batch before the one at `at` has a stamp and no answer.
    fn earlier_open(&self, at: usize) -> bool {
        self.entries
            .iter()
            .take(at)
            .any(|entry| entry.state != State::Done && entry.stamp.is_some())
    }

    /// The first batch waiting to be sent, now counted as sent, with the
    /// stamp it must carry.
    pub(crate) fn send_next(&mut self) -> Option<(BatchId, &mut T, Option<Stamp>)> {
        let idempotent = self.idempotent;
        let at = self
            .entries
            .iter()
            .position(|entry| entry.state == State::Waiting)?;
        let in_turn = !self.earlier_open(at);
        let entry = self.entries.get_mut(at)?;
        if idempotent && entry.stamp.is_none() {
            return None;
        }
        entry.state = State::InFlight;
        entry.sent = true;
        entry.in_turn = in_turn;
        let (id, stamp) = (entry.id, entry.stamp);
        entry.batch.as_mut().map(|batch| (id, batch, stamp))
    }

    /// Whether a batch waits to be sent and can be.
    pub(crate) fn has_waiting(&self) -> bool {
        self.entries
            .iter()
            .find(|entry| entry.state == State::Waiting)
            .is_some_and(|entry| !self.idempotent || entry.stamp.is_some())
    }

    /// Whether the batch [`send_next`](Self::send_next) returns was sent
    /// before.
    pub(crate) fn next_was_sent(&self) -> bool {
        self.entries
            .iter()
            .find(|entry| entry.state == State::Waiting)
            .is_some_and(|entry| entry.sent)
    }

    /// The batches without an answer, oldest first.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (BatchId, &T)> {
        self.entries
            .iter()
            .filter_map(|entry| Some((entry.id, entry.batch.as_ref()?)))
    }

    /// The batch, unless it has its answer.
    pub(crate) fn get_mut(&mut self, id: BatchId) -> Option<&mut T> {
        let at = self.position(id)?;
        self.entries.get_mut(at)?.batch.as_mut()
    }

    fn position(&self, id: BatchId) -> Option<usize> {
        self.entries.iter().position(|entry| entry.id == id)
    }

    /// The server has the batch: returns it, for whoever waits for it.
    /// `None` if it was given up before the answer came.
    pub(crate) fn confirm(&mut self, id: BatchId) -> Option<T> {
        let at = self.position(id)?;
        let batch = self.finish(at);
        self.trim();
        batch
    }

    fn finish(&mut self, at: usize) -> Option<T> {
        let entry = self.entries.get_mut(at)?;
        entry.state = State::Done;
        entry.batch.take()
    }

    fn trim(&mut self) {
        while self
            .entries
            .front()
            .is_some_and(|entry| entry.state == State::Done)
        {
            self.entries.pop_front();
        }
    }

    /// The server or the network did not take the batch. `None` if it was
    /// given up before the answer came.
    pub(crate) fn refuse(&mut self, id: BatchId, why: Refused) -> Option<Verdict<T>> {
        let at = self.position(id)?;
        let entry = self.entries.get(at)?;
        if entry.state == State::Done {
            return None;
        }
        // The server takes batches in order, so one after a batch it has not
        // written is not written either.
        let after_gap = self.idempotent
            && self
                .entries
                .iter()
                .take(at)
                .any(|entry| entry.state != State::Done && entry.stamp.is_none());
        if after_gap && why != Refused::Never {
            self.unstamp(at);
            return Some(Verdict::Again);
        }
        // A batch before it that was on its way too may be the one the
        // server missed.
        let earlier_open = self.earlier_open(at);
        let in_turn = entry.in_turn;
        let again = match why {
            Refused::Retry => true,
            Refused::Gap | Refused::UnknownProducer if earlier_open => true,
            // The batch before it was given up, so the gap was expected, and
            // the refusal shows this one was not written. The same holds for
            // a producer the server does not know: it remembers one far
            // longer than a batch may take to be delivered.
            Refused::Gap if self.broken => {
                self.unstamp(at);
                return Some(Verdict::Again);
            }
            Refused::Gap | Refused::UnknownProducer if !in_turn => true,
            Refused::UnknownProducer => {
                self.broken = true;
                self.unstamp(at);
                return Some(Verdict::Again);
            }
            // A gap nobody caused: every batch before it was confirmed, and
            // the server no longer has them. Going on in silence would hide
            // that.
            Refused::Gap | Refused::Never => false,
        };
        if again {
            if let Some(entry) = self.entries.get_mut(at) {
                entry.state = State::Waiting;
            }
            return Some(Verdict::Again);
        }
        self.give_up(id).map(Verdict::GiveUp)
    }

    /// Notes that the batch at `at` was not written, nor those after it: they
    /// wait for the new identity. One in flight waits for its answer first.
    fn unstamp(&mut self, at: usize) {
        if let Some(entry) = self.entries.get_mut(at) {
            entry.state = State::Waiting;
        }
        for entry in self.entries.iter_mut().skip(at) {
            if entry.state == State::Waiting {
                entry.stamp = None;
            }
        }
    }

    /// Gives up a batch: it was refused for good, or its time is up.
    pub(crate) fn give_up(&mut self, id: BatchId) -> Option<T> {
        let at = self.position(id)?;
        let entry = self.entries.get(at)?;
        if entry.state == State::Done {
            return None;
        }
        let (sent, stamp, last) = (entry.sent, entry.stamp, at + 1 == self.entries.len());
        let batch = self.finish(at);
        match stamp {
            // Its sequences were never on the network, and nothing follows
            // them: the next batch can have them.
            Some((_, first)) if !sent && last && !self.broken => {
                self.next = first;
                self.entries.pop_back();
            }
            Some(_) => self.broken = true,
            None => {
                self.entries.remove(at);
            }
        }
        self.trim();
        batch
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use deras_proto::api::{ProducerEpoch, ProducerId};
    use proptest::prelude::*;

    use super::*;

    fn identity(id: u64) -> ProducerIdentity {
        ProducerIdentity::new(ProducerId::new(id).unwrap(), ProducerEpoch::default())
    }

    fn ready(max: usize) -> Window<&'static str> {
        let mut window = Window::new(max, true);
        assert!(window.needs_identity() && !window.has_room());
        window.set_identity(identity(1));
        assert!(!window.needs_identity() && window.has_room());
        window
    }

    fn sent<T: Copy>(window: &mut Window<T>) -> Option<(T, u64, u32)> {
        window.send_next().map(|(_, batch, stamp)| {
            let (identity, first) = stamp.unwrap();
            (*batch, identity.id.get(), first.get())
        })
    }

    #[test]
    fn batches_go_out_in_order_with_their_sequences() {
        let mut window = ready(2);
        let a = window.admit("a", 3);
        window.admit("b", 1);
        assert!(!window.has_room());
        assert!(window.has_waiting());
        assert_eq!(sent(&mut window), Some(("a", 1, 0)));
        assert_eq!(sent(&mut window), Some(("b", 1, 3)));
        assert_eq!(sent(&mut window), None);
        assert!(!window.has_waiting());
        assert_eq!(window.confirm(a), Some("a"));
        assert_eq!(window.confirm(a), None);
        assert!(window.has_room());
        assert_eq!(window.next_stamp().unwrap().1.get(), 4);
    }

    #[test]
    fn the_window_counts_from_the_oldest_unanswered_batch() {
        let mut window = ready(2);
        let a = window.admit("a", 1);
        let b = window.admit("b", 1);
        sent(&mut window);
        sent(&mut window);
        assert_eq!(window.confirm(b), Some("b"));
        assert!(
            !window.has_room(),
            "a retry of `a` must stay among the last two"
        );
        assert_eq!(window.confirm(a), Some("a"));
        assert!(window.has_room() && window.is_empty());
    }

    #[test]
    fn a_lost_answer_sends_the_same_batch_again_and_the_ones_behind_it_wait() {
        let mut window = ready(5);
        let a = window.admit("a", 1);
        let b = window.admit("b", 1);
        sent(&mut window);
        sent(&mut window);
        assert_eq!(window.refuse(b, Refused::Gap), Some(Verdict::Again));
        assert_eq!(window.refuse(a, Refused::Retry), Some(Verdict::Again));
        assert_eq!(sent(&mut window), Some(("a", 1, 0)));
        assert_eq!(sent(&mut window), Some(("b", 1, 1)));
        assert_eq!(window.confirm(a), Some("a"));
        assert_eq!(window.confirm(b), Some("b"));
    }

    #[test]
    fn after_a_batch_is_given_up_the_rest_move_to_a_new_identity() {
        let mut window = ready(5);
        let ids = ["a", "b", "c"].map(|name| window.admit(name, 2));
        while sent(&mut window).is_some() {}
        assert_eq!(
            window.refuse(ids[0], Refused::Never),
            Some(Verdict::GiveUp("a"))
        );
        assert!(
            !window.has_room() && !window.needs_identity(),
            "b and c are unanswered"
        );
        assert_eq!(window.refuse(ids[1], Refused::Gap), Some(Verdict::Again));
        assert!(!window.needs_identity() && !window.has_waiting());
        assert_eq!(window.refuse(ids[2], Refused::Gap), Some(Verdict::Again));
        assert!(window.needs_identity());
        window.set_identity(identity(2));
        assert_eq!(sent(&mut window), Some(("b", 2, 0)));
        assert_eq!(sent(&mut window), Some(("c", 2, 2)));
        assert!(window.has_room());
        assert_eq!(window.next_stamp().unwrap().1.get(), 4);
    }

    #[test]
    fn a_batch_never_sent_gives_its_sequences_back() {
        let mut window = ready(5);
        window.admit("a", 2);
        sent(&mut window);
        let b = window.admit("b", 2);
        assert_eq!(window.give_up(b), Some("b"));
        assert!(window.has_room());
        assert_eq!(window.next_stamp().unwrap().1.get(), 2);
        // One that was sent does not.
        let c = window.admit("c", 2);
        sent(&mut window);
        assert_eq!(window.give_up(c), Some("c"));
        assert_eq!(window.give_up(c), None);
        assert!(!window.has_room());
    }

    #[test]
    fn a_gap_nobody_caused_is_reported() {
        let mut window = ready(5);
        let a = window.admit("a", 1);
        sent(&mut window);
        assert_eq!(window.refuse(a, Refused::Gap), Some(Verdict::GiveUp("a")));
        assert!(window.needs_identity());
        assert_eq!(window.refuse(a, Refused::Gap), None);
    }

    /// On two connections, a batch can arrive before the one it follows, and
    /// its answer after that one's.
    #[test]
    fn a_batch_that_was_early_is_sent_again() {
        let mut window = ready(5);
        let a = window.admit("a", 1);
        let b = window.admit("b", 1);
        sent(&mut window);
        sent(&mut window);
        assert_eq!(window.confirm(a), Some("a"));
        assert_eq!(window.refuse(b, Refused::Gap), Some(Verdict::Again));
        assert_eq!(sent(&mut window), Some(("b", 1, 1)));
        // In its turn it was not early, so the server lost `a`.
        assert_eq!(window.refuse(b, Refused::Gap), Some(Verdict::GiveUp("b")));
    }

    #[test]
    fn a_producer_the_server_forgot_starts_over_without_losing_the_batch() {
        let mut window = ready(5);
        let a = window.admit("a", 1);
        let b = window.admit("b", 1);
        sent(&mut window);
        sent(&mut window);
        assert_eq!(
            window.refuse(b, Refused::UnknownProducer),
            Some(Verdict::Again)
        );
        assert_eq!(
            window.refuse(a, Refused::UnknownProducer),
            Some(Verdict::Again)
        );
        assert!(window.needs_identity());
        window.set_identity(identity(2));
        assert_eq!(sent(&mut window), Some(("a", 2, 0)));
        assert_eq!(sent(&mut window), Some(("b", 2, 1)));
    }

    #[test]
    fn without_idempotence_nothing_is_stamped() {
        let mut window = Window::new(2, false);
        assert!(window.has_room() && !window.needs_identity());
        assert_eq!(window.next_stamp(), None);
        let a = window.admit("a", 1);
        assert!(window.has_waiting());
        let (id, _, stamp) = window.send_next().unwrap();
        assert_eq!((id, stamp), (a, None));
        assert_eq!(window.refuse(a, Refused::Never), Some(Verdict::GiveUp("a")));
        assert!(window.has_room(), "a batch without sequences leaves no gap");
    }

    /// A partition as ADR 0011 describes it.
    #[derive(Default)]
    struct Server {
        log: Vec<u32>,
        producers: BTreeMap<u64, Vec<(u32, u32, usize)>>,
    }

    impl Server {
        fn produce(&mut self, id: u64, first: u32, records: &[u32]) -> Result<usize, Refused> {
            let count = u32::try_from(records.len()).unwrap();
            let batches = self.producers.entry(id).or_default();
            let recent = &batches[batches.len().saturating_sub(5)..];
            if let Some(&(_, _, at)) = recent.iter().find(|b| (b.0, b.1) == (first, count)) {
                return Ok(at);
            }
            let expected = batches.last().map_or(0, |&(first, count, _)| first + count);
            if first != expected {
                return Err(if batches.is_empty() {
                    Refused::UnknownProducer
                } else {
                    Refused::Gap
                });
            }
            let at = self.log.len();
            batches.push((first, count, at));
            self.log.extend_from_slice(records);
            Ok(at)
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Admit(u32),
        Send,
        /// The network delivers one request in flight, and maybe loses the
        /// answer.
        Deliver {
            pick: usize,
            lose_answer: bool,
        },
        /// The network delivers one answer.
        Answer(usize),
        /// The network drops one request in flight, or the server refuses it
        /// for now.
        Drop(usize),
        GiveUp(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            3 => (1_u32..4).prop_map(Step::Admit),
            4 => Just(Step::Send),
            5 => (any::<usize>(), prop::bool::weighted(0.2))
                .prop_map(|(pick, lose_answer)| Step::Deliver { pick, lose_answer }),
            5 => any::<usize>().prop_map(Step::Answer),
            1 => any::<usize>().prop_map(Step::Drop),
            1 => any::<usize>().prop_map(Step::GiveUp),
        ]
    }

    proptest! {
        /// Whatever the network does, a confirmed batch is in the log once,
        /// where its answer says, and in the order it was published; one
        /// given up is there at most once.
        #[test]
        fn every_batch_is_written_once_and_in_order(
            steps in prop::collection::vec(step(), 1..200),
        ) {
            let mut window: Window<Vec<u32>> = Window::new(5, true);
            let mut server = Server::default();
            let mut identities = 0;
            let mut published = 0_u32;
            // Requests on the network: batch, producer, first sequence, records.
            let mut network: Vec<(BatchId, u64, u32, Vec<u32>)> = Vec::new();
            // And answers on their way back.
            let mut answers: Vec<(BatchId, Result<usize, Refused>)> = Vec::new();
            let mut open: Vec<BatchId> = Vec::new();
            let mut confirmed: Vec<(Vec<u32>, usize)> = Vec::new();
            let mut given_up: Vec<Vec<u32>> = Vec::new();

            // After the random steps the network heals and everything drains.
            let healing = std::iter::repeat_n(
                [Step::Send, Step::Deliver { pick: 0, lose_answer: false }, Step::Answer(0)],
                200,
            )
            .flatten();
            for step in steps.into_iter().chain(healing) {
                if window.needs_identity() {
                    identities += 1;
                    window.set_identity(identity(identities));
                }
                match step {
                    Step::Admit(count) => {
                        if window.has_room() {
                            let records: Vec<u32> = (published..published + count).collect();
                            published += count;
                            open.push(window.admit(records, count));
                        }
                    }
                    Step::Send => {
                        if let Some((id, batch, stamp)) = window.send_next() {
                            let (who, first) = stamp.unwrap();
                            network.push((id, who.id.get(), first.get(), batch.clone()));
                        }
                    }
                    Step::Deliver { pick, lose_answer } => {
                        if network.is_empty() {
                            continue;
                        }
                        let (id, who, first, records) = network.remove(pick % network.len());
                        let answer = server.produce(who, first, &records);
                        if !lose_answer {
                            answers.push((id, answer));
                        } else if let Some(Verdict::GiveUp(_)) = window.refuse(id, Refused::Retry) {
                            prop_assert!(false, "a lost answer is retried");
                        }
                    }
                    Step::Answer(pick) => {
                        if answers.is_empty() {
                            continue;
                        }
                        let (id, answer) = answers.remove(pick % answers.len());
                        match answer {
                            Ok(at) => {
                                if let Some(batch) = window.confirm(id) {
                                    confirmed.push((batch, at));
                                }
                            }
                            Err(why) => {
                                if let Some(Verdict::GiveUp(batch)) = window.refuse(id, why) {
                                    prop_assert!(false, "{batch:?} was given up for {why:?}");
                                }
                            }
                        }
                    }
                    Step::Drop(pick) => {
                        if !network.is_empty() {
                            let (id, ..) = network.remove(pick % network.len());
                            window.refuse(id, Refused::Retry);
                        }
                    }
                    Step::GiveUp(pick) => {
                        if !open.is_empty() {
                            let id = open[pick % open.len()];
                            given_up.extend(window.give_up(id));
                        }
                    }
                }
            }
            prop_assert!(window.is_empty(), "everything drains once the network heals");
            for (batch, at) in &confirmed {
                prop_assert_eq!(&server.log[*at..at + batch.len()], &batch[..]);
            }
            let mut seen = server.log.clone();
            seen.sort_unstable();
            prop_assert!(seen.windows(2).all(|w| w[0] < w[1]), "once each: {:?}", server.log);
            let answered: usize = confirmed.iter().map(|(b, _)| b.len()).sum();
            let abandoned: usize = given_up.iter().map(Vec::len).sum();
            prop_assert_eq!(answered + abandoned, published as usize);
            let mut kept = server.log.clone();
            kept.retain(|r| !given_up.iter().flatten().any(|g| g == r));
            prop_assert!(kept.is_sorted(), "in order: {:?}", kept);
            prop_assert_eq!(kept.len(), answered);
        }
    }
}
