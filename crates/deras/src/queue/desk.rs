// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a consumer holds of one partition, without I/O: which messages, under
//! which attempt, until when, and what is still to be told to the server.
//!
//! The server decides who has a message; the desk keeps to it whatever is
//! lost on the way. Three rules do most of the work:
//!
//! - A settlement is sent until it is answered. It names the newest attempt
//!   the message came with, so an ack that a restart of the server swallowed
//!   counts when the message comes back.
//! - A message that comes again while the application works on it is not given
//!   out twice, as long as its lock would be renewed.
//! - When a message of a lane goes back, the later ones of the lane go back
//!   with it, as they do on the server, before anybody starts on them.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::shelf::Shelf;

/// The most settlements of one request.
const MAX_SETTLEMENTS: usize = 1000;

/// The most requests with acks that are on their way at once.
const MAX_FLIGHTS: usize = 8;

/// So many acks go out while others are on their way. Fewer wait for the next
/// answer, and for more to go with them. The tests have few messages.
const ENOUGH: usize = if cfg!(test) { 2 } else { 16 };

/// What the application decided about a message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Ack,
    AckThrough,
    Nack(Option<Duration>),
    Release,
    Reject(Option<Arc<str>>),
}

impl Verdict {
    /// Whether the message is to come again.
    const fn returns(&self) -> bool {
        matches!(self, Self::Nack(_) | Self::Release)
    }
}

/// Something to tell the server about messages next to each other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Line {
    pub(super) base: u64,
    pub(super) count: u32,
    pub(super) attempt: u32,
    pub(super) what: What,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum What {
    Settle(Verdict),
    Touch(Option<Duration>),
}

/// How a settlement ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    /// It counted.
    Counted,
    /// It did not: the message was settled before, or was somebody else's.
    /// `unsure` if an earlier try had no answer, and may have counted.
    Lost { unsure: bool },
}

/// A message on its way to the application, by a number that tells it from
/// the same message coming again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Receipt {
    pub(super) offset: u64,
    serial: u64,
}

/// What came of a message that arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Arrival {
    /// It is for the application.
    New(Receipt),
    /// The application has it already, or it will go back.
    Known,
}

#[derive(Debug)]
struct Held<W> {
    serial: u64,
    attempt: u32,
    /// The attachment it came over.
    seat: u64,
    lane: Option<u64>,
    lock_until: Instant,
    /// Whether the application has it.
    taken: bool,
    /// When the application got it, or when it came if it waits.
    since: Instant,
    /// Whether its lock is renewed.
    touched: bool,
    settled: Option<Settled<W>>,
}

#[derive(Debug)]
struct Settled<W> {
    verdict: Verdict,
    tell: Option<W>,
    /// A try had no answer.
    unsure: bool,
}

/// What waits to be sent.
#[derive(Debug)]
enum Item<W> {
    Settle(Receipt),
    Touch {
        receipt: Receipt,
        lock: Option<Duration>,
        tell: Option<W>,
    },
}

/// A request that was not answered.
#[derive(Debug)]
struct Flight<W> {
    at: Instant,
    sent: Vec<Sent<W>>,
    /// Whether it has nothing but acks, whose order does not matter.
    is_acks: bool,
}

/// What was sent and not answered.
#[derive(Debug)]
struct Sent<W> {
    receipt: Receipt,
    attempt: u32,
    /// The lock asked for, if it was a touch.
    touch: Option<(Duration, Option<W>)>,
}

/// Which messages keep their order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lanes {
    None,
    /// Those of a key.
    Keys,
    /// Those of the partition.
    Partition,
}

#[derive(Debug)]
pub(super) struct Desk<W> {
    lock: Duration,
    auto_touch: Option<Duration>,
    lanes: Lanes,
    held: Shelf<Held<W>>,
    items: VecDeque<Item<W>>,
    /// The oldest first.
    flights: VecDeque<Flight<W>>,
    serial: u64,
    seat: u64,
    /// Messages held that came over an earlier attachment, which the server
    /// does not count against this one.
    strangers: usize,
    /// No lock has to be renewed before this.
    touch_at: Option<Instant>,
}

impl<W> Desk<W> {
    pub(super) const fn new(lock: Duration, auto_touch: Option<Duration>, lanes: Lanes) -> Self {
        Self {
            lock,
            auto_touch,
            lanes,
            held: Shelf::new(),
            items: VecDeque::new(),
            flights: VecDeque::new(),
            serial: 0,
            seat: 0,
            strangers: 0,
            touch_at: None,
        }
    }

    /// How many messages it holds, those included whose settlement was not
    /// answered.
    pub(super) fn len(&self) -> usize {
        self.held.len()
    }

    /// Messages held that the server does not count against the attachment
    /// there is.
    pub(super) const fn strangers(&self) -> usize {
        self.strangers
    }

    /// The consumer attached again: what it holds came over another
    /// attachment.
    pub(super) fn attached(&mut self) {
        self.seat += 1;
        self.strangers = self.held.len();
    }

    /// A message came, locked for `lock` from now on.
    pub(super) fn arrive(
        &mut self,
        (offset, attempt): (u64, u32),
        key: Option<u64>,
        lock: Duration,
        now: Instant,
        told: &mut Vec<(W, Fate)>,
    ) -> Arrival {
        let lane = match self.lanes {
            Lanes::None => None,
            Lanes::Keys => key,
            Lanes::Partition => Some(0),
        };
        let lock_until = now + lock;
        self.renew_by(lock_until);
        if let Some(held) = self.held.get_mut(offset) {
            if held.seat != self.seat {
                held.seat = self.seat;
                self.strangers -= 1;
            }
            held.attempt = attempt;
            held.lock_until = lock_until;
            held.touched = true;
            let again = if let Some(settled) = &held.settled {
                // It came again, as asked. One that was acked did not count
                // under the attempt it had: the next try names this one.
                settled.verdict.returns()
            } else {
                // Whoever has it took longer than its lock is renewed.
                let longest = self.auto_touch;
                held.taken && longest.is_none_or(|longest| held.since + longest <= now)
            };
            if !again {
                return Arrival::Known;
            }
            if let Some(tell) = held.settled.take().and_then(|settled| settled.tell) {
                told.push((tell, Fate::Counted));
            }
            held.taken = false;
            held.since = now;
            self.serial += 1;
            held.serial = self.serial;
            return Arrival::New(Receipt {
                offset,
                serial: self.serial,
            });
        }
        // It goes back with one before it that is on its way back.
        let goes_back = lane.is_some()
            && self.held.range(0..offset).any(|(_, held)| {
                held.lane == lane && held.settled.as_ref().is_some_and(|s| s.verdict.returns())
            });
        if goes_back {
            return Arrival::Known;
        }
        self.serial += 1;
        let held = Held {
            serial: self.serial,
            attempt,
            seat: self.seat,
            lane,
            lock_until,
            taken: false,
            since: now,
            touched: true,
            settled: None,
        };
        self.held.insert(offset, held);
        Arrival::New(Receipt {
            offset,
            serial: self.serial,
        })
    }

    /// Whether the consumer still has the message, which the application is
    /// about to get.
    pub(super) fn take(&mut self, receipt: Receipt, now: Instant) -> bool {
        let Some(held) = self.held.get_mut(receipt.offset) else {
            return false;
        };
        if held.serial != receipt.serial || held.settled.is_some() {
            return false;
        }
        if held.lock_until <= now {
            // Somebody else may have it by now.
            self.remove(receipt.offset);
            return false;
        }
        held.taken = true;
        held.since = now;
        true
    }

    /// Whether the message is held and nobody settled it.
    pub(super) fn has(&self, receipt: Receipt) -> bool {
        self.held
            .get(receipt.offset)
            .is_some_and(|held| held.serial == receipt.serial && held.settled.is_none())
    }

    /// Notes what the application decided. Gives `tell` back if the message
    /// is not the consumer's any more.
    pub(super) fn settle(
        &mut self,
        receipt: Receipt,
        verdict: Verdict,
        tell: Option<W>,
    ) -> Result<(), Option<W>> {
        let Some(held) = self.held.get_mut(receipt.offset) else {
            return Err(tell);
        };
        if held.serial != receipt.serial || held.settled.is_some() {
            return Err(tell);
        }
        let lane = held.lane;
        let gone = match &verdict {
            // On the server they go back as well.
            Verdict::Nack(_) | Verdict::Release if lane.is_some() => {
                self.open_between(receipt.offset + 1..u64::MAX, lane)
            }
            // They are done with it.
            Verdict::AckThrough => self.open_between(0..receipt.offset, lane),
            _ => Vec::new(),
        };
        if let Some(held) = self.held.get_mut(receipt.offset) {
            held.settled = Some(Settled {
                verdict,
                tell,
                unsure: false,
            });
        }
        for offset in gone {
            self.remove(offset);
        }
        self.items.push_back(Item::Settle(receipt));
        Ok(())
    }

    /// Whether what was added last changes what can be sent now. Until it
    /// does, nobody has to look.
    pub(super) fn is_news(&self) -> bool {
        self.items.len() == 1 || self.items.len() == ENOUGH
    }

    /// The messages of a lane among `offsets` that nobody settled.
    fn open_between(&self, offsets: std::ops::Range<u64>, lane: Option<u64>) -> Vec<u64> {
        self.held
            .range(offsets)
            .filter(|(_, held)| held.lane == lane && held.settled.is_none())
            .map(|(offset, _)| offset)
            .collect()
    }

    /// Has the lock of a message start again, for `lock` or as long as
    /// before.
    pub(super) fn touch(
        &mut self,
        receipt: Receipt,
        lock: Option<Duration>,
        tell: Option<W>,
    ) -> Result<(), Option<W>> {
        if !self.has(receipt) {
            return Err(tell);
        }
        self.items.push_back(Item::Touch {
            receipt,
            lock,
            tell,
        });
        Ok(())
    }

    /// Gives back every message that the application did not get.
    pub(super) fn release_untaken(&mut self) {
        self.release(|_| true);
    }

    /// Gives back those that the application did not get, and that `are` as
    /// wanted.
    fn release(&mut self, are: impl Fn(&Held<W>) -> bool) {
        let untaken: Vec<_> = self
            .held
            .iter()
            .filter(|(_, held)| !held.taken && held.settled.is_none() && are(held))
            .map(|(offset, held)| Receipt {
                offset,
                serial: held.serial,
            })
            .collect();
        // The last first, so that none of a lane goes back with one before
        // it, which would count.
        for receipt in untaken.into_iter().rev() {
            let _ = self.settle(receipt, Verdict::Release, None);
        }
    }

    /// Whether nothing is left to say.
    pub(super) fn is_told(&self) -> bool {
        self.items.is_empty() && self.flights.is_empty()
    }

    /// Whether every message held was settled.
    pub(super) fn is_settled(&self) -> bool {
        self.held.iter().all(|(_, held)| held.settled.is_some())
    }

    /// Whether there is something to send now.
    pub(super) fn wants_to_send(&self, now: Instant) -> bool {
        let renews = self.touch_at.is_some_and(|at| at <= now);
        if self.flights.is_empty() {
            return renews || !self.items.is_empty();
        }
        // Anything but acks goes alone, once everything is answered.
        !renews
            && self.items.len() >= ENOUGH
            && self.flights.len() < MAX_FLIGHTS
            && self.flights.iter().all(|flight| flight.is_acks)
            && self.items.front().is_some_and(|item| self.is_ack(item))
    }

    /// Whether something was sent that is not answered.
    pub(super) fn is_waiting(&self) -> bool {
        !self.flights.is_empty()
    }

    fn is_ack(&self, item: &Item<W>) -> bool {
        match item {
            Item::Settle(receipt) => self.held.get(receipt.offset).is_some_and(
                |held| matches!(&held.settled, Some(settled) if settled.verdict == Verdict::Ack),
            ),
            Item::Touch { .. } => false,
        }
    }

    /// When a lock has to be renewed next.
    pub(super) const fn next_touch(&self) -> Option<Instant> {
        self.touch_at
    }

    fn renew_by(&mut self, lock_until: Instant) {
        if self.auto_touch.is_some() {
            let at = lock_until - self.lock / 2;
            self.touch_at = Some(self.touch_at.map_or(at, |other| other.min(at)));
        }
    }

    /// What to send next, if anything. It is then [`answered`](Self::answered)
    /// or [`failed`](Self::failed), in the order in which it was sent.
    pub(super) fn next(&mut self, now: Instant, told: &mut Vec<(W, Fate)>) -> Vec<Line> {
        let mut lines: Vec<Line> = Vec::new();
        if !self.wants_to_send(now) {
            return lines;
        }
        let is_alone = self.flights.is_empty();
        let mut flight = Flight {
            at: now,
            sent: Vec::with_capacity(self.items.len().min(MAX_SETTLEMENTS)),
            is_acks: true,
        };
        let renews = self.touch_at.is_some_and(|at| at <= now);
        if let Some(longest) = self.auto_touch.filter(|_| renews) {
            // The application is stuck, so somebody else may have them.
            self.release(|held| held.since + longest <= now);
        }
        self.sort_acks();
        while lines.len() < MAX_SETTLEMENTS
            && let Some(item) = self.items.pop_front()
        {
            if !self.is_ack(&item) {
                if !is_alone {
                    self.items.push_front(item);
                    break;
                }
                flight.is_acks = false;
            }
            let (receipt, what, touch) = match item {
                Item::Settle(receipt) => {
                    let held = self.held.get(receipt.offset);
                    let Some(settled) = held.and_then(|held| held.settled.as_ref()) else {
                        continue;
                    };
                    (receipt, What::Settle(settled.verdict.clone()), None)
                }
                Item::Touch {
                    receipt,
                    lock,
                    tell,
                } => {
                    let held = self.held.get(receipt.offset);
                    let held = held.filter(|held| held.serial == receipt.serial);
                    if held.is_none_or(|held| held.settled.is_some()) {
                        // It went back with one before it, or it is settled
                        // and needs no lock any more. An answer names messages
                        // only, so the two do not go into one request.
                        let fate = held.map_or(Fate::Lost { unsure: false }, |_| Fate::Counted);
                        told.extend(tell.map(|tell| (tell, fate)));
                        continue;
                    }
                    let touch = (lock.unwrap_or(self.lock), tell);
                    (receipt, What::Touch(lock), Some(touch))
                }
            };
            let Some(held) = self.held.get(receipt.offset) else {
                continue;
            };
            if held.serial != receipt.serial {
                continue;
            }
            add(&mut lines, receipt.offset, held.attempt, what);
            flight.sent.push(Sent {
                receipt,
                attempt: held.attempt,
                touch,
            });
        }
        if renews {
            flight.is_acks = false;
            self.renew(now, &mut lines, &mut flight.sent);
        }
        if !lines.is_empty() {
            self.flights.push_back(flight);
        }
        lines
    }

    /// Puts acks next to each other in the order of their offsets, so that
    /// they go out as ranges.
    fn sort_acks(&mut self) {
        let offset = |item: &Item<W>| match item {
            Item::Settle(receipt) | Item::Touch { receipt, .. } => receipt.offset,
        };
        if self.items.iter().is_sorted_by_key(offset) {
            return;
        }
        let acks: Vec<bool> = self.items.iter().map(|item| self.is_ack(item)).collect();
        let mut from = 0;
        for run in acks.chunk_by(|a, b| a == b) {
            if run[0] {
                self.items.make_contiguous()[from..from + run.len()].sort_by_key(offset);
            }
            from += run.len();
        }
    }

    /// Renews every lock that is over a quarter through, now that one has to
    /// be, and finds out when the next has to.
    fn renew(&mut self, now: Instant, lines: &mut Vec<Line>, sent: &mut Vec<Sent<W>>) {
        self.touch_at = None;
        let Some(longest) = self.auto_touch else {
            return;
        };
        let mut next: Option<Instant> = None;
        for (offset, held) in self.held.iter() {
            let given_up = held.since + longest <= now;
            if held.settled.is_some() || !held.touched || given_up {
                continue;
            }
            let due = held.lock_until - self.lock / 4 * 3;
            let until = if due <= now {
                add(lines, offset, held.attempt, What::Touch(None));
                let receipt = Receipt {
                    offset,
                    serial: held.serial,
                };
                sent.push(Sent {
                    receipt,
                    attempt: held.attempt,
                    touch: Some((self.lock, None)),
                });
                now + self.lock
            } else {
                held.lock_until
            };
            let at = until - self.lock / 2;
            next = Some(next.map_or(at, |other| other.min(at)));
        }
        self.touch_at = next;
    }

    /// The server answered the oldest request: everything counted but `lost`, first offsets
    /// with how many follow. Returns how many settlements did not count.
    pub(super) fn answered(&mut self, lost: &[(u64, u32)], told: &mut Vec<(W, Fate)>) -> u64 {
        let mut missed = 0;
        let is_lost = |offset: u64| {
            lost.iter()
                .any(|&(base, count)| offset >= base && offset - base < u64::from(count))
        };
        let Some(flight) = self.flights.pop_front() else {
            return missed;
        };
        for sent in flight.sent {
            let offset = sent.receipt.offset;
            let lost = is_lost(offset);
            let held = self.held.get_mut(offset);
            let held = held.filter(|held| held.serial == sent.receipt.serial);
            if let Some((lock, tell)) = sent.touch {
                let fate = if lost {
                    Fate::Lost { unsure: false }
                } else {
                    Fate::Counted
                };
                if let Some(tell) = tell {
                    told.push((tell, fate));
                }
                let Some(held) = held.filter(|held| held.attempt == sent.attempt) else {
                    continue;
                };
                if !lost {
                    held.lock_until = flight.at + lock;
                } else if !held.taken && held.settled.is_none() {
                    // Its lock ran out before anybody began.
                    self.remove(offset);
                } else {
                    // An ack still counts if nobody else got it.
                    held.touched = false;
                }
                continue;
            }
            let Some(held) = held else { continue };
            if lost && held.attempt != sent.attempt {
                // It came again meanwhile, so this is not over.
                self.items.push_front(Item::Settle(sent.receipt));
                continue;
            }
            let Some(settled) = self.remove(offset).and_then(|held| held.settled) else {
                continue;
            };
            let fate = if lost {
                missed += u64::from(!settled.unsure);
                Fate::Lost {
                    unsure: settled.unsure,
                }
            } else {
                Fate::Counted
            };
            if let Some(tell) = settled.tell {
                told.push((tell, fate));
            }
        }
        missed
    }

    /// The oldest request has no answer; `arrived` if the server may have it.
    /// What it said is sent again.
    pub(super) fn failed(&mut self, arrived: bool, told: &mut Vec<(W, Fate)>) {
        let Some(flight) = self.flights.pop_front() else {
            return;
        };
        for sent in flight.sent.into_iter().rev() {
            if let Some((_, tell)) = sent.touch {
                if let Some(tell) = tell {
                    told.push((tell, Fate::Lost { unsure: arrived }));
                }
                // What still has to be renewed is, with the next try.
                self.touch_at = self.auto_touch.map(|_| flight.at);
                continue;
            }
            if let Some(settled) = self
                .held
                .get_mut(sent.receipt.offset)
                .filter(|held| held.serial == sent.receipt.serial)
                .and_then(|held| held.settled.as_mut())
            {
                settled.unsure |= arrived;
                self.items.push_front(Item::Settle(sent.receipt));
            }
        }
    }

    /// Lets go of everything, as when the subscription is gone. Returns who
    /// waits for a settlement.
    pub(super) fn clear(&mut self) -> Vec<W> {
        let settled = core::mem::take(&mut self.held)
            .into_values()
            .filter_map(|held| held.settled?.tell);
        let touches = core::mem::take(&mut self.items)
            .into_iter()
            .filter_map(|item| match item {
                Item::Touch { tell, .. } => tell,
                Item::Settle(_) => None,
            });
        let sent = core::mem::take(&mut self.flights)
            .into_iter()
            .flat_map(|flight| flight.sent)
            .filter_map(|sent| sent.touch?.1);
        self.strangers = 0;
        self.touch_at = None;
        settled.chain(touches).chain(sent).collect()
    }

    fn remove(&mut self, offset: u64) -> Option<Held<W>> {
        let held = self.held.remove(offset)?;
        if held.seat != self.seat {
            self.strangers -= 1;
        }
        Some(held)
    }
}

/// Adds a message to the last of `lines` if it is next to those in it.
fn add(lines: &mut Vec<Line>, offset: u64, attempt: u32, what: What) {
    if let Some(line) = lines.last_mut()
        && line.attempt == attempt
        && line.what == what
    {
        if line.base + u64::from(line.count) == offset {
            line.count += 1;
            return;
        }
        // Those released go from the last to the first.
        if offset + 1 == line.base && what == What::Settle(Verdict::Release) {
            line.base = offset;
            line.count += 1;
            return;
        }
    }
    lines.push(Line {
        base: offset,
        count: 1,
        attempt,
        what,
    });
}

#[cfg(test)]
mod tests;
