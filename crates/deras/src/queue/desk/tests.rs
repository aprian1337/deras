// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The desk against the server's own share group, over a network that loses
//! requests, answers and connections, beside another consumer, and with an
//! application that takes its time.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use deras_core::share::journal::Range;
use deras_core::share::{Consumer, Group, GroupConfig, How, Meta, Mode, Settlement};
use proptest::prelude::*;

use super::*;

const MESSAGES: u64 = 12;
/// The lock this consumer asks for, in milliseconds.
const LOCK: u64 = 100;
const OTHER: u64 = 1000;

/// What came to the application, and is not settled.
#[derive(Clone, Copy, Debug)]
struct Work {
    receipt: Receipt,
    taken: bool,
}

/// A request on its way.
#[derive(Debug)]
struct Request {
    lines: Vec<Line>,
    /// The answer, once the server has it.
    lost: Option<Vec<(u64, u32)>>,
    /// What was handed out before that, which arrives before the answer.
    before: usize,
}

struct World {
    group: Group,
    desk: Desk<usize>,
    begun: Instant,
    now: u64,
    /// The consumer's number, a new one for each attachment.
    seat: u64,
    /// What was handed out and did not arrive.
    pushes: VecDeque<(u64, u32)>,
    /// The oldest first.
    requests: VecDeque<Request>,
    work: Vec<Work>,
    /// What each waiter waits for: a message, and whether it is an ack.
    asked: Vec<(u64, bool)>,
    heard: BTreeMap<usize, Fate>,
    /// Acks of this consumer that the server counted.
    acked: BTreeSet<u64>,
    /// What the other consumer has.
    others: Vec<(u64, u32)>,
    others_acked: BTreeSet<u64>,
    /// Requests that had no answer.
    failures: u32,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    HandOut,
    Arrive,
    Take(usize),
    Settle(usize, Outcome),
    Touch(usize),
    Send,
    /// The server gets the request.
    Reach,
    /// Its answer comes, or whoever waits for it gives up.
    Answer(bool),
    Pass(u64),
    Reattach,
    OtherTakes(u32),
    OtherAcks,
    ReleaseUntaken,
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Ack,
    Nack,
    Release,
    Reject,
}

fn op() -> impl Strategy<Value = Op> {
    let at = 0..12_usize;
    let outcome = prop_oneof![
        6 => Just(Outcome::Ack),
        2 => Just(Outcome::Nack),
        1 => Just(Outcome::Release),
        1 => Just(Outcome::Reject),
    ];
    prop_oneof![
        4 => Just(Op::HandOut),
        8 => Just(Op::Arrive),
        8 => at.clone().prop_map(Op::Take),
        8 => (at.clone(), outcome).prop_map(|(at, outcome)| Op::Settle(at, outcome)),
        1 => at.prop_map(Op::Touch),
        8 => Just(Op::Send),
        8 => Just(Op::Reach),
        8 => prop::bool::weighted(0.75).prop_map(Op::Answer),
        8 => (1..LOCK * 3 / 4).prop_map(Op::Pass),
        1 => Just(Op::Reattach),
        1 => (1..5_u32).prop_map(Op::OtherTakes),
        2 => Just(Op::OtherAcks),
        1 => Just(Op::ReleaseUntaken),
    ]
}

/// The key of a message: there are three.
const fn key(offset: u64) -> u64 {
    offset % 3
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

impl World {
    fn new((mode, lanes): (Mode, Lanes), auto_touch: Option<Duration>) -> Self {
        let mut config = GroupConfig::DEFAULT;
        config.mode = mode;
        config.lock_min = ms(1);
        config.max_deliveries = 0;
        config.dead_letter = false;
        let mut world = Self {
            group: Group::new(config, 0, 1),
            desk: Desk::new(ms(LOCK), auto_touch, lanes),
            begun: Instant::now(),
            now: 0,
            seat: 0,
            pushes: VecDeque::new(),
            requests: VecDeque::new(),
            work: Vec::new(),
            asked: Vec::new(),
            heard: BTreeMap::new(),
            acked: BTreeSet::new(),
            others: Vec::new(),
            others_acked: BTreeSet::new(),
            failures: 0,
        };
        for offset in 0..MESSAGES {
            let at = world.server_now();
            let meta = Meta {
                key: Some(key(offset)),
                ..Meta::default()
            };
            world.group.load(offset, Some(&meta), at, 0);
        }
        world.attach();
        world
    }

    fn server_now(&self) -> deras_io::Instant {
        deras_io::Instant::from_nanos(self.now * 1_000_000)
    }

    fn client_now(&self) -> Instant {
        self.begun + ms(self.now)
    }

    fn attach(&mut self) {
        self.seat += 1;
        let consumer = Consumer {
            id: self.seat,
            records: 8,
            bytes: u64::MAX,
            lock: ms(LOCK),
        };
        self.group.attach(consumer).unwrap();
        self.desk.attached();
    }

    fn hand_out(&mut self) {
        let mut handed = Vec::new();
        self.group.fill(self.server_now(), 0, &mut handed);
        for run in handed {
            for offset in run.range.base..=run.range.last {
                assert!(!self.acked.contains(&offset), "{offset} came after its ack");
                if run.consumer == OTHER {
                    self.others.push((offset, run.attempt));
                } else {
                    self.pushes.push_back((offset, run.attempt));
                }
            }
        }
    }

    fn note(&mut self, told: Vec<(usize, Fate)>) {
        for (waiter, fate) in told {
            let (offset, ack) = self.asked[waiter];
            assert_eq!(self.heard.insert(waiter, fate), None, "told once");
            match fate {
                Fate::Counted if ack => assert!(self.acked.contains(&offset), "{offset}"),
                // Where it can come twice, the other one may have counted.
                Fate::Lost { unsure: false } if ack && self.comes_once() => {
                    assert!(!self.acked.contains(&offset), "{offset} was acked");
                }
                Fate::Lost { unsure: true } => assert!(self.failures > 0),
                Fate::Counted | Fate::Lost { .. } => {}
            }
        }
    }

    /// Whether nothing comes again while the application is at work on it.
    /// Without renewal, a lock that ran out is a new delivery, and in a lane
    /// it goes back with one before it.
    fn comes_once(&self) -> bool {
        self.desk.auto_touch > Some(ms(LOCK)) && self.desk.lanes == Lanes::None
    }

    fn ask(&mut self, offset: u64, ack: bool) -> usize {
        self.asked.push((offset, ack));
        self.asked.len() - 1
    }

    fn arrive(&mut self) {
        let Some(place) = self.pushes.pop_front() else {
            return;
        };
        for request in &mut self.requests {
            request.before = request.before.saturating_sub(1);
        }
        let mut told = Vec::new();
        let now = self.client_now();
        let arrival = self
            .desk
            .arrive(place, Some(key(place.0)), ms(LOCK), now, &mut told);
        self.note(told);
        if let Arrival::New(receipt) = arrival {
            if self.comes_once() {
                let at_work = |work: &Work| work.receipt.offset == place.0 && work.taken;
                assert!(!self.work.iter().any(at_work), "{place:?} is at work");
            }
            self.work.push(Work {
                receipt,
                taken: false,
            });
        }
    }

    /// The application begins with a message, unless it is gone.
    fn take(&mut self, at: usize) {
        let Some(work) = self.work.get(at).filter(|work| !work.taken) else {
            return;
        };
        // One of a lane at a time, in order.
        let offset = work.receipt.offset;
        let before = |other: &Work| {
            let other = other.receipt.offset;
            match self.desk.lanes {
                Lanes::None => false,
                Lanes::Keys => key(other) == key(offset) && other < offset,
                Lanes::Partition => other < offset,
            }
        };
        if self.work.iter().any(before) {
            return;
        }
        let work = &mut self.work[at];
        let now = self.begun + ms(self.now);
        if self.desk.take(work.receipt, now) {
            work.taken = true;
        } else {
            self.work.remove(at);
        }
    }

    fn settle(&mut self, at: usize, outcome: Outcome) {
        if !self.work.get(at).is_some_and(|work| work.taken) {
            return;
        }
        let receipt = self.work.remove(at).receipt;
        let ack = matches!(outcome, Outcome::Ack);
        let verdict = match outcome {
            Outcome::Ack => Verdict::Ack,
            Outcome::Nack => Verdict::Nack(Some(ms(10))),
            Outcome::Release => Verdict::Release,
            Outcome::Reject => Verdict::Reject(None),
        };
        let waiter = self.ask(receipt.offset, ack);
        if let Err(waiter) = self.desk.settle(receipt, verdict, Some(waiter)) {
            let lost = Fate::Lost { unsure: false };
            self.note(waiter.map(|waiter| (waiter, lost)).into_iter().collect());
        }
    }

    fn touch(&mut self, at: usize) {
        let Some(work) = self.work.get(at).copied() else {
            return;
        };
        let waiter = self.ask(work.receipt.offset, false);
        if let Err(waiter) = self.desk.touch(work.receipt, None, Some(waiter)) {
            let lost = Fate::Lost { unsure: false };
            self.note(waiter.map(|waiter| (waiter, lost)).into_iter().collect());
        }
    }

    fn send(&mut self) {
        let now = self.client_now();
        if self.desk.wants_to_send(now) {
            let mut told = Vec::new();
            let lines = self.desk.next(now, &mut told);
            self.note(told);
            if !lines.is_empty() {
                self.requests.push_back(Request {
                    lines,
                    lost: None,
                    before: 0,
                });
            }
        }
    }

    fn reach(&mut self) {
        let now = self.server_now();
        let Some(request) = self.requests.iter_mut().find(|r| r.lost.is_none()) else {
            return;
        };
        let mut lost = Vec::new();
        for line in &request.lines {
            let range = Range {
                base: line.base,
                last: line.base + u64::from(line.count) - 1,
            };
            let how = match &line.what {
                What::Settle(Verdict::Ack) => How::Ack,
                What::Settle(Verdict::AckThrough) => How::AckThrough,
                What::Settle(Verdict::Nack(wait)) => How::Nack(*wait),
                What::Settle(Verdict::Release) => How::Release,
                What::Settle(Verdict::Reject(_)) => How::Reject(None),
                What::Touch(lock) => How::Touch(*lock),
            };
            let ack = how == How::Ack;
            let mut refused = Vec::new();
            let settlement = Settlement {
                range,
                attempt: line.attempt,
                how,
            };
            self.group.settle(&settlement, now, 0, &mut refused);
            let refused = refused.iter().flat_map(|r| r.base..=r.last);
            let refused: BTreeSet<_> = refused.collect();
            if ack {
                for offset in (range.base..=range.last).filter(|at| !refused.contains(at)) {
                    assert!(self.acked.insert(offset), "{offset} was acked twice");
                    assert!(!self.others_acked.contains(&offset), "{offset}");
                }
            }
            lost.extend(refused.into_iter().map(|offset| (offset, 1)));
        }
        request.lost = Some(lost);
        request.before = self.pushes.len();
    }

    fn answer(&mut self, comes: bool) {
        while comes && self.requests.front().is_some_and(|r| r.before > 0) {
            self.arrive();
        }
        let Some(request) = self.requests.pop_front() else {
            return;
        };
        let mut told = Vec::new();
        match request.lost {
            Some(lost) if comes => {
                self.desk.answered(&lost, &mut told);
            }
            lost => {
                self.failures += 1;
                self.desk.failed(lost.is_some(), &mut told);
            }
        }
        self.note(told);
    }

    fn pass(&mut self, ms: u64) {
        self.now += ms;
        self.group.tick(self.server_now(), 0);
    }

    fn other_takes(&mut self, records: u32) {
        let consumer = Consumer {
            id: OTHER,
            records: u32::try_from(self.others.len()).unwrap() + records,
            bytes: u64::MAX,
            lock: ms(LOCK),
        };
        self.group.detach(OTHER, false);
        self.group.attach(consumer).unwrap();
        self.hand_out();
        self.group.set_capacity(OTHER, 0, 0);
    }

    fn other_acks(&mut self) {
        for (offset, attempt) in core::mem::take(&mut self.others) {
            let range = Range {
                base: offset,
                last: offset,
            };
            let ack = Settlement {
                range,
                attempt,
                how: How::Ack,
            };
            let mut refused = Vec::new();
            self.group.settle(&ack, self.server_now(), 0, &mut refused);
            if refused.is_empty() {
                assert!(!self.acked.contains(&offset), "{offset} was acked twice");
                self.others_acked.insert(offset);
            }
        }
    }

    fn run(&mut self, op: Op) {
        match op {
            Op::HandOut => self.hand_out(),
            Op::Arrive => self.arrive(),
            Op::Take(at) => self.take(at),
            Op::Settle(at, outcome) => self.settle(at, outcome),
            Op::Touch(at) => self.touch(at),
            Op::Send => self.send(),
            Op::Reach => self.reach(),
            Op::Answer(comes) => self.answer(comes),
            Op::Pass(ms) => self.pass(ms),
            Op::Reattach => {
                self.group.detach(self.seat, false);
                self.pushes.clear();
                for request in &mut self.requests {
                    request.before = 0;
                }
                self.attach();
            }
            Op::OtherTakes(records) => self.other_takes(records),
            Op::OtherAcks => self.other_acks(),
            Op::ReleaseUntaken => self.desk.release_untaken(),
        }
        let known = self
            .desk
            .held
            .iter()
            .filter(|(_, h)| h.seat != self.desk.seat);
        assert_eq!(known.count(), self.desk.strangers);
    }

    /// Everything works from here on: it all has to end.
    fn finish(&mut self) {
        self.other_acks();
        self.group.detach(OTHER, false);
        for _ in 0..500 {
            self.hand_out();
            while !self.pushes.is_empty() {
                self.arrive();
            }
            for at in (0..self.work.len()).rev() {
                self.take(at);
            }
            while let Some(at) = self.work.iter().position(|work| work.taken) {
                self.settle(at, Outcome::Ack);
            }
            while !self.requests.is_empty() {
                self.reach();
                self.answer(true);
            }
            self.send();
            self.pass(7);
            let stats = self.group.stats();
            let rejected = self.group.counts().dropped[0];
            let done = self.acked.len() + self.others_acked.len();
            if done as u64 + rejected == MESSAGES && self.desk.is_told() {
                assert_eq!((stats.in_flight, self.desk.len()), (0, 0));
                assert_eq!(self.heard.len(), self.asked.len(), "everybody was told");
                return;
            }
        }
        panic!("it never ends: {:?}\nacked {:?}", self.desk, self.acked);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(if cfg!(miri) { 5 } else { 500 }))]

    #[test]
    fn whatever_is_lost_the_desk_knows_what_counted(
        ops in prop::collection::vec(op(), 0..150),
        mode in prop::sample::select(vec![
            (Mode::Shared, Lanes::None),
            (Mode::KeyShared, Lanes::Keys),
            (Mode::Failover, Lanes::Partition),
        ]),
        renews in prop::sample::select(vec![None, Some(ms(LOCK)), Some(ms(1_000_000))]),
    ) {
        let mut world = World::new(mode, renews);
        for op in ops {
            world.run(op);
        }
        world.finish();
    }
}

/// A desk whose application is at work on messages `0..count`, each two
/// offsets apart, which came at `now`.
fn at_work(count: u64, auto_touch: Option<Duration>, now: Instant) -> (Desk<usize>, Vec<Receipt>) {
    let mut desk = Desk::new(ms(LOCK), auto_touch, Lanes::None);
    let mut told = Vec::new();
    let mut take = |offset| {
        let arrival = desk.arrive((offset, 1), None, ms(LOCK), now, &mut told);
        let Arrival::New(receipt) = arrival else {
            panic!("it is new");
        };
        assert!(desk.take(receipt, now));
        receipt
    };
    let receipts = (0..count).map(&mut take).collect();
    (desk, receipts)
}

/// Acks go out in as few lines as they can, whatever order the handlers end
/// in, and nothing is told before it is answered.
#[test]
fn acks_go_out_as_ranges() {
    let now = Instant::now();
    let (mut desk, receipts) = at_work(6, None, now);
    let mut told = Vec::new();
    assert!(desk.is_told());
    for at in [4, 2, 5, 0, 1, 3] {
        assert!(desk.settle(receipts[at], Verdict::Ack, Some(at)).is_ok());
    }
    assert!(!desk.is_told());
    let lines = desk.next(now, &mut told);
    let ranges: Vec<_> = lines.iter().map(|line| (line.base, line.count)).collect();
    assert_eq!(ranges, [(0, 6)]);
    assert!(!desk.is_told());
    desk.answered(&[(1, 1)], &mut told);
    assert!(desk.is_told());
    let lost: Vec<_> = told
        .iter()
        .filter(|(_, fate)| *fate != Fate::Counted)
        .collect();
    assert_eq!(lost, [&(1, Fate::Lost { unsure: false })]);
}

/// Acks do not wait for the answer to those before them, unless they are few,
/// and everything else does.
#[test]
fn only_acks_are_sent_beside_each_other() {
    let now = Instant::now();
    let (mut desk, receipts) = at_work(3 * ENOUGH as u64 + 2, None, now);
    let ack = |desk: &mut Desk<usize>, at: usize| {
        assert!(desk.settle(receipts[at], Verdict::Ack, Some(at)).is_ok());
    };
    let ranges = |desk: &mut Desk<usize>| {
        let lines = desk.next(now, &mut Vec::new());
        let ranges = lines.iter().map(|line| (line.base, line.count));
        ranges.collect::<Vec<_>>()
    };
    ack(&mut desk, 0);
    assert_eq!(ranges(&mut desk), [(0, 1)], "there is nothing to wait for");
    (1..ENOUGH).for_each(|at| ack(&mut desk, at));
    assert_eq!(ranges(&mut desk), [], "too few");
    ack(&mut desk, ENOUGH);
    let many = u32::try_from(ENOUGH).unwrap();
    assert_eq!(ranges(&mut desk), [(1, many)]);
    // What had no answer goes first, and beside the other as well.
    let mut told = Vec::new();
    desk.failed(true, &mut told);
    (ENOUGH + 1..2 * ENOUGH).for_each(|at| ack(&mut desk, at));
    assert_eq!(ranges(&mut desk), [(0, 1), (1 + u64::from(many), many - 1)]);
    let last = receipts[3 * ENOUGH + 1];
    assert!(desk.settle(last, Verdict::Nack(None), Some(99)).is_ok());
    (2 * ENOUGH..3 * ENOUGH).for_each(|at| ack(&mut desk, at));
    assert_eq!(ranges(&mut desk), [], "it goes alone");
    desk.answered(&[], &mut told);
    assert_eq!(ranges(&mut desk), []);
    desk.answered(&[], &mut told);
    assert_eq!(told.len(), 2 * ENOUGH);
    assert_eq!(ranges(&mut desk).len(), 2);
    desk.answered(&[], &mut told);
    assert!(desk.is_told() && desk.held.len() == 1);
}

#[test]
fn only_so_many_requests_are_on_their_way() {
    let now = Instant::now();
    let (mut desk, receipts) = at_work((MAX_FLIGHTS as u64 + 2) * ENOUGH as u64, None, now);
    let mut some = receipts.chunks(ENOUGH);
    let mut ack = |desk: &mut Desk<usize>| {
        for &receipt in some.next().into_iter().flatten() {
            assert!(desk.settle(receipt, Verdict::Ack, None).is_ok());
        }
    };
    for _ in 0..MAX_FLIGHTS {
        ack(&mut desk);
        assert!(desk.is_news(), "enough of them");
        assert_ne!(desk.next(now, &mut Vec::new()).len(), 0);
    }
    ack(&mut desk);
    assert!(!desk.wants_to_send(now));
    ack(&mut desk);
    assert!(!desk.is_news(), "whoever sends knows already");
    desk.answered(&[], &mut Vec::new());
    assert!(desk.wants_to_send(now));
}

#[test]
fn acks_after_something_else_are_ranges_too() {
    let now = Instant::now();
    let (mut desk, receipts) = at_work(5, None, now);
    for (at, verdict) in [
        (4, Verdict::Nack(None)),
        (3, Verdict::Reject(None)),
        (2, Verdict::Ack),
        (0, Verdict::Ack),
        (1, Verdict::Ack),
    ] {
        assert!(desk.settle(receipts[at], verdict, None).is_ok());
    }
    let lines = desk.next(now, &mut Vec::new());
    let ranges: Vec<_> = lines.iter().map(|line| (line.base, line.count)).collect();
    assert_eq!(ranges, [(4, 1), (3, 1), (0, 3)]);
}

#[test]
fn what_nobody_began_goes_back_as_a_range() {
    let now = Instant::now();
    let mut desk: Desk<usize> = Desk::new(ms(LOCK), None, Lanes::None);
    for offset in 0..5 {
        desk.arrive((offset, 1), None, ms(LOCK), now, &mut Vec::new());
    }
    desk.release_untaken();
    let lines = desk.next(now, &mut Vec::new());
    let ranges: Vec<_> = lines.iter().map(|line| (line.base, line.count)).collect();
    assert_eq!(ranges, [(0, 5)]);
}

#[test]
fn a_request_has_only_so_many_lines() {
    let now = Instant::now();
    let (mut desk, receipts) = at_work(2 * MAX_SETTLEMENTS as u64 + 2, None, now);
    for receipt in receipts.iter().step_by(2) {
        assert!(desk.settle(*receipt, Verdict::Ack, None).is_ok());
    }
    assert_eq!(desk.next(now, &mut Vec::new()).len(), MAX_SETTLEMENTS);
    desk.answered(&[], &mut Vec::new());
    assert_eq!(desk.next(now, &mut Vec::new()).len(), 1);
}

#[test]
fn locks_are_renewed_until_one_is_lost() {
    let now = Instant::now();
    let (mut desk, _) = at_work(2, Some(ms(10_000)), now);
    assert_eq!(desk.next_touch(), Some(now + ms(LOCK / 2)));
    let touched = |desk: &mut Desk<usize>, at| {
        let lines = desk.next(now + ms(at), &mut Vec::new());
        lines
            .iter()
            .map(|line| (line.base, line.count))
            .collect::<Vec<_>>()
    };
    assert_eq!(touched(&mut desk, LOCK / 2), [(0, 2)]);
    desk.answered(&[(0, 1)], &mut Vec::new());
    // The other has its lock from the renewal on.
    assert_eq!(touched(&mut desk, LOCK / 2 + 1), []);
    assert_eq!(touched(&mut desk, LOCK), [(1, 1)]);
}

#[test]
fn whoever_waits_is_told_when_the_desk_is_cleared() {
    let now = Instant::now();
    let (mut desk, receipts) = at_work(3, None, now);
    assert!(desk.settle(receipts[0], Verdict::Ack, Some(7)).is_ok());
    assert!(desk.touch(receipts[1], None, Some(8)).is_ok());
    assert_eq!(desk.clear(), [7, 8]);
    assert!(desk.is_told());
}
