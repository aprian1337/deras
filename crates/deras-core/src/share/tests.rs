// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A group against a log, consumers that misbehave, and a journal that is
//! read back at any time.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use deras_io::Instant;
use deras_proto::SubscriptionUid;
use proptest::prelude::*;

use super::journal::{Change, Entry, Images, Range, Reason, Writer};
use super::record::{Record, State};
use super::*;

/// Each decision at its limit.
mod edges;

const GROUP: SubscriptionUid = SubscriptionUid::new(3);
const SECOND: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);
/// The wall clock at [`Instant::ZERO`].
const WALL: i64 = 1_700_000_000_000;

/// A group with everything around it: the log, the journal, and what the
/// consumers were given.
struct World {
    group: Group,
    config: GroupConfig,
    log: Vec<Option<Meta>>,
    journal: Images,
    now: Instant,
    /// By message: every attempt given out, and to whom.
    given: BTreeMap<u64, Vec<(u32, u64)>>,
    /// Messages an ack counted for.
    acked: BTreeSet<u64>,
    dead: BTreeMap<u64, Reason>,
    copying: BTreeSet<u64>,
}

impl World {
    fn new(config: GroupConfig, log: Vec<Option<Meta>>) -> Self {
        let mut journal = Images::default();
        journal.apply(GROUP, &Change::Create { start: 0 }).unwrap();
        Self {
            group: Group::new(config.clone(), 0, 1),
            config,
            log,
            journal,
            now: Instant::ZERO,
            given: BTreeMap::new(),
            acked: BTreeSet::new(),
            dead: BTreeMap::new(),
            copying: BTreeSet::new(),
        }
    }

    /// `count` plain messages for a shared group.
    fn plain(count: usize) -> Self {
        Self::new(GroupConfig::DEFAULT, vec![Some(Meta::default()); count])
    }

    fn wall(&self) -> i64 {
        WALL + i64::try_from(self.now.as_nanos() / 1_000_000).unwrap()
    }

    fn attach(&mut self, id: u64, records: u32) {
        self.group.attach(consumer(id, records)).unwrap();
    }

    /// Writes the journal and checks that it says what the group knows.
    fn commit(&mut self) {
        let mut value = Vec::new();
        let mut writer = Writer::new(&mut value);
        writer.group(GROUP);
        self.group.write_changes(&mut writer);
        assert!(!self.group.has_changes());
        self.journal.replay(&value).unwrap();
        self.group.check();
        let mut value = Vec::new();
        let mut writer = Writer::new(&mut value);
        writer.snapshot();
        writer.group(GROUP);
        self.group.snapshot(&mut writer);
        assert!(Images::is_snapshot(&value));
        let mut snapshot = Images::default();
        snapshot.replay(&value).unwrap();
        let wall = self.wall();
        let known = |images: &Images| -> Vec<(u64, Entry)> {
            let image = images.get(GROUP).unwrap();
            image
                .entries()
                // What is not for the group may be looked at again.
                .filter(|&(at, _)| self.log[usize::try_from(at).unwrap()].is_some())
                .map(|(at, entry)| {
                    let mut entry = entry.clone();
                    if entry.record.state == State::Done {
                        entry.record = Record::default();
                    }
                    // A wait that is over reads the same as none.
                    if entry.record.state == State::Waiting && entry.due_ms <= wall {
                        entry.record.state = State::Available { open: false };
                        entry.due_ms = 0;
                    }
                    (at, entry)
                })
                .collect()
        };
        assert_eq!(known(&self.journal), known(&snapshot));
        let start = |images: &Images| images.get(GROUP).unwrap().start();
        assert_eq!(start(&self.journal), start(&snapshot));
    }

    /// Reads the log for the group and hands out what goes.
    fn fill(&mut self) -> Vec<Handed> {
        let wall = self.wall();
        let mut handed = Vec::new();
        loop {
            self.group.fill(self.now, wall, &mut handed);
            let Some(offset) = self.group.wants() else {
                break;
            };
            let Some(meta) = self.log.get(usize::try_from(offset).unwrap()) else {
                break;
            };
            self.group.load(offset, meta.as_ref(), self.now, wall);
            self.group.check();
        }
        self.commit();
        for run in &handed {
            for offset in run.range.base..=run.range.last {
                self.give(offset, run);
            }
        }
        handed
    }

    /// Reads the log as far as the group looks ahead with nobody there.
    fn look_ahead(&mut self) {
        let wall = self.wall();
        while self.group.watches() > 0 {
            let offset = self.group.end();
            let Some(meta) = self.log.get(usize::try_from(offset).unwrap()) else {
                break;
            };
            self.group.load(offset, meta.as_ref(), self.now, wall);
        }
        self.group.check();
    }

    fn give(&mut self, offset: u64, run: &Handed) {
        let meta = self.log[usize::try_from(offset).unwrap()].unwrap();
        assert!(!self.acked.contains(&offset), "{offset} came after its ack");
        assert!(
            !self.dead.contains_key(&offset),
            "{offset} came after it died"
        );
        assert!(meta.deliver_at_ms <= self.wall(), "{offset} came too early");
        assert!(
            meta.expires_at_ms == 0 || meta.expires_at_ms > self.wall(),
            "{offset} came too late"
        );
        let given = self.given.entry(offset).or_default();
        assert!(
            given
                .last()
                .is_none_or(|&(attempt, _)| attempt < run.attempt),
            "{offset} came with an old attempt"
        );
        given.push((run.attempt, run.consumer));
        if self.config.max_deliveries != 0 {
            assert!(run.deliveries <= self.config.max_deliveries);
        }
        if self.config.mode.is_ordered() {
            self.in_order(offset, run);
        }
    }

    /// Every earlier message of the lane is done, or with the same consumer.
    fn in_order(&self, offset: u64, run: &Handed) {
        let key = |at: u64| self.log[usize::try_from(at).unwrap()].map(|meta| meta.key);
        let mine = key(offset).unwrap();
        for earlier in 0..offset {
            let same = match key(earlier) {
                None => false,
                Some(_) if self.config.mode.has_one_active() => true,
                Some(theirs) => theirs.is_some() && theirs == mine,
            };
            if same && self.group.is_live_for_tests(earlier) {
                let holder = self.given.get(&earlier).and_then(|given| given.last());
                assert_eq!(
                    holder.map(|&(_, consumer)| consumer),
                    Some(run.consumer),
                    "{offset} went out before {earlier} of its lane was done"
                );
            }
        }
    }

    fn settle(&mut self, base: u64, last: u64, attempt: u32, how: How) -> Vec<Range> {
        let mut refused = Vec::new();
        let acks = how == How::Ack;
        let settlement = Settlement {
            range: Range { base, last },
            attempt,
            how,
        };
        let wall = self.wall();
        self.group.settle(&settlement, self.now, wall, &mut refused);
        self.group.check();
        for offset in base..=last {
            let failed = refused.iter().any(|r| (r.base..=r.last).contains(&offset));
            if acks && !failed {
                assert!(self.acked.insert(offset), "{offset} was acked twice");
                let newest = self.given[&offset].last().unwrap().0;
                assert_eq!(newest, attempt, "somebody got {offset} since");
            }
        }
        refused
    }

    fn pass(&mut self, time: Duration) {
        self.now = self.now.saturating_add(time);
        self.group.tick(self.now, self.wall());
        self.group.check();
    }

    fn bury(&mut self) {
        while let Some(offset) = self.group.next_burial() {
            let (_, reason, _) = self.group.burial(offset).unwrap();
            self.dead.insert(offset, reason);
            self.copying.insert(offset);
        }
    }

    fn buried(&mut self) {
        while let Some(offset) = self.copying.pop_first() {
            self.group.buried(offset);
        }
        self.group.check();
    }

    /// Forgets everything but the journal.
    fn restart(&mut self) {
        let mut images = self.journal.clone();
        self.group = Group::restore(
            self.config.clone(),
            images.remove(GROUP).unwrap(),
            2,
            self.now,
            self.wall(),
        );
        self.copying.clear();
        self.group.tick(self.now, self.wall());
        self.group.check();
        let mut value = Vec::new();
        let mut writer = Writer::new(&mut value);
        writer.snapshot();
        writer.group(GROUP);
        self.group.snapshot(&mut writer);
        self.journal.replay(&value).unwrap();
        self.commit();
    }
}

fn consumer(id: u64, records: u32) -> Consumer {
    Consumer {
        id,
        records,
        bytes: u64::MAX,
        lock: 30 * SECOND,
    }
}

/// Consumer, first, last and attempt of what went out, whatever the steps it
/// went out in.
fn runs(handed: &[Handed]) -> Vec<(u64, u64, u64, u32)> {
    let mut runs: Vec<(u64, u64, u64, u32)> = Vec::new();
    for run in handed {
        match runs.last_mut() {
            Some((consumer, _, last, attempt))
                if (*consumer, *last + 1, *attempt)
                    == (run.consumer, run.range.base, run.attempt) =>
            {
                *last = run.range.last;
            }
            _ => runs.push((run.consumer, run.range.base, run.range.last, run.attempt)),
        }
    }
    runs
}

#[test]
fn consumers_share_what_there_is() {
    let mut world = World::plain(10);
    world.attach(1, 4);
    world.attach(2, 100);
    let handed = world.fill();
    let out = (world.group.out_with(1), world.group.out_with(2));
    assert_eq!(out, (4, 6), "{handed:?}");
    assert_eq!(world.group.wants(), Some(10));
    assert_eq!(world.group.stats().in_flight, 10);
}

#[test]
fn a_nack_waits_for_its_backoff_and_lets_others_by() {
    let mut world = World::plain(3);
    world.attach(1, 1);
    assert_eq!(runs(&world.fill()), [(1, 0, 0, 1)]);
    assert_eq!(world.settle(0, 0, 1, How::Nack(None)), []);
    assert_eq!(runs(&world.fill()), [(1, 1, 1, 1)]);
    assert_eq!(world.group.oldest(), 0, "it is kept");
    assert_eq!(world.group.stats().waiting, 1);
    world.settle(1, 1, 1, How::Ack);
    let due = world.group.next_deadline(world.now, world.wall()).unwrap();
    assert!(due <= Instant::ZERO.saturating_add(SECOND), "{due:?}");
    world.pass(SECOND);
    assert_eq!(runs(&world.fill()), [(1, 0, 0, 2)], "the older one first");
}

#[test]
fn a_nack_can_choose_its_wait() {
    let mut world = World::plain(1);
    world.attach(1, 1);
    world.fill();
    world.settle(0, 0, 1, How::Nack(Some(Duration::ZERO)));
    assert_eq!(runs(&world.fill()), [(1, 0, 0, 2)]);
    world.settle(0, 0, 2, How::Nack(Some(Duration::MAX)));
    world.pass(30 * SECOND);
    let latest = Instant::ZERO.saturating_add(MAX_DELAY);
    assert_eq!(
        world.group.next_deadline(world.now, world.wall()),
        Some(latest)
    );
}

#[test]
fn a_lost_lock_can_still_be_acked_until_somebody_has_it() {
    let mut world = World::plain(2);
    world.attach(1, 2);
    world.fill();
    world.pass(29 * SECOND);
    assert_eq!(world.group.stats().in_flight, 2);
    world.pass(SECOND);
    assert_eq!(world.group.stats().available, 2);
    assert_eq!(world.settle(0, 0, 1, How::Ack), []);
    assert_eq!(runs(&world.fill()), [(1, 1, 1, 2)]);
    assert_eq!(world.settle(1, 1, 1, How::Ack), [Range::one(1)]);
    assert_eq!(world.settle(1, 1, 2, How::Ack), []);
    assert_eq!(world.group.counts().locks_lost, 2);
}

#[test]
fn a_touch_keeps_the_lock() {
    let mut world = World::plain(1);
    world.attach(1, 1);
    world.fill();
    world.pass(20 * SECOND);
    assert_eq!(world.settle(0, 0, 1, How::Touch(None)), []);
    world.pass(20 * SECOND);
    assert_eq!(world.group.stats().in_flight, 1);
    for _ in 0..1000 {
        world.pass(Duration::from_millis(1));
        world.settle(0, 0, 1, How::Touch(Some(Duration::MAX)));
    }
    world.pass(GroupConfig::DEFAULT.lock_max);
    assert_eq!(world.group.stats().available, 1, "a lock has a longest");
    let late = world.settle(0, 0, 1, How::Touch(None));
    assert_eq!(late, [Range::one(0)], "there is no lock to keep");
}

#[test]
fn a_message_dies_at_its_limit_and_is_kept_until_it_is_copied() {
    let mut world = World::plain(1);
    world.config.max_deliveries = 2;
    world.group.set_config(world.config.clone());
    world.attach(1, 1);
    world.fill();
    world.settle(0, 0, 1, How::Release);
    for attempt in 2..=3 {
        assert_eq!(runs(&world.fill()), [(1, 0, 0, attempt)]);
        world.settle(0, 0, attempt, How::Nack(Some(Duration::ZERO)));
    }
    assert_eq!(world.fill(), []);
    assert_eq!(world.group.stats().dying, 1);
    world.restart();
    let burial = world.group.next_burial();
    assert_eq!(burial, Some(0));
    let why = world.group.burial(0);
    assert_eq!(why, Some((2, Reason::MaxDeliveries, None)));
    assert_eq!(world.group.burial(1), None, "it is well");
    assert!(!world.group.has_burials());
    world.group.bury_again(0);
    assert!(world.group.has_burials());
    assert_eq!(world.group.oldest(), 0);
    world.group.next_burial();
    world.group.buried(0);
    world.commit();
    assert_eq!(world.group.oldest(), 1);
    assert_eq!(world.group.counts().dropped, [0, 1, 0, 0, 0]);
}

#[test]
fn a_reject_says_why() {
    let mut world = World::plain(2);
    world.attach(1, 2);
    world.fill();
    let why = How::Reject(Some("not JSON".into()));
    world.settle(0, 1, 1, why);
    world.commit();
    world.restart();
    for offset in 0..2 {
        assert_eq!(world.group.next_burial(), Some(offset));
        let burial = world.group.burial(offset);
        assert_eq!(burial, Some((1, Reason::Rejected, Some("not JSON"))));
    }
}

#[test]
fn without_a_dead_letter_stream_the_message_is_dropped_and_counted() {
    let mut world = World::plain(1);
    world.config.dead_letter = false;
    world.group.set_config(world.config.clone());
    world.attach(1, 1);
    world.fill();
    world.settle(0, 0, 1, How::Reject(None));
    world.commit();
    assert_eq!(world.group.oldest(), 1);
    assert_eq!(world.group.counts().dropped, [1, 0, 0, 0, 0]);
}

#[test]
fn a_restart_at_the_last_delivery_drops_what_no_stream_takes() {
    let mut world = World::plain(2);
    world.config.dead_letter = false;
    world.config.max_deliveries = 1;
    world.group.set_config(world.config.clone());
    world.attach(1, 1);
    world.fill();
    world.restart();
    assert_eq!(world.group.next_burial(), None);
    assert_eq!(world.group.counts().dropped, [0, 1, 0, 0, 0]);
    world.attach(1, 1);
    assert_eq!(runs(&world.fill()), [(1, 1, 1, 1)], "the next goes out");
    assert_eq!(world.group.oldest(), 1);
}

#[test]
fn a_group_says_who_has_room_and_what_is_out() {
    let mut world = World::plain(1000);
    world.attach(1, 2);
    world.attach(2, 600);
    assert_eq!(world.group.consumer(2), Some(consumer(2, 600)));
    assert_eq!(world.group.consumer(3), None);
    assert_eq!(world.group.appetite(), 602, "as much as fits");
    assert!(world.group.takes_more(602), "it has nothing yet");
    world.fill();
    assert!(world.group.is_full(1) && world.group.is_full(2));
    assert!(!world.group.is_full(3), "nobody has no room to fill");
    assert_eq!(world.group.appetite(), 256, "some more than what fits");
    assert!(world.group.takes_more(256));
    assert!(!world.group.takes_more(0), "enough is at hand");
    assert!(world.group.is_out(0, 1));
    assert!(!world.group.is_out(0, 2) && !world.group.is_out(999, 1));
    world.settle(0, 0, 1, How::Ack);
    assert!(!world.group.is_out(0, 1));

    let config = GroupConfig {
        mode: Mode::Failover,
        max_in_flight: 100,
        ..GroupConfig::DEFAULT
    };
    let mut world = World::new(config, vec![Some(Meta::default()); 1000]);
    world.attach(1, 40);
    world.attach(2, 0);
    assert_eq!(world.group.appetite(), 100, "never more than may be out");
    world.fill();
    assert!(world.group.is_full(1));
    assert!(!world.group.is_full(2), "it stands by");
    assert_eq!(world.group.appetite(), 60);
}

#[test]
fn delayed_and_expired_messages_do_not_hold_back_others() {
    let at = |deliver, expires| {
        Some(Meta {
            deliver_at_ms: deliver,
            expires_at_ms: expires,
            ..Meta::default()
        })
    };
    let log = vec![
        at(WALL + 5000, 0),
        at(0, WALL + 1000),
        at(0, WALL - 1),
        at(0, 0),
        at(WALL + 2000, WALL + 1500),
    ];
    let mut world = World::new(GroupConfig::DEFAULT, log);
    world.attach(1, 1);
    assert_eq!(runs(&world.fill()), [(1, 1, 1, 1)]);
    world.settle(1, 1, 1, How::Nack(Some(SECOND)));
    assert_eq!(runs(&world.fill()), [(1, 3, 3, 1)]);
    world.settle(3, 3, 1, How::Ack);
    world.fill();
    world.restart();
    world.attach(2, 1);
    world.pass(2 * SECOND);
    assert_eq!(world.fill(), [], "1 and 4 expired while they waited");
    world.pass(3 * SECOND);
    assert_eq!(runs(&world.fill()), [(2, 0, 0, 1)]);
    world.settle(0, 0, 1, How::Ack);
    world.fill();
    assert_eq!(world.group.oldest(), 5);
}

#[test]
fn a_time_to_live_ends_without_a_consumer() {
    let until = |expires_at_ms| {
        Some(Meta {
            expires_at_ms,
            ..Meta::default()
        })
    };
    let log = vec![until(WALL + 3000), until(0), until(WALL + 1000)];
    let mut config = GroupConfig::DEFAULT;
    config.dead_letter_expired = true;
    let mut world = World::new(config, log);
    assert_eq!(world.group.wants(), None, "nobody takes any");
    world.look_ahead();
    let now = world.now;
    let first = world.group.next_deadline(now, world.wall());
    assert_eq!(first, Some(now.saturating_add(SECOND)));
    world.pass(SECOND);
    assert_eq!(world.group.stats().dying, 1, "the last one");
    world.pass(2 * SECOND);
    world.commit();
    world.bury();
    assert_eq!(
        world.dead,
        [(0, Reason::Expired), (2, Reason::Expired)].into()
    );
    world.buried();
    assert_eq!(world.group.oldest(), 1);
    assert_eq!(world.group.next_deadline(world.now, world.wall()), None);
}

#[test]
fn what_is_only_dropped_does_not_wait_for_the_dead_letters() {
    let short = Meta {
        expires_at_ms: WALL + 1000,
        ..Meta::default()
    };
    let mut log = vec![Some(Meta::default()); 1000];
    log.push(Some(short));
    let mut world = World::new(GroupConfig::DEFAULT, log);
    world.attach(1, 1000);
    world.fill();
    world.settle(0, 999, 1, How::Reject(None));
    assert_eq!(world.group.stats().dying, 1000);
    world.look_ahead();
    world.pass(SECOND);
    assert_eq!(world.group.stats().available, 0);
}

#[test]
fn a_group_looks_ahead_as_far_as_it_has_room() {
    let mut config = GroupConfig::DEFAULT;
    (config.max_in_flight, config.max_strays) = (5, 3);
    let mut world = World::new(config, vec![Some(Meta::default()); 40]);
    assert_eq!(world.group.watches(), 12);
    world.look_ahead();
    assert_eq!((world.group.end(), world.group.watches()), (12, 0));
    // What is out makes way for others, up to the limit on strays.
    world.attach(1, 5);
    world.fill();
    assert_eq!(world.group.watches(), 5);
    world.look_ahead();
    assert_eq!((world.group.end(), world.group.strays()), (15, 3));
    assert_eq!(world.group.watches(), 0);
    // One that waits is known like one that is ready.
    world.settle(0, 0, 1, How::Nack(Some(60 * SECOND)));
    world.settle(1, 4, 1, How::Ack);
    let stats = world.group.stats();
    assert_eq!((stats.available, stats.waiting), (10, 1));
    assert_eq!(world.group.watches(), 1);
}

#[test]
fn a_group_says_how_much_ahead_is_settled() {
    let short = Meta {
        expires_at_ms: WALL + 1000,
        ..Meta::default()
    };
    let stays = Meta::default();
    let log = [stays, short, short, short, stays, short, stays];
    let mut world = World::new(GroupConfig::DEFAULT, log.map(Some).to_vec());
    world.look_ahead();
    world.pass(SECOND);
    world.commit();
    assert_eq!(world.group.settled_ahead(), 0, "it knows them itself");
    world.restart();
    assert_eq!((world.group.end(), world.group.settled_ahead()), (0, 4));
}

#[test]
fn what_is_out_with_a_consumer_does_not_expire_before_it_comes_back() {
    let short = Meta {
        expires_at_ms: WALL + 1000,
        ..Meta::default()
    };
    let mut world = World::new(GroupConfig::DEFAULT, vec![Some(short); 2]);
    world.attach(1, 2);
    assert_eq!(runs(&world.fill()), [(1, 0, 1, 1)]);
    world.pass(2 * SECOND);
    assert_eq!(world.settle(0, 0, 1, How::Ack), []);
    // One that waits ends at once, not when its wait is over.
    world.settle(1, 1, 1, How::Nack(Some(60 * SECOND)));
    assert_eq!(world.group.stats().waiting, 1);
    world.pass(Duration::ZERO);
    assert_eq!(world.group.stats(), GroupStats::default());
    assert_eq!(world.group.counts().dropped[Reason::Expired as usize], 1);
}

#[test]
fn a_step_ends_a_bounded_number_of_times_to_live() {
    let short = Meta {
        expires_at_ms: WALL + 1000,
        ..Meta::default()
    };
    for (kept, left) in [(false, 500), (true, 1500)] {
        let mut config = GroupConfig::DEFAULT;
        config.dead_letter_expired = kept;
        let mut world = World::new(config, vec![Some(short); 2500]);
        world.look_ahead();
        world.pass(SECOND);
        assert_eq!(world.group.stats().available, 1500);
        world.pass(Duration::ZERO);
        // Those that are kept have to be copied before there are more.
        assert_eq!(world.group.stats().available, left);
        let next = world.group.next_deadline(world.now, world.wall());
        assert_eq!(next, (!kept).then_some(world.now));
    }
}

#[test]
fn one_long_message_does_not_stop_a_full_window() {
    let mut config = GroupConfig::DEFAULT;
    config.max_in_flight = 2;
    let mut world = World::new(config, vec![Some(Meta::default()); 500]);
    world.attach(1, 1);
    world.attach(2, 1);
    let mut work: Vec<_> = runs(&world.fill());
    work.retain(|&(_, base, ..)| base != 0);
    let mut seen = 1;
    while let Some((_, base, last, attempt)) = work.pop() {
        seen += last - base + 1;
        world.settle(base, last, attempt, How::Ack);
        work.extend(runs(&world.fill()));
    }
    assert_eq!(
        seen,
        500,
        "{:?} {:?} {:?}",
        world.group.stats(),
        world.group.end(),
        world.group.wants()
    );
    assert_eq!(world.group.oldest(), 0);
    assert_eq!(world.settle(0, 0, 1, How::Ack), []);
    world.commit();
    assert_eq!(world.group.oldest(), 500);
}

fn keyed(keys: &[u64]) -> Vec<Option<Meta>> {
    keys.iter()
        .map(|&key| {
            Some(Meta {
                key: (key != 0).then_some(key),
                ..Meta::default()
            })
        })
        .collect()
}

#[test]
fn a_key_goes_to_one_consumer_at_a_time_and_back_as_a_whole() {
    let mut config = GroupConfig::DEFAULT;
    config.mode = Mode::KeyShared;
    let mut world = World::new(config, keyed(&[7, 7, 9, 7, 0, 0]));
    world.attach(1, 2);
    assert_eq!(runs(&world.fill()), [(1, 0, 1, 1)]);
    world.attach(2, 10);
    assert_eq!(runs(&world.fill()), [(2, 2, 2, 1), (2, 4, 5, 1)]);
    // The first fails: the second, which came after it, goes back too.
    world.settle(0, 0, 1, How::Nack(Some(SECOND)));
    assert_eq!(world.settle(1, 1, 1, How::Ack), [Range::one(1)]);
    assert_eq!(world.fill(), [], "the key waits");
    world.pass(SECOND);
    let handed = world.fill();
    assert_eq!(runs(&handed), [(2, 0, 1, 2), (2, 3, 3, 1)]);
    assert_eq!((handed[0].deliveries, handed[1].deliveries), (2, 1));
}

#[test]
fn a_standby_takes_over_once_the_locks_of_the_active_consumer_end() {
    let mut config = GroupConfig::DEFAULT;
    config.mode = Mode::Failover;
    let mut world = World::new(config, keyed(&[0; 6]));
    world.attach(1, 3);
    world.attach(2, 10);
    assert_eq!(runs(&world.fill()), [(1, 0, 2, 1)]);
    assert_eq!(world.settle(1, 1, 1, How::AckThrough), []);
    assert_eq!(runs(&world.fill()), [(1, 3, 4, 1)]);
    world.group.detach(1, false);
    assert_eq!(world.fill(), [], "it may still be at work");
    world.pass(30 * SECOND);
    assert_eq!(runs(&world.fill()), [(2, 2, 4, 2), (2, 5, 5, 1)]);
    world.group.detach(2, true);
    world.commit();
    assert_eq!(world.group.stats().available, 4);
}

#[test]
fn exclusive_and_full_subscriptions_refuse_consumers() {
    let mut config = GroupConfig::DEFAULT;
    config.mode = Mode::Exclusive;
    let mut world = World::new(config, Vec::new());
    world.attach(1, 1);
    assert_eq!(world.group.attach(consumer(2, 1)), Err(AttachError::InUse));
    world.group.detach(1, true);
    world.attach(2, 1);

    let mut world = World::plain(0);
    world.config.max_consumers = 1;
    world.group.set_config(world.config.clone());
    world.attach(1, 1);
    let refused = world.group.attach(consumer(2, 1));
    assert_eq!(refused, Err(AttachError::TooMany { max: 1 }));
}

#[test]
fn a_paused_group_hands_out_nothing_and_goes_on_where_it_was() {
    let mut world = World::plain(4);
    world.attach(1, 2);
    world.fill();
    world.config.paused = true;
    world.group.set_config(world.config.clone());
    world.settle(0, 1, 1, How::Ack);
    assert_eq!(world.fill(), []);
    assert_eq!(world.group.wants(), None);
    world.config.paused = false;
    world.group.set_config(world.config.clone());
    assert_eq!(runs(&world.fill()), [(1, 2, 3, 1)]);
}

#[test]
fn a_group_rests_when_too_many_deliveries_fail() {
    let config = GroupConfig {
        pause_at_failures: 50,
        max_deliveries: 0,
        ..GroupConfig::DEFAULT
    };
    let mut world = World::new(config, vec![Some(Meta::default()); 400]);
    world.attach(1, 200);
    world.fill();
    // Giving messages back says nothing of how they fared.
    world.settle(150, 199, 1, How::Release);
    world.settle(0, 49, 1, How::Ack);
    world.settle(50, 98, 1, How::Nack(None));
    assert!(!world.group.is_paused(), "49 of 99");
    world.settle(99, 99, 1, How::Reject(None));
    let end = world.now.saturating_add(60 * SECOND);
    assert_eq!(world.group.rests_until(), Some(end));
    assert!(world.group.is_paused());
    assert_eq!(world.group.wants(), None);
    assert_eq!(world.fill(), []);
    world.config.max_deliveries = 9;
    world.group.set_config(world.config.clone());
    assert_eq!(world.group.rests_until(), Some(end), "that changes nothing");

    // What is out can still be settled, and does not count.
    world.settle(100, 119, 1, How::Ack);
    world.pass(59 * SECOND);
    assert_eq!(world.fill(), []);
    assert_eq!(world.group.rests_until(), Some(end));
    world.pass(SECOND);
    assert!(!world.group.is_paused());
    let given = runs(&world.fill());
    let count = |given: &[(u64, u64, u64, u32)]| -> u64 {
        given.iter().map(|(_, base, last, _)| last - base + 1).sum()
    };
    assert_eq!(count(&given), 10, "a few show how it goes");
    for &(_, base, last, attempt) in &given {
        world.settle(base, last, attempt, How::Ack);
    }
    assert!(count(&runs(&world.fill())) > 10);

    // Locks that run out are failures too.
    world.pass(60 * SECOND);
    world.group.tick(world.now, world.wall());
    assert!(world.group.is_paused());
    world.config.pause_at_failures = 0;
    world.group.set_config(world.config.clone());
    assert!(!world.group.is_paused(), "somebody looked at it");

    // So does whoever pauses it and has it go on.
    world.config.pause_at_failures = 1;
    world.group.set_config(world.config.clone());
    world.fill();
    world.pass(60 * SECOND);
    assert!(world.group.rests_until().is_some());
    world.config.paused = true;
    world.group.set_config(world.config.clone());
    assert_eq!(world.group.rests_until(), None);
}

#[test]
fn bytes_bound_what_a_consumer_holds() {
    let big = Meta {
        size: 100,
        ..Meta::default()
    };
    let mut world = World::new(GroupConfig::DEFAULT, vec![Some(big); 9]);
    world
        .group
        .attach(Consumer {
            bytes: 250,
            ..consumer(1, 10)
        })
        .unwrap();
    assert_eq!(
        runs(&world.fill()),
        [(1, 0, 2, 1)],
        "the last one may pass it"
    );
    world.group.set_capacity(1, 10, 500);
    assert_eq!(runs(&world.fill()), [(1, 3, 4, 1)]);
    world.group.set_capacity(1, 0, 500);
    world.settle(0, 4, 1, How::Ack);
    assert_eq!(world.fill(), []);
}

#[test]
fn what_retention_removes_is_counted() {
    let mut world = World::plain(20);
    world.attach(1, 5);
    world.fill();
    world.settle(0, 0, 1, How::Nack(None));
    world.settle(1, 1, 1, How::Ack);
    world.settle(2, 2, 1, How::Reject(None));
    let removed = world.group.remove_below(10);
    world.commit();
    // 0, 2, 3, 4 and 5 to 9: 1 was done.
    assert_eq!((removed, world.group.oldest()), (9, 10));
    assert_eq!(world.group.counts().dropped, [0, 0, 0, 9, 0]);
    assert_eq!(
        world.settle(3, 4, 1, How::Ack),
        [Range { base: 3, last: 4 }]
    );
    assert_eq!(runs(&world.fill()), [(1, 10, 14, 1)]);
}

#[test]
fn a_purge_drops_what_waits_and_what_is_out() {
    let mut world = World::plain(20);
    world.attach(1, 5);
    world.fill();
    world.settle(0, 0, 1, How::Nack(None));
    world.settle(1, 1, 1, How::Ack);
    world.settle(2, 2, 1, How::Reject(None));
    assert_eq!(world.group.purge_below(0), 0);
    // 0, 2, 3, 4 and 5 to 19.
    assert_eq!(world.group.purge_below(20), 19);
    world.commit();
    assert_eq!(world.group.oldest(), 20);
    assert_eq!(world.group.counts().dropped, [0, 0, 0, 0, 19]);
    assert_eq!(
        world.settle(3, 4, 1, How::Ack),
        [Range { base: 3, last: 4 }]
    );
    assert_eq!(world.fill(), []);
    assert_eq!(world.group.purge_below(20), 0, "once is enough");
}

#[test]
fn messages_the_log_lost_are_counted_and_passed() {
    let mut world = World::plain(20);
    world.attach(1, 5);
    world.fill();
    world.settle(0, 0, 1, How::Nack(None));
    world.settle(1, 1, 1, How::Ack);
    let removed = world.group.remove(Range { base: 1, last: 12 });
    world.commit();
    // 2, 3 and 4 were out, 5 to 12 were still to come, and 1 was done.
    assert_eq!((removed, world.group.oldest()), (11, 0));
    assert_eq!(world.group.counts().dropped, [0, 0, 0, 11, 0]);
    assert_eq!(world.group.remove(Range { base: 1, last: 12 }), 0);
    assert_eq!(world.group.stats().waiting, 1, "0 is before the damage");
    assert_eq!(runs(&world.fill()), [(1, 13, 17, 1)]);
}

/// Without a sync for each write, a power loss can take messages the journal
/// had settled already. New ones get their offsets.
#[test]
fn what_the_journal_knows_past_the_end_of_the_log_is_forgotten() {
    for (end, acked) in [(3, false), (6, false), (6, true)] {
        let mut world = World::plain(8);
        world.attach(1, 8);
        world.fill();
        if acked {
            world.settle(0, 7, 1, How::Ack);
        } else {
            world.settle(6, 7, 1, How::Ack);
        }
        let mut image = world.journal.remove(GROUP).unwrap();
        image.cut(end);
        assert!(image.start() <= end && image.entries().all(|(at, _)| at < end));
        let config = GroupConfig::DEFAULT;
        let mut group = Group::restore(config, image, 2, world.now, world.wall());
        assert!(group.oldest() <= end);
        group.attach(consumer(2, 20)).unwrap();
        for offset in end..8 {
            group.load(offset, Some(&Meta::default()), world.now, WALL);
        }
        let mut handed = Vec::new();
        group.fill(world.now, WALL, &mut handed);
        let new: Vec<_> = runs(&handed);
        assert_eq!(new.last(), Some(&(2, end, 7, 1)), "{end}: {new:?}");
    }
}

#[test]
fn a_settlement_of_what_was_never_given_is_lost() {
    let mut world = World::plain(3);
    world.attach(1, 1);
    world.fill();
    for (base, last, attempt) in [(1, 5, 1), (0, 0, 0), (0, 0, 2), (u64::MAX, u64::MAX, 1)] {
        let refused = world.settle(base, last, attempt, How::Nack(None));
        let count: u64 = refused.iter().map(|range| range.count()).sum();
        assert_eq!(count, last - base + 1, "{base}..={last}");
    }
    assert_eq!(world.group.stats().in_flight, 1);
}

#[test]
fn a_settlement_may_span_more_than_the_group_holds() {
    let mut world = World::plain(6);
    world.attach(1, 6);
    world.fill();
    world.settle(1, 1, 1, How::Ack);
    world.settle(3, 3, 1, How::Release);
    let mut refused = Vec::new();
    let everything = Settlement {
        range: Range {
            base: 0,
            last: u64::MAX,
        },
        attempt: 1,
        how: How::Ack,
    };
    world
        .group
        .settle(&everything, world.now, WALL, &mut refused);
    let last = u64::MAX;
    let expected = [Range::one(1), Range::one(3), Range { base: 6, last }];
    assert_eq!(refused, expected);
    assert_eq!(world.group.counts().acked, 5);
}

#[test]
fn what_was_out_past_the_window_at_a_restart_can_be_settled() {
    let mut config = GroupConfig::DEFAULT;
    config.mode = Mode::KeyShared;
    let mut world = World::new(config, keyed(&[7, 7, 0]));
    world.attach(1, 1);
    world.fill();
    world.attach(2, 1);
    assert_eq!(runs(&world.fill()), [(2, 2, 2, 1)], "1 waits for its key");
    world.restart();
    assert_eq!(world.group.end(), 1, "it looks at 1 again");
    assert_eq!(world.settle(2, 2, 1, How::Ack), []);
    world.commit();
    world.attach(3, 5);
    assert_eq!(runs(&world.fill()), [(3, 0, 0, 2), (3, 1, 1, 1)]);
    assert_eq!(world.group.end(), 3);
}

#[derive(Clone, Debug)]
enum Step {
    Attach(u64, u32),
    Detach(u64, bool),
    Fill,
    LookAhead,
    /// Settles one of the attempts given so far.
    Settle(usize, How),
    Pass(u32),
    Bury,
    Buried,
    Restart,
    Publish(Option<Meta>),
}

fn how() -> impl Strategy<Value = How> {
    prop_oneof![
        6 => Just(How::Ack),
        2 => Just(How::Nack(None)),
        1 => Just(How::Nack(Some(Duration::ZERO))),
        1 => Just(How::Release),
        1 => Just(How::Reject(None)),
        1 => Just(How::Touch(None)),
        1 => Just(How::AckThrough),
    ]
}

fn message() -> impl Strategy<Value = Option<Meta>> {
    let meta =
        (0..4u64, 0..100u32, 0..20i64, 0..40i64).prop_map(|(key, size, deliver, expires)| Meta {
            size,
            key: (key != 0).then_some(key),
            deliver_at_ms: if deliver < 4 {
                WALL + deliver * 7000
            } else {
                0
            },
            expires_at_ms: if expires < 3 {
                WALL + expires * 20_000
            } else {
                0
            },
        });
    prop_oneof![1 => Just(None), 9 => meta.prop_map(Some)]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        2 => (0..4u64, 0..6u32).prop_map(|(id, records)| Step::Attach(id, records)),
        1 => (0..4u64, any::<bool>()).prop_map(|(id, releases)| Step::Detach(id, releases)),
        6 => Just(Step::Fill),
        2 => Just(Step::LookAhead),
        8 => (any::<usize>(), how()).prop_map(|(at, how)| Step::Settle(at, how)),
        2 => (0..40_000u32).prop_map(Step::Pass),
        1 => Just(Step::Bury),
        1 => Just(Step::Buried),
        1 => Just(Step::Restart),
        6 => message().prop_map(Step::Publish),
    ]
}

fn config() -> impl Strategy<Value = GroupConfig> {
    (0..4usize, 0..4u32, 1..6u32, 0..3u32, any::<bool>()).prop_map(
        |(mode, max_deliveries, in_flight, strays, dead_letter)| GroupConfig {
            mode: Mode::ALL[mode],
            max_deliveries,
            max_in_flight: in_flight,
            max_strays: strays * 3,
            dead_letter,
            dead_letter_expired: dead_letter && strays == 0,
            ..GroupConfig::DEFAULT
        },
    )
}

impl World {
    fn run(&mut self, step: Step) {
        match step {
            Step::Attach(id, records) => {
                let attached =
                    self.group.out_with(id) > 0 || self.group.attached_for_tests().contains(&id);
                if !attached {
                    let _ = self.group.attach(consumer(id, records));
                }
            }
            Step::Detach(id, releases) => self.group.detach(id, releases),
            Step::Fill => {
                self.fill();
            }
            Step::LookAhead => self.look_ahead(),
            Step::Settle(at, how) => {
                let given: Vec<(u64, u32)> = self
                    .given
                    .iter()
                    .flat_map(|(&offset, given)| given.iter().map(move |g| (offset, g.0)))
                    .collect();
                if let Some(&(offset, attempt)) = given.get(at % given.len().max(1)) {
                    if how == How::AckThrough {
                        let before = *self.group.counts();
                        if self.settle(offset, offset, attempt, how).is_empty() {
                            // Everything of the lane up to there is done.
                            assert!(self.group.counts().acked > before.acked);
                            for at in 0..=offset {
                                if self.log[usize::try_from(at).unwrap()].is_some()
                                    && !self.dead.contains_key(&at)
                                {
                                    self.acked.insert(at);
                                }
                            }
                        }
                    } else {
                        self.settle(offset, offset, attempt, how);
                    }
                }
            }
            Step::Pass(ms) => self.pass(Duration::from_millis(ms.into())),
            Step::Bury => {
                self.commit();
                self.bury();
            }
            Step::Buried => self.buried(),
            Step::Restart => {
                // What was not written never left the group: the acks it
                // counted were not answered.
                self.commit();
                self.restart();
            }
            Step::Publish(meta) => self.log.push(meta),
        }
        self.group.check();
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(if cfg!(miri) { 4 } else { 512 }))]

    /// Whatever consumers do and whenever the node restarts, no message is
    /// refused, acked twice, given out of order or too often, and the journal
    /// says what the group knows. At the end every message is accounted for.
    #[test]
    fn nothing_is_lost(
        config in config(),
        steps in proptest::collection::vec(step(), 1..if cfg!(miri) { 40 } else { 300 }),
    ) {
        let mut world = World::new(config, Vec::new());
        for step in steps {
            world.run(step);
        }
        // Everybody leaves, and one consumer does the rest.
        for id in 0..4 {
            world.group.detach(id, false);
        }
        world.attach(99, 3);
        for _ in 0..1000 {
            world.fill();
            world.bury();
            world.buried();
            let held: Vec<(u64, u32)> = world
                .given
                .iter()
                .filter_map(|(&at, given)| given.last().map(|g| (at, g.0)))
                .collect();
            for (offset, attempt) in held {
                if !world.acked.contains(&offset) {
                    world.settle(offset, offset, attempt, How::Ack);
                }
            }
            world.commit();
            if world.group.oldest() == world.log.len() as u64 {
                break;
            }
            world.pass(60 * SECOND);
        }
        prop_assert_eq!(world.group.oldest(), world.log.len() as u64);
        prop_assert_eq!(world.group.stats(), GroupStats::default());
        let dropped: u64 = world.group.counts().dropped.iter().sum();
        for (offset, meta) in world.log.iter().enumerate() {
            let offset = offset as u64;
            let Some(meta) = meta else { continue };
            let dead = world.dead.contains_key(&offset);
            prop_assert!(
                world.acked.contains(&offset)
                    || dead
                    || meta.expires_at_ms != 0
                    || !world.config.dead_letter,
                "{offset} is lost, with {dropped} dropped"
            );
        }
    }

    /// Any change reads back as it was written.
    #[test]
    fn changes_round_trip(
        changes in proptest::collection::vec(change(), 1..40),
    ) {
        let mut value = Vec::new();
        let mut writer = Writer::new(&mut value);
        writer.group(GROUP);
        for change in &changes {
            writer.change(change);
        }
        prop_assert_eq!(journal::read_for_tests(&value).unwrap(), changes);
    }

    /// Arbitrary bytes are refused or read, never more.
    #[test]
    fn a_damaged_record_is_an_error(bytes in proptest::collection::vec(any::<u8>(), 0..60)) {
        let mut images = Images::default();
        let _ = images.replay(&bytes);
    }
}

fn range() -> impl Strategy<Value = Range> {
    (any::<u64>(), 0..5000u64).prop_map(|(base, more)| Range {
        base,
        last: base.saturating_add(more),
    })
}

fn change() -> impl Strategy<Value = Change> {
    let reason = || (0..Reason::ALL.len()).prop_map(|at| Reason::ALL[at]);
    let text = || proptest::option::of("[a-zé]{0,20}".prop_map(String::into_boxed_str));
    prop_oneof![
        any::<u64>().prop_map(|start| Change::Create { start }),
        Just(Change::Delete),
        range().prop_map(Change::Acquire),
        range().prop_map(Change::Ack),
        any::<u64>().prop_map(Change::Start),
        (range(), any::<bool>(), 0..i64::MAX).prop_map(|(range, uncounted, due_ms)| {
            Change::PutBack {
                range,
                uncounted,
                due_ms,
            }
        }),
        (range(), reason(), text()).prop_map(|(range, reason, text)| Change::Bury {
            range,
            reason,
            text,
        }),
        (range(), reason()).prop_map(|(range, reason)| Change::Drop { range, reason }),
        (any::<u64>(), any::<u64>(), 0..i64::MAX).prop_map(|(offset, key, expires_ms)| {
            Change::About {
                offset,
                key,
                expires_ms,
            }
        }),
        (
            range(),
            any::<u32>(),
            0..i64::MAX,
            any::<u64>(),
            reason(),
            text()
        )
            .prop_map(
                |(range, attempt, due_ms, key, reason, text)| Change::Message {
                    range,
                    entry: Entry {
                        record: Record {
                            state: State::Dying,
                            attempt,
                            returned: attempt / 2,
                        },
                        due_ms,
                        key,
                        expires_ms: due_ms / 3,
                        reason: Some(reason),
                        text,
                    },
                }
            ),
        any::<u64>().prop_map(Change::Committed),
        any::<u64>().prop_map(Change::Owner),
        any::<u64>().prop_map(Change::Reserved),
        (0..i64::MAX).prop_map(Change::Idle),
    ]
}
