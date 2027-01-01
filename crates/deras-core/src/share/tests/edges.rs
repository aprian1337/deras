// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn with(change: impl FnOnce(&mut GroupConfig)) -> GroupConfig {
    let mut config = GroupConfig::DEFAULT;
    change(&mut config);
    config
}

/// Tells the group of messages without reading on for it.
fn load(world: &mut World, offsets: core::ops::Range<u64>) {
    let wall = world.wall();
    for offset in offsets {
        let meta = world.log[usize::try_from(offset).unwrap()];
        world.group.load(offset, meta.as_ref(), world.now, wall);
        world.group.check();
    }
}

/// What has to be written now.
fn changes(world: &mut World) -> Vec<Change> {
    let mut value = Vec::new();
    let mut writer = Writer::new(&mut value);
    writer.group(GROUP);
    world.group.write_changes(&mut writer);
    world.journal.replay(&value).unwrap();
    journal::read_for_tests(&value).unwrap()
}

#[test]
fn an_even_share_goes_to_each_consumer_and_no_more() {
    let mut world = World::plain(40);
    world.attach(1, 100);
    world.attach(2, 100);
    load(&mut world, 0..40);
    let handed = world.fill();
    assert_eq!(handed[0].range, Range { base: 0, last: 19 });
    assert_eq!(handed[1].consumer, 2);
    assert_eq!(world.group.consumers(), 2);
    let counts = *world.group.counts();
    assert_eq!((counts.delivered, counts.redelivered), (40, 0));
    world.settle(0, 0, 1, How::Release);
    world.settle(1, 1, 1, How::Release);
    world.fill();
    let counts = *world.group.counts();
    assert_eq!((counts.delivered, counts.redelivered), (42, 2));
}

#[test]
fn a_few_messages_stay_together() {
    let fill = |world: &mut World| {
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        runs(&handed)
    };
    let mut world = World::plain(30);
    world.attach(1, 100);
    world.attach(2, 100);
    assert_eq!(world.group.room_left(), 200);
    load(&mut world, 0..12);
    assert_eq!(fill(&mut world), [(1, 0, 7, 1), (2, 8, 11, 1)]);
    assert_eq!(world.group.room_left(), 188);

    // As many as half of what a consumer may hold are out, and each of the
    // others waits for whoever is free first.
    let mut world = World::plain(30);
    world.attach(1, 6);
    world.attach(2, 6);
    load(&mut world, 0..5);
    assert_eq!(fill(&mut world), [(1, 0, 2, 1), (2, 3, 4, 1)]);
    load(&mut world, 5..8);
    assert_eq!(fill(&mut world), [(1, 5, 5, 1), (2, 6, 6, 1), (1, 7, 7, 1)]);
    assert_eq!(world.group.room_left(), 4);
}

#[test]
fn no_more_are_out_than_the_limit_allows() {
    let mut world = World::new(with(|c| c.max_in_flight = 1), keyed(&[0; 4]));
    world.attach(1, 10);
    load(&mut world, 0..1);
    let mut handed = Vec::new();
    world.group.fill(world.now, WALL, &mut handed);
    // One more could take some, and none may go out.
    world.attach(2, 10);
    assert_eq!(world.group.wants(), None);
    load(&mut world, 1..3);
    world.group.fill(world.now, WALL, &mut handed);
    assert_eq!(runs(&handed), [(1, 0, 0, 1)]);
    let mut world = World::new(with(|c| c.max_in_flight = 1), keyed(&[0; 4]));
    world.attach(1, 10);
    load(&mut world, 0..3);
    assert_eq!(runs(&world.fill()), [(1, 0, 0, 1)]);
}

#[test]
fn messages_that_go_out_together_share_a_lock() {
    let mut world = World::plain(6);
    world.attach(1, 2);
    world.attach(2, 1);
    load(&mut world, 0..6);
    world.fill();
    assert_eq!(world.group.locks_for_tests(), [(0, 1), (2, 2)]);

    // A gap ends one.
    let mut log = keyed(&[0; 4]);
    log[1] = None;
    let mut world = World::new(GroupConfig::DEFAULT, log);
    world.attach(1, 10);
    load(&mut world, 0..4);
    world.fill();
    assert_eq!(world.group.locks_for_tests(), [(0, 0), (2, 3)]);
}

#[test]
fn locks_that_are_over_are_forgotten_once_they_are_many() {
    let mut world = World::plain(3);
    world.attach(1, 3);
    load(&mut world, 0..3);
    world.fill();
    for _ in 0..69 {
        world.now = world.now.saturating_add(Duration::from_millis(1));
        assert_eq!(world.settle(0, 0, 1, How::Touch(None)), []);
    }
    // 64 and two for each message that is out.
    assert_eq!(world.group.locks_for_tests().len(), 70);
    world.now = world.now.saturating_add(Duration::from_millis(1));
    world.settle(0, 0, 1, How::Touch(None));
    assert_eq!(world.group.locks_for_tests(), [(0, 2), (0, 0)]);
}

#[test]
fn a_group_asks_for_more_only_if_somebody_can_take_it() {
    let mut world = World::plain(8);
    assert_eq!(world.group.wants(), None, "nobody is there");
    world.attach(1, 1);
    assert_eq!(world.group.wants(), Some(0));
    world.group.set_config(with(|c| c.paused = true));
    assert_eq!(world.group.wants(), None, "it is paused");
    world.group.set_config(GroupConfig::DEFAULT);
    load(&mut world, 0..1);
    assert_eq!(world.group.wants(), None, "one is ready");
    world.fill();
    assert_eq!(world.group.wants(), None, "the consumer is full");

    let mut world = World::new(with(|c| c.mode = Mode::Failover), keyed(&[0; 4]));
    world.attach(1, 1);
    world.attach(2, 1);
    load(&mut world, 0..1);
    let mut handed = Vec::new();
    world.group.fill(world.now, WALL, &mut handed);
    assert_eq!(runs(&handed), [(1, 0, 0, 1)]);
    assert_eq!(world.group.wants(), None, "a standby takes nothing");

    let mut world = World::new(with(|c| c.mode = Mode::KeyShared), keyed(&[7, 0, 0]));
    world.attach(1, 1);
    load(&mut world, 0..1);
    assert_eq!(world.group.wants(), None, "a lane has something to give");
}

#[test]
fn a_group_asks_for_nothing_for_a_consumer_that_waits_for_its_turn_and_got_full() {
    // It had room when it got in line, and says that it has none now.
    let mut world = World::plain(8);
    world.attach(1, 1);
    world.group.set_capacity(1, 0, u64::MAX);
    assert_eq!(world.group.wants(), None);

    // What is there is for the second consumer: the first has no use for more.
    let mut world = World::new(with(|c| c.mode = Mode::KeyShared), keyed(&[7, 7, 7]));
    world.attach(2, 1);
    load(&mut world, 0..1);
    let mut handed = Vec::new();
    world.group.fill(world.now, WALL, &mut handed);
    assert_eq!(runs(&handed), [(2, 0, 0, 1)]);
    world.group.set_capacity(2, 2, u64::MAX);
    world.attach(1, 1);
    world.group.set_capacity(1, 0, u64::MAX);
    load(&mut world, 1..2);
    assert_eq!(world.group.wants(), None);
}

/// Has consumer 1, alone so far, ack 4 turns of 8 messages at once.
fn quick(count: usize, records: u32) -> (World, u64) {
    let mut world = World::plain(count);
    world.attach(1, records);
    for turn in 0..4 {
        let base = turn * 8;
        load(&mut world, base..base + 8);
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        assert_eq!(runs(&handed), [(1, base, base + 7, 1)]);
        for offset in base..base + 8 {
            world.give(offset, &handed[0]);
        }
        world.pass(MS);
        assert_eq!(world.settle(base, base + 7, 1, How::Ack), []);
    }
    (world, 32)
}

#[test]
fn a_consumer_that_is_quick_gets_larger_pieces() {
    let (mut world, base) = quick(100, 24);
    world.attach(2, 24);
    load(&mut world, base..base + 24);
    let mut handed = Vec::new();
    world.group.fill(world.now, WALL, &mut handed);
    handed.sort_by_key(|run| run.consumer);
    let counts: Vec<_> = handed.iter().map(|run| run.range.count()).collect();
    assert_eq!(counts.iter().sum::<u64>(), 24);
    let first: u64 = handed
        .iter()
        .filter(|run| run.consumer == 1)
        .map(|run| run.range.count())
        .sum();
    assert!(first >= 16, "{handed:?}");
}

#[test]
fn a_quick_consumer_waits_until_it_has_room_for_a_piece_but_not_for_long() {
    let fill = |world: &mut World| {
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        for run in &handed {
            for offset in run.range.base..=run.range.last {
                world.give(offset, run);
            }
        }
        runs(&handed)
    };
    let (mut world, base) = quick(100, 16);
    load(&mut world, base..base + 50);
    assert_eq!(fill(&mut world), [(1, 32, 47, 1)]);
    world.settle(32, 38, 1, How::Ack);
    assert_eq!(fill(&mut world), [], "7 of 16 are little");
    assert!(!world.group.is_full(1));
    let review = world.now.saturating_add(50 * MS);
    assert_eq!(
        world.group.next_deadline(world.now, world.wall()),
        Some(review)
    );
    world.settle(39, 39, 1, How::Ack);
    assert_eq!(fill(&mut world), [(1, 48, 55, 1)]);
    // The others take long: it gets what it has room for, as all do.
    world.settle(40, 40, 1, How::Ack);
    assert_eq!(fill(&mut world), []);
    world.pass(49 * MS);
    assert_eq!(fill(&mut world), []);
    world.pass(MS);
    assert_eq!(fill(&mut world), [(1, 56, 56, 1)]);
    world.settle(41, 41, 1, How::Ack);
    assert_eq!(fill(&mut world), [(1, 57, 57, 1)]);
    // Nobody waits for one that left.
    let (mut world, base) = quick(100, 16);
    load(&mut world, base..base + 50);
    fill(&mut world);
    world.settle(32, 32, 1, How::Ack);
    world.group.detach(1, false);
    world.pass(50 * MS);
    assert_eq!(fill(&mut world), []);
}

/// Each waits for as long as its own messages are away.
#[test]
fn one_that_takes_long_does_not_end_the_wait_of_another() {
    let fill = |world: &mut World| {
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        for run in &handed {
            for offset in run.range.base..=run.range.last {
                world.give(offset, run);
            }
        }
        runs(&handed)
    };
    let (mut world, base) = quick(200, 16);
    load(&mut world, base..base + 16);
    assert_eq!(fill(&mut world), [(1, 32, 47, 1)]);
    let began = world.now;
    // The other one shows that it is quick while the first is full.
    world.attach(2, 16);
    for turn in 0..4 {
        let base = 48 + turn * 8;
        load(&mut world, base..base + 8);
        assert_eq!(fill(&mut world), [(2, base, base + 7, 1)]);
        world.pass(MS);
        world.settle(base, base + 7, 1, How::Ack);
    }
    load(&mut world, 80..150);
    assert_eq!(fill(&mut world), [(2, 80, 95, 1)]);
    world.settle(32, 38, 1, How::Ack);
    world.settle(80, 86, 1, How::Ack);
    assert_eq!(fill(&mut world), []);
    // The node looks a moment late.
    world.now = began.saturating_add(50 * MS + MS / 2);
    world.group.tick(world.now, world.wall());
    assert_eq!(fill(&mut world), [(1, 96, 102, 1)]);
    world.now = began.saturating_add(54 * MS);
    world.group.tick(world.now, world.wall());
    assert_eq!(fill(&mut world), [(2, 103, 109, 1)]);
}

#[test]
fn a_message_that_fails_ends_the_larger_pieces() {
    for how in [How::Nack(None), How::Release, How::Reject(None)] {
        let (mut world, base) = quick(100, 24);
        load(&mut world, base..base + 1);
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        world.give(base, &handed[0]);
        world.settle(base, base, 1, how);
        world.attach(2, 24);
        world.attach(3, 24);
        load(&mut world, base + 1..base + 25);
        handed.clear();
        world.group.fill(world.now, WALL, &mut handed);
        let mut counts: Vec<_> = handed
            .iter()
            .map(|run| (run.consumer, run.range.count()))
            .collect();
        counts.sort_unstable();
        counts.dedup_by_key(|(id, _)| *id);
        assert!(counts.iter().all(|&(_, count)| count <= 9), "{counts:?}");
    }
}

#[test]
fn nothing_is_read_past_a_front_that_waits() {
    let mut world = World::new(with(|c| c.mode = Mode::Exclusive), keyed(&[0; 4]));
    world.attach(1, 1);
    load(&mut world, 0..1);
    let mut handed = Vec::new();
    world.group.fill(world.now, WALL, &mut handed);
    assert_eq!(runs(&handed), [(1, 0, 0, 1)]);
    world.settle(0, 0, 1, How::Nack(Some(SECOND)));
    assert_eq!(world.group.wants(), None);
}

#[test]
fn what_the_window_leaves_behind_is_counted() {
    let config = with(|c| (c.max_in_flight, c.max_strays) = (2, 10));
    let mut world = World::new(config, keyed(&[0; 12]));
    world.attach(1, 2);
    for offset in 0..12 {
        load(&mut world, offset..offset + 1);
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        world.give(offset, &handed[0]);
        if offset > 0 {
            world.settle(offset, offset, 1, How::Ack);
        }
    }
    assert_eq!(world.group.strays(), 1);
    world.settle(0, 0, 1, How::Ack);
    assert_eq!(world.group.strays(), 0);
}

#[test]
fn a_full_window_without_room_for_strays_is_read_no_further() {
    let config = with(|c| (c.max_in_flight, c.max_strays) = (2, 0));
    let mut world = World::new(config, keyed(&[0; 12]));
    world.attach(1, 2);
    // The first takes long, and the ones after it are done.
    for offset in 0..6 {
        assert_eq!(world.group.wants(), Some(offset));
        assert!(world.group.takes_more(0));
        load(&mut world, offset..offset + 1);
        let mut handed = Vec::new();
        world.group.fill(world.now, WALL, &mut handed);
        assert_eq!(runs(&handed), [(1, offset, offset, 1)]);
        world.give(offset, &handed[0]);
        if offset > 0 {
            world.settle(offset, offset, 1, How::Ack);
        }
    }
    assert_eq!(world.group.end(), 6);
    assert_eq!(world.group.wants(), None);
    assert!(!world.group.takes_more(10), "it is as long as it gets");
    world.settle(0, 0, 1, How::Ack);
    assert_eq!(world.group.wants(), Some(6));
}

#[test]
fn the_front_makes_way_once_the_window_is_too_long() {
    for mode in [Mode::Shared, Mode::KeyShared] {
        let config = with(|c| (c.mode, c.max_in_flight) = (mode, 2));
        let mut world = World::new(config, keyed(&[0; 7]));
        load(&mut world, 0..6);
        assert!(!world.group.has_changes(), "it holds that many");
        load(&mut world, 6..7);
        assert!(world.group.has_changes());
        let first = Change::PutBack {
            range: Range::one(0),
            uncounted: false,
            due_ms: 0,
        };
        assert_eq!(changes(&mut world), [first, Change::Start(1)]);
        world.commit();
        // It is still the next to go out.
        world.attach(1, 1);
        assert_eq!(runs(&world.fill()), [(1, 0, 0, 1)]);
    }
}

#[test]
fn an_offset_is_told_once_and_a_gap_is_passed() {
    let mut world = World::plain(6);
    load(&mut world, 0..1);
    load(&mut world, 3..4);
    assert_eq!((world.group.end(), world.group.stats().available), (4, 2));
    load(&mut world, 3..4);
    load(&mut world, 1..2);
    assert_eq!((world.group.end(), world.group.stats().available), (4, 2));
}

#[test]
fn a_message_that_is_due_now_goes_out_now() {
    let meta = |ms| {
        Some(Meta {
            deliver_at_ms: WALL + ms,
            ..Meta::default()
        })
    };
    let mut world = World::new(GroupConfig::DEFAULT, vec![meta(0), meta(1)]);
    world.attach(1, 10);
    assert_eq!(runs(&world.fill()), [(1, 0, 0, 1)]);
    assert_eq!(world.group.stats().waiting, 1);
}

#[test]
fn messages_without_a_key_have_nothing_to_do_with_each_other() {
    let config = with(|c| c.mode = Mode::KeyShared);
    // A key that is the offset of a message without one.
    let mut world = World::new(config, keyed(&[0, 0, 0, 2]));
    for id in 1..=4 {
        world.attach(id, 1);
    }
    let mut handed = runs(&world.fill());
    // Whose turn is first is drawn.
    for run in &mut handed {
        run.0 = 0;
    }
    assert_eq!(
        handed,
        [(0, 0, 0, 1), (0, 1, 1, 1), (0, 2, 2, 1), (0, 3, 3, 1)]
    );
}

/// The partitions of a stream do not all give their next message to the same
/// consumer.
#[test]
fn groups_begin_with_different_consumers() {
    let first = |seed| {
        let mut group = Group::new(GroupConfig::DEFAULT, 0, seed);
        for id in 0..8 {
            let consumer = Consumer {
                id,
                records: 1,
                bytes: u64::MAX,
                lock: GroupConfig::DEFAULT.lock_min,
            };
            group.attach(consumer).unwrap();
        }
        let meta = Meta {
            size: 1,
            key: None,
            deliver_at_ms: 0,
            expires_at_ms: 0,
        };
        for offset in 0..8 {
            group.load(offset, Some(&meta), Instant::ZERO, 0);
        }
        let mut handed = Vec::new();
        group.fill(Instant::ZERO, 0, &mut handed);
        let everybody: BTreeSet<_> = handed.iter().map(|run| run.consumer).collect();
        assert_eq!(everybody.len(), 8, "each has its turn");
        handed[0].consumer
    };
    let firsts: BTreeSet<_> = (0..16).map(first).collect();
    assert!(firsts.len() > 4, "{firsts:?}");
}

#[test]
fn a_consumer_that_leaves_gives_back_only_its_own() {
    let mut world = World::plain(2);
    world.attach(1, 1);
    world.attach(2, 1);
    load(&mut world, 0..2);
    world.fill();
    world.group.detach(1, true);
    world.group.check();
    assert!(!world.group.is_out(0, 1));
    assert!(world.group.is_out(1, 1));
}

#[test]
fn seats_are_used_again() {
    let mut world = World::plain(1);
    for id in 0..5 {
        world.attach(id, 1);
        world.fill();
        world.group.detach(id, true);
        world.fill();
        world.group.check();
    }
    world.attach(9, 1);
    world.group.set_capacity(9, 2, u64::MAX);
    world.group.set_capacity(9, 3, u64::MAX);
    world.group.check();
}

#[test]
fn without_dead_letters_a_restart_keeps_what_can_still_be_delivered() {
    let config = with(|c| c.dead_letter = false);
    let mut world = World::new(config, keyed(&[0; 3]));
    world.attach(1, 3);
    world.fill();
    world.settle(0, 0, 1, How::Nack(Some(SECOND)));
    world.settle(1, 1, 1, How::Release);
    world.commit();
    world.restart();
    let stats = world.group.stats();
    assert_eq!((stats.available, stats.waiting), (2, 1));
    assert_eq!(world.group.counts().dropped, [0; 5]);
}

#[test]
fn a_change_is_seen_whether_or_not_the_start_moves() {
    let mut world = World::new(GroupConfig::DEFAULT, vec![None, Some(Meta::default())]);
    assert!(!world.group.has_changes());
    load(&mut world, 0..1);
    assert!(world.group.has_changes(), "the start moved");
    assert_eq!(changes(&mut world), [Change::Start(1)]);
    world.attach(1, 1);
    world.fill();
    assert!(!world.group.has_changes());
    world.settle(1, 1, 1, How::Release);
    assert!(world.group.has_changes(), "one went back");
}

#[test]
fn what_a_restart_has_to_know_is_written_once() {
    let config = with(|c| c.mode = Mode::KeyShared);
    let mut world = World::new(config, keyed(&[7]));
    world.attach(1, 1);
    load(&mut world, 0..1);
    let wall = world.wall();
    world.group.fill(world.now, wall, &mut Vec::new());
    let about = Change::About {
        offset: 0,
        key: 7,
        expires_ms: 0,
    };
    let out = Change::Acquire(Range::one(0));
    assert_eq!(changes(&mut world), [about, out.clone(), Change::Start(1)]);
    world.settle(0, 0, 1, How::Release);
    world.group.fill(world.now, wall, &mut Vec::new());
    let back = Change::PutBack {
        range: Range::one(0),
        uncounted: true,
        due_ms: 0,
    };
    assert_eq!(changes(&mut world), [back, out]);
}

#[test]
fn a_range_with_messages_out_of_the_window_is_settled_as_a_whole() {
    let mut world = World::plain(2);
    world.attach(1, 2);
    world.fill();
    // Both come a second time, and only the second had to wait.
    world.settle(1, 1, 1, How::Nack(Some(SECOND)));
    world.settle(0, 0, 1, How::Nack(Some(Duration::ZERO)));
    world.pass(SECOND);
    assert_eq!(runs(&world.fill()), [(1, 0, 1, 2)]);
    assert_eq!(world.settle(0, 1, 2, How::Ack), []);
}

#[test]
fn a_message_of_a_lane_can_be_acked_after_its_lock_until_an_earlier_one_goes_back() {
    let config = with(|c| c.mode = Mode::KeyShared);
    let mut world = World::new(config, keyed(&[7, 7, 9]));
    world.attach(1, 3);
    world.fill();
    world.settle(0, 0, 1, How::Touch(Some(60 * SECOND)));
    world.group.detach(1, false);
    world.pass(30 * SECOND);
    assert_eq!(world.group.stats().in_flight, 1);
    assert_eq!(world.settle(2, 2, 1, How::Ack), [], "alone in its lane");
    world.settle(0, 0, 1, How::Nack(Some(SECOND)));
    assert_eq!(world.settle(1, 1, 1, How::Ack), [Range::one(1)]);
}

#[test]
fn the_jitter_is_that_of_splitmix64() {
    let mut group = Group::new(GroupConfig::DEFAULT, 0, 1_234_567);
    let drawn = [(); 3].map(|()| group.draw_for_tests());
    assert_eq!(
        drawn,
        [
            6_457_827_717_110_365_317,
            3_203_168_211_198_807_973,
            9_817_491_932_198_370_423
        ]
    );
}

#[test]
fn changes_of_the_same_kind_join_and_others_do_not() {
    let range = |base| Range::one(base);
    let entry = |attempt| Entry {
        record: Record {
            attempt,
            ..Record::NEW
        },
        ..Entry::default()
    };
    let put = |base, uncounted, due_ms| Change::PutBack {
        range: range(base),
        uncounted,
        due_ms,
    };
    let bury = |base, reason, text: Option<&str>| Change::Bury {
        range: range(base),
        reason,
        text: text.map(Into::into),
    };
    let drops = |base, reason| Change::Drop {
        range: range(base),
        reason,
    };
    let message = |base, attempt| Change::Message {
        range: range(base),
        entry: entry(attempt),
    };
    // Each, what continues it, and what is next to it and differs.
    let cases = [
        (
            Change::Acquire(range(4)),
            Change::Acquire(range(5)),
            vec![Change::Ack(range(5)), Change::Acquire(range(6))],
        ),
        (
            Change::Ack(range(4)),
            Change::Ack(range(5)),
            vec![Change::Acquire(range(5)), Change::Ack(range(4))],
        ),
        (
            put(4, true, 9),
            put(5, true, 9),
            vec![put(5, false, 9), put(5, true, 8)],
        ),
        (
            bury(4, Reason::Rejected, Some("no")),
            bury(5, Reason::Rejected, Some("no")),
            vec![
                bury(5, Reason::Expired, Some("no")),
                bury(5, Reason::Rejected, None),
            ],
        ),
        (
            drops(4, Reason::Expired),
            drops(5, Reason::Expired),
            vec![drops(5, Reason::Removed)],
        ),
        (message(4, 1), message(5, 1), vec![message(5, 2)]),
    ];
    for (first, next, others) in cases {
        for other in others {
            let mut change = first.clone();
            assert!(!change.absorb(&other), "{first:?} took {other:?}");
            assert_eq!(change, first);
        }
        let mut change = first.clone();
        assert!(change.absorb(&next), "{first:?} left {next:?}");
        assert_ne!(change, first);
    }
}

#[test]
fn reasons_have_the_names_that_dead_letters_carry() {
    let names = Reason::ALL.map(Reason::as_str);
    assert_eq!(
        names,
        ["rejected", "max_deliveries", "expired", "removed", "purged"]
    );
}

#[test]
fn numbers_read_up_to_the_largest_and_no_further() {
    let start = |bytes: &[u8]| {
        let mut value = Vec::new();
        Writer::new(&mut value).group(GROUP);
        value.push(9);
        value.extend_from_slice(bytes);
        journal::read_for_tests(&value)
    };
    let mut bytes = [0xff; 10];
    bytes[9] = 1;
    assert_eq!(start(&bytes), Ok(vec![Change::Start(u64::MAX)]));
    bytes[9] = 0;
    assert_eq!(start(&bytes), Ok(vec![Change::Start(u64::MAX >> 1)]));
    bytes[9] = 2;
    assert!(start(&bytes).is_err());
}

#[test]
fn a_snapshot_comes_first_in_its_record() {
    let mut value = Vec::new();
    let mut writer = Writer::new(&mut value);
    writer.group(GROUP);
    writer.change(&Change::Create { start: 4 });
    let mut images = Images::default();
    images.replay(&value).unwrap();
    assert!(images.groups().eq([GROUP]));
    assert!(!Images::is_snapshot(&value));
    assert!(!Images::is_snapshot(&[]));
    Writer::new(&mut value).snapshot();
    let error = Images::default().replay(&value).unwrap_err();
    assert_eq!(error.what, "a snapshot starts in the middle");
}

#[test]
fn a_message_known_only_by_name_is_available() {
    let mut images = Images::default();
    images.apply(GROUP, &Change::Create { start: 4 }).unwrap();
    let about = Change::About {
        offset: 6,
        key: 3,
        expires_ms: 9,
    };
    images.apply(GROUP, &about).unwrap();
    let entry = Entry {
        record: Record::NEW,
        key: 3,
        expires_ms: 9,
        ..Entry::default()
    };
    let image = images.get(GROUP).unwrap();
    assert!(image.entries().eq([(6, &entry)]));
    images.apply(GROUP, &Change::Start(5)).unwrap();
    images.apply(GROUP, &Change::Start(5)).unwrap();
    assert!(images.apply(GROUP, &Change::Start(4)).is_err());
}

#[test]
#[cfg_attr(miri, ignore = "a million messages take too long")]
fn a_group_holds_a_million_messages_and_no_more() {
    let mut images = Images::default();
    images.apply(GROUP, &Change::Create { start: 0 }).unwrap();
    let to = |last| Range { base: 0, last };
    let most = (1 << 20) - 1;
    let message = |range| Change::Message {
        range,
        entry: Entry {
            record: Record::NEW,
            ..Entry::default()
        },
    };
    assert!(images.apply(GROUP, &message(to(most + 1))).is_err());
    assert!(images.apply(GROUP, &Change::Acquire(to(most + 1))).is_err());
    images.apply(GROUP, &message(to(most))).unwrap();
    images.apply(GROUP, &Change::Acquire(to(most))).unwrap();
    let one_more = Change::Acquire(Range::one(most + 1));
    assert!(images.apply(GROUP, &one_more).is_err());
}

#[test]
fn bytes_end_a_turn_as_soon_as_they_are_used_up() {
    let meta = Meta {
        size: 10,
        ..Meta::default()
    };
    let mut world = World::new(GroupConfig::DEFAULT, vec![Some(meta); 4]);
    let consumer = Consumer {
        bytes: 15,
        ..consumer(1, 10)
    };
    world.group.attach(consumer).unwrap();
    load(&mut world, 0..4);
    // The second passes the limit and still goes.
    assert_eq!(runs(&world.fill()), [(1, 0, 1, 1)]);
}
