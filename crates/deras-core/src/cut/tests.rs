// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The cut against a model that remembers every record.

use std::collections::BTreeSet;

use deras_io::{Rng, SeededRng};

use super::tally::MAX_BYTES;
use super::*;

fn subject(name: &str) -> Subject<'_> {
    Subject::new(name).unwrap()
}

fn limits(messages: u64, bytes: u64, overflow: Overflow, rules: &str) -> Limits {
    Limits {
        messages: NonZeroU64::new(messages),
        bytes: NonZeroU64::new(bytes),
        overflow,
        rules: rules.parse().unwrap(),
        index: false,
    }
}

/// One batch, whose records are of 100 bytes each.
fn write(cut: &mut Cut, wall_ms: i64, names: &[&str]) {
    let base = cut.next();
    let count = names.len() as u64;
    cut.append(base, count, 100 * count);
    if cut.limits().reads_subjects() {
        for (offset, name) in (base..).zip(names) {
            cut.record(subject(name), offset, wall_ms, 100);
        }
    }
    cut.trim(None);
}

fn write_each(cut: &mut Cut, names: &[&str]) {
    for name in names {
        write(cut, 0, &[name]);
    }
}

/// The offsets below `next` that are there, if they were written with
/// `names`.
fn there(cut: &Cut, names: &[&str]) -> Vec<u64> {
    let offsets = (0..).zip(names);
    let there = offsets.filter(|(offset, name)| cut.has(subject(name), *offset));
    there.map(|(offset, _)| offset).collect()
}

#[test]
fn the_oldest_make_way_for_the_newest() {
    let mut cut = Cut::new(limits(3, 0, Overflow::DropOldest, ""), 0);
    write_each(&mut cut, &["a"; 10]);
    assert_eq!((cut.start(), cut.messages(), cut.bytes()), (7, 3, 300));
    assert_eq!(cut.removed().overflow, 7);
    // A batch that is within the limit alone takes the place of several.
    assert_eq!(cut.admit((3, 300), (0, 0), None), Ok(()));
    write(&mut cut, 0, &["a"; 3]);
    assert_eq!((cut.start(), cut.messages()), (10, 3));
    let limit = 3;
    let of = "messages";
    let too_large = Err(Full::TooLarge { limit, of });
    assert_eq!(cut.admit((4, 400), (0, 0), None), too_large);

    let mut cut = Cut::new(limits(0, 1000, Overflow::DropOldest, ""), 0);
    write_each(&mut cut, &["a"; 25]);
    assert_eq!((cut.start(), cut.bytes()), (15, 1000));
}

#[test]
fn what_waits_to_be_written_takes_room_too() {
    let cut = Cut::new(limits(3, 0, Overflow::RejectPublish, ""), 0);
    assert_eq!(cut.admit((2, 200), (1, 100), None), Ok(()));
    let (has, limit, of) = (2, 3, "messages");
    let no_room = Err(Full::NoRoom { has, limit, of });
    assert_eq!(cut.admit((2, 200), (2, 200), None), no_room);
    // The newest take the place of what is not even written.
    let cut = Cut::new(limits(3, 0, Overflow::DropOldest, ""), 0);
    assert_eq!(cut.admit((2, 200), (2, 200), None), Ok(()));
}

#[test]
fn what_somebody_needs_does_not_make_way() {
    let mut cut = Cut::new(limits(3, 0, Overflow::DropOldest, ""), 0);
    write_each(&mut cut, &["a"; 3]);
    let (has, limit, of) = (3, 3, "messages");
    let no_room = Err(Full::NoRoom { has, limit, of });
    assert_eq!(cut.admit((2, 200), (0, 0), Some(1)), no_room);
    assert_eq!(cut.admit((2, 200), (0, 0), Some(2)), Ok(()));
    assert_eq!(cut.admit((3, 300), (0, 0), Some(2)), no_room);
    // Under a new limit it stays as well.
    cut.follow(limits(1, 0, Overflow::DropOldest, ""));
    (0..3).for_each(|offset| cut.append(offset, 1, 100));
    cut.trim(Some(1));
    assert_eq!(cut.start(), 1);
    cut.trim(None);
    assert_eq!(cut.start(), 2);
}

#[test]
fn a_queue_refuses_what_does_not_fit_until_messages_are_done() {
    let mut cut = Cut::new(limits(3, 0, Overflow::RejectPublish, ""), 5);
    write_each(&mut cut, &["a"; 3]);
    let (has, limit, of) = (3, 3, "messages");
    assert_eq!(
        cut.admit((1, 100), (0, 0), None),
        Err(Full::NoRoom { has, limit, of })
    );
    cut.release(7);
    assert_eq!(cut.admit((2, 200), (0, 0), None), Ok(()));
    assert!(cut.admit((3, 300), (0, 0), None).is_err());
    assert_eq!(cut.start(), 5, "what is done is still there");
}

#[test]
fn a_rule_keeps_the_newest_of_each_subject() {
    let rules = "*.status messages=1; *.log bytes=250; *.log messages=1";
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, rules), 0);
    let names = [
        "a.status", "a.log", "b.status", "a.status", "a.log", "c.x", "a.log", "a.status",
    ];
    write_each(&mut cut, &names);
    assert_eq!(there(&cut, &names), [2, 4, 5, 6, 7]);
    assert_eq!(cut.start(), 0, "one stretch has them all");
    assert_eq!((cut.messages(), cut.bytes()), (5, 500));
    assert_eq!(cut.removed().subject, 3);
    assert_eq!(cut.last(subject("a.status")), Some(7));
    assert_eq!(cut.last(subject("z.status")), None);
    assert!(!cut.is_whole_from(3));
    assert!(cut.is_whole_from(4));
    // The newest stays, however large it is.
    cut.append(8, 1, 1000);
    cut.record(subject("a.log"), 8, 0, 1000);
    assert!(cut.has(subject("a.log"), 8));
    assert!(!cut.has(subject("a.log"), 6));
}

#[test]
fn the_partition_starts_after_what_is_all_gone() {
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "> messages=1"), 0);
    for _ in 0..3 {
        // Each is a stretch of its own.
        let base = cut.next();
        cut.append(base, 2, 2 << 20);
        cut.record(subject("a"), base, 0, 1 << 20);
        cut.record(subject("a"), base + 1, 0, 1 << 20);
        assert_eq!(cut.start(), base);
    }
    assert_eq!((cut.messages(), cut.bytes()), (1, 1 << 20));
    assert_eq!(cut.purge(6, Some(&Pattern::new("a").unwrap())), Ok(1));
    assert_eq!((cut.start(), cut.messages(), cut.bytes()), (6, 0, 0));
    assert_eq!(cut.purges, [], "the start is past it");
}

#[test]
fn messages_get_too_old_and_subjects_are_forgotten() {
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "a age=100"), 0);
    write(&mut cut, 0, &["a", "b"]);
    write(&mut cut, 50, &["a", "b"]);
    let names = ["a", "b", "a", "b"];
    assert!(cut.sweep(100, 10));
    assert_eq!(there(&cut, &names), [0, 1, 2, 3]);
    assert!(!cut.sweep(101, 1));
    assert_eq!(there(&cut, &names), [1, 2, 3]);
    assert!(cut.sweep(101, 1));
    assert!(cut.sweep(151, 10));
    assert_eq!(there(&cut, &names), [1, 3]);
    assert_eq!(cut.last(subject("a")), None);
    assert_eq!((cut.removed().subject, cut.subjects()), (2, 2));
    cut.log_starts_at(3);
    cut.sweep(0, 10);
    assert_eq!(cut.subjects(), 1);
    cut.log_starts_at(4);
    cut.sweep(0, 10);
    assert_eq!(cut.subjects(), 0);
    assert!(!cut.needs_sweeps());
    // Their places are used again.
    write(&mut cut, 0, &["x", "y"]);
    assert_eq!(cut.topics.len(), 2);
}

#[test]
fn a_purge_takes_the_subjects_that_match() {
    let index = Limits {
        index: true,
        ..Limits::default()
    };
    let mut cut = Cut::new(index, 0);
    let names = ["a.x", "b.x", "a.y", "b.y"];
    write_each(&mut cut, &names);
    let pattern = Pattern::new("a.*").unwrap();
    // Without a rule nobody knows how many that is.
    assert_eq!(cut.purge(3, Some(&pattern)), Ok(0));
    assert_eq!(there(&cut, &names), [1, 3]);
    assert_eq!(cut.last(subject("a.y")), None);
    assert_eq!(cut.last(subject("b.y")), Some(3));
    write(&mut cut, 0, &["a.y"]);
    assert_eq!(cut.last(subject("a.y")), Some(4));
    assert_eq!(cut.purge(2, None), Ok(2));
    assert_eq!(cut.purge(1, None), Ok(0));
    assert_eq!((cut.start(), cut.messages()), (2, 3));
    assert_eq!(cut.purge(100, None), Ok(3));
    assert_eq!((cut.start(), cut.next()), (5, 5));
    assert_eq!(cut.removed().purge, 5);

    write(&mut cut, 0, &["a.y"]);
    for n in 0..MAX_PURGES {
        let pattern = Pattern::new(&format!("p{n}")).unwrap();
        assert_eq!(cut.purge(6, Some(&pattern)), Ok(0));
    }
    assert_eq!(cut.purge(6, Some(&pattern)), Err(TooManyPurges));
    assert!(!cut.counts_each());
    assert!(cut.has(subject("a.y"), 5));
    // One that is there already is enough.
    assert_eq!(cut.purge(6, Some(&Pattern::new("p0").unwrap())), Ok(0));
    cut.purge(6, None).unwrap();
    assert_eq!(cut.purges, []);
}

#[test]
fn new_rules_start_from_what_is_there() {
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "a messages=1"), 0);
    let names = ["a", "b", "a", "b"];
    write_each(&mut cut, &names);
    cut.follow(limits(0, 0, Overflow::RejectPublish, "a messages=1"));
    assert_eq!(cut.next(), 4, "nothing else counts");
    cut.follow(limits(9, 0, Overflow::DropOldest, "a messages=1"));
    assert_eq!(cut.next(), 0, "it counts in other steps");
    write_each(&mut cut, &names);
    cut.follow(limits(0, 0, Overflow::DropOldest, "* messages=2"));
    assert_eq!((cut.next(), cut.messages()), (1, 0));
    write_each(&mut cut, &names[1..]);
    assert_eq!(there(&cut, &names), [1, 2, 3], "what is gone stays gone");
    assert_eq!(cut.messages(), 3);
    let index = Limits {
        index: true,
        ..Limits::default()
    };
    cut.follow(index.clone());
    assert_eq!(cut.next(), 1);
    cut.skip_to(4);
    assert_eq!(cut.next(), 1, "it has to know each");
    write_each(&mut cut, &names[1..]);
    cut.follow(index);
    assert_eq!(cut.next(), 4);
    assert!(!cut.is_nothing(0));
    assert!(cut.counts_each());
    cut.follow(Limits::default());
    assert!(
        !cut.counts_each(),
        "it knows nothing of what was written before"
    );
    cut.skip_to(9);
    assert_eq!((cut.next(), cut.messages()), (9, 0));
    assert!(!cut.is_nothing(0));
    assert!(cut.is_nothing(1));
}

#[test]
fn a_partition_takes_so_many_subjects() {
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "* messages=1"), 0);
    write(&mut cut, 0, &["a"]);
    assert!(cut.knows("a"));
    assert!(!cut.knows("b"));
}

#[test]
fn bytes_that_are_no_cut_are_refused() {
    let limits = limits(0, 0, Overflow::DropOldest, "a messages=2");
    let mut cut = Cut::new(limits, 0);
    write_each(&mut cut, &["a", "b", "a", "a"]);
    cut.purge(1, Some(&Pattern::new("b").unwrap())).unwrap();
    let mut bytes = Vec::new();
    cut.encode(&mut bytes);
    let read = Cut::decode(&bytes).unwrap();
    assert_eq!(read.removed(), Removed::default());
    assert_eq!(there(&read, &["a", "b", "a", "a"]), [1, 2, 3]);
    for len in 0..bytes.len() {
        assert!(Cut::decode(&bytes[..len]).is_err(), "{len}");
    }
    bytes.push(0);
    assert!(Cut::decode(&bytes).is_err());
    // Damage is refused or harmless, never a panic.
    let mut rng = SeededRng::new(1);
    for _ in 0..20_000 {
        let mut damaged = bytes[..bytes.len() - 1].to_vec();
        for _ in 0..=rng.below(3) {
            let at = usize::try_from(rng.below(damaged.len() as u64)).unwrap();
            damaged[at] = u8::try_from(rng.below(256)).unwrap();
        }
        if let Ok(mut cut) = Cut::decode(&damaged) {
            cut.sweep(i64::MAX, 10);
            let _ = cut.purge(3, None);
        }
    }
}

#[test]
fn a_file_with_too_many_subjects_is_refused_at_once() {
    let mut fine = Vec::new();
    Cut::new(Limits::default(), 0).encode(&mut fine);
    fine.truncate(fine.len() - 4);
    let error = |count: usize| {
        let mut bytes = fine.clone();
        bytes.extend(u32::try_from(count).unwrap().to_le_bytes());
        bytes.resize(bytes.len() + 22 * count, 0);
        Cut::decode(&bytes).unwrap_err().to_string()
    };
    assert!(error(MAX_SUBJECTS).contains("subjects are not valid"));
    for more in [1, 2] {
        assert!(error(MAX_SUBJECTS + more).contains("subjects are too many"));
    }
}

/// A cut whose parts do not fit each other, as only a damaged file has it.
#[test]
fn a_cut_that_makes_no_sense_is_refused() {
    let rules = "a messages=2; b messages=1";
    let mut fine = Cut::new(limits(9, 9000, Overflow::DropOldest, rules), 0);
    write_each(&mut fine, &["a", "b", "a", "b", "c"]);
    fine.purge(1, Some(&Pattern::new("c").unwrap())).unwrap();
    // Only counted since it was read.
    fine.removed = Removed::default();
    let read = |change: &dyn Fn(&mut Cut)| {
        let mut cut = fine.clone();
        change(&mut cut);
        let mut bytes = Vec::new();
        cut.encode(&mut bytes);
        Cut::decode(&bytes)
    };
    assert_eq!(read(&|_| {}), Ok(fine.clone()));
    let topic = |cut: &mut Cut, change: &dyn Fn(&mut Topic)| {
        change(cut.topics[0].as_mut().unwrap());
    };
    let wrong: [&dyn Fn(&mut Cut); 13] = [
        &|cut| cut.start = 6,
        &|cut| cut.whole_from = 6,
        &|cut| cut.tally.next = 4,
        &|cut| cut.tally.stretches[0].messages = 2,
        &|cut| cut.tally.stretches[0].bytes = MAX_BYTES,
        &|cut| cut.tally.stretches[1].base = 0,
        &|cut| topic(cut, &|a| a.floor = 1),
        &|cut| topic(cut, &|a| a.last = 1),
        &|cut| topic(cut, &|a| a.last = 5),
        &|cut| topic(cut, &|a| a.kept[0].offset = 2),
        &|cut| {
            topic(cut, &|a| {
                (a.floor, a.kept) = (3, VecDeque::new());
            });
        },
        &|cut| {
            let purge = cut.purges[0].clone();
            cut.purges = vec![purge; MAX_PURGES + 1];
        },
        &|cut| {
            let again = cut.topics[0].clone();
            cut.topics.push(again);
        },
    ];
    for (at, change) in wrong.into_iter().enumerate() {
        assert!(read(change).is_err(), "change {at}");
    }
    let most = read(&|cut| {
        let purge = cut.purges[0].clone();
        cut.purges = vec![purge; MAX_PURGES];
    });
    assert_eq!(most.unwrap().purges.len(), MAX_PURGES);
    // The bytes that say yes or no.
    let mut bytes = Vec::new();
    fine.encode(&mut bytes);
    for at in [17, 18] {
        let mut wrong = bytes.clone();
        wrong[at] = 2;
        assert!(Cut::decode(&wrong).is_err(), "byte {at}");
    }
}

/// The nightly fuzzing found a file that said there were almost `i64::MAX`
/// bytes (#243): a batch more, and nobody could read it.
#[test]
fn what_is_written_after_an_absurd_count_can_be_read() {
    let mut cut = Cut::new(limits(9, 0, Overflow::DropOldest, ""), 0);
    cut.append(0, 1, MAX_BYTES - 50);
    for next in 1..4 {
        cut.append(next, 1, 100);
        assert_eq!((cut.messages(), cut.bytes()), (next + 1, MAX_BYTES));
        let mut bytes = Vec::new();
        cut.encode(&mut bytes);
        assert_eq!(Cut::decode(&bytes).unwrap(), cut);
    }
}

#[test]
fn rules_are_read_or_refused() {
    let read = |text: &str| text.parse::<SubjectRules>();
    let many = vec!["a messages=1"; MAX_RULES];
    assert_eq!(read(&many.join(";")).unwrap().len(), MAX_RULES);
    let many = vec!["a messages=1"; MAX_RULES + 1];
    assert_eq!(read(&many.join(";")), Err(RulesError));
    for wrong in [
        "a",
        "a messages=+1",
        "a messages=1 messages=2",
        "a x=1",
        "a messages=0",
    ] {
        assert_eq!(read(wrong), Err(RulesError), "{wrong}");
    }
}

#[test]
fn only_age_next_to_a_limit_that_drops_goes_by_the_time() {
    let (drop, reject) = (Overflow::DropOldest, Overflow::RejectPublish);
    for (messages, bytes, overflow, rules, by_time) in [
        (5, 0, drop, "a age=1", true),
        (0, 5, drop, "b messages=1; a age=1", true),
        (0, 0, drop, "a age=1", false),
        (5, 0, reject, "a age=1", false),
        (5, 0, drop, "a messages=1", false),
        (5, 0, drop, "", false),
    ] {
        let limits = limits(messages, bytes, overflow, rules);
        assert_eq!(limits.drops_by_time(), by_time, "{limits:?}");
    }
}

#[test]
fn removals_add_up() {
    let of = |overflow, subject, purge| Removed {
        overflow,
        subject,
        purge,
    };
    let mut all = of(1, 2, 3);
    all.add(of(14, 25, 36), of(10, 20, 30));
    assert_eq!(all, of(5, 7, 9));
}

/// What is told again, because the limits changed, counts only if it is there.
#[test]
fn what_is_gone_does_not_count_when_it_is_told_again() {
    let names = ["a", "b", "a", "b", "a", "b"];
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "a messages=2"), 0);
    write_each(&mut cut, &names);
    assert!(cut.needs_sweeps());
    cut.purge(4, Some(&Pattern::new("b").unwrap())).unwrap();
    cut.follow(limits(
        0,
        0,
        Overflow::DropOldest,
        "a messages=9; b bytes=200",
    ));
    let start = usize::try_from(cut.next()).unwrap();
    write_each(&mut cut, &names[start..]);
    assert_eq!(there(&cut, &names), [2, 4, 5]);
    assert_eq!((cut.messages(), cut.bytes()), (3, 300));
    // A purge that knows what it takes says so.
    assert_eq!(cut.purge(5, Some(&Pattern::new("a").unwrap())), Ok(2));
    assert_eq!(cut.removed().purge, 2);
    // As many bytes as the rule says are not too many.
    write_each(&mut cut, &["b"]);
    assert_eq!((cut.messages(), cut.removed().subject), (2, 1));
}

/// The log tells of whole batches, and the partition can start in one.
#[test]
fn what_is_before_the_start_does_not_count_when_it_is_told_again() {
    let names = ["a", "a", "a", "b"];
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "a messages=5"), 0);
    write(&mut cut, 0, &names);
    assert_eq!(cut.purge(2, None), Ok(2));
    cut.follow(limits(0, 0, Overflow::DropOldest, "a messages=6"));
    assert_eq!(cut.next(), 2);
    cut.append(0, 4, 400);
    for (offset, name) in (0..).zip(names) {
        cut.record(subject(name), offset, 0, 100);
    }
    assert_eq!((cut.messages(), cut.bytes()), (2, 200));
    assert_eq!(there(&cut, &names), [2, 3]);
}

/// What went with the partition's start does not count for the rule of its
/// subject.
#[test]
fn a_subject_forgets_what_is_before_the_start() {
    let mut cut = Cut::new(limits(0, 0, Overflow::DropOldest, "a bytes=250"), 0);
    write_each(&mut cut, &["a", "a"]);
    cut.log_starts_at(2);
    write_each(&mut cut, &["a", "a"]);
    assert_eq!((cut.messages(), cut.removed().subject), (2, 0));
    write_each(&mut cut, &["a"]);
    assert_eq!((cut.messages(), cut.removed().subject), (2, 1));
    // The log can start after all that the cut knows of.
    cut.log_starts_at(9);
    assert_eq!((cut.start(), cut.next(), cut.messages()), (9, 9, 0));
    // And end before a purge.
    let pattern = Pattern::new("x").unwrap();
    write_each(&mut cut, &["a", "a"]);
    cut.purge(11, Some(&pattern)).unwrap();
    cut.log_ends_at(9);
    assert_eq!(cut.purges, []);
}

/// Stretches are as large as the limit allows, and no larger than most.
#[test]
fn a_limit_is_counted_in_fine_enough_steps() {
    let stretches = |(messages, bytes): (u64, u64), batch: (u64, u64), batches: usize| {
        let mut cut = Cut::new(limits(messages, bytes, Overflow::RejectPublish, ""), 1000);
        for _ in 0..batches {
            cut.append(cut.next(), batch.0, batch.1);
        }
        cut.tally
            .stretches
            .iter()
            .map(|s| s.base)
            .collect::<Vec<_>>()
    };
    assert_eq!(stretches((2560, 0), (1, 1), 21), [1000, 1010, 1020]);
    assert_eq!(stretches((2560, 0), (6, 1), 3), [1000, 1006, 1012]);
    assert_eq!(stretches((0, 25_600), (1, 40), 5), [1000, 1002, 1004]);
    let half = 1 << 15;
    let most = [1000, 1000 + 2 * half];
    assert_eq!(stretches((1 << 40, 0), (half, 1), 3), most);
    assert_eq!(stretches((0, 0), (half, 1), 3), most);
    assert_eq!(stretches((0, 1 << 40), (1, 1 << 19), 3), [1000, 1002]);
}

#[test]
fn the_oldest_go_as_far_as_the_count_is_exact() {
    let mut tally = Tally::new(100);
    let fine = (Some(256 * 4), None);
    for base in (100..112).step_by(2) {
        tally.add((base, 2, 20), fine);
    }
    let bases: Vec<_> = tally.stretches.iter().map(|s| s.base).collect();
    assert_eq!(bases, [100, 104, 108]);
    // Into a stretch that has all of its messages, by messages alone.
    assert_eq!(tally.after(1, 0, false), 101);
    assert_eq!(tally.after(4, 0, false), 104);
    assert_eq!(tally.after(5, 0, false), 105);
    assert_eq!(tally.after(5, 60, false), 108);
    // Not past the newest if it is to be spared, nor when it has gaps.
    assert_eq!(tally.after(12, 0, true), 108);
    assert_eq!(tally.after(12, 0, false), 112);
    tally.remove(105, 10);
    assert_eq!(tally.after(5, 0, false), 108);
    for offset in [104, 106, 107, 104, 107] {
        tally.remove(offset, 10);
    }
    assert_eq!((tally.messages, tally.bytes), (8, 80));
    assert_eq!(tally.drop_below(102), 2);
    assert_eq!(tally.drop_below(101), 0);
    assert_eq!((tally.messages, tally.stretches[0].base), (6, 102));
}

/// A record as the model has it.
#[derive(Clone, Debug)]
struct Seen {
    name: &'static str,
    timestamp_ms: i64,
    batch: usize,
}

const NAMES: [&str; 5] = ["a.x", "a.y", "b.x", "b.y", "c"];

#[derive(Debug)]
struct Model {
    cut: Cut,
    seen: Vec<Seen>,
    /// What is gone for a reason.
    gone: BTreeSet<u64>,
    wall_ms: i64,
}

impl Model {
    fn there(&self) -> Vec<u64> {
        let seen = (0..).zip(&self.seen);
        let there = seen.filter(|(offset, seen)| self.cut.has(subject(seen.name), *offset));
        there.map(|(offset, _)| offset).collect()
    }

    fn take(&mut self, pick: impl Fn(u64, &Seen) -> bool) {
        let picked = (0..).zip(&self.seen).filter(|(at, seen)| pick(*at, seen));
        self.gone.extend(picked.map(|(at, _)| at));
    }

    /// Those of `name` that are not gone, newest first.
    fn of(&self, name: &str) -> Vec<u64> {
        let seen = (0..).zip(&self.seen);
        let of = seen.filter(|(at, seen)| seen.name == name && !self.gone.contains(at));
        let mut of: Vec<_> = of.map(|(at, _)| at).collect();
        of.reverse();
        of
    }

    fn write(&mut self, rng: &mut SeededRng, held: Option<u64>) {
        let count = 1 + rng.below(4);
        let messages = self.cut.limits().messages.map_or(u64::MAX, NonZeroU64::get);
        let admitted = self.cut.admit((count, 100 * count), (0, 0), held);
        if self.cut.limits().overflow == Overflow::RejectPublish {
            assert_eq!(admitted.is_ok(), self.cut.messages() + count <= messages);
        }
        if admitted.is_err() {
            return;
        }
        let (base, batch) = (self.cut.next(), self.seen.len());
        self.cut.append(base, count, 100 * count);
        for offset in base..base + count {
            let name = NAMES[usize::try_from(rng.below(5)).unwrap()];
            if self.cut.limits().reads_subjects() {
                self.cut.record(subject(name), offset, self.wall_ms, 100);
            }
            let timestamp_ms = self.wall_ms;
            self.seen.push(Seen {
                name,
                timestamp_ms,
                batch,
            });
            let rules = self.cut.limits().rules.clone();
            if let Some(rule) = rules.position(subject(name)).and_then(|at| rules.get(at)) {
                let most = rule
                    .messages
                    .map_or(usize::MAX, |n| n.get().try_into().unwrap());
                self.gone.extend(
                    self.of(name)
                        .get(most..)
                        .unwrap_or_default()
                        .iter()
                        .copied(),
                );
            }
        }
        self.cut.trim(held);
        self.dropped(held);
        // Under new limits this can take until the next batch.
        if self.cut.limits().overflow == Overflow::DropOldest {
            assert!(self.cut.messages() <= messages);
            assert!(self.there().len() as u64 <= messages);
        }
    }

    /// The oldest went, if the limit asked for it, and none too many.
    fn dropped(&mut self, held: Option<u64>) {
        let start = self.cut.start();
        // Past what is held, only what is gone already.
        let is_gone = |held: u64| (held..start).all(|at| self.gone.contains(&at));
        assert!(held.is_none_or(is_gone));
        self.take(|at, _| at < start);
    }

    fn check(&self) {
        let there = self.there();
        let kept: Vec<_> = (0..self.seen.len() as u64)
            .filter(|at| !self.gone.contains(at))
            .collect();
        assert_eq!(there, kept);
        let counts = !self.cut.limits().is_none();
        assert!(!counts || self.cut.messages() >= there.len() as u64);
        if self.cut.limits().index {
            for name in NAMES {
                let last = self.of(name).first().copied();
                assert_eq!(self.cut.last(subject(name)), last, "{name}");
            }
        }
    }
}

#[test]
fn a_cut_agrees_with_a_model_that_remembers_everything() {
    for seed in 0..400 {
        let mut rng = SeededRng::new(seed);
        let rules = [
            "",
            "a.* messages=2",
            "a.* messages=1; > messages=3 age=500",
            "c age=300",
        ];
        let pick = |rng: &mut SeededRng| {
            let overflow = [Overflow::DropOldest, Overflow::RejectPublish];
            Limits {
                messages: NonZeroU64::new([0, 5, 20][usize::try_from(rng.below(3)).unwrap()]),
                bytes: None,
                overflow: overflow[usize::try_from(rng.below(2)).unwrap()],
                rules: rules[usize::try_from(rng.below(4)).unwrap()]
                    .parse()
                    .unwrap(),
                index: rng.below(2) == 0,
            }
        };
        let limits = pick(&mut rng);
        let mut model = Model {
            cut: Cut::new(limits, 0),
            seen: Vec::new(),
            gone: BTreeSet::new(),
            wall_ms: 0,
        };
        for _ in 0..150 {
            step(&mut model, &mut rng, &pick);
            model.check();
        }
    }
}

fn step(model: &mut Model, rng: &mut SeededRng, pick: &impl Fn(&mut SeededRng) -> Limits) {
    model.wall_ms += i64::try_from(rng.below(50)).unwrap();
    let end = model.seen.len() as u64;
    match rng.below(20) {
        0 => {
            let below = rng.below(end + 1);
            model.cut.purge(below, None).unwrap();
            model.take(|at, _| at < below);
        }
        1 => {
            let below = rng.below(end + 1);
            let pattern =
                Pattern::new(["a.*", "*.x", "c", "z"][usize::try_from(rng.below(4)).unwrap()]);
            let pattern = pattern.unwrap();
            model.cut.purge(below, Some(&pattern)).unwrap();
            model.take(|at, seen| at < below && pattern.matches(subject(seen.name)));
        }
        2 => {
            // A restart.
            let mut bytes = Vec::new();
            model.cut.encode(&mut bytes);
            let read = Cut::decode(&bytes).unwrap();
            assert_eq!(read.limits(), model.cut.limits());
            model.cut = read;
        }
        3 => {
            model.cut.follow(pick(rng));
            retell(model);
        }
        5 => {
            // The power goes, and the newest batches were not on the disk.
            let end = usize::try_from(rng.below(end + 1)).unwrap();
            let batch = model.seen.get(end).map(|seen| seen.batch);
            let end = batch.unwrap_or(end);
            model.seen.truncate(end);
            model.gone.retain(|&at| at < end as u64);
            model.cut.log_ends_at(end as u64);
            retell(model);
        }
        4 => {
            while !model.cut.sweep(model.wall_ms, 2) {}
            let rules = model.cut.limits().rules.clone();
            let wall_ms = model.wall_ms;
            model.take(|_, seen| {
                let rule = rules.position(subject(seen.name));
                let age_ms = rule.and_then(|at| rules.get(at)?.age_ms);
                age_ms.is_some_and(|age| {
                    wall_ms - seen.timestamp_ms > i64::try_from(age.get()).unwrap()
                })
            });
        }
        _ => {
            let held = (rng.below(3) == 0).then(|| model.cut.start() + rng.below(5));
            model.write(rng, held);
        }
    }
}

/// Tells the cut of every batch again that it forgot, and lets go what is
/// over its limits.
fn retell(model: &mut Model) {
    let end = model.seen.len() as u64;
    model.cut.skip_to(end);
    let mut from = model.cut.next();
    let reads = model.cut.limits().reads_subjects();
    while from < end {
        let at = usize::try_from(from).unwrap();
        let batch = model.seen[at].batch;
        let records = model.seen[at..]
            .iter()
            .take_while(|seen| seen.batch == batch);
        let count = records.clone().count() as u64;
        model.cut.append(from, count, 100 * count);
        for (offset, seen) in (from..).zip(records).filter(|_| reads) {
            let name = subject(seen.name);
            model.cut.record(name, offset, seen.timestamp_ms, 100);
        }
        from += count;
    }
    for name in NAMES {
        let rules = &model.cut.limits().rules;
        let rule = rules.position(subject(name)).and_then(|at| rules.get(at));
        if let Some(most) = rule.and_then(|rule| rule.messages) {
            let most = usize::try_from(most.get()).unwrap();
            let over = model.of(name).get(most..).unwrap_or_default().to_vec();
            model.gone.extend(over);
        }
    }
    model.cut.trim(None);
    model.dropped(None);
}
