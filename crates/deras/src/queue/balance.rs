// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Divides what a consumer may hold among the partitions of its queue.
//!
//! A server hands out no more messages of a partition than the consumer has
//! room for there, so room given to a partition without messages is room
//! that others lack. The server says how many messages wait where a consumer
//! has no room left, and the room moves there.

use super::focus::Homes;

/// Room that is worth a trip: less of it for each partition brings messages
/// one by one, and they cost much more than many at once.
const WORTH: u32 = 128;
/// Partitions that share what there is if it is not worth even two trips, so
/// that a consumer with little room does not depend on one of them.
const WITH_LITTLE: u32 = 4;
/// The part of a partition's room that is worth a change if it is free.
const FEW: u32 = 8;
/// The same if it has to be taken from another partition.
const MUCH: u32 = 2;

/// How many times what a consumer may hold waits on a partition with a
/// backlog, and on one that still has it once room moved there.
const BACKLOG: (u32, u32) = (8, 2);

/// One partition as the division sees it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Part {
    /// The room it has: the most that the server may believe.
    pub(super) room: u32,
    /// Messages held there.
    pub(super) held: u32,
    /// Messages that wait there for room, as far as the server said.
    pub(super) waiting: u32,
}

impl Part {
    /// What it takes of the total until the room it lost is empty.
    fn taken(self) -> u32 {
        self.room.max(self.held)
    }

    /// The messages that are there for it.
    fn load(self) -> u32 {
        self.held.saturating_add(self.waiting)
    }

    fn wants(self, total: u32) -> u32 {
        self.load().min(total)
    }
}

/// How much room each partition should have of `total`: more where more
/// messages wait, so that all wait about as long. What nobody needs is spread
/// over all, for what comes next. Where more messages wait than there is room
/// for, only some partitions share it, and `turn` says which.
pub(super) fn share_out(total: u32, parts: &[Part], turn: usize) -> Vec<u32> {
    let mut shares = vec![0_u32; parts.len()];
    let mut left = total;
    // Every message moves room, so this makes no lists.
    let (first, reach) = whose_turn(total, parts, turn);
    let order = || (first..parts.len()).chain(0..first);
    // One each, so that a single message does not wait behind the many of
    // other partitions.
    for at in order().take(reach).filter(|&at| parts[at].load() > 0) {
        let one = left.min(1);
        shares[at] = one;
        left -= one;
    }
    loop {
        let lacks = |at: usize, share: u32| parts[at].wants(total) - share;
        let hungry = order().take(reach).filter(|&at| lacks(at, shares[at]) > 0);
        let load: u64 = hungry.map(|at| u64::from(parts[at].load())).sum();
        if load == 0 || left == 0 {
            break;
        }
        let has = u64::from(left);
        for at in order().take(reach) {
            // Less than what is left, so it fits.
            let part = has * u64::from(parts[at].load()) / load;
            let part = u32::try_from(part).unwrap_or(u32::MAX).max(1);
            let more = part.min(lacks(at, shares[at])).min(left);
            shares[at] += more;
            left -= more;
        }
    }
    if !parts.is_empty() {
        let (each, over) = (left / count(parts.len()), left % count(parts.len()));
        for (n, at) in order().enumerate() {
            shares[at] += each + u32::from(count(n) < over);
        }
    }
    shares
}

/// The first partition whose turn it is, and how many from there on, past the
/// last one and on from the start.
fn whose_turn(total: u32, parts: &[Part], turn: usize) -> (usize, usize) {
    let load: u64 = parts.iter().map(|part| u64::from(part.load())).sum();
    if load <= total.into() {
        return (turn.checked_rem(parts.len()).unwrap_or(0), parts.len());
    }
    let most = match total / WORTH {
        0 | 1 => WITH_LITTLE.min(total).max(1),
        most => most,
    };
    let most = usize::try_from(most).unwrap_or(usize::MAX);
    if most >= parts.len() {
        return (turn % parts.len(), parts.len());
    }
    // The next turn starts where this one ends at the earliest.
    let first = turn.wrapping_mul(most) % parts.len();
    let mut order = (first..parts.len()).chain(0..first);
    let last = order.by_ref().enumerate();
    let last = last.filter(|&(_, at)| parts[at].load() > 0).nth(most - 1);
    (first, last.map_or(parts.len(), |(n, _)| n + 1))
}

/// Whether room is best left as it is, the same for all: most of it is in use,
/// so that others would lack what one gets. A backlog is worth it, because
/// larger pieces of it take less work, and `moved` says that they are taken
/// already.
pub(super) fn is_level(total: u32, parts: &[Part], moved: bool) -> bool {
    let backlog = total.saturating_mul(if moved { BACKLOG.1 } else { BACKLOG.0 });
    let held: u32 = parts.iter().map(|part| part.held).sum();
    held >= total / 2 && parts.iter().all(|part| part.waiting < backlog)
}

/// The room to change for a consumer that looks after some partitions: they
/// have all of it, or half while the consumer helps with the messages of
/// others that `need` it. `None` once it is that way.
pub(super) fn go_home(
    total: u32,
    parts: &[Part],
    homes: Homes,
    need: &[usize],
) -> Option<Vec<(usize, u32)>> {
    let need = &need[..need.len().min(homes.count())];
    let lent = if need.is_empty() { 0 } else { total / 2 };
    let part_of = |total: u32, all: usize, turn: usize| {
        let all = count(all).max(1);
        total / all + u32::from(count(turn) < total % all)
    };
    let share = |at: usize| match homes.position(at) {
        Some(turn) => part_of(total - lent, homes.count(), turn),
        None => need
            .iter()
            .position(|&other| other == at)
            .map_or(0, |turn| part_of(lent, need.len(), turn)),
    };
    if (0..parts.len()).all(|at| parts[at].room == share(at)) {
        return None;
    }
    Some(move_room(total, parts, |at| Some(share(at))))
}

/// The room to change: which partitions get how much now. Room is taken away
/// only where another partition needs much more, and given only once it is
/// free.
pub(super) fn plan(total: u32, parts: &[Part], turn: usize) -> Vec<(usize, u32)> {
    let shares = share_out(total, parts, turn);
    let lacks = |at: usize| match parts[at].waiting {
        0 => 0,
        _ => shares[at].saturating_sub(parts[at].room),
    };
    let is_worth = |at: usize| lacks(at) > parts[at].room / MUCH;
    let moves = (0..parts.len()).any(is_worth);
    move_room(total, parts, |at| {
        let is_short = lacks(at) > parts[at].room / FEW;
        let gives = moves && shares[at] < parts[at].room;
        (is_short || gives).then_some(shares[at])
    })
}

/// The room to change once no messages wait any more, so that each partition
/// has as much for those that come next, the first of `parts` from `first` on
/// one more if it does not go up. `None` once all of them have that.
pub(super) fn spread(total: u32, parts: &[Part], first: usize) -> Option<Vec<(usize, u32)>> {
    let all = count(parts.len()).max(1);
    let share = |at: usize| {
        let turn = (at + parts.len() - first % parts.len()) % parts.len();
        total / all + u32::from(count(turn) < total % all)
    };
    if (0..parts.len()).all(|at| parts[at].room == share(at)) {
        return None;
    }
    Some(move_room(total, parts, |at| Some(share(at))))
}

/// Takes away what is more than the `share` of a partition, and gives others
/// what is free, unless that is only a little of what they lack.
fn move_room(
    total: u32,
    parts: &[Part],
    share: impl Fn(usize) -> Option<u32>,
) -> Vec<(usize, u32)> {
    let mut free = total.saturating_sub(parts.iter().map(|part| part.taken()).sum());
    let mut changes = Vec::new();
    for (at, part) in parts.iter().enumerate() {
        let Some(share) = share(at) else { continue };
        if share < part.room {
            changes.push((at, share));
            continue;
        }
        let lacks = share - part.room;
        let more = free.min(lacks);
        // It gets the rest once there is more of it.
        if more > 0 && (more == lacks || more >= share / FEW) {
            free -= more;
            changes.push((at, part.room + more));
        }
    }
    changes
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn part(room: u32, held: u32, waiting: u32) -> Part {
        Part {
            room,
            held,
            waiting,
        }
    }

    #[test]
    fn room_stays_unless_some_is_spare_or_a_backlog_is_there() {
        let busy = [part(16, 16, 60), part(16, 0, 0)];
        assert!(is_level(32, &busy, false));
        assert!(!is_level(34, &busy, false), "most of it is spare");
        assert!(is_level(31, &busy, true));
        assert!(!is_level(30, &busy, true), "it is still worked off");
        assert!(!is_level(7, &busy, false), "a backlog");
        assert!(is_level(8, &busy, false));
    }

    #[test]
    fn room_goes_where_messages_wait() {
        let idle = part(0, 0, 0);
        assert_eq!(share_out(10, &[idle; 4], 0), [3, 3, 2, 2]);
        assert_eq!(share_out(2, &[idle; 4], 3), [1, 0, 0, 1]);
        // One has all the messages, and the others keep nothing.
        assert_eq!(share_out(8, &[idle, part(2, 2, 90), idle], 0), [0, 8, 0]);
        // Two share, and what the smaller one does not need goes on.
        let busy = [part(4, 1, 0), part(4, 4, 90), idle];
        assert_eq!(share_out(12, &busy, 0), [1, 11, 0]);
        let busy = [part(0, 0, 6), part(0, 0, 90), part(0, 0, 1)];
        assert_eq!(share_out(15, &busy, 0), [2, 12, 1], "by how many wait");
        assert_eq!(share_out(100, &busy, 0), [7, 91, 2], "enough for all");
        assert_eq!(share_out(5, &[], 0), [] as [u32; 0]);
    }

    #[test]
    fn room_is_given_once_it_is_free() {
        let parts = [part(4, 4, 0), part(4, 4, 0)];
        assert_eq!(plan(8, &parts, 0), [], "nobody waits");
        let parts = [part(4, 0, 0), part(2, 2, 0)];
        assert_eq!(plan(8, &parts, 0), [], "whatever is free");
        let parts = [part(4, 0, 0), part(4, 4, 9)];
        assert_eq!(plan(8, &parts, 0), [(0, 0)], "first it is taken away");
        let parts = [part(0, 0, 0), part(4, 4, 9)];
        assert_eq!(plan(8, &parts, 0), [(1, 8)]);
        let parts = [part(2, 3, 0), part(4, 4, 9)];
        assert_eq!(plan(8, &parts, 0), [(1, 5)], "as far as it is empty");
        let parts = [part(2, 0, 0), part(4, 4, 9)];
        assert_eq!(plan(4, &parts, 0), [], "it has all it can get");
        let parts = [part(1, 0, 9), part(1, 0, 9)];
        assert_eq!(
            plan(10, &parts, 0),
            [(0, 5), (1, 5)],
            "no more than its share"
        );
    }

    /// Once nothing waits, no partition is without room for what comes next.
    #[test]
    fn room_is_spread_once_nothing_waits() {
        let parts = [part(8, 2, 0), part(1, 0, 0), part(0, 0, 0)];
        assert_eq!(spread(8, &parts, 0), Some(vec![(0, 3)]));
        let parts = [part(3, 2, 0), part(1, 0, 0), part(0, 0, 0)];
        assert_eq!(spread(8, &parts, 0), Some(vec![(1, 3), (2, 2)]));
        let parts = [part(3, 2, 0), part(3, 0, 0), part(2, 0, 0)];
        assert_eq!(spread(8, &parts, 0), None);
        assert_eq!(spread(8, &parts, 1), Some(vec![(0, 2)]), "others go first");
        let parts = [part(0, 0, 0); 3];
        assert_eq!(spread(10, &parts, 0), Some(vec![(0, 4), (1, 3), (2, 3)]));
        // One still has messages from before.
        let parts = [part(2, 7, 0), part(0, 0, 0), part(0, 0, 0)];
        assert_eq!(spread(8, &parts, 1), Some(vec![(1, 1)]));
    }

    #[test]
    fn a_consumer_that_looks_after_some_partitions_has_its_room_there() {
        // It is the third of 64, and has the partitions 4 and 5 of 16.
        let homes = Homes::of(2, 64, 16).unwrap();
        let mut parts = vec![part(2, 0, 0); 16];
        let apply = |parts: &mut [Part], need: &[usize]| {
            for _ in 0..3 {
                for (at, room) in go_home(33, parts, homes, need).unwrap_or_default() {
                    parts[at].room = room;
                }
            }
            assert_eq!(go_home(33, parts, homes, need), None);
            parts.iter().map(|part| part.room).collect::<Vec<_>>()
        };
        let rooms = |some: &[(usize, u32)]| {
            let mut rooms = vec![0; 16];
            for &(at, room) in some {
                rooms[at] = room;
            }
            rooms
        };
        assert_eq!(apply(&mut parts, &[]), rooms(&[(4, 17), (5, 16)]));
        let lent = rooms(&[(1, 16), (4, 9), (5, 8)]);
        assert_eq!(apply(&mut parts, &[1]), lent);
        // No more than it has homes, the first of them first.
        let lent = rooms(&[(1, 8), (4, 9), (5, 8), (7, 8)]);
        assert_eq!(apply(&mut parts, &[1, 7, 9]), lent);
        assert_eq!(apply(&mut parts, &[]), rooms(&[(4, 17), (5, 16)]));
        // What is held elsewhere is not free yet.
        parts[1].held = 10;
        parts[4].room = 0;
        let changes = go_home(33, &parts, homes, &[]);
        assert_eq!(changes, Some(vec![(4, 7)]));
    }

    /// A server hears of a change only if it is worth it.
    #[test]
    fn room_does_not_move_for_a_little_more() {
        let parts = [part(60, 60, 900), part(40, 40, 1000)];
        assert_eq!(share_out(100, &parts, 0), [49, 51]);
        assert_eq!(plan(100, &parts, 0), [], "it would be taken away");
        assert_eq!(plan(110, &parts, 0), [(1, 50)], "it is free");
        assert_eq!(plan(104, &parts, 0), [], "that is too little");
        let parts = [part(80, 80, 900), part(20, 20, 1000)];
        assert_eq!(plan(100, &parts, 0), [(0, 50)], "this is much more");
        let parts = [part(60, 60, 720), part(40, 40, 1180)];
        assert_eq!(share_out(100, &parts, 0), [40, 60]);
        assert_eq!(plan(100, &parts, 0), [], "half as much again is not");
        // What gets free little by little is given in a few pieces.
        let parts = [part(45, 77, 900), part(20, 20, 1000)];
        assert_eq!(plan(100, &parts, 0), [], "three");
        let parts = [part(45, 70, 900), part(20, 20, 1000)];
        assert_eq!(plan(100, &parts, 0), [(1, 30)]);
        let parts = [part(45, 45, 900), part(45, 45, 1000)];
        assert_eq!(plan(100, &parts, 0), [(1, 52)], "all of the rest");
    }

    #[test]
    fn partitions_take_turns_where_there_is_less_room_than_partitions() {
        let parts = [part(1, 1, 5), part(0, 0, 5)];
        assert_eq!(plan(1, &parts, 0), []);
        assert_eq!(plan(1, &parts, 1), [(0, 0)]);
        assert_eq!(plan(1, &[part(0, 1, 5), part(0, 0, 5)], 1), []);
        assert_eq!(plan(1, &[part(0, 0, 5), part(0, 0, 5)], 1), [(1, 1)]);
    }

    #[test]
    fn one_message_does_not_wait_behind_many() {
        let parts = [
            part(0, 0, 186),
            part(0, 0, 1),
            part(0, 0, 114),
            part(0, 0, 1),
        ];
        assert_eq!(share_out(32, &parts, 0), [19, 1, 11, 1]);
    }

    #[test]
    fn a_few_partitions_share_the_room_where_too_much_waits() {
        let busy = [part(0, 0, 500); 6];
        assert_eq!(share_out(256, &busy, 0), [128, 128, 0, 0, 0, 0]);
        assert_eq!(share_out(256, &busy, 1), [0, 0, 128, 128, 0, 0]);
        assert_eq!(share_out(420, &busy, 0), [140, 140, 140, 0, 0, 0]);
        assert_eq!(share_out(768, &busy, 0), [128; 6]);
        // With little room there are more, not to depend on one.
        assert_eq!(share_out(255, &busy, 0), [64, 64, 64, 63, 0, 0]);
        assert_eq!(share_out(8, &busy, 0), [2, 2, 2, 2, 0, 0]);
        assert_eq!(share_out(2, &busy, 1), [0, 0, 1, 1, 0, 0]);
        // Those without messages do not count.
        let mut some = busy;
        some[1] = part(4, 0, 0);
        assert_eq!(share_out(256, &some, 0), [128, 0, 128, 0, 0, 0]);
        // There is enough for all of them.
        let few = [part(0, 0, 40); 6];
        assert_eq!(share_out(256, &few, 0), [43, 43, 43, 43, 42, 42]);
    }

    proptest! {
        /// Every partition with messages has its turn before long.
        #[test]
        fn nobody_is_left_out(
            total in 1_u32..600,
            loads in prop::collection::vec(0_u32..900, 1..20),
            from in 0_usize..100_000,
        ) {
            let parts: Vec<_> = loads.iter().map(|&load| part(0, 0, load)).collect();
            let turns = from..from + parts.len();
            let shares: Vec<_> = turns.map(|turn| share_out(total, &parts, turn)).collect();
            for (at, &load) in loads.iter().enumerate() {
                prop_assert!(load == 0 || shares.iter().any(|shares| shares[at] > 0), "{at}");
            }
        }

        /// Everything is given out, no partition whose turn it is gets more
        /// than one where more messages wait, and changes never go over the
        /// total.
        #[test]
        fn shares_add_up(
            total in 1_u32..300,
            parts in prop::collection::vec((0_u32..50, 0_u32..50, 0_u32..200), 1..9),
            turn in 0_usize..20,
        ) {
            let parts: Vec<_> = parts.into_iter().map(|(r, h, w)| part(r, h, w)).collect();
            let shares = share_out(total, &parts, turn);
            prop_assert_eq!(shares.iter().sum::<u32>(), total);
            let short = |at: usize| shares[at] < parts[at].wants(total);
            let (first, reach) = whose_turn(total, &parts, turn);
            let having: Vec<_> = (first..parts.len()).chain(0..first).take(reach).collect();
            for &a in &having {
                for &b in &having {
                    if short(a) && parts[a].load() >= parts[b].load() {
                        prop_assert!(shares[b] <= shares[a] + 1, "{:?} of {:?}", shares, parts);
                    }
                }
            }
            let mut after = parts.clone();
            for (at, room) in plan(total, &parts, turn) {
                prop_assert_ne!(room, parts[at].room);
                after[at].room = room;
            }
            let sum = |parts: &[Part]| parts.iter().map(|p| p.taken()).sum::<u32>();
            prop_assert!(sum(&after) <= total.max(sum(&parts)));
        }
    }
}
