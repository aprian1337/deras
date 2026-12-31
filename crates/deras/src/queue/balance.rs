// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Divides what a consumer may hold among the partitions of its queue.
//!
//! A server hands out no more messages of a partition than the consumer has
//! room for there, so room given to a partition without messages is room
//! that others lack. The server says how many messages wait where a consumer
//! has no room left, and the room moves there.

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
/// over all, for what comes next. `turn` says who comes first where
/// there is less room than partitions.
pub(super) fn share_out(total: u32, parts: &[Part], turn: usize) -> Vec<u32> {
    let mut shares = vec![0_u32; parts.len()];
    let mut left = total;
    // Every message moves room, so this makes no lists.
    let first = turn.checked_rem(parts.len()).unwrap_or(0);
    let order = || (first..parts.len()).chain(0..first);
    loop {
        let lacks = |at: usize, share: u32| parts[at].wants(total) - share;
        let hungry = shares.iter().enumerate();
        let hungry = hungry.filter(|&(at, &share)| lacks(at, share) > 0);
        let load: u64 = hungry.map(|(at, _)| u64::from(parts[at].load())).sum();
        if load == 0 || left == 0 {
            break;
        }
        let has = u64::from(left);
        for at in order() {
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

/// The room to change: which partitions get how much now. Room is taken away
/// only where another partition needs it, and given only once it is free.
pub(super) fn plan(total: u32, parts: &[Part], turn: usize) -> Vec<(usize, u32)> {
    let shares = share_out(total, parts, turn);
    let short = |at: usize| parts[at].waiting > 0 && shares[at] > parts[at].room;
    if !(0..parts.len()).any(short) {
        return Vec::new();
    }
    let mut changes = Vec::new();
    let mut free = total.saturating_sub(parts.iter().map(|part| part.taken()).sum());
    for (at, part) in parts.iter().enumerate() {
        if shares[at] < part.room {
            changes.push((at, shares[at]));
        } else if short(at) {
            let more = free.min(shares[at] - part.room);
            if more > 0 {
                free -= more;
                changes.push((at, part.room + more));
            }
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
        assert_eq!(share_out(15, &busy, 0), [1, 13, 1], "by how many wait");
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

    #[test]
    fn partitions_take_turns_where_there_is_less_room_than_partitions() {
        let parts = [part(1, 1, 5), part(0, 0, 5)];
        assert_eq!(plan(1, &parts, 0), []);
        assert_eq!(plan(1, &parts, 1), [(0, 0)]);
        assert_eq!(plan(1, &[part(0, 1, 5), part(0, 0, 5)], 1), []);
        assert_eq!(plan(1, &[part(0, 0, 5), part(0, 0, 5)], 1), [(1, 1)]);
    }

    proptest! {
        /// Everything is given out, no partition gets more than one where more
        /// messages wait, and changes never go over the total.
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
            for a in 0..parts.len() {
                for b in 0..parts.len() {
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
