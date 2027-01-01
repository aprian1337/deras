// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Which messages a handler gets again after a batch failed and nobody said
//! which of them did it (ADR 0024).
//!
//! First it gets a single message. If that goes well, the handler works, and
//! the others are tried in halves, and a half that fails in halves again,
//! until a message fails by itself. That one is to blame, and the others are
//! done. If two single messages fail one after the other, the cause is most
//! likely not a message but what the handler needs, such as a database that is
//! down. Then the search ends, and all of them wait as after any failure.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

/// Messages by their places in the batch, in order.
type Places = Vec<usize>;

/// Messages that are tried together, and those that follow one after the other
/// if all went well, because they come later in the same lane.
#[derive(Debug, Default)]
struct Part {
    places: Places,
    then: VecDeque<Places>,
}

impl Part {
    fn of(places: Places) -> Self {
        Self {
            places,
            then: VecDeque::new(),
        }
    }
}

/// How far the search is.
#[derive(Debug)]
enum Stage {
    /// Nothing failed yet.
    Whole,
    /// The handler has a single message, to see whether it works at all. The
    /// others wait, and one failed like that already or not.
    Single { others: Places, one_failed: bool },
    /// The handler works, so the messages that failed are to blame.
    Halves,
}

/// What is known so far about a batch.
#[derive(Debug)]
pub(super) struct Search<L> {
    lanes: Vec<Option<L>>,
    stage: Stage,
    /// What the handler has now.
    now: Part,
    ahead: VecDeque<Part>,
}

impl<L: Copy + Eq + Hash> Search<L> {
    /// The handler has a batch of messages of these lanes.
    pub(super) fn new(lanes: Vec<Option<L>>) -> Self {
        let now = Part::of((0..lanes.len()).collect());
        Self {
            lanes,
            stage: Stage::Whole,
            now,
            ahead: VecDeque::new(),
        }
    }

    /// The messages that the handler has now, or none once all is known.
    pub(super) fn now(&self) -> &[usize] {
        &self.now.places
    }

    /// Whether nothing failed yet.
    pub(super) const fn is_new(&self) -> bool {
        matches!(self.stage, Stage::Whole)
    }

    /// The handler knew what became of each of them. The next ones are
    /// [`now`](Self::now).
    pub(super) fn known(&mut self) {
        if let Stage::Single { others, one_failed } = &mut self.stage {
            let others = core::mem::take(others);
            // Without the one that failed they may all go well.
            if *one_failed {
                self.ahead.push_back(Part::of(others));
            } else {
                self.divide(&others, VecDeque::new());
            }
            self.stage = Stage::Halves;
        }
        self.skip();
    }

    /// None of them is left to handle.
    pub(super) fn skip(&mut self) {
        if let Stage::Single { others, one_failed } = &mut self.stage {
            let (others, one_failed) = (core::mem::take(others), *one_failed);
            self.single(others, one_failed);
            return;
        }
        match self.now.then.pop_front() {
            Some(places) => self.now.places = places,
            None => self.now = self.ahead.pop_front().unwrap_or_default(),
        }
    }

    /// The handler failed without a word on which of them did it. Returns
    /// those to give back as failed.
    pub(super) fn failed(&mut self) -> Places {
        let Part { mut places, then } = core::mem::take(&mut self.now);
        match &mut self.stage {
            Stage::Whole if places.len() > 1 => {
                self.single(places, false);
                return Vec::new();
            }
            Stage::Single {
                others,
                one_failed: true,
            } => {
                places.append(others);
                return places;
            }
            Stage::Single { others, .. } => {
                let others = core::mem::take(others);
                // Those after it in its lane go back with it.
                let lane = places.first().and_then(|&place| self.lane(place));
                let others = others.into_iter();
                let others = others.filter(|&at| lane.is_none() || self.lane(at) != lane);
                self.single(others.collect(), true);
                return places;
            }
            Stage::Whole | Stage::Halves => {}
        }
        if places.len() > 1 {
            self.divide(&places, then);
            places.clear();
        }
        self.skip();
        places
    }

    fn lane(&self, place: usize) -> Option<L> {
        self.lanes.get(place).copied().flatten()
    }

    /// Has the handler take the first of `places` by itself.
    fn single(&mut self, mut places: Places, one_failed: bool) {
        let others = places.split_off(places.len().min(1));
        self.now = Part::of(places);
        self.stage = Stage::Single { others, one_failed };
    }

    /// Divides messages that failed together, before those in `then`.
    fn divide(&mut self, places: &[usize], mut then: VecDeque<Places>) {
        let groups = self.groups(places);
        if groups.len() > 1 {
            self.ahead.extend(halves(groups, places.len()));
            return;
        }
        // They are of one lane and keep their order.
        let (first, rest) = places.split_at(places.len().div_ceil(2));
        if !rest.is_empty() {
            then.push_front(rest.to_vec());
        }
        self.ahead.push_front(Part {
            places: first.to_vec(),
            then,
        });
    }

    /// The messages by lane. One without a lane is by itself.
    fn groups(&self, places: &[usize]) -> Vec<Places> {
        let mut groups: Vec<Places> = Vec::new();
        let mut known = HashMap::new();
        for &place in places {
            let lane = self.lane(place);
            let at = lane.map_or(groups.len(), |lane| {
                *known.entry(lane).or_insert(groups.len())
            });
            match groups.get_mut(at) {
                Some(group) => group.push(place),
                None => groups.push(vec![place]),
            }
        }
        groups
    }
}

/// Divides several groups of `all` messages in two parts of about the same
/// size, and neither of them empty.
fn halves(groups: Vec<Places>, all: usize) -> [Part; 2] {
    let mut parts = [Part::default(), Part::default()];
    for (at, group) in groups.into_iter().enumerate() {
        // It goes where it leaves the two closer to each other, which for the
        // last one is never the first part.
        let first = at == 0 || 2 * parts[0].places.len() + group.len() <= all;
        let to = usize::from(!first || !parts[1].places.is_empty());
        parts[to].places.extend(group);
    }
    for part in &mut parts {
        part.places.sort_unstable();
    }
    parts
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proptest::prelude::*;

    use super::*;

    /// What a handler was called with, and what came of each message.
    #[derive(Debug, Default)]
    struct Went {
        calls: Vec<Places>,
        done: Places,
        blamed: Places,
    }

    /// Runs a handler that does all or nothing, and fails if one of `bad` is
    /// among what it has.
    fn run(lanes: &[Option<u8>], bad: &BTreeSet<usize>) -> Went {
        let mut search = Search::new(lanes.to_vec());
        let mut went = Went::default();
        let mut held = BTreeSet::new();
        while !search.now().is_empty() {
            let now: Places = search.now().to_vec();
            // What goes back with one before it in its lane is not run.
            let open: Places = now
                .iter()
                .copied()
                .filter(|at| !held.contains(at))
                .collect();
            assert_eq!(open, now, "those are never asked for");
            went.calls.push(now.clone());
            if now.iter().any(|at| bad.contains(at)) {
                for blamed in search.failed() {
                    if held.contains(&blamed) {
                        continue;
                    }
                    went.blamed.push(blamed);
                    if let Some(lane) = lanes[blamed] {
                        let after = (blamed..lanes.len()).filter(|&at| lanes[at] == Some(lane));
                        held.extend(after);
                    }
                }
            } else {
                went.done.extend(&now);
                search.known();
            }
        }
        went
    }

    #[test]
    fn one_bad_message_is_found_in_a_few_tries() {
        for size in [2, 3, 10, 500] {
            for bad in 0..size {
                let went = run(&vec![None; size], &BTreeSet::from([bad]));
                assert_eq!(went.blamed, [bad]);
                assert_eq!(went.done.len(), size - 1);
                let most = 2 * size.next_power_of_two().ilog2() as usize + 2;
                assert!(went.calls.len() <= most, "{size}: {}", went.calls.len());
            }
        }
    }

    #[test]
    fn when_nothing_goes_well_it_ends_soon() {
        let all: BTreeSet<_> = (0..500).collect();
        let went = run(&[None; 500], &all);
        let sizes: Vec<_> = went.calls.iter().map(Vec::len).collect();
        assert_eq!(sizes, [500, 1, 1]);
        assert_eq!(went.blamed, (0..500).collect::<Vec<_>>());
        let went = run(&[None; 2], &all);
        assert_eq!(went.calls, [vec![0, 1], vec![0], vec![1]]);
        assert_eq!(went.blamed, [0, 1]);
        // The rest of the lane waits for the first one anyway.
        let went = run(&[Some(0); 500], &all);
        assert_eq!((went.calls.len(), went.blamed), (2, vec![0]));
        let went = run(&[None], &all);
        assert_eq!((went.calls.len(), went.blamed), (1, vec![0]));
    }

    #[test]
    fn the_first_one_may_be_the_bad_one() {
        let went = run(&[None; 500], &BTreeSet::from([0]));
        let sizes: Vec<_> = went.calls.iter().map(Vec::len).collect();
        assert_eq!(sizes, [500, 1, 1, 498]);
        assert_eq!((went.blamed, went.done.len()), (vec![0], 499));
    }

    #[test]
    fn messages_of_a_lane_are_tried_in_their_order() {
        let went = run(&[Some(0); 9], &BTreeSet::from([6]));
        assert_eq!(
            went.calls,
            [
                vec![0, 1, 2, 3, 4, 5, 6, 7, 8],
                vec![0],
                vec![1, 2, 3, 4],
                vec![5, 6, 7, 8],
                vec![5, 6],
                vec![5],
                vec![6],
            ]
        );
        assert_eq!((went.done.len(), went.blamed), (6, vec![6]));
    }

    #[test]
    fn a_lane_stays_together() {
        let lanes = [3, 1, 2, 1, 3, 1, 2].map(Some);
        let went = run(&lanes, &BTreeSet::from([2]));
        assert_eq!(went.calls[1..4], [vec![0], vec![1, 3, 5], vec![2, 4, 6]]);
        assert_eq!(went.blamed, [2]);
        assert_eq!(went.done, [0, 1, 3, 5, 4]);
    }

    proptest! {
        /// Nobody else pays for a bad message: it is blamed only after it
        /// failed by itself, unless nothing went well, and the rest is done.
        #[test]
        fn every_message_is_done_or_blamed(
            lanes in prop::collection::vec(prop::option::of(0u8..6), 1..80),
            bad in prop::collection::btree_set(0usize..80, 0..6),
        ) {
            let bad: BTreeSet<_> = bad.into_iter().filter(|&at| at < lanes.len()).collect();
            let went = run(&lanes, &bad);
            let found = bad.len();
            let most = 3 * found * (lanes.len().next_power_of_two().ilog2() as usize + 1) + 2;
            prop_assert!(went.calls.len() <= most, "{went:?}");
            let done: BTreeSet<_> = went.done.iter().copied().collect();
            prop_assert_eq!(done.len(), went.done.len(), "twice: {:?}", &went);
            prop_assert!(done.is_disjoint(&bad));
            let alone = |at: &usize| went.calls.contains(&vec![*at]);
            if went.done.is_empty() && went.calls.len() >= 3 {
                let singles: Vec<_> = went.calls[1..].concat();
                prop_assert!(singles.len() == 2 && singles.iter().all(|at| bad.contains(at)));
                return Ok(());
            }
            for blamed in &went.blamed {
                prop_assert!(bad.contains(blamed) && alone(blamed), "{went:?}");
            }
            for at in (0..lanes.len()).filter(|at| !done.contains(at) && !bad.contains(at)) {
                // It waits for one before it in its lane.
                let waits = went.blamed.iter().any(|&b| b < at && lanes[b] == lanes[at]);
                prop_assert!(waits && lanes[at].is_some(), "{at}: {went:?}");
            }
            // A lane goes forward only.
            for lane in 0..6 {
                let of_lane = went.done.iter().filter(|&&at| lanes[at] == Some(lane));
                prop_assert!(of_lane.is_sorted());
            }
        }
    }
}
