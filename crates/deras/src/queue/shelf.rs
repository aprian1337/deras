// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A map by offset for messages, which come in order and go in about the
//! same: it keeps them next to each other, and mostly knows where one is.

use std::collections::VecDeque;
use std::ops::Range;

/// Empty places that are kept at least, for messages that go out of order.
const GAPS: usize = 32;

/// Values by offset, in order.
#[derive(Debug)]
pub(super) struct Shelf<V> {
    /// By offset. The first and the last hold a value.
    places: VecDeque<(u64, Option<V>)>,
    len: usize,
}

impl<V> Default for Shelf<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> Shelf<V> {
    pub(super) const fn new() -> Self {
        Self {
            places: VecDeque::new(),
            len: 0,
        }
    }

    pub(super) const fn len(&self) -> usize {
        self.len
    }

    /// Where `offset` is, or belongs.
    fn find(&self, offset: u64) -> Result<usize, usize> {
        let (Some(&(first, _)), Some(&(last, _))) = (self.places.front(), self.places.back())
        else {
            return Err(0);
        };
        if offset > last {
            return Err(self.places.len());
        }
        // Without gaps in the offsets, this is it, counted from either end.
        let from = |far: u64| usize::try_from(far).unwrap_or(usize::MAX);
        let is_there = |&at: &usize| self.places.get(at).is_some_and(|&(it, _)| it == offset);
        let guess = Some(from(offset.saturating_sub(first))).filter(is_there);
        let guess = guess.or_else(|| {
            let end = (self.places.len() - 1).checked_sub(from(last - offset));
            end.filter(is_there)
        });
        guess.map_or_else(
            || self.places.binary_search_by_key(&offset, |&(at, _)| at),
            Ok,
        )
    }

    pub(super) fn get(&self, offset: u64) -> Option<&V> {
        self.places.get(self.find(offset).ok()?)?.1.as_ref()
    }

    pub(super) fn get_mut(&mut self, offset: u64) -> Option<&mut V> {
        let at = self.find(offset).ok()?;
        self.places.get_mut(at)?.1.as_mut()
    }

    /// Puts `value` at `offset`, and returns what was there.
    pub(super) fn insert(&mut self, offset: u64, value: V) -> Option<V> {
        let before = match self.find(offset) {
            Ok(at) => self.places.get_mut(at)?.1.replace(value),
            Err(at) => {
                self.places.insert(at, (offset, Some(value)));
                None
            }
        };
        self.len += usize::from(before.is_none());
        before
    }

    pub(super) fn remove(&mut self, offset: u64) -> Option<V> {
        let at = self.find(offset).ok()?;
        let value = self.places.get_mut(at)?.1.take()?;
        self.len -= 1;
        while self
            .places
            .front()
            .is_some_and(|(_, value)| value.is_none())
        {
            self.places.pop_front();
        }
        while self.places.back().is_some_and(|(_, value)| value.is_none()) {
            self.places.pop_back();
        }
        if self.places.len() > 2 * self.len + GAPS {
            self.places.retain(|(_, value)| value.is_some());
        }
        Some(value)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (u64, &V)> {
        let places = self.places.iter();
        places.filter_map(|(offset, value)| Some((*offset, value.as_ref()?)))
    }

    /// Those with an offset in `offsets`.
    pub(super) fn range(&self, offsets: Range<u64>) -> impl Iterator<Item = (u64, &V)> {
        let from = self.find(offsets.start).unwrap_or_else(|at| at);
        let places = self.places.range(from..);
        places
            .take_while(move |(offset, _)| *offset < offsets.end)
            .filter_map(|(offset, value)| Some((*offset, value.as_ref()?)))
    }

    pub(super) fn into_values(self) -> impl Iterator<Item = V> {
        self.places.into_iter().filter_map(|(_, value)| value)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::*;

    #[test]
    fn it_takes_little_more_room_than_it_needs() {
        let mut shelf = Shelf::new();
        for offset in 0..1000 {
            shelf.insert(offset, offset);
        }
        for offset in 1..999 {
            assert_eq!(shelf.remove(offset), Some(offset));
            let (places, most) = (shelf.places.len(), 2 * shelf.len() + GAPS);
            assert!(places <= most, "{places} for {}", shelf.len());
            assert!(places == 1000 || most < 1000, "too soon");
        }
        assert_eq!((shelf.len(), shelf.remove(500)), (2, None));
        assert!(shelf.places.len() <= 4 + GAPS, "{}", shelf.places.len());
        assert_eq!(shelf.remove(0), Some(0));
        assert_eq!(shelf.places.len(), 1);
        assert_eq!(shelf.remove(999), Some(999));
        assert_eq!((shelf.places.len(), shelf.len()), (0, 0));
    }

    proptest! {
        /// It does what a tree does.
        #[test]
        fn it_is_a_map_in_order(
            steps in prop::collection::vec((0_u8..4, 0_u64..90, 0_u64..90), 0..300),
        ) {
            let (mut shelf, mut tree) = (Shelf::new(), BTreeMap::new());
            for (n, (what, offset, other)) in steps.into_iter().enumerate() {
                match what {
                    0 | 1 => prop_assert_eq!(shelf.insert(offset, n), tree.insert(offset, n)),
                    2 => prop_assert_eq!(shelf.remove(offset), tree.remove(&offset)),
                    _ => {
                        let range = offset..offset.max(other);
                        let there: Vec<_> = shelf.range(range.clone()).collect();
                        let expected: Vec<_> = tree.range(range).map(|(&o, v)| (o, v)).collect();
                        prop_assert_eq!(there, expected);
                    }
                }
                prop_assert_eq!(shelf.len(), tree.len());
                prop_assert_eq!(shelf.get(other), tree.get(&other));
                prop_assert_eq!(shelf.get_mut(other), tree.get_mut(&other));
            }
            let all: Vec<_> = shelf.iter().map(|(offset, &v)| (offset, v)).collect();
            prop_assert_eq!(all, tree.iter().map(|(&o, &v)| (o, v)).collect::<Vec<_>>());
            prop_assert!(shelf.into_values().eq(tree.into_values()));
        }
    }
}
