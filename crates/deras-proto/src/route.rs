// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Which partition of a stream a message goes to (PLAN 5.20).
//!
//! Each partition owns a contiguous range of the 64-bit key-hash space. A
//! message with a key goes to the partition whose range holds the key's
//! hash; one without a key goes wherever [`Spread`] sends it. The ranges are
//! stored with the stream as the start of each one, so splitting a partition
//! in two later only adds a start, and the way keys hash is stored beside
//! them as a [`HashVersion`], so every node and SDK keeps placing a key in
//! the same partition for the life of the stream.
//!
//! ```
//! use core::num::NonZeroU32;
//!
//! use deras_proto::route::{HashVersion, Router, even_starts};
//!
//! let starts: Vec<u64> = even_starts(NonZeroU32::new(4).unwrap()).collect();
//! assert_eq!(starts, [0, 1 << 62, 1 << 63, 3 << 62]);
//!
//! let router = Router::new(HashVersion::Xxh3, &starts)?;
//! let partition = router.partition_of_key(b"customer-42");
//! assert!(partition < 4);
//! // The same key always lands in the same partition.
//! assert_eq!(router.partition_of_key(b"customer-42"), partition);
//! # Ok::<_, deras_proto::route::RangeError>(())
//! ```

use core::fmt;
use core::num::NonZeroU32;

/// How a key is hashed into the key-hash space.
///
/// The version is stored with each stream and never changes for it, so a
/// later version can hash differently without moving the keys of existing
/// streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum HashVersion {
    /// `xxh3_64` of the key bytes with seed 0, the hash of the segment
    /// chain (ADR 0006).
    Xxh3,
}

impl HashVersion {
    /// The version new streams get.
    pub const CURRENT: Self = Self::Xxh3;

    /// The version as stored: 1 for [`HashVersion::Xxh3`].
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Xxh3 => 1,
        }
    }

    /// The version stored as `code`, or `None` if this build does not know
    /// it.
    #[must_use]
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Xxh3),
            _ => None,
        }
    }

    /// The hash of `key`.
    #[must_use]
    pub fn hash(self, key: &[u8]) -> u64 {
        match self {
            Self::Xxh3 => twox_hash::XxHash3_64::oneshot(key),
        }
    }
}

impl fmt::Display for HashVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Xxh3 => f.write_str("xxh3"),
        }
    }
}

/// The start of the range that partition `index` of `count` owns when the
/// key-hash space is divided evenly: `ceil(index * 2^64 / count)`. The range
/// ends where the next one starts, and the last one at `u64::MAX`.
///
/// Ranges differ in size by at most one hash value. `index` must be below
/// `count`; a larger one gives a start past the last partition's.
#[must_use]
pub const fn even_start(index: u32, count: NonZeroU32) -> u64 {
    let count = count.get() as u128;
    let start = ((index as u128) << 64).div_ceil(count);
    if start >> 64 == 0 {
        #[expect(clippy::cast_possible_truncation, reason = "checked to fit just above")]
        let start = start as u64;
        start
    } else {
        u64::MAX
    }
}

/// The starts of `count` even ranges, in partition order; see
/// [`even_start`].
pub fn even_starts(count: NonZeroU32) -> impl ExactSizeIterator<Item = u64> {
    (0..count.get()).map(move |index| even_start(index, count))
}

/// A list of range starts that cannot route keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RangeError {
    /// No ranges at all.
    #[error("a stream needs at least one partition range")]
    Empty,
    /// The first range does not start at hash 0, so some keys have no
    /// partition.
    #[error("the first partition range starts at {start}, not at 0")]
    FirstNotZero {
        /// Where it starts.
        start: u64,
    },
    /// A range starts at or before the one before it.
    #[error("partition range {index} does not start after range {}", index - 1)]
    NotRising {
        /// The partition whose range is out of order.
        index: u32,
    },
    /// More ranges than partition indexes.
    #[error("more partition ranges than a stream can have")]
    TooMany,
}

/// Routes keys of one stream to its partitions.
///
/// Built over the stream's range starts, which it borrows, or keeps after
/// [`Router::into_owned`]: partition `i` owns the hashes from `starts[i]`
/// up to `starts[i + 1]`, and the last one
/// up to `u64::MAX`. When the ranges are the even ones of [`even_starts`],
/// as every range is until partitions split, routing is a multiplication;
/// otherwise a binary search.
#[derive(Clone, Copy, Debug)]
pub struct Router<S> {
    version: HashVersion,
    starts: S,
    /// The partition count when the ranges are even.
    even: Option<NonZeroU32>,
}

impl<'a> Router<&'a [u64]> {
    /// A router over `starts`, which must begin at 0 and rise strictly.
    ///
    /// # Errors
    ///
    /// [`RangeError`] if `starts` is empty, does not begin at 0, does not
    /// rise strictly, or has more than `u32::MAX` entries.
    pub fn new(version: HashVersion, starts: &'a [u64]) -> Result<Self, RangeError> {
        let count = u32::try_from(starts.len()).map_err(|_| RangeError::TooMany)?;
        let count = NonZeroU32::new(count).ok_or(RangeError::Empty)?;
        match starts.first() {
            Some(&0) => {}
            Some(&start) => return Err(RangeError::FirstNotZero { start }),
            None => return Err(RangeError::Empty),
        }
        let mut even = true;
        for (index, pair) in (1_u32..).zip(starts.windows(2)) {
            if pair[1] <= pair[0] {
                return Err(RangeError::NotRising { index });
            }
            even &= pair[1] == even_start(index, count);
        }
        Ok(Self {
            version,
            starts,
            even: even.then_some(count),
        })
    }

    /// The same router with its own copy of the starts, for a client that
    /// routes many messages by one stream's metadata.
    #[must_use]
    pub fn into_owned(self) -> Router<Box<[u64]>> {
        Router {
            version: self.version,
            starts: self.starts.into(),
            even: self.even,
        }
    }
}

impl<S: AsRef<[u64]>> Router<S> {
    /// How keys are hashed.
    #[must_use]
    pub const fn version(&self) -> HashVersion {
        self.version
    }

    /// The number of partitions.
    #[must_use]
    pub fn partitions(&self) -> NonZeroU32 {
        // `new` checked the count fits and is not zero.
        NonZeroU32::new(u32::try_from(self.starts.as_ref().len()).unwrap_or(u32::MAX))
            .unwrap_or(NonZeroU32::MIN)
    }

    /// The first and last hash, inclusive, of each partition's range, in
    /// partition order, as `PartitionMetadata` carries them.
    pub fn ranges(&self) -> impl ExactSizeIterator<Item = (u64, u64)> + '_ {
        let starts = self.starts.as_ref();
        (0..starts.len()).map(move |i| {
            // Starts rise strictly, so the next one is above zero.
            let last = starts.get(i + 1).map_or(u64::MAX, |&next| next - 1);
            (starts[i], last)
        })
    }

    /// The partition whose range holds `hash`.
    #[must_use]
    pub fn partition_of_hash(&self, hash: u64) -> u32 {
        if let Some(count) = self.even {
            // The largest i with ceil(i * 2^64 / n) <= hash is
            // floor(hash * n / 2^64), which is below n.
            #[expect(clippy::cast_possible_truncation, reason = "below n, a u32")]
            let partition = ((u128::from(hash) * u128::from(count.get())) >> 64) as u32;
            partition
        } else {
            // At least one start, 0, is at or below any hash.
            let after = self.starts.as_ref().partition_point(|&start| start <= hash);
            u32::try_from(after.saturating_sub(1)).unwrap_or(u32::MAX)
        }
    }

    /// The partition `key` goes to.
    #[must_use]
    pub fn partition_of_key(&self, key: &[u8]) -> u32 {
        self.partition_of_hash(self.version.hash(key))
    }
}

/// Spreads messages without a key over a stream's partitions, one batch at
/// a time in turn, so every partition gets an equal share.
///
/// Each producer keeps its own, starting where it likes; the SDK starts at a
/// random partition so producers that start together do not all begin with
/// the same one.
///
/// ```
/// use core::num::NonZeroU32;
///
/// use deras_proto::route::Spread;
///
/// let three = NonZeroU32::new(3).unwrap();
/// let mut spread = Spread::starting_at(2);
/// let order: Vec<u32> = (0..5).map(|_| spread.next(three)).collect();
/// assert_eq!(order, [2, 0, 1, 2, 0]);
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Spread {
    next: u32,
}

impl Spread {
    /// A spread whose first batch goes to partition `first`, or to `first`
    /// modulo the partition count.
    #[must_use]
    pub const fn starting_at(first: u32) -> Self {
        Self { next: first }
    }

    /// The partition the next batch goes to, of `partitions`. A partition
    /// count that changes, as when partitions are added, is taken as it
    /// comes.
    pub fn next(&mut self, partitions: NonZeroU32) -> u32 {
        // At most the partition count, which the next call takes modulo.
        let partition = self.next % partitions;
        self.next = partition + 1;
        partition
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn count(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }

    /// The reference: the even partition of a hash, by its definition.
    fn reference(hash: u64, n: u32) -> u32 {
        let n128 = u128::from(n);
        // Partition i owns [i * 2^64 / n, (i + 1) * 2^64 / n), rounded up.
        (0..n)
            .find(|&i| {
                let lo = (u128::from(i) << 64).div_ceil(n128);
                let hi = (u128::from(i + 1) << 64).div_ceil(n128);
                lo <= u128::from(hash) && u128::from(hash) < hi
            })
            .unwrap()
    }

    #[test]
    fn hash_versions_round_trip_and_unknown_ones_are_refused() {
        assert_eq!(
            HashVersion::from_code(HashVersion::CURRENT.code()),
            Some(HashVersion::Xxh3)
        );
        assert_eq!(HashVersion::Xxh3.code(), 1);
        assert_eq!(HashVersion::from_code(0), None);
        assert_eq!(HashVersion::from_code(2), None);
        assert_eq!(HashVersion::Xxh3.to_string(), "xxh3");
    }

    /// Pinned so a dependency upgrade that changed the hash would fail here
    /// instead of moving every key of every stream. The first two are the
    /// reference implementation's published values.
    #[test]
    fn xxh3_keys_hash_as_pinned() {
        let cases: [(&[u8], u64); 3] = [
            (b"", 0x2d06_8005_38d3_94c2),
            (b"a", 0xe6c6_32b6_1e96_4e1f),
            (b"customer-42", 0xf409_25ac_7f7b_5e61),
        ];
        for (key, hash) in cases {
            assert_eq!(HashVersion::Xxh3.hash(key), hash, "{key:?}");
        }
    }

    #[test]
    fn even_starts_divide_the_space() {
        assert_eq!(even_starts(count(1)).collect::<Vec<_>>(), [0]);
        assert_eq!(even_starts(count(2)).collect::<Vec<_>>(), [0, 1 << 63]);
        assert_eq!(
            even_starts(count(3)).collect::<Vec<_>>(),
            [0, 0x5555_5555_5555_5556, 0xaaaa_aaaa_aaaa_aaab]
        );
        let max = count(u32::MAX);
        assert_eq!(even_start(u32::MAX - 1, max), 0xffff_fffe_ffff_ffff);
        assert_eq!(even_start(u32::MAX, max), u64::MAX, "past the last clamps");
    }

    #[test]
    fn a_key_goes_where_its_hash_does() {
        let starts: Vec<u64> = even_starts(count(4)).collect();
        let router = Router::new(HashVersion::Xxh3, &starts).unwrap();
        // Its hash is in the table above, in the last quarter.
        assert_eq!(router.partition_of_key(b"customer-42"), 3);
    }

    #[test]
    fn routers_refuse_ranges_that_leave_keys_out() {
        let v = HashVersion::Xxh3;
        assert_eq!(Router::new(v, &[]).err(), Some(RangeError::Empty));
        assert_eq!(
            Router::new(v, &[5]).err(),
            Some(RangeError::FirstNotZero { start: 5 })
        );
        assert_eq!(
            Router::new(v, &[0, 9, 9]).err(),
            Some(RangeError::NotRising { index: 2 })
        );
        assert_eq!(
            Router::new(v, &[0, 9, 3]).err(),
            Some(RangeError::NotRising { index: 2 })
        );
        assert_eq!(
            RangeError::NotRising { index: 2 }.to_string(),
            "partition range 2 does not start after range 1"
        );
    }

    #[test]
    fn edges_of_each_range_route_to_their_partition() {
        for n in [1, 2, 3, 7, 100, 4096] {
            let starts: Vec<u64> = even_starts(count(n)).collect();
            let router = Router::new(HashVersion::Xxh3, &starts).unwrap();
            assert!(router.even.is_some());
            assert_eq!(router.partitions().get(), n);
            for (i, &start) in (0_u32..).zip(&starts) {
                assert_eq!(router.partition_of_hash(start), i, "n {n}");
                if start > 0 {
                    assert_eq!(router.partition_of_hash(start - 1), i - 1, "n {n}");
                }
            }
            assert_eq!(router.partition_of_hash(u64::MAX), n - 1);
        }
    }

    #[test]
    fn ranges_cover_the_space_without_gaps() {
        let starts: Vec<u64> = even_starts(count(4)).collect();
        let router = Router::new(HashVersion::Xxh3, &starts).unwrap();
        let ranges: Vec<_> = router.ranges().collect();
        assert_eq!(
            ranges,
            [
                (0, (1 << 62) - 1),
                (1 << 62, (1 << 63) - 1),
                (1 << 63, (3 << 62) - 1),
                (3 << 62, u64::MAX),
            ]
        );
        let one = Router::new(HashVersion::Xxh3, &[0]).unwrap();
        assert_eq!(one.ranges().collect::<Vec<_>>(), [(0, u64::MAX)]);
    }

    #[test]
    fn uneven_ranges_route_by_search() {
        // As after the second partition of four split in two.
        let starts = [0, 1 << 62, 3 << 61, 1 << 63, 3 << 62];
        let router = Router::new(HashVersion::Xxh3, &starts).unwrap();
        assert!(router.even.is_none());
        let owned = router.into_owned();
        assert_eq!(owned.partition_of_hash(3 << 61), 2);
        assert_eq!(owned.partitions(), router.partitions());
        assert_eq!(owned.version(), router.version());
        assert!(owned.ranges().eq(router.ranges()));
        assert_eq!(router.partition_of_hash(0), 0);
        assert_eq!(router.partition_of_hash((1 << 62) - 1), 0);
        assert_eq!(router.partition_of_hash(1 << 62), 1);
        assert_eq!(router.partition_of_hash(3 << 61), 2);
        assert_eq!(router.partition_of_hash((1 << 63) + 5), 3);
        assert_eq!(router.partition_of_hash(u64::MAX), 4);
    }

    #[test]
    fn spread_takes_partitions_in_turn_and_follows_a_new_count() {
        let mut spread = Spread::default();
        let order: Vec<u32> = (0..4).map(|_| spread.next(count(2))).collect();
        assert_eq!(order, [0, 1, 0, 1]);
        let mut spread = Spread::starting_at(7);
        assert_eq!(spread.next(count(4)), 3);
        assert_eq!(spread.next(count(4)), 0);
        // Partitions added: the turn goes on over the new count.
        assert_eq!(spread.next(count(6)), 1);
        let mut spread = Spread::starting_at(u32::MAX);
        assert_eq!(spread.next(count(u32::MAX)), 0);
        assert_eq!(spread.next(count(u32::MAX)), 1);
    }

    proptest! {
        /// The fast path, the search, and the definition agree.
        #[test]
        fn routing_matches_the_reference(hash: u64, n in 1_u32..2000) {
            let starts: Vec<u64> = even_starts(count(n)).collect();
            let router = Router::new(HashVersion::Xxh3, &starts).unwrap();
            let fast = router.partition_of_hash(hash);
            let slow = Router { even: None, ..router }.partition_of_hash(hash);
            prop_assert_eq!(fast, slow);
            prop_assert_eq!(fast, reference(hash, n));
        }

        /// Splitting a range leaves every hash outside it where it was.
        #[test]
        fn a_split_moves_only_the_keys_of_the_split_range(
            hash: u64,
            n in 1_u32..64,
            split in any::<prop::sample::Index>(),
        ) {
            let starts: Vec<u64> = even_starts(count(n)).collect();
            let i = split.index(starts.len());
            let end = starts.get(i + 1).map_or(1_u128 << 64, |&s| u128::from(s));
            let middle = u64::try_from(u128::midpoint(u128::from(starts[i]), end)).unwrap();
            prop_assume!(middle > starts[i]);
            let mut after = starts.clone();
            after.insert(i + 1, middle);
            let before = Router::new(HashVersion::Xxh3, &starts).unwrap().partition_of_hash(hash);
            let now = Router::new(HashVersion::Xxh3, &after).unwrap().partition_of_hash(hash);
            let i = u32::try_from(i).unwrap();
            match before.cmp(&i) {
                core::cmp::Ordering::Less => prop_assert_eq!(now, before),
                core::cmp::Ordering::Greater => prop_assert_eq!(now, before + 1),
                core::cmp::Ordering::Equal => prop_assert!(now == i || now == i + 1),
            }
        }

        /// Even ranges hold within one hash value of each other's share.
        #[test]
        fn even_ranges_differ_by_at_most_one(n in 1_u32..100_000) {
            let starts: Vec<u128> = even_starts(count(n)).map(u128::from).collect();
            let mut sizes = starts.windows(2).map(|w| w[1] - w[0]).collect::<Vec<_>>();
            sizes.push((1_u128 << 64) - starts[starts.len() - 1]);
            let (lo, hi) = (sizes.iter().min().unwrap(), sizes.iter().max().unwrap());
            prop_assert!(hi - lo <= 1);
        }
    }
}
