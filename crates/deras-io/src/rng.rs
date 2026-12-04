// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

/// A source of random numbers.
///
/// State machines own their generator and seed it from their inputs, so that
/// a run is reproducible (ADR 0002). Drivers seed production generators from
/// the operating system and simulation generators from the run's seed.
pub trait Rng {
    /// Returns the next 64 random bits.
    fn next_u64(&mut self) -> u64;

    /// Returns a uniformly distributed number in `0..bound`, or 0 if `bound` is 0.
    ///
    /// Uses Lemire's multiply-and-reject method, so the result is unbiased.
    fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            return 0;
        }
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let product = u128::from(self.next_u64()) * u128::from(bound);
            // The low 64 bits decide rejection; truncation is the point.
            #[expect(clippy::cast_possible_truncation, reason = "taking the low 64 bits")]
            let low = product as u64;
            if low >= threshold {
                return (product >> 64) as u64;
            }
        }
    }

    /// Returns `true` with probability `numerator / denominator`.
    ///
    /// Always `false` when `denominator` is 0; always `true` when `numerator >= denominator`.
    fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
        denominator != 0 && self.below(denominator) < numerator
    }

    /// Fills `dest` with random bytes.
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

/// A fast, seedable generator: xoshiro256** seeded through `SplitMix64`.
///
/// The output sequence for a seed is part of this crate's contract and never
/// changes, because recorded simulation seeds must replay identically across
/// versions. It is not cryptographically secure.
///
/// ```
/// use deras_io::{Rng, SeededRng};
///
/// let mut a = SeededRng::new(42);
/// let mut b = SeededRng::new(42);
/// assert_eq!(a.next_u64(), b.next_u64());
/// assert!(a.below(10) < 10);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeededRng {
    s: [u64; 4],
}

impl SeededRng {
    /// Creates a generator whose whole output is determined by `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        let mut sm = SplitMix64(seed);
        Self {
            s: [sm.next(), sm.next(), sm.next(), sm.next()],
        }
    }

    /// Derives an independent generator, for example one per simulated node.
    #[must_use]
    pub fn fork(&mut self) -> Self {
        Self::new(self.next_u64())
    }
}

impl Rng for SeededRng {
    fn next_u64(&mut self) -> u64 {
        let [s0, s1, s2, s3] = &mut self.s;
        let result = s1.wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = *s1 << 17;
        *s2 ^= *s0;
        *s3 ^= *s1;
        *s1 ^= *s2;
        *s0 ^= *s3;
        *s2 ^= t;
        *s3 = s3.rotate_left(45);
        result
    }
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn below_rejects_with_the_right_threshold() {
        // With this bound almost half of all draws are rejected, so a wrong
        // threshold changes which values come out. Pinned like the raw sequence.
        let mut rng = SeededRng::new(3);
        let values: Vec<u64> = (0..6).map(|_| rng.below((1 << 63) + 1)).collect();
        assert_eq!(values, PINNED_BELOW);
    }

    #[test]
    fn splitmix_matches_the_reference_sequence() {
        // Reference outputs of SplitMix64 for seed 0 (Vigna, prng.di.unimi.it).
        let mut sm = SplitMix64(0);
        assert_eq!(sm.next(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(sm.next(), 0x6E78_9E6A_A1B9_65F4);
        assert_eq!(sm.next(), 0x06C4_5D18_8009_454F);
    }

    #[test]
    fn sequence_for_a_seed_never_changes() {
        // Pinned outputs: changing them breaks replay of recorded simulation seeds.
        let mut rng = SeededRng::new(0);
        let first: Vec<u64> = (0..3).map(|_| rng.next_u64()).collect();
        assert_eq!(first, PINNED_SEED_0);
    }

    const PINNED_BELOW: [u64; 6] = [
        6_370_013_938_770_462_304,
        5_908_316_944_864_129_655,
        2_013_115_070_431_952_552,
        4_924_926_734_617_779_701,
        3_684_811_182_836_072_513,
        6_600_011_444_345_363_059,
    ];

    // Cross-checked against an independent Python implementation of the reference algorithm.
    const PINNED_SEED_0: [u64; 3] = [
        11_091_344_671_253_066_420,
        13_793_997_310_169_335_082,
        1_900_383_378_846_508_768,
    ];

    #[test]
    fn below_stays_in_range_and_covers_it() {
        let mut rng = SeededRng::new(7);
        let mut seen = [false; 5];
        for _ in 0..1_000 {
            let v = rng.below(5);
            assert!(v < 5);
            seen[usize::try_from(v).unwrap_or(0)] = true;
        }
        assert!(seen.iter().all(|s| *s));
        assert_eq!(rng.below(0), 0);
    }

    #[test]
    fn chance_respects_its_edges() {
        let mut rng = SeededRng::new(1);
        assert!((0..100).all(|_| !rng.chance(0, 10)));
        assert!((0..100).all(|_| rng.chance(10, 10)));
        assert!((0..100).all(|_| !rng.chance(1, 0)));
    }

    #[test]
    fn fill_bytes_handles_partial_chunks() {
        let mut a = SeededRng::new(3);
        let mut b = SeededRng::new(3);
        let mut buf = [0u8; 11];
        a.fill_bytes(&mut buf);
        let first = b.next_u64().to_le_bytes();
        assert_eq!(buf[..8], first);
        assert_eq!(buf[8..], b.next_u64().to_le_bytes()[..3]);
    }

    #[test]
    fn forks_are_independent_and_reproducible() {
        let mut parent_a = SeededRng::new(9);
        let mut parent_b = SeededRng::new(9);
        let mut child_a = parent_a.fork();
        let mut child_b = parent_b.fork();
        assert_eq!(child_a.next_u64(), child_b.next_u64());
        assert_ne!(child_a.next_u64(), parent_a.next_u64());
    }
}
