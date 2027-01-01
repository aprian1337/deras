// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A replay of a log larger than the segment cache leaves reads of recent
//! data served from memory (issue #82).

use deras_sim::scenario::{self, ReplayPlant, ReplayTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 32;

/// The invariants hold on every CI seed, the seeds do enough reads of
/// both kinds, and every run is pinned: a change to what the scenario does
/// on any seed shows here. If a change is intended, review it with
/// `cargo insta review` and say why in the commit.
#[test]
fn a_replay_larger_than_the_cache_leaves_recent_reads_in_memory() {
    let mut total = ReplayTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::cold_reads(seed);
        assert!(
            run.outcome.result.is_ok(),
            "seed {seed} failed: {:?}\nreplay with: cargo xtask sim --seed {seed}",
            run.outcome.result
        );
        let t = run.tally;
        assert!(t.log_bytes >= 8 * t.cache_bytes, "seed {seed}: {t:?}");
        assert_eq!(t.hot_file_reads, 0, "seed {seed}: {t:?}");
        let line = format!("{} {} {t:?}", run.outcome.trace, run.outcome.steps);
        for byte in line.bytes() {
            digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        total.log_bytes += t.log_bytes;
        total.cache_bytes += t.cache_bytes;
        total.replay_reads += t.replay_reads;
        total.hot_reads += t.hot_reads;
        total.evictions += t.evictions;
    }
    assert!(total.hot_reads > 5_000, "{total:?}");
    assert!(total.replay_reads > 5_000, "{total:?}");
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    ReplayTally {
        log_bytes: 101452038,
        cache_bytes: 12677120,
        replay_reads: 13712,
        hot_reads: 13703,
        hot_file_reads: 0,
        evictions: 14825,
    }
    digest 72556c5c82d0062d
    ");
}

#[test]
fn a_seed_replays_exactly() {
    let first = scenario::cold_reads(7);
    assert_eq!(first, scenario::cold_reads(7));
    assert_ne!(first.outcome.trace, scenario::cold_reads(8).outcome.trace);
}

/// Each planted flaw fails the run on most seeds: the checks are live. A
/// cache too small for the recent data is caught by a hot read that reads
/// a file, and the tally says so.
#[test]
fn planted_flaws_are_caught() {
    for plant in [ReplayPlant::SmallCache, ReplayPlant::FlipByte] {
        let caught = (0..8)
            .filter(|&seed| {
                let run = scenario::cold_reads_with(seed, plant);
                let hot = run.tally.hot_file_reads == 1;
                run.outcome.result.is_err() && (plant != ReplayPlant::SmallCache || hot)
            })
            .count();
        assert!(caught >= 6, "{plant:?} caught on {caught} of 8 seeds");
    }
}

/// Seeds a nightly run found: the smallest caches with the widest index
/// intervals and large batches.
#[test]
fn the_smallest_cache_has_recent_data_to_read() {
    for seed in [24_974_602_902, 24_975_052_568, 24_974_904_417] {
        let run = scenario::cold_reads(seed);
        assert!(run.outcome.result.is_ok(), "{:?}", run.outcome.result);
    }
}
