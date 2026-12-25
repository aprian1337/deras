// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The retention scenario holds its invariants and replays from a seed (issue #83).

use deras_sim::scenario::{self, RetentionPlant, RetentionTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 128;

/// Runs the CI seeds once, failing on the first broken invariant, adds up
/// what they did, and folds each run's trace, steps and tally into a digest.
fn ci_seeds() -> (RetentionTally, u64) {
    let mut total = RetentionTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::retention(seed);
        assert!(
            run.outcome.result.is_ok(),
            "seed {seed} failed: {:?}\nreplay with: cargo xtask sim --seed {seed}",
            run.outcome.result
        );
        let t = run.tally;
        let line = format!("{} {} {t:?}", run.outcome.trace, run.outcome.steps);
        for byte in line.bytes() {
            digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        total.appends += t.appends;
        total.steps += t.steps;
        total.removed_by_size += t.removed_by_size;
        total.removed_by_time += t.removed_by_time;
        total.throttled += t.throttled;
        total.waited_for_retention += t.waited_for_retention;
        total.reads_below_start += t.reads_below_start;
        total.crashes += t.crashes;
        total.segment_hits += t.segment_hits;
        total.segment_misses += t.segment_misses;
        total.segment_evictions += t.segment_evictions;
    }
    (total, digest)
}

/// The invariants hold on every CI seed, the seeds reach what #83 asks for
/// (deletions by size and by time, the budget holding retention back,
/// producers arriving during a deletion, reads below the start, and
/// crashes), and every run is pinned: a change to what the scenario does on
/// any seed shows here. If a change is intended, review it with
/// `cargo insta review` and say why in the commit.
#[test]
fn fixed_seeds_hold_every_invariant_and_cover_retention() {
    let (total, digest) = ci_seeds();
    assert!(total.removed_by_size > 1000, "{total:?}");
    assert!(total.removed_by_time > 1000, "{total:?}");
    assert!(total.throttled > 1000, "{total:?}");
    assert!(total.waited_for_retention > 100, "{total:?}");
    assert!(total.reads_below_start > 1000, "{total:?}");
    assert!(total.crashes > 100, "{total:?}");
    assert!(total.segment_hits > 1000, "{total:?}");
    assert!(total.segment_evictions > 100, "{total:?}");
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    RetentionTally {
        appends: 76500,
        steps: 59388,
        removed_by_size: 3986,
        removed_by_time: 2371,
        throttled: 2966,
        waited_for_retention: 873,
        reads_below_start: 3795,
        crashes: 194,
        segment_hits: 10120,
        segment_misses: 20506,
        segment_evictions: 19078,
    }
    digest 1fe8ddb9f35ae320
    ");
}

/// Each planted bug fails the runs that meet it, with the check that
/// catches it, and the plain run passes on the same seeds. Which seeds fail,
/// and how, is pinned too, so a check that gets weaker shows here even when
/// it still catches its bug on some seed. If a change is intended, review it
/// with `cargo insta review` and say why in the commit.
#[test]
fn planted_bugs_are_caught() {
    let cases = [
        (RetentionPlant::RetainFirst, "while a producer"),
        (RetentionPlant::RetainOnce, "while a producer"),
        (RetentionPlant::IgnoreBudget, "more than the budget"),
        (RetentionPlant::FastClock, "was not due by its reason"),
        (
            RetentionPlant::FlipReadByte,
            "which the model does not hold",
        ),
        (RetentionPlant::StopEarly, "is due under"),
    ];
    let mut lines = Vec::new();
    for (plant, expected) in cases {
        let mut caught = Vec::new();
        // FNV-1a, 64 bits, over every violation.
        let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
        for seed in 0..32 {
            let run = scenario::retention_with(seed, plant);
            if let Err(violation) = run.outcome.result {
                assert!(
                    violation.message.contains(expected),
                    "{plant:?} on seed {seed}: {violation}"
                );
                caught.push(seed);
                for byte in violation.to_string().bytes() {
                    digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
                }
            }
        }
        assert!(!caught.is_empty(), "{plant:?} was never caught");
        lines.push(format!("{plant:?}: {caught:?} {digest:016x}"));
    }
    insta::assert_snapshot!(lines.join("\n"), @"
    RetainFirst: [0, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 28, 29, 30, 31] d75b6a93132de41c
    RetainOnce: [0, 2, 4, 8, 10, 15, 20, 21, 23, 26, 31] cad99dea62804491
    IgnoreBudget: [1, 3, 4, 6, 7, 11, 13, 14, 20, 22, 23, 24, 25, 27, 29] 0d798b6e9c09eadb
    FastClock: [1, 3, 6, 7, 9, 10, 12, 13, 14, 15, 16, 17, 18, 20, 21, 22, 23, 24, 25, 26, 27] c2cae87598e3a22c
    FlipReadByte: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31] 40cf143121be0934
    StopEarly: [0, 1, 2, 3, 4, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21, 22, 23, 24, 25, 26, 27, 29] 5e4666e51059178c
    ");
}

/// The file system halts with the last change retention makes, which itself
/// succeeds (#204).
#[test]
fn a_crash_right_after_the_last_change_is_recovered_from() {
    let run = scenario::retention(24_974_400_284);
    assert!(run.outcome.result.is_ok(), "{:?}", run.outcome.result);
}

#[test]
fn a_seed_replays_identically() {
    for seed in [0, 1, 42, u64::MAX] {
        assert_eq!(scenario::retention(seed), scenario::retention(seed));
    }
}

/// Pins the outcome of a few seeds, so that a seed from an older failure
/// report still replays the same run. If a change is intended, review it
/// with `cargo insta review` and say why in the commit.
#[test]
fn scenario_outcomes_are_pinned() {
    let lines: Vec<String> = (0..4)
        .map(|seed| {
            let run = scenario::retention(seed);
            format!(
                "seed {seed}: trace {}, {} steps, {:?}",
                run.outcome.trace, run.outcome.steps, run.outcome.result
            )
        })
        .collect();
    insta::assert_snapshot!(lines.join("\n"), @"
    seed 0: trace 1fd9cef1e86a4d93, 1029 steps, Ok(())
    seed 1: trace 881bf20e9e7cf166, 451 steps, Ok(())
    seed 2: trace 9ac8cc1b9d6fbaa1, 806 steps, Ok(())
    seed 3: trace c03ee952fc596eb4, 728 steps, Ok(())
    ");
}

/// Seeds a nightly run found: a crash keeps a new segment but none of its
/// batches, and retention then deletes every segment before it.
#[test]
fn an_empty_active_segment_outlives_all_others() {
    for seed in [24_974_492_512, 24_975_166_059, 24_974_945_443] {
        let run = scenario::retention(seed);
        assert!(run.outcome.result.is_ok(), "{:?}", run.outcome.result);
    }
}
