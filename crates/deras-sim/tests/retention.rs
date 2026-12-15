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
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @r"
    RetentionTally {
        appends: 76500,
        steps: 59388,
        removed_by_size: 3986,
        removed_by_time: 2371,
        throttled: 2966,
        waited_for_retention: 873,
        reads_below_start: 3795,
        crashes: 194,
    }
    digest bcaf2059e591041b
    ");
}

/// Each planted bug fails the runs that meet it, with the check that
/// catches it, and the plain run passes on the same seeds.
#[test]
fn planted_bugs_are_caught() {
    let cases = [
        (RetentionPlant::RetainFirst, "retention steps"),
        (RetentionPlant::IgnoreBudget, "more than the budget"),
        (RetentionPlant::FastClock, "was not due by its reason"),
    ];
    for (plant, expected) in cases {
        let mut caught = 0;
        for seed in 0..32 {
            let run = scenario::retention_with(seed, plant);
            if let Err(violation) = run.outcome.result {
                assert!(
                    violation.message.contains(expected),
                    "{plant:?} on seed {seed}: {violation}"
                );
                caught += 1;
            }
        }
        assert!(caught > 0, "{plant:?} was never caught");
    }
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
    seed 0: trace dcf0ed15e116c90e, 1029 steps, Ok(())
    seed 1: trace f7b7c1533f79ce88, 451 steps, Ok(())
    seed 2: trace dab71bc17fab3c77, 806 steps, Ok(())
    seed 3: trace 7166e4ba1437bd1b, 728 steps, Ok(())
    ");
}
