// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The stream catalog scenario holds its invariants and replays from a seed (issue #85).

use deras_sim::scenario::{self, CatalogPlant, CatalogTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 128;

/// Runs the CI seeds once, failing on the first broken invariant, adds up
/// what they did, and folds each run's trace, steps and tally into a digest.
fn ci_seeds() -> (CatalogTally, u64) {
    let mut total = CatalogTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::stream_catalog(seed);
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
        total.requests += t.requests;
        total.changes += t.changes;
        total.refusals += t.refusals;
        total.retries_answered += t.retries_answered;
        total.crashes += t.crashes;
        total.recovery_crashes += t.recovery_crashes;
        total.recovered += t.recovered;
        total.quarantined += t.quarantined;
    }
    (total, digest)
}

/// The invariants hold on every CI seed, the seeds reach what #85 asks for
/// (crashes in the middle of changes and of recovery, retries, refusals and
/// directories the node never made), and every run is pinned: a change to
/// what the scenario does on any seed shows here. If a change is intended,
/// review it with `cargo insta review` and say why in the commit.
#[test]
fn fixed_seeds_hold_every_invariant_and_cover_the_catalog() {
    let (total, digest) = ci_seeds();
    assert!(total.crashes > 500, "{total:?}");
    assert!(total.recovery_crashes > 100, "{total:?}");
    assert!(
        total.recovered > 100,
        "crashes cut changes short: {total:?}"
    );
    assert!(total.changes > 1000, "{total:?}");
    assert!(total.refusals > 1000, "{total:?}");
    assert!(total.retries_answered > 1000, "{total:?}");
    assert!(total.quarantined > 100, "{total:?}");
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    CatalogTally {
        requests: 22954,
        changes: 10980,
        refusals: 7246,
        retries_answered: 3335,
        crashes: 1618,
        recovery_crashes: 509,
        recovered: 1052,
        quarantined: 1508,
    }
    digest 0ebbaf5e156f7c9b
    ");
}

/// Each planted bug fails the runs that meet it, with the check that
/// catches it.
#[test]
fn planted_bugs_are_caught() {
    let cases = [
        (CatalogPlant::OtherIds, "other than the catalog planned"),
        (CatalogPlant::WrongRoute, "goes to the wrong partition"),
        (CatalogPlant::LoseQuarantined, "lost what it held"),
        (CatalogPlant::ForgetTokens, "after a crash came to"),
    ];
    for (plant, expected) in cases {
        let mut caught = 0;
        for seed in 0..32 {
            let run = scenario::stream_catalog_with(seed, plant);
            if let Err(violation) = run.outcome.result {
                assert!(
                    violation.message.contains(expected),
                    "{plant:?} on seed {seed}: {violation}"
                );
                caught += 1;
            }
        }
        assert!(caught > 0, "{plant:?} was never caught by its check");
    }
}

#[test]
fn a_seed_replays_identically() {
    for seed in [0, 1, 42, u64::MAX] {
        assert_eq!(
            scenario::stream_catalog(seed),
            scenario::stream_catalog(seed)
        );
    }
}

/// Pins the outcome of a few seeds, so that a seed from an older failure
/// report still replays the same run. If a change is intended, review it
/// with `cargo insta review` and say why in the commit.
#[test]
fn scenario_outcomes_are_pinned() {
    let lines: Vec<String> = (0..4)
        .map(|seed| {
            let run = scenario::stream_catalog(seed);
            format!(
                "seed {seed}: trace {}, {} steps, {:?}",
                run.outcome.trace, run.outcome.steps, run.outcome.result
            )
        })
        .collect();
    insta::assert_snapshot!(lines.join("\n"), @"
    seed 0: trace 47e142abb3f282ac, 150 steps, Ok(())
    seed 1: trace 02a4ac39d033c984, 140 steps, Ok(())
    seed 2: trace bfaef110ee63796a, 197 steps, Ok(())
    seed 3: trace fb990ea361ced23d, 231 steps, Ok(())
    ");
}
