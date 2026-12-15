// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The partition log scenario holds its invariants and replays from a seed (issue #79).

use deras_sim::scenario::{self, LogTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 256;

/// Runs the CI seeds once, failing on the first broken invariant, and adds
/// up what they did.
fn ci_seeds() -> LogTally {
    let mut total = LogTally::default();
    for seed in 0..CI_SEEDS {
        let run = scenario::partition_log(seed);
        assert!(
            run.outcome.result.is_ok(),
            "seed {seed} failed: {:?}\nreplay with: cargo xtask sim --seed {seed}",
            run.outcome.result
        );
        let t = run.tally;
        total.appends += t.appends;
        total.rounds += t.rounds;
        total.round_fsyncs += t.round_fsyncs;
        total.largest_group = total.largest_group.max(t.largest_group);
        total.crashes += t.crashes;
        total.tail_reads += t.tail_reads;
        total.cold_reads += t.cold_reads;
    }
    total
}

/// The invariants hold on every CI seed, and the seeds reach what #79
/// asks for: crashes, commits that sync many appends at once, and tail
/// reads from memory.
#[test]
fn fixed_seeds_hold_every_invariant_and_cover_the_log() {
    let total = ci_seeds();
    assert!(total.crashes > 100, "{total:?}");
    assert!(total.largest_group >= 16, "{total:?}");
    assert!(
        total.appends > total.round_fsyncs * 3 / 2,
        "group commit syncs many appends at once: {total:?}"
    );
    assert!(total.tail_reads > 1000, "{total:?}");
    assert!(total.cold_reads > 1000, "{total:?}");
}

#[test]
fn a_seed_replays_identically() {
    for seed in [0, 1, 42, u64::MAX] {
        assert_eq!(scenario::partition_log(seed), scenario::partition_log(seed));
    }
}

/// Pins the outcome of a few seeds, so that a seed from an older failure
/// report still replays the same run. If a change is intended, review it
/// with `cargo insta review` and say why in the commit.
#[test]
fn scenario_outcomes_are_pinned() {
    let lines: Vec<String> = (0..4)
        .map(|seed| {
            let run = scenario::partition_log(seed);
            format!(
                "seed {seed}: trace {}, {} steps, {:?}",
                run.outcome.trace, run.outcome.steps, run.outcome.result
            )
        })
        .collect();
    insta::assert_snapshot!(lines.join("\n"), @"
    seed 0: trace 2e7d42c69c443f6f, 432 steps, Ok(())
    seed 1: trace 5b4524a79d3fb774, 173 steps, Ok(())
    seed 2: trace a3451813d5dc7ea8, 223 steps, Ok(())
    seed 3: trace 63f640b0bc24c8cb, 209 steps, Ok(())
    ");
}
