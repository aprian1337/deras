// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition holds what its limits, purges and expected publishes say, by
//! a model that remembers every record, through crashes (issue #201).

use deras_sim::scenario::{self, LimitPlant, LimitTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 72;

/// The invariants hold on every CI seed, the seeds reach every case the
/// scenario is for, and every run is pinned: a change to what the
/// scenario does on any seed shows here. If a change is intended, review
/// it with `cargo insta review` and say why in the commit.
#[test]
fn what_is_there_agrees_with_a_model_that_remembers_everything() {
    let mut total = LimitTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::stream_limits(seed);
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
        total.published += t.published;
        total.full += t.full;
        total.expected += t.expected;
        total.outrun += t.outrun;
        total.purges += t.purges;
        total.limited += t.limited;
        total.purged += t.purged;
        total.changes += t.changes;
        total.crashes += t.crashes;
        total.halts += t.halts;
        total.kept_purges += t.kept_purges;
    }
    for (what, count) in [
        ("full streams", total.full),
        ("expectations met", total.expected),
        ("races lost", total.outrun),
        ("purges", total.purges),
        ("messages a limit took", total.limited),
        ("messages a purge took", total.purged),
        ("changed limits", total.changes),
        ("crashes", total.crashes),
        ("crashes in a write", total.halts),
        ("purges a crash cut short", total.kept_purges),
    ] {
        assert!(count >= 5, "too few {what}: {total:?}");
    }
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    LimitTally {
        published: 9816,
        full: 2441,
        expected: 1728,
        outrun: 2802,
        purges: 536,
        limited: 18496,
        purged: 4081,
        changes: 364,
        crashes: 348,
        halts: 171,
        kept_purges: 12,
    }
    digest afa088af4bb8f938
    ");
}

/// Limits by number and by age in one stream: what made way before a crash
/// has to make way after it, though the messages are older then.
#[test]
fn what_made_way_does_not_come_back_with_a_crash() {
    let run = scenario::stream_limits(2362);
    assert!(run.outcome.result.is_ok(), "{:?}", run.outcome.result);
}

#[test]
fn a_seed_replays_exactly() {
    let first = scenario::stream_limits(7);
    assert_eq!(first, scenario::stream_limits(7));
    let other = scenario::stream_limits(8);
    assert_ne!(first.outcome.trace, other.outcome.trace);
}

/// Each planted flaw fails the run on most seeds: the checks are live.
#[test]
fn planted_flaws_are_caught() {
    for plant in [
        LimitPlant::LostCut,
        LimitPlant::BlindPublish,
        LimitPlant::NoLimits,
        LimitPlant::LazyPurge,
    ] {
        let caught = (0..8)
            .filter(|&seed| {
                let run = scenario::stream_limits_with(seed, plant);
                run.outcome.result.is_err()
            })
            .count();
        assert!(caught >= 6, "{plant:?} caught on {caught} of 8 seeds");
    }
}
