// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The partition log scenario holds its invariants and replays from a seed (issue #79).

use deras_sim::scenario::{self, LogTally, Plant};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 256;

/// What the CI seeds did, added up, and a digest of every run.
struct Seeds {
    total: LogTally,
    digest: u64,
}

/// Runs the CI seeds once, failing on the first broken invariant, adds up
/// what they did, and folds each run's trace, steps and tally into a digest.
fn ci_seeds() -> Seeds {
    let mut total = LogTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::partition_log(seed);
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
        total.rounds += t.rounds;
        total.round_fsyncs += t.round_fsyncs;
        total.largest_group = total.largest_group.max(t.largest_group);
        total.crashes += t.crashes;
        total.tail_reads += t.tail_reads;
        total.cold_reads += t.cold_reads;
        total.segment_hits += t.segment_hits;
        total.segment_evictions += t.segment_evictions;
    }
    Seeds { total, digest }
}

/// The invariants hold on every CI seed, the seeds reach what #79 asks for
/// (crashes, commits that sync many appends at once, and tail reads from
/// memory), and every run is pinned: a change to what the scenario does on
/// any seed shows here. If a change is intended, review it with
/// `cargo insta review` and say why in the commit.
#[test]
fn fixed_seeds_hold_every_invariant_and_cover_the_log() {
    let Seeds { total, digest } = ci_seeds();
    assert!(total.crashes > 100, "{total:?}");
    assert!(total.largest_group >= 16, "{total:?}");
    assert!(
        total.appends > total.round_fsyncs * 3 / 2,
        "group commit syncs many appends at once: {total:?}"
    );
    assert!(total.tail_reads > 1000, "{total:?}");
    assert!(total.cold_reads > 1000, "{total:?}");
    assert!(total.segment_hits > 1000, "{total:?}");
    assert!(total.segment_evictions > 1000, "{total:?}");
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    LogTally {
        appends: 58375,
        rounds: 40741,
        round_fsyncs: 28362,
        largest_group: 64,
        crashes: 639,
        tail_reads: 36936,
        cold_reads: 15986,
        segment_hits: 44157,
        segment_evictions: 39852,
    }
    digest df33a4ad605ff254
    ");
}

/// Each planted bug fails the runs that meet it, with the check that
/// catches it, and the plain run passes on the same seeds.
#[test]
fn planted_bugs_are_caught() {
    // Each plant, the check that must catch it, and other checks it may
    // trip first: a short read planted for the read-back stays armed when
    // the tail cache answers every read, and then fails the next recovery.
    let cases: [(Plant, &str, &[&str]); 8] = [
        (Plant::FailWithoutCrash, "failed with no fault", &[]),
        (Plant::FailRecovery, "recovery failed", &[]),
        (
            Plant::FailReadBack,
            "reading back after recovery",
            &["recovery failed: read"],
        ),
        (Plant::FlipReadByte, "which the model does not hold", &[]),
        (Plant::DropReadBatch, "which the model does not hold", &[]),
        (
            Plant::MiscountReadBytes,
            "which the model does not hold",
            &[],
        ),
        (
            Plant::ReadPastCommitted,
            "which the model does not hold",
            &[],
        ),
        (Plant::ColdTail, "reading the newest batch", &[]),
    ];
    for (plant, expected, also) in cases {
        let mut caught = 0;
        for seed in 0..32 {
            let run = scenario::partition_log_with(seed, plant);
            if let Err(violation) = run.outcome.result {
                let message = &violation.message;
                assert!(
                    message.contains(expected) || also.iter().any(|m| message.contains(m)),
                    "{plant:?} on seed {seed}: {violation}"
                );
                caught += usize::from(message.contains(expected));
            }
        }
        assert!(caught > 0, "{plant:?} was never caught by its check");
    }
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
    seed 0: trace f3226dc32f5b9dc3, 432 steps, Ok(())
    seed 1: trace 709adf5387dacb12, 173 steps, Ok(())
    seed 2: trace a314c4dde861ae7c, 223 steps, Ok(())
    seed 3: trace f3ef8d049dc8e254, 209 steps, Ok(())
    ");
}

/// A seed a nightly run found: halts armed while recovering interrupt the
/// closing of the log over and over.
#[test]
fn a_log_closes_after_many_interruptions() {
    let run = scenario::partition_log(24_974_589_156);
    assert!(run.outcome.result.is_ok(), "{:?}", run.outcome.result);
}
