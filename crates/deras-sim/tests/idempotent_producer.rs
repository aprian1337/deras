// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Producers that retry batches whose answers were dropped, across
//! crashes, restarts and fenced instances, never write a batch twice or
//! leave one out (issue #86).

use deras_sim::scenario::{self, ProducerPlant, ProducerTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 64;

/// The invariants hold on every CI seed, the seeds reach every case the
/// scenario is for, and every run is pinned: a change to what the
/// scenario does on any seed shows here. If a change is intended, review
/// it with `cargo insta review` and say why in the commit.
#[test]
fn retries_never_write_a_batch_twice_or_leave_a_gap() {
    let mut total = ProducerTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::idempotent_producer(seed);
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
        total.sent += t.sent;
        total.appended += t.appended;
        total.duplicates += t.duplicates;
        total.dropped += t.dropped;
        total.acked += t.acked;
        total.full += t.full;
        total.fenced += t.fenced;
        total.expired += t.expired;
        total.evicted += t.evicted;
        total.crashes += t.crashes;
        total.restarts += t.restarts;
        total.replayed += t.replayed;
    }
    for (what, count) in [
        ("duplicates", total.duplicates),
        ("full", total.full),
        ("fenced", total.fenced),
        ("expired", total.expired),
        ("evicted", total.evicted),
        ("crashes", total.crashes),
    ] {
        assert!(count >= 50, "too few {what}: {total:?}");
    }
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @r"
    ProducerTally {
        sent: 39262,
        appended: 29379,
        duplicates: 4682,
        dropped: 4881,
        acked: 28015,
        full: 5201,
        fenced: 624,
        expired: 91,
        evicted: 1763,
        crashes: 764,
        restarts: 573,
        replayed: 49754,
    }
    digest af90d131267858fe
    ");
}

#[test]
fn a_seed_replays_exactly() {
    let first = scenario::idempotent_producer(7);
    assert_eq!(first, scenario::idempotent_producer(7));
    assert_ne!(
        first.outcome.trace,
        scenario::idempotent_producer(8).outcome.trace
    );
}

/// Each planted flaw fails the run on most seeds: the checks are live.
#[test]
fn planted_flaws_are_caught() {
    for plant in [ProducerPlant::Bypass, ProducerPlant::ShortExpiry] {
        let caught = (0..8)
            .filter(|&seed| {
                scenario::idempotent_producer_with(seed, plant)
                    .outcome
                    .result
                    .is_err()
            })
            .count();
        assert!(caught >= 7, "{plant:?} caught on {caught} of 8 seeds");
    }
}
