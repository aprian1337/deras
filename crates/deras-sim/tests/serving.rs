// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Clients talk to a node of two shards through the server's own sessions
//! and engines while their connections are cut, their bytes arrive in
//! pieces, and the node crashes, and every acknowledged batch is kept once
//! (issue #88).

use deras_sim::scenario::{self, ServingPlant, ServingTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 64;

/// The invariants hold on every CI seed, the seeds reach every case the
/// scenario is for, and every run is pinned: a change to what the
/// scenario does on any seed shows here. If a change is intended, review
/// it with `cargo insta review` and say why in the commit.
#[test]
fn clients_through_cut_connections_and_crashes_lose_and_repeat_nothing() {
    let mut total = ServingTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::serving(seed);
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
        total.acked += t.acked;
        total.forwarded += t.forwarded;
        total.retries += t.retries;
        total.woken += t.woken;
        total.fetched += t.fetched;
        total.cuts += t.cuts;
        total.crashes += t.crashes;
        total.refused += t.refused;
        total.file_reads += t.file_reads;
        total.waits += t.waits;
    }
    for (what, count) in [
        ("forwarded", total.forwarded),
        ("retries", total.retries),
        ("woken", total.woken),
        ("cuts", total.cuts),
        ("crashes", total.crashes),
        ("file reads", total.file_reads),
        ("waits for a commit", total.waits),
    ] {
        assert!(count >= 50, "too few {what}: {total:?}");
    }
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    ServingTally {
        requests: 64240,
        acked: 38966,
        forwarded: 19246,
        retries: 866,
        woken: 19085,
        fetched: 77743,
        cuts: 1627,
        crashes: 172,
        refused: 0,
        file_reads: 81,
        waits: 7783,
    }
    digest 6484876d28c548c7
    ");
}

#[test]
fn a_seed_replays_exactly() {
    let first = scenario::serving(7);
    assert_eq!(first, scenario::serving(7));
    assert_ne!(first.outcome.trace, scenario::serving(8).outcome.trace);
}

/// Each planted flaw fails the run on most seeds: the checks are live.
#[test]
fn planted_flaws_are_caught() {
    for plant in [ServingPlant::PlainRetries, ServingPlant::NoSync] {
        let caught = (0..8)
            .filter(|&seed| scenario::serving_with(seed, plant).outcome.result.is_err())
            .count();
        assert!(caught >= 7, "{plant:?} caught on {caught} of 8 seeds");
    }
}
