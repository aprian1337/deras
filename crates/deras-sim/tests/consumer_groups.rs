// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Members of a consumer group come, go, hang and crash while connections
//! break and the node loses power: every record is handled, and no
//! partition has two members (issue #200).

use deras_sim::scenario::{self, GroupPlant, GroupTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 64;

/// The invariants hold on every CI seed, the seeds reach every case the
/// scenario is for, and every run is pinned: a change to what the
/// scenario does on any seed shows here. If a change is intended, review
/// it with `cargo insta review` and say why in the commit.
#[test]
fn every_partition_has_one_member_and_every_record_is_handled() {
    let mut total = GroupTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::consumer_groups(seed);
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
        total.records += t.records;
        total.handled += t.handled;
        total.again += t.again;
        total.taken += t.taken;
        total.given_up += t.given_up;
        total.committed += t.committed;
        total.fenced += t.fenced;
        total.left += t.left;
        total.died += t.died;
        total.hung += t.hung;
        total.replaced += t.replaced;
        total.cuts += t.cuts;
        total.crashes += t.crashes;
        total.halts += t.halts;
    }
    for (what, count) in [
        ("records handled again", total.again),
        ("partitions given up", total.given_up),
        ("members fenced", total.fenced),
        ("members that left", total.left),
        ("members that died", total.died),
        ("members that hung", total.hung),
        ("members that were replaced", total.replaced),
        ("cuts", total.cuts),
        ("crashes", total.crashes),
        ("crashes in a write", total.halts),
    ] {
        assert!(count >= 30, "too few {what}: {total:?}");
    }
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    GroupTally {
        records: 52493,
        handled: 46451,
        again: 869,
        taken: 2268,
        given_up: 179,
        committed: 10383,
        fenced: 77,
        left: 295,
        died: 513,
        hung: 654,
        replaced: 302,
        cuts: 2110,
        crashes: 436,
        halts: 46,
    }
    digest 97522323b3023d44
    ");
}

#[test]
fn a_seed_replays_exactly() {
    let first = scenario::consumer_groups(7);
    assert_eq!(first, scenario::consumer_groups(7));
    let other = scenario::consumer_groups(8);
    assert_ne!(first.outcome.trace, other.outcome.trace);
}

/// Each planted flaw fails the run on most seeds: the checks are live.
#[test]
fn planted_flaws_are_caught() {
    for plant in [
        GroupPlant::LostJournals,
        GroupPlant::EagerCommits,
        GroupPlant::MadeUpEpochs,
    ] {
        let caught = (0..8)
            .filter(|&seed| {
                let run = scenario::consumer_groups_with(seed, plant);
                run.outcome.result.is_err()
            })
            .count();
        assert!(caught >= 6, "{plant:?} caught on {caught} of 8 seeds");
    }
}
