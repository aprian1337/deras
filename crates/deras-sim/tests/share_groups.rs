// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumers take messages one by one while connections break, locks run
//! out, and the node loses power: none is lost, and none is settled twice
//! (issue #198).

use deras_sim::scenario::{self, SharePlant, ShareTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 64;

/// The invariants hold on every CI seed, the seeds reach every case the
/// scenario is for, and every run is pinned: a change to what the
/// scenario does on any seed shows here. If a change is intended, review
/// it with `cargo insta review` and say why in the commit.
#[test]
fn every_message_is_settled_once_or_gone_for_a_reason() {
    let mut total = ShareTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::share_groups(seed);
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
        total.messages += t.messages;
        total.handed += t.handed;
        total.again += t.again;
        total.settled += t.settled;
        total.refused += t.refused;
        total.acked += t.acked;
        total.dropped += t.dropped;
        total.letters += t.letters;
        total.left += t.left;
        total.cuts += t.cuts;
        total.crashes += t.crashes;
        total.halts += t.halts;
        total.squeezes += t.squeezes;
        total.no_room += t.no_room;
    }
    for (what, count) in [
        ("messages handed out again", total.again),
        ("settlements refused", total.refused),
        ("dead letters", total.letters),
        ("consumers that left", total.left),
        ("cuts", total.cuts),
        ("crashes", total.crashes),
        ("crashes in a write", total.halts),
        ("settlements with no room", total.no_room),
    ] {
        assert!(count >= 30, "too few {what}: {total:?}");
    }
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @"
    ShareTally {
        messages: 31918,
        handed: 70087,
        again: 23216,
        settled: 63052,
        refused: 6551,
        acked: 34470,
        dropped: 4522,
        letters: 2740,
        left: 485,
        cuts: 1573,
        crashes: 272,
        halts: 66,
        squeezes: 104,
        no_room: 224,
    }
    digest 7a54e562e6732e9b
    ");
}

/// Seeds that the nightly simulation found, where the checks asked for more
/// than the node promises (issue #218):
///
/// - Every delivery of a message was written down and lost to a crash before
///   it was sent, so that it ran out of them and nobody ever got it.
/// - A crash cost a rejection that nobody confirmed, and a late ack counted
///   in its place.
/// - A lock ran out that may have ended before, on a full disk, and took the
///   later messages of its lane back from another consumer.
#[test]
fn seeds_the_nightly_run_found_hold() {
    for seed in [
        24_981_317_534,
        24_981_337_401,
        24_981_419_555,
        24_981_509_536,
        24_981_557_213,
        24_981_579_456,
    ] {
        let result = scenario::share_groups(seed).outcome.result;
        assert!(result.is_ok(), "seed {seed} failed: {result:?}");
    }
}

#[test]
fn a_seed_replays_exactly() {
    let first = scenario::share_groups(7);
    assert_eq!(first, scenario::share_groups(7));
    let other = scenario::share_groups(8);
    assert_ne!(first.outcome.trace, other.outcome.trace);
}

/// Each planted flaw fails the run on most seeds: the checks are live.
#[test]
fn planted_flaws_are_caught() {
    for plant in [
        SharePlant::NoSync,
        SharePlant::LostJournals,
        SharePlant::LostLetter,
    ] {
        let caught = (0..8)
            .filter(|&seed| {
                let run = scenario::share_groups_with(seed, plant);
                run.outcome.result.is_err()
            })
            .count();
        assert!(caught >= 6, "{plant:?} caught on {caught} of 8 seeds");
    }
}
