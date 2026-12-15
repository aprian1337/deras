// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The disk-full scenario holds its invariants and replays from a seed (issue #81).

use deras_sim::scenario::{self, DiskPlant, DiskTally};

/// Seeds every pull request runs. `cargo xtask sim` explores far more.
const CI_SEEDS: u64 = 256;

/// The invariants hold on every CI seed, the seeds reach what #81 asks for
/// (writes the guard refuses, writes the file system refuses in the middle,
/// discarded batches, writes that resume, and crashes on a full disk), and
/// every run is pinned: a change to what the scenario does on any seed
/// shows here. If a change is intended, review it with `cargo insta review`
/// and say why in the commit.
#[test]
fn fixed_seeds_hold_every_invariant_and_fill_the_disk() {
    let mut total = DiskTally::default();
    // FNV-1a, 64 bits.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..CI_SEEDS {
        let run = scenario::disk_full(seed);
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
        total.refused_by_guard += t.refused_by_guard;
        total.refused_by_disk += t.refused_by_disk;
        total.discarded += t.discarded;
        total.times_full += t.times_full;
        total.resumes += t.resumes;
        total.reads += t.reads;
        total.crashes += t.crashes;
    }
    assert!(total.refused_by_guard > 1000, "{total:?}");
    assert!(total.refused_by_disk > 1000, "{total:?}");
    assert!(total.discarded > 1000, "{total:?}");
    assert!(total.resumes > 1000, "{total:?}");
    assert!(total.crashes > 100, "{total:?}");
    insta::assert_snapshot!(format!("{total:#?}\ndigest {digest:016x}"), @r"
    DiskTally {
        appends: 44506,
        refused_by_guard: 98444,
        refused_by_disk: 16597,
        discarded: 9528,
        times_full: 17025,
        resumes: 17025,
        reads: 60396,
        crashes: 265,
    }
    digest f76e1abba24cf73d
    ");
}

/// Each planted bug fails the runs that meet it, with the check that
/// catches it, and the plain run passes on the same seeds.
#[test]
fn planted_bugs_are_caught() {
    // Each plant, the check that must catch it, and other checks it may
    // trip first.
    let cases: [(DiskPlant, &str, &[&str]); 4] = [
        (
            DiskPlant::KeepDiscarded,
            "after a refused write the log ends at",
            &[],
        ),
        (
            DiskPlant::AnswerDiscarded,
            "was acknowledged before batch",
            &["batches acknowledged", "nobody was told is written"],
        ),
        (
            DiskPlant::NeverResume,
            "writes did not resume once space returned",
            &[],
        ),
        (
            DiskPlant::BreakOnFull,
            "failed with no fault",
            &[
                "failed after space returned",
                "recovery on a full disk failed",
            ],
        ),
    ];
    for (plant, expected, also) in cases {
        let mut caught = 0;
        for seed in 0..32 {
            let run = scenario::disk_full_with(seed, plant);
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
