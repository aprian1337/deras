// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The storage fault scenario holds its invariants under every disk fault
//! and replays from a seed (issue #80).

use deras_sim::scenario::{self, DiskFault, FaultPlant, FaultTally};

/// Seeds every pull request runs for each fault. `cargo xtask sim` explores
/// far more.
const CI_SEEDS: u64 = 128;

/// What the CI seeds of one fault did, added up; each run's trace, steps
/// and tally are folded into `digest`.
fn ci_seeds(fault: DiskFault, digest: &mut u64) -> FaultTally {
    let mut total = FaultTally::default();
    for seed in 0..CI_SEEDS {
        let run = scenario::storage_faults_with(seed, fault);
        assert!(
            run.outcome.result.is_ok(),
            "{fault} on seed {seed} failed: {:?}",
            run.outcome.result,
        );
        let t = run.tally;
        // FNV-1a, 64 bits.
        let line = format!("{} {} {t:?}", run.outcome.trace, run.outcome.steps);
        for byte in line.bytes() {
            *digest = (*digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        total.acked += t.acked;
        total.kept += t.kept;
        total.damaged += t.damaged;
        total.cut += t.cut;
        total.damages += t.damages;
        total.detected += t.detected;
        total.scrubbed += t.scrubbed;
    }
    total
}

/// Every fault, on every CI seed: no acknowledged batch before the last
/// recovery point is lost, no damaged batch is served, damage is reported
/// rather than taken for the end of the log, and the log goes on after it.
/// The seeds reach what #80 asks for, and every run is pinned: a change to
/// what the scenario does on any seed shows here. If a change is intended,
/// review it with `cargo insta review` and say why in the commit.
#[test]
fn every_fault_holds_every_invariant() {
    // FNV-1a offset basis.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    let mut lines = Vec::new();
    for fault in DiskFault::ALL {
        let t = ci_seeds(fault, &mut digest);
        assert_eq!(t.kept + t.damaged + t.cut, t.acked, "{fault}: {t:?}");
        assert!(t.scrubbed > 0, "{fault}: {t:?}");
        match fault {
            DiskFault::BitFlip => {
                assert!(t.damaged > 0, "flips must be found: {t:?}");
                assert_eq!(t.cut, 0, "a flip at rest cuts nothing: {t:?}");
            }
            DiskFault::TornWrite | DiskFault::FailedFsync => {
                assert_eq!((t.damaged, t.cut, t.damages), (0, 0, 0), "{fault}: {t:?}");
            }
            DiskFault::MisdirectedWrite | DiskFault::LostWrite => {
                assert!(t.detected > CI_SEEDS / 2, "{fault}: {t:?}");
            }
        }
        lines.push(format!(
            "{fault}: acked {}, kept {}, damaged {}, cut {}, damages {}, detected in {} runs, \
             scrubbed {} bytes",
            t.acked, t.kept, t.damaged, t.cut, t.damages, t.detected, t.scrubbed
        ));
    }
    lines.push(format!("digest {digest:016x}"));
    insta::assert_snapshot!(lines.join("\n"), @"
    bit flip: acked 13587, kept 13532, damaged 55, cut 0, damages 35, detected in 91 runs, scrubbed 30158454 bytes
    torn write: acked 12315, kept 12315, damaged 0, cut 0, damages 0, detected in 128 runs, scrubbed 28252134 bytes
    misdirected write: acked 13587, kept 13080, damaged 397, cut 110, damages 103, detected in 108 runs, scrubbed 29530774 bytes
    lost write: acked 13587, kept 13354, damaged 129, cut 104, damages 71, detected in 91 runs, scrubbed 29871560 bytes
    failed fsync: acked 12315, kept 12315, damaged 0, cut 0, damages 0, detected in 123 runs, scrubbed 27384734 bytes
    digest 0f4caf3a5298bec8
    ");
}

/// Each planted bug fails runs with the check that catches it, so the
/// checks above are not vacuous.
#[test]
fn planted_bugs_are_caught() {
    let cases = [
        (FaultPlant::FlipReadByte, "returned other bytes"),
        (
            FaultPlant::HideDamage,
            "neither read back nor reported damaged",
        ),
        (
            FaultPlant::ForgetDamage,
            "refused with damage the log does not report",
        ),
    ];
    for (plant, expected) in cases {
        let mut caught = 0;
        for seed in 0..32 {
            let run = scenario::storage_faults_planted(seed, DiskFault::BitFlip, plant);
            if let Err(violation) = run.outcome.result {
                // Hidden damage may also leave a flip unreported.
                assert!(
                    violation.message.contains(expected)
                        || violation.message.contains("no damage was reported"),
                    "{plant:?} on seed {seed}: {violation}"
                );
                caught += usize::from(violation.message.contains(expected));
            }
        }
        assert!(caught > 0, "{plant:?} was never caught by its check");
    }
}

#[test]
fn a_seed_replays_identically() {
    for seed in [0, 1, 42, u64::MAX] {
        assert_eq!(
            scenario::storage_faults(seed),
            scenario::storage_faults(seed)
        );
    }
}
