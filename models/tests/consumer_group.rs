// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Visits every state of the consumer-group model (ADR 0019), and shows that
//! each planted flaw is seen.

use deras_models::consumer_group::{ConsumerGroup, Flaw};
use stateright::{Checker, Model};

/// A partition that two members want.
const ONE: ConsumerGroup = ConsumerGroup {
    partitions: 1,
    members: 2,
    records: 1,
    joins: 2,
    silences: 1,
    crashes: 1,
    flaw: None,
};

/// One partition for each member.
const TWO: ConsumerGroup = ConsumerGroup {
    partitions: 2,
    members: 2,
    records: 1,
    joins: 2,
    silences: 0,
    crashes: 0,
    flaw: None,
};

#[test]
fn a_partition_has_one_member_at_a_time() {
    let checker = ONE.checker().threads(2).spawn_bfs().join();
    checker.assert_no_discovery("every rule holds");
    for reached in ["all is committed", "a commit can come too late"] {
        checker.assert_any_discovery(reached);
    }
    // As many as when this was written: a model that shrinks checks less.
    assert_eq!(checker.unique_state_count(), 94_922);
}

#[test]
fn partitions_move_between_members() {
    let checker = TWO.checker().threads(2).spawn_bfs().join();
    checker.assert_no_discovery("every rule holds");
    for reached in ["all is committed", "everybody reads"] {
        checker.assert_any_discovery(reached);
    }
    assert_eq!(checker.unique_state_count(), 760_237);
}

#[test]
fn every_planted_flaw_is_seen() {
    for flaw in [
        Flaw::ReuseEpochs,
        Flaw::AnyEpoch,
        Flaw::CommitFirst,
        Flaw::LoseOffsets,
    ] {
        let model = ConsumerGroup {
            flaw: Some(flaw),
            ..ONE
        };
        let checker = model.checker().threads(2).spawn_bfs().join();
        assert!(
            checker.discovery("every rule holds").is_some(),
            "{flaw:?} went unseen"
        );
    }
}
