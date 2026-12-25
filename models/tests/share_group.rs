// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Visits every state of the share-group model (ADR 0017), and shows that
//! each planted flaw is seen.

use deras_models::share_group::{Flaw, ShareGroup};
use stateright::{Checker, Model};

const ONE: ShareGroup = ShareGroup {
    messages: 1,
    consumers: 2,
    max_deliveries: 2,
    max_attempts: 4,
    crashes: 2,
    ordered: false,
    flaw: None,
};

const LANE: ShareGroup = ShareGroup {
    messages: 2,
    consumers: 2,
    max_deliveries: 2,
    max_attempts: 2,
    crashes: 1,
    ordered: true,
    flaw: None,
};

/// The states visited, once every property held in all of them.
fn check(model: ShareGroup) -> usize {
    let checker = model.checker().threads(2).spawn_bfs().join();
    checker.assert_properties();
    checker.unique_state_count()
}

#[test]
fn one_message_is_never_lost_acked_twice_or_delivered_too_often() {
    let states = check(ONE);
    println!("{states}");
    assert!(states > 100, "only {states} states");
}

#[test]
fn a_lane_keeps_its_order() {
    let states = check(LANE);
    println!("{states}");
    assert!(states > 1000, "only {states} states");
}

#[test]
fn every_planted_flaw_is_seen() {
    for (flaw, model) in [
        (Flaw::DeliverFirst, ONE),
        (Flaw::AnswerFirst, ONE),
        (Flaw::AnyAttempt, ONE),
        (Flaw::DropFirst, ONE),
        (Flaw::SkipAhead, LANE),
        (Flaw::LeaveOut, LANE),
        (Flaw::LeaveOpen, LANE),
    ] {
        let model = ShareGroup {
            flaw: Some(flaw),
            ..model
        };
        let checker = model.checker().threads(2).spawn_bfs().join();
        assert!(
            checker.discovery("every rule holds").is_some(),
            "{flaw:?} went unseen"
        );
    }
}
