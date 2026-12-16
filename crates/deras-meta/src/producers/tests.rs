// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use proptest::prelude::*;

use super::*;

fn identity(id: u64, epoch: u16) -> ProducerIdentity {
    ProducerIdentity::new(
        ProducerId::new(id).expect("an id"),
        ProducerEpoch::new(epoch).expect("an epoch"),
    )
}

/// Plans an `InitProducerId`, writes its changes as the store does, and
/// returns the answer.
fn init(
    ids: &mut ProducerIds,
    log: &mut Vec<ProducerChange>,
    name: Option<&str>,
    current: Option<ProducerIdentity>,
    wall_ms: i64,
) -> Result<ProducerIdentity, ProducerIdError> {
    let plan = ids.plan_init(name, current, wall_ms)?;
    for change in &plan.changes {
        ids.apply(change).expect("a planned change fits");
        log.push(change.clone());
    }
    if let Some(id) = plan.issued {
        ids.issued(id);
    }
    Ok(plan.producer)
}

fn replayed(limits: ProducerIdLimits, log: &[ProducerChange]) -> ProducerIds {
    let mut ids = ProducerIds::new(limits);
    for change in log {
        ids.apply(change).expect("the log fits");
    }
    ids.finish_replay();
    ids
}

#[test]
fn unnamed_producers_get_fresh_ids_with_one_write_per_block() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let mut log = Vec::new();
    for expected in 0..=(2 * ID_BLOCK) {
        let producer = init(&mut ids, &mut log, None, None, 0).expect("issued");
        assert_eq!(producer, identity(expected, 0));
    }
    assert_eq!(
        log,
        [
            ProducerChange::Reserve { end: ID_BLOCK },
            ProducerChange::Reserve { end: 2 * ID_BLOCK },
            ProducerChange::Reserve { end: 3 * ID_BLOCK },
        ]
    );
    // An unnamed producer bumping its epoch gets a fresh ID too.
    let bumped = init(&mut ids, &mut log, None, Some(identity(3, 0)), 0).expect("issued");
    assert_eq!(bumped, identity(2 * ID_BLOCK + 1, 0));
}

#[test]
fn after_a_restart_no_id_is_issued_twice() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let mut log = Vec::new();
    for _ in 0..5 {
        init(&mut ids, &mut log, None, None, 0).expect("issued");
    }
    let mut ids = replayed(ProducerIdLimits::DEFAULT, &log);
    let producer = init(&mut ids, &mut log, None, None, 0).expect("issued");
    assert_eq!(
        producer,
        identity(ID_BLOCK, 0),
        "the rest of the block is skipped"
    );
}

#[test]
fn a_name_keeps_its_id_and_each_init_fences_the_instance_before() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let mut log = Vec::new();
    let first = init(&mut ids, &mut log, Some("orders-writer"), None, 10).expect("new");
    assert_eq!(first, identity(0, 0));
    let second = init(&mut ids, &mut log, Some("orders-writer"), None, 20).expect("bumped");
    assert_eq!(second, identity(0, 1));
    // The first instance asks to bump the epoch it holds: a newer one took
    // the name, so it is fenced.
    let fenced = init(
        &mut ids,
        &mut log,
        Some("orders-writer"),
        Some(identity(0, 0)),
        30,
    );
    let Err(error) = fenced else {
        panic!("not fenced: {fenced:?}");
    };
    assert_eq!(error.code(), ErrorCode::PRODUCER_FENCED);
    assert_eq!(
        error.to_string(),
        "producer orders-writer is now at producer 0, epoch 1; a newer instance took the name \
         over, so this one must stop"
    );
    // The holder of the current identity bumps it.
    let third = init(&mut ids, &mut log, Some("orders-writer"), Some(second), 40).expect("bumped");
    assert_eq!(third, identity(0, 2));
    // Its answer was lost, and it asks again with what it held: the same
    // answer, with nothing written.
    let before = log.len();
    let again = init(&mut ids, &mut log, Some("orders-writer"), Some(second), 50).expect("same");
    assert_eq!((again, log.len()), (third, before));
    assert_eq!(replayed(ProducerIdLimits::DEFAULT, &log).named, ids.named);
}

#[test]
fn a_spent_epoch_moves_the_name_to_a_fresh_id() {
    let mut log = Vec::new();
    let name = ProducerName::new("p").expect("a name");
    let spent = ProducerIdentity::new(ProducerId::new(0).expect("an id"), ProducerEpoch::MAX);
    let snapshot = ProducerIdSnapshot {
        reserved_end: 1,
        named: vec![NamedProducer::new(name.clone(), spent, None, 0)],
    };
    let mut ids = ProducerIds::restore(ProducerIdLimits::DEFAULT, snapshot).expect("fits");
    ids.finish_replay();
    let moved = init(&mut ids, &mut log, Some("p"), None, 1).expect("moved");
    assert_eq!(moved, identity(1, 0));
    assert_eq!(ids.named(&name), Some(moved));
    assert_eq!(ids.named_len(), 1);
}

#[test]
fn names_are_bounded_and_the_longest_idle_makes_room_after_the_wait() {
    let limits = ProducerIdLimits::DEFAULT
        .with_max_named(2)
        .with_forget_after_ms(1_000);
    let mut ids = ProducerIds::new(limits);
    let mut log = Vec::new();
    init(&mut ids, &mut log, Some("a"), None, 0).expect("new");
    init(&mut ids, &mut log, Some("b"), None, 500).expect("new");
    let full = init(&mut ids, &mut log, Some("c"), None, 999);
    assert_eq!(full, Err(ProducerIdError::Full { max: 2 }));
    assert_eq!(
        full.map_err(|e| e.code()),
        Err(ErrorCode::TOO_MANY_PRODUCERS)
    );
    // Known names still bump at the limit.
    init(&mut ids, &mut log, Some("b"), None, 999).expect("bumped");
    let c = init(&mut ids, &mut log, Some("c"), None, 1_000).expect("room made");
    assert_eq!(c, identity(2, 0));
    let a = ProducerName::new("a").expect("a name");
    assert_eq!(ids.named(&a), None, "the longest idle was forgotten");
    assert_eq!(replayed(limits, &log).named, ids.named);
}

#[test]
fn names_follow_the_rules() {
    assert_eq!(ProducerName::new(""), Err(ProducerNameError::Empty));
    assert_eq!(
        ProducerName::new(&"x".repeat(256)),
        Err(ProducerNameError::TooLong { len: 256 })
    );
    assert_eq!(
        ProducerName::new("a b"),
        Err(ProducerNameError::InvalidByte { at: 1, byte: b' ' })
    );
    assert_eq!(
        ProducerName::new("app:orders/1").map(|n| n.to_string()),
        Ok("app:orders/1".into())
    );
    let ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let refused = ids.plan_init(Some("é"), None, 0).map(|_| ());
    assert_eq!(
        refused.map_err(|e| e.code()),
        Err(ErrorCode::INVALID_REQUEST)
    );
}

#[test]
fn changes_that_do_not_follow_are_refused() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    ids.apply(&ProducerChange::Reserve { end: 10 })
        .expect("fits");
    let back = ids.apply(&ProducerChange::Reserve { end: 9 });
    assert!(back.is_err());
    let name = ProducerName::new("n").expect("a name");
    let named = |id, epoch, previous| ProducerChange::Named {
        name: name.clone(),
        producer: identity(id, epoch),
        previous,
        at_ms: 0,
        forget: None,
    };
    assert!(
        ids.apply(&named(10, 0, None)).is_err(),
        "an ID never reserved"
    );
    assert!(
        ids.apply(&named(1, 1, ProducerEpoch::new(0))).is_err(),
        "new with an epoch before"
    );
    ids.apply(&named(1, 0, None)).expect("fits");
    assert!(
        ids.apply(&named(1, 2, ProducerEpoch::new(1))).is_err(),
        "skips its last epoch"
    );
    assert!(
        ids.apply(&named(1, 0, None)).is_err(),
        "the same epoch again"
    );
    assert!(
        ids.apply(&named(1, 1, ProducerEpoch::new(3))).is_err(),
        "held an epoch it never had"
    );
    ids.apply(&named(1, 1, ProducerEpoch::new(0)))
        .expect("fits");
    ids.apply(&named(1, 2, None))
        .expect("a bump by a client that held none");
    let forget_self = ProducerChange::Named {
        name: name.clone(),
        producer: identity(2, 0),
        previous: None,
        at_ms: 0,
        forget: Some(name.clone()),
    };
    assert!(ids.apply(&forget_self).is_err());
}

#[test]
fn a_snapshot_restores_the_same_registry() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let mut log = Vec::new();
    for name in ["a", "b", "c"] {
        init(&mut ids, &mut log, Some(name), None, 7).expect("new");
    }
    init(&mut ids, &mut log, Some("b"), None, 8).expect("bumped");
    init(&mut ids, &mut log, Some("b"), None, 9).expect("bumped");
    // The retry of the last bump is still recognised.
    init(&mut ids, &mut log, Some("b"), Some(identity(1, 2)), 9).expect("bumped");
    let mut restored =
        ProducerIds::restore(ProducerIdLimits::DEFAULT, ids.snapshot()).expect("restored");
    restored.finish_replay();
    let mut replay = replayed(ProducerIdLimits::DEFAULT, &log);
    assert_eq!(restored, replay);
    let b = Some(identity(1, 2));
    assert_eq!(
        init(&mut restored, &mut log, Some("b"), b, 10),
        Ok(identity(1, 3))
    );
    assert_eq!(
        init(&mut replay, &mut log, Some("b"), b, 10),
        Ok(identity(1, 3))
    );
    let mut twice = ids.snapshot();
    twice.named.push(twice.named[0].clone());
    assert!(ProducerIds::restore(ProducerIdLimits::DEFAULT, twice).is_err());
}

#[derive(Clone, Debug)]
enum Step {
    Init {
        name: Option<u8>,
        current: Option<u8>,
    },
    Restart,
    Wait(u16),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => (proptest::option::of(0..6_u8), proptest::option::of(0..3_u8))
            .prop_map(|(name, current)| Step::Init { name, current }),
        1 => Just(Step::Restart),
        1 => any::<u16>().prop_map(Step::Wait),
    ]
}

proptest! {
    /// No ID is ever issued twice, across restarts; a name's epochs only
    /// go up; and the registry a replay rebuilds is the one that was.
    #[test]
    fn ids_are_unique_and_epochs_only_go_up(steps in proptest::collection::vec(step(), 1..200)) {
        let limits = ProducerIdLimits::DEFAULT.with_max_named(4).with_forget_after_ms(5_000);
        let mut ids = ProducerIds::new(limits);
        let mut log = Vec::new();
        let mut wall = 0_i64;
        let mut fresh = std::collections::BTreeSet::new();
        // Per name: the identities answered, newest last.
        let mut held: BTreeMap<u8, Vec<ProducerIdentity>> = BTreeMap::new();
        for step in steps {
            match step {
                Step::Init { name, current } => {
                    let label = name.map(|n| format!("p{n}"));
                    let current = name.and_then(|n| {
                        let answers = held.get(&n)?;
                        let back = usize::from(current?);
                        answers.len().checked_sub(back + 1).map(|i| answers[i])
                    });
                    let plan = ids.plan_init(label.as_deref(), current, wall);
                    let Ok(plan) = plan else { continue };
                    for change in &plan.changes {
                        ids.apply(change).expect("a planned change fits");
                        log.push(change.clone());
                    }
                    if let Some(id) = plan.issued {
                        ids.issued(id);
                        prop_assert!(fresh.insert(id), "{id:?} issued twice");
                    }
                    if let Some(n) = name {
                        let answers = held.entry(n).or_default();
                        if let Some(&last) = answers.last()
                            && last.id == plan.producer.id
                        {
                            prop_assert!(plan.producer.epoch >= last.epoch);
                        }
                        answers.push(plan.producer);
                    }
                }
                Step::Restart => {
                    let rebuilt = replayed(limits, &log);
                    prop_assert_eq!(&rebuilt.named, &ids.named);
                    ids = rebuilt;
                }
                Step::Wait(ms) => wall += i64::from(ms),
            }
        }
    }
}

#[test]
fn names_are_forgotten_after_a_week_by_default() {
    assert_eq!(ProducerIdLimits::DEFAULT.forget_after_ms, 604_800_000);
    assert_eq!(ProducerIdLimits::DEFAULT.max_named, 65_536);
}

#[test]
fn the_registry_counts_the_names_it_remembers() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    let mut log = Vec::new();
    assert_eq!(ids.named_len(), 0);
    init(&mut ids, &mut log, Some("a"), None, 0).expect("issued");
    init(&mut ids, &mut log, None, None, 0).expect("issued");
    init(&mut ids, &mut log, Some("b"), None, 0).expect("issued");
    assert_eq!(ids.named_len(), 2);
}

#[test]
fn the_last_block_ends_at_the_last_id() {
    let end_of_ids = ProducerId::MAX.get() + 1;
    let snapshot = ProducerIdSnapshot {
        reserved_end: ProducerId::MAX.get() - 1,
        named: Vec::new(),
    };
    let mut ids = ProducerIds::restore(ProducerIdLimits::DEFAULT, snapshot).expect("fits");
    ids.finish_replay();
    let mut log = Vec::new();
    let first = init(&mut ids, &mut log, None, None, 0).expect("issued");
    assert_eq!(first, identity(ProducerId::MAX.get() - 1, 0));
    assert_eq!(log, [ProducerChange::Reserve { end: end_of_ids }]);
    let last = init(&mut ids, &mut log, None, None, 0).expect("issued");
    assert_eq!(last, identity(ProducerId::MAX.get(), 0));
    assert_eq!(
        init(&mut ids, &mut log, None, None, 0),
        Err(ProducerIdError::Exhausted)
    );
}

#[test]
fn a_reservation_may_repeat_the_last_and_reach_the_last_id_but_not_past_it() {
    let end_of_ids = ProducerId::MAX.get() + 1;
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    ids.apply(&ProducerChange::Reserve { end: 10 })
        .expect("fits");
    ids.apply(&ProducerChange::Reserve { end: 10 })
        .expect("the same end again");
    assert!(
        ids.apply(&ProducerChange::Reserve {
            end: end_of_ids + 1
        })
        .is_err()
    );
    ids.apply(&ProducerChange::Reserve { end: end_of_ids })
        .expect("up to the last ID");
}

#[test]
fn refused_named_changes_leave_the_registry_as_it_was() {
    let mut ids = ProducerIds::new(ProducerIdLimits::DEFAULT);
    ids.apply(&ProducerChange::Reserve { end: 10 })
        .expect("fits");
    let name = |text| ProducerName::new(text).expect("a name");
    let named = |text, id, epoch, previous, forget| ProducerChange::Named {
        name: name(text),
        producer: identity(id, epoch),
        previous,
        at_ms: 0,
        forget,
    };
    ids.apply(&named("a", 1, 0, None, None)).expect("fits");
    let before = ids.snapshot();
    let refused = [
        (
            named("b", 2, 0, None, Some(name("c"))),
            "forgets a name it does not remember",
        ),
        (
            named("b", 2, 0, ProducerEpoch::new(0), None),
            "a new name that held an epoch",
        ),
        (
            named("a", 2, 0, None, None),
            "moves to another ID before its epochs are spent",
        ),
    ];
    for (change, why) in refused {
        assert!(ids.apply(&change).is_err(), "{why}");
        assert_eq!(ids.snapshot(), before, "{why}");
    }
}
