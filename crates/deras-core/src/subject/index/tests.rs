// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The subject index, against a list of patterns searched one by one.

use proptest::prelude::*;

use super::*;

fn p(name: &str) -> Pattern {
    Pattern::new(name).unwrap()
}

fn s(name: &str) -> Subject<'_> {
    Subject::new(name).unwrap()
}

fn index(streams: &[(u8, &[&str])]) -> SubjectIndex<u8> {
    let mut index = SubjectIndex::new();
    for &(owner, names) in streams {
        let patterns: Vec<Pattern> = names.iter().map(|name| p(name)).collect();
        index.insert(owner, &patterns).unwrap();
    }
    index
}

#[test]
fn an_empty_index_captures_nothing() {
    let index = SubjectIndex::<u8>::default();
    assert!(index.is_empty());
    assert_eq!(index.len(), 0);
    assert_eq!(index.capture(s("a")), None);
    assert_eq!(index.patterns().len(), 0);
}

#[test]
fn captures_by_literal_one_and_rest() {
    let index = index(&[
        (1, &["orders.eu.created"]),
        (2, &["orders.*.paid"]),
        (3, &["audit.x.>"]),
        (4, &["a.b.c", "*.b.d"]),
    ]);
    assert_eq!(index.len(), 5);
    assert_eq!(index.capture(s("orders.eu.created")), Some(&1));
    assert_eq!(index.capture(s("orders.eu.paid")), Some(&2));
    assert_eq!(index.capture(s("orders.us.paid")), Some(&2));
    assert_eq!(index.capture(s("audit.x.y")), Some(&3));
    assert_eq!(index.capture(s("audit.x.y.z")), Some(&3));
    // The literal branch `a.b` ends in `c`; `d` is found through `*`.
    assert_eq!(index.capture(s("a.b.c")), Some(&4));
    assert_eq!(index.capture(s("a.b.d")), Some(&4));
    for missing in [
        "orders",
        "orders.eu",
        "orders.eu.created.v2",
        "audit",
        "audit.x",
        "audit.y.z",
        "a.b",
        "a.b.e",
        "x",
    ] {
        assert_eq!(index.capture(s(missing)), None, "{missing}");
    }
}

#[test]
fn a_rest_pattern_needs_one_more_token() {
    let index = index(&[(1, &[">"])]);
    assert_eq!(index.capture(s("a")), Some(&1));
    assert_eq!(index.capture(s("a.b.c")), Some(&1));

    let index = self::index(&[(1, &["a"]), (2, &["a.>"])]);
    assert_eq!(index.capture(s("a")), Some(&1));
    assert_eq!(index.capture(s("a.b")), Some(&2));
}

#[test]
fn one_owner_may_overlap_itself() {
    let mut index = index(&[(1, &["orders.>", "orders.eu", "*.eu"])]);
    assert_eq!(index.len(), 3);
    assert_eq!(index.capture(s("orders.eu")), Some(&1));
    assert_eq!(index.capture(s("refunds.eu")), Some(&1));
    // A pattern the owner already has is kept once.
    index.insert(1, &[p("orders.eu"), p("orders.eu")]).unwrap();
    assert_eq!(index.len(), 3);
}

#[test]
fn refuses_a_pattern_another_owner_overlaps() {
    let mut index = index(&[(1, &["orders.>"]), (2, &["metrics.*.cpu"]), (3, &["a"])]);
    let cases = [
        ("orders.eu", "orders.>", 1),
        ("*.eu", "orders.>", 1),
        (">", "a", 3),
        ("metrics.h1.cpu", "metrics.*.cpu", 2),
        ("metrics.>", "metrics.*.cpu", 2),
        ("*.*.*", "metrics.*.cpu", 2),
        ("*", "a", 3),
    ];
    for (name, existing, owner) in cases {
        let overlap = index.insert(9, &[p("x.y"), p(name)]).unwrap_err();
        assert_eq!(
            overlap,
            Overlap {
                pattern: p(name),
                existing: p(existing),
                owner,
            },
            "{name}"
        );
        assert_eq!(index.overlap(&p(name), &9), Some((&p(existing), &owner)));
        // Nothing was added, not even the pattern before the refused one.
        assert_eq!(index.len(), 3);
        assert_eq!(index.capture(s("x.y")), None);
    }
    for name in ["orders", "metrics.h1.mem", "metrics.h1", "a.b", "b"] {
        assert_eq!(index.overlap(&p(name), &9), None, "{name}");
    }
}

#[test]
fn a_rest_query_overlaps_patterns_below_but_not_the_one_that_ends() {
    let index = index(&[(1, &["a"]), (2, &["a.b.>"]), (3, &["c.*"])]);
    assert_eq!(index.overlap(&p("a.>"), &9), Some((&p("a.b.>"), &2)));
    assert_eq!(index.overlap(&p("c.>"), &9), Some((&p("c.*"), &3)));
    let only_a = self::index(&[(1, &["a"])]);
    assert_eq!(only_a.overlap(&p("a.>"), &9), None);
    // A deeper pattern of the same owner is not an overlap.
    let own = self::index(&[(1, &["a.b.c.d"]), (2, &["z"])]);
    assert_eq!(own.overlap(&p("a.>"), &1), None);
    assert_eq!(own.overlap(&p("a.>"), &2), Some((&p("a.b.c.d"), &1)));
}

#[test]
fn replace_swaps_an_owners_patterns_all_or_none() {
    let mut index = index(&[(1, &["orders.>"]), (2, &["metrics.>"])]);
    index
        .replace(1, &[p("orders.eu.*"), p("refunds.>")])
        .unwrap();
    assert_eq!(index.len(), 3);
    assert_eq!(index.capture(s("orders.us.x")), None);
    assert_eq!(index.capture(s("orders.eu.x")), Some(&1));
    assert_eq!(index.capture(s("refunds.a")), Some(&1));

    // The new patterns may overlap the old ones, which they replace.
    index.replace(1, &[p("orders.>")]).unwrap();
    assert_eq!(index.len(), 2);

    let overlap = index
        .replace(1, &[p("audit.>"), p("metrics.cpu")])
        .unwrap_err();
    assert_eq!(overlap.existing, p("metrics.>"));
    assert_eq!(index.len(), 2);
    assert_eq!(index.capture(s("orders.x")), Some(&1));
    assert_eq!(index.capture(s("audit.x")), None);
}

#[test]
fn remove_drops_every_pattern_of_an_owner_and_prunes_the_trie() {
    let mut index = index(&[(1, &["a.b.c", "a.*.d", "x.>", "a"]), (2, &["q.r"])]);
    assert_eq!(index.remove(&1), 4);
    assert_eq!(index.len(), 1);
    assert_eq!(index.remove(&1), 0);
    assert_eq!(index.capture(s("a.b.c")), None);
    assert_eq!(index.capture(s("q.r")), Some(&2));
    assert_eq!(index.root.literals.len(), 1);
    assert_eq!(index.remove(&2), 1);
    assert!(index.is_empty());
    assert!(index.root.is_empty());
}

#[test]
fn remove_prunes_a_one_branch_only_when_it_empties() {
    let mut index = index(&[(1, &["*.a"]), (2, &["*.b"])]);
    assert_eq!(index.remove(&1), 1);
    assert!(index.root.one.is_some());
    assert_eq!(index.capture(s("x.b")), Some(&2));
    assert_eq!(index.remove(&2), 1);
    assert!(index.root.one.is_none());
}

#[test]
fn lists_patterns_in_a_fixed_order() {
    let index = index(&[(1, &["b", "b.>", "a.*", "*.q"]), (2, &["c.d"])]);
    let names: Vec<(String, u8)> = index
        .patterns()
        .into_iter()
        .map(|(pattern, owner)| (pattern.to_string(), *owner))
        .collect();
    assert_eq!(
        names,
        [
            ("a.*".to_owned(), 1),
            ("b".to_owned(), 1),
            ("b.>".to_owned(), 1),
            ("c.d".to_owned(), 2),
            ("*.q".to_owned(), 1),
        ]
    );
}

#[test]
fn overlap_errors_name_both_patterns_and_the_fix() {
    let overlap = Overlap {
        pattern: p("*.eu"),
        existing: p("orders.>"),
        owner: 1,
    };
    assert_eq!(
        overlap.to_string(),
        "subject pattern *.eu overlaps orders.>, which another stream captures; \
         two streams cannot capture the same subject, so narrow one of the patterns"
    );
}

#[test]
fn captures_among_thousands_of_patterns() {
    let mut index = SubjectIndex::new();
    for tenant in 0..10_000_u32 {
        let patterns = [
            p(&format!("tenants.t{tenant}.orders.>")),
            p(&format!("tenants.t{tenant}.*.events")),
        ];
        index.insert(tenant, &patterns).unwrap();
    }
    assert_eq!(index.len(), 20_000);
    assert_eq!(
        index.capture(s("tenants.t4321.orders.eu.created")),
        Some(&4321)
    );
    assert_eq!(
        index.capture(s("tenants.t9999.billing.events")),
        Some(&9999)
    );
    assert_eq!(index.capture(s("tenants.t10000.orders.x")), None);
    assert_eq!(index.capture(s("tenants.t1.billing.other")), None);
    let overlap = index.insert(0, &[p("tenants.t7.>")]).unwrap_err();
    assert_eq!(overlap.owner, 7);
}

// Model-based property test: the index against a plain list.

#[derive(Clone, Debug)]
enum Op {
    Insert(u8, Vec<String>),
    Replace(u8, Vec<String>),
    Remove(u8),
}

fn small_pattern() -> impl Strategy<Value = String> {
    (
        proptest::collection::vec(prop_oneof!["a", "b", Just("*".to_owned())], 1..4),
        any::<bool>(),
    )
        .prop_map(|(tokens, rest)| {
            let mut name = tokens.join(".");
            if rest {
                name.push_str(".>");
            }
            name
        })
}

fn op() -> impl Strategy<Value = Op> {
    let patterns = || proptest::collection::vec(small_pattern(), 0..4);
    prop_oneof![
        4 => (0..4_u8, patterns()).prop_map(|(o, ps)| Op::Insert(o, ps)),
        2 => (0..4_u8, patterns()).prop_map(|(o, ps)| Op::Replace(o, ps)),
        1 => (0..4_u8).prop_map(Op::Remove),
    ]
}

/// Every subject of 1 to 5 tokens from `a`, `b`, and `c`.
fn small_subjects() -> Vec<String> {
    let mut level = vec![String::new()];
    let mut out = Vec::new();
    for _ in 0..5 {
        level = level
            .iter()
            .flat_map(|prefix| {
                ["a", "b", "c"].map(|t| {
                    if prefix.is_empty() {
                        t.to_owned()
                    } else {
                        format!("{prefix}.{t}")
                    }
                })
            })
            .collect();
        out.extend(level.iter().cloned());
    }
    out
}

/// What the index should do, written as plainly as possible.
#[derive(Default)]
struct Model(Vec<(Pattern, u8)>);

impl Model {
    fn first_overlap<'p>(&self, owner: u8, patterns: &'p [Pattern]) -> Option<&'p Pattern> {
        patterns.iter().find(|new| {
            self.0
                .iter()
                .any(|(old, other)| *other != owner && old.overlaps(new))
        })
    }

    fn add(&mut self, owner: u8, patterns: &[Pattern]) {
        for pattern in patterns {
            if !self.0.contains(&(pattern.clone(), owner)) {
                self.0.push((pattern.clone(), owner));
            }
        }
    }

    fn capture(&self, subject: Subject<'_>) -> Option<u8> {
        let owners: Vec<u8> = self
            .0
            .iter()
            .filter(|(pattern, _)| pattern.matches(subject))
            .map(|&(_, owner)| owner)
            .collect();
        assert!(
            owners.windows(2).all(|w| w[0] == w[1]),
            "two owners capture {subject}"
        );
        owners.first().copied()
    }
}

proptest! {
    #[test]
    fn behaves_like_a_list_of_patterns(ops in proptest::collection::vec(op(), 1..24)) {
        let subjects = small_subjects();
        let mut index = SubjectIndex::new();
        let mut model = Model::default();
        for op in ops {
            match op {
                Op::Insert(owner, names) => {
                    let patterns: Vec<Pattern> = names.iter().map(|n| p(n)).collect();
                    let expected = model.first_overlap(owner, &patterns).cloned();
                    match index.insert(owner, &patterns) {
                        Ok(()) => {
                            prop_assert_eq!(expected, None);
                            model.add(owner, &patterns);
                        }
                        Err(overlap) => {
                            prop_assert_eq!(Some(&overlap.pattern), expected.as_ref());
                            prop_assert_ne!(overlap.owner, owner);
                            prop_assert!(overlap.existing.overlaps(&overlap.pattern));
                            prop_assert!(model.0.contains(&(overlap.existing, overlap.owner)));
                        }
                    }
                }
                Op::Replace(owner, names) => {
                    let patterns: Vec<Pattern> = names.iter().map(|n| p(n)).collect();
                    let expected = model.first_overlap(owner, &patterns).cloned();
                    match index.replace(owner, &patterns) {
                        Ok(()) => {
                            prop_assert_eq!(expected, None);
                            model.0.retain(|&(_, other)| other != owner);
                            model.add(owner, &patterns);
                        }
                        Err(overlap) => {
                            prop_assert_eq!(Some(&overlap.pattern), expected.as_ref());
                            prop_assert!(model.0.contains(&(overlap.existing, overlap.owner)));
                        }
                    }
                }
                Op::Remove(owner) => {
                    let before = model.0.len();
                    model.0.retain(|&(_, other)| other != owner);
                    prop_assert_eq!(index.remove(&owner), before - model.0.len());
                }
            }
            prop_assert_eq!(index.len(), model.0.len());
            let mut listed: Vec<(Pattern, u8)> =
                index.patterns().into_iter().map(|(p, o)| (p.clone(), *o)).collect();
            let mut expected = model.0.clone();
            listed.sort();
            expected.sort();
            prop_assert_eq!(listed, expected);
            for name in &subjects {
                prop_assert_eq!(index.capture(s(name)).copied(), model.capture(s(name)), "{}", name);
            }
        }
        prop_assert_eq!(index.is_empty(), model.0.is_empty());
        prop_assert_eq!(index.root.is_empty(), model.0.is_empty());
    }
}
