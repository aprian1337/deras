// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Naming rules, matching, and overlap, against reference implementations.

use proptest::prelude::*;

use super::*;

fn subject(name: &str) -> Subject<'_> {
    Subject::new(name).unwrap()
}

fn pattern(name: &str) -> Pattern {
    Pattern::new(name).unwrap()
}

#[test]
fn accepts_names_that_keep_the_rules() {
    for name in [
        "a",
        "orders",
        "orders.eu.created",
        "Orders.EU",
        "devices.d-17.temp_c",
        "user:42.k=v.me@home.~x",
        "0.1.2",
    ] {
        assert_eq!(Subject::new(name).map(Subject::as_str), Ok(name));
        assert_eq!(pattern(name).as_str(), name);
        assert!(pattern(name).is_literal(), "{name}");
    }
}

#[test]
fn accepts_wildcards_only_in_patterns() {
    for name in [
        "*", ">", "orders.*", "orders.>", "*.eu.>", "*.*.*", "a.*.b.>",
    ] {
        assert!(!pattern(name).is_literal(), "{name}");
        assert!(Subject::new(name).is_err(), "{name}");
    }
}

#[test]
fn refuses_an_empty_name() {
    assert_eq!(Subject::new(""), Err(SubjectError::Empty));
    assert_eq!(Pattern::new(""), Err(SubjectError::Empty));
}

#[test]
fn takes_names_up_to_the_length_limit() {
    // 127 tokens of "a." would break the token limit, so use long tokens.
    let longest = format!("{}.{}", "a".repeat(127), "b".repeat(127));
    assert_eq!(longest.len(), MAX_LEN);
    assert!(Subject::new(&longest).is_ok());
    assert!(Pattern::new(&longest).is_ok());

    let over = format!("{longest}c");
    assert_eq!(Subject::new(&over), Err(SubjectError::TooLong { len: 256 }));
    assert_eq!(Pattern::new(&over), Err(SubjectError::TooLong { len: 256 }));
}

#[test]
fn takes_names_up_to_the_token_limit() {
    let most = vec!["t"; MAX_TOKENS].join(".");
    assert!(Subject::new(&most).is_ok());
    let most_pattern = vec!["*"; MAX_TOKENS].join(".");
    assert!(Pattern::new(&most_pattern).is_ok());

    let over = vec!["t"; MAX_TOKENS + 1].join(".");
    assert_eq!(Subject::new(&over), Err(SubjectError::TooManyTokens));
    let over = format!("{most_pattern}.>");
    assert_eq!(Pattern::new(&over), Err(SubjectError::TooManyTokens));
}

#[test]
fn refuses_empty_tokens_where_they_start() {
    for (name, at) in [
        (".", 0),
        (".a", 0),
        ("a.", 2),
        ("a..b", 2),
        ("ab.cd.", 6),
        ("a.b..", 4),
    ] {
        assert_eq!(
            Subject::new(name),
            Err(SubjectError::EmptyToken { at }),
            "{name}"
        );
        assert_eq!(
            Pattern::new(name),
            Err(SubjectError::EmptyToken { at }),
            "{name}"
        );
    }
}

#[test]
fn refuses_bytes_outside_the_allowed_set() {
    for (name, at, byte) in [
        (" ", 0, b' '),
        ("a b", 1, b' '),
        ("orders.e$", 8, b'$'),
        ("a/b", 1, b'/'),
        ("a+b", 1, b'+'),
        ("a#", 1, b'#'),
        ("x.%20", 2, b'%'),
        ("tab\t", 3, b'\t'),
        ("a.\u{e9}", 2, 0xc3),
        ("nul\0", 3, 0),
        ("del\x7f", 3, 0x7f),
    ] {
        let error = SubjectError::InvalidByte { at, byte };
        assert_eq!(Subject::new(name), Err(error), "{name:?}");
        assert_eq!(Pattern::new(name), Err(error), "{name:?}");
    }
}

#[test]
fn allows_every_byte_of_the_name_set_and_nothing_else() {
    for byte in 0..=u8::MAX {
        let allowed = byte.is_ascii_alphanumeric() || b"-_:@=~".contains(&byte);
        assert_eq!(NAME_BYTE[usize::from(byte)], allowed, "{byte:#04x}");
        if let Ok(name) = core::str::from_utf8(&[b'x', byte]) {
            let wildcard = byte == b'*' || byte == b'>';
            let dot = byte == b'.';
            assert_eq!(Subject::new(name).is_ok(), allowed, "{name:?}");
            assert_eq!(
                Pattern::new(name).is_ok(),
                allowed,
                "{name:?}: wildcard {wildcard}, dot {dot}"
            );
        }
    }
}

#[test]
fn refuses_wildcards_in_subjects() {
    for (name, at) in [
        ("*", 0),
        (">", 0),
        ("a.*", 2),
        ("a.>.b", 2),
        ("ab*", 2),
        ("a.b>c", 3),
    ] {
        assert_eq!(
            Subject::new(name),
            Err(SubjectError::Wildcard { at }),
            "{name}"
        );
    }
}

#[test]
fn refuses_wildcards_inside_a_token() {
    for (name, at) in [
        ("a*", 0),
        ("*a", 0),
        ("x.b>", 2),
        ("x.>>", 2),
        ("x.**.y", 2),
        ("ab.c*d", 3),
    ] {
        assert_eq!(
            Pattern::new(name),
            Err(SubjectError::PartialWildcard { at }),
            "{name}"
        );
    }
}

#[test]
fn refuses_a_rest_wildcard_before_the_end() {
    for (name, at) in [(">.a", 0), ("a.>.b", 2), ("a.>.>", 2), ("*.>.*", 2)] {
        assert_eq!(
            Pattern::new(name),
            Err(SubjectError::RestNotLast { at }),
            "{name}"
        );
    }
}

#[test]
fn reports_the_first_mistake() {
    // A bad byte in the first token comes before an empty token later.
    assert_eq!(
        Subject::new("a b..c"),
        Err(SubjectError::InvalidByte { at: 1, byte: b' ' })
    );
    // The length is checked before anything else.
    let long = format!("{}..", "a".repeat(MAX_LEN));
    assert_eq!(
        Subject::new(&long),
        Err(SubjectError::TooLong { len: MAX_LEN + 2 })
    );
}

#[test]
fn errors_say_what_is_wrong_and_how_to_fix_it() {
    let cases = [
        (
            SubjectError::Empty,
            "the name is empty; give at least one token, such as orders",
        ),
        (
            SubjectError::TooLong { len: 300 },
            "the name is 300 bytes, over the limit of 255; use shorter tokens",
        ),
        (
            SubjectError::TooManyTokens,
            "the name has more than 32 tokens; use fewer levels",
        ),
        (
            SubjectError::EmptyToken { at: 3 },
            "the token at byte 3 is empty; separate tokens with single dots, with none at the start or end",
        ),
        (
            SubjectError::InvalidByte { at: 2, byte: b'$' },
            "byte 2 is 0x24, which names do not allow; use ASCII letters, digits, and - _ : @ = ~",
        ),
        (
            SubjectError::Wildcard { at: 4 },
            "byte 4 is a wildcard; a subject names one channel, so only patterns may use * and >",
        ),
        (
            SubjectError::PartialWildcard { at: 5 },
            "the token at byte 5 mixes a wildcard with other bytes; * and > must be whole tokens",
        ),
        (
            SubjectError::RestNotLast { at: 6 },
            "the > at byte 6 is not the last token; it matches the rest of a subject, so it can only end a pattern",
        ),
    ];
    for (error, message) in cases {
        assert_eq!(error.to_string(), message);
    }
}

#[test]
fn matches_literal_patterns_exactly() {
    let created = pattern("orders.eu.created");
    assert!(created.matches(subject("orders.eu.created")));
    assert!(!created.matches(subject("orders.eu.created.v2")));
    assert!(!created.matches(subject("orders.eu")));
    assert!(!created.matches(subject("orders.us.created")));
    assert!(!created.matches(subject("Orders.eu.created")));
}

#[test]
fn matches_wildcards_by_token() {
    let cases = [
        ("*", "a", true),
        ("*", "a.b", false),
        (">", "a", true),
        (">", "a.b.c", true),
        ("a.*", "a.b", true),
        ("a.*", "a", false),
        ("a.*", "a.b.c", false),
        ("a.*", "b.c", false),
        ("a.>", "a", false),
        ("a.>", "a.b", true),
        ("a.>", "a.b.c", true),
        ("a.>", "b.c", false),
        ("*.b", "a.b", true),
        ("*.b", "a.c", false),
        ("*.b.>", "a.b.c.d", true),
        ("*.b.>", "a.b", false),
        ("a.*.c", "a.b.c", true),
        ("a.*.c", "a.b.d", false),
        ("a.*.c", "a.b.c.d", false),
        ("*.*", "a.b", true),
        ("*.*", "a.b.c", false),
    ];
    for (p, s, expected) in cases {
        assert_eq!(pattern(p).matches(subject(s)), expected, "{p} against {s}");
    }
}

#[test]
fn finds_overlapping_patterns() {
    let cases = [
        ("a", "a", true),
        ("a", "b", false),
        ("a", "a.b", false),
        ("*", "a", true),
        ("*", "a.b", false),
        (">", "a", true),
        (">", "a.b", true),
        (">", ">", true),
        ("*", ">", true),
        ("a.>", "a", false),
        ("a.>", "a.b", true),
        ("a.>", "b.>", false),
        ("a.>", "*.b", true),
        ("a.>", "*.*.c", true),
        ("a.*", "*.b", true),
        ("a.*.c", "*.b.*", true),
        ("a.*.c", "*.b.d", false),
        ("a.*", "a.*.c", false),
        ("a.b.>", "a.>", true),
        ("a.b.>", "a.c.>", false),
        ("*.*", "*", false),
        ("*.>", "*", false),
        ("*.>", "*.*", true),
    ];
    for (a, b, expected) in cases {
        assert_eq!(pattern(a).overlaps(&pattern(b)), expected, "{a} and {b}");
        assert_eq!(pattern(b).overlaps(&pattern(a)), expected, "{b} and {a}");
    }
}

#[test]
fn tokens_come_in_order() {
    assert_eq!(
        subject("a.bc.d").tokens().collect::<Vec<_>>(),
        ["a", "bc", "d"]
    );
    assert_eq!(subject("a.bc.d").tokens().next_back(), Some("d"));
    assert_eq!(
        pattern("a.*.>").tokens().collect::<Vec<_>>(),
        ["a", "*", ">"]
    );
}

#[test]
fn converts_and_prints_as_its_text() {
    let s = Subject::try_from("orders.eu").unwrap();
    assert_eq!(s.to_string(), "orders.eu");
    assert_eq!(s.as_ref(), "orders.eu");
    assert_eq!(format!("{s:?}"), "Subject(\"orders.eu\")");
    assert_eq!(
        Subject::try_from("a.*"),
        Err(SubjectError::Wildcard { at: 2 })
    );

    let p: Pattern = "orders.*".parse().unwrap();
    assert_eq!(p, Pattern::try_from("orders.*").unwrap());
    assert_eq!(p.to_string(), "orders.*");
    assert_eq!(p.as_ref(), "orders.*");
    assert_eq!(format!("{p:?}"), "Pattern(\"orders.*\")");
    assert_eq!(
        "a..b".parse::<Pattern>(),
        Err(SubjectError::EmptyToken { at: 2 })
    );
    assert_eq!(
        Pattern::try_from("a b"),
        Err(SubjectError::InvalidByte { at: 1, byte: b' ' })
    );
}

// Reference implementations: written from the rules, as simply as possible.

fn reference_check(name: &str, patterns: bool) -> Option<bool> {
    if name.is_empty() || name.len() > MAX_LEN {
        return None;
    }
    let tokens: Vec<&str> = name.split('.').collect();
    if tokens.len() > MAX_TOKENS {
        return None;
    }
    let mut wildcards = false;
    for (i, token) in tokens.iter().enumerate() {
        if *token == "*" || (*token == ">" && i + 1 == tokens.len()) {
            if !patterns {
                return None;
            }
            wildcards = true;
        } else if token.is_empty()
            || !token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_:@=~".contains(c))
        {
            return None;
        }
    }
    Some(wildcards)
}

fn reference_matches(pattern: &[&str], subject: &[&str]) -> bool {
    match (pattern.split_first(), subject.split_first()) {
        (None, None) => true,
        (Some((&">", _)), _) => !subject.is_empty(),
        (Some((&"*", p)), Some((_, s))) => reference_matches(p, s),
        (Some((t, p)), Some((u, s))) => t == u && reference_matches(p, s),
        _ => false,
    }
}

/// Every subject of 1 to 5 tokens from `a`, `b`, and `c`.
fn small_subjects() -> Vec<String> {
    let mut all = vec![String::new()];
    let mut out = Vec::new();
    for _ in 0..5 {
        all = all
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
        out.extend(all.iter().cloned());
    }
    out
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

fn small_subject() -> impl Strategy<Value = String> {
    proptest::collection::vec(prop_oneof!["a", "b", "c"], 1..6).prop_map(|t| t.join("."))
}

/// Names made of bytes that each hit a different rule.
fn noisy_name() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        8 => Just("a"),
        2 => Just("Z9"),
        4 => Just("."),
        2 => Just("*"),
        2 => Just(">"),
        1 => Just("-_:@=~"),
        1 => Just("$"),
        1 => Just(" "),
        1 => Just("\u{e9}"),
        1 => Just("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    ];
    proptest::collection::vec(piece, 0..40).prop_map(|pieces| pieces.concat())
}

proptest! {
    #[test]
    fn checks_names_like_the_reference(name in noisy_name()) {
        let subject = Subject::new(&name);
        prop_assert_eq!(subject.is_ok(), reference_check(&name, false).is_some());
        let pattern = Pattern::new(&name);
        prop_assert_eq!(
            pattern.as_ref().ok().map(|p| !p.is_literal()),
            reference_check(&name, true),
        );
    }

    #[test]
    fn matches_like_the_reference(p in small_pattern(), s in small_subject()) {
        let tokens: Vec<&str> = p.split('.').collect();
        let subject_tokens: Vec<&str> = s.split('.').collect();
        prop_assert_eq!(
            pattern(&p).matches(subject(&s)),
            reference_matches(&tokens, &subject_tokens)
        );
    }

    #[test]
    fn overlaps_exactly_when_a_subject_matches_both(a in small_pattern(), b in small_pattern()) {
        let (pa, pb) = (pattern(&a), pattern(&b));
        let shared = small_subjects()
            .iter()
            .any(|s| pa.matches(subject(s)) && pb.matches(subject(s)));
        prop_assert_eq!(pa.overlaps(&pb), shared);
        prop_assert_eq!(pb.overlaps(&pa), shared);
        prop_assert!(pa.overlaps(&pa));
    }

    #[test]
    fn a_subject_is_a_pattern_that_matches_only_itself(s in small_subject(), other in small_subject()) {
        let p = pattern(&s);
        prop_assert!(p.is_literal());
        prop_assert!(p.matches(subject(&s)));
        prop_assert_eq!(p.matches(subject(&other)), s == other);
    }
}
