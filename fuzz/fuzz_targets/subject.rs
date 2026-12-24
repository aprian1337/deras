// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Feeds arbitrary bytes to the subject and pattern parsers. They must never
//! panic, and what they accept must behave the same as a simple reference.
//!
//! The input is split at its first NUL byte: the part before is parsed as a
//! pattern and as a subject, the part after as a second pattern, so the
//! fuzzer can also check matching and overlap between the two. The whole
//! input is also read as a subject filter, patterns separated by commas.

#![no_main]

use deras_core::subject::SubjectFilter;
use deras_proto::subject::{MAX_LEN, MAX_TOKENS, ONE, Pattern, REST, Subject};
use libfuzzer_sys::fuzz_target;

/// Whether `pattern` matches `subject`, token by token, with recursion.
fn reference_matches(pattern: &[&str], subject: &[&str]) -> bool {
    match (pattern.split_first(), subject.split_first()) {
        (None, None) => true,
        (Some((&REST, _)), Some(_)) => true,
        (Some((&ONE, pattern)), Some((_, subject))) => reference_matches(pattern, subject),
        (Some((literal, pattern)), Some((token, subject))) => {
            literal == token && reference_matches(pattern, subject)
        }
        _ => false,
    }
}

fn check_pattern(pattern: &Pattern) {
    let text = pattern.as_str();
    assert!(!text.is_empty() && text.len() <= MAX_LEN);
    let tokens: Vec<&str> = pattern.tokens().collect();
    assert!(tokens.len() <= MAX_TOKENS);
    assert_eq!(tokens.join("."), text);
    assert_eq!(pattern.to_string(), text);
    assert_eq!(Pattern::new(text).as_ref(), Ok(pattern));
    assert_eq!(pattern.is_literal(), !tokens.iter().any(|t| *t == ONE || *t == REST));
    assert!(pattern.overlaps(pattern));
}

/// A filter that reads is its patterns, written out again the same way.
fn check_filter(text: &str) {
    let Ok(filter) = SubjectFilter::parse(text) else {
        return;
    };
    let written: Vec<&str> = filter.patterns().iter().map(Pattern::as_str).collect();
    let parts: Vec<&str> = text.split(',').map(str::trim).collect();
    assert_eq!(written, parts);
    assert_eq!(SubjectFilter::parse(&written.join(",")).as_ref(), Ok(&filter));
}

fuzz_target!(|bytes: &[u8]| {
    if let Ok(text) = core::str::from_utf8(bytes) {
        check_filter(text);
    }
    let (first, second) = match bytes.iter().position(|&b| b == 0) {
        Some(nul) => (&bytes[..nul], Some(&bytes[nul + 1..])),
        None => (bytes, None),
    };

    let subject = Subject::from_bytes(first);
    let pattern = core::str::from_utf8(first).ok().map(Pattern::new);
    if let Ok(subject) = subject {
        assert_eq!(subject.as_str().as_bytes(), first);
        assert_eq!(Subject::new(subject.as_str()), Ok(subject));
        // Every subject is also a literal pattern that matches only itself.
        let literal = Pattern::new(subject.as_str()).unwrap();
        assert!(literal.is_literal());
        assert!(literal.matches(subject));
    }
    if let Some(Ok(pattern)) = &pattern {
        check_pattern(pattern);
        // A pattern with no wildcards parses as a subject, and the other way.
        assert_eq!(pattern.is_literal(), subject.is_ok());
    }

    let Some(second) = second.and_then(|b| core::str::from_utf8(b).ok()) else {
        return;
    };
    let Ok(other) = Pattern::new(second) else {
        return;
    };
    check_pattern(&other);
    if let Ok(subject) = subject {
        let pattern: Vec<&str> = other.tokens().collect();
        let tokens: Vec<&str> = subject.tokens().collect();
        assert_eq!(other.matches(subject), reference_matches(&pattern, &tokens));
        // A pattern overlaps a literal pattern exactly when it matches it.
        let literal = Pattern::new(subject.as_str()).unwrap();
        assert_eq!(other.overlaps(&literal), other.matches(subject));
    }
    if let Some(Ok(pattern)) = &pattern {
        assert_eq!(pattern.overlaps(&other), other.overlaps(pattern));
    }
});
