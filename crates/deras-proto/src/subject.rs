// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subjects and subject patterns (PLAN 3, ADR 0007).
//!
//! A [`Subject`] names one channel, such as `orders.eu.created`: one or more
//! tokens separated by single dots. A [`Pattern`] names a set of subjects. In a
//! pattern, the token `*` matches exactly one token and the token `>`, which
//! may only come last, matches one or more tokens. Streams capture patterns,
//! and subscriptions filter by them.
//!
//! The naming rules are part of the protocol, so the SDK, the CLI, and the
//! server all check names here:
//!
//! - At most [`MAX_LEN`] bytes and [`MAX_TOKENS`] tokens.
//! - Tokens are not empty, so a name never starts or ends with a dot or has two
//!   dots in a row.
//! - A literal token uses ASCII letters, digits, and `-` `_` `:` `@` `=` `~`.
//!   Case matters. Everything else is refused, which keeps names safe in URLs,
//!   file names, metric labels, and authorization rules, leaves `/`, `+`, and
//!   `#` free for mapping MQTT topics, and keeps `$` free for subjects Deras
//!   may reserve for itself later. Relaxing a rule is compatible; tightening
//!   one is not, so the rules start strict.
//! - `*` and `>` are whole tokens, never part of one, and only patterns use them.
//!
//! A name that breaks a rule is refused with [`SubjectError`], which the
//! protocol reports as `invalid_subject` (code 26).
//!
//! ```
//! use deras_proto::subject::{Pattern, Subject};
//!
//! let subject = Subject::new("orders.eu.created")?;
//! assert!(Pattern::new("orders.*.created")?.matches(subject));
//! assert!(Pattern::new("orders.>")?.matches(subject));
//! assert!(!Pattern::new("orders.*")?.matches(subject));
//!
//! // `>` needs at least one token to match.
//! assert!(!Pattern::new("orders.eu.created.>")?.matches(subject));
//!
//! // Both patterns capture orders.eu.created, so two streams cannot own them.
//! assert!(Pattern::new("orders.>")?.overlaps(&Pattern::new("*.eu.created")?));
//! # Ok::<(), deras_proto::subject::SubjectError>(())
//! ```

use core::fmt;
use core::str::FromStr;

/// The most bytes a subject or pattern may take.
pub const MAX_LEN: usize = 255;

/// The most tokens a subject or pattern may have.
pub const MAX_TOKENS: usize = 32;

/// The token that matches exactly one token.
pub const ONE: &str = "*";

/// The token that matches one or more tokens, and may only end a pattern.
pub const REST: &str = ">";

const SEPARATOR: u8 = b'.';

/// Which bytes a literal token may use.
const NAME_BYTE: [bool; 256] = {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        // byte < 256, so the cast keeps its value.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "byte is below 256 in this loop"
        )]
        let b = byte as u8;
        table[byte] =
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':' | b'@' | b'=' | b'~');
        byte += 1;
    }
    table
};

/// A subject or pattern that breaks the naming rules.
///
/// Offsets count bytes from the start of the name, so a client can point at
/// the mistake. The protocol reports every variant as `invalid_subject`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SubjectError {
    /// The name has no bytes.
    #[error("the name is empty; give at least one token, such as orders")]
    Empty,
    /// The name is longer than [`MAX_LEN`].
    #[error("the name is {len} bytes, over the limit of {MAX_LEN}; use shorter tokens")]
    TooLong {
        /// Bytes in the name.
        len: usize,
    },
    /// The name has more than [`MAX_TOKENS`] tokens.
    #[error("the name has more than {MAX_TOKENS} tokens; use fewer levels")]
    TooManyTokens,
    /// A token is empty: the name starts or ends with a dot, or has two in a row.
    #[error(
        "the token at byte {at} is empty; separate tokens with single dots, with none at the start or end"
    )]
    EmptyToken {
        /// Where the empty token starts.
        at: usize,
    },
    /// A byte that no token may use.
    #[error(
        "byte {at} is {byte:#04x}, which names do not allow; use ASCII letters, digits, and - _ : @ = ~"
    )]
    InvalidByte {
        /// Where the byte is.
        at: usize,
        /// The byte.
        byte: u8,
    },
    /// A wildcard in a subject, which names one channel.
    #[error(
        "byte {at} is a wildcard; a subject names one channel, so only patterns may use * and >"
    )]
    Wildcard {
        /// Where the wildcard is.
        at: usize,
    },
    /// A wildcard that is only part of a token, such as `ord*`.
    #[error(
        "the token at byte {at} mixes a wildcard with other bytes; * and > must be whole tokens"
    )]
    PartialWildcard {
        /// Where the token starts.
        at: usize,
    },
    /// A `>` token that is not the last token.
    #[error(
        "the > at byte {at} is not the last token; it matches the rest of a subject, so it can only end a pattern"
    )]
    RestNotLast {
        /// Where the `>` is.
        at: usize,
    },
}

/// Checks `name` against the naming rules in one pass over its bytes, and
/// returns whether it has a wildcard.
///
/// With `patterns` false, any `*` or `>` is refused; with it true, they are
/// accepted as whole tokens.
fn check(bytes: &[u8], patterns: bool) -> Result<bool, SubjectError> {
    if bytes.is_empty() {
        return Err(SubjectError::Empty);
    }
    if bytes.len() > MAX_LEN {
        return Err(SubjectError::TooLong { len: bytes.len() });
    }
    let mut tokens = 1;
    let mut start = 0;
    let mut wildcards = false;
    // One pass, at most MAX_LEN bytes. Most bytes are name bytes, so they are
    // checked first with one table lookup.
    for (i, &byte) in bytes.iter().enumerate() {
        if NAME_BYTE[usize::from(byte)] {
            continue;
        }
        match byte {
            SEPARATOR => {
                if i == start {
                    return Err(SubjectError::EmptyToken { at: start });
                }
                tokens += 1;
                if tokens > MAX_TOKENS {
                    return Err(SubjectError::TooManyTokens);
                }
                start = i + 1;
            }
            b'*' | b'>' => {
                if !patterns {
                    return Err(SubjectError::Wildcard { at: i });
                }
                let ends_token = bytes.get(i + 1).is_none_or(|&next| next == SEPARATOR);
                if i != start || !ends_token {
                    return Err(SubjectError::PartialWildcard { at: start });
                }
                if byte == b'>' && i + 1 != bytes.len() {
                    return Err(SubjectError::RestNotLast { at: i });
                }
                wildcards = true;
            }
            _ => return Err(SubjectError::InvalidByte { at: i, byte }),
        }
    }
    // A name that ends with a dot ends with an empty token.
    if start == bytes.len() {
        return Err(SubjectError::EmptyToken { at: start });
    }
    Ok(wildcards)
}

/// A valid subject, borrowed from the text it was read from.
///
/// Reading one does not allocate, so the server can check the subject of
/// every record it receives.
///
/// ```
/// use deras_proto::subject::{Subject, SubjectError};
///
/// let subject = Subject::new("devices.d-17.temperature")?;
/// assert_eq!(subject.tokens().nth(1), Some("d-17"));
/// assert_eq!(Subject::new("orders..eu"), Err(SubjectError::EmptyToken { at: 7 }));
/// # Ok::<(), SubjectError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Subject<'a>(&'a str);

impl<'a> Subject<'a> {
    /// Checks `name` and returns it as a subject.
    ///
    /// # Errors
    ///
    /// [`SubjectError`] if `name` breaks a naming rule or has a wildcard.
    pub fn new(name: &'a str) -> Result<Self, SubjectError> {
        check(name.as_bytes(), false).map(|_| Self(name))
    }

    /// Checks `name`, such as the value of a record's subject header, and
    /// returns it as a subject.
    ///
    /// # Errors
    ///
    /// [`SubjectError`] if `name` breaks a naming rule or has a wildcard.
    /// Bytes that are not UTF-8 break the rule on which bytes a name may use.
    pub fn from_bytes(name: &'a [u8]) -> Result<Self, SubjectError> {
        check(name, false)?;
        // Every byte the rules allow is ASCII, so a name that passed is UTF-8.
        core::str::from_utf8(name)
            .map(Self)
            .map_err(|error| SubjectError::InvalidByte {
                at: error.valid_up_to(),
                byte: name[error.valid_up_to()],
            })
    }

    /// The subject's text.
    #[must_use]
    pub const fn as_str(self) -> &'a str {
        self.0
    }

    /// The subject's tokens, in order.
    pub fn tokens(self) -> impl DoubleEndedIterator<Item = &'a str> + Clone {
        self.0.split('.')
    }
}

impl fmt::Display for Subject<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl AsRef<str> for Subject<'_> {
    fn as_ref(&self) -> &str {
        self.0
    }
}

impl<'a> TryFrom<&'a str> for Subject<'a> {
    type Error = SubjectError;

    fn try_from(name: &'a str) -> Result<Self, SubjectError> {
        Self::new(name)
    }
}

/// A valid subject pattern: a stream's capture or a subscription's filter.
///
/// A subject without wildcards is also a pattern, which matches only itself.
///
/// ```
/// use deras_proto::subject::{Pattern, Subject};
///
/// let pattern: Pattern = "sensors.*.temperature".parse()?;
/// assert!(pattern.matches(Subject::new("sensors.s1.temperature")?));
/// assert!(!pattern.matches(Subject::new("sensors.s1.humidity")?));
/// assert_eq!(pattern.to_string(), "sensors.*.temperature");
/// # Ok::<(), deras_proto::subject::SubjectError>(())
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pattern {
    text: Box<str>,
    /// Whether any token is `*` or `>`; follows from `text`.
    wildcards: bool,
}

impl Pattern {
    /// Checks `name` and returns it as a pattern.
    ///
    /// # Errors
    ///
    /// [`SubjectError`] if `name` breaks a naming rule.
    pub fn new(name: &str) -> Result<Self, SubjectError> {
        let wildcards = check(name.as_bytes(), true)?;
        Ok(Self {
            text: name.into(),
            wildcards,
        })
    }

    /// The pattern's text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The pattern's tokens, in order.
    pub fn tokens(&self) -> impl DoubleEndedIterator<Item = &str> + Clone {
        self.text.split('.')
    }

    /// Whether the pattern has no wildcards, and so matches one subject.
    #[must_use]
    pub const fn is_literal(&self) -> bool {
        !self.wildcards
    }

    /// Whether `subject` is one of the subjects the pattern names.
    #[must_use]
    pub fn matches(&self, subject: Subject<'_>) -> bool {
        if self.is_literal() {
            return *self.text == *subject.0;
        }
        let mut subject = subject.tokens();
        for token in self.tokens() {
            match token {
                // `>` is last and needs at least one token; it takes the rest.
                REST => return subject.next().is_some(),
                ONE => {
                    if subject.next().is_none() {
                        return false;
                    }
                }
                literal => {
                    if subject.next() != Some(literal) {
                        return false;
                    }
                }
            }
        }
        subject.next().is_none()
    }

    /// Whether some subject matches both patterns.
    ///
    /// Two streams in a namespace may not capture overlapping patterns, so
    /// that every subject has at most one stream (PLAN 3).
    #[must_use]
    pub fn overlaps(&self, other: &Self) -> bool {
        let mut mine = self.tokens();
        let mut theirs = other.tokens();
        loop {
            match (mine.next(), theirs.next()) {
                // Both ended together, or a `>` meets at least one token on the
                // other side, which it can match whatever follows.
                (None, None) | (Some(REST), Some(_)) | (Some(_), Some(REST)) => return true,
                (None, Some(_)) | (Some(_), None) => return false,
                (Some(a), Some(b)) => {
                    if a != b && a != ONE && b != ONE {
                        return false;
                    }
                }
            }
        }
    }
}

impl fmt::Debug for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Pattern").field(&&*self.text).finish()
    }
}

impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl AsRef<str> for Pattern {
    fn as_ref(&self) -> &str {
        &self.text
    }
}

impl FromStr for Pattern {
    type Err = SubjectError;

    fn from_str(name: &str) -> Result<Self, SubjectError> {
        Self::new(name)
    }
}

impl TryFrom<&str> for Pattern {
    type Error = SubjectError;

    fn try_from(name: &str) -> Result<Self, SubjectError> {
        Self::new(name)
    }
}

#[cfg(test)]
mod tests;
