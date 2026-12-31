// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a stream may set about how much of it is kept, exactly.

use core::fmt;
use core::num::NonZeroU64;
use core::str::FromStr;

use deras_proto::subject::{Pattern, Subject};

/// The most rules a stream may have.
pub const MAX_RULES: usize = 16;

/// What happens to a publish that does not fit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Overflow {
    /// The oldest messages make way.
    #[default]
    DropOldest,
    /// The publish is refused until there is room.
    RejectPublish,
}

/// How much is kept of each subject that a pattern matches.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct SubjectRule {
    /// The subjects.
    pub pattern: Pattern,
    /// The newest messages kept of each.
    pub messages: Option<NonZeroU64>,
    /// The bytes kept of each, though its newest message always stays.
    pub bytes: Option<NonZeroU64>,
    /// How long a message is kept, in milliseconds.
    pub age_ms: Option<NonZeroU64>,
}

/// The rules of a stream, in the order they are tried: the first whose
/// pattern matches a subject holds for it.
///
/// They read and print as text:
///
/// ```
/// use deras_core::cut::SubjectRules;
///
/// let text = "device.*.status messages=1; device.*.log bytes=1048576 age=3600000";
/// let rules: SubjectRules = text.parse().unwrap();
/// assert_eq!(rules.len(), 2);
/// assert_eq!(rules.to_string(), text);
/// assert_eq!("".parse(), Ok(SubjectRules::default()));
/// for wrong in ["a", "a messages=0", "a size=1", "a messages=1 messages=2", "a.*b messages=1"] {
///     assert!(wrong.parse::<SubjectRules>().is_err(), "{wrong}");
/// }
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct SubjectRules(Box<[SubjectRule]>);

/// Rules that cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "expected up to {MAX_RULES} rules separated by `;`, each a subject pattern and one or more of \
     `messages=N`, `bytes=N` and `age=MILLISECONDS`"
)]
pub struct RulesError;

impl SubjectRules {
    /// The number of rules.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The rules, in the order they are tried.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &SubjectRule> {
        self.0.iter()
    }

    /// The index of the rule that holds for `subject`.
    #[must_use]
    pub fn position(&self, subject: Subject<'_>) -> Option<u8> {
        let mut rules = (0..).zip(&self.0);
        let rule = rules.find(|(_, rule)| rule.pattern.matches(subject));
        rule.map(|(at, _)| at)
    }

    /// The rule at `index`.
    #[must_use]
    pub fn get(&self, index: u8) -> Option<&SubjectRule> {
        self.0.get(usize::from(index))
    }
}

impl FromStr for SubjectRules {
    type Err = RulesError;

    fn from_str(text: &str) -> Result<Self, RulesError> {
        if text.trim().is_empty() {
            return Ok(Self::default());
        }
        // Bound the work before it is done.
        if text.split(';').count() > MAX_RULES {
            return Err(RulesError);
        }
        let rules: Option<Vec<_>> = text.split(';').map(rule).collect();
        rules.map(|rules| Self(rules.into())).ok_or(RulesError)
    }
}

fn rule(text: &str) -> Option<SubjectRule> {
    let mut words = text.split_whitespace();
    let mut rule = SubjectRule {
        pattern: Pattern::new(words.next()?).ok()?,
        messages: None,
        bytes: None,
        age_ms: None,
    };
    for word in words {
        let (name, value) = word.split_once('=')?;
        let limit = match name {
            "messages" => &mut rule.messages,
            "bytes" => &mut rule.bytes,
            "age" => &mut rule.age_ms,
            _ => return None,
        };
        if value.starts_with('+') || limit.is_some() {
            return None;
        }
        *limit = Some(value.parse().ok()?);
    }
    let has_limit = [rule.messages, rule.bytes, rule.age_ms]
        .iter()
        .any(Option::is_some);
    has_limit.then_some(rule)
}

impl fmt::Display for SubjectRules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (at, rule) in self.0.iter().enumerate() {
            write!(f, "{}{}", if at == 0 { "" } else { "; " }, rule.pattern)?;
            let limits = [
                ("messages", rule.messages),
                ("bytes", rule.bytes),
                ("age", rule.age_ms),
            ];
            for (name, limit) in limits {
                if let Some(limit) = limit {
                    write!(f, " {name}={limit}")?;
                }
            }
        }
        Ok(())
    }
}

/// How much a partition keeps, exactly, and what it knows of its subjects.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Limits {
    /// The most messages.
    pub messages: Option<NonZeroU64>,
    /// The most bytes of batches.
    pub bytes: Option<NonZeroU64>,
    /// What happens at these two.
    pub overflow: Overflow,
    /// How much each subject keeps.
    pub rules: SubjectRules,
    /// Whether to know the last message of every subject.
    pub index: bool,
}

impl Limits {
    /// Whether nothing is asked.
    #[must_use]
    pub const fn is_none(&self) -> bool {
        self.messages.is_none() && self.bytes.is_none() && !self.reads_subjects()
    }

    /// Whether how much makes way for new messages depends on the time, and
    /// not on the messages alone.
    #[must_use]
    pub fn drops_by_time(&self) -> bool {
        let is_limited = self.messages.is_some() || self.bytes.is_some();
        is_limited
            && self.overflow == Overflow::DropOldest
            && self.rules.iter().any(|rule| rule.age_ms.is_some())
    }

    /// Whether each message's subject matters.
    #[must_use]
    pub const fn reads_subjects(&self) -> bool {
        self.index || !self.rules.is_empty()
    }
}
