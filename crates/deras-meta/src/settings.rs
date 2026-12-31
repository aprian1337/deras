// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The settings of streams and of subscriptions, defined once: the catalog
//! checks them, the describe APIs report them, and the site's reference lists
//! them from their tables, so the three cannot drift apart.

use core::fmt;
use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroU64};
use std::collections::BTreeMap;

use deras_core::cut::{Limits, Overflow, SubjectRules};
use deras_proto::batch::MAX_BATCH_LEN;
use deras_storage::FsyncPolicy;

/// The smallest `max_message_bytes`: room for a batch header and a small
/// record.
pub const MIN_MESSAGE_BYTES: u32 = 1024;

/// The longest value a setting takes, in bytes.
pub const MAX_VALUE_LEN: usize = 2048;

/// One setting.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Setting {
    /// Its name, as clients send it.
    pub name: &'static str,
    /// The value in effect when it is not set.
    pub default: &'static str,
    /// The values it takes, as a sentence fragment after "expected".
    pub expected: &'static str,
    /// What it does, in one sentence.
    pub description: &'static str,
}

/// Every stream setting, by name.
pub const SETTINGS: &[Setting] = &[
    Setting {
        name: "delete_acked",
        default: "false",
        expected: "`true` or `false`",
        description: "Remove a segment as soon as every subscription is done with its messages, \
                      as a queue does.",
    },
    Setting {
        name: "fsync",
        default: "per-batch",
        expected: "`per-batch`, `interval:<ms>` with 1 to 4294967295 milliseconds, or `none`",
        description: "When a written batch counts as durable: synced before every acknowledgement, \
                      at most this often, or never (benchmarks and caches only).",
    },
    Setting {
        name: "keep_unread",
        default: "true",
        expected: "`true` or `false`",
        description: "Keep a segment past the retention limits while a subscription still needs \
                      its messages.",
    },
    Setting {
        name: "max_bytes",
        default: "-1",
        expected: "a whole number of bytes from 1 to 9223372036854775807, or -1 for no limit",
        description: "How many bytes of messages each partition keeps. `overflow` says what \
                      happens to one more.",
    },
    Setting {
        name: "max_message_bytes",
        default: "1048576",
        expected: "a whole number of bytes from 1024 to 68157440",
        description: "The largest batch of messages a producer may send to the stream.",
    },
    Setting {
        name: "max_messages",
        default: "-1",
        expected: "a whole number from 1 to 9223372036854775807, or -1 for no limit",
        description: "How many messages each partition keeps. `overflow` says what happens to one \
                      more.",
    },
    Setting {
        name: "overflow",
        default: "auto",
        expected: "`auto`, `drop-oldest` or `reject-publish`",
        description: "At `max_messages` or `max_bytes`: remove the oldest messages, or refuse the \
                      publish until there is room. `auto` refuses with `delete_acked`, as a queue \
                      must not lose messages, and removes otherwise.",
    },
    Setting {
        name: "retention_bytes",
        default: "-1",
        expected: "a whole number of bytes from 1 to 9223372036854775807, or -1 for no limit",
        description: "How much data each partition keeps before its oldest segments are removed.",
    },
    Setting {
        name: "retention_ms",
        default: "604800000",
        expected: "a whole number of milliseconds from 1 to 9223372036854775807, \
                   or -1 to keep messages forever",
        description: "How long messages are kept before their segment is removed.",
    },
    Setting {
        name: "subject_index",
        default: "false",
        expected: "`true` or `false`",
        description: "Know the last message of every subject, so that a publish can depend on it. \
                      Costs about 100 bytes of memory per subject.",
    },
    Setting {
        name: "subject_limits",
        default: "",
        expected: "up to 16 rules separated by `;`, each a subject pattern and one or more of \
                   `messages=N`, `bytes=N` and `age=MILLISECONDS`",
        description: "How much is kept of each subject, such as `device.*.status messages=1`. The \
                      first rule whose pattern matches a subject holds for it.",
    },
    Setting {
        name: "timestamp_type",
        default: "create",
        expected: "`create` (the producer's time) or `append` (the node's time when it writes)",
        description: "Which time a message's timestamp records.",
    },
];

/// What settings belong to: a table of them, and how each reads its value.
pub trait Kind: Copy + fmt::Debug + Default + Eq + 'static {
    /// Every setting, by name.
    const ALL: &'static [Setting];
    /// What has them, for messages.
    const OF: &'static str;
    /// The value in its canonical form, or `None` if the setting does not
    /// take it.
    fn canonical(name: &str, value: &str) -> Option<String>;
}

/// The settings of a stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OfStream;

impl Kind for OfStream {
    const ALL: &'static [Setting] = SETTINGS;
    const OF: &'static str = "stream";

    fn canonical(name: &str, value: &str) -> Option<String> {
        Some(match parse(name, value)? {
            Value::Fsync(policy) => policy.to_string(),
            Value::Timestamp(kind) => kind.to_string(),
            Value::SubjectLimits(rules) => rules.to_string(),
            Value::MessageBytes(_)
            | Value::MaxBytes(_)
            | Value::MaxMessages(_)
            | Value::Overflow(_)
            | Value::SubjectIndex(_)
            | Value::RetentionBytes(_)
            | Value::RetentionMs(_)
            | Value::DeleteAcked(_)
            | Value::KeepUnread(_) => value.to_owned(),
        })
    }
}

/// Which time a message's timestamp records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum TimestampType {
    /// The time the producer set.
    #[default]
    Create,
    /// The node's time when it wrote the batch.
    Append,
}

/// The settings in effect for a stream, typed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamSettings {
    /// When written batches count as durable.
    pub fsync: FsyncPolicy,
    /// The largest batch a producer may send.
    pub max_message_bytes: NonZeroU32,
    /// Bytes each partition keeps, or `None` for no limit.
    pub retention_bytes: Option<NonZeroU64>,
    /// How long messages are kept, or `None` to keep them forever.
    pub retention_ms: Option<NonZeroU64>,
    /// Which time a timestamp records.
    pub timestamp_type: TimestampType,
    /// Whether a segment goes once every subscription is done with it.
    pub delete_acked: bool,
    /// Whether one that a subscription needs stays past the limits.
    pub keep_unread: bool,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self::resolve(&Explicit::default())
    }
}

/// A setting that cannot be used.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SettingError {
    /// No setting has this name.
    #[error("there is no {of} setting `{name}`{}", hint(settings, suggestion.as_deref()))]
    Unknown {
        /// What it was given for.
        of: &'static str,
        /// The settings there are.
        settings: &'static [Setting],
        /// The name given.
        name: String,
        /// The setting it is closest to, if any is close.
        suggestion: Option<&'static str>,
    },
    /// The value is not one the setting takes.
    #[error("`{name}` cannot be `{value}`: expected {expected}")]
    Invalid {
        /// The setting.
        name: &'static str,
        /// The value given, shortened if long.
        value: String,
        /// What it takes.
        expected: &'static str,
    },
    /// Two settings contradict each other.
    #[error("{problem}")]
    Conflict {
        /// What they are, and what to do.
        problem: &'static str,
    },
    /// The same setting is given twice in one request.
    #[error("`{name}` is given twice; give each setting once")]
    Duplicate {
        /// The setting.
        name: &'static str,
    },
}

fn hint(settings: &[Setting], suggestion: Option<&str>) -> String {
    if let Some(name) = suggestion {
        return format!("; did you mean `{name}`?");
    }
    let names: Vec<&str> = settings.iter().map(|setting| setting.name).collect();
    match names.split_last() {
        Some((last, rest)) => format!("; the settings are {} and {last}", rest.join(", ")),
        None => String::new(),
    }
}

/// The settings a stream or a subscription sets itself, by name, each in its
/// canonical form. Those it leaves out take their defaults, so a later release
/// can change a default for all that never chose.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Explicit<K: Kind = OfStream>(BTreeMap<&'static str, String>, PhantomData<K>);

/// Where a setting's value in effect comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Source {
    /// The built-in default.
    Default,
    /// Set on the stream or the subscription.
    Stream,
}

impl<K: Kind> Explicit<K> {
    /// The settings set, by name, in name order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&'static str, &str)> {
        self.0.iter().map(|(name, value)| (*name, value.as_str()))
    }

    /// The value set for `name`, if the stream sets it.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// How many settings the stream sets.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the stream sets none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Checks `entries` and returns them as a stream's settings.
    ///
    /// # Errors
    ///
    /// The first entry with an unknown name, a value the setting does not
    /// take, or a name given twice.
    pub fn parse<'a>(
        entries: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, SettingError> {
        let mut explicit = Self::default();
        explicit.change(entries.into_iter().map(|(name, value)| (name, Some(value))))?;
        Ok(explicit)
    }

    /// Applies `changes`: a value sets the setting, `None` returns it to its
    /// default. Either all apply or, on an error, none does.
    ///
    /// # Errors
    ///
    /// As for [`parse`](Self::parse).
    pub fn change<'a>(
        &mut self,
        changes: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
    ) -> Result<(), SettingError> {
        let mut next = self.0.clone();
        let mut seen = Vec::new();
        for (name, value) in changes {
            let setting = find::<K>(name)?;
            if seen.contains(&setting.name) {
                return Err(SettingError::Duplicate { name: setting.name });
            }
            seen.push(setting.name);
            match value {
                Some(value) => {
                    next.insert(setting.name, canonical::<K>(setting, value)?);
                }
                None => {
                    next.remove(setting.name);
                }
            }
        }
        self.0 = next;
        Ok(())
    }

    /// Every setting with the value in effect and where it comes from, in
    /// name order.
    pub fn effective(&self) -> impl Iterator<Item = (&'static str, &str, Source)> {
        K::ALL.iter().map(|setting| match self.0.get(setting.name) {
            Some(value) => (setting.name, value.as_str(), Source::Stream),
            None => (setting.name, setting.default, Source::Default),
        })
    }

    /// Inserts a value read back from the metadata log, which was checked
    /// when it was written.
    pub(crate) fn restore(&mut self, name: &str, value: &str) -> Result<(), SettingError> {
        let setting = find::<K>(name)?;
        let value = canonical::<K>(setting, value)?;
        self.0.insert(setting.name, value);
        Ok(())
    }
}

impl StreamSettings {
    /// The typed settings in effect for a stream that sets `explicit`.
    #[must_use]
    pub fn resolve(explicit: &Explicit) -> Self {
        let mut settings = Self {
            fsync: FsyncPolicy::PerBatch,
            max_message_bytes: NonZeroU32::MIN,
            retention_bytes: None,
            retention_ms: None,
            timestamp_type: TimestampType::Create,
            delete_acked: false,
            keep_unread: true,
        };
        for (name, value, _) in explicit.effective() {
            // Every value in effect is a default or was checked on the way in.
            let parsed = parse(name, value);
            debug_assert!(parsed.is_some(), "{name} = {value} was checked");
            match parsed {
                Some(Value::Fsync(policy)) => settings.fsync = policy,
                Some(Value::MessageBytes(bytes)) => settings.max_message_bytes = bytes,
                Some(Value::RetentionBytes(bytes)) => settings.retention_bytes = bytes,
                Some(Value::RetentionMs(ms)) => settings.retention_ms = ms,
                Some(Value::Timestamp(kind)) => settings.timestamp_type = kind,
                Some(Value::DeleteAcked(on)) => settings.delete_acked = on,
                Some(Value::KeepUnread(on)) => settings.keep_unread = on,
                Some(
                    Value::MaxBytes(_)
                    | Value::MaxMessages(_)
                    | Value::Overflow(_)
                    | Value::SubjectIndex(_)
                    | Value::SubjectLimits(_),
                )
                | None => {}
            }
        }
        settings
    }
}

impl Explicit {
    /// How much each partition of the stream keeps, exactly.
    ///
    /// # Errors
    ///
    /// [`SettingError::Conflict`] if the settings would have a queue drop
    /// messages.
    pub fn limits(&self) -> Result<Limits, SettingError> {
        let mut limits = Limits::default();
        let (mut overflow, mut is_queue) = (None, false);
        for (name, value, _) in self.effective() {
            match parse(name, value) {
                Some(Value::MaxBytes(bytes)) => limits.bytes = bytes,
                Some(Value::MaxMessages(messages)) => limits.messages = messages,
                Some(Value::Overflow(policy)) => overflow = policy,
                Some(Value::SubjectIndex(on)) => limits.index = on,
                Some(Value::SubjectLimits(rules)) => limits.rules = rules,
                Some(Value::DeleteAcked(on)) => is_queue = on,
                _ => {}
            }
        }
        let problem = if !is_queue {
            None
        } else if overflow == Some(Overflow::DropOldest) {
            Some(
                "`delete_acked` makes the stream a queue, which never drops a message to make \
                 room: set `overflow` to `reject-publish`, or leave it out",
            )
        } else if !limits.rules.is_empty() {
            Some(
                "`delete_acked` makes the stream a queue, which never drops a message for a newer \
                 one: leave out `subject_limits`",
            )
        } else {
            None
        };
        if let Some(problem) = problem {
            return Err(SettingError::Conflict { problem });
        }
        limits.overflow = overflow.unwrap_or(if is_queue {
            Overflow::RejectPublish
        } else {
            Overflow::DropOldest
        });
        Ok(limits)
    }
}

impl fmt::Display for TimestampType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Create => "create",
            Self::Append => "append",
        })
    }
}

/// A setting's value, typed.
enum Value {
    Fsync(FsyncPolicy),
    MessageBytes(NonZeroU32),
    RetentionBytes(Option<NonZeroU64>),
    RetentionMs(Option<NonZeroU64>),
    Timestamp(TimestampType),
    DeleteAcked(bool),
    KeepUnread(bool),
    MaxBytes(Option<NonZeroU64>),
    MaxMessages(Option<NonZeroU64>),
    /// `None` for `auto`.
    Overflow(Option<Overflow>),
    SubjectIndex(bool),
    SubjectLimits(SubjectRules),
}

fn find<K: Kind>(name: &str) -> Result<&'static Setting, SettingError> {
    K::ALL
        .iter()
        .find(|setting| setting.name == name)
        .ok_or_else(|| SettingError::Unknown {
            of: K::OF,
            settings: K::ALL,
            name: shorten(name),
            suggestion: suggest(K::ALL, name),
        })
}

/// `true` or `false`.
pub(crate) fn flag(value: &str) -> Option<bool> {
    value.parse().ok()
}

/// `-1`, or a whole number from 1 to `i64::MAX`, as Kafka takes them; 0
/// stands for `-1`, no limit, which no other value reads as.
pub(crate) fn limit(value: &str) -> Option<u64> {
    if value == "-1" {
        return Some(0);
    }
    let n: u64 = whole(value)?;
    (1..=i64::MAX.unsigned_abs()).contains(&n).then_some(n)
}

/// A whole number written plainly: digits only, no sign, no leading zero.
pub(crate) fn whole<T: core::str::FromStr>(value: &str) -> Option<T> {
    let plain = !value.is_empty()
        && value.bytes().all(|b| b.is_ascii_digit())
        && (value == "0" || !value.starts_with('0'));
    if plain { value.parse().ok() } else { None }
}

fn parse(name: &str, value: &str) -> Option<Value> {
    match name {
        "fsync" => value.parse().ok().map(Value::Fsync),
        "max_message_bytes" => {
            let n: u32 = whole(value)?;
            (MIN_MESSAGE_BYTES..=MAX_BATCH_LEN)
                .contains(&n)
                .then(|| NonZeroU32::new(n).map(Value::MessageBytes))?
        }
        "retention_bytes" => limit(value).map(|n| Value::RetentionBytes(NonZeroU64::new(n))),
        "retention_ms" => limit(value).map(|n| Value::RetentionMs(NonZeroU64::new(n))),
        "timestamp_type" => match value {
            "create" => Some(Value::Timestamp(TimestampType::Create)),
            "append" => Some(Value::Timestamp(TimestampType::Append)),
            _ => None,
        },
        "delete_acked" => flag(value).map(Value::DeleteAcked),
        "keep_unread" => flag(value).map(Value::KeepUnread),
        "max_bytes" => limit(value).map(|n| Value::MaxBytes(NonZeroU64::new(n))),
        "max_messages" => limit(value).map(|n| Value::MaxMessages(NonZeroU64::new(n))),
        "overflow" => match value {
            "auto" => Some(Value::Overflow(None)),
            "drop-oldest" => Some(Value::Overflow(Some(Overflow::DropOldest))),
            "reject-publish" => Some(Value::Overflow(Some(Overflow::RejectPublish))),
            _ => None,
        },
        "subject_index" => flag(value).map(Value::SubjectIndex),
        "subject_limits" => value.parse().ok().map(Value::SubjectLimits),
        _ => None,
    }
}

/// The value as it is stored and reported, or why it is refused.
fn canonical<K: Kind>(setting: &'static Setting, value: &str) -> Result<String, SettingError> {
    Some(value)
        .filter(|value| value.len() <= MAX_VALUE_LEN)
        .and_then(|value| K::canonical(setting.name, value))
        .ok_or_else(|| SettingError::Invalid {
            name: setting.name,
            value: shorten(value),
            expected: setting.expected,
        })
}

/// A value to quote in a message: at most 64 characters, cut on a character
/// boundary.
fn shorten(text: &str) -> String {
    const MAX: usize = 64;
    match text.char_indices().nth(MAX) {
        Some((cut, _)) => format!("{}…", &text[..cut]),
        None => text.to_owned(),
    }
}

/// The setting whose name is within two edits of `name`, if one is.
fn suggest(settings: &'static [Setting], name: &str) -> Option<&'static str> {
    settings
        .iter()
        .map(|setting| (distance(name, setting.name), setting.name))
        .filter(|&(d, _)| d <= 2)
        .min_by_key(|&(d, _)| d)
        .map(|(_, name)| name)
}

/// Levenshtein distance over bytes, for names of at most 64 bytes.
fn distance(a: &str, b: &str) -> usize {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() > 64 {
        return usize::MAX;
    }
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, &ca) in a.iter().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (above + 1)
                .min(row[j] + 1)
                .min(diagonal + usize::from(ca != cb));
            diagonal = above;
        }
    }
    row[b.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_typed() {
        for setting in SETTINGS {
            assert!(
                parse(setting.name, setting.default).is_some(),
                "{}",
                setting.name
            );
            assert_eq!(
                canonical::<OfStream>(setting, setting.default).unwrap(),
                setting.default
            );
        }
        let names: Vec<&str> = SETTINGS.iter().map(|s| s.name).collect();
        let mut sorted = names.clone();
        sorted.sort_unstable();
        assert_eq!(names, sorted, "SETTINGS is in name order");
        assert_eq!(
            StreamSettings::default(),
            StreamSettings {
                fsync: FsyncPolicy::PerBatch,
                max_message_bytes: NonZeroU32::new(1 << 20).unwrap(),
                retention_bytes: None,
                retention_ms: NonZeroU64::new(7 * 24 * 3600 * 1000),
                timestamp_type: TimestampType::Create,
                delete_acked: false,
                keep_unread: true,
            }
        );
    }

    #[test]
    fn values_are_checked_and_kept_in_canonical_form() {
        let explicit = Explicit::<OfStream>::parse([
            ("retention_ms", "-1"),
            ("fsync", "interval:250"),
            ("max_message_bytes", "1024"),
            ("timestamp_type", "append"),
            ("retention_bytes", "9223372036854775807"),
            ("delete_acked", "true"),
            ("keep_unread", "false"),
            ("max_bytes", "10"),
            ("max_messages", "-1"),
            ("overflow", "reject-publish"),
            ("subject_index", "true"),
            ("subject_limits", " a.b   bytes=5 messages=1 ;c age=1"),
        ])
        .unwrap();
        let settings = StreamSettings::resolve(&explicit);
        assert_eq!(settings.retention_ms, None);
        assert_eq!(
            settings.retention_bytes,
            NonZeroU64::new(i64::MAX.unsigned_abs())
        );
        assert_eq!(settings.max_message_bytes.get(), 1024);
        assert_eq!(settings.timestamp_type, TimestampType::Append);
        assert_eq!((settings.delete_acked, settings.keep_unread), (true, false));
        assert_eq!(explicit.get("fsync"), Some("interval:250"));
        let sources: Vec<Source> = explicit.effective().map(|(_, _, s)| s).collect();
        assert!(sources.iter().all(|&s| s == Source::Stream));
        let rules = "a.b messages=1 bytes=5; c age=1";
        assert_eq!(explicit.get("subject_limits"), Some(rules));
    }

    #[test]
    fn a_queue_never_drops_a_message_to_make_room() {
        let limits = |settings: &[(&str, &str)]| {
            Explicit::<OfStream>::parse(settings.iter().copied())
                .unwrap()
                .limits()
        };
        assert_eq!(limits(&[]), Ok(Limits::default()));
        let set = [
            ("max_bytes", "10"),
            ("max_messages", "5"),
            ("subject_index", "true"),
            ("subject_limits", "a messages=1"),
        ];
        let some = limits(&set).unwrap();
        assert_eq!(some.bytes, NonZeroU64::new(10));
        assert_eq!(some.messages, NonZeroU64::new(5));
        assert_eq!((some.index, some.rules.len()), (true, 1));
        assert_eq!(some.overflow, Overflow::DropOldest);

        let queue = ("delete_acked", "true");
        assert_eq!(limits(&[queue]).unwrap().overflow, Overflow::RejectPublish);
        let reject = ("overflow", "reject-publish");
        assert_eq!(limits(&[reject]).unwrap().overflow, Overflow::RejectPublish);
        for wrong in [("overflow", "drop-oldest"), ("subject_limits", "a age=1")] {
            let error = limits(&[queue, wrong]).unwrap_err().to_string();
            assert!(error.contains("never drops a message"), "{error}");
            assert!(error.contains(wrong.0), "{error}");
        }
    }

    #[test]
    fn refusals_name_the_setting_and_what_it_takes() {
        let bad = [
            ("retention_ms", "0"),
            ("retention_ms", "-2"),
            ("retention_ms", "+5"),
            ("retention_ms", "007"),
            ("retention_ms", "9223372036854775808"),
            ("retention_bytes", ""),
            ("max_message_bytes", "1023"),
            ("max_message_bytes", "68157441"),
            ("fsync", "interval:0"),
            ("fsync", "always"),
            ("delete_acked", "yes"),
            ("timestamp_type", "Create"),
            ("max_bytes", "0"),
            ("max_messages", "many"),
            ("overflow", "drop"),
            ("subject_index", "1"),
            ("subject_limits", "a"),
        ];
        for (name, value) in bad {
            let err = Explicit::<OfStream>::parse([(name, value)]).unwrap_err();
            assert!(
                matches!(&err, SettingError::Invalid { name: n, .. } if *n == name),
                "{name} = {value}: {err}"
            );
            assert!(err.to_string().contains("expected"), "{err}");
        }
        let long = "9".repeat(200);
        let err = Explicit::<OfStream>::parse([("retention_ms", long.as_str())]).unwrap_err();
        assert!(err.to_string().chars().count() < 260, "{err}");
    }

    #[test]
    fn unknown_names_suggest_the_closest_setting() {
        let err = Explicit::<OfStream>::parse([("retention_mss", "5")]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "there is no stream setting `retention_mss`; did you mean `retention_ms`?"
        );
        let err = Explicit::<OfStream>::parse([("color", "red")]).unwrap_err();
        assert!(
            err.to_string()
                .ends_with("subject_limits and timestamp_type"),
            "{err}"
        );
        let err =
            Explicit::<OfStream>::parse([("fsync", "none"), ("fsync", "per-batch")]).unwrap_err();
        assert_eq!(err, SettingError::Duplicate { name: "fsync" });
    }

    #[test]
    fn a_change_applies_whole_or_not_at_all() {
        let mut explicit = Explicit::<OfStream>::parse([("retention_ms", "1000")]).unwrap();
        let before = explicit.clone();
        assert!(
            explicit
                .change([("retention_ms", None), ("fsync", Some("never"))])
                .is_err()
        );
        assert_eq!(explicit, before);
        explicit
            .change([("retention_ms", None), ("fsync", Some("none"))])
            .unwrap();
        assert_eq!(explicit.iter().collect::<Vec<_>>(), [("fsync", "none")]);
    }

    #[test]
    fn distance_counts_the_fewest_edits() {
        for (a, b, edits) in [
            ("", "", 0),
            ("abc", "abc", 0),
            ("ab", "", 2),
            ("", "abc", 3),
            ("abc", "abd", 1),
            ("flaw", "lawn", 2),
            ("kitten", "sitting", 3),
            ("fsync", "fysnc", 2),
        ] {
            assert_eq!(distance(a, b), edits, "{a:?} to {b:?}");
        }
        // Names past 64 bytes are never compared; 64 bytes still are.
        let long = "a".repeat(64);
        assert_eq!(distance(&long, &long), 0);
        assert_eq!(distance(&"a".repeat(65), "a"), usize::MAX);
    }

    #[test]
    fn a_value_is_checked_up_to_its_length_limit() {
        let fsync = SETTINGS.iter().find(|s| s.name == "fsync").unwrap();
        // Leading zeros are a valid interval, so only the limit refuses these.
        let at_limit = format!("interval:{:0>width$}", 250, width = MAX_VALUE_LEN - 9);
        assert_eq!(at_limit.len(), MAX_VALUE_LEN);
        assert_eq!(
            canonical::<OfStream>(fsync, &at_limit).unwrap(),
            "interval:250"
        );
        let over = format!("interval:{:0>width$}", 250, width = MAX_VALUE_LEN - 8);
        assert!(matches!(
            canonical::<OfStream>(fsync, &over),
            Err(SettingError::Invalid { name: "fsync", .. })
        ));
    }

    #[test]
    fn explicit_settings_know_whether_they_hold_any() {
        assert!(Explicit::<OfStream>::default().is_empty());
        let one = Explicit::<OfStream>::parse([("fsync", "none")]).unwrap();
        assert!(!one.is_empty());
        assert_eq!(one.len(), 1);
    }
}
