// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The error codes of the native protocol (ADR 0007, PLAN 16.3).
//!
//! Every response starts with an [`ErrorCode`]. Its [`ErrorClass`] tells the
//! SDK what to do: retry, refresh metadata and retry, wait, or give up. The
//! numbers are permanent: a code is never renumbered or reused, and the HTTP
//! API carries the same number in its problem details.
//!
//! ```
//! use deras_proto::error::{ErrorClass, ErrorCode};
//!
//! let code = ErrorCode::NOT_LEADER;
//! assert_eq!(code.get(), 24);
//! assert_eq!(code.name(), Some("not_leader"));
//! assert_eq!(code.class(), Some(ErrorClass::RefreshAndRetry));
//! assert!(ErrorCode::NONE.is_ok());
//!
//! // A code from a newer server is kept, and treated as fatal.
//! let unknown = ErrorCode::new(999);
//! assert_eq!(unknown.name(), None);
//! assert_eq!(unknown.class(), Some(ErrorClass::Fatal));
//! ```

use core::fmt;

/// What a client does about an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorClass {
    /// Retry the same request after a backoff.
    Retryable,
    /// Refresh metadata, then retry.
    RefreshAndRetry,
    /// Retry after the response's `retry_after_ms`.
    Throttled,
    /// Retrying does not help.
    Fatal,
}

impl ErrorClass {
    /// The class as PLAN 16.3 and the HTTP problem details spell it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Retryable => "retryable",
            Self::RefreshAndRetry => "refresh_and_retry",
            Self::Throttled => "throttled",
            Self::Fatal => "fatal",
        }
    }
}

impl fmt::Display for ErrorClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// An error code: 0 for success, or one of the codes in ADR 0007.
///
/// A code this build does not know is kept as it is, so a newer server's
/// errors still reach the application with their number.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ErrorCode(u16);

/// One row of the code table.
struct Entry {
    code: ErrorCode,
    name: &'static str,
    class: Option<ErrorClass>,
    meaning: &'static str,
}

macro_rules! codes {
    ($( $(#[doc = $doc:literal])* $konst:ident = $value:literal, $name:literal, $class:expr; )*) => {
        impl ErrorCode {
            $( $(#[doc = $doc])* pub const $konst: Self = Self($value); )*

            /// Every code this build knows, in numeric order.
            pub const ALL: &'static [Self] = &[$(Self::$konst),*];
        }

        const TABLE: &[Entry] = &[$(
            Entry {
                code: ErrorCode::$konst,
                name: $name,
                class: $class,
                meaning: concat!($($doc),*),
            },
        )*];
    };
}

codes! {
    /// Success.
    NONE = 0, "none", None;
    /// A bug on the server; the message and the server log have details.
    UNKNOWN_SERVER_ERROR = 1, "unknown_server_error", Some(ErrorClass::Fatal);
    /// A frame or message could not be decoded; the connection is closed.
    MALFORMED_FRAME = 2, "malformed_frame", Some(ErrorClass::Fatal);
    /// `frame_len` or `meta_len` is over the limit; the connection is closed.
    FRAME_TOO_LARGE = 3, "frame_too_large", Some(ErrorClass::Fatal);
    /// A request came before `Hello`; the connection is closed.
    HANDSHAKE_REQUIRED = 4, "handshake_required", Some(ErrorClass::Fatal);
    /// The server does not know this `api_key`.
    UNSUPPORTED_API = 5, "unsupported_api", Some(ErrorClass::Fatal);
    /// The server does not support this `api_version`.
    UNSUPPORTED_VERSION = 6, "unsupported_version", Some(ErrorClass::Fatal);
    /// A field is missing or out of range; the message names it.
    INVALID_REQUEST = 7, "invalid_request", Some(ErrorClass::Fatal);
    /// Authenticate first (M5).
    AUTHENTICATION_REQUIRED = 8, "authentication_required", Some(ErrorClass::Fatal);
    /// Wrong or expired credentials (M5).
    AUTHENTICATION_FAILED = 9, "authentication_failed", Some(ErrorClass::Fatal);
    /// The principal may not do this (M5).
    NOT_AUTHORIZED = 10, "not_authorized", Some(ErrorClass::Fatal);
    /// The deadline passed before the work finished.
    DEADLINE_EXCEEDED = 11, "deadline_exceeded", Some(ErrorClass::Retryable);
    /// The client cancelled the request.
    CANCELLED = 12, "cancelled", Some(ErrorClass::Fatal);
    /// More in-flight requests than `max_in_flight`.
    TOO_MANY_REQUESTS = 13, "too_many_requests", Some(ErrorClass::Throttled);
    /// Admission control refused the request before doing any work.
    SERVER_BUSY = 14, "server_busy", Some(ErrorClass::Throttled);
    /// A namespace or principal quota is used up (M5).
    QUOTA_EXCEEDED = 15, "quota_exceeded", Some(ErrorClass::Throttled);
    /// The node is stopping; reconnect, to another node from M4.
    SHUTTING_DOWN = 16, "shutting_down", Some(ErrorClass::RefreshAndRetry);
    /// No stream with this name or ID.
    UNKNOWN_STREAM = 20, "unknown_stream", Some(ErrorClass::Fatal);
    /// A stream with this name already exists.
    STREAM_EXISTS = 21, "stream_exists", Some(ErrorClass::Fatal);
    /// A stream option is invalid; the message names the option and the fix.
    INVALID_CONFIG = 22, "invalid_config", Some(ErrorClass::Fatal);
    /// No partition with this `partition_uid` on this node.
    UNKNOWN_PARTITION = 23, "unknown_partition", Some(ErrorClass::RefreshAndRetry);
    /// This node does not lead the partition (M4).
    NOT_LEADER = 24, "not_leader", Some(ErrorClass::RefreshAndRetry);
    /// A subscription reached the wrong shard; `shard_hint` names the right one.
    WRONG_SHARD = 25, "wrong_shard", Some(ErrorClass::RefreshAndRetry);
    /// A subject or pattern breaks the naming rules.
    INVALID_SUBJECT = 26, "invalid_subject", Some(ErrorClass::Fatal);
    /// No stream in the namespace captures this subject, or the batch went to a stream that does not.
    SUBJECT_NOT_CAPTURED = 27, "subject_not_captured", Some(ErrorClass::Fatal);
    /// Another stream already captures part of these subjects.
    SUBJECT_OVERLAP = 28, "subject_overlap", Some(ErrorClass::Fatal);
    /// A CRC did not match; the batch was damaged in transit.
    CORRUPT_BATCH = 29, "corrupt_batch", Some(ErrorClass::Retryable);
    /// The batch breaks a rule: wrong `partition_uid`, bad offsets, a missing subject, or an unknown reserved header.
    INVALID_BATCH = 30, "invalid_batch", Some(ErrorClass::Fatal);
    /// Larger than the stream's `max_message_bytes`.
    BATCH_TOO_LARGE = 31, "batch_too_large", Some(ErrorClass::Fatal);
    /// The requested offset is before the start or after the end of the log; the response gives both.
    OFFSET_OUT_OF_RANGE = 32, "offset_out_of_range", Some(ErrorClass::Fatal);
    /// The disk reached its limit; produce is refused until retention frees space.
    STORAGE_FULL = 33, "storage_full", Some(ErrorClass::Throttled);
    /// The partition hit an I/O error and is recovering.
    STORAGE_ERROR = 34, "storage_error", Some(ErrorClass::Retryable);
    /// Fewer in-sync replicas than `acks=quorum` needs (M4).
    NOT_ENOUGH_REPLICAS = 35, "not_enough_replicas", Some(ErrorClass::Retryable);
    /// The disk damaged the records at this offset and nothing can read them; read on from the `next_offset` of the response. Every other offset is served.
    DATA_DAMAGED = 36, "data_damaged", Some(ErrorClass::Fatal);
    /// The stream keeps no more than this, and nothing it holds may make way; retry when messages are done.
    STREAM_FULL = 37, "stream_full", Some(ErrorClass::Throttled);
    /// Another message came since the one the publish expects to be the last; the response gives the offset of the last one.
    WRONG_LAST_OFFSET = 38, "wrong_last_offset", Some(ErrorClass::Fatal);
    /// The partition knows as many subjects as it can, and the batch has another one.
    TOO_MANY_SUBJECTS = 39, "too_many_subjects", Some(ErrorClass::Fatal);
    /// A sequence number gap; the producer must re-initialize.
    OUT_OF_ORDER_SEQUENCE = 40, "out_of_order_sequence", Some(ErrorClass::Fatal);
    /// A newer instance with the same producer name took over.
    PRODUCER_FENCED = 41, "producer_fenced", Some(ErrorClass::Fatal);
    /// The producer ID expired or was never issued; call `InitProducerId` again.
    UNKNOWN_PRODUCER = 42, "unknown_producer", Some(ErrorClass::Fatal);
    /// The partition, or the node's list of named producers, holds as many producers as it may, none idle long enough to drop; retry later.
    TOO_MANY_PRODUCERS = 43, "too_many_producers", Some(ErrorClass::Throttled);
    /// The stream has no such subscription, or `Credit` or `Cancel` named none that is open.
    UNKNOWN_SUBSCRIPTION = 60, "unknown_subscription", Some(ErrorClass::Fatal);
    /// The stream has a subscription with this name.
    SUBSCRIPTION_EXISTS = 61, "subscription_exists", Some(ErrorClass::Fatal);
    /// The subscription is exclusive and has its consumer; retry when that one has left.
    SUBSCRIPTION_IN_USE = 62, "subscription_in_use", Some(ErrorClass::Retryable);
    /// The subscription has as many consumers as its `max_consumers` allows; retry later.
    TOO_MANY_CONSUMERS = 63, "too_many_consumers", Some(ErrorClass::Throttled);
    /// The message was settled already, or somebody else got it since: this delivery no longer counts.
    LOCK_LOST = 64, "lock_lost", Some(ErrorClass::Fatal);
    /// Another member of the consumer group has the partition now, or a newer one with the same instance ID took this member's place.
    MEMBER_FENCED = 65, "member_fenced", Some(ErrorClass::Fatal);
    /// The consumer group does not know the member, or not any more; it has to join again.
    UNKNOWN_MEMBER = 66, "unknown_member", Some(ErrorClass::Fatal);
}

impl ErrorCode {
    /// Wraps a code read from the wire, known or not.
    #[must_use]
    pub const fn new(value: u16) -> Self {
        Self(value)
    }

    /// The code's number.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }

    /// Whether this is [`ErrorCode::NONE`].
    #[must_use]
    pub const fn is_ok(self) -> bool {
        self.0 == 0
    }

    const fn entry(self) -> Option<&'static Entry> {
        let mut rest = TABLE;
        while let [entry, tail @ ..] = rest {
            if entry.code.0 == self.0 {
                return Some(entry);
            }
            rest = tail;
        }
        None
    }

    /// The code's name in snake case, or `None` for a code this build does
    /// not know.
    #[must_use]
    pub const fn name(self) -> Option<&'static str> {
        match self.entry() {
            Some(entry) => Some(entry.name),
            None => None,
        }
    }

    /// What a client does about the error: `None` for [`ErrorCode::NONE`].
    /// A code this build does not know is [`ErrorClass::Fatal`], so a client
    /// never retries a write on an error it cannot interpret.
    #[must_use]
    pub const fn class(self) -> Option<ErrorClass> {
        match self.entry() {
            Some(entry) => entry.class,
            None => Some(ErrorClass::Fatal),
        }
    }

    /// One sentence on what the code means, or `None` for a code this build
    /// does not know.
    #[must_use]
    pub const fn meaning(self) -> Option<&'static str> {
        match self.entry() {
            Some(entry) => Some(entry.meaning),
            None => None,
        }
    }
}

/// Formats the name and number, as in `not_leader (24)`, or the number alone
/// for a code this build does not know.
impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(name) => write!(f, "{name} ({})", self.0),
            None => write!(f, "error {}", self.0),
        }
    }
}

impl From<u16> for ErrorCode {
    fn from(value: u16) -> Self {
        Self(value)
    }
}

impl From<ErrorCode> for u16 {
    fn from(code: ErrorCode) -> Self {
        code.0
    }
}

#[cfg(test)]
mod tests {
    use super::{ErrorClass, ErrorCode};

    /// ADR 0007's table, row by row. A failure here means a number, a name,
    /// or a class changed, which the protocol forbids.
    #[test]
    fn codes_match_adr_0007() {
        use ErrorClass::{Fatal, RefreshAndRetry, Retryable, Throttled};
        let adr: &[(u16, &str, Option<ErrorClass>)] = &[
            (0, "none", None),
            (1, "unknown_server_error", Some(Fatal)),
            (2, "malformed_frame", Some(Fatal)),
            (3, "frame_too_large", Some(Fatal)),
            (4, "handshake_required", Some(Fatal)),
            (5, "unsupported_api", Some(Fatal)),
            (6, "unsupported_version", Some(Fatal)),
            (7, "invalid_request", Some(Fatal)),
            (8, "authentication_required", Some(Fatal)),
            (9, "authentication_failed", Some(Fatal)),
            (10, "not_authorized", Some(Fatal)),
            (11, "deadline_exceeded", Some(Retryable)),
            (12, "cancelled", Some(Fatal)),
            (13, "too_many_requests", Some(Throttled)),
            (14, "server_busy", Some(Throttled)),
            (15, "quota_exceeded", Some(Throttled)),
            (16, "shutting_down", Some(RefreshAndRetry)),
            (20, "unknown_stream", Some(Fatal)),
            (21, "stream_exists", Some(Fatal)),
            (22, "invalid_config", Some(Fatal)),
            (23, "unknown_partition", Some(RefreshAndRetry)),
            (24, "not_leader", Some(RefreshAndRetry)),
            (25, "wrong_shard", Some(RefreshAndRetry)),
            (26, "invalid_subject", Some(Fatal)),
            (27, "subject_not_captured", Some(Fatal)),
            (28, "subject_overlap", Some(Fatal)),
            (29, "corrupt_batch", Some(Retryable)),
            (30, "invalid_batch", Some(Fatal)),
            (31, "batch_too_large", Some(Fatal)),
            (32, "offset_out_of_range", Some(Fatal)),
            (33, "storage_full", Some(Throttled)),
            (34, "storage_error", Some(Retryable)),
            (35, "not_enough_replicas", Some(Retryable)),
            (36, "data_damaged", Some(Fatal)),
            (37, "stream_full", Some(Throttled)),
            (38, "wrong_last_offset", Some(Fatal)),
            (39, "too_many_subjects", Some(Fatal)),
            (40, "out_of_order_sequence", Some(Fatal)),
            (41, "producer_fenced", Some(Fatal)),
            (42, "unknown_producer", Some(Fatal)),
            (43, "too_many_producers", Some(Throttled)),
            (60, "unknown_subscription", Some(Fatal)),
            (61, "subscription_exists", Some(Fatal)),
            (62, "subscription_in_use", Some(Retryable)),
            (63, "too_many_consumers", Some(Throttled)),
            (64, "lock_lost", Some(Fatal)),
            (65, "member_fenced", Some(Fatal)),
            (66, "unknown_member", Some(Fatal)),
        ];
        assert_eq!(ErrorCode::ALL.len(), adr.len());
        for (code, &(number, name, class)) in ErrorCode::ALL.iter().zip(adr) {
            assert_eq!(code.get(), number);
            assert_eq!(code.name(), Some(name));
            assert_eq!(code.class(), class, "{name}");
            assert!(code.meaning().is_some_and(|m| m.ends_with('.')), "{name}");
            assert_eq!(ErrorCode::new(number), *code);
        }
    }

    #[test]
    fn unknown_codes_are_fatal_and_keep_their_number() {
        for number in [17, 19, 44, 59, 67, 999, u16::MAX] {
            let code = ErrorCode::from(number);
            assert_eq!(code.name(), None);
            assert_eq!(code.meaning(), None);
            assert_eq!(code.class(), Some(ErrorClass::Fatal));
            assert_eq!(u16::from(code), number);
            assert_eq!(code.to_string(), format!("error {number}"));
        }
    }

    #[test]
    fn only_none_is_ok() {
        assert!(ErrorCode::NONE.is_ok());
        assert!(ErrorCode::default().is_ok());
        for code in &ErrorCode::ALL[1..] {
            assert!(!code.is_ok(), "{code}");
        }
    }

    #[test]
    fn display_names_the_code_and_its_number() {
        assert_eq!(ErrorCode::WRONG_SHARD.to_string(), "wrong_shard (25)");
        assert_eq!(ErrorCode::NONE.to_string(), "none (0)");
    }

    #[test]
    fn classes_are_spelled_as_in_plan_16_3() {
        let names: Vec<String> = [
            ErrorClass::Retryable,
            ErrorClass::RefreshAndRetry,
            ErrorClass::Throttled,
            ErrorClass::Fatal,
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        assert_eq!(
            names,
            ["retryable", "refresh_and_retry", "throttled", "fatal"]
        );
    }
}
