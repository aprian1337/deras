// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What can go wrong, as one type.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use deras_proto::error::{ErrorClass, ErrorCode};
use deras_proto::subject::SubjectError;

use crate::Offset;
use crate::config::ConfigError;

/// Why an operation failed.
///
/// The client has already retried what retrying can fix (PLAN 16.3), so code
/// above it should not add a retry loop of its own.
/// [`is_retryable`](Error::is_retryable) says whether trying again later may
/// help.
#[derive(Clone, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The configuration is invalid; nothing was sent.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// No connection to the server could be opened.
    #[error("cannot connect to {address}: {source}")]
    Connect {
        /// The address tried last.
        address: String,
        /// What the operating system reported.
        source: Arc<io::Error>,
    },
    /// An open connection ended before the answer came. Whether the server
    /// did the work is not known.
    #[error("the connection to {address} was lost: {reason}")]
    ConnectionLost {
        /// The server's address.
        address: String,
        /// Why it ended.
        reason: String,
    },
    /// The server refused the request.
    #[error("the server refused {api}: {message} ({code})")]
    Server {
        /// The request, such as `Produce`.
        api: &'static str,
        /// The error code, the same in every SDK and in the documentation.
        code: ErrorCode,
        /// What happened and what to do, as the server put it.
        message: String,
    },
    /// The server did not answer within the request timeout.
    #[error("no answer to {what} within {} ms", after.as_millis())]
    Timeout {
        /// What was asked.
        what: &'static str,
        /// How long the client waited.
        after: Duration,
    },
    /// A record was not confirmed within `producer.delivery_timeout_ms`,
    /// retries included. It may still have been written.
    #[error(
        "the record was not confirmed within {} ms{}",
        after.as_millis(),
        last.as_ref().map_or_default(|e| format!("; the last attempt failed: {e}"))
    )]
    DeliveryTimeout {
        /// The delivery timeout.
        after: Duration,
        /// Why the last attempt failed, if one did.
        last: Option<Box<Error>>,
    },
    /// The producer's buffer stayed full for `producer.max_block_ms`, or was
    /// full and the producer does not wait.
    #[error(
        "the producer's buffer of {max_bytes} bytes is full: records are published faster than \
         the server confirms them; publish less, or raise producer.buffer_max_bytes"
    )]
    BufferFull {
        /// `producer.buffer_max_bytes`.
        max_bytes: u64,
    },
    /// A message is larger than the stream takes.
    #[error(
        "the message takes {len} bytes, over the limit of {max}; send less, or raise the \
         stream's max_message_bytes or producer.buffer_max_bytes, whichever is smaller"
    )]
    MessageTooLarge {
        /// Bytes the message takes in a batch of its own.
        len: usize,
        /// The limit it is over.
        max: usize,
    },
    /// A message cannot be sent as it is.
    #[error("the message is invalid: {0}")]
    InvalidMessage(String),
    /// A subject or a filter breaks the naming rules.
    #[error("`{subject}` is not a valid subject: {source}")]
    InvalidSubject {
        /// The subject as given.
        subject: String,
        /// The rule it breaks.
        source: SubjectError,
    },
    /// The stream does not capture the message's subject.
    #[error(
        "stream {stream} does not capture subject {subject}; it captures {}",
        patterns.join(", ")
    )]
    NotCaptured {
        /// The stream.
        stream: String,
        /// The message's subject.
        subject: String,
        /// The subject patterns the stream captures.
        patterns: Vec<String>,
    },
    /// The stream has no such partition.
    #[error("stream {stream} has no partition {partition}; it has {count}")]
    UnknownPartition {
        /// The stream.
        stream: String,
        /// The partition asked for.
        partition: u32,
        /// How many partitions it has, numbered from 0.
        count: u32,
    },
    /// A consumer asked for an offset the partition does not hold: retention
    /// removed it, or it was never written.
    #[error(
        "offset {requested} of partition {partition} of stream {stream} is outside what it \
         holds, {earliest} to {latest}; start from one of these, or from Start::Earliest"
    )]
    OffsetOutOfRange {
        /// The stream.
        stream: String,
        /// The partition.
        partition: u32,
        /// The offset asked for.
        requested: Offset,
        /// The first offset the partition still holds.
        earliest: Offset,
        /// The offset the next record gets.
        latest: Offset,
    },
    /// A message was not written, because the last one in its partition, or
    /// with its subject, is not the one it
    /// [expected](crate::Message::expect_last).
    #[error(
        "the message was not written to partition {partition} of stream {stream}: {}",
        last.map_or_else(
            || "it expects a message before it, and there is none".to_owned(),
            |last| format!("the last message is at offset {last}, not where it expects it"),
        )
    )]
    WrongLastOffset {
        /// The stream.
        stream: String,
        /// The partition.
        partition: u32,
        /// The offset of the last message there is, or `None` if there is
        /// none.
        last: Option<Offset>,
    },
    /// A message of a queue was not the consumer's any more when it was
    /// settled: its lock had run out and somebody else got it, or it was
    /// settled before. If it was acked, the work may be done again.
    #[error(
        "the message at offset {offset} of partition {partition} of stream {stream} was not \
         this consumer's any more{}",
        if *unsure { ", unless an earlier try whose answer was lost settled it" } else { "" }
    )]
    LockLost {
        /// The stream.
        stream: String,
        /// The message's partition.
        partition: u32,
        /// The message's offset.
        offset: Offset,
        /// Whether an earlier try to settle it had no answer, and may have
        /// counted.
        unsure: bool,
    },
    /// A value could not be serialized.
    #[error("the message could not be serialized: {0}")]
    Serialize(String),
    /// A record's value is not what the application expected.
    #[error("the value at offset {offset} of partition {partition} could not be read: {message}")]
    Deserialize {
        /// The record's partition.
        partition: u32,
        /// The record's offset.
        offset: Offset,
        /// What the deserializer said.
        message: String,
    },
    /// The peer broke the protocol: it is not a Deras server, or a newer one
    /// this client cannot talk to.
    #[error("{address} broke the protocol: {message}")]
    Protocol {
        /// The server's address.
        address: String,
        /// What it did.
        message: String,
    },
    /// The client, producer or consumer was closed.
    #[error("the client is closed")]
    Closed,
}

impl Error {
    /// The server's error code, if the server refused the request.
    #[must_use]
    pub const fn code(&self) -> Option<ErrorCode> {
        match self {
            Self::Server { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Whether the same operation may succeed later without any change.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Connect { .. }
            | Self::ConnectionLost { .. }
            | Self::Timeout { .. }
            | Self::DeliveryTimeout { .. }
            | Self::BufferFull { .. } => true,
            Self::Server { code, .. } => matches!(
                code.class(),
                Some(ErrorClass::Retryable | ErrorClass::RefreshAndRetry | ErrorClass::Throttled)
            ),
            Self::Config(_)
            | Self::MessageTooLarge { .. }
            | Self::InvalidMessage(_)
            | Self::InvalidSubject { .. }
            | Self::NotCaptured { .. }
            | Self::UnknownPartition { .. }
            | Self::OffsetOutOfRange { .. }
            | Self::WrongLastOffset { .. }
            | Self::LockLost { .. }
            | Self::Serialize(_)
            | Self::Deserialize { .. }
            | Self::Protocol { .. }
            | Self::Closed => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(code: ErrorCode) -> Error {
        Error::Server {
            api: "Produce",
            code,
            message: "no".into(),
        }
    }

    #[test]
    fn errors_say_whether_trying_again_can_help() {
        let refused = Error::Connect {
            address: "a:1".into(),
            source: Arc::new(io::ErrorKind::ConnectionRefused.into()),
        };
        assert!(refused.is_retryable());
        assert!(server(ErrorCode::SERVER_BUSY).is_retryable());
        assert!(server(ErrorCode::STORAGE_ERROR).is_retryable());
        assert!(server(ErrorCode::NOT_LEADER).is_retryable());
        assert!(!server(ErrorCode::UNKNOWN_STREAM).is_retryable());
        assert!(!Error::Closed.is_retryable());
        assert_eq!(
            server(ErrorCode::UNKNOWN_STREAM).code(),
            Some(ErrorCode::UNKNOWN_STREAM)
        );
        assert_eq!(Error::Closed.code(), None);
    }

    #[test]
    fn a_delivery_timeout_names_the_last_failure() {
        let error = Error::DeliveryTimeout {
            after: Duration::from_secs(2),
            last: Some(Box::new(server(ErrorCode::STORAGE_FULL))),
        };
        assert_eq!(
            error.to_string(),
            "the record was not confirmed within 2000 ms; the last attempt failed: \
             the server refused Produce: no (storage_full (33))"
        );
        let error = Error::DeliveryTimeout {
            after: Duration::from_secs(2),
            last: None,
        };
        assert_eq!(
            error.to_string(),
            "the record was not confirmed within 2000 ms"
        );
    }
}
