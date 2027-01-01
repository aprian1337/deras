// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The messages of the native protocol's APIs (ADR 0007), one type per
//! message and version, and the version table the handshake announces.
//!
//! A message is the `meta` section of a frame. Its fixed fields come first,
//! in the order its type declares them, then its tagged fields: a varint
//! count, then for each a varint tag, a varint length, and the value, in
//! increasing tag order. A reader skips tags it does not know, so a field
//! can be added without a new version. Every response starts with a
//! [`Status`], whose `retry_after_ms` and `shard_hint` travel as tags 0 and 1;
//! tags 0 to 15 are kept for fields every response may carry.
//!
//! Decoding borrows from the frame and never allocates: strings are `&str`,
//! and lists are [`List`]s that read their elements in place. A message that
//! decodes re-encodes to the same bytes, apart from tags this build skipped.
//!
//! ```
//! use deras_proto::api::{Acks, List, Message, ProducePartition, ProduceRequest, Request};
//! use deras_proto::PartitionUid;
//!
//! let partitions = [ProducePartition::new(PartitionUid::new(9), 2)];
//! let produce = ProduceRequest::new(Acks::Quorum, List::new(&partitions));
//! let mut meta = Vec::new();
//! produce.encode(&mut meta);
//!
//! // A server decodes by the frame's api_key and api_version.
//! let Ok(Request::Produce(decoded)) = Request::decode(ProduceRequest::API_KEY, 0, &meta) else {
//!     unreachable!()
//! };
//! assert_eq!(decoded, produce);
//! assert_eq!(decoded.partitions.iter().map(|p| p.batch_count).sum::<u32>(), 2);
//! ```

use core::fmt;

use crate::ShardId;
use crate::error::ErrorCode;
use crate::frame::Kind;
use crate::wire::{self, EnumShape, Field, FieldShape, Reader, Shape, VariantShape, Wire};

pub use crate::wire::{Iter, List};

#[cfg(test)]
mod errors_page;
mod fetch;
mod group;
mod handshake;
mod metadata;
mod produce;
mod producer;
#[cfg(test)]
mod reference;
mod share;
mod stream;
mod subscribe;
#[cfg(test)]
mod tests;

pub use fetch::{FetchPartition, FetchPartitionResponse, FetchRequest, FetchResponse, Position};
pub use group::{
    CommitRequest, CommitResponse, GroupHeartbeatRequest, GroupHeartbeatResponse, GroupRead,
    JoinGroupPush, JoinGroupRequest, JoinGroupResponse, OwnedPartition, SeekSubscriptionRequest,
    SeekSubscriptionResponse,
};
pub use handshake::{HelloRequest, HelloResponse, PingRequest, PingResponse};
pub use metadata::{
    MetadataRequest, MetadataResponse, NodeInfo, PartitionMetadata, StreamMetadata,
};
pub use produce::{
    Acks, ExpectOf, Expectation, ProducePartition, ProducePartitionResponse, ProduceRequest,
    ProduceResponse,
};
pub use producer::{
    InitProducerIdRequest, InitProducerIdResponse, ProducerEpoch, ProducerId, ProducerIdentity,
    Sequence,
};
pub use share::{
    AlterSubscriptionRequest, AlterSubscriptionResponse, ConsumePush, ConsumeRequest,
    ConsumeResponse, ConsumerCapacity, ConsumerPlace, CreateSubscriptionRequest,
    CreateSubscriptionResponse, DeleteSubscriptionRequest, DeleteSubscriptionResponse, Delivery,
    DescribeSubscriptionRequest, DescribeSubscriptionResponse, GroupMember,
    ListSubscriptionsRequest, ListSubscriptionsResponse, OffsetRange, PurgeSubscriptionRequest,
    PurgeSubscriptionResponse, SettleRequest, SettleResponse, Settlement, SubscriptionDescription,
    SubscriptionMode, SubscriptionPartition, SubscriptionStart, SubscriptionSummary,
    SubscriptionTrouble, Verdict,
};
pub use stream::{
    AlterStreamRequest, AlterStreamResponse, ConfigChange, ConfigEntry, ConfigSource, ConfigValue,
    CreateStreamRequest, CreateStreamResponse, DeleteStreamRequest, DeleteStreamResponse,
    DescribeStreamRequest, DescribeStreamResponse, PartitionInfo, PurgeStreamRequest,
    PurgeStreamResponse, StreamDescription, StreamRef,
};
pub use subscribe::{CreditRequest, Credits, SubscribePush, SubscribeRequest, SubscribeResponse};

/// Which API a frame belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ApiKey(u16);

macro_rules! api_keys {
    ($( $(#[doc = $doc:literal])* $konst:ident = $value:literal, $name:literal; )*) => {
        impl ApiKey {
            $( $(#[doc = $doc])* pub const $konst: Self = Self($value); )*

            /// The API's name, as ADR 0007 spells it, or `None` for a key
            /// this build does not know.
            #[must_use]
            pub const fn name(self) -> Option<&'static str> {
                match self {
                    $( Self::$konst => Some($name), )*
                    _ => None,
                }
            }
        }
    };
}

api_keys! {
    /// The handshake, the first request on every connection.
    HELLO = 0, "Hello";
    /// Reserved for authentication in M5.
    AUTHENTICATE = 1, "Authenticate";
    /// Keeps an idle connection open and measures round trips.
    PING = 2, "Ping";
    /// Nodes, streams, and partitions, for routing.
    METADATA = 3, "Metadata";
    /// Creates a stream.
    CREATE_STREAM = 4, "CreateStream";
    /// Changes a stream's configuration or partition count.
    ALTER_STREAM = 5, "AlterStream";
    /// Deletes a stream.
    DELETE_STREAM = 6, "DeleteStream";
    /// One stream, its configuration, and its partitions.
    DESCRIBE_STREAM = 7, "DescribeStream";
    /// Appends batches to partitions.
    PRODUCE = 8, "Produce";
    /// Reads batches, one response per request.
    FETCH = 9, "Fetch";
    /// Reads batches the server pushes as credits allow.
    SUBSCRIBE = 10, "Subscribe";
    /// Grants a subscription more credits.
    CREDIT = 11, "Credit";
    /// Issues or bumps an idempotent producer's identity.
    INIT_PRODUCER_ID = 12, "InitProducerId";
    /// Creates a subscription.
    CREATE_SUBSCRIPTION = 13, "CreateSubscription";
    /// Changes a subscription's configuration or filter.
    ALTER_SUBSCRIPTION = 14, "AlterSubscription";
    /// Deletes a subscription.
    DELETE_SUBSCRIPTION = 15, "DeleteSubscription";
    /// One subscription, its configuration, and where it stands.
    DESCRIBE_SUBSCRIPTION = 16, "DescribeSubscription";
    /// The subscriptions of a stream.
    LIST_SUBSCRIPTIONS = 17, "ListSubscriptions";
    /// Takes messages of a subscription one by one.
    CONSUME = 18, "Consume";
    /// Says how the work on them went.
    SETTLE = 19, "Settle";
    /// Drops messages of a subscription that are not done.
    PURGE_SUBSCRIPTION = 20, "PurgeSubscription";
    /// Joins a consumer group and learns which partitions to read.
    JOIN_GROUP = 21, "JoinGroup";
    /// Says that a member of a group is there, and what it holds.
    GROUP_HEARTBEAT = 22, "GroupHeartbeat";
    /// Commits how far a consumer group got on a partition.
    COMMIT = 23, "Commit";
    /// Has a consumer group read on from another point.
    SEEK_SUBSCRIPTION = 24, "SeekSubscription";
    /// Removes messages of a stream's partition.
    PURGE_STREAM = 25, "PurgeStream";
}

impl ApiKey {
    /// Wraps a key read from the wire, known or not.
    #[must_use]
    pub const fn new(value: u16) -> Self {
        Self(value)
    }

    /// The key's number.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

/// Formats the name and number, as in `Produce (8)`.
impl fmt::Display for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(name) => write!(f, "{name} ({})", self.0),
            None => write!(f, "api {}", self.0),
        }
    }
}

wire::wire_struct! {
    /// The versions of one API that one side supports.
    pub struct ApiVersions {
        /// The API.
        pub key: ApiKey,
        /// The oldest version supported.
        pub min: u16,
        /// The newest version supported.
        pub max: u16,
    }
}

/// Every API this build serves and the versions of each, as `Hello`
/// announces them. `Authenticate` is reserved until M5.
pub const SUPPORTED: &[ApiVersions] = &[
    ApiVersions::new(ApiKey::HELLO, 0, 0),
    ApiVersions::new(ApiKey::PING, 0, 0),
    ApiVersions::new(ApiKey::METADATA, 0, 0),
    ApiVersions::new(ApiKey::CREATE_STREAM, 0, 0),
    ApiVersions::new(ApiKey::ALTER_STREAM, 0, 0),
    ApiVersions::new(ApiKey::DELETE_STREAM, 0, 0),
    ApiVersions::new(ApiKey::DESCRIBE_STREAM, 0, 0),
    ApiVersions::new(ApiKey::PRODUCE, 0, 0),
    ApiVersions::new(ApiKey::FETCH, 0, 0),
    ApiVersions::new(ApiKey::SUBSCRIBE, 0, 0),
    ApiVersions::new(ApiKey::CREDIT, 0, 0),
    ApiVersions::new(ApiKey::INIT_PRODUCER_ID, 0, 0),
    ApiVersions::new(ApiKey::CREATE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::ALTER_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::DELETE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::DESCRIBE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::LIST_SUBSCRIPTIONS, 0, 0),
    ApiVersions::new(ApiKey::CONSUME, 0, 0),
    ApiVersions::new(ApiKey::SETTLE, 0, 0),
    ApiVersions::new(ApiKey::PURGE_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::JOIN_GROUP, 0, 0),
    ApiVersions::new(ApiKey::GROUP_HEARTBEAT, 0, 0),
    ApiVersions::new(ApiKey::COMMIT, 0, 0),
    ApiVersions::new(ApiKey::SEEK_SUBSCRIPTION, 0, 0),
    ApiVersions::new(ApiKey::PURGE_STREAM, 0, 0),
];

impl ApiVersions {
    /// The versions this build supports for `key`, or `None` if it does not
    /// serve that API.
    #[must_use]
    pub fn supported(key: ApiKey) -> Option<Self> {
        SUPPORTED.iter().copied().find(|api| api.key == key)
    }

    /// The highest version both sides support, or `None` if they share none
    /// or the two entries are for different APIs.
    ///
    /// ```
    /// use deras_proto::api::{ApiKey, ApiVersions};
    ///
    /// let ours = ApiVersions::new(ApiKey::FETCH, 0, 3);
    /// assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 1, 5)), Some(3));
    /// assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 4, 5)), None);
    /// assert_eq!(ours.common(ApiVersions::new(ApiKey::PING, 0, 3)), None);
    /// ```
    #[must_use]
    pub fn common(self, other: Self) -> Option<u16> {
        let low = self.min.max(other.min);
        let high = self.max.min(other.max);
        (self.key == other.key && low <= high).then_some(high)
    }

    /// The version to use for `key` with a peer that announced `theirs`:
    /// the highest one both sides support.
    #[must_use]
    pub fn negotiate(key: ApiKey, theirs: impl IntoIterator<Item = Self>) -> Option<u16> {
        let ours = Self::supported(key)?;
        theirs.into_iter().find_map(|api| ours.common(api))
    }

    fn check(key: ApiKey, version: u16) -> Result<(), MessageError> {
        let Some(supported) = Self::supported(key) else {
            return Err(MessageError::UnsupportedApi { api_key: key });
        };
        if (supported.min..=supported.max).contains(&version) {
            Ok(())
        } else {
            Err(MessageError::UnsupportedVersion {
                api_key: key,
                version,
                supported,
            })
        }
    }
}

/// What is wrong with a malformed field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Problem {
    /// The message ends inside the field.
    Truncated,
    /// A varint is too long or not in its shortest form.
    Varint,
    /// A length or count is larger than the rest of the message can hold.
    Length,
    /// A string is not valid UTF-8.
    Utf8,
    /// A presence byte is neither 0 nor 1.
    Presence,
    /// Bytes follow the last field.
    TrailingBytes,
    /// Tags are not in increasing order.
    TagOrder,
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Truncated => "the message ends inside it",
            Self::Varint => "a varint is too long or not in its shortest form",
            Self::Length => "its length or count is larger than the rest of the message",
            Self::Utf8 => "it is not valid UTF-8",
            Self::Presence => "its presence byte is neither 0 nor 1",
            Self::TrailingBytes => "bytes follow where it should end",
            Self::TagOrder => "tags are not in increasing order",
        })
    }
}

/// A message that cannot be decoded, or a request for an API or version this
/// build does not serve.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MessageError {
    /// The bytes are not a valid encoding: the frame is malformed and the
    /// connection closes.
    #[error("{field} is malformed: {problem}")]
    Malformed {
        /// The field, as `Message.field`.
        field: &'static str,
        /// What is wrong with it.
        problem: Problem,
    },
    /// A field holds a value the protocol does not define.
    #[error("{field} is {value}, which is out of range for it")]
    OutOfRange {
        /// The field, as `Message.field`.
        field: &'static str,
        /// The value as received.
        value: u64,
    },
    /// The API is not served by this build.
    #[error("{api_key} is not supported; Hello lists the APIs this server serves")]
    UnsupportedApi {
        /// The key as received.
        api_key: ApiKey,
    },
    /// The API is served, but not at this version.
    #[error(
        "version {version} of {api_key} is not supported; this build supports {} to {}",
        supported.min,
        supported.max
    )]
    UnsupportedVersion {
        /// The API.
        api_key: ApiKey,
        /// The version as received.
        version: u16,
        /// The versions this build supports.
        supported: ApiVersions,
    },
    /// The API has no message of this kind, such as a response to `Credit`.
    #[error("{api_key} has no {kind:?} message")]
    NoSuchMessage {
        /// The API.
        api_key: ApiKey,
        /// The frame's kind.
        kind: Kind,
    },
}

impl MessageError {
    pub(crate) const fn malformed(field: &'static str, problem: Problem) -> Self {
        Self::Malformed { field, problem }
    }

    /// The code a server answers with.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Malformed { .. } | Self::NoSuchMessage { .. } => ErrorCode::MALFORMED_FRAME,
            Self::OutOfRange { .. } => ErrorCode::INVALID_REQUEST,
            Self::UnsupportedApi { .. } => ErrorCode::UNSUPPORTED_API,
            Self::UnsupportedVersion { .. } => ErrorCode::UNSUPPORTED_VERSION,
        }
    }

    /// Whether the connection must close: the frame's bytes cannot be
    /// trusted. Out-of-range values and unsupported APIs or versions are
    /// answered with an error and the connection stays open.
    #[must_use]
    pub const fn closes_connection(&self) -> bool {
        matches!(self, Self::Malformed { .. } | Self::NoSuchMessage { .. })
    }
}

/// The start of every response: an error code and an optional message, with
/// the hints some errors carry as tagged fields.
///
/// ```
/// use deras_proto::api::Status;
/// use deras_proto::error::ErrorCode;
/// use deras_proto::ShardId;
///
/// let status = Status::error(ErrorCode::WRONG_SHARD, "partition 3 lives on shard 2")
///     .with_shard_hint(ShardId::new(2));
/// assert!(!status.is_ok());
/// assert!(Status::OK.is_ok());
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Status<'a> {
    /// [`ErrorCode::NONE`] on success.
    pub code: ErrorCode,
    /// What happened and what to do; never secrets or payload data.
    pub message: Option<&'a str>,
    /// For a throttled error: how long to wait before retrying. Tag 0.
    pub retry_after_ms: Option<u32>,
    /// The shard that owns what the request named. Tag 1.
    pub shard_hint: Option<ShardId>,
}

/// Tag of [`Status::retry_after_ms`].
const TAG_RETRY_AFTER_MS: u64 = 0;
/// Tag of [`Status::shard_hint`].
const TAG_SHARD_HINT: u64 = 1;

impl<'a> Status<'a> {
    /// Success.
    pub const OK: Self = Self {
        code: ErrorCode::NONE,
        message: None,
        retry_after_ms: None,
        shard_hint: None,
    };

    /// An error with its message.
    #[must_use]
    pub const fn error(code: ErrorCode, message: &'a str) -> Self {
        Self {
            code,
            message: Some(message),
            retry_after_ms: None,
            shard_hint: None,
        }
    }

    /// This status with `retry_after_ms` set.
    #[must_use]
    pub const fn with_retry_after_ms(mut self, retry_after_ms: u32) -> Self {
        self.retry_after_ms = Some(retry_after_ms);
        self
    }

    /// This status with `shard_hint` set.
    #[must_use]
    pub const fn with_shard_hint(mut self, shard: ShardId) -> Self {
        self.shard_hint = Some(shard);
        self
    }

    /// Whether the code is [`ErrorCode::NONE`].
    #[must_use]
    pub const fn is_ok(&self) -> bool {
        self.code.is_ok()
    }

    fn read_tag(&mut self, tag: u64, r: &mut Reader<'a>) -> Result<bool, MessageError> {
        match tag {
            TAG_RETRY_AFTER_MS => {
                let field = "Status.retry_after_ms";
                let value = r.varint(field)?;
                let ms =
                    u32::try_from(value).map_err(|_| MessageError::OutOfRange { field, value })?;
                self.retry_after_ms = Some(ms);
                Ok(true)
            }
            TAG_SHARD_HINT => {
                self.shard_hint = Some(ShardId::read(r, "Status.shard_hint")?);
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Writes the count of tagged fields, of which `more` follow, and those
    /// of the status.
    fn write_tags(&self, more: usize, out: &mut Vec<u8>) {
        let count =
            usize::from(self.retry_after_ms.is_some()) + usize::from(self.shard_hint.is_some());
        wire::put_len(out, count + more);
        if let Some(ms) = self.retry_after_ms {
            wire::put_varint(out, TAG_RETRY_AFTER_MS);
            wire::put_len(out, wire::varint_len(u64::from(ms)));
            wire::put_varint(out, u64::from(ms));
        }
        if let Some(shard) = self.shard_hint {
            wire::put_varint(out, TAG_SHARD_HINT);
            wire::put_len(out, 2);
            shard.write(out);
        }
    }
}

impl<'a> Field<'a> for Status<'a> {
    const WIRE: Wire = Wire::Struct(&Shape {
        name: "Status",
        doc: "An error code, then an optional message. Tag 0 carries `retry_after_ms` \
              (varint) and tag 1 `shard_hint` (u16).",
        fields: &[
            FieldShape {
                name: "code",
                doc: "0 on success, or an error code.",
                wire: <u16 as Field<'static>>::WIRE,
            },
            FieldShape {
                name: "message",
                doc: "What happened and what to do.",
                wire: Wire::Option(&Wire::Str),
            },
        ],
        tagged: &[],
    });

    fn read(r: &mut Reader<'a>, _field: &'static str) -> Result<Self, MessageError> {
        Ok(Self {
            code: ErrorCode::read(r, "Status.code")?,
            message: Option::read(r, "Status.message")?,
            retry_after_ms: None,
            shard_hint: None,
        })
    }

    fn write(&self, out: &mut Vec<u8>) {
        self.code.write(out);
        self.message.write(out);
    }
}

/// The response to a request the server could not decode, such as one for
/// an API or version it does not serve, or one with a field out of range.
///
/// The server cannot build that API's own response without the request, so
/// the `meta` carries only the [`Status`], followed by its tagged fields. A
/// client reads it when the API's own decoder fails on a response whose code
/// is not [`ErrorCode::NONE`].
///
/// ```
/// use deras_proto::api::{ErrorResponse, Status};
/// use deras_proto::error::ErrorCode;
///
/// let response = ErrorResponse::new(Status::error(
///     ErrorCode::UNSUPPORTED_API,
///     "api 99 is not served",
/// ));
/// let mut meta = Vec::new();
/// response.encode(&mut meta);
/// assert_eq!(ErrorResponse::decode(&meta), Ok(response));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ErrorResponse<'a> {
    /// The error. Never [`ErrorCode::NONE`].
    pub status: Status<'a>,
}

impl<'a> ErrorResponse<'a> {
    /// An error response with this status.
    #[must_use]
    pub const fn new(status: Status<'a>) -> Self {
        Self { status }
    }

    /// Decodes a whole `meta` section.
    ///
    /// # Errors
    ///
    /// [`MessageError`] if the bytes are malformed, more bytes follow the
    /// tagged fields, or the code is [`ErrorCode::NONE`], which this form
    /// never carries.
    pub fn decode(meta: &'a [u8]) -> Result<Self, MessageError> {
        let mut r = Reader::new(meta);
        let mut status = Status::read(&mut r, "ErrorResponse.status")?;
        if status.is_ok() {
            return Err(MessageError::OutOfRange {
                field: "ErrorResponse.status.code",
                value: 0,
            });
        }
        read_tags(&mut r, |tag, value| status.read_tag(tag, value))?;
        r.finish("message")?;
        Ok(Self { status })
    }

    /// Appends the encoded response to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        self.status.write(out);
        self.status.write_tags(0, out);
    }
}

/// Reads the tagged fields that end a message. `known` reads the value of a
/// tag it knows and returns `true`, or returns `false` to skip it.
fn read_tags<'a>(
    r: &mut Reader<'a>,
    mut known: impl FnMut(u64, &mut Reader<'a>) -> Result<bool, MessageError>,
) -> Result<(), MessageError> {
    // A tag and its length take at least two bytes.
    let count = r.len("tags", 2)?;
    let mut last = None;
    for _ in 0..count {
        let tag = r.varint("tag")?;
        if last.is_some_and(|last| tag <= last) {
            return Err(MessageError::malformed("tag", Problem::TagOrder));
        }
        last = Some(tag);
        let len = r.len("tag value", 1)?;
        let mut value = Reader::new(r.take(len, "tag value")?);
        if known(tag, &mut value)? {
            value.finish("tag value")?;
        }
    }
    Ok(())
}

/// Writes a tagged field, whose value takes less than 128 bytes.
fn write_tag<'a, T: Field<'a>>(tag: u64, value: &T, out: &mut Vec<u8>) {
    wire::put_varint(out, tag);
    let len_at = out.len();
    out.push(0);
    value.write(out);
    let len = out.len() - len_at - 1;
    debug_assert!(len < 128, "a longer value needs a longer length");
    out[len_at] = u8::try_from(len).unwrap_or(0) & 0x7f;
}

/// One message of one API version: the `meta` of a request, response, or
/// push frame.
///
/// Implemented only by the types in this module, whose layouts are the
/// protocol.
pub trait Message<'a>: Field<'a> {
    /// The API the message belongs to.
    const API_KEY: ApiKey;
    /// The version of the API this type encodes.
    const API_VERSION: u16;
    /// The kind of frame that carries it.
    const KIND: Kind;

    /// Decodes a whole `meta` section.
    ///
    /// # Errors
    ///
    /// [`MessageError`] if a field is malformed or out of range, or bytes
    /// follow the message.
    fn decode(meta: &'a [u8]) -> Result<Self, MessageError>;

    /// Appends the encoded message to `out`.
    fn encode(&self, out: &mut Vec<u8>);
}

/// Defines a message type with its fields and its [`Message`] implementation.
macro_rules! message {
    (
        $(#[doc = $doc:literal])*
        request $api:ident pub struct $name:ident $(<$lt:lifetime>)? {
            $( $(#[doc = $fdoc:literal])* pub $field:ident: $ty:ty, )*
        }
    ) => {
        $crate::wire::wire_struct! {
            $(#[doc = $doc])*
            pub struct $name $(<$lt>)? {
                $( $(#[doc = $fdoc])* pub $field: $ty, )*
            }
        }
        $crate::api::message!(@impl Request, $api, $name $(<$lt>)?, untagged);
    };
    (
        $(#[doc = $doc:literal])*
        push $api:ident pub struct $name:ident $(<$lt:lifetime>)? {
            $( $(#[doc = $fdoc:literal])* pub $field:ident: $ty:ty, )*
        }
    ) => {
        $crate::wire::wire_struct! {
            $(#[doc = $doc])*
            pub struct $name $(<$lt>)? {
                $( $(#[doc = $fdoc])* pub $field: $ty, )*
            }
        }
        $crate::api::message!(@impl Push, $api, $name $(<$lt>)?, untagged);
    };
    (
        $(#[doc = $doc:literal])*
        response $api:ident pub struct $name:ident<$lt:lifetime> {
            $( $(#[doc = $fdoc:literal])* pub $field:ident: $ty:ty, )*
        }
    ) => {
        $crate::wire::wire_struct! {
            $(#[doc = $doc])*
            pub struct $name<$lt> {
                /// Success, or the error and its hints.
                pub status: $crate::api::Status<$lt>,
                $( $(#[doc = $fdoc])* pub $field: $ty, )*
            }
        }
        $crate::api::message!(@impl Response, $api, $name<$lt>, status);
    };
    (
        $(#[doc = $doc:literal])*
        request $api:ident pub struct $name:ident<$lt:lifetime> { $($fixed:tt)* }
        tagged { $($tagged:tt)* }
    ) => {
        $crate::api::message!(@tagged Request, $api, [$($doc)*], $name, [<$lt>], $lt, { $($fixed)* }, { $($tagged)* }, []);
    };
    (
        $(#[doc = $doc:literal])*
        request $api:ident pub struct $name:ident { $($fixed:tt)* }
        tagged { $($tagged:tt)* }
    ) => {
        $crate::api::message!(@tagged Request, $api, [$($doc)*], $name, [], 'de, { $($fixed)* }, { $($tagged)* }, []);
    };
    (
        $(#[doc = $doc:literal])*
        push $api:ident pub struct $name:ident<$lt:lifetime> { $($fixed:tt)* }
        tagged { $($tagged:tt)* }
    ) => {
        $crate::api::message!(@tagged Push, $api, [$($doc)*], $name, [<$lt>], $lt, { $($fixed)* }, { $($tagged)* }, []);
    };
    (
        $(#[doc = $doc:literal])*
        response $api:ident pub struct $name:ident<$lt:lifetime> { $($fixed:tt)* }
        tagged { $($tagged:tt)* }
    ) => {
        $crate::api::message!(@tagged Response, $api, [$($doc)*], $name, [<$lt>], $lt, {
            /// Success, or the error and its hints.
            pub status: $crate::api::Status<$lt>,
            $($fixed)*
        }, { $($tagged)* }, [status]);
    };
    // A message with tagged fields of its own, which take no byte unless they
    // are there.
    (@tagged $kind:ident, $api:ident, [$($doc:literal)*], $name:ident, [$($of:tt)*], $lt:lifetime,
        { $( $(#[doc = $fdoc:literal])* pub $field:ident: $ty:ty, )* },
        { $( $tag:literal => $(#[doc = $tdoc:literal])* pub $tagged:ident: $tty:ty, )* },
        [$($status:ident)?]
    ) => {
        $(#[doc = $doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub struct $name $($of)* {
            $( $(#[doc = $fdoc])* pub $field: $ty, )*
            $( $(#[doc = $tdoc])* pub $tagged: Option<$tty>, )*
        }

        impl $($of)* $name $($of)* {
            /// A value with every field that is always there, in the order they
            /// are encoded.
            #[must_use]
            pub const fn new($( $field: $ty ),*) -> Self {
                Self { $( $field, )* $( $tagged: None, )* }
            }
        }

        impl<$lt> $crate::wire::Field<$lt> for $name $($of)* {
            const WIRE: $crate::wire::Wire = $crate::wire::Wire::Struct(&$crate::wire::Shape {
                name: stringify!($name),
                doc: concat!($($doc, "\n",)*),
                fields: &[$(
                    $crate::wire::FieldShape {
                        name: stringify!($field),
                        doc: concat!($($fdoc, "\n",)*),
                        wire: <$ty as $crate::wire::Field<$lt>>::WIRE,
                    },
                )*],
                tagged: &[$(
                    ($tag, $crate::wire::FieldShape {
                        name: stringify!($tagged),
                        doc: concat!($($tdoc, "\n",)*),
                        wire: <$tty as $crate::wire::Field<$lt>>::WIRE,
                    }),
                )*],
            });

            fn read(
                r: &mut $crate::wire::Reader<$lt>,
                _field: &'static str,
            ) -> Result<Self, $crate::api::MessageError> {
                Ok(Self::new($(
                    <$ty as $crate::wire::Field<$lt>>::read(
                        r,
                        concat!(stringify!($name), ".", stringify!($field)),
                    )?,
                )*))
            }

            fn write(&self, out: &mut Vec<u8>) {
                $( $crate::wire::Field::write(&self.$field, out); )*
            }
        }

        impl<$lt> $crate::api::Message<$lt> for $name $($of)* {
            const API_KEY: $crate::api::ApiKey = $crate::api::ApiKey::$api;
            const API_VERSION: u16 = 0;
            const KIND: $crate::frame::Kind = $crate::frame::Kind::$kind;

            fn decode(meta: &$lt [u8]) -> Result<Self, $crate::api::MessageError> {
                let mut r = $crate::wire::Reader::new(meta);
                let mut message = <Self as $crate::wire::Field<$lt>>::read(&mut r, "")?;
                $crate::api::read_tags(&mut r, |tag, value| match tag {
                    $( $tag => {
                        let field = concat!(stringify!($name), ".", stringify!($tagged));
                        message.$tagged = Some(<$tty as $crate::wire::Field<$lt>>::read(value, field)?);
                        Ok(true)
                    } )*
                    $( _ if message.$status.read_tag(tag, value)? => Ok(true), )?
                    _ => Ok(false),
                })?;
                r.finish("message")?;
                Ok(message)
            }

            fn encode(&self, out: &mut Vec<u8>) {
                $crate::wire::Field::write(self, out);
                let count = 0 $( + usize::from(self.$tagged.is_some()) )*;
                $crate::api::message!(@write_count [$($status)?], self, count, out);
                $( if let Some(value) = &self.$tagged {
                    $crate::api::write_tag($tag, value, out);
                } )*
            }
        }
    };
    (@write_count [], $self:ident, $count:ident, $out:ident) => {
        $crate::wire::put_len($out, $count);
    };
    (@write_count [$status:ident], $self:ident, $count:ident, $out:ident) => {
        $self.$status.write_tags($count, $out);
    };
    (@impl $kind:ident, $api:ident, $name:ident $(<$lt:lifetime>)?, $tags:ident) => {
        $crate::api::message!(@trait $kind, $api, $name $(<$lt>)?, [$($lt)?], $tags);
    };
    (@trait $kind:ident, $api:ident, $name:ident <$lt:lifetime>, [$_x:lifetime], $tags:ident) => {
        impl<$lt> $crate::api::Message<$lt> for $name<$lt> {
            $crate::api::message!(@body $kind, $api, $lt, $tags);
        }
    };
    (@trait $kind:ident, $api:ident, $name:ident, [], $tags:ident) => {
        impl<'de> $crate::api::Message<'de> for $name {
            $crate::api::message!(@body $kind, $api, 'de, $tags);
        }
    };
    (@body $kind:ident, $api:ident, $lt:lifetime, $tags:ident) => {
        const API_KEY: $crate::api::ApiKey = $crate::api::ApiKey::$api;
        const API_VERSION: u16 = 0;
        const KIND: $crate::frame::Kind = $crate::frame::Kind::$kind;

        fn decode(meta: &$lt [u8]) -> Result<Self, $crate::api::MessageError> {
            let mut r = $crate::wire::Reader::new(meta);
            #[allow(unused_mut, reason = "only responses read tags into their status")]
            let mut message = <Self as $crate::wire::Field<$lt>>::read(&mut r, "")?;
            $crate::api::message!(@read_tags $tags, message, r);
            r.finish("message")?;
            Ok(message)
        }

        fn encode(&self, out: &mut Vec<u8>) {
            $crate::wire::Field::write(self, out);
            $crate::api::message!(@write_tags $tags, self, out);
        }
    };
    (@read_tags status, $message:ident, $r:ident) => {
        $crate::api::read_tags(&mut $r, |tag, value| $message.status.read_tag(tag, value))?;
    };
    (@read_tags untagged, $message:ident, $r:ident) => {
        $crate::api::read_tags(&mut $r, |_, _| Ok(false))?;
    };
    (@write_tags status, $self:ident, $out:ident) => {
        $self.status.write_tags(0, $out);
    };
    (@write_tags untagged, $self:ident, $out:ident) => {
        // No tagged fields in this version.
        $out.push(0);
    };
}

pub(crate) use message;

/// Defines an enumeration encoded as one `u8`, and its [`Field`]
/// implementation. A value the protocol does not define is out of range.
macro_rules! wire_enum {
    (
        $(#[doc = $doc:literal])*
        pub enum $name:ident {
            $( $(#[doc = $vdoc:literal])* $variant:ident = $value:literal, )*
        }
    ) => {
        $(#[doc = $doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $( $(#[doc = $vdoc])* $variant, )*
        }

        impl $name {
            /// Every variant, in wire order.
            pub const ALL: &'static [Self] = &[$(Self::$variant),*];

            /// The byte that encodes the variant.
            #[must_use]
            pub const fn to_u8(self) -> u8 {
                match self {
                    $( Self::$variant => $value, )*
                }
            }

            /// The variant a byte encodes, or `None` if the protocol defines
            /// none for it.
            #[must_use]
            pub const fn from_u8(value: u8) -> Option<Self> {
                match value {
                    $( $value => Some(Self::$variant), )*
                    _ => None,
                }
            }
        }

        impl $crate::wire::Field<'_> for $name {
            const WIRE: $crate::wire::Wire = $crate::wire::Wire::Enum(&$crate::wire::EnumShape {
                name: stringify!($name),
                variants: &[$(
                    $crate::wire::VariantShape {
                        value: $value,
                        name: stringify!($variant),
                        doc: concat!($($vdoc, "\n",)*),
                        payload: None,
                    },
                )*],
            });

            fn read(
                r: &mut $crate::wire::Reader<'_>,
                field: &'static str,
            ) -> Result<Self, $crate::api::MessageError> {
                let value = r.u8(field)?;
                Self::from_u8(value).ok_or($crate::api::MessageError::OutOfRange {
                    field,
                    value: u64::from(value),
                })
            }

            fn write(&self, out: &mut Vec<u8>) {
                out.push(self.to_u8());
            }
        }
    };
}

pub(crate) use wire_enum;

/// Reads the byte that chooses a variant of an enumeration with payloads.
fn variant(r: &mut Reader<'_>, field: &'static str, max: u8) -> Result<u8, MessageError> {
    let value = r.u8(field)?;
    if value <= max {
        Ok(value)
    } else {
        Err(MessageError::OutOfRange {
            field,
            value: u64::from(value),
        })
    }
}

/// The shape of an enumeration with payloads, for the protocol reference.
const fn enum_wire(shape: &'static EnumShape) -> Wire {
    Wire::Enum(shape)
}

/// One variant with its payload, for the protocol reference.
const fn variant_shape(
    value: u8,
    name: &'static str,
    doc: &'static str,
    payload: Option<Wire>,
) -> VariantShape {
    VariantShape {
        value,
        name,
        doc,
        payload,
    }
}

/// Defines the enums of every request, response, and push message, and their
/// decoding by API key and version.
macro_rules! dispatch {
    (
        requests { $( $rvariant:ident($rty:ty), )* }
        responses { $( $svariant:ident($sty:ty), )* }
        pushes { $( $pvariant:ident($pty:ty), )* }
    ) => {
        /// A request of any API, as a server receives it.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub enum Request<'a> {
            $( #[doc = concat!("A `", stringify!($rvariant), "` request.")] $rvariant($rty), )*
        }

        impl<'a> Request<'a> {
            /// Decodes a request's `meta` by the frame's `api_key` and
            /// `api_version`.
            ///
            /// # Errors
            ///
            /// [`MessageError`] if the API or version is not served, or the
            /// message is malformed or holds a value out of range.
            pub fn decode(api_key: ApiKey, api_version: u16, meta: &'a [u8]) -> Result<Self, MessageError> {
                ApiVersions::check(api_key, api_version)?;
                $(
                    if api_key == <$rty as Message<'a>>::API_KEY {
                        return <$rty as Message<'a>>::decode(meta).map(Self::$rvariant);
                    }
                )*
                Err(MessageError::UnsupportedApi { api_key })
            }

            /// The API the request belongs to.
            #[must_use]
            pub const fn api_key(&self) -> ApiKey {
                match self {
                    $( Self::$rvariant(_) => <$rty as Message<'a>>::API_KEY, )*
                }
            }

            /// Appends the encoded request to `out`.
            pub fn encode(&self, out: &mut Vec<u8>) {
                match self {
                    $( Self::$rvariant(message) => message.encode(out), )*
                }
            }
        }

        /// A response of any API, as a client receives it.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub enum Response<'a> {
            $( #[doc = concat!("A `", stringify!($svariant), "` response.")] $svariant($sty), )*
        }

        impl<'a> Response<'a> {
            /// Decodes a response's `meta` by the frame's `api_key` and
            /// `api_version`.
            ///
            /// # Errors
            ///
            /// [`MessageError`] if the API or version is not known, the API
            /// has no response, or the message is malformed.
            pub fn decode(api_key: ApiKey, api_version: u16, meta: &'a [u8]) -> Result<Self, MessageError> {
                ApiVersions::check(api_key, api_version)?;
                $(
                    if api_key == <$sty as Message<'a>>::API_KEY {
                        return <$sty as Message<'a>>::decode(meta).map(Self::$svariant);
                    }
                )*
                Err(MessageError::NoSuchMessage { api_key, kind: Kind::Response })
            }

            /// The API the response belongs to.
            #[must_use]
            pub const fn api_key(&self) -> ApiKey {
                match self {
                    $( Self::$svariant(_) => <$sty as Message<'a>>::API_KEY, )*
                }
            }

            /// The response's status.
            #[must_use]
            pub const fn status(&self) -> Status<'a> {
                match self {
                    $( Self::$svariant(message) => message.status, )*
                }
            }

            /// Appends the encoded response to `out`.
            pub fn encode(&self, out: &mut Vec<u8>) {
                match self {
                    $( Self::$svariant(message) => message.encode(out), )*
                }
            }
        }

        /// A push of any API, as a client receives it.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub enum Push<'a> {
            $( #[doc = concat!("A `", stringify!($pvariant), "` push.")] $pvariant($pty), )*
        }

        impl<'a> Push<'a> {
            /// Decodes a push's `meta` by the frame's `api_key` and
            /// `api_version`.
            ///
            /// # Errors
            ///
            /// [`MessageError`] if the API or version is not known, the API
            /// has no push, or the message is malformed.
            pub fn decode(api_key: ApiKey, api_version: u16, meta: &'a [u8]) -> Result<Self, MessageError> {
                ApiVersions::check(api_key, api_version)?;
                $(
                    if api_key == <$pty as Message<'a>>::API_KEY {
                        return <$pty as Message<'a>>::decode(meta).map(Self::$pvariant);
                    }
                )*
                Err(MessageError::NoSuchMessage { api_key, kind: Kind::Push })
            }

            /// Appends the encoded push to `out`.
            pub fn encode(&self, out: &mut Vec<u8>) {
                match self {
                    $( Self::$pvariant(message) => message.encode(out), )*
                }
            }
        }

        /// The layout of every message, for the protocol reference.
        #[cfg(test)]
        #[allow(single_use_lifetimes, clippy::extra_unused_lifetimes, reason = "the message types name it")]
        pub(crate) fn messages<'a>() -> Vec<(ApiKey, Kind, Wire)> {
            vec![
                $( (<$rty as Message<'a>>::API_KEY, Kind::Request, <$rty as Field<'a>>::WIRE), )*
                $( (<$sty as Message<'a>>::API_KEY, Kind::Response, <$sty as Field<'a>>::WIRE), )*
                $( (<$pty as Message<'a>>::API_KEY, Kind::Push, <$pty as Field<'a>>::WIRE), )*
            ]
        }
    };
}

dispatch! {
    requests {
        Hello(HelloRequest<'a>),
        Ping(PingRequest),
        Metadata(MetadataRequest<'a>),
        CreateStream(CreateStreamRequest<'a>),
        AlterStream(AlterStreamRequest<'a>),
        DeleteStream(DeleteStreamRequest),
        DescribeStream(DescribeStreamRequest<'a>),
        Produce(ProduceRequest<'a>),
        Fetch(FetchRequest<'a>),
        Subscribe(SubscribeRequest<'a>),
        Credit(CreditRequest),
        InitProducerId(InitProducerIdRequest<'a>),
        CreateSubscription(CreateSubscriptionRequest<'a>),
        AlterSubscription(AlterSubscriptionRequest<'a>),
        DeleteSubscription(DeleteSubscriptionRequest<'a>),
        DescribeSubscription(DescribeSubscriptionRequest<'a>),
        ListSubscriptions(ListSubscriptionsRequest<'a>),
        Consume(ConsumeRequest),
        Settle(SettleRequest<'a>),
        PurgeSubscription(PurgeSubscriptionRequest),
        JoinGroup(JoinGroupRequest<'a>),
        GroupHeartbeat(GroupHeartbeatRequest<'a>),
        Commit(CommitRequest),
        SeekSubscription(SeekSubscriptionRequest),
        PurgeStream(PurgeStreamRequest<'a>),
    }
    responses {
        Hello(HelloResponse<'a>),
        Ping(PingResponse<'a>),
        Metadata(MetadataResponse<'a>),
        CreateStream(CreateStreamResponse<'a>),
        AlterStream(AlterStreamResponse<'a>),
        DeleteStream(DeleteStreamResponse<'a>),
        DescribeStream(DescribeStreamResponse<'a>),
        Produce(ProduceResponse<'a>),
        Fetch(FetchResponse<'a>),
        Subscribe(SubscribeResponse<'a>),
        InitProducerId(InitProducerIdResponse<'a>),
        CreateSubscription(CreateSubscriptionResponse<'a>),
        AlterSubscription(AlterSubscriptionResponse<'a>),
        DeleteSubscription(DeleteSubscriptionResponse<'a>),
        DescribeSubscription(DescribeSubscriptionResponse<'a>),
        ListSubscriptions(ListSubscriptionsResponse<'a>),
        Consume(ConsumeResponse<'a>),
        Settle(SettleResponse<'a>),
        PurgeSubscription(PurgeSubscriptionResponse<'a>),
        JoinGroup(JoinGroupResponse<'a>),
        GroupHeartbeat(GroupHeartbeatResponse<'a>),
        Commit(CommitResponse<'a>),
        SeekSubscription(SeekSubscriptionResponse<'a>),
        PurgeStream(PurgeStreamResponse<'a>),
    }
    pushes {
        Subscribe(SubscribePush),
        Consume(ConsumePush<'a>),
        JoinGroup(JoinGroupPush<'a>),
    }
}

impl Request<'_> {
    /// Whether the request may set `no_reply`: only `Produce` with
    /// `acks=none`, `Credit` and `Settle` (ADR 0007). A server refuses the
    /// flag on any other request.
    #[must_use]
    pub const fn allows_no_reply(&self) -> bool {
        match self {
            Self::Produce(produce) => matches!(produce.acks, Acks::None),
            Self::Credit(_) | Self::Settle(_) => true,
            Self::Hello(_)
            | Self::Ping(_)
            | Self::Metadata(_)
            | Self::CreateStream(_)
            | Self::AlterStream(_)
            | Self::DeleteStream(_)
            | Self::DescribeStream(_)
            | Self::Fetch(_)
            | Self::Subscribe(_)
            | Self::InitProducerId(_)
            | Self::CreateSubscription(_)
            | Self::AlterSubscription(_)
            | Self::DeleteSubscription(_)
            | Self::DescribeSubscription(_)
            | Self::ListSubscriptions(_)
            | Self::Consume(_)
            | Self::PurgeSubscription(_)
            | Self::JoinGroup(_)
            | Self::GroupHeartbeat(_)
            | Self::Commit(_)
            | Self::SeekSubscription(_)
            | Self::PurgeStream(_) => false,
        }
    }
}
