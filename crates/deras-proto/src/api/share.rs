// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subscriptions that hand out messages one by one (ADR 0018):
//! `CreateSubscription`, `AlterSubscription`, `DeleteSubscription`,
//! `DescribeSubscription`, `ListSubscriptions`, `Consume`, `Settle`, and
//! `PurgeSubscription`.

use crate::api::{
    ConfigChange, ConfigEntry, ConfigValue, Credits, List, MessageError, StreamRef, enum_wire,
    message, variant, variant_shape, wire_enum,
};
use crate::error::ErrorCode;
use crate::frame::RequestId;
use crate::wire::{EnumShape, Field, Reader, Wire, wire_struct};
use crate::{MemberId, Offset, PartitionUid, RequestToken, StreamUid, SubscriptionUid};

wire_enum! {
    /// Who may get which message of a subscription.
    pub enum SubscriptionMode {
        /// Any consumer gets any message.
        Shared = 0,
        /// Messages with the same key go out in order, to one consumer at a
        /// time.
        KeyShared = 1,
        /// Each partition goes out in order to one consumer; the others stand
        /// by.
        Failover = 2,
        /// As `Failover`, but a second consumer is refused.
        Exclusive = 3,
        /// A consumer group: each partition belongs to one member, and has a
        /// committed offset.
        Group = 4,
    }
}

/// Where a new subscription begins on each partition, or goes on after a
/// purge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscriptionStart {
    /// With the oldest message still kept.
    Earliest,
    /// With the next message published.
    Latest,
    /// With the first message whose timestamp is at or after this many
    /// milliseconds since the Unix epoch.
    Timestamp(i64),
}

impl Field<'_> for SubscriptionStart {
    const WIRE: Wire = enum_wire(&EnumShape {
        name: "SubscriptionStart",
        variants: &[
            variant_shape(0, "Earliest", "With the oldest message still kept.", None),
            variant_shape(1, "Latest", "With the next message published.", None),
            variant_shape(
                2,
                "Timestamp",
                "With the first message at or after this time, in ms since the Unix epoch.",
                Some(<i64 as Field<'static>>::WIRE),
            ),
        ],
    });

    fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
        match variant(r, field, 2)? {
            0 => Ok(Self::Earliest),
            1 => Ok(Self::Latest),
            _ => i64::read(r, field).map(Self::Timestamp),
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Earliest => out.push(0),
            Self::Latest => out.push(1),
            Self::Timestamp(ms) => {
                out.push(2);
                ms.write(out);
            }
        }
    }
}

wire_struct! {
    /// Where a subscription stands on one partition.
    pub struct SubscriptionPartition {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// Its index in the stream.
        pub index: u32,
        /// The oldest message that is not done; every one before it is. For a
        /// consumer group, its committed offset.
        pub oldest_offset: Offset,
        /// Messages that are not done, those it has not looked at included.
        pub backlog: u64,
        /// Messages out with consumers.
        pub in_flight: u64,
        /// Messages that wait for a time: delayed, or after a failed delivery.
        pub waiting: u64,
        /// Messages on their way to the dead-letter stream.
        pub dying: u64,
        /// Consumers attached.
        pub consumers: u32,
    }
}

wire_struct! {
    /// What keeps a subscription from its messages on one partition.
    pub struct SubscriptionTrouble {
        /// The partition's index in the stream.
        pub index: u32,
        /// Why the dead-letter stream does not take all dead letters.
        pub dead_letter_error: Option<ErrorCode>,
        /// Dead letters that it refused by themselves. Each is tried again
        /// every minute, and holds back no other.
        pub refused: u64,
        /// When messages are handed out again after too many deliveries
        /// failed, in ms since the Unix epoch; 0 if they are.
        pub rests_until_ms: i64,
    }
}

wire_struct! {
    /// A member of a consumer group.
    pub struct GroupMember<'a> {
        /// The ID it made up when it started.
        pub member_id: MemberId,
        /// What it calls itself through every restart, if it has a name.
        pub instance_id: Option<&'a str>,
        /// The indexes of the partitions it has.
        pub partitions: List<'a, u32>,
    }
}

wire_struct! {
    /// A subscription, its configuration, and where it stands.
    pub struct SubscriptionDescription<'a> {
        /// Its name.
        pub name: &'a str,
        /// The subscription.
        pub subscription_uid: SubscriptionUid,
        /// Its stream.
        pub stream_uid: StreamUid,
        /// Bumped on every change to the subscription.
        pub epoch: u64,
        /// Who may get which message.
        pub mode: SubscriptionMode,
        /// The subject patterns it takes, separated by commas; `None` for all.
        pub filter: Option<&'a str>,
        /// Where it began.
        pub start: SubscriptionStart,
        /// Every setting in effect.
        pub configs: List<'a, ConfigValue<'a>>,
        /// Where it stands on each partition, in index order.
        pub partitions: List<'a, SubscriptionPartition>,
        /// The members of a consumer group, in the order they joined.
        pub members: List<'a, GroupMember<'a>>,
    }
}

wire_struct! {
    /// A subscription in a list.
    pub struct SubscriptionSummary<'a> {
        /// Its name.
        pub name: &'a str,
        /// The subscription.
        pub subscription_uid: SubscriptionUid,
        /// Bumped on every change to the subscription.
        pub epoch: u64,
        /// Who may get which message.
        pub mode: SubscriptionMode,
        /// Messages that are not done, on all partitions.
        pub backlog: u64,
        /// Messages out with consumers.
        pub in_flight: u64,
        /// Consumers attached, counted once for each partition.
        pub consumers: u32,
    }
}

message! {
    /// Creates a subscription. A stream named after its stream with `.dlq`
    /// at the end is created with it for its dead letters, unless there is
    /// one or `dead_letter` is `false`.
    request CREATE_SUBSCRIPTION pub struct CreateSubscriptionRequest<'a> {
        /// The stream.
        pub stream_uid: StreamUid,
        /// The name, unique on the stream.
        pub name: &'a str,
        /// Who may get which message. It never changes.
        pub mode: SubscriptionMode,
        /// A subject filter, as in `Fetch`; messages it leaves out are done
        /// for the subscription.
        pub filter: Option<&'a str>,
        /// Where it begins.
        pub start: SubscriptionStart,
        /// Settings that differ from the defaults.
        pub configs: List<'a, ConfigEntry<'a>>,
        /// Makes a retry safe: a second request with the same token gets the
        /// first one's answer.
        pub request_token: RequestToken,
    }
}

message! {
    /// The subscription as created.
    response CREATE_SUBSCRIPTION pub struct CreateSubscriptionResponse<'a> {
        /// The new subscription; `None` on error.
        pub subscription: Option<SubscriptionDescription<'a>>,
    }
}

message! {
    /// Changes a subscription's configuration or filter.
    request ALTER_SUBSCRIPTION pub struct AlterSubscriptionRequest<'a> {
        /// The stream.
        pub stream_uid: StreamUid,
        /// The subscription.
        pub name: &'a str,
        /// The epoch from `DescribeSubscription`; if the subscription changed
        /// since, the request fails with `invalid_request`.
        pub expected_epoch: u64,
        /// The settings to change.
        pub configs: List<'a, ConfigChange<'a>>,
        /// The new filter, empty for none; `None` keeps the old one. It
        /// applies to messages the subscription has not looked at yet.
        pub filter: Option<&'a str>,
        /// Makes a retry safe.
        pub request_token: RequestToken,
    }
}

message! {
    /// The subscription after the change.
    response ALTER_SUBSCRIPTION pub struct AlterSubscriptionResponse<'a> {
        /// The changed subscription; `None` on error.
        pub subscription: Option<SubscriptionDescription<'a>>,
    }
}

message! {
    /// Deletes a subscription and what it knows of its messages. The stream
    /// keeps the messages, and its consumers are detached.
    request DELETE_SUBSCRIPTION pub struct DeleteSubscriptionRequest<'a> {
        /// The stream.
        pub stream_uid: StreamUid,
        /// The subscription.
        pub name: &'a str,
        /// Makes a retry safe.
        pub request_token: RequestToken,
    }
}

message! {
    /// The answer to `DeleteSubscription`.
    response DELETE_SUBSCRIPTION pub struct DeleteSubscriptionResponse<'a> {
    }
}

message! {
    /// Asks for one subscription.
    request DESCRIBE_SUBSCRIPTION pub struct DescribeSubscriptionRequest<'a> {
        /// The stream.
        pub stream: StreamRef<'a>,
        /// The subscription.
        pub name: &'a str,
    }
}

message! {
    /// The subscription asked for.
    response DESCRIBE_SUBSCRIPTION pub struct DescribeSubscriptionResponse<'a> {
        /// The subscription; `None` on error.
        pub subscription: Option<SubscriptionDescription<'a>>,
    }
    tagged {
        16 =>
        /// The partitions where something is wrong, in index order. It is
        /// left out if there are none.
        pub troubles: List<'a, SubscriptionTrouble>,
    }
}

message! {
    /// Asks for a stream's subscriptions.
    request LIST_SUBSCRIPTIONS pub struct ListSubscriptionsRequest<'a> {
        /// The stream.
        pub stream: StreamRef<'a>,
    }
}

message! {
    /// The stream's subscriptions, the oldest first.
    response LIST_SUBSCRIPTIONS pub struct ListSubscriptionsResponse<'a> {
        /// The subscriptions.
        pub subscriptions: List<'a, SubscriptionSummary<'a>>,
    }
}

message! {
    /// Attaches a consumer to one partition of a subscription. The server
    /// hands it messages as `ConsumePush` frames with this request's ID, and
    /// ends it with a response that sets `end`. A cancel detaches the
    /// consumer and gives back what it holds; a connection that breaks leaves
    /// that locked, and it can still be settled.
    request CONSUME pub struct ConsumeRequest {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// The subscription.
        pub subscription_uid: SubscriptionUid,
        /// How much the consumer holds from this partition at once: messages
        /// handed to it and not settled. The message that passes `bytes` is
        /// still handed out.
        pub capacity: Credits,
        /// How long each message stays locked, between the subscription's
        /// `lock_min_ms` and `lock_max_ms`.
        pub lock_ms: u32,
    }
    tagged {
        0 =>
        /// A number that the consumer drew for all of its partitions. The
        /// server orders the consumers of a partition by it, and says with
        /// each push which one this is.
        pub member: u64,
    }
}

message! {
    /// Accepts or ends a consumer. The first response, without `end`,
    /// attaches it; the last, with `end`, says why it is detached.
    response CONSUME pub struct ConsumeResponse<'a> {
    }
}

wire_struct! {
    /// Messages of one batch that were handed out together.
    pub struct Delivery {
        /// The first one's offset.
        pub base_offset: Offset,
        /// How many follow each other from there.
        pub count: u32,
        /// The number of this attempt on each, which settles them.
        pub attempt: u32,
        /// How many of the attempts count towards `max_deliveries`, this one
        /// included.
        pub deliveries: u32,
    }
}

wire_struct! {
    /// Where a consumer stands among those of a partition that attached with
    /// a `member`.
    pub struct ConsumerPlace {
        /// How many there are.
        pub consumers: u32,
        /// How many of them have a smaller `member`.
        pub place: u32,
    }
}

message! {
    /// Messages handed to a consumer, in batches in the frame's `data`. A
    /// push without batches only says how many messages are ready.
    push CONSUME pub struct ConsumePush<'a> {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// How many batches `data` holds, with exactly the messages listed.
        pub batch_count: u32,
        /// How long they are locked from here on.
        pub lock_ms: u32,
        /// How many more messages were ready and went to nobody.
        pub ready: u32,
        /// The messages, by offset.
        pub deliveries: List<'a, Delivery>,
    }
    tagged {
        0 =>
        /// Where the consumer stands among those of the partition, if it
        /// attached with a `member`. All partitions that have the same
        /// consumers say the same, so each consumer can tell which partitions
        /// the others look after.
        pub place: ConsumerPlace,
    }
}

/// How a consumer's work on messages went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Verdict<'a> {
    /// It is done.
    Ack,
    /// It is done, and so is everything before on the partition that is out
    /// with the same consumer. Only where one consumer is active.
    AckThrough,
    /// It failed: deliver again after this many milliseconds, or after the
    /// subscription's `retry`.
    Nack(Option<u64>),
    /// It was not begun: deliver again at once, and do not count this one.
    Release,
    /// It can never succeed: to the dead-letter stream, with this reason.
    Reject(Option<&'a str>),
    /// It goes on: lock it for this many milliseconds from now, or for as
    /// long as before.
    Touch(Option<u32>),
}

impl<'a> Field<'a> for Verdict<'a> {
    const WIRE: Wire = enum_wire(&EnumShape {
        name: "Verdict",
        variants: &[
            variant_shape(0, "Ack", "The work is done.", None),
            variant_shape(
                1,
                "AckThrough",
                "The work is done, and so is everything before on the partition that is out with \
                 the same consumer. Only with the modes `Failover` and `Exclusive`.",
                None,
            ),
            variant_shape(
                2,
                "Nack",
                "It failed: deliver again after this many ms, or after the subscription's `retry`.",
                Some(Wire::Option(&<u64 as Field<'static>>::WIRE)),
            ),
            variant_shape(
                3,
                "Release",
                "It was not begun: deliver again at once, and do not count this delivery.",
                None,
            ),
            variant_shape(
                4,
                "Reject",
                "It can never succeed: to the dead-letter stream, with this reason, of which the \
                 first 256 bytes are kept.",
                Some(Wire::Option(&Wire::Str)),
            ),
            variant_shape(
                5,
                "Touch",
                "It goes on: lock it for this many ms from now, or for as long as before.",
                Some(Wire::Option(&<u32 as Field<'static>>::WIRE)),
            ),
        ],
    });

    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError> {
        match variant(r, field, 5)? {
            0 => Ok(Self::Ack),
            1 => Ok(Self::AckThrough),
            2 => Option::read(r, field).map(Self::Nack),
            3 => Ok(Self::Release),
            4 => Option::read(r, field).map(Self::Reject),
            _ => Option::read(r, field).map(Self::Touch),
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Ack => out.push(0),
            Self::AckThrough => out.push(1),
            Self::Nack(delay_ms) => {
                out.push(2);
                delay_ms.write(out);
            }
            Self::Release => out.push(3),
            Self::Reject(reason) => {
                out.push(4);
                reason.write(out);
            }
            Self::Touch(lock_ms) => {
                out.push(5);
                lock_ms.write(out);
            }
        }
    }
}

wire_struct! {
    /// How the work on messages of one attempt went.
    pub struct Settlement<'a> {
        /// The first one's offset.
        pub base_offset: Offset,
        /// How many follow each other from there; at least one.
        pub count: u32,
        /// The attempt they were handed out with.
        pub attempt: u32,
        /// How it went.
        pub verdict: Verdict<'a>,
    }
}

wire_struct! {
    /// A consumer's new capacity.
    pub struct ConsumerCapacity {
        /// The request ID of its `Consume` on this connection.
        pub consumer: RequestId,
        /// How much it holds at once from here on.
        pub capacity: Credits,
    }
}

message! {
    /// Says how the work on messages went, on whichever connection, and
    /// changes a consumer's capacity. With `no_reply` nothing says whether a
    /// settlement counted.
    request SETTLE pub struct SettleRequest<'a> {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// The subscription.
        pub subscription_uid: SubscriptionUid,
        /// The settlements, applied in order.
        pub settlements: List<'a, Settlement<'a>>,
        /// The new capacity of a consumer of this partition, if it changes.
        pub capacity: Option<ConsumerCapacity>,
    }
}

wire_struct! {
    /// Messages next to each other.
    pub struct OffsetRange {
        /// The first one's offset.
        pub base_offset: Offset,
        /// How many follow each other from there.
        pub count: u32,
    }
}

message! {
    /// Which settlements counted: all but those listed. An ack that counted
    /// means that nobody gets the message again.
    response SETTLE pub struct SettleResponse<'a> {
        /// Messages that were settled before, or went to somebody else after
        /// their lock ran out. The status is `lock_lost` if there are any.
        pub lost: List<'a, OffsetRange>,
    }
}

message! {
    /// Drops messages of a subscription on one partition, whether they wait or
    /// are out with a consumer. They stay in the stream.
    request PURGE_SUBSCRIPTION pub struct PurgeSubscriptionRequest {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// The subscription.
        pub subscription_uid: SubscriptionUid,
        /// The first message it keeps, as for a new subscription.
        pub to: SubscriptionStart,
    }
}

message! {
    /// The messages are dropped, and stay so after a crash.
    response PURGE_SUBSCRIPTION pub struct PurgeSubscriptionResponse<'a> {
        /// How many messages were dropped.
        pub purged: u64,
    }
}

#[cfg(test)]
mod tests;
