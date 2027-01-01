// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `CreateStream`, `AlterStream`, `DeleteStream`, and `DescribeStream`.

use crate::api::{
    List, MessageError, Position, enum_wire, message, variant, variant_shape, wire_enum,
};
use crate::wire::{EnumShape, Field, Reader, Wire, wire_struct};
use crate::{Offset, PartitionUid, RequestToken, StreamUid};

wire_struct! {
    /// One configuration value to set.
    pub struct ConfigEntry<'a> {
        /// The setting, such as `retention_ms`.
        pub name: &'a str,
        /// Its value, as text.
        pub value: &'a str,
    }
}

wire_struct! {
    /// One configuration change.
    pub struct ConfigChange<'a> {
        /// The setting.
        pub name: &'a str,
        /// The new value, or `None` to fall back to the node's default.
        pub value: Option<&'a str>,
    }
}

wire_enum! {
    /// Where a configuration value comes from.
    pub enum ConfigSource {
        /// The built-in default.
        Default = 0,
        /// The node's configuration file.
        Node = 1,
        /// Set on the stream.
        Stream = 2,
        /// Set on the subscription.
        Subscription = 3,
    }
}

wire_struct! {
    /// One configuration value in effect.
    pub struct ConfigValue<'a> {
        /// The setting.
        pub name: &'a str,
        /// Its value, as text.
        pub value: &'a str,
        /// Where the value comes from.
        pub source: ConfigSource,
    }
}

wire_struct! {
    /// One partition and its offsets.
    pub struct PartitionInfo {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// Its index in the stream.
        pub index: u32,
        /// The first offset still kept.
        pub start_offset: Offset,
        /// The offset the next record gets.
        pub end_offset: Offset,
    }
}

wire_struct! {
    /// A stream, its configuration, and its partitions.
    pub struct StreamDescription<'a> {
        /// Its name.
        pub name: &'a str,
        /// The stream.
        pub stream_uid: StreamUid,
        /// Bumped on every change to the stream.
        pub epoch: u64,
        /// The subject patterns it captures.
        pub subjects: List<'a, &'a str>,
        /// Every setting in effect.
        pub configs: List<'a, ConfigValue<'a>>,
        /// Its partitions, in index order.
        pub partitions: List<'a, PartitionInfo>,
    }
}

message! {
    /// Creates a stream.
    request CREATE_STREAM pub struct CreateStreamRequest<'a> {
        /// The name, unique in the cluster.
        pub name: &'a str,
        /// The subject patterns it captures; at least one.
        pub subjects: List<'a, &'a str>,
        /// How many partitions; 0 takes the node's default.
        pub partition_count: u32,
        /// Settings that differ from the defaults.
        pub configs: List<'a, ConfigEntry<'a>>,
        /// Makes a retry safe: a second request with the same token gets the
        /// first one's answer.
        pub request_token: RequestToken,
    }
}

message! {
    /// The stream as created.
    response CREATE_STREAM pub struct CreateStreamResponse<'a> {
        /// The new stream; `None` on error.
        pub stream: Option<StreamDescription<'a>>,
    }
}

message! {
    /// Changes a stream's configuration or partition count.
    request ALTER_STREAM pub struct AlterStreamRequest<'a> {
        /// The stream.
        pub stream_uid: StreamUid,
        /// The epoch from `DescribeStream`; if the stream changed since, the
        /// request fails with `invalid_request`.
        pub expected_epoch: u64,
        /// The settings to change.
        pub configs: List<'a, ConfigChange<'a>>,
        /// The new partition count, which can only grow; `None` keeps it.
        pub partition_count: Option<u32>,
        /// Makes a retry safe.
        pub request_token: RequestToken,
    }
}

message! {
    /// The stream after the change.
    response ALTER_STREAM pub struct AlterStreamResponse<'a> {
        /// The changed stream; `None` on error.
        pub stream: Option<StreamDescription<'a>>,
    }
}

message! {
    /// Deletes a stream and its records.
    request DELETE_STREAM pub struct DeleteStreamRequest {
        /// The stream.
        pub stream_uid: StreamUid,
        /// The epoch from `DescribeStream`, as for `AlterStream`.
        pub expected_epoch: u64,
        /// Makes a retry safe.
        pub request_token: RequestToken,
    }
}

message! {
    /// The answer to `DeleteStream`.
    response DELETE_STREAM pub struct DeleteStreamResponse<'a> {
    }
}

/// A stream named by its ID or its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamRef<'a> {
    /// By ID.
    Uid(StreamUid),
    /// By name.
    Name(&'a str),
}

impl<'a> Field<'a> for StreamRef<'a> {
    const WIRE: Wire = enum_wire(&EnumShape {
        name: "StreamRef",
        variants: &[
            variant_shape(0, "Uid", "By ID.", Some(Wire::Uid)),
            variant_shape(1, "Name", "By name.", Some(Wire::Str)),
        ],
    });

    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError> {
        match variant(r, field, 1)? {
            0 => StreamUid::read(r, field).map(Self::Uid),
            _ => <&str>::read(r, field).map(Self::Name),
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Uid(uid) => {
                out.push(0);
                uid.write(out);
            }
            Self::Name(name) => {
                out.push(1);
                name.write(out);
            }
        }
    }
}

message! {
    /// Removes messages of one partition for good, whether they were read or
    /// not. Subscriptions go on after them.
    request PURGE_STREAM pub struct PurgeStreamRequest<'a> {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// Everything before this goes.
        pub to: Position,
        /// A subject pattern: only messages it matches go.
        pub filter: Option<&'a str>,
    }
}

message! {
    /// The messages are gone, and stay so after a crash.
    response PURGE_STREAM pub struct PurgeStreamResponse<'a> {
        /// The first offset the partition still keeps.
        pub log_start_offset: Offset,
        /// The offset before which messages went.
        pub before: Offset,
        /// How many went, if the partition counts its messages.
        pub purged: Option<u64>,
    }
}

message! {
    /// Asks for one stream.
    request DESCRIBE_STREAM pub struct DescribeStreamRequest<'a> {
        /// The stream.
        pub stream: StreamRef<'a>,
    }
}

message! {
    /// The stream asked for.
    response DESCRIBE_STREAM pub struct DescribeStreamResponse<'a> {
        /// The stream; `None` on error.
        pub stream: Option<StreamDescription<'a>>,
    }
}
