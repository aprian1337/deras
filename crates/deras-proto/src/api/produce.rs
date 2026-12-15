// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `Produce`: appends batches to partitions.

use crate::api::{List, message, wire_enum};
use crate::error::ErrorCode;
use crate::wire::wire_struct;
use crate::{Offset, PartitionUid};

wire_enum! {
    /// When the server answers a produce.
    pub enum Acks {
        /// Never; the request must set `no_reply`.
        None = 0,
        /// Once the leader has the batches in its log.
        Leader = 1,
        /// Once a quorum of replicas has them.
        Quorum = 2,
    }
}

wire_struct! {
    /// The batches for one partition. They follow the message in the frame's
    /// `data`, partition by partition, in the order listed.
    pub struct ProducePartition {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// How many batches in `data` are for it.
        pub batch_count: u32,
    }
}

message! {
    /// Appends batches. The batches travel in the frame's `data`.
    request PRODUCE pub struct ProduceRequest<'a> {
        /// When to answer.
        pub acks: Acks,
        /// The partitions written, each with its batches in `data`.
        pub partitions: List<'a, ProducePartition>,
    }
}

wire_struct! {
    /// The result for one partition.
    pub struct ProducePartitionResponse<'a> {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// `NONE`, or why its batches were not appended.
        pub error_code: ErrorCode,
        /// What went wrong, for an error.
        pub error_message: Option<&'a str>,
        /// The offset of the first record appended.
        pub base_offset: Offset,
        /// The append time, in milliseconds since the Unix epoch, if the
        /// stream uses log append time; -1 otherwise.
        pub log_append_time: i64,
        /// The first offset the partition still keeps.
        pub log_start_offset: Offset,
    }
}

message! {
    /// The result of a produce, one entry per partition.
    response PRODUCE pub struct ProduceResponse<'a> {
        /// One entry per partition of the request, in the same order.
        pub partitions: List<'a, ProducePartitionResponse<'a>>,
    }
}
