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

wire_enum! {
    /// Which message has to be the last one for a batch to be appended.
    pub enum ExpectOf {
        /// The last message of the partition.
        Partition = 0,
        /// The last one with the subject of the batch, whose records all have
        /// the same. The stream needs `subject_index`, or a rule in
        /// `subject_limits` for the subject.
        Subject = 1,
    }
}

wire_struct! {
    /// What a batch expects of the partition it goes to. If it is not so,
    /// nothing is appended, and the partition's error is `wrong_last_offset`.
    pub struct Expectation {
        /// Whose last message counts.
        pub of: ExpectOf,
        /// Its offset, or `None` if there is to be none.
        pub last_offset: Option<Offset>,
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
    tagged {
        0 =>
        /// What has to be the last message there, for a request with one batch
        /// for one partition.
        pub expect: Expectation,
    }
}

impl ProduceRequest<'_> {
    /// The same, if the last message there is as `expect` says.
    #[must_use]
    pub const fn expecting(mut self, expect: Option<Expectation>) -> Self {
        self.expect = expect;
        self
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
    tagged {
        16 =>
        /// With `wrong_last_offset`, the offset of the last message. It is left
        /// out if there is none.
        pub last_offset: Offset,
    }
}
