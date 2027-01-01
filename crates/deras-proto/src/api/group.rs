// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `JoinGroup`, `GroupHeartbeat`, `Commit` and `SeekSubscription`: consumer
//! groups (ADR 0019).

use crate::api::{List, Position, message};
use crate::wire::wire_struct;
use crate::{MemberId, Offset, PartitionUid, SubscriptionUid};

wire_struct! {
    /// A partition that a member of a consumer group has.
    pub struct OwnedPartition {
        /// Its index in the stream.
        pub index: u32,
        /// The epoch the member has it with. Whoever gets it next has a
        /// higher one, and then this one counts no more.
        pub epoch: u64,
    }
}

wire_struct! {
    /// The consumer group a `Subscribe` reads for.
    pub struct GroupRead {
        /// The group.
        pub subscription_uid: SubscriptionUid,
        /// The epoch the member has the partition with.
        pub epoch: u64,
    }
}

message! {
    /// Joins a consumer group. The stream's first partition coordinates its
    /// groups, so the request goes to the shard of that one. The server
    /// pushes the member's partitions as `JoinGroupPush` frames with this
    /// request's ID whenever they change, and ends the request with a
    /// response that sets `end`.
    request JOIN_GROUP pub struct JoinGroupRequest<'a> {
        /// The stream's first partition.
        pub partition_uid: PartitionUid,
        /// The group.
        pub subscription_uid: SubscriptionUid,
        /// The member: 16 random bytes that it keeps while it runs.
        pub member_id: MemberId,
        /// A name that stays the same when the member is started again. The
        /// new one takes the place and the partitions of the old one.
        pub instance_id: Option<&'a str>,
        /// The partitions it has from before it lost its connection.
        pub holds: List<'a, OwnedPartition>,
    }
}

message! {
    /// Takes in a member, or ends its request. The first response, without
    /// `end`, is followed by its partitions; the last, with `end`, says why
    /// it is out.
    response JOIN_GROUP pub struct JoinGroupResponse<'a> {
        /// How long the member may be silent before it is out.
        pub session_timeout_ms: u32,
    }
}

message! {
    /// The partitions a member has from now on. It gives up the others and
    /// says so with a `GroupHeartbeat`.
    push JOIN_GROUP pub struct JoinGroupPush<'a> {
        /// The number of this assignment, which goes up with each change.
        pub assignment: u64,
        /// The partitions, by index.
        pub partitions: List<'a, OwnedPartition>,
    }
}

message! {
    /// Says that a member is there, and what it holds: every third of the
    /// session timeout, and at once when it gave up a partition.
    request GROUP_HEARTBEAT pub struct GroupHeartbeatRequest<'a> {
        /// The stream's first partition.
        pub partition_uid: PartitionUid,
        /// The group.
        pub subscription_uid: SubscriptionUid,
        /// The member.
        pub member_id: MemberId,
        /// The newest assignment it saw, or 0.
        pub assignment: u64,
        /// The partitions it has not given up.
        pub holds: List<'a, OwnedPartition>,
        /// Whether it is about to go.
        pub leaves: bool,
    }
}

message! {
    /// The answer to `GroupHeartbeat`.
    response GROUP_HEARTBEAT pub struct GroupHeartbeatResponse<'a> {
    }
}

message! {
    /// Commits how far a consumer group got on one partition.
    request COMMIT pub struct CommitRequest {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// The group.
        pub subscription_uid: SubscriptionUid,
        /// The epoch the member has the partition with.
        pub epoch: u64,
        /// The offset to read next: the one after the last record that is
        /// done.
        pub offset: Offset,
    }
}

message! {
    /// The offset is committed, and stays so after a crash.
    response COMMIT pub struct CommitResponse<'a> {
        /// The offset committed now: a higher one than asked for, if that was
        /// committed before.
        pub offset: Offset,
    }
}

message! {
    /// Has a consumer group read on from another point of one partition,
    /// which no member may be reading.
    request SEEK_SUBSCRIPTION pub struct SeekSubscriptionRequest {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// The group.
        pub subscription_uid: SubscriptionUid,
        /// Where to go on.
        pub to: Position,
        /// Whether to only answer with where that is.
        pub dry_run: bool,
    }
}

message! {
    /// The group reads on from there.
    response SEEK_SUBSCRIPTION pub struct SeekSubscriptionResponse<'a> {
        /// The offset it would have read next.
        pub before: Offset,
        /// The offset it reads next, or would with `dry_run`.
        pub offset: Offset,
    }
}

#[cfg(test)]
mod tests;
