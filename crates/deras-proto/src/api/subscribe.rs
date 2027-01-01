// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `Subscribe` and `Credit`: batches the server pushes as credits allow.

use crate::api::{GroupRead, Position, message};
use crate::frame::RequestId;
use crate::wire::wire_struct;
use crate::{Offset, PartitionUid};

wire_struct! {
    /// How much more the server may push. A push may overshoot by up to one
    /// batch.
    pub struct Credits {
        /// Records.
        pub records: u32,
        /// Bytes of batches.
        pub bytes: u64,
    }
}

message! {
    /// Starts a subscription to one partition. The server pushes batches as
    /// `SubscribePush` frames with this request's ID, and ends the
    /// subscription with a response that sets `end`.
    request SUBSCRIBE pub struct SubscribeRequest<'a> {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// Where to start.
        pub position: Position,
        /// A subject filter, as in `Fetch`: subject patterns separated by
        /// commas. `None` pushes every batch.
        pub filter: Option<&'a str>,
        /// The first credits.
        pub credit: Credits,
        /// The consumer group to read for, by the member that has the
        /// partition. It starts at the group's committed offset and takes
        /// what the group's filter does, whatever `position` and `filter`
        /// say.
        pub group: Option<GroupRead>,
    }
}

message! {
    /// Accepts or ends a subscription. The first response, without `end`,
    /// gives where it starts; the last, with `end`, where it stopped.
    response SUBSCRIBE pub struct SubscribeResponse<'a> {
        /// The resolved start, or the offset after the last record pushed.
        pub offset: Offset,
    }
}

message! {
    /// Batches pushed to a subscription, in the frame's `data`.
    push SUBSCRIBE pub struct SubscribePush {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// How many batches `data` holds.
        pub batch_count: u32,
        /// The offset after the last committed record.
        pub high_watermark: Offset,
    }
}

message! {
    /// Grants a subscription more credits. Sent with `no_reply`.
    request CREDIT pub struct CreditRequest {
        /// The request ID of the `Subscribe`.
        pub subscription: RequestId,
        /// Credits to add.
        pub credit: Credits,
    }
}
