// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `Fetch`: reads batches, one response per request.

use crate::api::{List, MessageError, enum_wire, message, variant, variant_shape};
use crate::error::ErrorCode;
use crate::wire::{EnumShape, Field, Reader, Wire, wire_struct};
use crate::{Offset, PartitionUid};

/// Where a read starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Position {
    /// At this offset.
    Offset(Offset),
    /// At the first record whose timestamp is at or after this many
    /// milliseconds since the Unix epoch.
    Timestamp(i64),
    /// At the first record still kept.
    Earliest,
    /// After the last record: only new records.
    Latest,
}

impl Field<'_> for Position {
    const WIRE: Wire = enum_wire(&EnumShape {
        name: "Position",
        variants: &[
            variant_shape(
                0,
                "Offset",
                "At this offset.",
                Some(<u64 as Field<'static>>::WIRE),
            ),
            variant_shape(
                1,
                "Timestamp",
                "At the first record at or after this time, in ms since the Unix epoch.",
                Some(<i64 as Field<'static>>::WIRE),
            ),
            variant_shape(2, "Earliest", "At the first record still kept.", None),
            variant_shape(3, "Latest", "After the last record.", None),
        ],
    });

    fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
        match variant(r, field, 3)? {
            0 => Offset::read(r, field).map(Self::Offset),
            1 => i64::read(r, field).map(Self::Timestamp),
            2 => Ok(Self::Earliest),
            _ => Ok(Self::Latest),
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Offset(offset) => {
                out.push(0);
                offset.write(out);
            }
            Self::Timestamp(ms) => {
                out.push(1);
                ms.write(out);
            }
            Self::Earliest => out.push(2),
            Self::Latest => out.push(3),
        }
    }
}

wire_struct! {
    /// One partition to read.
    pub struct FetchPartition {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// Where to start.
        pub position: Position,
        /// The most bytes of batches to return for it.
        pub partition_max_bytes: u32,
    }
}

message! {
    /// Reads batches from partitions.
    request FETCH pub struct FetchRequest<'a> {
        /// The most bytes of batches in the response.
        pub max_bytes: u32,
        /// How long to wait for `min_bytes` to arrive.
        pub max_wait_ms: u32,
        /// Answer as soon as this many bytes are ready.
        pub min_bytes: u32,
        /// A subject filter: one or more subject patterns, separated by
        /// commas, such as `orders.eu.*,orders.us.>`. Only records matching
        /// a pattern are returned. `None` returns every batch.
        pub filter: Option<&'a str>,
        /// The partitions to read.
        pub partitions: List<'a, FetchPartition>,
    }
}

wire_struct! {
    /// The result for one partition. Its batches follow the message in the
    /// frame's `data`, partition by partition, in the order listed.
    pub struct FetchPartitionResponse {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// `NONE`, or why nothing was read.
        pub error_code: ErrorCode,
        /// The offset after the last committed record.
        pub high_watermark: Offset,
        /// The first offset the partition still keeps.
        pub log_start_offset: Offset,
        /// How many batches in `data` are for it.
        pub batch_count: u32,
        /// Where to read on. Past the last batch returned when `filter` left
        /// out what follows it, and past the damage with `data_damaged`.
        pub next_offset: Offset,
    }
}

message! {
    /// Batches read, in the frame's `data`.
    response FETCH pub struct FetchResponse<'a> {
        /// One entry per partition of the request, in the same order.
        pub partitions: List<'a, FetchPartitionResponse>,
    }
}
