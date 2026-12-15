// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `Metadata`: nodes, streams, and partitions, for routing.

use crate::api::{List, message};
use crate::error::ErrorCode;
use crate::wire::wire_struct;
use crate::{NodeId, PartitionUid, ShardId, StreamUid};

message! {
    /// Asks for the cluster's nodes and the named streams.
    request METADATA pub struct MetadataRequest<'a> {
        /// The streams to describe, by name; empty for every stream.
        pub streams: List<'a, &'a str>,
        /// The most streams in one response; 0 lets the server choose.
        pub page_size: u32,
        /// The previous response's `next_page_token`, to read the next page.
        pub page_token: Option<&'a [u8]>,
    }
}

wire_struct! {
    /// One node and where to reach it.
    pub struct NodeInfo<'a> {
        /// The node.
        pub node_id: NodeId,
        /// Host name or address for clients.
        pub host: &'a str,
        /// The port that accepts connections for any shard.
        pub port: u16,
        /// One port per shard, in shard order, for connecting straight to a
        /// shard; empty if the node has none.
        pub shard_ports: List<'a, u16>,
    }
}

wire_struct! {
    /// One partition and who leads it.
    pub struct PartitionMetadata {
        /// The partition.
        pub partition_uid: PartitionUid,
        /// Its index in the stream.
        pub index: u32,
        /// The first key hash it owns, in the 64-bit xxh3 space.
        pub hash_first: u64,
        /// The last key hash it owns, inclusive.
        pub hash_last: u64,
        /// The node that leads it.
        pub leader: NodeId,
        /// The leader's shard that owns it.
        pub shard: ShardId,
    }
}

wire_struct! {
    /// One stream and its partitions.
    pub struct StreamMetadata<'a> {
        /// `NONE`, or why this stream is missing, such as `UNKNOWN_STREAM`.
        pub error_code: ErrorCode,
        /// The stream.
        pub stream_uid: StreamUid,
        /// Its name.
        pub name: &'a str,
        /// Bumped on every change to the stream.
        pub epoch: u64,
        /// The subject patterns it captures.
        pub subjects: List<'a, &'a str>,
        /// Its partitions, in index order.
        pub partitions: List<'a, PartitionMetadata>,
    }
}

message! {
    /// The cluster's nodes and the streams asked for.
    response METADATA pub struct MetadataResponse<'a> {
        /// Every node.
        pub nodes: List<'a, NodeInfo<'a>>,
        /// The streams, one page.
        pub streams: List<'a, StreamMetadata<'a>>,
        /// Present when more streams follow; send it as `page_token`.
        pub next_page_token: Option<&'a [u8]>,
    }
}
