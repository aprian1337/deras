// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `Hello` and `Ping`.

use crate::api::{ApiVersions, List, message};
use crate::{ClusterId, NodeId, ShardId};

message! {
    /// The first request on every connection, after the preamble: who the
    /// client is and which API versions it speaks.
    request HELLO pub struct HelloRequest<'a> {
        /// The client library, such as `deras-rust`.
        pub client_software_name: &'a str,
        /// The client library's version.
        pub client_software_version: &'a str,
        /// The client's ID in logs and quotas; may be empty.
        pub client_id: &'a str,
        /// The application, for operators; may be empty.
        pub app_name: &'a str,
        /// Every API the client speaks and its versions.
        pub apis: List<'a, ApiVersions>,
    }
}

message! {
    /// The server's answer to `Hello`: who it is, the APIs it serves, and
    /// the limits of the connection.
    response HELLO pub struct HelloResponse<'a> {
        /// The server's version.
        pub server_version: &'a str,
        /// The cluster the node belongs to.
        pub cluster_id: ClusterId,
        /// The node that answered.
        pub node_id: NodeId,
        /// The shard that owns the connection.
        pub shard_id: ShardId,
        /// Every API the server serves and its versions.
        pub apis: List<'a, ApiVersions>,
        /// The largest frame either side may send, header included.
        pub max_frame_bytes: u32,
        /// The largest push the server sends.
        pub max_push_bytes: u32,
        /// How many requests the client may have in flight.
        pub max_in_flight: u32,
        /// How long the server keeps a connection with no traffic.
        pub idle_timeout_ms: u32,
        /// The authentication mechanisms offered; empty until M5.
        pub auth_mechanisms: List<'a, &'a str>,
    }
}

message! {
    /// Keeps an idle connection open and measures the round trip.
    request PING pub struct PingRequest {
        /// Any value; the response echoes it.
        pub echo: u64,
    }
}

message! {
    /// The answer to `Ping`.
    response PING pub struct PingResponse<'a> {
        /// The request's `echo`, unchanged.
        pub echo: u64,
    }
}
