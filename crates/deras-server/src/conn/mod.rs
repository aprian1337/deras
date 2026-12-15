// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One native protocol connection, without I/O (ADR 0002, ADR 0007).
//!
//! A [`Session`] is fed the bytes a client sent and writes its answers into
//! a buffer the caller sends. It checks the preamble, requires `Hello`
//! first, enforces the frame limits, and serves `Hello`, `Ping`, and
//! `Metadata`. Every other API is answered with `unsupported_api` until the
//! node has streams (#85, #86, #88), and the connection stays open.
//!
//! Every request is answered as it is read, so none is ever in flight: the
//! in-flight limit and deadlines start to matter once an API waits on the log.
//!
//! Answering `Ping` allocates nothing once the output buffer has grown, which
//! the `connection` benchmark checks under DHAT.
//!
//! This module is public only for the benchmarks and fuzz targets in this
//! repository; it is not a stable API.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::rc::Rc;
use std::time::Duration;

use deras_io::Instant;
use deras_proto::api::{
    ApiKey, ApiVersions, ErrorResponse, HelloResponse, List, MetadataRequest, MetadataResponse,
    NodeInfo, PingResponse, Request, Status, StreamMetadata,
};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{
    self, DecodeError, Decoded, Flags, Frame, HEADER_LEN, Header, Kind, PREAMBLE, PREAMBLE_LEN,
    Preamble, RequestId,
};
use deras_proto::{ClusterId, NodeId, ShardId, StreamUid};

/// The APIs this node serves, and their versions, as `Hello` announces
/// them. The codec in `deras-proto` knows more; the node serves them as
/// they arrive.
pub const SERVED: &[ApiVersions] = &[
    ApiVersions::new(ApiKey::HELLO, 0, 0),
    ApiVersions::new(ApiKey::PING, 0, 0),
    ApiVersions::new(ApiKey::METADATA, 0, 0),
];

/// The most streams one `Metadata` request may name, so that a small
/// request cannot make the node build a large answer.
pub const MAX_METADATA_STREAMS: usize = 1000;

/// Above this many bytes waiting to be sent, a session stops reading
/// requests until the caller has written them (see [`Step::Flush`]).
pub const OUTPUT_HIGH_WATER: usize = 256 * 1024;

/// The limits a node announces in `Hello` and enforces on each connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The largest frame a client may send, header included.
    pub max_frame_bytes: u32,
    /// The largest push the node sends.
    pub max_push_bytes: u32,
    /// Requests a client may have in flight on one connection.
    pub max_in_flight: u32,
    /// A connection that sends no frame for this long is closed.
    pub idle_timeout: Duration,
    /// A connection that has not completed `Hello` within this time is closed.
    pub handshake_timeout: Duration,
    /// The longest deadline a request may ask for, and the one it gets with 0.
    pub max_deadline: Duration,
}

impl Default for Limits {
    /// The defaults of ADR 0007.
    fn default() -> Self {
        Self {
            max_frame_bytes: frame::DEFAULT_MAX_FRAME_BYTES,
            max_push_bytes: 1024 * 1024,
            max_in_flight: 256,
            idle_timeout: Duration::from_mins(5),
            handshake_timeout: Duration::from_secs(10),
            max_deadline: Duration::from_mins(5),
        }
    }
}

/// What one shard tells its clients about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// The node's software version.
    pub version: &'static str,
    /// The shard that accepted the connection.
    pub shard: ShardId,
    /// The port every shard accepts on.
    pub port: u16,
    /// The port of each shard, in shard order.
    pub shard_ports: Vec<u16>,
    /// The limits this node enforces.
    pub limits: Limits,
}

/// What the caller does after [`Session::receive`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Send the output, then read until the unconsumed input holds at least
    /// `needed` bytes, and call [`Session::receive`] again.
    Read {
        /// Bytes the unconsumed input must hold.
        needed: usize,
    },
    /// The output is over [`OUTPUT_HIGH_WATER`]: send it, then call
    /// [`Session::receive`] again with the unconsumed input before reading.
    Flush,
    /// Send the output, then close the connection.
    Close,
}

/// The result of [`Session::receive`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// Bytes of the input that were handled; drop them before the next call.
    pub consumed: usize,
    /// What to do next.
    pub step: Step,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Preamble,
    Hello,
    Ready,
    Closed,
}

/// One connection's protocol state.
#[derive(Debug)]
pub struct Session {
    node: Rc<Node>,
    /// The address the client reached this node at, as `Metadata` reports it.
    host: Box<str>,
    phase: Phase,
    expires_at: Instant,
    /// Reused for error messages.
    message: String,
}

impl Session {
    /// A session for a connection accepted at `now` by a shard of `node`,
    /// which the client reached at `host`.
    #[must_use]
    pub fn new(node: Rc<Node>, host: &str, now: Instant) -> Self {
        let expires_at = now.saturating_add(node.limits.handshake_timeout);
        Self {
            node,
            host: host.into(),
            phase: Phase::Preamble,
            expires_at,
            message: String::new(),
        }
    }

    /// When the connection is to be closed if no frame arrives before: the
    /// handshake timeout from the accept until `Hello` is answered, then the
    /// idle timeout from the last frame.
    #[must_use]
    pub const fn expires_at(&self) -> Instant {
        self.expires_at
    }

    /// Whether the connection has finished its handshake.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.phase == Phase::Ready
    }

    /// Handles what the client sent: `input` is everything received and not
    /// yet consumed. Answers go to the end of `out`.
    pub fn receive(&mut self, now: Instant, input: &[u8], out: &mut Vec<u8>) -> Progress {
        let mut consumed = 0;
        loop {
            let before = consumed;
            let rest = &input[consumed..];
            let step = match self.phase {
                Phase::Closed => Some(Step::Close),
                Phase::Preamble => self.preamble(rest, &mut consumed, out),
                Phase::Hello | Phase::Ready if out.len() >= OUTPUT_HIGH_WATER => Some(Step::Flush),
                Phase::Hello | Phase::Ready => {
                    match frame::decode(rest, self.node.limits.max_frame_bytes) {
                        Ok(Decoded::Incomplete { needed }) => Some(Step::Read { needed }),
                        Ok(Decoded::Frame(frame, len)) => {
                            consumed += len;
                            if self.phase == Phase::Ready {
                                self.expires_at = now.saturating_add(self.node.limits.idle_timeout);
                            }
                            self.frame(now, &frame, out);
                            None
                        }
                        // The length alone can be refused, but the answer
                        // waits for the whole header so that it names the
                        // request, however the bytes were cut.
                        Err(error) => match rest.first_chunk() {
                            Some(header) => {
                                self.refuse_header(header, &error, out);
                                Some(Step::Close)
                            }
                            None => Some(Step::Read { needed: HEADER_LEN }),
                        },
                    }
                }
            };
            if let Some(step) = step {
                if step == Step::Close {
                    self.phase = Phase::Closed;
                }
                return Progress { consumed, step };
            }
            // Every turn of the loop that does not stop handles some input.
            debug_assert!(consumed > before, "the session made no progress");
        }
    }

    /// The node is stopping: answers each whole request in `input` with
    /// `shutting_down`, so the client knows to reconnect elsewhere, and ends
    /// the session. Send the output, then close the connection.
    pub fn drain(&mut self, input: &[u8], out: &mut Vec<u8>) {
        let mut rest = input;
        if matches!(self.phase, Phase::Hello | Phase::Ready) {
            while let Ok(Decoded::Frame(frame, len)) =
                frame::decode(rest, self.node.limits.max_frame_bytes)
            {
                rest = &rest[len..];
                if frame.header.kind == Kind::Request
                    && !frame.header.flags.contains(Flags::NO_REPLY)
                {
                    error(
                        out,
                        &frame.header,
                        ErrorCode::SHUTTING_DOWN,
                        "the node is stopping; reconnect",
                    );
                }
            }
        }
        self.phase = Phase::Closed;
    }

    fn preamble(&mut self, rest: &[u8], consumed: &mut usize, out: &mut Vec<u8>) -> Option<Step> {
        match frame::read_preamble(rest) {
            Ok(Preamble::Incomplete { needed }) => Some(Step::Read { needed }),
            Ok(Preamble::Version(version)) => {
                // Our own preamble tells a client of another framing version
                // what this node speaks before it closes.
                out.extend_from_slice(&PREAMBLE);
                if version == frame::FRAMING_VERSION {
                    *consumed += PREAMBLE_LEN;
                    self.phase = Phase::Hello;
                    None
                } else {
                    Some(Step::Close)
                }
            }
            // Not a Deras client, such as HTTP on the wrong port: send it nothing.
            Err(_) => Some(Step::Close),
        }
    }

    /// Handles one whole frame, closing the session if it must.
    fn frame(&mut self, now: Instant, frame: &Frame<'_>, out: &mut Vec<u8>) {
        let header = &frame.header;
        match header.kind {
            Kind::Request => {}
            // Nothing is ever in flight: every request is answered on receipt.
            Kind::Cancel if self.phase == Phase::Ready => return,
            Kind::Cancel => {
                self.handshake_required(header, out);
                return;
            }
            _ => {
                error(
                    out,
                    header,
                    ErrorCode::MALFORMED_FRAME,
                    "a client sends only requests and cancels; the connection is closed",
                );
                self.phase = Phase::Closed;
                return;
            }
        }
        if self.phase == Phase::Hello && header.api_key != ApiKey::HELLO {
            self.handshake_required(header, out);
            return;
        }
        // With no_reply, nothing is sent back, not even an error (ADR 0007).
        let reply = !header.flags.contains(Flags::NO_REPLY);
        let Some(served) = SERVED.iter().find(|api| api.key == header.api_key) else {
            self.message.clear();
            let _ = write!(
                self.message,
                "{} is not served by this node; Hello lists the APIs it serves",
                header.api_key
            );
            if reply {
                error(out, header, ErrorCode::UNSUPPORTED_API, &self.message);
            }
            return;
        };
        if !(served.min..=served.max).contains(&header.api_version) {
            self.message.clear();
            let _ = write!(
                self.message,
                "version {} of {} is not served; this node serves {} to {}",
                header.api_version, header.api_key, served.min, served.max
            );
            if reply {
                error(out, header, ErrorCode::UNSUPPORTED_VERSION, &self.message);
            }
            return;
        }
        let request = match Request::decode(header.api_key, header.api_version, frame.meta) {
            Ok(request) => request,
            Err(problem) => {
                self.message.clear();
                let _ = write!(self.message, "{problem}");
                if problem.closes_connection() {
                    self.message.push_str("; the connection is closed");
                    self.phase = Phase::Closed;
                }
                if reply {
                    error(out, header, problem.code(), &self.message);
                }
                return;
            }
        };
        if !reply {
            // Only Produce with acks=none and Credit may set no_reply; the
            // node refuses the flag on anything else by not running it.
            return;
        }
        if !frame.data.is_empty() {
            error(
                out,
                header,
                ErrorCode::INVALID_REQUEST,
                "this request carries no record batches; send it without data",
            );
            return;
        }
        match request {
            Request::Hello(_) => {
                let node = &*self.node;
                let limits = node.limits;
                let response = HelloResponse::new(
                    Status::OK,
                    node.version,
                    ClusterId::new(0),
                    NodeId::new(0),
                    node.shard,
                    List::new(SERVED),
                    limits.max_frame_bytes,
                    limits.max_push_bytes,
                    limits.max_in_flight,
                    millis(limits.idle_timeout),
                    List::new(&[]),
                );
                send(out, header, &response);
                self.phase = Phase::Ready;
                self.expires_at = now.saturating_add(limits.idle_timeout);
            }
            Request::Ping(ping) => send(out, header, &PingResponse::new(Status::OK, ping.echo)),
            Request::Metadata(metadata) => self.metadata(header, &metadata, out),
            // Refused above: not in SERVED.
            _ => {}
        }
    }

    /// Answers `Metadata`: this node, its shared port, and the port of each
    /// shard. Until streams exist (#85), every named stream is unknown and
    /// the list of all streams is empty.
    fn metadata(&mut self, header: &Header, request: &MetadataRequest<'_>, out: &mut Vec<u8>) {
        let node = &*self.node;
        if request.page_token.is_some() {
            error(
                out,
                header,
                ErrorCode::INVALID_REQUEST,
                "page_token was not given by this node; send the request without it",
            );
            return;
        }
        if request.streams.len() > MAX_METADATA_STREAMS {
            self.message.clear();
            let _ = write!(
                self.message,
                "the request names {} streams; name at most {MAX_METADATA_STREAMS}, or none for all",
                request.streams.len()
            );
            error(out, header, ErrorCode::INVALID_REQUEST, &self.message);
            return;
        }
        let nodes = [NodeInfo::new(
            NodeId::new(0),
            &self.host,
            node.port,
            List::new(&node.shard_ports),
        )];
        // Not on the hot path; bounded by MAX_METADATA_STREAMS.
        let streams: Vec<StreamMetadata<'_>> = request
            .streams
            .iter()
            .map(|name| {
                StreamMetadata::new(
                    ErrorCode::UNKNOWN_STREAM,
                    StreamUid::new(0),
                    name,
                    0,
                    List::new(&[]),
                    List::new(&[]),
                )
            })
            .collect();
        let response =
            MetadataResponse::new(Status::OK, List::new(&nodes), List::new(&streams), None);
        send(out, header, &response);
    }

    fn handshake_required(&mut self, header: &Header, out: &mut Vec<u8>) {
        if !header.flags.contains(Flags::NO_REPLY) {
            error(
                out,
                header,
                ErrorCode::HANDSHAKE_REQUIRED,
                "send Hello before any other request; the connection is closed",
            );
        }
        self.phase = Phase::Closed;
    }

    /// Answers a frame header that can never be valid, then the caller
    /// closes. The request is named from the header's bytes, where they
    /// arrived.
    fn refuse_header(&mut self, h: &[u8; HEADER_LEN], problem: &DecodeError, out: &mut Vec<u8>) {
        let api_key = ApiKey::new(u16::from_le_bytes([h[8], h[9]]));
        let api_version = u16::from_le_bytes([h[10], h[11]]);
        let request_id = RequestId::new(u32::from_le_bytes([h[12], h[13], h[14], h[15]]));
        self.message.clear();
        let _ = write!(self.message, "{problem}; the connection is closed");
        let status = Status::error(problem.code(), &self.message);
        let _ = frame::encode_error(
            out,
            api_key,
            api_version,
            request_id,
            &ErrorResponse::new(status),
        );
    }
}

/// Appends a response to `header`'s request.
fn send<'m, M: deras_proto::api::Message<'m>>(out: &mut Vec<u8>, header: &Header, response: &M) {
    if frame::encode(out, header.request_id, Flags::END, 0, response, 0).is_err() {
        error(
            out,
            header,
            ErrorCode::INVALID_REQUEST,
            "the answer would be over the 1 MiB message limit; ask for less",
        );
    }
}

/// Appends an answer to `header`'s request that carries only a status.
fn error(out: &mut Vec<u8>, header: &Header, code: ErrorCode, message: &str) {
    // A status alone fits in a frame: the message comes from this module,
    // short, or from a decode error that names a field and a number.
    let _ = frame::encode_error(
        out,
        header.api_key,
        header.api_version,
        header.request_id,
        &ErrorResponse::new(Status::error(code, message)),
    );
}

/// `duration` in whole milliseconds, saturating at `u32::MAX`.
fn millis(duration: Duration) -> u32 {
    u32::try_from(duration.as_millis()).unwrap_or(u32::MAX)
}
