// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Checks of a native protocol [`Session`] fed arbitrary bytes, for the
//! `session` fuzz target and for the property tests, which run the same
//! checks on every pull request without nightly Rust.
//!
//! The first byte picks how the input starts: raw, after a valid preamble,
//! or after a valid preamble and `Hello`, so most inputs reach the request
//! handling. The second picks where the bytes are cut into reads. The rest
//! is what the client sends. The rules:
//!
//! - Nothing panics.
//! - Cutting the bytes into reads anywhere gives the same answers and the
//!   same ending as receiving them at once: a session depends only on the
//!   bytes, not on how they arrive.
//! - A session never asks to read what it already has, never consumes more
//!   than it was given, and stops reading once its output passes the
//!   high-water mark.
//! - What it writes is its preamble, then whole response frames that end
//!   their request, each with a message that decodes: the API's response
//!   when the status is OK, the status alone otherwise.
//! - Once closed, it handles nothing more. A drain writes only
//!   `shutting_down` answers.

use std::rc::Rc;
use std::time::Duration;

use deras_io::Instant;
use deras_proto::ShardId;
use deras_proto::api::{ApiVersions, ErrorResponse, HelloRequest, List, Response};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{self, Decoded, Flags, Kind, PREAMBLE, RequestId};

use crate::conn::{Limits, Node, OUTPUT_HIGH_WATER, Session, Step};

/// A small frame limit, so the fuzzer reaches it.
const MAX_FRAME: u32 = 4096;

/// Runs every check on the conversation `data` describes. Panics if one fails.
pub fn session(data: &[u8]) {
    let (mode, data) = data.split_first().unwrap_or((&0, &[]));
    let (cut, data) = data.split_first().unwrap_or((&0, &[]));
    let mut input = Vec::new();
    if mode % 3 >= 1 {
        input.extend_from_slice(&PREAMBLE);
    }
    if mode % 3 == 2 {
        input.extend_from_slice(&hello());
    }
    input.extend_from_slice(data);

    let whole = run(&input, &[input.len()]);
    let cuts: Vec<usize> = (1..input.len())
        .filter(|i| (i * 31 + usize::from(*cut)) % 7 == 0)
        .chain([input.len()])
        .collect();
    let pieces = run(&input, &cuts);
    assert_eq!(
        whole, pieces,
        "the answers depend on how the bytes were cut"
    );
    check_output(&whole.output);

    let mut drained = new_session();
    let mut output = Vec::new();
    drained.drain(&input, &mut output);
    check_drain(&output);
    let progress = drained.receive(Instant::ZERO, &input, &mut Vec::new());
    assert_eq!((progress.consumed, progress.step), (0, Step::Close));
}

/// A `Hello` request frame.
#[must_use]
pub fn hello() -> Vec<u8> {
    let apis = [ApiVersions::new(deras_proto::api::ApiKey::PING, 0, 0)];
    let request = HelloRequest::new("fuzz", "0", "", "", List::new(&apis));
    let mut out = Vec::new();
    let _ = frame::encode(&mut out, RequestId::new(1), Flags::EMPTY, 0, &request, 0);
    out
}

/// A session of a shard with small limits.
#[must_use]
pub fn new_session() -> Session {
    let node = Node {
        version: "0.0.0",
        shard: ShardId::new(0),
        port: 7400,
        shard_ports: vec![7401],
        limits: Limits {
            max_frame_bytes: MAX_FRAME,
            handshake_timeout: Duration::from_secs(1),
            ..Limits::default()
        },
    };
    Session::new(Rc::new(node), "127.0.0.1", Instant::ZERO)
}

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    output: Vec<u8>,
    closed: bool,
}

/// Feeds the input up to each cut in turn, as reads would deliver it.
fn run(input: &[u8], cuts: &[usize]) -> Outcome {
    let mut session = new_session();
    let mut buffer: Vec<u8> = Vec::new();
    let mut output = Vec::new();
    let mut fed = 0;
    for &cut in cuts {
        buffer.extend_from_slice(&input[fed..cut]);
        fed = cut;
        loop {
            let before = output.len();
            let progress = session.receive(Instant::ZERO, &buffer, &mut output);
            assert!(progress.consumed <= buffer.len());
            buffer.drain(..progress.consumed);
            match progress.step {
                Step::Close => {
                    return Outcome {
                        output,
                        closed: true,
                    };
                }
                Step::Read { needed } => {
                    assert!(
                        needed > buffer.len(),
                        "asked to read until {needed} bytes but holds {}",
                        buffer.len()
                    );
                    assert!(needed <= usize::try_from(MAX_FRAME).unwrap_or(usize::MAX));
                    break;
                }
                Step::Flush => {
                    assert!(output.len() >= OUTPUT_HIGH_WATER);
                    assert!(before < OUTPUT_HIGH_WATER || progress.consumed == 0);
                    // The caller writes it out; the answers are kept here.
                }
            }
        }
    }
    Outcome {
        output,
        closed: false,
    }
}

/// The session's preamble, then whole responses.
fn check_output(output: &[u8]) {
    if output.is_empty() {
        return;
    }
    let rest = output
        .strip_prefix(&PREAMBLE)
        .unwrap_or_else(|| panic!("the output starts without the preamble: {output:?}"));
    for_each_response(rest, |frame| {
        let header = frame.header;
        // A refusal of an API whose answer is its status alone decodes as
        // that answer too, so the status decides which kind it is.
        let ok = Response::decode(header.api_key, header.api_version, frame.meta)
            .is_ok_and(|response| response.status().is_ok());
        if !ok {
            let error = ErrorResponse::decode(frame.meta)
                .unwrap_or_else(|e| panic!("an answer does not decode: {e}: {frame:?}"));
            assert!(!error.status.code.is_ok(), "{frame:?}");
            let message = error.status.message.unwrap_or("");
            assert!(!message.is_empty() && message.len() < 300, "{message:?}");
        }
    });
}

/// Only `shutting_down` answers.
fn check_drain(output: &[u8]) {
    for_each_response(output, |frame| {
        let error = ErrorResponse::decode(frame.meta).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(error.status.code, ErrorCode::SHUTTING_DOWN);
    });
}

fn for_each_response(mut rest: &[u8], mut check: impl FnMut(&frame::Frame<'_>)) {
    while !rest.is_empty() {
        match frame::decode(rest, u32::MAX) {
            Ok(Decoded::Frame(frame, len)) => {
                assert_eq!(frame.header.kind, Kind::Response);
                assert!(frame.header.flags.contains(Flags::END));
                assert_eq!(frame.data, b"");
                check(&frame);
                rest = &rest[len..];
            }
            other => panic!("the output holds a broken frame: {other:?}"),
        }
    }
}
