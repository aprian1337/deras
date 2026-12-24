// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use deras_proto::ShardId;
use deras_proto::api::{ApiKey, HelloRequest, Message, MetadataRequest, PingRequest, Response};
use deras_proto::frame::{FRAMING_VERSION, preamble};
use proptest::prelude::*;

use super::*;
use crate::fuzzing;

const LIMITS: Limits = Limits {
    max_frame_bytes: 64 * 1024,
    max_push_bytes: 1024 * 1024,
    max_in_flight: 256,
    idle_timeout: Duration::from_secs(300),
    handshake_timeout: Duration::from_secs(10),
    max_deadline: Duration::from_secs(300),
};

fn node() -> Rc<Node> {
    Rc::new(Node {
        version: "1.2.3",
        shard: ShardId::new(2),
        port: 7400,
        shard_ports: vec![7401, 7402, 7403],
        limits: LIMITS,
    })
}

fn at(secs: u64) -> Instant {
    Instant::from_nanos(secs * 1_000_000_000)
}

fn session() -> Session {
    Session::new(node(), "10.0.0.5", at(0))
}

fn request<'m, M: Message<'m>>(id: u32, flags: Flags, message: &M) -> Vec<u8> {
    let mut out = Vec::new();
    frame::encode(&mut out, RequestId::new(id), flags, 0, message, 0).unwrap();
    out
}

fn hello() -> Vec<u8> {
    let apis = [ApiVersions::new(ApiKey::PING, 0, 0)];
    request(
        1,
        Flags::EMPTY,
        &HelloRequest::new("test", "0.0.1", "client", "app", List::new(&apis)),
    )
}

fn ping(id: u32, echo: u64) -> Vec<u8> {
    request(id, Flags::EMPTY, &PingRequest::new(echo))
}

fn concat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

/// A session past its handshake, with the handshake's answers dropped.
fn ready() -> Session {
    let mut session = session();
    assert!(!session.is_ready());
    session.receive(at(0), &PREAMBLE, &mut Vec::new());
    assert!(!session.is_ready(), "the preamble alone is not a handshake");
    let input = hello();
    let progress = session.receive(at(0), &input, &mut Vec::new());
    assert_eq!(progress.consumed, input.len());
    assert!(session.is_ready());
    session
}

/// One decoded answer.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    api_key: ApiKey,
    request_id: u32,
    code: ErrorCode,
    message: Option<String>,
}

/// Splits `out` into answers, checking each is a whole response that ends
/// its request.
fn answers(mut out: &[u8]) -> Vec<Answer> {
    let mut found = Vec::new();
    while !out.is_empty() {
        let Ok(Decoded::Frame(frame, len)) = frame::decode(out, u32::MAX) else {
            panic!("not a frame: {out:?}");
        };
        assert_eq!(frame.header.kind, Kind::Response);
        assert_eq!(frame.header.flags, Flags::END);
        assert_eq!(frame.header.deadline_ms, 0);
        let status = match Response::decode(frame.header.api_key, 0, frame.meta) {
            Ok(response) if response.status().is_ok() => response.status(),
            _ => ErrorResponse::decode(frame.meta).unwrap().status,
        };
        found.push(Answer {
            api_key: frame.header.api_key,
            request_id: frame.header.request_id.get(),
            code: status.code,
            message: status.message.map(str::to_owned),
        });
        out = &out[len..];
    }
    found
}

fn the_answer(out: &[u8]) -> Answer {
    let mut all = answers(out);
    assert_eq!(all.len(), 1, "{all:?}");
    all.remove(0)
}

fn response(out: &[u8]) -> Response<'_> {
    let Ok(Decoded::Frame(frame, _)) = frame::decode(out, u32::MAX) else {
        panic!("not a frame");
    };
    Response::decode(frame.header.api_key, frame.header.api_version, frame.meta).unwrap()
}

#[test]
fn a_handshake_then_pings_in_one_read() {
    let mut session = session();
    let input = concat(&[&PREAMBLE, &hello(), &ping(2, 7), &ping(3, 8)]);
    let mut out = Vec::new();
    let progress = session.receive(at(1), &input, &mut out);
    assert_eq!(
        progress,
        Progress {
            consumed: input.len(),
            step: Step::Read { needed: HEADER_LEN }
        }
    );
    let out = out.strip_prefix(&PREAMBLE).unwrap();
    let all = answers(out);
    assert_eq!(
        all.iter()
            .map(|a| (a.api_key, a.request_id, a.code))
            .collect::<Vec<_>>(),
        [
            (ApiKey::HELLO, 1, ErrorCode::NONE),
            (ApiKey::PING, 2, ErrorCode::NONE),
            (ApiKey::PING, 3, ErrorCode::NONE),
        ]
    );
}

#[test]
fn hello_announces_the_node_and_its_limits() {
    let mut session = session();
    let mut out = Vec::new();
    session.receive(at(0), &concat(&[&PREAMBLE, &hello()]), &mut out);
    let Response::Hello(hello) = response(&out[PREAMBLE_LEN..]) else {
        panic!("not a Hello response");
    };
    assert_eq!(hello.server_version, "1.2.3");
    assert_eq!(hello.shard_id, ShardId::new(2));
    assert_eq!(hello.apis.iter().collect::<Vec<_>>(), SERVED);
    assert_eq!(hello.max_frame_bytes, 64 * 1024);
    assert_eq!(hello.max_push_bytes, 1024 * 1024);
    assert_eq!(hello.max_in_flight, 256);
    assert_eq!(hello.idle_timeout_ms, 300_000);
    assert_eq!(hello.auth_mechanisms.len(), 0);
}

#[test]
fn ping_echoes_its_value() {
    let mut session = ready();
    let mut out = Vec::new();
    session.receive(at(1), &ping(9, 0xdead_beef), &mut out);
    let Response::Ping(pong) = response(&out) else {
        panic!("not a Ping response");
    };
    assert_eq!(pong.echo, 0xdead_beef);
}

#[test]
fn the_preamble_and_frames_may_arrive_a_byte_at_a_time() {
    let input = concat(&[&PREAMBLE, &hello(), &ping(2, 7)]);
    let mut session = session();
    let mut buffer = Vec::new();
    let mut out = Vec::new();
    for &byte in &input {
        buffer.push(byte);
        let progress = session.receive(at(0), &buffer, &mut out);
        buffer.drain(..progress.consumed);
        match progress.step {
            Step::Read { needed } => assert!(needed > buffer.len()),
            step => panic!("{step:?}"),
        }
    }
    assert_eq!(buffer, b"");
    assert_eq!(answers(&out[PREAMBLE_LEN..]).len(), 2);
}

#[test]
fn a_partial_preamble_waits_for_the_rest() {
    let mut session = session();
    let mut out = Vec::new();
    let progress = session.receive(at(0), b"DRS", &mut out);
    assert_eq!(
        progress,
        Progress {
            consumed: 0,
            step: Step::Read {
                needed: PREAMBLE_LEN
            }
        }
    );
    assert_eq!(out, b"");
}

#[test]
fn a_client_that_is_not_deras_is_closed_without_an_answer() {
    for input in [
        &b"GET / HTTP/1.1\r\n"[..],
        b"\x16\x03\x01",
        b"DRSP\x00\x00\x00\x01",
    ] {
        let mut session = session();
        let mut out = Vec::new();
        let progress = session.receive(at(0), input, &mut out);
        assert_eq!(progress.step, Step::Close, "{input:?}");
        assert_eq!(progress.consumed, 0);
        assert!(out.is_empty(), "{input:?}");
    }
}

#[test]
fn another_framing_version_gets_ours_then_a_close() {
    let mut session = session();
    let mut out = Vec::new();
    let input = concat(&[&preamble(FRAMING_VERSION + 1), &hello()]);
    let progress = session.receive(at(0), &input, &mut out);
    assert_eq!(progress.step, Step::Close);
    assert_eq!(out, PREAMBLE);
    // Closed for good.
    let again = session.receive(at(0), &input, &mut out);
    assert_eq!((again.consumed, again.step), (0, Step::Close));
    assert_eq!(out, PREAMBLE);
}

#[test]
fn any_request_before_hello_is_refused_and_closes() {
    for (input, api_key) in [
        (ping(4, 1), ApiKey::PING),
        (
            request(
                4,
                Flags::EMPTY,
                &MetadataRequest::new(List::new(&[]), 0, None),
            ),
            ApiKey::METADATA,
        ),
    ] {
        let mut session = session();
        let mut out = Vec::new();
        let progress = session.receive(at(0), &concat(&[&PREAMBLE, &input, &hello()]), &mut out);
        assert_eq!(progress.step, Step::Close);
        assert_eq!(progress.consumed, PREAMBLE_LEN + input.len());
        let answer = the_answer(&out[PREAMBLE_LEN..]);
        assert_eq!(
            (answer.api_key, answer.request_id, answer.code),
            (api_key, 4, ErrorCode::HANDSHAKE_REQUIRED)
        );
        assert!(answer.message.unwrap().starts_with("send Hello"));
    }
}

#[test]
fn a_cancel_before_hello_is_refused_and_closes() {
    let cancel = Header::cancel(ApiKey::PING, RequestId::new(5))
        .encode(0, 0)
        .unwrap();
    let mut session = session();
    let mut out = Vec::new();
    let progress = session.receive(at(0), &concat(&[&PREAMBLE, &cancel]), &mut out);
    assert_eq!(progress.step, Step::Close);
    assert_eq!(
        the_answer(&out[PREAMBLE_LEN..]).code,
        ErrorCode::HANDSHAKE_REQUIRED
    );
}

#[test]
fn a_no_reply_request_before_hello_closes_silently() {
    let mut session = session();
    let mut out = Vec::new();
    let input = concat(&[
        &PREAMBLE,
        &request(4, Flags::NO_REPLY, &PingRequest::new(1)),
    ]);
    assert_eq!(session.receive(at(0), &input, &mut out).step, Step::Close);
    assert_eq!(out, PREAMBLE);
}

#[test]
fn a_cancel_once_ready_is_ignored() {
    let cancel = Header::cancel(ApiKey::PING, RequestId::new(5))
        .encode(0, 0)
        .unwrap();
    let mut session = ready();
    let mut out = Vec::new();
    let input = concat(&[&cancel, &ping(6, 1)]);
    let progress = session.receive(at(1), &input, &mut out);
    assert_eq!(progress.consumed, input.len());
    assert_eq!(the_answer(&out).request_id, 6);
}

#[test]
fn an_api_the_node_does_not_serve_yet_is_refused_and_the_connection_stays() {
    // Authenticate is reserved until M5.
    let header = Header::new(
        Kind::Request,
        Flags::EMPTY,
        ApiKey::AUTHENTICATE,
        0,
        RequestId::new(7),
        0,
    );
    let authenticate = header.encode(0, 0).unwrap().to_vec();
    let mut session = ready();
    let mut out = Vec::new();
    let input = concat(&[&authenticate, &ping(8, 1)]);
    let progress = session.receive(at(1), &input, &mut out);
    assert_eq!(progress.step, Step::Read { needed: HEADER_LEN });
    let all = answers(&out);
    assert_eq!(
        (all[0].api_key, all[0].request_id, all[0].code),
        (ApiKey::AUTHENTICATE, 7, ErrorCode::UNSUPPORTED_API)
    );
    assert_eq!(
        all[0].message.as_deref(),
        Some("Authenticate (1) is not served by this node; Hello lists the APIs it serves")
    );
    assert_eq!((all[1].request_id, all[1].code), (8, ErrorCode::NONE));
}

#[test]
fn an_unknown_api_key_is_refused_and_the_connection_stays() {
    let header = Header::new(
        Kind::Request,
        Flags::EMPTY,
        ApiKey::new(999),
        0,
        RequestId::new(3),
        0,
    );
    let mut input = header.encode(1, 0).unwrap().to_vec();
    input.push(0);
    let mut session = ready();
    let mut out = Vec::new();
    session.receive(at(1), &input, &mut out);
    let answer = the_answer(&out);
    assert_eq!(
        (answer.api_key, answer.code),
        (ApiKey::new(999), ErrorCode::UNSUPPORTED_API)
    );
    assert!(session.is_ready());
}

#[test]
fn a_version_the_node_does_not_serve_is_refused_and_the_connection_stays() {
    let mut ping = ping(3, 1);
    ping[10] = 1;
    let mut session = ready();
    let mut out = Vec::new();
    let progress = session.receive(at(1), &ping, &mut out);
    assert_eq!(progress.step, Step::Read { needed: HEADER_LEN });
    let answer = the_answer(&out);
    assert_eq!(answer.code, ErrorCode::UNSUPPORTED_VERSION);
    assert_eq!(
        answer.message.as_deref(),
        Some("version 1 of Ping (2) is not served; this node serves 0 to 0")
    );
}

#[test]
fn a_malformed_message_is_answered_then_closes() {
    // A Ping whose u64 is cut short.
    let header = Header::new(
        Kind::Request,
        Flags::EMPTY,
        ApiKey::PING,
        0,
        RequestId::new(3),
        0,
    );
    let mut input = header.encode(2, 0).unwrap().to_vec();
    input.extend_from_slice(&[1, 2]);
    let mut session = ready();
    let mut out = Vec::new();
    let progress = session.receive(at(1), &concat(&[&input, &ping(4, 1)]), &mut out);
    assert_eq!(progress.step, Step::Close);
    let answer = the_answer(&out);
    assert_eq!(
        (answer.request_id, answer.code),
        (3, ErrorCode::MALFORMED_FRAME)
    );
    assert!(
        answer
            .message
            .unwrap()
            .ends_with("; the connection is closed")
    );
}

#[test]
fn a_response_or_push_from_a_client_closes() {
    for kind in [Kind::Response, Kind::Push] {
        let header = Header::new(kind, Flags::EMPTY, ApiKey::PING, 0, RequestId::new(3), 0);
        let mut input = header.encode(1, 0).unwrap().to_vec();
        input.push(0);
        let mut session = ready();
        let mut out = Vec::new();
        assert_eq!(session.receive(at(1), &input, &mut out).step, Step::Close);
        assert_eq!(the_answer(&out).code, ErrorCode::MALFORMED_FRAME);
    }
}

#[test]
fn a_frame_over_the_limit_is_refused_by_its_header_and_closes() {
    let header = Header::new(
        Kind::Request,
        Flags::EMPTY,
        ApiKey::PING,
        0,
        RequestId::new(77),
        0,
    );
    let mut input = header.encode(9, 0).unwrap().to_vec();
    input[0..4].copy_from_slice(&(LIMITS.max_frame_bytes + 1).to_le_bytes());
    let mut session = ready();
    let mut out = Vec::new();
    let progress = session.receive(at(1), &input, &mut out);
    assert_eq!(progress.step, Step::Close);
    let answer = the_answer(&out);
    assert_eq!(
        (answer.api_key, answer.request_id, answer.code),
        (ApiKey::PING, 77, ErrorCode::FRAME_TOO_LARGE)
    );

    // With the length alone, the refusal waits for the rest of the header,
    // so that it names the request.
    let mut session = ready();
    let mut out = Vec::new();
    let progress = session.receive(at(1), &input[..4], &mut out);
    assert_eq!(
        progress,
        Progress {
            consumed: 0,
            step: Step::Read { needed: HEADER_LEN }
        }
    );
    assert_eq!(out, b"");
    assert_eq!(session.receive(at(1), &input, &mut out).step, Step::Close);
    assert_eq!(the_answer(&out).request_id, 77);
}

#[test]
fn no_reply_on_a_request_that_may_not_set_it_runs_nothing() {
    let mut session = ready();
    let mut out = Vec::new();
    let input = concat(&[
        &request(4, Flags::NO_REPLY, &PingRequest::new(1)),
        &ping(5, 1),
    ]);
    let progress = session.receive(at(1), &input, &mut out);
    assert_eq!(progress.consumed, input.len());
    assert_eq!(the_answer(&out).request_id, 5);

    // Not even an error is sent.
    let mut ping = request(6, Flags::NO_REPLY, &PingRequest::new(1));
    ping[10] = 1;
    let mut out = Vec::new();
    session.receive(at(1), &ping, &mut out);
    assert_eq!(out, b"");
}

#[test]
fn a_request_with_batches_it_does_not_take_is_refused() {
    let mut input = Vec::new();
    frame::encode(
        &mut input,
        RequestId::new(4),
        Flags::EMPTY,
        0,
        &PingRequest::new(1),
        3,
    )
    .unwrap();
    input.extend_from_slice(b"abc");
    let mut session = ready();
    let mut out = Vec::new();
    session.receive(at(1), &input, &mut out);
    assert_eq!(the_answer(&out).code, ErrorCode::INVALID_REQUEST);
    assert!(session.is_ready());
}

#[test]
fn metadata_names_this_node_and_every_shard_port() {
    let mut session = ready();
    let mut out = Vec::new();
    let input = request(
        4,
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&[]), 0, None),
    );
    session.receive(at(1), &input, &mut out);
    let Response::Metadata(metadata) = response(&out) else {
        panic!("not a Metadata response");
    };
    let nodes: Vec<_> = metadata.nodes.iter().collect();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].host, "10.0.0.5");
    assert_eq!(nodes[0].port, 7400);
    assert_eq!(
        nodes[0].shard_ports.iter().collect::<Vec<_>>(),
        [7401, 7402, 7403]
    );
    assert_eq!(metadata.streams.len(), 0);
    assert_eq!(metadata.next_page_token, None);
}

#[test]
fn metadata_reports_each_named_stream_as_unknown() {
    let names = ["orders", "payments"];
    let mut session = ready();
    let mut out = Vec::new();
    let input = request(
        4,
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&names), 0, None),
    );
    session.receive(at(1), &input, &mut out);
    let Response::Metadata(metadata) = response(&out) else {
        panic!("not a Metadata response");
    };
    let streams: Vec<_> = metadata
        .streams
        .iter()
        .map(|s| (s.name, s.error_code))
        .collect();
    assert_eq!(
        streams,
        [
            ("orders", ErrorCode::UNKNOWN_STREAM),
            ("payments", ErrorCode::UNKNOWN_STREAM)
        ]
    );
}

#[test]
fn metadata_refuses_a_page_token_it_never_gave() {
    let mut session = ready();
    let mut out = Vec::new();
    let input = request(
        4,
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&[]), 0, Some(b"x")),
    );
    session.receive(at(1), &input, &mut out);
    assert_eq!(the_answer(&out).code, ErrorCode::INVALID_REQUEST);
}

#[test]
fn metadata_names_at_most_a_thousand_streams() {
    let names = vec!["s"; MAX_METADATA_STREAMS + 1];
    let at_limit = &names[..MAX_METADATA_STREAMS];
    let mut session = ready();
    let mut out = Vec::new();
    let input = request(
        4,
        Flags::EMPTY,
        &MetadataRequest::new(List::new(at_limit), 0, None),
    );
    session.receive(at(1), &input, &mut out);
    assert_eq!(the_answer(&out).code, ErrorCode::NONE);

    let mut out = Vec::new();
    let input = request(
        5,
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&names), 0, None),
    );
    session.receive(at(1), &input, &mut out);
    let answer = the_answer(&out);
    assert_eq!(answer.code, ErrorCode::INVALID_REQUEST);
    assert_eq!(
        answer.message.as_deref(),
        Some("the request names 1001 streams; name at most 1000, or none for all")
    );
}

#[test]
fn an_answer_over_the_message_limit_is_refused() {
    // Each name is short in the request and comes back with the rest of
    // its stream's fields, so a full request overflows the answer.
    let name = "n".repeat(1040);
    let names = vec![name.as_str(); MAX_METADATA_STREAMS];
    let node = Rc::new(Node {
        limits: Limits {
            max_frame_bytes: 4 * 1024 * 1024,
            ..LIMITS
        },
        ..(*node()).clone()
    });
    let mut session = Session::new(node, "h", at(0));
    session.receive(at(0), &concat(&[&PREAMBLE, &hello()]), &mut Vec::new());
    let mut out = Vec::new();
    let input = request(
        4,
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&names), 0, None),
    );
    session.receive(at(1), &input, &mut out);
    let answer = the_answer(&out);
    assert_eq!(
        (answer.request_id, answer.code),
        (4, ErrorCode::INVALID_REQUEST)
    );
}

#[test]
fn the_handshake_must_finish_in_time_then_idleness_counts_from_each_frame() {
    let mut session = session();
    assert_eq!(session.expires_at(), at(10));
    // The preamble does not move the handshake deadline.
    session.receive(at(3), &PREAMBLE, &mut Vec::new());
    assert_eq!(session.expires_at(), at(10));
    session.receive(at(4), &hello(), &mut Vec::new());
    assert_eq!(session.expires_at(), at(304));
    session.receive(at(50), &ping(2, 1), &mut Vec::new());
    assert_eq!(session.expires_at(), at(350));
    // Part of a frame is not activity.
    session.receive(at(60), &ping(3, 1)[..5], &mut Vec::new());
    assert_eq!(session.expires_at(), at(350));
}

#[test]
fn a_frame_refused_before_hello_does_not_extend_the_handshake() {
    let mut session = session();
    session.receive(at(0), &PREAMBLE, &mut Vec::new());
    let unknown = Header::new(
        Kind::Request,
        Flags::NO_REPLY,
        ApiKey::HELLO,
        0,
        RequestId::new(1),
        0,
    );
    let input = unknown.encode(0, 0).unwrap();
    session.receive(at(5), &input, &mut Vec::new());
    assert_eq!(session.expires_at(), at(10));
}

#[test]
fn output_past_the_high_water_mark_asks_for_a_flush() {
    let pings: Vec<u8> = (0..20_000).flat_map(|i| ping(i, 0)).collect();
    let mut session = ready();
    let mut out = Vec::new();
    let mut fed = &pings[..];
    let mut flushes = 0;
    let mut answered = 0;
    loop {
        let progress = session.receive(at(1), fed, &mut out);
        fed = &fed[progress.consumed..];
        match progress.step {
            Step::Flush => {
                answered += answers(&out).len();
                flushes += 1;
                // 256 KiB, as documented: well past a socket's first write,
                // well short of a memory problem.
                assert!(out.len() >= 256 * 1024, "{}", out.len());
                assert!(out.len() < OUTPUT_HIGH_WATER + 64);
                out.clear();
            }
            Step::Read { needed } => {
                assert_eq!(needed, HEADER_LEN);
                answered += answers(&out).len();
                break;
            }
            Step::Close => panic!("closed"),
        }
    }
    assert_eq!(fed, b"");
    assert_eq!(answered, 20_000);
    assert!(flushes >= 2, "{flushes}");
}

#[test]
fn a_drain_answers_every_whole_request_with_shutting_down() {
    let mut session = ready();
    let mut out = Vec::new();
    let input = concat(&[
        &ping(2, 1),
        &request(3, Flags::NO_REPLY, &PingRequest::new(1)),
        &Header::cancel(ApiKey::PING, RequestId::new(2))
            .encode(0, 0)
            .unwrap(),
        &ping(4, 1),
        &ping(5, 1)[..10],
    ]);
    session.drain(&input, &mut out);
    let all = answers(&out);
    assert_eq!(
        all.iter()
            .map(|a| (a.request_id, a.code))
            .collect::<Vec<_>>(),
        [(2, ErrorCode::SHUTTING_DOWN), (4, ErrorCode::SHUTTING_DOWN)]
    );
    assert_eq!(
        all[0].message.as_deref(),
        Some("the node is stopping; reconnect")
    );
    let progress = session.receive(at(1), &ping(6, 1), &mut out);
    assert_eq!((progress.consumed, progress.step), (0, Step::Close));
}

#[test]
fn a_drain_before_the_preamble_writes_nothing() {
    let mut session = session();
    let mut out = Vec::new();
    session.drain(&concat(&[&PREAMBLE, &hello()]), &mut out);
    assert_eq!(out, b"");
}

#[test]
fn a_drain_during_the_handshake_answers_requests_too() {
    let mut session = session();
    session.receive(at(0), &PREAMBLE, &mut Vec::new());
    let mut out = Vec::new();
    session.drain(&hello(), &mut out);
    assert_eq!(the_answer(&out).code, ErrorCode::SHUTTING_DOWN);
}

#[test]
fn the_fuzz_checks_hold_for_known_conversations() {
    let conversations: [&[u8]; 4] = [
        &[],
        &concat(&[&[2, 0], &ping(2, 1)[..]]),
        &concat(&[&[1, 3], &hello()[..], &ping(2, 1)[..], b"garbage"]),
        &concat(&[&[0, 9], &PREAMBLE[..], b"\xff\xff\xff\xff"]),
    ];
    for data in conversations {
        fuzzing::session(data);
    }
}

proptest! {
    #[test]
    fn arbitrary_bytes_keep_every_rule(data in proptest::collection::vec(any::<u8>(), 0..512)) {
        fuzzing::session(&data);
    }

    #[test]
    fn arbitrary_requests_after_a_handshake_keep_every_rule(
        frames in proptest::collection::vec(
            (any::<u16>(), 0u16..2, any::<u32>(), 0u8..4, proptest::collection::vec(any::<u8>(), 0..64)),
            0..8,
        ),
        cut in any::<u8>(),
    ) {
        let mut data = vec![2, cut];
        for (api_key, version, id, flags, meta) in frames {
            let header = Header::new(
                Kind::Request,
                Flags::EMPTY.with(if flags & 1 == 1 { Flags::NO_REPLY } else { Flags::EMPTY }),
                ApiKey::new(api_key % 16),
                version,
                RequestId::new(id),
                0,
            );
            data.extend_from_slice(&header.encode(meta.len(), 0).unwrap());
            data.extend_from_slice(&meta);
        }
        fuzzing::session(&data);
    }
}

#[test]
fn ids_keep_each_part_in_its_own_bits() {
    assert_eq!(subscription_id(0x1234, 0x56).0, 0x1234_0056);
    assert_eq!(
        subscription_id(1, 0x1_0002).0,
        0x1_0002,
        "the slot keeps 16 bits"
    );
    let call = CallRef {
        slot: 0x1AB,
        generation: 9,
        round: 0x1CD,
        part: 0x1EF,
    };
    assert_eq!(
        watch_id(ShardId::new(0x0102), 0x0304_0506, call),
        0x0102_0405_06AB_CDEF,
        "shard, the low 24 bits of the session, then 8 bits each of slot, round and part"
    );
}

#[test]
fn a_part_forwarded_alone_names_its_shard() {
    let here = ShardId::new(0);
    let (one, two) = (ShardId::new(1), ShardId::new(2));
    let mut forwarded = Forwarded::None;
    forwarded.note(here, here);
    assert_eq!(forwarded.hint(), None, "nothing went elsewhere");
    forwarded.note(one, here);
    forwarded.note(one, here);
    assert_eq!(forwarded.hint(), Some(one));
    forwarded.note(here, here);
    assert_eq!(forwarded.hint(), Some(one), "a local part changes nothing");
    forwarded.note(two, here);
    assert_eq!(forwarded.hint(), None, "parts went to two shards");
}

/// Batches of `lens` bytes each, with each length where a batch header
/// keeps it.
fn batches_of(lens: &[usize]) -> Vec<u8> {
    let mut data = Vec::new();
    for &len in lens {
        let mut batch = vec![0; len];
        batch[8..12].copy_from_slice(&u32::try_from(len).unwrap().to_le_bytes());
        data.extend_from_slice(&batch);
    }
    data
}

#[test]
fn whole_batches_are_kept_within_the_limit_and_the_first_always() {
    let data = batches_of(&[100, 50, 70]);
    let mut total = 0;
    assert_eq!(keep_within(&data, &mut total, 150), (150, 2));
    assert_eq!(total, 150, "exactly at the limit fits");
    let mut total = 0;
    assert_eq!(keep_within(&data, &mut total, 149), (100, 1));
    let mut total = 0;
    assert_eq!(
        keep_within(&data, &mut total, 10),
        (100, 1),
        "the first batch always goes"
    );
    let mut total = 120;
    assert_eq!(
        keep_within(&data, &mut total, 150),
        (0, 0),
        "another part's bytes count"
    );
    assert_eq!(total, 120);
    let mut total = 0;
    assert_eq!(keep_within(&data, &mut total, 1000), (220, 3));
    assert_eq!(total, 220);
    let mut cut = batches_of(&[100, 50]);
    cut.truncate(120);
    let mut total = 0;
    assert_eq!(
        keep_within(&cut, &mut total, 1000),
        (100, 1),
        "a cut batch is left out"
    );
    let mut empty = batches_of(&[100, 20]);
    empty[108..112].fill(0);
    let mut total = 0;
    assert_eq!(
        keep_within(&empty, &mut total, 1000),
        (100, 1),
        "a zero length stops"
    );
}
