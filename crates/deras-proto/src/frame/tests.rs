// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The preamble, frame headers, and splitting `data` into batches.

use proptest::prelude::*;

use super::*;
use crate::api::{
    CreditRequest, Credits, ErrorResponse, PingRequest, PingResponse, Status, SubscribePush,
};
use crate::{Offset, PartitionUid};

const MAX: u32 = DEFAULT_MAX_FRAME_BYTES;

fn header(kind: Kind, flags: Flags, deadline_ms: u32) -> Header {
    Header::new(
        kind,
        flags,
        ApiKey::PRODUCE,
        3,
        RequestId::new(0x0102_0304),
        deadline_ms,
    )
}

/// A whole frame: header, `meta`, and `data`.
fn frame(header: &Header, meta: &[u8], data: &[u8]) -> Vec<u8> {
    let mut out = header.encode(meta.len(), data.len()).unwrap().to_vec();
    out.extend_from_slice(meta);
    out.extend_from_slice(data);
    out
}

fn decoded(buf: &[u8]) -> (Frame<'_>, usize) {
    match decode(buf, MAX) {
        Ok(Decoded::Frame(frame, used)) => (frame, used),
        other => panic!("expected a frame, got {other:?}"),
    }
}

fn error(buf: &[u8]) -> DecodeError {
    match decode(buf, MAX) {
        Err(error) => error,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// A frame header with these raw fields.
#[expect(clippy::too_many_arguments, reason = "one argument per header field")]
fn raw(
    frame_len: u32,
    kind: u8,
    flags: u8,
    header_len: u16,
    api_key: u16,
    api_version: u16,
    request_id: u32,
    meta_len: u32,
    deadline_ms: u32,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&frame_len.to_le_bytes());
    out.push(kind);
    out.push(flags);
    out.extend_from_slice(&header_len.to_le_bytes());
    out.extend_from_slice(&api_key.to_le_bytes());
    out.extend_from_slice(&api_version.to_le_bytes());
    out.extend_from_slice(&request_id.to_le_bytes());
    out.extend_from_slice(&meta_len.to_le_bytes());
    out.extend_from_slice(&deadline_ms.to_le_bytes());
    out
}

#[test]
fn the_preamble_is_the_magic_then_the_version_and_three_zeros() {
    assert_eq!(PREAMBLE, *b"DRSP\0\0\0\0");
    assert_eq!(preamble(3), *b"DRSP\x03\0\0\0");
    assert_eq!(PREAMBLE.len(), PREAMBLE_LEN);
}

#[test]
fn a_preamble_reports_the_peers_version() {
    assert_eq!(read_preamble(&preamble(0)), Ok(Preamble::Version(0)));
    assert_eq!(read_preamble(&preamble(9)), Ok(Preamble::Version(9)));
    // Frames may follow the preamble in the same read.
    assert_eq!(
        read_preamble(b"DRSP\x01\0\0\0\x18\0"),
        Ok(Preamble::Version(1))
    );
}

#[test]
fn a_partial_preamble_asks_for_the_rest() {
    for len in 0..PREAMBLE_LEN {
        assert_eq!(
            read_preamble(&PREAMBLE[..len]),
            Ok(Preamble::Incomplete {
                needed: PREAMBLE_LEN
            }),
            "{len} bytes"
        );
    }
}

#[test]
fn a_wrong_magic_byte_fails_at_once() {
    for at in 0..MAGIC.len() {
        let mut bad = PREAMBLE;
        bad[at] ^= 0x20;
        assert_eq!(
            read_preamble(&bad[..=at]),
            Err(PreambleError::NotDeras),
            "byte {at}"
        );
        assert_eq!(
            read_preamble(&bad),
            Err(PreambleError::NotDeras),
            "byte {at}"
        );
    }
    assert_eq!(read_preamble(b"\x16\x03\x01"), Err(PreambleError::NotDeras));
}

#[test]
fn reserved_preamble_bytes_must_be_zero() {
    for at in 5..PREAMBLE_LEN {
        let mut bad = PREAMBLE;
        bad[at] = 1;
        assert_eq!(
            read_preamble(&bad),
            Err(PreambleError::ReservedNotZero),
            "byte {at}"
        );
    }
}

#[test]
fn a_header_is_laid_out_as_adr_0007_says() {
    let header = Header::new(
        Kind::Request,
        Flags::NO_REPLY,
        ApiKey::FETCH,
        0x0a0b,
        RequestId::new(0x0c0d_0e0f),
        0x1122_3344,
    );
    let bytes = header.encode(5, 0x0100).unwrap();
    assert_eq!(
        bytes,
        [
            0x1d, 0x01, 0, 0, // frame_len 24 + 5 + 256
            1, // kind
            1, // flags
            24, 0, // header_len
            9, 0, // api_key
            0x0b, 0x0a, // api_version
            0x0f, 0x0e, 0x0d, 0x0c, // request_id
            5, 0, 0, 0, // meta_len
            0x44, 0x33, 0x22, 0x11, // deadline_ms
        ]
    );
}

#[test]
fn a_frame_decodes_to_its_sections() {
    let header = header(Kind::Response, Flags::END, 0);
    let wire = frame(&header, b"meta", b"data!");
    let (frame, used) = decoded(&wire);
    assert_eq!(used, wire.len());
    assert_eq!(frame.header, header);
    assert_eq!(frame.meta, b"meta");
    assert_eq!(frame.data, b"data!");
}

#[test]
fn decoding_uses_one_frame_and_leaves_the_next() {
    let first = frame(&header(Kind::Push, Flags::EMPTY, 0), b"m", b"");
    let second = frame(&header(Kind::Request, Flags::EMPTY, 7), b"", b"");
    let wire = [first.as_slice(), &second].concat();
    let (frame, used) = decoded(&wire);
    assert_eq!(used, first.len());
    assert_eq!(frame.meta, b"m");
    let (frame, used) = decoded(&wire[used..]);
    assert_eq!(used, second.len());
    assert_eq!(frame.header.deadline_ms, 7);
}

#[test]
fn a_short_buffer_asks_for_the_header_then_the_frame() {
    let wire = frame(&header(Kind::Request, Flags::EMPTY, 0), b"abc", b"de");
    for len in 0..HEADER_LEN {
        assert_eq!(
            decode(&wire[..len], MAX),
            Ok(Decoded::Incomplete { needed: HEADER_LEN })
        );
    }
    for len in HEADER_LEN..wire.len() {
        assert_eq!(
            decode(&wire[..len], MAX),
            Ok(Decoded::Incomplete { needed: wire.len() })
        );
    }
}

#[test]
fn an_empty_frame_is_just_a_header() {
    let wire = frame(&Header::cancel(ApiKey::FETCH, RequestId::new(4)), b"", b"");
    assert_eq!(wire.len(), HEADER_LEN);
    let (frame, used) = decoded(&wire);
    assert_eq!(used, HEADER_LEN);
    assert_eq!(frame.header.kind, Kind::Cancel);
    assert_eq!(frame.header.api_key, ApiKey::FETCH);
    assert_eq!(frame.header.api_version, 0);
    assert_eq!((frame.meta, frame.data), (&b""[..], &b""[..]));
}

#[test]
fn a_cancel_frame_carries_only_its_header() {
    let cancel = Header::cancel(ApiKey::FETCH, RequestId::new(4));
    for (meta_len, data_len) in [(1, 0), (0, 1), (2, 3)] {
        assert_eq!(
            cancel.encode(meta_len, data_len),
            Err(EncodeError::Header(HeaderError::BodyOnCancel))
        );
    }
    // A body of meta or of data is refused alike.
    for (frame_len, meta_len) in [(25, 1), (25, 0)] {
        let mut wire = raw(frame_len, 4, 0, 24, 9, 0, 4, meta_len, 0);
        wire.push(0);
        assert_eq!(error(&wire), DecodeError::Header(HeaderError::BodyOnCancel));
        assert_eq!(error(&wire).code(), ErrorCode::MALFORMED_FRAME);
    }
    // A longer header is not a body.
    let mut wire = raw(32, 4, 0, 32, 9, 0, 4, 0, 0);
    wire.extend_from_slice(&[0; 8]);
    let (frame, used) = decoded(&wire);
    assert_eq!((frame.header.kind, used), (Kind::Cancel, 32));
}

#[test]
fn a_frame_over_the_limit_fails_from_its_first_four_bytes() {
    let wire = raw(MAX + 1, 1, 0, 24, 0, 0, 0, 0, 0);
    let expected = DecodeError::FrameTooLarge {
        frame_len: MAX + 1,
        max: MAX,
    };
    assert_eq!(decode(&wire[..4], MAX), Err(expected));
    assert_eq!(
        decode(&wire[..3], MAX),
        Ok(Decoded::Incomplete { needed: HEADER_LEN })
    );
    assert_eq!(decode(&wire, MAX), Err(expected));
    assert_eq!(expected.code(), ErrorCode::FRAME_TOO_LARGE);
}

#[test]
fn the_limit_itself_is_allowed() {
    let wire = raw(100, 1, 0, 24, 0, 0, 0, 0, 0);
    assert_eq!(decode(&wire, 100), Ok(Decoded::Incomplete { needed: 100 }));
    assert_eq!(
        decode(&wire, 99),
        Err(DecodeError::FrameTooLarge {
            frame_len: 100,
            max: 99
        })
    );
}

#[test]
fn a_frame_shorter_than_its_header_fails_early() {
    let wire = raw(23, 1, 0, 24, 0, 0, 0, 0, 0);
    let expected = DecodeError::FrameTooShort {
        frame_len: 23,
        header_len: 24,
    };
    assert_eq!(decode(&wire[..4], MAX), Err(expected));
    assert_eq!(decode(&wire, MAX), Err(expected));
    assert_eq!(expected.code(), ErrorCode::MALFORMED_FRAME);
    // The header's own length counts once it is known.
    let wire = raw(30, 1, 0, 32, 0, 0, 0, 0, 0);
    assert_eq!(
        decode(&wire, MAX),
        Err(DecodeError::FrameTooShort {
            frame_len: 30,
            header_len: 32
        })
    );
}

#[test]
fn a_header_shorter_than_version_0s_fails() {
    for header_len in [0, 1, 23] {
        let wire = raw(24, 1, 0, header_len, 0, 0, 0, 0, 0);
        assert_eq!(error(&wire), DecodeError::HeaderTooShort { header_len });
    }
}

#[test]
fn a_longer_header_is_skipped_for_later_framing_versions() {
    let mut wire = raw(24 + 8 + 2 + 1, 1, 0, 32, 2, 0, 5, 2, 0);
    wire.extend_from_slice(&[0xee; 8]);
    wire.extend_from_slice(b"mmd");
    let (frame, used) = decoded(&wire);
    assert_eq!(used, wire.len());
    assert_eq!(frame.meta, b"mm");
    assert_eq!(frame.data, b"d");
}

#[test]
fn meta_over_one_mebibyte_fails() {
    let wire = raw(MAX, 1, 0, 24, 0, 0, 0, MAX_META_LEN + 1, 0);
    let expected = DecodeError::MetaTooLarge {
        meta_len: MAX_META_LEN + 1,
    };
    assert_eq!(error(&wire), expected);
    assert_eq!(expected.code(), ErrorCode::FRAME_TOO_LARGE);
    let wire = raw(MAX, 1, 0, 24, 0, 0, 0, MAX_META_LEN, 0);
    assert_eq!(
        decode(&wire, MAX),
        Ok(Decoded::Incomplete {
            needed: to_usize(MAX)
        })
    );
}

#[test]
fn meta_past_the_end_of_the_frame_fails() {
    let wire = raw(30, 1, 0, 24, 0, 0, 0, 7, 0);
    assert_eq!(
        error(&wire),
        DecodeError::MetaPastEnd {
            meta_len: 7,
            frame_len: 30
        }
    );
    let mut wire = raw(30, 1, 0, 24, 0, 0, 0, 6, 0);
    wire.extend_from_slice(b"123456");
    let (frame, _) = decoded(&wire);
    assert_eq!(frame.meta, b"123456");
    assert_eq!(frame.data, b"");
}

#[test]
fn an_unknown_kind_fails() {
    for kind in [0, 5, 0xff] {
        let wire = raw(24, kind, 0, 24, 0, 0, 0, 0, 0);
        assert_eq!(error(&wire), DecodeError::UnknownKind { kind });
    }
}

#[test]
fn kinds_round_trip_through_their_bytes() {
    for (kind, byte) in [
        (Kind::Request, 1),
        (Kind::Response, 2),
        (Kind::Push, 3),
        (Kind::Cancel, 4),
    ] {
        assert_eq!(kind.to_u8(), byte);
        assert_eq!(Kind::from_u8(byte), Some(kind));
    }
}

#[test]
fn flags_combine_and_test() {
    let both = Flags::NO_REPLY.with(Flags::END);
    assert_eq!(both.bits(), 0b11);
    // Adding a flag that is already set keeps it set.
    assert_eq!(both.with(Flags::END), both);
    assert!(both.contains(Flags::NO_REPLY) && both.contains(Flags::END));
    assert!(!Flags::END.contains(Flags::NO_REPLY));
    assert!(Flags::EMPTY.contains(Flags::EMPTY));
    assert_eq!(Flags::EMPTY.bits(), 0);
}

#[test]
fn header_rules_hold_when_decoding_and_encoding() {
    let cases = [
        (
            Kind::Request,
            0b100,
            0,
            Some(HeaderError::UnknownFlags { flags: 0b100 }),
        ),
        (
            Kind::Request,
            0x80,
            0,
            Some(HeaderError::UnknownFlags { flags: 0x80 }),
        ),
        (Kind::Request, 0b01, 0, None),
        (Kind::Request, 0b10, 0, Some(HeaderError::EndOnNonResponse)),
        (Kind::Request, 0, 1, None),
        (Kind::Response, 0b10, 0, None),
        (
            Kind::Response,
            0b01,
            0,
            Some(HeaderError::NoReplyOnNonRequest),
        ),
        (
            Kind::Response,
            0,
            1,
            Some(HeaderError::DeadlineOnNonRequest),
        ),
        (Kind::Push, 0b10, 0, Some(HeaderError::EndOnNonResponse)),
        (Kind::Push, 0b01, 0, Some(HeaderError::NoReplyOnNonRequest)),
        (Kind::Push, 0, 9, Some(HeaderError::DeadlineOnNonRequest)),
        (Kind::Cancel, 0b10, 0, Some(HeaderError::EndOnNonResponse)),
        (Kind::Cancel, 0, 9, Some(HeaderError::DeadlineOnNonRequest)),
        (Kind::Cancel, 0, 0, None),
    ];
    for (kind, flags, deadline_ms, expected) in cases {
        let wire = raw(24, kind.to_u8(), flags, 24, 0, 0, 0, 0, deadline_ms);
        let header = Header::new(
            kind,
            Flags(flags),
            ApiKey::HELLO,
            0,
            RequestId::new(0),
            deadline_ms,
        );
        match expected {
            None => {
                assert_eq!(decoded(&wire).0.header, header);
                assert_eq!(header.encode(0, 0).map(|bytes| bytes.to_vec()), Ok(wire));
            }
            Some(rule) => {
                assert_eq!(
                    decode(&wire, MAX),
                    Err(DecodeError::Header(rule)),
                    "{kind:?} {flags:#b}"
                );
                assert_eq!(header.encode(0, 0), Err(EncodeError::Header(rule)));
                assert_eq!(DecodeError::Header(rule).code(), ErrorCode::MALFORMED_FRAME);
            }
        }
    }
}

#[test]
fn encoding_refuses_meta_over_its_limit() {
    let header = header(Kind::Request, Flags::EMPTY, 0);
    let len = to_usize(MAX_META_LEN);
    assert!(header.encode(len, 0).is_ok());
    assert_eq!(
        header.encode(len + 1, 0),
        Err(EncodeError::MetaTooLarge { len: len + 1 })
    );
}

#[test]
fn encoding_refuses_a_frame_that_does_not_fit_frame_len() {
    let header = header(Kind::Request, Flags::EMPTY, 0);
    let fits = to_usize(u32::MAX) - HEADER_LEN - 10;
    assert!(header.encode(10, fits).is_ok());
    assert_eq!(
        header.encode(10, fits + 1),
        Err(EncodeError::FrameTooLarge {
            meta_len: 10,
            data_len: fits + 1
        })
    );
    assert_eq!(
        header.encode(0, usize::MAX),
        Err(EncodeError::FrameTooLarge {
            meta_len: 0,
            data_len: usize::MAX
        })
    );
}

#[test]
fn a_message_frame_takes_its_kind_and_api_from_the_message() {
    let mut out = b"before".to_vec();
    let push = SubscribePush::new(PartitionUid::new(5), 2, Offset::new(90));
    encode(&mut out, RequestId::new(11), Flags::EMPTY, 0, &push, 300).unwrap();
    let mut meta = Vec::new();
    Message::encode(&push, &mut meta);
    let wire = &out[b"before".len()..];
    assert_eq!(wire.len(), HEADER_LEN + meta.len());
    // `data` is sent after, so the frame is incomplete until it arrives.
    assert_eq!(
        decode(wire, MAX),
        Ok(Decoded::Incomplete {
            needed: wire.len() + 300
        })
    );
    let mut whole = wire.to_vec();
    whole.extend_from_slice(&[0; 300]);
    let (frame, _) = decoded(&whole);
    assert_eq!(frame.header.kind, Kind::Push);
    assert_eq!(frame.header.api_key, ApiKey::SUBSCRIBE);
    assert_eq!(frame.header.api_version, 0);
    assert_eq!(frame.header.request_id, RequestId::new(11));
    assert_eq!(frame.meta, meta.as_slice());
    assert_eq!(frame.data.len(), 300);
}

#[test]
fn a_frame_that_cannot_be_encoded_leaves_the_output_as_it_was() {
    let mut out = b"kept".to_vec();
    let response = PingResponse::new(Status::OK, 1);
    let error = encode(
        &mut out,
        RequestId::new(1),
        Flags::NO_REPLY,
        0,
        &response,
        0,
    );
    assert_eq!(
        error,
        Err(EncodeError::Header(HeaderError::NoReplyOnNonRequest))
    );
    assert_eq!(out, b"kept");
    let error = encode(
        &mut out,
        RequestId::new(1),
        Flags::EMPTY,
        0,
        &response,
        usize::MAX,
    );
    assert!(matches!(error, Err(EncodeError::FrameTooLarge { .. })));
    assert_eq!(out, b"kept");
}

#[test]
fn an_error_frame_ends_the_request_it_answers() {
    let mut out = vec![9];
    let status = Status::error(ErrorCode::UNSUPPORTED_API, "api 99 is not served");
    encode_error(
        &mut out,
        ApiKey::new(99),
        4,
        RequestId::new(7),
        &ErrorResponse::new(status),
    )
    .unwrap();
    let (frame, used) = decoded(&out[1..]);
    assert_eq!(used, out.len() - 1);
    assert_eq!(
        frame.header,
        Header::new(
            Kind::Response,
            Flags::END,
            ApiKey::new(99),
            4,
            RequestId::new(7),
            0
        )
    );
    assert_eq!(ErrorResponse::decode(frame.meta).unwrap().status, status);
    assert_eq!(frame.data, b"");
}

#[test]
fn an_error_frame_over_the_limit_leaves_the_output_as_it_was() {
    let message = "x".repeat(usize::try_from(MAX_META_LEN).unwrap());
    let status = Status::error(ErrorCode::INVALID_REQUEST, &message);
    let mut out = vec![1, 2, 3];
    let error = encode_error(
        &mut out,
        ApiKey::PING,
        0,
        RequestId::new(1),
        &ErrorResponse::new(status),
    )
    .unwrap_err();
    assert!(
        matches!(error, EncodeError::MetaTooLarge { .. }),
        "{error:?}"
    );
    assert_eq!(out, [1, 2, 3]);
}

#[test]
fn a_credit_may_ask_for_no_reply() {
    let mut out = Vec::new();
    let credit = CreditRequest::new(RequestId::new(3), Credits::new(10, 1 << 20));
    encode(&mut out, RequestId::new(4), Flags::NO_REPLY, 0, &credit, 0).unwrap();
    let (frame, _) = decoded(&out);
    assert!(frame.header.flags.contains(Flags::NO_REPLY));
    assert_eq!(frame.header.api_key, ApiKey::CREDIT);
}

#[test]
fn request_ids_print_with_an_r() {
    assert_eq!(RequestId::new(17).to_string(), "r17");
    assert_eq!(RequestId::new(17).get(), 17);
}

#[test]
fn errors_say_what_is_wrong() {
    assert_eq!(
        DecodeError::FrameTooLarge {
            frame_len: 9,
            max: 8
        }
        .to_string(),
        "frame length 9 is over the limit of 8 bytes"
    );
    assert_eq!(
        DecodeError::Header(HeaderError::UnknownFlags { flags: 4 }).to_string(),
        "frame flags 0x04 set bits that framing version 0 does not define"
    );
    assert_eq!(
        PreambleError::NotDeras.to_string(),
        "the peer did not start with the native protocol magic DRSP; check the port"
    );
}

/// A fake batch of `len` bytes: only `batch_len` matters to [`Batches`].
fn batch(len: usize, fill: u8) -> Vec<u8> {
    let mut out = vec![fill; len];
    out[8..12].copy_from_slice(&u32::try_from(len).unwrap().to_le_bytes());
    out
}

#[test]
fn data_splits_into_batches_by_their_lengths() {
    let first = batch(batch::MIN_BATCH_LEN, 1);
    let second = batch(200, 2);
    let data = [first.as_slice(), &second].concat();
    let batches: Vec<_> = Batches::new(&data).collect();
    assert_eq!(batches, [Ok(first.as_slice()), Ok(second.as_slice())]);
    assert_eq!(Batches::new(&[]).next(), None);
}

#[test]
fn a_frame_lists_its_batches() {
    let one = batch(120, 7);
    let wire = frame(&header(Kind::Request, Flags::EMPTY, 0), b"m", &one);
    let (frame, _) = decoded(&wire);
    assert_eq!(frame.batches().collect::<Vec<_>>(), [Ok(one.as_slice())]);
}

#[test]
fn a_batch_longer_than_what_is_left_ends_the_batches() {
    let first = batch(110, 1);
    let mut cut = batch(150, 2);
    cut.truncate(149);
    let data = [first.as_slice(), &cut].concat();
    let mut batches = Batches::new(&data);
    assert_eq!(batches.next(), Some(Ok(first.as_slice())));
    let expected = BatchesError {
        at: 110,
        batch_len: 150,
        left: 149,
    };
    assert_eq!(batches.next(), Some(Err(expected)));
    assert_eq!(batches.next(), None);
    assert_eq!(expected.code(), ErrorCode::INVALID_BATCH);
    assert_eq!(
        expected.to_string(),
        "the batch at byte 110 of the frame's data has length 150; a batch takes 104 bytes or more and 149 bytes are left"
    );
}

#[test]
fn a_batch_shorter_than_the_smallest_batch_fails() {
    let short = batch(batch::MIN_BATCH_LEN - 1, 0);
    assert_eq!(
        Batches::new(&short).next(),
        Some(Err(BatchesError {
            at: 0,
            batch_len: 103,
            left: 103
        }))
    );
    // A header cut before `batch_len` ends reads as length 0.
    assert_eq!(
        Batches::new(&[0; 11]).collect::<Vec<_>>(),
        [Err(BatchesError {
            at: 0,
            batch_len: 0,
            left: 11
        })]
    );
    let exact = batch(batch::MIN_BATCH_LEN, 0);
    assert_eq!(Batches::new(&exact).next(), Some(Ok(exact.as_slice())));
}

#[test]
fn a_ping_frame_is_its_header_echo_and_no_tags() {
    let mut out = Vec::new();
    encode(
        &mut out,
        RequestId::new(1),
        Flags::EMPTY,
        0,
        &PingRequest::new(5),
        0,
    )
    .unwrap();
    assert_eq!(out.len(), HEADER_LEN + 8 + 1);
    assert_eq!(&out[HEADER_LEN..], &[5, 0, 0, 0, 0, 0, 0, 0, 0]);
}

fn kind() -> impl Strategy<Value = Kind> {
    prop_oneof![
        Just(Kind::Request),
        Just(Kind::Response),
        Just(Kind::Push),
        Just(Kind::Cancel)
    ]
}

/// A header that follows every rule for its kind.
fn valid_header() -> impl Strategy<Value = Header> {
    (
        kind(),
        any::<bool>(),
        any::<u16>(),
        any::<u16>(),
        any::<u32>(),
        any::<u32>(),
    )
        .prop_map(
            |(kind, flag, api_key, api_version, request_id, deadline_ms)| {
                let (flags, deadline_ms) = match kind {
                    Kind::Request => (
                        if flag { Flags::NO_REPLY } else { Flags::EMPTY },
                        deadline_ms,
                    ),
                    Kind::Response => (if flag { Flags::END } else { Flags::EMPTY }, 0),
                    Kind::Push | Kind::Cancel => (Flags::EMPTY, 0),
                };
                Header::new(
                    kind,
                    flags,
                    ApiKey::new(api_key),
                    api_version,
                    RequestId::new(request_id),
                    deadline_ms,
                )
            },
        )
}

proptest! {
    #[test]
    fn frames_round_trip(
        header in valid_header(),
        meta in proptest::collection::vec(any::<u8>(), 0..64),
        data in proptest::collection::vec(any::<u8>(), 0..64),
        trailing in proptest::collection::vec(any::<u8>(), 0..8),
    ) {
        let (meta, data) = if header.kind == Kind::Cancel { (Vec::new(), Vec::new()) } else { (meta, data) };
        let wire = frame(&header, &meta, &data);
        let mut buf = wire.clone();
        buf.extend_from_slice(&trailing);
        let Ok(Decoded::Frame(frame, used)) = decode(&buf, MAX) else {
            panic!("did not decode");
        };
        prop_assert_eq!(used, wire.len());
        prop_assert_eq!(frame.header, header);
        prop_assert_eq!(frame.meta, meta.as_slice());
        prop_assert_eq!(frame.data, data.as_slice());
        // A decoded header encodes to the same bytes.
        prop_assert_eq!(&header.encode(meta.len(), data.len()).unwrap()[..], &wire[..HEADER_LEN]);
    }

    #[test]
    fn decoding_any_bytes_never_panics_and_never_overruns(
        bytes in proptest::collection::vec(any::<u8>(), 0..96),
        max in prop_oneof![Just(MAX), 0..200u32],
    ) {
        match decode(&bytes, max) {
            Ok(Decoded::Frame(frame, used)) => {
                prop_assert!(used <= bytes.len());
                prop_assert!(used <= to_usize(max));
                prop_assert!(frame.meta.len() + frame.data.len() + HEADER_LEN <= used);
            }
            Ok(Decoded::Incomplete { needed }) => {
                prop_assert!(needed > bytes.len());
                prop_assert!(needed <= to_usize(max).max(HEADER_LEN));
            }
            Err(_) => {}
        }
    }

    #[test]
    fn batches_cover_the_data_or_report_where_they_stop(
        lens in proptest::collection::vec(0usize..300, 0..5),
        cut in 0usize..3,
    ) {
        let mut data = Vec::new();
        for len in &lens {
            let mut b = vec![0; (*len).max(12)];
            b[8..12].copy_from_slice(&u32::try_from(*len).unwrap().to_le_bytes());
            b.truncate(*len);
            data.extend_from_slice(&b);
        }
        data.truncate(data.len().saturating_sub(cut));
        let mut covered = 0;
        for item in Batches::new(&data) {
            match item {
                Ok(batch) => {
                    prop_assert!(batch.len() >= batch::MIN_BATCH_LEN);
                    covered += batch.len();
                }
                Err(error) => {
                    prop_assert_eq!(error.at, covered);
                    prop_assert_eq!(error.left, data.len() - covered);
                    covered = data.len();
                }
            }
        }
        prop_assert_eq!(covered, data.len());
    }
}
