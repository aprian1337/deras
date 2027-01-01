// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The M1 messages: layouts, round trips, and every way a message can be
//! malformed.

use core::fmt::Debug;

use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;

use super::*;
use crate::frame::RequestId;
use crate::{ClusterId, NodeId, Offset, PartitionUid, RequestToken, StreamUid};

/// Encodes `message`, then checks that it decodes to itself by its type and
/// by its API key, that both re-encode to the same bytes, and that the bytes
/// cut short or with one more byte do not decode.
pub(super) fn round_trip<'a, M>(message: M, meta: &'a mut Vec<u8>) -> M
where
    M: Message<'a> + PartialEq + Debug,
{
    message.encode(meta);
    let meta: &'a [u8] = meta;
    let decoded = M::decode(meta).unwrap();
    assert_eq!(decoded, message);
    let mut again = Vec::new();
    decoded.encode(&mut again);
    assert_eq!(again, meta);

    let mut via_key = Vec::new();
    match M::KIND {
        Kind::Request => Request::decode(M::API_KEY, M::API_VERSION, meta)
            .unwrap()
            .encode(&mut via_key),
        Kind::Response => Response::decode(M::API_KEY, M::API_VERSION, meta)
            .unwrap()
            .encode(&mut via_key),
        Kind::Push => Push::decode(M::API_KEY, M::API_VERSION, meta)
            .unwrap()
            .encode(&mut via_key),
        Kind::Cancel => unreachable!("no message travels in a cancel frame"),
    }
    assert_eq!(via_key, meta);

    // Every strict prefix fails. Under Miri, which runs these tests to check
    // for undefined behaviour rather than for coverage, a sample of them.
    let step = if cfg!(miri) { meta.len() / 8 + 1 } else { 1 };
    for len in (0..meta.len())
        .step_by(step)
        .chain(meta.len().checked_sub(1))
    {
        assert!(
            decode_any::<M>(&meta[..len]).is_err(),
            "{} of {} bytes decoded",
            len,
            meta.len()
        );
    }
    let mut longer = meta.to_vec();
    longer.push(0);
    assert_eq!(
        decode_any::<M>(&longer),
        Err(MessageError::malformed("message", Problem::TrailingBytes))
    );
    decoded
}

/// Decodes `meta` as the API and kind of `M`, by the API key.
fn decode_any<'a, M: Message<'a>>(meta: &[u8]) -> Result<(), MessageError> {
    match M::KIND {
        Kind::Request => Request::decode(M::API_KEY, M::API_VERSION, meta).map(|_| ()),
        Kind::Response => Response::decode(M::API_KEY, M::API_VERSION, meta).map(|_| ()),
        Kind::Push => Push::decode(M::API_KEY, M::API_VERSION, meta).map(|_| ()),
        Kind::Cancel => unreachable!("no message travels in a cancel frame"),
    }
}

/// The bytes of a message.
pub(super) fn encoded<'a, M: Message<'a>>(message: &M) -> Vec<u8> {
    let mut out = Vec::new();
    message.encode(&mut out);
    out
}

fn strs(owned: &[String]) -> Vec<&str> {
    owned.iter().map(String::as_str).collect()
}

#[test]
fn a_ping_request_is_its_echo_then_no_tags() {
    let ping = PingRequest::new(0x0102_0304_0506_0708);
    assert_eq!(encoded(&ping), [8, 7, 6, 5, 4, 3, 2, 1, 0]);
    assert_eq!(PingRequest::API_KEY, ApiKey::PING);
    assert_eq!(PingRequest::KIND, Kind::Request);
    assert_eq!(PingResponse::KIND, Kind::Response);
    assert_eq!(SubscribePush::KIND, Kind::Push);
}

#[test]
fn a_status_is_its_code_and_message_then_its_tags() {
    let ok = PingResponse::new(Status::OK, 1);
    assert_eq!(encoded(&ok), [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0]);

    let throttled = PingResponse::new(
        Status::error(ErrorCode::SERVER_BUSY, "hi")
            .with_retry_after_ms(300)
            .with_shard_hint(ShardId::new(0x0102)),
        1,
    );
    let code = ErrorCode::SERVER_BUSY.get().to_le_bytes();
    assert_eq!(
        encoded(&throttled),
        [
            code[0], code[1], // code
            1, 2, b'h', b'i', // message
            1, 0, 0, 0, 0, 0, 0, 0, // echo
            2, // two tags
            0, 2, 0xac, 0x02, // retry_after_ms = 300
            1, 2, 0x02, 0x01, // shard_hint = 0x0102
        ]
    );
    let mut meta = Vec::new();
    round_trip(throttled, &mut meta);
}

#[test]
fn a_hello_request_is_laid_out_in_field_order() {
    let apis = [ApiVersions::new(ApiKey::PRODUCE, 0, 2)];
    let hello = HelloRequest::new("rs", "1", "", "app", List::new(&apis));
    assert_eq!(
        encoded(&hello),
        [
            2, b'r', b's', // client_software_name
            1, b'1', // client_software_version
            0,    // client_id
            3, b'a', b'p', b'p', // app_name
            1, 8, 0, 0, 0, 2, 0, // apis
            0, // no tags
        ]
    );
}

#[test]
fn ids_and_optional_values_are_laid_out_as_adr_0007_says() {
    let request = InitProducerIdRequest::new(
        Some("p"),
        Some(ProducerIdentity::new(
            ProducerId::new(5).unwrap(),
            ProducerEpoch::new(1).unwrap(),
        )),
    );
    assert_eq!(
        encoded(&request),
        [1, 1, b'p', 1, 5, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0]
    );
    assert_eq!(encoded(&InitProducerIdRequest::new(None, None)), [0, 0, 0]);

    let delete = DeleteStreamRequest::new(
        StreamUid::new(0x0f0e_0d0c_0b0a_0908_0706_0504_0302_0100),
        2,
        RequestToken::new(u128::MAX),
    );
    let mut expected: Vec<u8> = (0..16).collect();
    expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
    expected.extend_from_slice(&[0xff; 16]);
    expected.push(0);
    assert_eq!(encoded(&delete), expected);
}

#[test]
fn positions_and_stream_refs_carry_their_payload_after_the_variant() {
    let fetch = |position| {
        let partitions = [FetchPartition::new(PartitionUid::new(0), position, 9)];
        let request = FetchRequest::new(0, 0, 0, None, List::new(&partitions));
        let bytes = encoded(&request);
        // max_bytes, max_wait_ms, min_bytes, filter, count, uid; then
        // partition_max_bytes and the tag count.
        bytes[12 + 1 + 1 + 16..bytes.len() - 5].to_vec()
    };
    assert_eq!(
        fetch(Position::Offset(Offset::new(7))),
        [0, 7, 0, 0, 0, 0, 0, 0, 0]
    );
    assert_eq!(
        fetch(Position::Timestamp(-1)),
        [1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]
    );
    assert_eq!(fetch(Position::Earliest), [2]);
    assert_eq!(fetch(Position::Latest), [3]);

    let by_name = DescribeStreamRequest::new(StreamRef::Name("s"));
    assert_eq!(encoded(&by_name), [1, 1, b's', 0]);
    let by_uid = DescribeStreamRequest::new(StreamRef::Uid(StreamUid::new(1)));
    let mut expected = vec![0, 1];
    expected.extend_from_slice(&[0; 15]);
    expected.push(0);
    assert_eq!(encoded(&by_uid), expected);
}

#[test]
fn a_produce_request_names_its_batches_per_partition() {
    let partitions = [
        ProducePartition::new(PartitionUid::new(1), 3),
        ProducePartition::new(PartitionUid::new(2), 1),
    ];
    let request = ProduceRequest::new(Acks::Leader, List::new(&partitions));
    let mut meta = Vec::new();
    let decoded = round_trip(request, &mut meta);
    assert_eq!(encoded(&decoded).len(), 1 + 1 + 2 * (16 + 4) + 1);
    assert_eq!(decoded.partitions.len(), 2);
    let counts: Vec<u32> = decoded.partitions.iter().map(|p| p.batch_count).collect();
    assert_eq!(counts, [3, 1]);
}

#[test]
fn a_produce_may_expect_an_offset_and_learn_another() {
    let partitions = [ProducePartition::new(PartitionUid::new(1), 1)];
    let plain = ProduceRequest::new(Acks::Leader, List::new(&partitions));
    for last in [None, Some(Offset::ZERO), Some(Offset::new(u64::MAX))] {
        for of in [ExpectOf::Partition, ExpectOf::Subject] {
            let expect = Expectation::new(of, last);
            let request = plain.expecting(Some(expect));
            let mut meta = Vec::new();
            assert_eq!(round_trip(request, &mut meta).expect, Some(expect));
            // Its tag, a length, and the value.
            let value = 2 + if last.is_some() { 8 } else { 0 };
            assert_eq!(meta.len(), encoded(&plain).len() + 2 + value);
            assert!(ProduceRequest::decode(&meta[..meta.len() - 1]).is_err());
        }
    }
    let mut meta = encoded(&plain);
    meta.pop();
    // A subject that is no subject, and more bytes than there should be.
    for bad in [&[1, 0, 2, 9, 0][..], &[1, 0, 3, 1, 0, 0]] {
        let meta = [&meta[..], bad].concat();
        assert!(ProduceRequest::decode(&meta).is_err(), "{bad:?}");
    }
    let meta = [&meta[..], &[1, 7, 1, 0]].concat();
    assert_eq!(
        ProduceRequest::decode(&meta),
        Ok(plain),
        "of a newer version"
    );

    let status = Status::OK
        .with_retry_after_ms(300)
        .with_shard_hint(ShardId::new(2));
    let mut answer = ProduceResponse::new(status, List::new(&[]));
    for last in [None, Some(Offset::new(7))] {
        answer.last_offset = last;
        let mut meta = Vec::new();
        assert_eq!(round_trip(answer, &mut meta), answer);
    }
}

#[test]
fn unknown_tags_are_skipped() {
    // Ping with two tags this build does not know.
    let mut meta = encoded(&PingRequest::new(9));
    meta.pop();
    meta.extend_from_slice(&[2, 5, 1, 0xaa, 200, 1, 2, 0xbb, 0xcc]);
    assert_eq!(PingRequest::decode(&meta), Ok(PingRequest::new(9)));

    // A response reads its status tags and skips the rest.
    let mut meta = encoded(&PingResponse::new(Status::OK, 9));
    meta.pop();
    meta.extend_from_slice(&[3, 0, 1, 7, 2, 0, 16, 1, 0xee]);
    let decoded = PingResponse::decode(&meta).unwrap();
    assert_eq!(decoded.status.retry_after_ms, Some(7));
    assert_eq!(decoded.status.shard_hint, None);
    assert_eq!(decoded.echo, 9);
}

#[test]
fn tags_must_come_in_increasing_order() {
    let with_tags = |tags: &[u8]| {
        let mut meta = encoded(&PingRequest::new(1));
        meta.pop();
        meta.extend_from_slice(tags);
        PingRequest::decode(&meta)
    };
    let order = Err(MessageError::malformed("tag", Problem::TagOrder));
    assert_eq!(with_tags(&[2, 3, 0, 3, 0]), order);
    assert_eq!(with_tags(&[2, 4, 0, 3, 0]), order);
    assert_eq!(with_tags(&[2, 3, 0, 4, 0]), Ok(PingRequest::new(1)));
    assert_eq!(with_tags(&[2, 0, 0, 1, 0]), Ok(PingRequest::new(1)));
}

#[test]
fn a_known_tag_must_fill_its_value() {
    let with_tags = |tags: &[u8]| {
        let mut meta = encoded(&PingResponse::new(Status::OK, 0));
        meta.pop();
        meta.extend_from_slice(tags);
        PingResponse::decode(&meta)
            .map(|response| (response.status.retry_after_ms, response.status.shard_hint))
    };
    // shard_hint takes two bytes; three were sent.
    assert_eq!(
        with_tags(&[1, 1, 3, 1, 0, 0]),
        Err(MessageError::malformed("tag value", Problem::TrailingBytes))
    );
    // ...and one was sent.
    assert_eq!(
        with_tags(&[1, 1, 1, 1]),
        Err(MessageError::malformed(
            "Status.shard_hint",
            Problem::Truncated
        ))
    );
    // A tag value longer than the message.
    assert_eq!(
        with_tags(&[1, 9, 5, 1]),
        Err(MessageError::malformed("tag value", Problem::Length))
    );
    // retry_after_ms over u32.
    assert_eq!(
        with_tags(&[1, 0, 5, 0x80, 0x80, 0x80, 0x80, 0x10]),
        Err(MessageError::OutOfRange {
            field: "Status.retry_after_ms",
            value: 1 << 32
        })
    );
    assert_eq!(
        with_tags(&[1, 0, 5, 0xff, 0xff, 0xff, 0xff, 0x0f]),
        Ok((Some(u32::MAX), None))
    );
    assert_eq!(
        with_tags(&[1, 1, 2, 4, 0]),
        Ok((None, Some(ShardId::new(4))))
    );
    assert_eq!(with_tags(&[0]), Ok((None, None)));
}

#[test]
fn a_tag_count_that_cannot_fit_is_refused_before_reading() {
    let mut meta = encoded(&PingRequest::new(0));
    meta.pop();
    meta.extend_from_slice(&[3, 0, 0, 1, 0]);
    assert_eq!(
        PingRequest::decode(&meta),
        Err(MessageError::malformed("tags", Problem::Length))
    );
    meta.truncate(8);
    assert_eq!(
        PingRequest::decode(&meta),
        Err(MessageError::malformed("tags", Problem::Truncated))
    );
}

#[test]
fn varints_take_their_shortest_form_only() {
    let read = |bytes: &[u8]| wire::Reader::new(bytes).varint("v");
    assert_eq!(read(&[0]), Ok(0));
    assert_eq!(read(&[0x7f]), Ok(127));
    assert_eq!(read(&[0x80, 0x01]), Ok(128));
    assert_eq!(
        read(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]),
        Ok(u64::MAX)
    );
    let varint = Err(MessageError::malformed("v", Problem::Varint));
    let truncated = Err(MessageError::malformed("v", Problem::Truncated));
    assert_eq!(read(&[0x80, 0x00]), varint);
    assert_eq!(read(&[0xff, 0x80, 0x00]), varint);
    assert_eq!(
        read(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02]),
        varint
    );
    assert_eq!(read(&[0xff; 10]), varint);
    assert_eq!(read(&[0xff; 11]), varint);
    assert_eq!(read(&[]), truncated);
    assert_eq!(read(&[0x80]), truncated);
    assert_eq!(read(&[0xff; 9]), truncated);
    // A varint leaves the bytes after it.
    let mut reader = wire::Reader::new(&[0x81, 0x01, 0x05]);
    assert_eq!(reader.varint("v"), Ok(129));
    assert_eq!(reader.rest(), [5]);
}

#[test]
fn varint_lengths_match_what_is_written() {
    for value in [
        0,
        1,
        127,
        128,
        16_383,
        16_384,
        u64::from(u32::MAX),
        u64::MAX >> 1,
        u64::MAX,
    ] {
        let mut out = Vec::new();
        wire::put_varint(&mut out, value);
        assert_eq!(out.len(), wire::varint_len(value), "{value}");
        assert_eq!(wire::Reader::new(&out).varint("v"), Ok(value));
    }
    assert_eq!(wire::varint_len(0), 1);
    assert_eq!(wire::varint_len(127), 1);
    assert_eq!(wire::varint_len(128), 2);
    assert_eq!(wire::varint_len(u64::MAX), 10);
}

#[test]
fn malformed_fields_are_named_in_the_error() {
    // A string that is not UTF-8.
    assert_eq!(
        HelloRequest::decode(&[1, 0xff, 0, 0, 0, 0]),
        Err(MessageError::malformed(
            "HelloRequest.client_software_name",
            Problem::Utf8
        ))
    );
    // A string longer than the message.
    assert_eq!(
        HelloRequest::decode(&[9, b'a']),
        Err(MessageError::malformed(
            "HelloRequest.client_software_name",
            Problem::Length
        ))
    );
    // A presence byte that is neither 0 nor 1.
    assert_eq!(
        InitProducerIdRequest::decode(&[2, 0, 0]),
        Err(MessageError::malformed(
            "InitProducerIdRequest.producer_name",
            Problem::Presence
        ))
    );
    // A list count that cannot fit.
    assert_eq!(
        MetadataRequest::decode(&[7, 0, 0, 0, 0, 0, 0]),
        Err(MessageError::malformed(
            "MetadataRequest.streams",
            Problem::Length
        ))
    );
    // A list element cut short.
    assert_eq!(
        ProduceRequest::decode(&[1, 1, 0, 0, 0]),
        Err(MessageError::malformed(
            "ProducePartition.partition_uid",
            Problem::Truncated
        ))
    );
    // An empty message.
    assert_eq!(
        PingRequest::decode(&[]),
        Err(MessageError::malformed(
            "PingRequest.echo",
            Problem::Truncated
        ))
    );
}

#[test]
fn values_the_protocol_does_not_define_are_out_of_range() {
    assert_eq!(
        ProduceRequest::decode(&[3, 0, 0]),
        Err(MessageError::OutOfRange {
            field: "ProduceRequest.acks",
            value: 3
        })
    );
    let mut meta = encoded(&DescribeStreamRequest::new(StreamRef::Name("")));
    meta[0] = 2;
    assert_eq!(
        DescribeStreamRequest::decode(&meta),
        Err(MessageError::OutOfRange {
            field: "DescribeStreamRequest.stream",
            value: 2
        })
    );
    let mut meta = encoded(&SubscribeRequest::new(
        PartitionUid::new(0),
        Position::Latest,
        None,
        Credits::new(0, 0),
        None,
    ));
    meta[16] = 4;
    assert_eq!(
        SubscribeRequest::decode(&meta),
        Err(MessageError::OutOfRange {
            field: "SubscribeRequest.position",
            value: 4
        })
    );

    let identity = |id: u64, epoch: u16| {
        let mut meta = vec![0, 0, 0, 1];
        meta.extend_from_slice(&id.to_le_bytes());
        meta.extend_from_slice(&epoch.to_le_bytes());
        meta.push(0);
        InitProducerIdResponse::decode(&meta).map(|response| response.producer)
    };
    let max_id = ProducerId::MAX.get();
    let max_epoch = ProducerEpoch::MAX.get();
    assert_eq!(
        identity(max_id, max_epoch),
        Ok(Some(ProducerIdentity::new(
            ProducerId::MAX,
            ProducerEpoch::MAX
        )))
    );
    assert_eq!(
        identity(max_id + 1, 0),
        Err(MessageError::OutOfRange {
            field: "ProducerIdentity.id",
            value: max_id + 1
        })
    );
    assert_eq!(
        identity(0, max_epoch + 1),
        Err(MessageError::OutOfRange {
            field: "ProducerIdentity.epoch",
            value: u64::from(max_epoch) + 1
        })
    );

    // A DescribeStream response whose one config has `source` set to `byte`.
    let source = |byte: u8| {
        let mut meta = vec![0, 0, 0, 1, 0];
        meta.extend_from_slice(&[0; 16 + 8]);
        meta.extend_from_slice(&[0, 1, 0, 0, byte, 0, 0]);
        DescribeStreamResponse::decode(&meta).map(|response| {
            response
                .stream
                .and_then(|stream| stream.configs.iter().next())
                .map(|config| config.source)
        })
    };
    assert_eq!(source(2), Ok(Some(ConfigSource::Stream)));
    assert_eq!(
        source(4),
        Err(MessageError::OutOfRange {
            field: "ConfigValue.source",
            value: 4
        })
    );
}

#[test]
fn producer_ids_and_epochs_stay_in_the_signed_range() {
    assert_eq!(ProducerId::MAX.get(), 0x7fff_ffff_ffff_ffff);
    assert_eq!(
        ProducerId::new(ProducerId::MAX.get()),
        Some(ProducerId::MAX)
    );
    assert_eq!(ProducerId::new(1 << 63), None);
    assert_eq!(ProducerEpoch::MAX.get(), 0x7fff);
    assert_eq!(ProducerEpoch::new(0x7fff), Some(ProducerEpoch::MAX));
    assert_eq!(ProducerEpoch::new(0x8000), None);
    assert_eq!(ProducerId::new(4).unwrap().to_string(), "producer 4");
    assert_eq!(ProducerEpoch::new(4).unwrap().to_string(), "epoch 4");
    assert_eq!(ProducerEpoch::default().get(), 0);
}

#[test]
fn sequences_stay_in_the_signed_range_and_wrap_to_zero() {
    assert_eq!(Sequence::MAX.get(), 0x7fff_ffff);
    assert_eq!(Sequence::new(0x7fff_ffff), Some(Sequence::MAX));
    assert_eq!(Sequence::new(0x8000_0000), None);
    assert_eq!(Sequence::default(), Sequence::ZERO);
    assert_eq!(Sequence::MAX.next(), Sequence::ZERO);
    assert_eq!(Sequence::ZERO.next().get(), 1);
    assert_eq!(
        Sequence::MAX.add(Sequence::MAX.get()),
        Sequence::new(0x7fff_fffe).unwrap()
    );
    assert_eq!(Sequence::new(5).unwrap().add(0).get(), 5);
    assert_eq!(Sequence::new(4).unwrap().to_string(), "sequence 4");
}

proptest! {
    #[test]
    fn adding_to_a_sequence_counts_modulo_two_to_the_31(start in 0..=0x7fff_ffff_u32, count in 0..=0x7fff_ffff_u32) {
        let expected = (u64::from(start) + u64::from(count)) % (1 << 31);
        let sum = Sequence::new(start).unwrap().add(count);
        prop_assert_eq!(u64::from(sum.get()), expected);
    }
}

#[test]
fn enums_round_trip_through_their_bytes() {
    for (i, acks) in Acks::ALL.iter().enumerate() {
        assert_eq!(usize::from(acks.to_u8()), i);
        assert_eq!(Acks::from_u8(acks.to_u8()), Some(*acks));
    }
    assert_eq!(Acks::from_u8(3), None);
    for (i, source) in ConfigSource::ALL.iter().enumerate() {
        assert_eq!(usize::from(source.to_u8()), i);
        assert_eq!(ConfigSource::from_u8(source.to_u8()), Some(*source));
    }
    assert_eq!(ConfigSource::from_u8(4), None);
    assert_eq!(Acks::ALL, [Acks::None, Acks::Leader, Acks::Quorum]);
}

#[test]
fn every_api_is_served_at_version_0() {
    let keys: Vec<u16> = SUPPORTED.iter().map(|api| api.key.get()).collect();
    assert_eq!(
        keys,
        [
            0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25
        ]
    );
    for api in SUPPORTED {
        assert_eq!((api.min, api.max), (0, 0), "{}", api.key);
        assert!(api.key.name().is_some());
        assert_eq!(ApiVersions::supported(api.key), Some(*api));
    }
    assert_eq!(ApiVersions::supported(ApiKey::AUTHENTICATE), None);
    assert_eq!(ApiVersions::supported(ApiKey::new(26)), None);
}

#[test]
fn every_message_type_names_a_served_api() {
    for (key, kind, _) in messages() {
        assert!(ApiVersions::supported(key).is_some(), "{key} {kind:?}");
    }
    // Every API but Credit answers; only Subscribe, Consume and JoinGroup push.
    let of_kind = |wanted: Kind| -> Vec<ApiKey> {
        messages()
            .into_iter()
            .filter(|(_, kind, _)| *kind == wanted)
            .map(|(key, _, _)| key)
            .collect()
    };
    let mut answered: Vec<_> = SUPPORTED.iter().map(|api| api.key).collect();
    assert_eq!(of_kind(Kind::Request), answered);
    answered.retain(|key| *key != ApiKey::CREDIT);
    assert_eq!(of_kind(Kind::Response), answered);
    let pushed = [ApiKey::SUBSCRIBE, ApiKey::CONSUME, ApiKey::JOIN_GROUP];
    assert_eq!(of_kind(Kind::Push), pushed);
}

#[test]
fn negotiation_picks_the_highest_common_version() {
    let theirs = [
        ApiVersions::new(ApiKey::PING, 0, 4),
        ApiVersions::new(ApiKey::FETCH, 1, 2),
        ApiVersions::new(ApiKey::PRODUCE, 0, 0),
    ];
    assert_eq!(ApiVersions::negotiate(ApiKey::PING, theirs), Some(0));
    assert_eq!(ApiVersions::negotiate(ApiKey::FETCH, theirs), None);
    assert_eq!(ApiVersions::negotiate(ApiKey::PRODUCE, theirs), Some(0));
    assert_eq!(ApiVersions::negotiate(ApiKey::METADATA, theirs), None);
    assert_eq!(ApiVersions::negotiate(ApiKey::AUTHENTICATE, theirs), None);

    let ours = ApiVersions::new(ApiKey::FETCH, 2, 5);
    assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 5, 9)), Some(5));
    assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 0, 2)), Some(2));
    assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 3, 4)), Some(4));
    assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 6, 9)), None);
    assert_eq!(ours.common(ApiVersions::new(ApiKey::FETCH, 0, 1)), None);
}

#[test]
fn requests_for_apis_or_versions_not_served_are_refused() {
    let meta = encoded(&PingRequest::new(0));
    assert_eq!(
        Request::decode(ApiKey::new(99), 0, &meta),
        Err(MessageError::UnsupportedApi {
            api_key: ApiKey::new(99)
        })
    );
    assert_eq!(
        Request::decode(ApiKey::AUTHENTICATE, 0, &meta),
        Err(MessageError::UnsupportedApi {
            api_key: ApiKey::AUTHENTICATE
        })
    );
    let error = Request::decode(ApiKey::PING, 1, &meta).unwrap_err();
    assert_eq!(
        error,
        MessageError::UnsupportedVersion {
            api_key: ApiKey::PING,
            version: 1,
            supported: ApiVersions::new(ApiKey::PING, 0, 0),
        }
    );
    assert_eq!(error.code(), ErrorCode::UNSUPPORTED_VERSION);
    assert!(!error.closes_connection());
    assert_eq!(
        error.to_string(),
        "version 1 of Ping (2) is not supported; this build supports 0 to 0"
    );
    assert_eq!(
        Request::decode(ApiKey::PING, 0, &meta).map(|r| r.api_key()),
        Ok(ApiKey::PING)
    );
}

#[test]
fn apis_without_a_response_or_push_say_so() {
    let error = Response::decode(ApiKey::CREDIT, 0, &[]).unwrap_err();
    assert_eq!(
        error,
        MessageError::NoSuchMessage {
            api_key: ApiKey::CREDIT,
            kind: Kind::Response
        }
    );
    assert!(error.closes_connection());
    assert_eq!(error.code(), ErrorCode::MALFORMED_FRAME);
    assert_eq!(error.to_string(), "Credit (11) has no Response message");
    assert_eq!(
        Push::decode(ApiKey::FETCH, 0, &[]),
        Err(MessageError::NoSuchMessage {
            api_key: ApiKey::FETCH,
            kind: Kind::Push
        })
    );
    assert_eq!(
        Push::decode(ApiKey::new(77), 0, &[]),
        Err(MessageError::UnsupportedApi {
            api_key: ApiKey::new(77)
        })
    );
    assert_eq!(
        Response::decode(ApiKey::FETCH, 3, &[]),
        Err(MessageError::UnsupportedVersion {
            api_key: ApiKey::FETCH,
            version: 3,
            supported: ApiVersions::new(ApiKey::FETCH, 0, 0)
        })
    );
}

#[test]
fn message_errors_map_to_codes() {
    let malformed = MessageError::malformed("X.y", Problem::Varint);
    assert_eq!(malformed.code(), ErrorCode::MALFORMED_FRAME);
    assert!(malformed.closes_connection());
    assert_eq!(
        malformed.to_string(),
        "X.y is malformed: a varint is too long or not in its shortest form"
    );
    let out_of_range = MessageError::OutOfRange {
        field: "X.y",
        value: 9,
    };
    assert_eq!(out_of_range.code(), ErrorCode::INVALID_REQUEST);
    assert!(!out_of_range.closes_connection());
    assert_eq!(
        out_of_range.to_string(),
        "X.y is 9, which is out of range for it"
    );
    let api = MessageError::UnsupportedApi {
        api_key: ApiKey::new(40),
    };
    assert_eq!(api.code(), ErrorCode::UNSUPPORTED_API);
    assert!(!api.closes_connection());
    assert_eq!(
        api.to_string(),
        "api 40 is not supported; Hello lists the APIs this server serves"
    );
}

#[test]
fn every_problem_reads_as_a_clause() {
    let problems = [
        (Problem::Truncated, "the message ends inside it"),
        (
            Problem::Varint,
            "a varint is too long or not in its shortest form",
        ),
        (
            Problem::Length,
            "its length or count is larger than the rest of the message",
        ),
        (Problem::Utf8, "it is not valid UTF-8"),
        (Problem::Presence, "its presence byte is neither 0 nor 1"),
        (Problem::TrailingBytes, "bytes follow where it should end"),
        (Problem::TagOrder, "tags are not in increasing order"),
    ];
    for (problem, text) in problems {
        assert_eq!(problem.to_string(), text);
    }
}

#[test]
fn api_keys_print_their_names() {
    assert_eq!(ApiKey::PRODUCE.to_string(), "Produce (8)");
    assert_eq!(ApiKey::INIT_PRODUCER_ID.to_string(), "InitProducerId (12)");
    assert_eq!(ApiKey::new(500).to_string(), "api 500");
    assert_eq!(ApiKey::new(500).name(), None);
    assert_eq!(ApiKey::AUTHENTICATE.name(), Some("Authenticate"));
    let names: Vec<_> = (0..26)
        .map(|key| ApiKey::new(key).name().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "Hello",
            "Authenticate",
            "Ping",
            "Metadata",
            "CreateStream",
            "AlterStream",
            "DeleteStream",
            "DescribeStream",
            "Produce",
            "Fetch",
            "Subscribe",
            "Credit",
            "InitProducerId",
            "CreateSubscription",
            "AlterSubscription",
            "DeleteSubscription",
            "DescribeSubscription",
            "ListSubscriptions",
            "Consume",
            "Settle",
            "PurgeSubscription",
            "JoinGroup",
            "GroupHeartbeat",
            "Commit",
            "SeekSubscription",
            "PurgeStream",
        ]
    );
}

#[test]
fn only_produce_without_acks_and_credit_may_skip_the_reply() {
    let none = ProduceRequest::new(Acks::None, List::default());
    let leader = ProduceRequest::new(Acks::Leader, List::default());
    let quorum = ProduceRequest::new(Acks::Quorum, List::default());
    assert!(Request::Produce(none).allows_no_reply());
    assert!(!Request::Produce(leader).allows_no_reply());
    assert!(!Request::Produce(quorum).allows_no_reply());
    let credit = CreditRequest::new(RequestId::new(1), Credits::new(1, 1));
    assert!(Request::Credit(credit).allows_no_reply());
    assert!(!Request::Ping(PingRequest::new(0)).allows_no_reply());
    let fetch = FetchRequest::new(0, 0, 0, None, List::default());
    assert!(!Request::Fetch(fetch).allows_no_reply());
}

#[test]
fn an_error_response_is_its_status_then_its_tags() {
    let status = Status::error(ErrorCode::SERVER_BUSY, "busy").with_retry_after_ms(5);
    let mut meta = Vec::new();
    ErrorResponse::new(status).encode(&mut meta);
    // code 14, message present "busy", one tag: 0 with length 1 holding 5.
    assert_eq!(meta, [14, 0, 1, 4, b'b', b'u', b's', b'y', 1, 0, 1, 5]);
    assert_eq!(
        ErrorResponse::decode(&[0, 0, 0, 0]),
        Err(MessageError::OutOfRange {
            field: "ErrorResponse.status.code",
            value: 0
        }),
        "success never travels in this form"
    );
}

#[test]
fn a_response_exposes_its_status() {
    let status = Status::error(ErrorCode::NOT_LEADER, "moved");
    let response = Response::Ping(PingResponse::new(status, 0));
    assert_eq!(response.status(), status);
    assert_eq!(response.api_key(), ApiKey::PING);
    assert!(Status::OK.is_ok() && !status.is_ok());
    assert_eq!(Status::default(), Status::OK);
}

#[test]
fn lists_compare_by_their_elements_whatever_their_form() {
    let items = [1u16, 2, 3];
    let list = List::new(&items);
    let mut bytes = Vec::new();
    list.write(&mut bytes);
    assert_eq!(bytes, [3, 1, 0, 2, 0, 3, 0]);
    let decoded = <List<'_, u16>>::read(&mut wire::Reader::new(&bytes), "l").unwrap();
    assert_eq!(decoded, list);
    assert_ne!(decoded, List::new(&[1, 2]));
    assert_ne!(decoded, List::new(&[1, 2, 4]));
    assert_eq!(decoded.len(), 3);
    assert!(!decoded.is_empty());
    assert!(List::<u16>::default().is_empty());
    assert_eq!(format!("{decoded:?}"), "[1, 2, 3]");
    assert_eq!((&decoded).into_iter().collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(decoded.into_iter().sum::<u16>(), 6);
    let mut iter = decoded.iter();
    assert_eq!(iter.size_hint(), (3, Some(3)));
    iter.next();
    assert_eq!(iter.len(), 2);
    assert_eq!(list.iter().len(), 3);
    let mut again = Vec::new();
    decoded.write(&mut again);
    assert_eq!(again, bytes);
}

// Strategies for every field, owned, so each test can borrow messages from
// them.

/// Names like subjects, or any characters at all. Built from characters
/// rather than a regex, which is slow to generate from under Miri.
pub(super) fn text() -> impl Strategy<Value = String> {
    let name = prop_oneof![
        8 => proptest::char::range('a', 'z'),
        1 => Just('.'),
        1 => Just('*'),
        1 => Just('>'),
    ];
    prop_oneof![vec(name, 1..12), vec(any::<char>(), 0..6)].prop_map(String::from_iter)
}

fn texts() -> impl Strategy<Value = Vec<String>> {
    vec(text(), 0..4)
}

fn bytes() -> impl Strategy<Value = Vec<u8>> {
    vec(any::<u8>(), 0..12)
}

fn api_versions() -> impl Strategy<Value = Vec<ApiVersions>> {
    vec(
        (any::<u16>(), any::<u16>(), any::<u16>())
            .prop_map(|(key, min, max)| ApiVersions::new(ApiKey::new(key), min, max)),
        0..5,
    )
}

pub(super) type StatusSpec = (u16, Option<String>, Option<u32>, Option<u16>);

pub(super) fn status_spec() -> impl Strategy<Value = StatusSpec> {
    (
        any::<u16>(),
        option::of(text()),
        option::of(any::<u32>()),
        option::of(any::<u16>()),
    )
}

pub(super) fn status(spec: &StatusSpec) -> Status<'_> {
    Status {
        code: ErrorCode::new(spec.0),
        message: spec.1.as_deref(),
        retry_after_ms: spec.2,
        shard_hint: spec.3.map(ShardId::new),
    }
}

fn position() -> impl Strategy<Value = Position> {
    prop_oneof![
        any::<u64>().prop_map(|offset| Position::Offset(Offset::new(offset))),
        any::<i64>().prop_map(Position::Timestamp),
        Just(Position::Earliest),
        Just(Position::Latest),
    ]
}

pub(super) fn credits() -> impl Strategy<Value = Credits> {
    (any::<u32>(), any::<u64>()).prop_map(|(records, bytes)| Credits::new(records, bytes))
}

fn identity() -> impl Strategy<Value = ProducerIdentity> {
    (0..=ProducerId::MAX.get(), 0..=ProducerEpoch::MAX.get()).prop_map(|(id, epoch)| {
        ProducerIdentity::new(
            ProducerId::new(id).unwrap(),
            ProducerEpoch::new(epoch).unwrap(),
        )
    })
}

fn partition_metadata() -> impl Strategy<Value = PartitionMetadata> {
    (
        any::<u128>(),
        any::<u32>(),
        any::<u64>(),
        any::<u64>(),
        any::<u64>(),
        any::<u16>(),
    )
        .prop_map(|(uid, index, first, last, leader, shard)| {
            PartitionMetadata::new(
                PartitionUid::new(uid),
                index,
                first,
                last,
                NodeId::new(leader),
                ShardId::new(shard),
            )
        })
}

fn partition_info() -> impl Strategy<Value = PartitionInfo> {
    (any::<u128>(), any::<u32>(), any::<u64>(), any::<u64>()).prop_map(
        |(uid, index, start, end)| {
            PartitionInfo::new(
                PartitionUid::new(uid),
                index,
                Offset::new(start),
                Offset::new(end),
            )
        },
    )
}

type ConfigSpec = (String, String, ConfigSource);

type DescriptionSpec = (
    String,
    u128,
    u64,
    Vec<String>,
    Vec<ConfigSpec>,
    Vec<PartitionInfo>,
);

fn description_spec() -> impl Strategy<Value = Option<DescriptionSpec>> {
    option::of((
        text(),
        any::<u128>(),
        any::<u64>(),
        texts(),
        vec(
            (text(), text(), proptest::sample::select(ConfigSource::ALL)),
            0..3,
        ),
        vec(partition_info(), 0..3),
    ))
}

/// Builds a stream description from its spec and checks a round trip of
/// each response that carries one.
fn check_descriptions(status_spec: &StatusSpec, spec: Option<&DescriptionSpec>) {
    let subjects = spec.map_or_else(Vec::new, |spec| strs(&spec.3));
    let configs: Vec<ConfigValue<'_>> = spec.map_or_else(Vec::new, |spec| {
        spec.4
            .iter()
            .map(|(name, value, source)| ConfigValue::new(name, value, *source))
            .collect()
    });
    let description = spec.map(|spec| {
        StreamDescription::new(
            &spec.0,
            StreamUid::new(spec.1),
            spec.2,
            List::new(&subjects),
            List::new(&configs),
            List::new(&spec.5),
        )
    });
    let status = status(status_spec);
    let mut meta = Vec::new();
    round_trip(CreateStreamResponse::new(status, description), &mut meta);
    let mut meta = Vec::new();
    round_trip(AlterStreamResponse::new(status, description), &mut meta);
    let mut meta = Vec::new();
    round_trip(DescribeStreamResponse::new(status, description), &mut meta);
}

proptest! {
    #[test]
    fn handshake_messages_round_trip(
        names in (text(), text(), text(), text()),
        client_apis in api_versions(),
        status_spec in status_spec(),
        server in (text(), any::<u128>(), any::<u64>(), any::<u16>()),
        server_apis in api_versions(),
        limits in (any::<u32>(), any::<u32>(), any::<u32>(), any::<u32>()),
        mechanisms in texts(),
        echo in any::<u64>(),
    ) {
        let mut meta = Vec::new();
        round_trip(
            HelloRequest::new(&names.0, &names.1, &names.2, &names.3, List::new(&client_apis)),
            &mut meta,
        );
        let mechanisms = strs(&mechanisms);
        let mut meta = Vec::new();
        round_trip(
            HelloResponse::new(
                status(&status_spec),
                &server.0,
                ClusterId::new(server.1),
                NodeId::new(server.2),
                ShardId::new(server.3),
                List::new(&server_apis),
                limits.0,
                limits.1,
                limits.2,
                limits.3,
                List::new(&mechanisms),
            ),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(PingRequest::new(echo), &mut meta);
        let mut meta = Vec::new();
        round_trip(PingResponse::new(status(&status_spec), echo), &mut meta);
    }

    #[test]
    fn metadata_messages_round_trip(
        names in texts(),
        page in (any::<u32>(), option::of(bytes())),
        status_spec in status_spec(),
        nodes in vec((any::<u64>(), text(), any::<u16>(), vec(any::<u16>(), 0..4)), 0..3),
        streams in vec(
            (any::<u16>(), any::<u128>(), text(), any::<u64>(), texts(), vec(partition_metadata(), 0..3)),
            0..3,
        ),
        next in option::of(bytes()),
    ) {
        let names = strs(&names);
        let mut meta = Vec::new();
        round_trip(
            MetadataRequest::new(List::new(&names), page.0, page.1.as_deref()),
            &mut meta,
        );
        let nodes: Vec<_> = nodes
            .iter()
            .map(|(id, host, port, ports)| NodeInfo::new(NodeId::new(*id), host, *port, List::new(ports)))
            .collect();
        let subjects: Vec<Vec<&str>> = streams.iter().map(|stream| strs(&stream.4)).collect();
        let streams: Vec<_> = streams
            .iter()
            .zip(&subjects)
            .map(|((code, uid, name, epoch, _, partitions), subjects)| {
                StreamMetadata::new(
                    ErrorCode::new(*code),
                    StreamUid::new(*uid),
                    name,
                    *epoch,
                    List::new(subjects),
                    List::new(partitions),
                )
            })
            .collect();
        let mut meta = Vec::new();
        let decoded = round_trip(
            MetadataResponse::new(
                status(&status_spec),
                List::new(&nodes),
                List::new(&streams),
                next.as_deref(),
            ),
            &mut meta,
        );
        // Nested lists read back element by element.
        for (decoded, original) in decoded.streams.iter().zip(&streams) {
            let read: Vec<_> = decoded.partitions.iter().collect();
            let written: Vec<_> = original.partitions.iter().collect();
            prop_assert_eq!(read, written);
        }
    }

    #[test]
    fn stream_admin_messages_round_trip(
        create in (text(), texts(), any::<u32>(), vec((text(), text()), 0..3), any::<u128>()),
        alter in (
            any::<u128>(),
            any::<u64>(),
            vec((text(), option::of(text())), 0..3),
            option::of(any::<u32>()),
            any::<u128>(),
        ),
        delete in (any::<u128>(), any::<u64>(), any::<u128>()),
        by_uid in any::<bool>(),
        status_spec in status_spec(),
        description in description_spec(),
    ) {
        let subjects = strs(&create.1);
        let configs: Vec<_> = create.3.iter().map(|(name, value)| ConfigEntry::new(name, value)).collect();
        let mut meta = Vec::new();
        round_trip(
            CreateStreamRequest::new(
                &create.0,
                List::new(&subjects),
                create.2,
                List::new(&configs),
                RequestToken::new(create.4),
            ),
            &mut meta,
        );
        let changes: Vec<_> = alter
            .2
            .iter()
            .map(|(name, value)| ConfigChange::new(name, value.as_deref()))
            .collect();
        let mut meta = Vec::new();
        round_trip(
            AlterStreamRequest::new(
                StreamUid::new(alter.0),
                alter.1,
                List::new(&changes),
                alter.3,
                RequestToken::new(alter.4),
            ),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(
            DeleteStreamRequest::new(StreamUid::new(delete.0), delete.1, RequestToken::new(delete.2)),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(DeleteStreamResponse::new(status(&status_spec)), &mut meta);
        let stream = if by_uid {
            StreamRef::Uid(StreamUid::new(delete.0))
        } else {
            StreamRef::Name(&create.0)
        };
        let mut meta = Vec::new();
        round_trip(DescribeStreamRequest::new(stream), &mut meta);
        check_descriptions(&status_spec, description.as_ref());
    }

    #[test]
    fn produce_messages_round_trip(
        acks in proptest::sample::select(Acks::ALL),
        partitions in vec((any::<u128>(), any::<u32>()), 0..4),
        status_spec in status_spec(),
        results in vec(
            (any::<u128>(), any::<u16>(), option::of(text()), any::<u64>(), any::<i64>(), any::<u64>()),
            0..4,
        ),
    ) {
        let partitions: Vec<_> = partitions
            .iter()
            .map(|(uid, count)| ProducePartition::new(PartitionUid::new(*uid), *count))
            .collect();
        let mut meta = Vec::new();
        round_trip(ProduceRequest::new(acks, List::new(&partitions)), &mut meta);
        let results: Vec<_> = results
            .iter()
            .map(|(uid, code, message, base, time, start)| {
                ProducePartitionResponse::new(
                    PartitionUid::new(*uid),
                    ErrorCode::new(*code),
                    message.as_deref(),
                    Offset::new(*base),
                    *time,
                    Offset::new(*start))
            })
            .collect();
        let mut meta = Vec::new();
        round_trip(ProduceResponse::new(status(&status_spec), List::new(&results)), &mut meta);
    }

    #[test]
    fn fetch_messages_round_trip(
        limits in (any::<u32>(), any::<u32>(), any::<u32>()),
        filter in option::of(text()),
        partitions in vec((any::<u128>(), position(), any::<u32>()), 0..4),
        status_spec in status_spec(),
        results in vec((any::<u128>(), any::<u16>(), any::<u64>(), any::<u64>(), any::<u32>(), any::<u64>()), 0..4),
    ) {
        let partitions: Vec<_> = partitions
            .iter()
            .map(|(uid, position, max)| FetchPartition::new(PartitionUid::new(*uid), *position, *max))
            .collect();
        let mut meta = Vec::new();
        round_trip(
            FetchRequest::new(limits.0, limits.1, limits.2, filter.as_deref(), List::new(&partitions)),
            &mut meta,
        );
        let results: Vec<_> = results
            .iter()
            .map(|(uid, code, high, start, count, next)| {
                FetchPartitionResponse::new(
                    PartitionUid::new(*uid),
                    ErrorCode::new(*code),
                    Offset::new(*high),
                    Offset::new(*start),
                    *count,
                    Offset::new(*next),
                )
            })
            .collect();
        let mut meta = Vec::new();
        round_trip(FetchResponse::new(status(&status_spec), List::new(&results)), &mut meta);
    }

    #[test]
    fn subscription_messages_round_trip(
        partition in any::<u128>(),
        position in position(),
        filter in option::of(text()),
        credit in credits(),
        status_spec in status_spec(),
        offset in any::<u64>(),
        push in (any::<u32>(), any::<u64>()),
        subscription in any::<u32>(),
    ) {
        let mut meta = Vec::new();
        round_trip(
            SubscribeRequest::new(PartitionUid::new(partition), position, filter.as_deref(), credit, None),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(SubscribeResponse::new(status(&status_spec), Offset::new(offset)), &mut meta);
        let mut meta = Vec::new();
        round_trip(
            SubscribePush::new(PartitionUid::new(partition), push.0, Offset::new(push.1)),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(CreditRequest::new(RequestId::new(subscription), credit), &mut meta);
    }

    #[test]
    fn producer_id_messages_round_trip(
        name in option::of(text()),
        current in option::of(identity()),
        status_spec in status_spec(),
        producer in option::of(identity()),
    ) {
        let mut meta = Vec::new();
        round_trip(InitProducerIdRequest::new(name.as_deref(), current), &mut meta);
        let mut meta = Vec::new();
        round_trip(InitProducerIdResponse::new(status(&status_spec), producer), &mut meta);
    }

    #[test]
    fn error_responses_round_trip(status_spec in status_spec()) {
        let response = ErrorResponse::new(status(&status_spec));
        let mut meta = Vec::new();
        response.encode(&mut meta);
        if response.status.is_ok() {
            prop_assert!(ErrorResponse::decode(&meta).is_err());
        } else {
            prop_assert_eq!(ErrorResponse::decode(&meta), Ok(response));
            for len in 0..meta.len() {
                prop_assert!(ErrorResponse::decode(&meta[..len]).is_err());
            }
            meta.push(0);
            prop_assert!(ErrorResponse::decode(&meta).is_err());
        }
    }

    /// Any bytes either fail to decode as an error response or decode to one
    /// that re-encodes to the same bytes.
    #[test]
    fn error_responses_decode_canonically(meta in vec(any::<u8>(), 0..64)) {
        if let Ok(response) = ErrorResponse::decode(&meta) {
            let mut again = Vec::new();
            response.encode(&mut again);
            prop_assert_eq!(ErrorResponse::decode(&again), Ok(response));
            prop_assert!(again.len() <= meta.len());
        }
    }

    /// Any bytes, under any API and kind, either fail to decode or decode to
    /// a message that re-encodes to bytes that decode to the same message.
    #[test]
    fn decoding_any_bytes_never_panics_and_re_encodes_canonically(
        key in 0u16..21,
        kind in 0u8..3,
        meta in vec(any::<u8>(), 0..64),
    ) {
        let key = ApiKey::new(key);
        let mut first = Vec::new();
        let mut second = Vec::new();
        match kind {
            0 => {
                if let Ok(request) = Request::decode(key, 0, &meta) {
                    request.encode(&mut first);
                    let again = Request::decode(key, 0, &first).unwrap();
                    prop_assert_eq!(again, request);
                    again.encode(&mut second);
                }
            }
            1 => {
                if let Ok(response) = Response::decode(key, 0, &meta) {
                    response.encode(&mut first);
                    let again = Response::decode(key, 0, &first).unwrap();
                    prop_assert_eq!(again, response);
                    again.encode(&mut second);
                }
            }
            _ => {
                if let Ok(push) = Push::decode(key, 0, &meta) {
                    push.encode(&mut first);
                    let again = Push::decode(key, 0, &first).unwrap();
                    prop_assert_eq!(again, push);
                    again.encode(&mut second);
                }
            }
        }
        prop_assert_eq!(&first, &second);
        prop_assert!(first.len() <= meta.len());
    }
}
