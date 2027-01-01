// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Encoding and decoding whole batches.

use proptest::prelude::*;

use super::*;
use crate::{Offset, PartitionUid, Term};

const PARTITION: PartitionUid = PartitionUid::new(0x00ff_0000_0000_0000_0000_0000_0000_0042);

fn info(codec: Compression) -> BatchInfo {
    BatchInfo {
        base_offset: Offset::new(1000),
        term: Term::new(3),
        prev_link: Link::new(0x1234),
        partition_uid: PARTITION,
        attributes: Attributes::default().with_compression(codec),
        last_offset_delta: 1,
        base_timestamp: 1_700_000_000_000,
        max_timestamp: 1_700_000_000_005,
        producer_id: 77,
        producer_epoch: 2,
        base_sequence: 10,
    }
}

const HEADERS: [Header<'static>; 1] = [Header {
    key: reserved::SUBJECT,
    value: Some(b"orders.eu"),
}];

const RECORDS: [Record<'static>; 2] = [
    Record {
        attributes: 0,
        timestamp_delta: 0,
        offset_delta: 0,
        key: Some(b"k1"),
        value: Some(b"first"),
        headers: &HEADERS,
    },
    Record {
        attributes: 0,
        timestamp_delta: 5,
        offset_delta: 1,
        key: None,
        value: Some(b"second"),
        headers: &HEADERS,
    },
];

fn encoded(info: &BatchInfo, records: &[Record<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    BatchEncoder::new().encode(info, records, &mut out).unwrap();
    out
}

fn decoded(wire: &[u8]) -> BatchView<'_> {
    match decode(wire, PARTITION, &Limits::DEFAULT) {
        Ok(Decoded::Batch(view, used)) => {
            assert_eq!(used, wire.len());
            view
        }
        other => panic!("expected a batch, got {other:?}"),
    }
}

/// Encodes the records of `view` again, with the same fields.
fn re_encoded(view: &BatchView<'_>) -> Vec<u8> {
    let info = BatchInfo {
        base_offset: view.base_offset(),
        term: view.term(),
        prev_link: view.prev_link(),
        partition_uid: view.partition_uid(),
        attributes: view.attributes(),
        last_offset_delta: view.last_offset_delta(),
        base_timestamp: view.base_timestamp(),
        max_timestamp: view.max_timestamp(),
        producer_id: view.producer_id(),
        producer_epoch: view.producer_epoch(),
        base_sequence: view.base_sequence(),
    };
    let mut scratch = Vec::new();
    let views: Vec<RecordView<'_>> = view
        .records(&mut scratch, &Limits::DEFAULT)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let mut header_lists: Vec<Vec<Header<'_>>> = vec![Vec::new(); views.len()];
    let records: Vec<Record<'_>> = views
        .iter()
        .zip(header_lists.iter_mut())
        .map(|(record, headers)| record.to_record(headers))
        .collect();
    encoded(&info, &records)
}

/// Rewrites `header_crc` after a test changes a header field.
fn reseal(wire: &mut [u8]) {
    let header: &mut [u8; HEADER_LEN] = wire.first_chunk_mut().unwrap();
    let crc = header_crc(header);
    header[12..16].copy_from_slice(&crc.to_le_bytes());
}

/// Rewrites `body_crc` and `header_crc` after a test changes the body.
fn reseal_body(wire: &mut [u8]) {
    let crc = crc32c::crc32c(&wire[HEADER_LEN..]);
    wire[16..20].copy_from_slice(&crc.to_le_bytes());
    reseal(wire);
}

fn decode_error(wire: &[u8]) -> BatchError {
    decode(wire, PARTITION, &Limits::DEFAULT).unwrap_err()
}

#[test]
fn header_layout_matches_adr_0006() {
    let wire = encoded(&info(Compression::None), &RECORDS);
    let len = u32::try_from(wire.len()).unwrap();
    assert_eq!(&wire[0..4], b"DRSB");
    assert_eq!(wire[4], 1, "header_version");
    assert_eq!(wire[5], 0, "flags: a subject is not a queue field");
    assert_eq!(wire[6..8], 64_u16.to_le_bytes());
    assert_eq!(wire[8..12], len.to_le_bytes());
    assert_eq!(wire[16..20], crc32c::crc32c(&wire[64..]).to_le_bytes());
    assert_eq!(wire[20..24], [0; 4]);
    assert_eq!(wire[24..32], 1000_u64.to_le_bytes());
    assert_eq!(wire[32..40], 3_u64.to_le_bytes());
    assert_eq!(wire[40..48], 0x1234_u64.to_le_bytes());
    assert_eq!(wire[48..64], PARTITION.to_le_bytes());
    let header: &[u8; 64] = wire.first_chunk().unwrap();
    assert_eq!(wire[12..16], header_crc(header).to_le_bytes());

    // The body is Kafka's record batch v2 from attributes, big-endian.
    let body = &wire[64..];
    assert_eq!(body[0..2], 0_i16.to_be_bytes());
    assert_eq!(body[2..6], 1_i32.to_be_bytes());
    assert_eq!(body[6..14], 1_700_000_000_000_i64.to_be_bytes());
    assert_eq!(body[14..22], 1_700_000_000_005_i64.to_be_bytes());
    assert_eq!(body[22..30], 77_i64.to_be_bytes());
    assert_eq!(body[30..32], 2_i16.to_be_bytes());
    assert_eq!(body[32..36], 10_i32.to_be_bytes());
    assert_eq!(body[36..40], 2_i32.to_be_bytes());
}

#[test]
fn a_view_reads_every_field() {
    for codec in Compression::ALL {
        let info = info(codec);
        let wire = encoded(&info, &RECORDS);
        let view = decoded(&wire);
        assert_eq!(view.base_offset(), info.base_offset);
        assert_eq!(view.term(), info.term);
        assert_eq!(view.prev_link(), info.prev_link);
        assert_eq!(view.partition_uid(), PARTITION);
        assert_eq!(view.attributes(), info.attributes);
        assert_eq!(view.last_offset_delta(), 1);
        assert_eq!(view.base_timestamp(), info.base_timestamp);
        assert_eq!(view.max_timestamp(), info.max_timestamp);
        assert_eq!(view.producer_id(), 77);
        assert_eq!(view.producer_epoch(), 2);
        assert_eq!(view.base_sequence(), 10);
        assert_eq!(view.record_count(), 2);
        assert_eq!(view.batch_len(), u32::try_from(wire.len()).unwrap());
        assert_eq!(view.header(), wire.first_chunk::<64>().unwrap());
        assert_eq!(view.raw_records(), &wire[MIN_BATCH_LEN..]);
        assert!(!view.has_queue_fields());

        let mut scratch = Vec::new();
        let records: Vec<_> = view
            .records(&mut scratch, &Limits::DEFAULT)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].key, Some(&b"k1"[..]));
        assert_eq!(records[1].value, Some(&b"second"[..]));
        assert_eq!(records[1].timestamp_delta, 5);
        assert_eq!(records[1].offset_delta, 1);
        assert_eq!(records[1].headers.clone().collect::<Vec<_>>(), HEADERS);
        drop(records);
        assert_eq!(view.packed().is_compressed(), codec != Compression::None);
        let used = !scratch.is_empty();
        assert_eq!(used, codec != Compression::None, "read in place if it can");
        view.validate(&mut scratch, &Limits::DEFAULT).unwrap();
    }
}

#[test]
fn compression_shrinks_repetitive_records() {
    let value = [b'x'; 4096];
    let records = [Record {
        value: Some(&value),
        ..RECORDS[0]
    }];
    let plain = encoded(&info(Compression::None), &records).len();
    for codec in [Compression::Lz4, Compression::Zstd] {
        assert!(encoded(&info(codec), &records).len() < plain / 4, "{codec}");
    }
}

#[test]
fn links_chain_batches() {
    let first = encoded(&info(Compression::None), &RECORDS);
    let link = decoded(&first).link();
    assert_eq!(link, Link::of_header(first.first_chunk().unwrap()));
    let next = encoded(
        &BatchInfo {
            prev_link: link,
            ..info(Compression::None)
        },
        &RECORDS,
    );
    assert_eq!(decoded(&next).prev_link(), link);
}

#[test]
fn set_position_rewrites_only_the_header() {
    let mut wire = encoded(
        &BatchInfo {
            base_offset: Offset::ZERO,
            term: Term::ZERO,
            prev_link: Link::new(0),
            ..info(Compression::Lz4)
        },
        &RECORDS,
    );
    let body = wire[64..].to_vec();
    let header: &mut [u8; 64] = wire.first_chunk_mut().unwrap();
    let link = set_position(header, Offset::new(9), Term::new(4), Link::new(5));
    assert_eq!(link, Link::of_header(header));
    assert_eq!(&wire[64..], body);
    let view = decoded(&wire);
    assert_eq!(view.base_offset(), Offset::new(9));
    assert_eq!(view.term(), Term::new(4));
    assert_eq!(view.prev_link(), Link::new(5));
    assert_eq!(view.link(), link);
}

#[test]
fn a_header_says_whether_records_have_queue_fields() {
    let mut wire = encoded(&info(Compression::None), &RECORDS);
    for flags in 0..=u8::MAX {
        wire[5] = flags;
        let fields = flags & FLAG_QUEUE_FIELDS != 0;
        assert_eq!(has_queue_fields(&wire), fields);
        assert_eq!(has_queue_fields(&wire[..64]), fields);
        assert!(!has_queue_fields(&wire[..63]));
    }
}

#[test]
fn a_header_says_whether_the_batches_before_it_were_durable() {
    for sent in [0, FLAG_QUEUE_FIELDS] {
        let mut wire = encoded(&info(Compression::None), &RECORDS);
        wire[5] = sent;
        for synced in [true, true, false, false, true] {
            let header: &mut [u8; 64] = wire.first_chunk_mut().unwrap();
            set_synced_before(header, synced);
            set_position(header, Offset::new(9), Term::new(4), Link::new(5));
            let flag = if synced { FLAG_SYNCED_BEFORE } else { 0 };
            assert_eq!(header[5], sent | flag, "the other flag stays as it was");
            let info = decode_header(
                header,
                info(Compression::None).partition_uid,
                &Limits::DEFAULT,
            );
            assert_eq!(
                info,
                Ok(HeaderInfo {
                    base_offset: Offset::new(9),
                    term: Term::new(4),
                    prev_link: Link::new(5),
                    synced_before: synced,
                })
            );
            assert_eq!(decoded(&wire).synced_before(), synced);
        }
    }
}

#[test]
fn log_append_time_stamps_the_batch_and_keeps_it_valid() {
    let mut wire = encoded(&info(Compression::Zstd), &RECORDS);
    let before = decoded(&wire).raw_records().to_vec();
    set_log_append_time(&mut wire, 1_800_000_000_000);
    let view = decoded(&wire);
    assert!(view.attributes().is_log_append_time());
    assert_eq!(view.attributes().compression().unwrap(), Compression::Zstd);
    assert_eq!(view.max_timestamp(), 1_800_000_000_000);
    assert_eq!(
        view.base_timestamp(),
        1_700_000_000_000,
        "only the maximum moves"
    );
    assert_eq!(view.raw_records(), before, "the records are untouched");
    view.validate(&mut Vec::new(), &Limits::DEFAULT).unwrap();
}

#[test]
fn queue_fields_set_flag_bit_0() {
    let at = reserved::timestamp_value(1_700_000_060_000);
    let headers = [
        HEADERS[0],
        Header {
            key: reserved::DELIVER_AT,
            value: Some(&at),
        },
    ];
    let records = [
        RECORDS[0],
        Record {
            headers: &headers,
            ..RECORDS[1]
        },
    ];
    for codec in Compression::ALL {
        let wire = encoded(&info(codec), &records);
        assert_eq!(wire[5], FLAG_QUEUE_FIELDS);
        let view = decoded(&wire);
        assert!(view.has_queue_fields());
        view.validate(&mut Vec::new(), &Limits::DEFAULT).unwrap();
    }
}

#[test]
fn validate_checks_the_flag_and_reserved_headers() {
    let mut wire = encoded(&info(Compression::None), &RECORDS);
    wire[5] = FLAG_QUEUE_FIELDS;
    reseal(&mut wire);
    assert_eq!(
        decoded(&wire).validate(&mut Vec::new(), &Limits::DEFAULT),
        Err(BatchError::QueueFlag {
            flag: true,
            present: false
        })
    );

    let headers = [Header {
        key: b"__deras.unknown",
        value: Some(b""),
    }];
    let records = [Record {
        headers: &headers,
        ..RECORDS[0]
    }];
    let wire = encoded(&info(Compression::None), &records);
    assert_eq!(
        decoded(&wire).validate(&mut Vec::new(), &Limits::DEFAULT),
        Err(BatchError::ReservedHeader)
    );
}

#[test]
fn short_buffers_ask_for_more() {
    let wire = encoded(&info(Compression::None), &RECORDS);
    for cut in 0..HEADER_LEN {
        assert_eq!(
            decode(&wire[..cut], PARTITION, &Limits::DEFAULT),
            Ok(Decoded::Incomplete { needed: HEADER_LEN })
        );
    }
    for cut in HEADER_LEN..wire.len() {
        assert_eq!(
            decode(&wire[..cut], PARTITION, &Limits::DEFAULT),
            Ok(Decoded::Incomplete { needed: wire.len() })
        );
    }
    let mut two = wire.clone();
    two.extend_from_slice(&wire);
    assert!(matches!(
        decode(&two, PARTITION, &Limits::DEFAULT),
        Ok(Decoded::Batch(_, used)) if used == wire.len()
    ));
}

#[test]
fn rejects_damaged_headers() {
    let wire = encoded(&info(Compression::None), &RECORDS);
    let damaged = |at: usize, byte: u8, reseal_after: bool| {
        let mut copy = wire.clone();
        copy[at] = byte;
        if reseal_after {
            reseal(&mut copy);
        }
        decode_error(&copy)
    };
    assert_eq!(damaged(0, b'X', true), BatchError::BadMagic);
    assert_eq!(damaged(4, 2, true), BatchError::UnknownVersion { found: 2 });
    assert!(matches!(
        damaged(24, 0xff, false),
        BatchError::HeaderChecksum { .. }
    ));
    assert_eq!(damaged(6, 63, true), BatchError::HeaderLen { found: 63 });
    assert_eq!(
        damaged(5, 0b100, true),
        BatchError::UnknownFlags { flags: 0b100 }
    );
    assert_eq!(damaged(23, 1, true), BatchError::ReservedNotZero);
    assert!(matches!(
        damaged(48, 0x43, true),
        BatchError::WrongPartition { found, .. } if found != PARTITION
    ));
    // Zeroed space after the end of a log.
    assert_eq!(decode_error(&[0; 128]), BatchError::BadMagic);
}

#[test]
fn rejects_lengths_before_reading_the_body() {
    let mut wire = encoded(&info(Compression::None), &RECORDS);
    wire[8..12].copy_from_slice(&103_u32.to_le_bytes());
    reseal(&mut wire);
    assert_eq!(decode_error(&wire), BatchError::TooShort { length: 103 });

    wire[8..12].copy_from_slice(&(MAX_BATCH_LEN + 1).to_le_bytes());
    reseal(&mut wire);
    assert_eq!(
        decode_error(&wire[..HEADER_LEN]),
        BatchError::TooLong {
            length: MAX_BATCH_LEN + 1,
            max: MAX_BATCH_LEN
        }
    );

    let small = Limits {
        max_batch_len: 120,
        ..Limits::DEFAULT
    };
    let wire = encoded(&info(Compression::None), &RECORDS);
    assert!(wire.len() > 120);
    assert!(matches!(
        decode(&wire, PARTITION, &small),
        Err(BatchError::TooLong { max: 120, .. })
    ));
}

#[test]
fn rejects_damaged_bodies() {
    let wire = encoded(&info(Compression::None), &RECORDS);
    let last = wire.len() - 1;
    let mut torn = wire.clone();
    torn[last] ^= 1;
    assert!(matches!(
        decode_error(&torn),
        BatchError::BodyChecksum { .. }
    ));

    let mut negative = wire.clone();
    negative[100..104].copy_from_slice(&(-1_i32).to_be_bytes());
    reseal_body(&mut negative);
    assert_eq!(
        decode_error(&negative),
        BatchError::NegativeRecordCount { count: -1 }
    );

    let mut gzip = wire.clone();
    gzip[65] = 1;
    reseal_body(&mut gzip);
    assert_eq!(
        decode_error(&gzip),
        BatchError::UnsupportedCompression { codec: 1 }
    );
}

#[test]
fn record_count_must_match_the_records() {
    let wire = encoded(&info(Compression::None), &RECORDS);
    for (count, error) in [
        (1_i32, BatchError::TrailingBytes),
        (3, BatchError::Truncated),
    ] {
        let mut copy = wire.clone();
        copy[100..104].copy_from_slice(&count.to_be_bytes());
        reseal_body(&mut copy);
        assert_eq!(
            decoded(&copy).validate(&mut Vec::new(), &Limits::DEFAULT),
            Err(error)
        );
    }
}

#[test]
fn decompression_obeys_the_limits() {
    let value = vec![0_u8; 4096];
    let records = [Record {
        value: Some(&value),
        ..RECORDS[0]
    }];
    let strict = Limits {
        max_compression_ratio: 4,
        ratio_free_len: 0,
        ..Limits::DEFAULT
    };
    for codec in [Compression::Lz4, Compression::Zstd] {
        assert!(matches!(
            BatchEncoder::with_limits(strict).encode(&info(codec), &records, &mut Vec::new()),
            Err(EncodeError::CompressionRatio { .. })
        ));
    }
    let wire = encoded(&info(Compression::Zstd), &records);
    assert!(matches!(
        decoded(&wire).records(&mut Vec::new(), &strict).err(),
        Some(BatchError::DecompressedTooLong { .. })
    ));
    for codec in [Compression::Lz4, Compression::Zstd] {
        let wire = encoded(&info(codec), &RECORDS);
        let tight = Limits {
            max_records_len: 8,
            ..Limits::DEFAULT
        };
        assert_eq!(
            decoded(&wire).records(&mut Vec::new(), &tight).err(),
            Some(BatchError::DecompressedTooLong { max: 8 })
        );
    }
}

#[test]
fn a_batch_exactly_at_a_limit_is_accepted() {
    let records_len = encoded(&info(Compression::None), &RECORDS).len() - MIN_BATCH_LEN;
    for codec in Compression::ALL {
        let wire = encoded(&info(codec), &RECORDS);
        let exact = Limits {
            max_batch_len: u32::try_from(wire.len()).unwrap(),
            max_records_len: u32::try_from(records_len).unwrap(),
            ..Limits::DEFAULT
        };
        // After other bytes, so the limit is measured from the batch's start.
        let mut out = b"before".to_vec();
        BatchEncoder::with_limits(exact)
            .encode(&info(codec), &RECORDS, &mut out)
            .unwrap();
        assert_eq!(&out[6..], wire);
        assert!(matches!(
            decode(&wire, PARTITION, &exact),
            Ok(Decoded::Batch(_, used)) if used == wire.len()
        ));
        for over in [
            Limits {
                max_batch_len: exact.max_batch_len - 1,
                ..exact
            },
            Limits {
                max_records_len: exact.max_records_len - 1,
                ..exact
            },
        ] {
            assert!(matches!(
                BatchEncoder::with_limits(over).encode(&info(codec), &RECORDS, &mut out),
                Err(EncodeError::TooLong { .. })
            ));
        }
    }
}

#[test]
fn the_ratio_limit_is_inclusive() {
    let value = vec![0_u8; 4096];
    let records = [Record {
        value: Some(&value),
        ..RECORDS[0]
    }];
    let inflated = encoded(&info(Compression::None), &records).len() - MIN_BATCH_LEN;
    for codec in [Compression::Lz4, Compression::Zstd] {
        let compressed = encoded(&info(codec), &records).len() - MIN_BATCH_LEN;
        assert!(compressed < inflated);
        let exact = Limits {
            max_compression_ratio: 1,
            ratio_free_len: u32::try_from(inflated).unwrap(),
            ..Limits::DEFAULT
        };
        let mut encoder = BatchEncoder::with_limits(exact);
        encoder
            .encode(&info(codec), &records, &mut Vec::new())
            .unwrap();
        let over = Limits {
            ratio_free_len: exact.ratio_free_len - 1,
            ..exact
        };
        assert_eq!(
            BatchEncoder::with_limits(over).encode(&info(codec), &records, &mut Vec::new()),
            Err(EncodeError::CompressionRatio {
                inflated,
                compressed
            })
        );
    }
}

#[test]
fn encode_errors_leave_the_output_alone() {
    let mut out = b"kept".to_vec();
    let gzip = BatchInfo {
        attributes: Attributes::new(1),
        ..info(Compression::None)
    };
    assert_eq!(
        BatchEncoder::new().encode(&gzip, &RECORDS, &mut out),
        Err(EncodeError::UnsupportedCompression { codec: 1 })
    );
    assert_eq!(out, b"kept");

    let small = Limits {
        max_batch_len: 120,
        ..Limits::DEFAULT
    };
    assert_eq!(
        BatchEncoder::with_limits(small).encode(&info(Compression::None), &RECORDS, &mut out),
        Err(EncodeError::TooLong {
            len: encoded(&info(Compression::None), &RECORDS).len(),
            max: 120
        })
    );
    assert_eq!(out, b"kept");

    let tight = Limits {
        max_records_len: 8,
        ..Limits::DEFAULT
    };
    for codec in Compression::ALL {
        assert!(matches!(
            BatchEncoder::with_limits(tight).encode(&info(codec), &RECORDS, &mut out),
            Err(EncodeError::TooLong { max: 8, .. })
        ));
        assert_eq!(out, b"kept");
    }

    // Records that are copied as they are keep to the same limits.
    let wire = encoded(&info(Compression::None), &RECORDS);
    let mut scratch = Vec::new();
    let records = decoded(&wire).records(&mut scratch, &Limits::DEFAULT);
    let raw = records.unwrap().raw().map(|record| record.unwrap());
    let raw: Vec<_> = raw.map(|record| record.as_bytes()).collect();
    let len: usize = raw.iter().map(|record| record.len()).sum();
    for codec in Compression::ALL {
        for (max, fits) in [(len, true), (len - 1, false)] {
            let limits = Limits {
                max_records_len: u32::try_from(max).unwrap(),
                ..Limits::DEFAULT
            };
            let mut encoder = BatchEncoder::with_limits(limits);
            let result = encoder.encode_raw(&info(codec), &raw, (raw.len(), false), &mut out);
            if fits {
                assert_eq!(out[4..], encoded(&info(codec), &RECORDS));
                out.truncate(4);
            } else {
                assert_eq!(result, Err(EncodeError::TooLong { len, max }));
            }
            assert_eq!(out, b"kept");
        }
    }
}

#[test]
fn a_layout_says_where_records_are() {
    let queue = [Header {
        key: reserved::PRIORITY,
        value: Some(&[5]),
    }];
    let record = |offset_delta, headers| Record {
        attributes: 0,
        timestamp_delta: 0,
        offset_delta,
        key: None,
        value: Some(b"value"),
        headers,
    };
    let records = [record(0, &[]), record(3, &queue), record(4, &queue)];
    let wire = encoded(&info(Compression::None), &records);
    let body = &wire[MIN_BATCH_LEN..];
    let read = || Records::new(body, 3);
    assert_eq!(read().as_bytes(), body);
    let lens: Vec<_> = read().raw().map(|r| r.unwrap().as_bytes().len()).collect();
    let (one, two) = (lens[0], lens[0] + lens[1]);

    let layout = Layout::of(read(), true).unwrap();
    assert_eq!((layout.len(), layout.is_empty()), (3, false));
    assert_eq!(layout.find(0, i32::MAX), (3, 0..body.len(), true));
    assert_eq!(layout.find(0, 2), (1, 0..one, false));
    assert_eq!(layout.find(1, 3), (1, one..two, true));
    assert_eq!(layout.find(4, 4), (1, two..body.len(), true));
    assert_eq!(layout.find(1, 2), (0, one..one, false), "a gap");
    assert_eq!(layout.find(5, 9), (0, body.len()..body.len(), false));
    // Nobody looks for them if there are none.
    let layout = Layout::of(read(), false).unwrap();
    assert_eq!(layout.find(3, 3), (1, one..two, false));

    let layout = Layout::of(Records::new(&[], 0), true).unwrap();
    assert!(layout.is_empty());
    assert_eq!(layout.find(0, 9), (0, 0..0, false));
    let cut = Records::new(&body[..two - 1], 2);
    assert_eq!(Layout::of(cut, false).unwrap_err(), BatchError::Truncated);
}

/// Reading only where a record ends finds what is wrong with that.
#[test]
fn raw_records_end_where_the_batch_is_damaged() {
    fn read(bytes: &[u8], count: u32) -> Vec<Result<RawRecord<'_>, BatchError>> {
        Records::new(bytes, count).raw().collect()
    }

    let wire = encoded(&info(Compression::None), &RECORDS);
    let body = &wire[MIN_BATCH_LEN..];
    assert_eq!(read(body, 2).len(), 2);
    assert_eq!(read(body, 1)[1], Err(BatchError::TrailingBytes));
    assert_eq!(read(body, 3)[2], Err(BatchError::Truncated));
    let cut = read(&body[..body.len() - 1], 2);
    assert_eq!((cut.len(), cut[1]), (2, Err(BatchError::Truncated)));
    // A record of two bytes has no room for its fields.
    assert_eq!(read(&[4, 0, 0], 1), [Err(BatchError::Record)]);
    assert_eq!(read(&[1], 1), [Err(BatchError::Record)]);
}

#[test]
fn an_encoder_is_reusable() {
    let mut encoder = BatchEncoder::new();
    let mut out = Vec::new();
    for codec in Compression::ALL {
        out.clear();
        encoder.encode(&info(codec), &RECORDS, &mut out).unwrap();
        assert_eq!(out, encoded(&info(codec), &RECORDS));
    }
}

type OwnedHeader = (Vec<u8>, Option<Vec<u8>>);
type OwnedRecord = (
    i8,
    i64,
    i32,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    Vec<OwnedHeader>,
);

fn bytes(max: usize) -> impl Strategy<Value = Vec<u8>> {
    proptest::collection::vec(any::<u8>(), 0..max)
}

fn owned_record() -> impl Strategy<Value = OwnedRecord> {
    (
        any::<i8>(),
        any::<i64>(),
        any::<i32>(),
        proptest::option::of(bytes(32)),
        proptest::option::of(bytes(256)),
        proptest::collection::vec((bytes(16), proptest::option::of(bytes(16))), 0..4),
    )
}

fn arbitrary_info() -> impl Strategy<Value = BatchInfo> {
    (
        (any::<u64>(), any::<u64>(), any::<u64>(), any::<u128>()),
        (
            any::<i16>(),
            any::<i32>(),
            any::<i64>(),
            any::<i64>(),
            any::<i64>(),
            any::<i16>(),
            any::<i32>(),
        ),
    )
        .prop_map(
            |(
                (offset, term, link, partition),
                (attributes, delta, base_ts, max_ts, producer, epoch, sequence),
            )| BatchInfo {
                base_offset: Offset::new(offset),
                term: Term::new(term),
                prev_link: Link::new(link),
                partition_uid: PartitionUid::new(partition),
                attributes: Attributes::new(attributes),
                last_offset_delta: delta,
                base_timestamp: base_ts,
                max_timestamp: max_ts,
                producer_id: producer,
                producer_epoch: epoch,
                base_sequence: sequence,
            },
        )
}

proptest! {
    #[test]
    fn any_batch_round_trips_byte_for_byte(
        info in arbitrary_info(),
        codec in proptest::sample::select(Compression::ALL.to_vec()),
        owned in proptest::collection::vec(owned_record(), 0..8),
        picks: u8,
    ) {
        let info = BatchInfo { attributes: info.attributes.with_compression(codec), ..info };
        let headers: Vec<Vec<Header<'_>>> = owned
            .iter()
            .map(|record| {
                record
                    .5
                    .iter()
                    .map(|(key, value)| Header { key, value: value.as_deref() })
                    .collect()
            })
            .collect();
        let records: Vec<Record<'_>> = owned
            .iter()
            .zip(&headers)
            .map(|(record, headers)| Record {
                attributes: record.0,
                timestamp_delta: record.1,
                offset_delta: record.2,
                key: record.3.as_deref(),
                value: record.4.as_deref(),
                headers,
            })
            .collect();

        let mut wire = Vec::new();
        let link = BatchEncoder::new().encode(&info, &records, &mut wire).unwrap();
        let Ok(Decoded::Batch(view, used)) = decode(&wire, info.partition_uid, &Limits::DEFAULT) else {
            return Err(TestCaseError::fail("the encoder's batch does not decode"));
        };
        prop_assert_eq!(used, wire.len());
        prop_assert_eq!(view.link(), link);

        let mut scratch = Vec::new();
        let decoded: Vec<RecordView<'_>> = view
            .records(&mut scratch, &Limits::DEFAULT)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        prop_assert_eq!(decoded.len(), records.len());
        let mut collected = Vec::new();
        for (view, record) in decoded.iter().zip(&records) {
            prop_assert_eq!(view.to_record(&mut collected), *record);
        }
        prop_assert_eq!(re_encoded(&view), wire.clone());

        // Some of them, copied as they are, make the batch that they would
        // make alone.
        let picked = |at: &usize| picks & (1 << at) != 0;
        let mut inflated = Vec::new();
        let raw: Vec<_> = view
            .records(&mut inflated, &Limits::DEFAULT)
            .unwrap()
            .raw()
            .collect::<Result<_, _>>()
            .unwrap();
        for (raw, record) in raw.iter().zip(&records) {
            prop_assert_eq!(raw.offset_delta(), record.offset_delta);
            prop_assert_eq!(raw.view().unwrap().to_record(&mut collected), *record);
        }
        let kept: Vec<_> = (0..raw.len()).filter(picked).map(|at| raw[at].as_bytes()).collect();
        let alone: Vec<_> = (0..raw.len()).filter(picked).map(|at| records[at]).collect();
        let mut expected = b"before".to_vec();
        let link = BatchEncoder::new().encode(&info, &alone, &mut expected).unwrap();
        let queue_fields = decode(&expected[6..], info.partition_uid, &Limits::DEFAULT)
            .is_ok_and(|batch| matches!(batch, Decoded::Batch(view, _) if view.has_queue_fields()));
        let mut out = b"before".to_vec();
        let copied = BatchEncoder::new().encode_raw(&info, &kept, (kept.len(), queue_fields), &mut out);
        prop_assert_eq!(copied, Ok(link));
        prop_assert_eq!(out, expected);

        // A batch that was decoded once is the same without its checks.
        let again = view_again(&wire).unwrap();
        prop_assert_eq!(re_encoded(&again), wire.clone());
        prop_assert!(view_again(&wire[..MIN_BATCH_LEN - 1]).is_none());
    }

    #[test]
    fn decode_never_panics(
        bytes in proptest::collection::vec(any::<u8>(), 0..256),
        fix_checksums: bool,
    ) {
        let mut bytes = bytes;
        if fix_checksums && bytes.len() >= MIN_BATCH_LEN {
            let len = u32::try_from(bytes.len()).unwrap();
            bytes[8..12].copy_from_slice(&len.to_le_bytes());
            reseal_body(&mut bytes);
        }
        let partition = bytes
            .get(48..64)
            .and_then(|uid| uid.try_into().ok())
            .map_or(PARTITION, PartitionUid::from_le_bytes);
        if let Ok(Decoded::Batch(view, _)) = decode(&bytes, partition, &Limits::DEFAULT) {
            let _ = view.validate(&mut Vec::new(), &Limits::DEFAULT);
        }
    }
}
