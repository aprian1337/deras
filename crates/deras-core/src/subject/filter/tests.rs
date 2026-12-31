// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subject filters on whole batches.

use deras_proto::batch::{Attributes, Decoded, Link, decode};
use deras_proto::{PartitionUid, Term};
use proptest::prelude::*;

use deras_proto::batch::{Header, Record};

use super::*;

const PARTITION: PartitionUid = PartitionUid::new(0x42);

fn p(name: &str) -> Pattern {
    Pattern::new(name).unwrap()
}

fn filter(names: &[&str]) -> SubjectFilter {
    SubjectFilter::new(names.iter().map(|name| p(name)).collect()).unwrap()
}

fn info(codec: Compression) -> BatchInfo {
    BatchInfo {
        base_offset: Offset::new(1000),
        term: Term::new(3),
        prev_link: Link::new(0x1234),
        partition_uid: PARTITION,
        attributes: Attributes::new(0b1_0000).with_compression(codec),
        last_offset_delta: 9,
        base_timestamp: 1_700_000_000_000,
        max_timestamp: 1_700_000_000_009,
        producer_id: 77,
        producer_epoch: 2,
        base_sequence: 10,
    }
}

/// A header's key and value.
type OwnedHeader = (&'static [u8], Option<&'static [u8]>);

/// A record per entry: its offset delta and its headers.
struct Owned(Vec<(i32, Vec<OwnedHeader>)>);

impl Owned {
    fn with_subjects(subjects: &[&'static str]) -> Self {
        Self(
            subjects
                .iter()
                .enumerate()
                .map(|(i, subject)| {
                    let delta = i32::try_from(i * 3).unwrap();
                    (
                        delta,
                        vec![
                            (&b"trace"[..], Some(&b"t"[..])),
                            (reserved::SUBJECT, Some(subject.as_bytes())),
                        ],
                    )
                })
                .collect(),
        )
    }

    fn encode(&self, info: &BatchInfo, limits: Limits) -> Vec<u8> {
        let headers: Vec<Vec<Header<'_>>> = self
            .0
            .iter()
            .map(|(_, headers)| {
                headers
                    .iter()
                    .map(|&(key, value)| Header { key, value })
                    .collect()
            })
            .collect();
        let records: Vec<Record<'_>> = self
            .0
            .iter()
            .zip(&headers)
            .map(|((delta, _), headers)| Record {
                attributes: 0,
                timestamp_delta: i64::from(*delta),
                offset_delta: *delta,
                key: Some(b"key"),
                value: Some(b"value"),
                headers,
            })
            .collect();
        let mut out = Vec::new();
        BatchEncoder::with_limits(limits)
            .encode(info, &records, &mut out)
            .unwrap();
        out
    }
}

fn view(wire: &[u8]) -> BatchView<'_> {
    match decode(wire, PARTITION, &Limits::DEFAULT).unwrap() {
        Decoded::Batch(view, used) => {
            assert_eq!(used, wire.len());
            view
        }
        other @ Decoded::Incomplete { .. } => panic!("not one whole batch: {other:?}"),
    }
}

fn run(filter: &SubjectFilter, wire: &[u8]) -> (Result<Filtered, FilterError>, Vec<u8>) {
    let mut out = Vec::new();
    let result = filter.apply(
        &view(wire),
        &mut Vec::new(),
        &Limits::DEFAULT,
        &mut FilterBuffers::new(),
        &mut out,
    );
    (result, out)
}

/// The offset delta and subject of each record of an encoded batch.
fn contents(wire: &[u8]) -> Vec<(i32, String)> {
    let mut scratch = Vec::new();
    view(wire)
        .records(&mut scratch, &Limits::DEFAULT)
        .unwrap()
        .map(|record| {
            let record = record.unwrap();
            let subject = subject(&record, Offset::ZERO).unwrap().as_str().to_owned();
            assert_eq!(record.key, Some(&b"key"[..]));
            assert_eq!(record.value, Some(&b"value"[..]));
            assert_eq!(record.timestamp_delta, i64::from(record.offset_delta));
            assert_eq!(record.headers.clone().next().unwrap().key, b"trace");
            (record.offset_delta, subject)
        })
        .collect()
}

#[test]
fn builds_filters_of_one_to_the_limit_of_patterns() {
    assert_eq!(
        SubjectFilter::new(Vec::new()),
        Err(SubjectFilterError::Empty)
    );
    let one = SubjectFilter::new(vec![p("a")]).unwrap();
    assert_eq!(one.patterns(), [p("a")]);
    let most: Vec<Pattern> = (0..MAX_FILTER_PATTERNS)
        .map(|i| p(&format!("s{i}")))
        .collect();
    assert_eq!(SubjectFilter::new(most.clone()).unwrap().patterns(), most);
    let over: Vec<Pattern> = (0..=MAX_FILTER_PATTERNS)
        .map(|i| p(&format!("s{i}")))
        .collect();
    assert_eq!(
        SubjectFilter::new(over),
        Err(SubjectFilterError::TooMany { count: 33 })
    );
}

#[test]
fn matches_any_of_its_patterns() {
    let filter = filter(&["a.*", "b.>", "c"]);
    for (name, expected) in [
        ("a.x", true),
        ("b.x.y", true),
        ("c", true),
        ("a", false),
        ("a.x.y", false),
        ("b", false),
        ("c.d", false),
    ] {
        assert_eq!(
            filter.matches(Subject::new(name).unwrap()),
            expected,
            "{name}"
        );
    }
}

#[test]
fn errors_say_what_is_wrong() {
    let cases = [
        (
            SubjectFilterError::Empty.to_string(),
            "the subject filter has no patterns; give at least one, or read without a filter",
        ),
        (
            SubjectFilterError::TooMany { count: 40 }.to_string(),
            "the subject filter has 40 patterns, over the limit of 32; \
             use wildcards to cover several subjects with one pattern",
        ),
        (
            FilterError::MissingSubject {
                offset: Offset::new(5),
            }
            .to_string(),
            "the stored record at offset 5 has no subject; every record must have one",
        ),
        (
            FilterError::InvalidSubject {
                offset: Offset::new(6),
                source: SubjectError::Empty,
            }
            .to_string(),
            "the stored record at offset 6 has an invalid subject: \
             the name is empty; give at least one token, such as orders",
        ),
        (
            FilterError::Batch(BatchError::Truncated).to_string(),
            "the stored batch cannot be read: a record runs past the end of the batch",
        ),
        (
            FilterError::Encode(EncodeError::TooLong { len: 9, max: 8 }).to_string(),
            "the matching records cannot be written to a new batch: \
             the batch is 9 bytes, over the limit of 8",
        ),
    ];
    for (message, expected) in cases {
        assert_eq!(message, expected);
    }
}

#[test]
fn sends_a_batch_that_matches_whole_unchanged_and_skips_one_that_does_not() {
    let wire = Owned::with_subjects(&["orders.eu", "orders.us"])
        .encode(&info(Compression::Lz4), Limits::DEFAULT);
    assert_eq!(
        run(&filter(&["orders.*"]), &wire),
        (Ok(Filtered::Unchanged), Vec::new())
    );
    assert_eq!(
        run(&filter(&["refunds.>"]), &wire),
        (Ok(Filtered::Skipped), Vec::new())
    );
}

#[test]
fn an_empty_batch_is_unchanged() {
    let wire = Owned(Vec::new()).encode(&info(Compression::None), Limits::DEFAULT);
    assert_eq!(
        run(&filter(&["x"]), &wire),
        (Ok(Filtered::Unchanged), Vec::new())
    );
}

#[test]
fn a_control_batch_is_unchanged_without_reading_subjects() {
    let info = BatchInfo {
        attributes: Attributes::new(0b10_0000),
        ..info(Compression::None)
    };
    let wire = Owned(vec![(0, Vec::new())]).encode(&info, Limits::DEFAULT);
    assert_eq!(
        run(&filter(&["x"]), &wire),
        (Ok(Filtered::Unchanged), Vec::new())
    );
}

#[test]
fn keeps_only_the_matching_records_with_their_offsets() {
    for codec in Compression::ALL {
        let info = info(codec);
        let wire =
            Owned::with_subjects(&["a.1", "b.1", "a.2", "b.2"]).encode(&info, Limits::DEFAULT);
        let (result, out) = run(&filter(&["a.*"]), &wire);
        assert_eq!(result, Ok(Filtered::Reencoded { records: 2 }), "{codec:?}");
        assert_eq!(
            contents(&out),
            [(0, "a.1".to_owned()), (6, "a.2".to_owned())]
        );
        let kept = view(&out);
        assert_eq!(kept.record_count(), 2);
        assert_eq!(kept.base_offset(), info.base_offset);
        assert_eq!(kept.term(), info.term);
        assert_eq!(kept.prev_link(), info.prev_link);
        assert_eq!(kept.attributes(), info.attributes);
        assert_eq!(kept.last_offset_delta(), info.last_offset_delta);
        assert_eq!(kept.base_timestamp(), info.base_timestamp);
        assert_eq!(kept.max_timestamp(), info.max_timestamp);
        assert_eq!(kept.producer_id(), info.producer_id);
        assert_eq!(kept.producer_epoch(), info.producer_epoch);
        assert_eq!(kept.base_sequence(), info.base_sequence);
    }
}

/// The flag of queue fields is that of the records that are left.
#[test]
fn a_cut_batch_says_whether_it_has_queue_fields() {
    let queue: OwnedHeader = (reserved::PRIORITY, Some(&[5]));
    let subject = |name: &'static [u8]| (reserved::SUBJECT, Some(name));
    let owned = Owned(vec![
        (0, vec![subject(b"a"), queue]),
        (1, vec![subject(b"a")]),
        (2, vec![subject(b"b")]),
    ]);
    let wire = owned.encode(&info(Compression::None), Limits::DEFAULT);
    assert!(view(&wire).has_queue_fields());
    for (name, has) in [("a", true), ("b", false)] {
        let (_, out) = run(&filter(&[name]), &wire);
        assert_eq!(view(&out).has_queue_fields(), has, "{name}");
        view(&out)
            .validate(&mut Vec::new(), &Limits::DEFAULT)
            .unwrap();
    }
    let mut scratch = Vec::new();
    let records = view(&wire).records(&mut scratch, &Limits::DEFAULT);
    let layout = Layout::of(records.unwrap(), true).unwrap();
    for (runs, has) in [(&[1000, 1002][..], true), (&[1001, 1002], false)] {
        let runs = runs.iter().map(|&n| (Offset::new(n), Offset::new(n)));
        let (mut scratch, mut out) = (Vec::new(), Vec::new());
        let scratch = (&mut scratch, &Limits::DEFAULT);
        let mut buffers = FilterBuffers::new();
        let cut = cut(&view(&wire), &layout, runs, scratch, &mut buffers, &mut out);
        assert_eq!(cut, Ok(Filtered::Reencoded { records: 2 }));
        assert_eq!(view(&out).has_queue_fields(), has);
    }
}

#[test]
fn cuts_a_batch_to_the_offsets_asked_for() {
    let owned = Owned::with_subjects(&["a", "b", "c", "d"]);
    for codec in Compression::ALL {
        let wire = owned.encode(&info(codec), Limits::DEFAULT);
        let mut scratch = Vec::new();
        let records = view(&wire).records(&mut scratch, &Limits::DEFAULT);
        let layout = Layout::of(records.unwrap(), false).unwrap();
        let cut_to = |runs: &[(u64, u64)]| {
            let mut out = Vec::new();
            let run = |&(first, last): &(u64, u64)| (Offset::new(first), Offset::new(last));
            let cut = cut(
                &view(&wire),
                &layout,
                runs.iter().map(run),
                (&mut Vec::new(), &Limits::DEFAULT),
                &mut FilterBuffers::new(),
                &mut out,
            );
            (cut.unwrap(), out)
        };
        // Every third offset from 1000 on has a record.
        for none in [&[][..], &[(990, 999), (1001, 1002), (1010, 1020)]] {
            assert_eq!(cut_to(none), (Filtered::Skipped, vec![]));
        }
        for all in [&[(1000, 1009)][..], &[(0, 1003), (1006, u64::MAX)]] {
            assert_eq!(cut_to(all), (Filtered::Unchanged, vec![]));
        }
        let (cut, out) = cut_to(&[(998, 999), (1002, 1004), (1009, 1009)]);
        assert_eq!(cut, Filtered::Reencoded { records: 2 });
        assert_eq!(contents(&out), [(3, "b".into()), (9, "d".into())]);
        let (cut, out) = cut_to(&[(0, 1007)]);
        assert_eq!(cut, Filtered::Reencoded { records: 3 });
        assert_eq!(
            contents(&out),
            [(0, "a".into()), (3, "b".into()), (6, "c".into())]
        );
        assert_eq!(view(&out).base_offset(), Offset::new(1000));
    }
}

#[test]
fn appends_to_the_output() {
    let wire = Owned::with_subjects(&["a", "b"]).encode(&info(Compression::None), Limits::DEFAULT);
    let mut out = b"before".to_vec();
    let result = filter(&["b"]).apply(
        &view(&wire),
        &mut Vec::new(),
        &Limits::DEFAULT,
        &mut FilterBuffers::new(),
        &mut out,
    );
    assert_eq!(result, Ok(Filtered::Reencoded { records: 1 }));
    assert_eq!(&out[..6], b"before");
    assert_eq!(contents(&out[6..]), [(3, "b".to_owned())]);
}

#[test]
fn refuses_records_without_a_valid_subject() {
    let missing = Owned(vec![
        (0, vec![(reserved::SUBJECT, Some(b"a"))]),
        (4, Vec::new()),
    ]);
    let null = Owned(vec![(2, vec![(reserved::SUBJECT, None)])]);
    let invalid = Owned(vec![(1, vec![(reserved::SUBJECT, Some(b"a..b"))])]);
    let not_utf8 = Owned(vec![(1, vec![(reserved::SUBJECT, Some(b"a\xff"))])]);
    let cases = [
        (
            missing,
            FilterError::MissingSubject {
                offset: Offset::new(1004),
            },
        ),
        (
            null,
            FilterError::MissingSubject {
                offset: Offset::new(1002),
            },
        ),
        (
            invalid,
            FilterError::InvalidSubject {
                offset: Offset::new(1001),
                source: SubjectError::EmptyToken { at: 2 },
            },
        ),
        (
            not_utf8,
            FilterError::InvalidSubject {
                offset: Offset::new(1001),
                source: SubjectError::InvalidByte { at: 1, byte: 0xff },
            },
        ),
    ];
    for (records, error) in cases {
        let wire = records.encode(&info(Compression::None), Limits::DEFAULT);
        assert_eq!(run(&filter(&[">"]), &wire), (Err(error), Vec::new()));
    }
}

#[test]
fn reports_records_it_cannot_read() {
    let wire = Owned::with_subjects(&["a"; 64]).encode(&info(Compression::Zstd), Limits::DEFAULT);
    let tight = Limits {
        max_records_len: 16,
        ..Limits::DEFAULT
    };
    let mut out = Vec::new();
    let result = filter(&["a"]).apply(
        &view(&wire),
        &mut Vec::new(),
        &tight,
        &mut FilterBuffers::new(),
        &mut out,
    );
    assert_eq!(
        result,
        Err(FilterError::Batch(BatchError::DecompressedTooLong {
            max: 16
        }))
    );
    assert_eq!(out, b"");
}

#[test]
fn reports_matching_records_it_cannot_encode() {
    let wire = Owned::with_subjects(&["a", "b"]).encode(&info(Compression::None), Limits::DEFAULT);
    let small = Limits {
        max_batch_len: 120,
        ..Limits::DEFAULT
    };
    let mut out = b"kept".to_vec();
    let result = filter(&["a"]).apply(
        &view(&wire),
        &mut Vec::new(),
        &Limits::DEFAULT,
        &mut FilterBuffers::with_encoder(BatchEncoder::with_limits(small)),
        &mut out,
    );
    assert!(
        matches!(
            result,
            Err(FilterError::Encode(EncodeError::TooLong { max: 120, .. }))
        ),
        "{result:?}"
    );
    assert_eq!(out, b"kept");
}

#[test]
fn writes_records_uncompressed_when_they_alone_compress_too_well() {
    // The batch passes a ratio limit of 4 because one record does not compress;
    // the record that matches is all zeros and would compress far past it.
    let limits = Limits {
        max_compression_ratio: 4,
        ratio_free_len: 0,
        ..Limits::DEFAULT
    };
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let noise: &'static [u8] = Box::leak(
        (0..4096)
            .map(|_| {
                // xorshift64: bytes no codec can shrink.
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect::<Vec<u8>>()
            .into_boxed_slice(),
    );
    let zeros: &'static [u8] = Box::leak(vec![0; 4096].into_boxed_slice());
    let records = Owned(vec![
        (
            0,
            vec![
                (reserved::SUBJECT, Some(b"noise")),
                (&b"pad"[..], Some(noise)),
            ],
        ),
        (
            1,
            vec![
                (reserved::SUBJECT, Some(b"zeros")),
                (&b"pad"[..], Some(zeros)),
            ],
        ),
    ]);
    let info = info(Compression::Zstd);
    let wire = records.encode(&info, limits);
    let mut out = Vec::new();
    let result = filter(&["zeros"]).apply(
        &view(&wire),
        &mut Vec::new(),
        &limits,
        &mut FilterBuffers::with_encoder(BatchEncoder::with_limits(limits)),
        &mut out,
    );
    assert_eq!(result, Ok(Filtered::Reencoded { records: 1 }));
    let kept = view(&out);
    assert_eq!(kept.attributes().compression(), Ok(Compression::None));
    assert_eq!(
        kept.attributes(),
        info.attributes.with_compression(Compression::None)
    );
    let mut scratch = Vec::new();
    let record = kept
        .records(&mut scratch, &limits)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(record.offset_delta, 1);
    assert_eq!(record.headers.clone().nth(1).unwrap().value, Some(zeros));
}

// Property test: the filter against picking records one by one.

const SUBJECTS: [&str; 6] = ["a", "b", "a.a", "a.b", "b.a", "a.b.c"];

#[test]
fn a_filter_reads_patterns_separated_by_commas() {
    let filter = SubjectFilter::parse(" orders.*.created ,orders.eu.>").unwrap();
    let names: Vec<&str> = filter.patterns().iter().map(Pattern::as_str).collect();
    assert_eq!(names, ["orders.*.created", "orders.eu.>"]);
    assert_eq!(filter.to_string(), "orders.*.created,orders.eu.>");
    assert!(matches!(
        SubjectFilter::parse(""),
        Err(SubjectFilterError::Pattern { position: 1, .. })
    ));
    assert!(matches!(
        SubjectFilter::parse("a,,b"),
        Err(SubjectFilterError::Pattern { position: 2, .. })
    ));
    let most = vec!["a"; MAX_FILTER_PATTERNS].join(",");
    assert_eq!(
        SubjectFilter::parse(&most).unwrap().patterns().len(),
        MAX_FILTER_PATTERNS
    );
    let many = vec!["a"; MAX_FILTER_PATTERNS + 1].join(",");
    assert_eq!(
        SubjectFilter::parse(&many),
        Err(SubjectFilterError::TooMany {
            count: MAX_FILTER_PATTERNS + 1
        })
    );
}

proptest! {
    /// A filter written out with commas reads back as the same patterns,
    /// and any text is read or refused without a panic.
    #[test]
    fn a_written_filter_reads_back(
        names in proptest::collection::vec(
            proptest::sample::select(vec!["a", "b", "*", ">", "a.*", "*.b", "a.>", "orders.eu.created"]),
            1..MAX_FILTER_PATTERNS,
        ),
        spaced in any::<bool>(),
        noise in ".{0,64}",
    ) {
        let text = names.join(if spaced { ", " } else { "," });
        let filter = SubjectFilter::parse(&text).unwrap();
        let read: Vec<&str> = filter.patterns().iter().map(Pattern::as_str).collect();
        prop_assert_eq!(read, names);
        let _ = SubjectFilter::parse(&noise);
    }
}

proptest! {
    #[test]
    fn keeps_exactly_the_records_that_match(
        picks in proptest::collection::vec(0..SUBJECTS.len(), 0..12),
        names in proptest::collection::vec(
            proptest::sample::select(vec!["a", "b", "*", ">", "a.*", "*.b", "a.>", "*.*", "b.a"]),
            1..3,
        ),
        codec in proptest::sample::select(Compression::ALL.to_vec()),
    ) {
        let subjects: Vec<&'static str> = picks.iter().map(|&i| SUBJECTS[i]).collect();
        let filter = filter(&names);
        let expected: Vec<(i32, String)> = subjects
            .iter()
            .enumerate()
            .filter(|(_, s)| names.iter().any(|n| p(n).matches(Subject::new(s).unwrap())))
            .map(|(i, s)| (i32::try_from(i * 3).unwrap(), (*s).to_owned()))
            .collect();
        let wire = Owned::with_subjects(&subjects).encode(&info(codec), Limits::DEFAULT);
        let (result, out) = run(&filter, &wire);
        match result.unwrap() {
            Filtered::Unchanged => {
                prop_assert_eq!(expected.len(), subjects.len());
                prop_assert!(out.is_empty());
            }
            Filtered::Skipped => {
                prop_assert!(expected.is_empty() && !subjects.is_empty());
                prop_assert!(out.is_empty());
            }
            Filtered::Reencoded { records } => {
                prop_assert!(!expected.is_empty() && expected.len() < subjects.len());
                prop_assert_eq!(records, expected.len());
                prop_assert_eq!(contents(&out), expected);
            }
        }
    }
}
