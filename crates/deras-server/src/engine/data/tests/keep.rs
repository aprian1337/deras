// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Limits, purges and publishes that expect something (ADR 0020).

use super::*;

/// A stream with these settings.
fn keeping(settings: &[(&str, &str)]) -> Arc<StreamView> {
    let explicit = Explicit::parse(settings.iter().copied()).unwrap();
    let view = stream(StreamSettings::resolve(&explicit));
    let mut view = Arc::into_inner(view).unwrap();
    view.limits = Arc::new(explicit.limits().unwrap());
    view.explicit = explicit;
    Arc::new(view)
}

/// A shard with one partition, of a stream with these settings, whose
/// segments take two kilobytes.
fn shard_of(fs: &MemFs, settings: &[(&str, &str)]) -> Partitions<MemFs, u32> {
    let mut shard = Partitions::new(fs.clone(), DataConfig::small()).unwrap();
    open_another(&mut shard, fs, (P, "p"), keeping(settings), small_log());
    block_on(fs.sync_dir(Path::new(""))).unwrap();
    shard
}

/// The same after a restart, or after the power went.
fn reopened(fs: &MemFs, settings: &[(&str, &str)]) -> Partitions<MemFs, u32> {
    let mut shard = Partitions::new(fs.clone(), DataConfig::small()).unwrap();
    let open = OpenPartition {
        uid: P,
        dir: "p".into(),
        log: small_log(),
        stream: keeping(settings),
        offsets: Arc::new(Offsets::new()),
    };
    block_on(shard.open(open, WALL, at(0))).unwrap();
    shard
}

fn records(subjects: &[&str]) -> Vec<u8> {
    sample::batch(P, subjects, &[b'v'; 100], WALL, None).unwrap()
}

fn expecting(batch: Vec<u8>, of_subject: bool, last: Option<u64>) -> DataOp {
    let DataOp::Produce(mut op) = produce(&[batch]) else {
        unreachable!("a produce")
    };
    op.expect = Some(Box::new(Expect {
        of_subject,
        last: last.map(Offset::new),
    }));
    DataOp::Produce(op)
}

/// Publishes one batch for each list of subjects, a step each, and returns
/// how the last one went.
fn publish(shard: &mut Partitions<MemFs, u32>, batches: &[&[&str]]) -> Option<ErrorCode> {
    let mut last = None;
    for subjects in batches {
        shard.submit(produce(&[records(subjects)]), 1).unwrap();
        last = code(&step(shard, 1)[0].1);
    }
    last
}

/// The offsets that a reader from the start gets.
fn there(shard: &mut Partitions<MemFs, u32>) -> Vec<u64> {
    let mut offsets = Vec::new();
    let mut from = Position::Earliest;
    loop {
        shard.submit(read(from), 2).unwrap();
        let done = settle(shard, 1);
        let read = read_done(&done[0].1);
        assert_eq!(read.failure, None);
        offsets.extend(offsets_in(&read.data));
        if read.next_offset == read.high_watermark {
            offsets.retain(|&at| at >= read.log_start_offset.get());
            return offsets;
        }
        from = Position::Offset(read.next_offset);
    }
}

fn offsets_in(data: &[u8]) -> Vec<u64> {
    let (mut offsets, mut rest) = (Vec::new(), data);
    while let Ok(Decoded::Batch(view, len)) = batch::decode(rest, P, &Limits::DEFAULT) {
        let mut scratch = Vec::new();
        for record in view.records(&mut scratch, &Limits::DEFAULT).unwrap() {
            let delta = record.unwrap().offset_delta;
            offsets.push(view.base_offset().get() + u64::try_from(delta).unwrap());
        }
        rest = &rest[len..];
    }
    offsets
}

fn erase(to: Position, pattern: Option<&str>) -> DataOp {
    DataOp::Erase(EraseOp {
        partition: P,
        to,
        pattern: pattern.map(|pattern| Pattern::new(pattern).unwrap()),
    })
}

fn erased(shard: &mut Partitions<MemFs, u32>, op: DataOp) -> Result<Erased, Failure> {
    shard.submit(op, 3).unwrap();
    let done = step(shard, 2);
    let erased = done.into_iter().find_map(|(_, done)| match done {
        Done::Erased(erased) => Some(erased),
        _ => None,
    });
    erased.expect("an answer")
}

const EU: &str = "orders.eu";
const US: &str = "orders.us";

#[test]
fn the_newest_messages_stay_and_segments_behind_them_go() {
    let fs = MemFs::new();
    let limits = [("max_messages", "5")];
    let mut shard = shard_of(&fs, &limits);
    assert_eq!(publish(&mut shard, &[&[EU][..]; 60]), None);
    assert_eq!(there(&mut shard), [55, 56, 57, 58, 59]);
    let start = shard.served[&P].offsets.start();
    assert_eq!(start, Offset::new(55), "everybody sees it");
    assert_eq!(shard.dropped()[0].messages.overflow, 55);
    let removed = shard.removed()[0];
    assert_eq!(removed.reason, RetentionReason::Cut);
    assert!(removed.segments > 1, "{removed:?}");
    // Several in one step, one of them larger than what was there.
    for _ in 0..3 {
        shard.submit(produce(&[records(&[EU; 3])]), 1).unwrap();
    }
    assert!(
        step(&mut shard, 200_000)
            .iter()
            .all(|(_, done)| code(done).is_none())
    );
    assert_eq!(there(&mut shard).len(), 5);
    assert_eq!(
        publish(&mut shard, &[&[EU; 6]]),
        Some(ErrorCode::BATCH_TOO_LARGE)
    );

    fs.crash();
    let mut shard = reopened(&fs, &limits);
    assert_eq!(there(&mut shard), [64, 65, 66, 67, 68]);
}

#[test]
fn a_full_stream_that_drops_nothing_refuses_and_says_when_to_come_back() {
    let fs = MemFs::new();
    let limits = [("max_messages", "3"), ("overflow", "reject-publish")];
    let mut shard = shard_of(&fs, &limits);
    // All in one step: the second does not fit, the third does.
    for subjects in [&[EU; 2][..], &[EU; 2], &[EU]] {
        shard.submit(produce(&[records(subjects)]), 1).unwrap();
    }
    let done = step(&mut shard, 1);
    let codes: Vec<_> = done.iter().map(|(_, done)| code(done)).collect();
    assert_eq!(codes, [Some(ErrorCode::STREAM_FULL), None, None]);
    let failure = produced(&done[0].1).failure.as_ref().unwrap();
    assert!(failure.retry_after_ms.is_some());
    let full = Some(ErrorCode::STREAM_FULL);
    assert_eq!(publish(&mut shard, &[&[EU]]), full);
    assert_eq!(there(&mut shard), [0, 1, 2]);

    let purged = erased(&mut shard, erase(Position::Offset(Offset::new(2)), None)).unwrap();
    assert_eq!((purged.start, purged.messages), (Offset::new(2), Some(2)));
    assert_eq!(publish(&mut shard, &[&[EU; 2]]), None);
    assert_eq!(publish(&mut shard, &[&[EU]]), full);
    assert_eq!(there(&mut shard), [2, 3, 4]);

    fs.crash();
    let mut shard = reopened(&fs, &limits);
    assert_eq!(there(&mut shard), [2, 3, 4]);
    assert_eq!(publish(&mut shard, &[&[EU]]), full);
}

#[test]
fn a_retry_of_what_was_written_is_no_new_message() {
    let limits = [
        ("max_messages", "1"),
        ("overflow", "reject-publish"),
        ("subject_index", "true"),
    ];
    let mut shard = shard_of(&MemFs::new(), &limits);
    let from = From {
        id: 7,
        epoch: 0,
        sequence: 0,
    };
    let batch = sample::batch(P, &[EU], b"value", WALL, Some(from)).unwrap();
    for _ in 0..2 {
        shard
            .submit(expecting(batch.clone(), true, None), 1)
            .unwrap();
        let done = step(&mut shard, 1);
        assert_eq!(code(&done[0].1), None);
        assert_eq!(produced(&done[0].1).base_offset, Offset::ZERO);
    }
    assert_eq!(there(&mut shard), [0]);
}

#[test]
fn each_subject_keeps_as_many_as_its_rule_says() {
    let fs = MemFs::new();
    let limits = [("subject_limits", "orders.*.status messages=1")];
    let (a, b) = ("orders.a.status", "orders.b.status");
    let mut shard = shard_of(&fs, &limits);
    publish(&mut shard, &[&[a, EU, b], &[a, a, EU], &[EU], &[b]]);
    assert_eq!(there(&mut shard), [1, 4, 5, 6, 7]);
    assert_eq!(shard.dropped()[0].messages.subject, 3);
    fs.crash();
    let mut shard = reopened(&fs, &limits);
    assert_eq!(there(&mut shard), [1, 4, 5, 6, 7]);
    // A reader that comes late is pushed only what is there.
    shard
        .submit(subscribe(9, Position::Earliest, 100, 1 << 20), 9)
        .unwrap();
    let mut pushed = Vec::new();
    for (_, done) in settle(&mut shard, 2) {
        if let Done::Pushed(push) = done {
            pushed.extend(offsets_in(&push.data));
        }
    }
    assert_eq!(pushed, [1, 4, 5, 6, 7]);
    // Without the rule everything stays gone, and nothing more goes.
    let changed = keeping(&[]);
    shard.update_streams(|_| Some(&changed), at(3));
    publish(&mut shard, &[&[a], &[a]]);
    assert_eq!(there(&mut shard), [1, 4, 5, 6, 7, 8, 9]);
}

#[test]
fn messages_too_old_by_their_rule_go_without_a_publish() {
    let fs = MemFs::new();
    let limits = [("subject_limits", "orders.eu age=5000")];
    let mut shard = shard_of(&fs, &limits);
    publish(&mut shard, &[&[EU, US], &[EU]]);
    step(&mut shard, 4000);
    assert_eq!(there(&mut shard), [0, 1, 2]);
    let due = shard.next_deadline().unwrap();
    assert!(due <= at(6000), "{due:?}");
    for ms in [5500, 7000] {
        step(&mut shard, ms);
    }
    assert_eq!(there(&mut shard), [1]);
    // They are looked at in time, and not a step later.
    let mut shard = shard_of(&MemFs::new(), &[("subject_limits", "orders.eu age=500")]);
    publish(&mut shard, &[&[EU]]);
    assert_eq!(shard.next_deadline(), Some(at(1001)));
    step(&mut shard, 1001);
    assert_eq!(there(&mut shard), [0_u64; 0]);
}

#[test]
fn a_stream_follows_new_limits_over_what_it_has() {
    let fs = MemFs::new();
    let mut shard = shard_of(&fs, &[]);
    publish(&mut shard, &[&[EU][..]; 30]);
    let limits = [("subject_limits", "orders.eu messages=2")];
    let changed = keeping(&limits);
    shard.update_streams(|_| Some(&changed), at(1));
    assert!(shard.has_work(at(1)));
    step(&mut shard, 1);
    assert!(!shard.has_work(at(1)), "it read all there is");
    assert_eq!(there(&mut shard), [28, 29]);
    // What it knows by now is enough for other limits, but they need a step.
    let changed = keeping(&[("subject_limits", "orders.eu messages=1")]);
    shard.update_streams(|_| Some(&changed), at(2));
    assert!(shard.has_work(at(2)));
    step(&mut shard, 2);
    assert_eq!(there(&mut shard), [29]);
    // The new limits were not known when the power went.
    fs.crash();
    let mut shard = reopened(&fs, &[("max_messages", "1")]);
    assert_eq!(there(&mut shard), [29]);
}

#[test]
fn a_publish_goes_through_only_if_nobody_came_before() {
    let mut shard = shard_of(&MemFs::new(), &[("subject_index", "true")]);
    let wrong = Some(ErrorCode::WRONG_LAST_OFFSET);
    // Two race with the same expectation, in one step.
    let race = |shard: &mut Partitions<MemFs, u32>, of_subject, last, expected: [_; 2]| {
        for reply in 1..=2 {
            let op = expecting(records(&[EU]), of_subject, last);
            shard.submit(op, reply).unwrap();
        }
        let mut done = step(shard, 1);
        done.sort_by_key(|&(reply, _)| reply);
        assert_eq!(
            done.iter().map(|(_, d)| code(d)).collect::<Vec<_>>(),
            expected
        );
        produced(&done[1].1).last_offset()
    };
    assert_eq!(
        race(&mut shard, true, None, [None, wrong]),
        Some(Offset::ZERO)
    );
    publish(&mut shard, &[&[US, US]]);
    assert_eq!(
        race(&mut shard, true, Some(0), [None, wrong]),
        Some(Offset::new(3))
    );
    assert_eq!(
        race(&mut shard, false, Some(3), [None, wrong]),
        Some(Offset::new(4))
    );
    // What comes in the same step counts, with every message of a batch.
    let before = publish(&mut shard, &[&[EU]]);
    assert_eq!(before, None);
    for (reply, last) in [(1, 5), (2, 7), (3, 9)] {
        let op = expecting(records(&[EU, EU]), true, Some(last));
        shard.submit(op, reply).unwrap();
    }
    let done = step(&mut shard, 1);
    assert!(
        done.iter().all(|(_, done)| code(done).is_none()),
        "{done:?}"
    );
    // Each subject has a last message of its own.
    shard
        .submit(expecting(records(&[US]), true, Some(2)), 1)
        .unwrap();
    assert_eq!(code(&step(&mut shard, 1)[0].1), None);
    // What is gone was not there.
    erased(&mut shard, erase(Position::Latest, Some(EU))).unwrap();
    assert_eq!(
        race(&mut shard, true, None, [None, wrong]),
        Some(Offset::new(13))
    );
    erased(&mut shard, erase(Position::Latest, None)).unwrap();
    let last = race(&mut shard, false, Some(13), [wrong, wrong]);
    assert_eq!(last, None, "the partition is empty");
}

#[test]
fn an_expectation_that_cannot_be_checked_is_refused() {
    let mut shard = shard_of(&MemFs::new(), &[]);
    let mut try_it = |op| {
        shard.submit(op, 1).unwrap();
        code(&step(&mut shard, 1)[0].1)
    };
    let invalid = Some(ErrorCode::INVALID_REQUEST);
    assert_eq!(try_it(expecting(records(&[EU]), true, None)), invalid);
    let DataOp::Produce(mut two) = expecting(records(&[EU]), false, None) else {
        unreachable!("a produce")
    };
    two.batches.extend(records(&[EU]));
    two.count = 2;
    assert_eq!(try_it(DataOp::Produce(two)), invalid);
    assert_eq!(try_it(expecting(records(&[EU]), false, None)), None);
    let mut shard = shard_of(&MemFs::new(), &[("subject_index", "true")]);
    shard
        .submit(expecting(records(&[EU, US]), true, None), 1)
        .unwrap();
    assert_eq!(code(&step(&mut shard, 1)[0].1), invalid);
}

#[test]
fn a_purge_takes_what_it_names_for_good() {
    let fs = MemFs::new();
    let mut shard = shard_of(&fs, &[]);
    publish(&mut shard, &[&[EU, US], &[EU, US], &[US]]);
    let to = Position::Offset(Offset::new(3));
    let purged = erased(&mut shard, erase(to, Some("orders.eu"))).unwrap();
    assert_eq!((purged.start, purged.below), (Offset::ZERO, Offset::new(3)));
    assert_eq!(purged.messages, None, "nobody counts them");
    assert_eq!(there(&mut shard), [1, 3, 4]);
    publish(&mut shard, &[&[EU]]);
    assert_eq!(there(&mut shard), [1, 3, 4, 5]);

    fs.crash();
    let mut shard = reopened(&fs, &[]);
    assert_eq!(there(&mut shard), [1, 3, 4, 5]);
    erased(&mut shard, erase(to, None)).unwrap();
    assert_eq!(there(&mut shard), [3, 4, 5]);
    shard.submit(read(Position::Timestamp(WALL)), 1).unwrap();
    let done = settle(&mut shard, 3);
    assert_eq!(read_done(&done[0].1).failure, None);
    fs.crash();
    let mut shard = reopened(&fs, &[]);
    assert_eq!(there(&mut shard), [3, 4, 5]);
    let past = erased(&mut shard, erase(Position::Offset(Offset::new(9)), None));
    assert_eq!(past.unwrap_err().code, ErrorCode::OFFSET_OUT_OF_RANGE);
}

#[test]
fn a_purge_that_cannot_be_written_takes_nothing() {
    let fs = MemFs::new();
    let mut shard = shard_of(&fs, &[]);
    publish(&mut shard, &[&[EU, US]]);
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    let failed = erased(&mut shard, erase(Position::Latest, None));
    assert_eq!(failed.unwrap_err().code, ErrorCode::STORAGE_ERROR);
    assert_eq!(there(&mut shard), [0, 1]);
    erased(&mut shard, erase(Position::Latest, None)).unwrap();
    assert_eq!(there(&mut shard), [0_u64; 0]);
}

/// What a purge set out from is there again if it fails: the limits, or that
/// the partition has none to follow.
#[test]
fn a_purge_that_failed_leaves_the_limits_as_they_were() {
    for (limits, there_after) in [(&[("max_messages", "3")][..], 3), (&[], 6)] {
        let fs = MemFs::new();
        let mut shard = shard_of(&fs, limits);
        publish(&mut shard, &[&[EU]]);
        fs.faults().fail_next_sync(std::io::ErrorKind::Other);
        let failed = erased(&mut shard, erase(Position::Latest, None));
        assert_eq!(failed.unwrap_err().code, ErrorCode::STORAGE_ERROR);
        let keeps = shard.served[&P].keeper.is_some();
        assert_eq!(keeps, !limits.is_empty());
        publish(&mut shard, &[&[EU][..]; 5]);
        assert_eq!(there(&mut shard).len(), there_after);
    }
}

/// Bytes are counted like messages: those that were appended in the same step
/// too, and a batch that was cut takes its share.
#[test]
fn a_stream_is_full_at_its_bytes_and_messages() {
    let full = Some(ErrorCode::STREAM_FULL);
    let batch = records(&[EU; 3]).len();
    let bytes = (3 * batch).to_string();
    let reject = ("overflow", "reject-publish");
    for limits in [
        [("max_bytes", bytes.as_str()), reject],
        [("max_messages", "9"), reject],
    ] {
        let fs = MemFs::new();
        let mut shard = shard_of(&fs, &limits);
        assert_eq!(publish(&mut shard, &[&[EU; 3]]), None);
        for reply in 1..=3 {
            shard.submit(produce(&[records(&[EU; 3])]), reply).unwrap();
        }
        let mut done = step(&mut shard, 1);
        done.sort_by_key(|&(reply, _)| reply);
        let codes: Vec<_> = done.iter().map(|(_, done)| code(done)).collect();
        assert_eq!(codes, [None, None, full], "{limits:?}");
        assert_eq!(there(&mut shard).len(), 9);
        // Room for one more message is no room for a batch of three.
        erased(&mut shard, erase(Position::Offset(Offset::new(1)), None)).unwrap();
        fs.crash();
        let mut shard = reopened(&fs, &limits);
        assert_eq!(publish(&mut shard, &[&[EU; 3]]), full);
        assert_eq!(publish(&mut shard, &[&[EU]]), {
            let fits = limits[0].0 == "max_messages" || records(&[EU]).len() <= batch / 3;
            if fits { None } else { full }
        });
    }
}

/// The subjects of batches that are not committed yet count, each once.
#[test]
fn a_partition_knows_only_so_many_subjects() {
    let mut shard = shard_of(&MemFs::new(), &[("subject_index", "true")]);
    let too_many = Some(ErrorCode::TOO_MANY_SUBJECTS);
    publish(&mut shard, &[&["orders.a", "orders.b"]]);
    let batches = [
        (&["orders.a", "orders.b", "orders.a", "orders.b"][..], None),
        (&["orders.c"], None),
        (&["orders.d", "orders.e"], too_many),
        (&["orders.d"], None),
        (&["orders.d", "orders.a"], None),
        (&["orders.e"], too_many),
    ];
    for (reply, (subjects, _)) in batches.iter().enumerate() {
        let op = produce(&[records(subjects)]);
        shard.submit(op, u32::try_from(reply).unwrap()).unwrap();
    }
    let mut done = step(&mut shard, 1);
    done.sort_by_key(|&(reply, _)| reply);
    let codes = done.iter().map(|(_, done)| code(done));
    let expected = batches.iter().map(|&(_, code)| code);
    assert_eq!(codes.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
    assert_eq!(publish(&mut shard, &[&["orders.e"]]), too_many);
    assert_eq!(publish(&mut shard, &[&["orders.d"]]), None);
    // Subjects that nobody asks for are not counted.
    let mut shard = shard_of(&MemFs::new(), &[("max_messages", "100")]);
    let many: Vec<_> = (0..9).map(|at| format!("orders.{at}")).collect();
    let many: Vec<_> = many.iter().map(String::as_str).collect();
    assert_eq!(publish(&mut shard, &[&many]), None);
}

/// A partition that has yet to read what its new limits need cannot say what
/// the last message of a subject is.
#[test]
fn an_expectation_waits_for_new_limits() {
    let mut shard = shard_of(&MemFs::new(), &[]);
    publish(&mut shard, &[&[EU][..]; 3]);
    let changed = keeping(&[("subject_index", "true")]);
    shard.update_streams(|_| Some(&changed), at(1));
    let op = || expecting(records(&[EU]), true, Some(2));
    shard.submit(op(), 1).unwrap();
    let purge = erased(&mut shard, erase(Position::Latest, Some(EU)));
    let purge = purge.unwrap_err();
    assert!(purge.message.contains("still reading"), "{purge:?}");
    shard.submit(op(), 1).unwrap();
    assert_eq!(code(&step(&mut shard, 2)[0].1), None);
    // The same with nothing but the publish.
    let mut shard = shard_of(&MemFs::new(), &[]);
    publish(&mut shard, &[&[EU][..]; 3]);
    shard.update_streams(|_| Some(&changed), at(1));
    shard.submit(op(), 1).unwrap();
    let done = step(&mut shard, 1);
    let failure = produced(&done[0].1).failure.as_ref().unwrap();
    assert!(failure.message.contains("still reading"), "{failure:?}");
}

/// With a rule on the age of messages, what is there after a crash depends on
/// when they were looked at, so the file says it whenever messages go.
#[test]
fn what_goes_by_age_is_written_down() {
    let fs = MemFs::new();
    let limits = [
        ("subject_limits", "orders.eu age=5000"),
        ("max_messages", "9"),
    ];
    let mut shard = shard_of(&fs, &limits);
    publish(&mut shard, &[&[EU]]);
    step(&mut shard, 4000);
    fs.faults().fail_next_sync(std::io::ErrorKind::Other);
    step(&mut shard, 7000);
    assert_eq!(shard.retention_errors(), 1);
    assert_eq!(there(&mut shard), [0_u64; 0]);
    // It is written with the next step, and the next look has time.
    step(&mut shard, 7001);
    assert_eq!(shard.retention_errors(), 1);
    assert!(shard.next_deadline().unwrap() >= at(8000));
}

/// A publish does not wait for the file of the cut: reading the log tells the
/// same, and only much of that is worth a write.
#[test]
fn a_publish_does_not_write_the_cut() {
    let written = |fs: &MemFs| {
        block_on(async {
            let path = Path::new("p/cut.state");
            let file = fs.open(path, OpenMode::Existing).await.unwrap();
            let size = usize::try_from(file.size().await.unwrap()).unwrap();
            let (read, bytes) = file.read_at(vec![0; size], 0).await;
            read.unwrap();
            bytes
        })
    };
    for (limits, left) in [
        (&[("subject_limits", "orders.eu messages=2")][..], 2),
        (
            &[
                ("subject_limits", "orders.eu age=5000"),
                ("max_messages", "9"),
            ],
            6,
        ),
    ] {
        let fs = MemFs::new();
        let mut shard = shard_of(&fs, limits);
        publish(&mut shard, &[&[EU]]);
        let before = written(&fs);
        publish(&mut shard, &[&[EU][..]; 5]);
        assert_eq!(there(&mut shard).len(), left);
        assert_eq!(written(&fs), before);
    }
}

/// The bytes of a batch are shared by its messages.
#[test]
fn a_subject_keeps_as_many_bytes_as_its_rule_says() {
    let bytes = records(&[EU; 3]).len();
    let rule = format!("orders.eu bytes={bytes}");
    let mut shard = shard_of(&MemFs::new(), &[("subject_limits", &rule)]);
    publish(&mut shard, &[&[EU; 3], &[EU; 3]]);
    assert_eq!(there(&mut shard), [3, 4, 5]);
}

/// Batches that a full disk took back were never there: what was expected of
/// them in the same step is not known until the next.
#[test]
fn an_expectation_does_not_count_on_what_a_full_disk_took_back() {
    let mut config = DataConfig::small();
    config.space.reserve_percent = 0;
    let mut unsure = 0;
    for extra in (0..6_000).step_by(97) {
        let fs = MemFs::new();
        let mut shard = Partitions::new(fs.clone(), config).unwrap();
        let view = keeping(&[("subject_index", "true")]);
        open_another(&mut shard, &fs, (P, "p"), view, small_log());
        fs.set_capacity(Some(fs.used_bytes() + extra));
        for round in 0..40 {
            let next = shard.served[&P].partition.log().next_offset().get();
            let before = 1 + round % 25;
            for _ in 0..before {
                shard.submit(produce(&[records(&[EU])]), 1).unwrap();
            }
            let last = next + before - 1;
            shard
                .submit(expecting(records(&[EU]), true, Some(last)), 2)
                .unwrap();
            let done = step(&mut shard, round + 1);
            let asked = done.iter().find(|(reply, _)| *reply == 2).unwrap();
            let answer = produced(&asked.1);
            match &answer.failure {
                None => assert_eq!(answer.base_offset.get(), last + 1),
                Some(failure) => {
                    unsure += u32::from(failure.message.contains("still reading"));
                    break;
                }
            }
        }
    }
    assert!(unsure > 0, "no batch was taken back before it was asked");
}

#[test]
fn a_cut_that_cannot_be_read_is_reported() {
    let fs = MemFs::new();
    let mut shard = shard_of(&fs, &[]);
    publish(&mut shard, &[&[EU, US]]);
    erased(&mut shard, erase(Position::Latest, Some(US))).unwrap();
    drop(shard);
    block_on(async {
        let path = Path::new("p/cut.state");
        let file = fs.open(path, OpenMode::Existing).await.unwrap();
        file.write_at(vec![0xff; 4], 30).await.0.unwrap();
        file.sync_data().await.unwrap();
    });
    let mut shard = reopened(&fs, &[]);
    let notices: Vec<_> = shard.take_notices().collect();
    assert!(notices[0].is_warning());
    let said = notices[0].to_string();
    assert!(said.contains("cut.state cannot be used"), "{said}");
    assert_eq!(there(&mut shard), [0, 1]);
}
