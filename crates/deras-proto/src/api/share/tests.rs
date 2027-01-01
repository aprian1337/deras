// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use proptest::sample::select;

use super::*;
use crate::api::tests::{StatusSpec, credits, encoded, round_trip, status, status_spec, text};
use crate::api::{ConfigSource, Message, Request};

#[test]
fn verdicts_and_starts_carry_their_payload_after_the_variant() {
    let settle = |verdict| {
        let settlements = [Settlement::new(Offset::new(7), 2, 3, verdict)];
        let request = SettleRequest::new(
            PartitionUid::new(0),
            SubscriptionUid::new(0),
            List::new(&settlements),
            None,
        );
        let meta = encoded(&request);
        // After two IDs, a count of one, an offset, a count and an attempt;
        // before no capacity and no tags.
        meta[16 + 16 + 1 + 8 + 4 + 4..meta.len() - 2].to_vec()
    };
    assert_eq!(settle(Verdict::Ack), [0]);
    assert_eq!(settle(Verdict::AckThrough), [1]);
    assert_eq!(settle(Verdict::Nack(None)), [2, 0]);
    let delay = [2, 1, 0x88, 0x13, 0, 0, 0, 0, 0, 0];
    assert_eq!(settle(Verdict::Nack(Some(5000))), delay);
    assert_eq!(settle(Verdict::Release), [3]);
    assert_eq!(settle(Verdict::Reject(None)), [4, 0]);
    assert_eq!(settle(Verdict::Reject(Some("no"))), [4, 1, 2, b'n', b'o']);
    assert_eq!(settle(Verdict::Touch(None)), [5, 0]);
    assert_eq!(settle(Verdict::Touch(Some(1))), [5, 1, 1, 0, 0, 0]);

    let start = |start| {
        let request = CreateSubscriptionRequest::new(
            StreamUid::new(0),
            "",
            SubscriptionMode::Exclusive,
            None,
            start,
            List::default(),
            RequestToken::new(0),
        );
        let meta = encoded(&request);
        assert_eq!(meta[17], 3, "the mode");
        meta[19..meta.len() - 1 - 16 - 1].to_vec()
    };
    assert_eq!(start(SubscriptionStart::Earliest), [0]);
    assert_eq!(start(SubscriptionStart::Latest), [1]);
    let time = [2, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    assert_eq!(start(SubscriptionStart::Timestamp(-1)), time);
}

#[test]
fn values_the_protocol_does_not_define_are_out_of_range() {
    let settlements = [Settlement::new(Offset::new(0), 1, 1, Verdict::Release)];
    let mut meta = encoded(&SettleRequest::new(
        PartitionUid::new(0),
        SubscriptionUid::new(0),
        List::new(&settlements),
        None,
    ));
    let at = meta.len() - 3;
    assert_eq!(meta[at], 3);
    meta[at] = 6;
    assert_eq!(
        SettleRequest::decode(&meta),
        Err(MessageError::OutOfRange {
            field: "Settlement.verdict",
            value: 6
        })
    );
    let mut meta = encoded(&CreateSubscriptionRequest::new(
        StreamUid::new(0),
        "",
        SubscriptionMode::Shared,
        None,
        SubscriptionStart::Latest,
        List::default(),
        RequestToken::new(0),
    ));
    meta[19] = 3;
    assert_eq!(
        CreateSubscriptionRequest::decode(&meta),
        Err(MessageError::OutOfRange {
            field: "CreateSubscriptionRequest.start",
            value: 3
        })
    );
    meta[17] = 5;
    assert_eq!(
        CreateSubscriptionRequest::decode(&meta),
        Err(MessageError::OutOfRange {
            field: "CreateSubscriptionRequest.mode",
            value: 5
        })
    );
}

#[test]
fn a_settlement_may_skip_the_reply_and_no_other_request_here() {
    let (partition, subscription) = (PartitionUid::new(1), SubscriptionUid::new(2));
    let settle = SettleRequest::new(partition, subscription, List::default(), None);
    assert!(Request::Settle(settle).allows_no_reply());
    let consume = ConsumeRequest::new(partition, subscription, Credits::new(1, 1), 0);
    assert!(!Request::Consume(consume).allows_no_reply());
}

/// A verdict whose reason is owned.
#[derive(Clone, Debug)]
enum VerdictSpec {
    Plain(Verdict<'static>),
    Reject(String),
}

fn verdict() -> impl Strategy<Value = VerdictSpec> {
    prop_oneof![
        select(vec![Verdict::Ack, Verdict::AckThrough, Verdict::Release])
            .prop_map(VerdictSpec::Plain),
        option::of(any::<u64>()).prop_map(|ms| VerdictSpec::Plain(Verdict::Nack(ms))),
        option::of(any::<u32>()).prop_map(|ms| VerdictSpec::Plain(Verdict::Touch(ms))),
        Just(VerdictSpec::Plain(Verdict::Reject(None))),
        text().prop_map(VerdictSpec::Reject),
    ]
}

fn start() -> impl Strategy<Value = SubscriptionStart> {
    prop_oneof![
        Just(SubscriptionStart::Earliest),
        Just(SubscriptionStart::Latest),
        any::<i64>().prop_map(SubscriptionStart::Timestamp),
    ]
}

fn mode() -> impl Strategy<Value = SubscriptionMode> {
    select(SubscriptionMode::ALL)
}

fn partition() -> impl Strategy<Value = SubscriptionPartition> {
    let ids = (any::<u128>(), any::<u32>(), any::<u64>());
    (ids, any::<[u64; 4]>(), any::<u32>()).prop_map(|((uid, index, oldest), n, consumers)| {
        SubscriptionPartition::new(
            PartitionUid::new(uid),
            index,
            Offset::new(oldest),
            n[0],
            n[1],
            n[2],
            n[3],
            consumers,
        )
    })
}

/// Checks a round trip of each response that carries a description.
fn check_descriptions(status_spec: &StatusSpec, description: Option<SubscriptionDescription<'_>>) {
    let status = status(status_spec);
    let mut meta = Vec::new();
    round_trip(
        CreateSubscriptionResponse::new(status, description),
        &mut meta,
    );
    let mut meta = Vec::new();
    round_trip(
        AlterSubscriptionResponse::new(status, description),
        &mut meta,
    );
    let troubles = [SubscriptionTrouble::new(
        3,
        Some(ErrorCode::STREAM_FULL),
        7,
        1_700_000_000_000,
    )];
    for troubles in [None, Some(List::new(&troubles))] {
        let mut meta = Vec::new();
        let mut response = DescribeSubscriptionResponse::new(status, description);
        response.troubles = troubles;
        round_trip(response, &mut meta);
    }
    let mut meta = Vec::new();
    round_trip(DeleteSubscriptionResponse::new(status), &mut meta);
}

proptest! {
    #[test]
    fn subscription_requests_round_trip(
        ids in (any::<u128>(), any::<u64>(), any::<u128>()),
        name in text(),
        mode in mode(),
        filter in option::of(text()),
        start in start(),
        settings in vec((text(), option::of(text())), 0..3),
    ) {
        let (stream, epoch, token) =
            (StreamUid::new(ids.0), ids.1, RequestToken::new(ids.2));
        let set: Vec<_> = settings
            .iter()
            .map(|(name, value)| ConfigEntry::new(name, value.as_deref().unwrap_or("")))
            .collect();
        let mut meta = Vec::new();
        round_trip(
            CreateSubscriptionRequest::new(
                stream, &name, mode, filter.as_deref(), start, List::new(&set), token,
            ),
            &mut meta,
        );
        let changes: Vec<_> = settings
            .iter()
            .map(|(name, value)| ConfigChange::new(name, value.as_deref()))
            .collect();
        let mut meta = Vec::new();
        round_trip(
            AlterSubscriptionRequest::new(
                stream, &name, epoch, List::new(&changes), filter.as_deref(), token,
            ),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(DeleteSubscriptionRequest::new(stream, &name, token), &mut meta);
        let by_name = StreamRef::Name(filter.as_deref().unwrap_or("orders"));
        for stream in [StreamRef::Uid(stream), by_name] {
            let mut meta = Vec::new();
            round_trip(DescribeSubscriptionRequest::new(stream, &name), &mut meta);
            let mut meta = Vec::new();
            round_trip(ListSubscriptionsRequest::new(stream), &mut meta);
        }
    }

    #[test]
    fn subscription_responses_round_trip(
        status_spec in status_spec(),
        found in any::<bool>(),
        ids in (any::<u128>(), any::<u128>(), any::<u64>()),
        name in text(),
        mode in mode(),
        filter in option::of(text()),
        start in start(),
        settings in vec((text(), text(), select(ConfigSource::ALL)), 0..3),
        partitions in vec(partition(), 0..3),
        members in vec((any::<u128>(), option::of(text()), vec(any::<u32>(), 0..3)), 0..3),
    ) {
        let configs: Vec<_> = settings
            .iter()
            .map(|(name, value, source)| ConfigValue::new(name, value, *source))
            .collect();
        let members: Vec<_> = members
            .iter()
            .map(|(id, instance, has)| {
                GroupMember::new(MemberId::new(*id), instance.as_deref(), List::new(has))
            })
            .collect();
        let uid = SubscriptionUid::new(ids.0);
        let description = SubscriptionDescription::new(
            &name,
            uid,
            StreamUid::new(ids.1),
            ids.2,
            mode,
            filter.as_deref(),
            start,
            List::new(&configs),
            List::new(&partitions),
            List::new(&members),
        );
        check_descriptions(&status_spec, found.then_some(description));
        let summaries: Vec<_> = partitions
            .iter()
            .map(|p| {
                SubscriptionSummary::new(
                    &name, uid, ids.2, mode, p.backlog, p.in_flight, p.consumers,
                )
            })
            .collect();
        let mut meta = Vec::new();
        round_trip(
            ListSubscriptionsResponse::new(status(&status_spec), List::new(&summaries)),
            &mut meta,
        );
    }

    #[test]
    fn consumer_messages_round_trip(
        ids in (any::<u128>(), any::<u128>()),
        status_spec in status_spec(),
        capacity in credits(),
        numbers in any::<[u32; 3]>(),
        ranges in vec((any::<u64>(), any::<u32>(), any::<u32>(), verdict()), 0..4),
        consumer in option::of(any::<u32>()),
        member in option::of(any::<u64>()),
        place in option::of(any::<(u32, u32)>()),
    ) {
        let (partition, subscription) =
            (PartitionUid::new(ids.0), SubscriptionUid::new(ids.1));
        let mut meta = Vec::new();
        let mut consume = ConsumeRequest::new(partition, subscription, capacity, numbers[0]);
        consume.member = member;
        round_trip(consume, &mut meta);
        let mut meta = Vec::new();
        round_trip(ConsumeResponse::new(status(&status_spec)), &mut meta);
        let deliveries: Vec<_> = ranges
            .iter()
            .map(|r| Delivery::new(Offset::new(r.0), r.1, r.2, r.2 / 2))
            .collect();
        let mut meta = Vec::new();
        let mut push = ConsumePush::new(
            partition, numbers[0], numbers[1], numbers[2], List::new(&deliveries),
        );
        push.place = place.map(|(consumers, place)| ConsumerPlace::new(consumers, place));
        round_trip(push, &mut meta);
        let settlements: Vec<_> = ranges
            .iter()
            .map(|(offset, count, attempt, verdict)| {
                let verdict = match verdict {
                    VerdictSpec::Plain(verdict) => *verdict,
                    VerdictSpec::Reject(reason) => Verdict::Reject(Some(reason)),
                };
                Settlement::new(Offset::new(*offset), *count, *attempt, verdict)
            })
            .collect();
        let capacity = consumer.map(|id| ConsumerCapacity::new(RequestId::new(id), capacity));
        let mut meta = Vec::new();
        round_trip(
            SettleRequest::new(partition, subscription, List::new(&settlements), capacity),
            &mut meta,
        );
        let lost: Vec<_> = ranges
            .iter()
            .map(|r| OffsetRange::new(Offset::new(r.0), r.1))
            .collect();
        let mut meta = Vec::new();
        round_trip(SettleResponse::new(status(&status_spec), List::new(&lost)), &mut meta);
        for to in [
            SubscriptionStart::Earliest,
            SubscriptionStart::Latest,
            SubscriptionStart::Timestamp(i64::from(numbers[0])),
        ] {
            let mut meta = Vec::new();
            round_trip(PurgeSubscriptionRequest::new(partition, subscription, to), &mut meta);
        }
        let mut meta = Vec::new();
        round_trip(PurgeSubscriptionResponse::new(status(&status_spec), numbers[1].into()), &mut meta);
    }
}
