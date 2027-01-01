// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subscriptions and their consumers, end to end.

use deras_proto::api::{
    AlterSubscriptionRequest, ConfigChange, ConfigEntry, ConfigSource, ConsumeRequest,
    ConsumerCapacity, CreateSubscriptionRequest, DeleteSubscriptionRequest, Delivery,
    DescribeSubscriptionRequest, ListSubscriptionsRequest, PurgeSubscriptionRequest, Push,
    SettleRequest, Settlement, SubscriptionMode, SubscriptionStart, Verdict,
};

use super::*;
use crate::engine::Standing;

impl Client {
    pub(super) fn subscribe_to(
        &mut self,
        stream: StreamUid,
        name: &str,
        mode: SubscriptionMode,
        configs: &[ConfigEntry<'_>],
    ) -> Got {
        let token = u128::from(self.next_id) + 1000;
        self.send(
            Flags::EMPTY,
            &CreateSubscriptionRequest::new(
                stream,
                name,
                mode,
                None,
                SubscriptionStart::Earliest,
                List::new(configs),
                RequestToken::new(token),
            ),
            &[],
        );
        self.run();
        self.one()
    }

    pub(super) fn consume(
        &mut self,
        partition: PartitionUid,
        sub: SubscriptionUid,
        records: u32,
    ) -> u32 {
        let capacity = Credits::new(records, 1 << 20);
        self.send(
            Flags::EMPTY,
            &ConsumeRequest::new(partition, sub, capacity, 30_000),
            &[],
        )
    }

    /// Cancels a `Consume`.
    fn cancel(&mut self, consumer: u32) {
        let header = Header::cancel(ApiKey::CONSUME, RequestId::new(consumer));
        let input = header.encode(0, 0).unwrap();
        self.session.receive(at(self.now), &input, &mut self.out);
    }

    pub(super) fn settle(
        &mut self,
        flags: Flags,
        (partition, sub): (PartitionUid, SubscriptionUid),
        settlements: &[Settlement<'_>],
        capacity: Option<ConsumerCapacity>,
    ) -> u32 {
        let settlements = List::new(settlements);
        let request = SettleRequest::new(partition, sub, settlements, capacity);
        self.send(flags, &request, &[])
    }
}

pub(super) fn created(got: &Got) -> SubscriptionUid {
    let Response::CreateSubscription(created) = got.response() else {
        panic!("{got:?}");
    };
    created.subscription.unwrap().subscription_uid
}

/// What a push hands out: the first offset, count and attempt of each run.
pub(super) fn handed(got: &Got) -> Vec<(u64, u32, u32)> {
    assert_eq!(got.header.kind, Kind::Push);
    let Push::Consume(push) = Push::decode(got.header.api_key, 0, &got.meta).unwrap() else {
        panic!("{got:?}");
    };
    let run = |d: Delivery| (d.base_offset.get(), d.count, d.attempt);
    push.deliveries.iter().map(run).collect()
}

pub(super) fn acked(offset: u64, count: u32, attempt: u32) -> Settlement<'static> {
    Settlement::new(Offset::new(offset), count, attempt, Verdict::Ack)
}

#[test]
fn a_subscription_is_created_changed_described_and_deleted() {
    let mut client = client_on(0, limits());
    let (stream, _) = client.create("orders", "orders.>", 2);
    let configs = [ConfigEntry::new("max_deliveries", "3")];
    let got = client.subscribe_to(stream, "work", SubscriptionMode::KeyShared, &configs);
    let uid = created(&got);
    assert!(client.node.view().named("orders.dlq").is_some());
    let again = client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]);
    assert_eq!(again.code(), ErrorCode::SUBSCRIPTION_EXISTS);

    let describe = |client: &mut Client, name: &str| {
        let request = DescribeSubscriptionRequest::new(StreamRef::Name("orders"), name);
        client.send(Flags::EMPTY, &request, &[]);
        client.one()
    };
    let got = describe(&mut client, "work");
    let Response::DescribeSubscription(described) = got.response() else {
        panic!("{got:?}");
    };
    let described = described.subscription.unwrap();
    assert_eq!(described.subscription_uid, uid);
    assert_eq!(described.mode, SubscriptionMode::KeyShared);
    assert_eq!((described.epoch, described.partitions.len()), (1, 2));
    let limit = |configs: List<'_, deras_proto::api::ConfigValue<'_>>| {
        let found = configs.iter().find(|c| c.name == "max_deliveries").unwrap();
        (found.value.to_owned(), found.source)
    };
    assert_eq!(
        limit(described.configs),
        ("3".into(), ConfigSource::Subscription)
    );

    let changes = [ConfigChange::new("max_deliveries", None)];
    let request = AlterSubscriptionRequest::new(
        stream,
        "work",
        1,
        List::new(&changes),
        Some("orders.eu.>, orders.us"),
        RequestToken::new(77),
    );
    client.send(Flags::EMPTY, &request, &[]);
    client.run();
    let got = client.one();
    let Response::AlterSubscription(altered) = got.response() else {
        panic!("{got:?}");
    };
    let altered = altered.subscription.unwrap();
    assert_eq!(altered.epoch, 2);
    assert_eq!(altered.filter, Some("orders.eu.>,orders.us"));
    assert_eq!(limit(altered.configs), ("10".into(), ConfigSource::Default));

    let list = |client: &mut Client, stream: StreamRef<'_>| {
        client.send(Flags::EMPTY, &ListSubscriptionsRequest::new(stream), &[]);
        client.one()
    };
    let got = list(&mut client, StreamRef::Uid(stream));
    let Response::ListSubscriptions(listed) = got.response() else {
        panic!("{got:?}");
    };
    let listed: Vec<_> = listed.subscriptions.iter().collect();
    assert_eq!(listed.len(), 1);
    assert_eq!((listed[0].name, listed[0].epoch), ("work", 2));
    let nowhere = list(&mut client, StreamRef::Name("nope"));
    assert_eq!(nowhere.code(), ErrorCode::UNKNOWN_STREAM);

    let delete = DeleteSubscriptionRequest::new(stream, "work", RequestToken::new(78));
    for _ in 0..2 {
        client.send(Flags::EMPTY, &delete, &[]);
        client.run();
        let got = client.one();
        assert_eq!(got.code(), ErrorCode::NONE, "a retry too");
        assert_eq!(got.header.api_key, ApiKey::DELETE_SUBSCRIPTION);
    }
    let gone = describe(&mut client, "work");
    assert_eq!(gone.code(), ErrorCode::UNKNOWN_SUBSCRIPTION);
}

#[test]
fn every_mode_and_start_is_kept() {
    let mut client = client_on(0, limits());
    let (stream, _) = client.create("orders", "orders.>", 1);
    let starts = [
        SubscriptionStart::Earliest,
        SubscriptionStart::Latest,
        SubscriptionStart::Timestamp(7),
    ];
    for (n, &mode) in SubscriptionMode::ALL.iter().enumerate() {
        let start = starts[n % starts.len()];
        let name = format!("work-{n}");
        let request = CreateSubscriptionRequest::new(
            stream,
            &name,
            mode,
            None,
            start,
            List::default(),
            RequestToken::new(n as u128 + 1),
        );
        client.send(Flags::EMPTY, &request, &[]);
        client.run();
        let got = client.one();
        let Response::CreateSubscription(created) = got.response() else {
            panic!("{got:?}");
        };
        let created = created.subscription.unwrap();
        assert_eq!((created.mode, created.start), (mode, start));
    }
}

#[test]
fn every_verdict_is_taken() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 1);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Failover, &[]));
    let verdicts = [
        Verdict::Touch(Some(1000)),
        Verdict::Nack(Some(5)),
        Verdict::Release,
        Verdict::AckThrough,
        Verdict::Reject(None),
    ];
    // Nothing is out, so each is told so, and none is refused as unknown.
    for verdict in verdicts {
        let settlement = Settlement::new(Offset::ZERO, 1, 1, verdict);
        client.settle(Flags::EMPTY, (parts[0], uid), &[settlement], None);
        client.run();
        let code = client.one().response().status().code;
        assert_eq!(code, ErrorCode::LOCK_LOST, "{verdict:?}");
    }
}

#[test]
fn a_consumer_takes_messages_and_settles_them_on_any_shard() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 2);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    let (here, there) = if client.shard_of(parts[0]) == ShardId::new(0) {
        (parts[0], parts[1])
    } else {
        (parts[1], parts[0])
    };
    client.consume(there, uid, 10);
    let (code, message, hint) = client.one().status();
    assert_eq!(
        (code, hint),
        (ErrorCode::WRONG_SHARD, Some(ShardId::new(1)))
    );
    assert!(message.unwrap().contains("Consume"));

    let consumer = client.consume(here, uid, 3);
    client.run();
    assert_eq!(client.one().code(), ErrorCode::NONE);
    client.produce(here, &[orders(here, 5)]);
    client.run();
    let got = client.take();
    assert_eq!(got.len(), 2);
    assert_eq!(base_offset(&got[0]), Offset::ZERO);
    assert_eq!(handed(&got[1]), [(0, 3, 1)]);
    assert_eq!(got[1].header.request_id, RequestId::new(consumer));
    let cut = batch::decode(&got[1].data, here, &batch::Limits::DEFAULT);
    let Ok(batch::Decoded::Batch(view, _)) = cut else {
        panic!("{cut:?}");
    };
    assert_eq!(view.record_count(), 3);

    // With an answer, and then without one but with more room.
    client.settle(Flags::EMPTY, (here, uid), &[acked(0, 2, 1)], None);
    client.run();
    let got = client.take();
    assert_eq!(got.len(), 2, "{got:?}");
    let answer = got
        .iter()
        .find(|got| got.header.kind != Kind::Push)
        .unwrap();
    assert_eq!(answer.code(), ErrorCode::NONE);
    let push = got
        .iter()
        .find(|got| got.header.kind == Kind::Push)
        .unwrap();
    assert_eq!(handed(push), [(3, 2, 1)]);
    let more = ConsumerCapacity::new(RequestId::new(consumer), Credits::new(100, 1 << 20));
    client.settle(Flags::NO_REPLY, (here, uid), &[acked(2, 1, 1)], Some(more));
    client.produce(here, &[orders(here, 20)]);
    client.run();
    let got = client.take();
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(handed(&got[1]), [(5, 20, 1)]);

    // What was settled before, or never went out, is named.
    client.settle(
        Flags::EMPTY,
        (here, uid),
        &[acked(1, 3, 1), acked(40, 2, 1)],
        None,
    );
    client.run();
    let got = client.one();
    let Response::Settle(settled) = got.response() else {
        panic!("{got:?}");
    };
    assert_eq!(settled.status.code, ErrorCode::LOCK_LOST);
    let lost: Vec<_> = settled
        .lost
        .iter()
        .map(|r| (r.base_offset.get(), r.count))
        .collect();
    assert_eq!(lost, [(1, 2), (40, 2)]);

    // Another shard's partition is settled over the rings.
    client.settle(Flags::EMPTY, (there, uid), &[acked(0, 1, 1)], None);
    client.run();
    assert_eq!(client.one().response().status().code, ErrorCode::LOCK_LOST);

    // A cancel gives back what the consumer holds.
    client.cancel(consumer);
    client.run();
    assert_eq!(client.one().code(), ErrorCode::CANCELLED);
    client.consume(here, uid, 100);
    client.run();
    let got = client.take();
    assert_eq!(handed(&got[1]), [(4, 1, 2), (5, 20, 2)], "by batch");
}

#[test]
fn a_subscription_is_purged_from_any_shard() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 2);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    let purge = |client: &mut Client, partition, uid| {
        let to = SubscriptionStart::Latest;
        client.send(
            Flags::EMPTY,
            &PurgeSubscriptionRequest::new(partition, uid, to),
            &[],
        );
        client.run();
        let got = client.one();
        let Response::PurgeSubscription(purged) = got.response() else {
            panic!("{got:?}");
        };
        (purged.status.code, purged.purged)
    };
    for partition in parts.clone() {
        client.produce(partition, &[orders(partition, 5)]);
        client.run();
        client.take();
        assert_eq!(purge(&mut client, partition, uid), (ErrorCode::NONE, 5));
        assert_eq!(purge(&mut client, partition, uid), (ErrorCode::NONE, 0));
    }
    for (partition, uid, code) in [
        (
            parts[0],
            SubscriptionUid::new(99),
            ErrorCode::UNKNOWN_SUBSCRIPTION,
        ),
        (PartitionUid::new(99), uid, ErrorCode::UNKNOWN_PARTITION),
    ] {
        let to = SubscriptionStart::Latest;
        client.send(
            Flags::EMPTY,
            &PurgeSubscriptionRequest::new(partition, uid, to),
            &[],
        );
        client.run();
        assert_eq!(client.one().code(), code);
    }
}

#[test]
fn partitions_of_a_shard_do_not_mix_up_their_messages() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 4);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    let here: Vec<_> = parts
        .into_iter()
        .filter(|&part| client.shard_of(part) == ShardId::new(0))
        .collect();
    assert_eq!(here.len(), 2);
    let consumers: Vec<_> = here
        .iter()
        .map(|&part| (part, client.consume(part, uid, 10)))
        .collect();
    for &part in &here {
        client.produce(part, &[orders(part, 3)]);
    }
    client.run();
    let got = client.take();
    for (part, consumer) in consumers {
        let push = got
            .iter()
            .find(|got| {
                got.header.kind == Kind::Push && got.header.request_id == RequestId::new(consumer)
            })
            .unwrap_or_else(|| panic!("nothing of {part}: {got:?}"));
        assert_eq!(handed(push), [(0, 3, 1)]);
        let cut = batch::decode(&push.data, part, &batch::Limits::DEFAULT);
        assert!(matches!(cut, Ok(batch::Decoded::Batch(..))), "{cut:?}");
    }
}

#[test]
fn a_settlement_that_makes_no_sense_is_refused() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 1);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    let part = parts[0];
    let cases = [
        (part, acked(0, 0, 1), ErrorCode::INVALID_REQUEST),
        (part, acked(u64::MAX, 2, 1), ErrorCode::INVALID_REQUEST),
        (
            part,
            Settlement::new(Offset::ZERO, 1, 1, Verdict::AckThrough),
            ErrorCode::INVALID_REQUEST,
        ),
        (
            PartitionUid::new(9),
            acked(0, 1, 1),
            ErrorCode::UNKNOWN_PARTITION,
        ),
    ];
    for (part, settlement, code) in cases {
        client.settle(Flags::EMPTY, (part, uid), &[settlement], None);
        client.run();
        assert_eq!(client.one().code(), code, "{settlement:?}");
        client.settle(Flags::NO_REPLY, (part, uid), &[settlement], None);
        client.run();
        assert!(client.take().is_empty(), "silent");
    }
    let other = SubscriptionUid::new(3);
    client.settle(Flags::EMPTY, (part, other), &[acked(0, 1, 1)], None);
    client.consume(PartitionUid::new(9), uid, 1);
    client.run();
    let codes: Vec<_> = client.take().iter().map(Got::code).collect();
    assert!(
        codes.contains(&ErrorCode::UNKNOWN_SUBSCRIPTION),
        "{codes:?}"
    );
    assert!(codes.contains(&ErrorCode::UNKNOWN_PARTITION), "{codes:?}");
}

#[test]
fn rejected_messages_arrive_in_the_dead_letter_stream() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 2);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    let dead = client.node.view().named("orders.dlq").unwrap().partitions[0].uid;
    let here = ShardId::new(0);
    let part = parts
        .into_iter()
        .find(|&p| client.shard_of(p) == here)
        .unwrap();
    client.consume(part, uid, 10);
    client.produce(part, &[orders(part, 3)]);
    client.run();
    client.take();
    let long = "é".repeat(200);
    let reject = Settlement::new(Offset::new(1), 2, 1, Verdict::Reject(Some(&long)));
    client.settle(Flags::EMPTY, (part, uid), &[reject], None);
    client.run();
    assert_eq!(client.one().code(), ErrorCode::NONE);
    client.fetch(dead, Position::Earliest, 0);
    client.run();
    let got = client.one();
    assert_eq!(fetched(&got), (1, Offset::new(2)));
    let Ok(batch::Decoded::Batch(view, _)) =
        batch::decode(&got.data, dead, &batch::Limits::DEFAULT)
    else {
        panic!("one batch came");
    };
    let mut scratch = Vec::new();
    let records = view.records(&mut scratch, &batch::Limits::DEFAULT).unwrap();
    let texts: Vec<_> = records
        .map(|record| {
            let mut headers = record.unwrap().headers.clone();
            let text = headers.find(|h| h.key == b"x-deras-origin-reason-text");
            text.unwrap().value.unwrap().len()
        })
        .collect();
    assert_eq!(texts, [256, 256], "whole characters are kept");
    // Nobody else may write there.
    client.produce(dead, &[orders(dead, 1)]);
    client.run();
    let got = client.one();
    let Response::Produce(refused) = got.response() else {
        panic!("{got:?}");
    };
    let part = refused.partitions.iter().next().unwrap();
    assert_eq!(part.error_code, ErrorCode::SUBJECT_NOT_CAPTURED);
}

#[test]
fn dead_letters_of_several_partitions_go_out_side_by_side() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 4);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    let dead = client.node.view().named("orders.dlq").unwrap().partitions[0].uid;
    let here = ShardId::new(0);
    let here: Vec<_> = parts
        .into_iter()
        .filter(|&part| client.shard_of(part) == here)
        .collect();
    assert_eq!(here.len(), 2);
    for &part in &here {
        client.consume(part, uid, 10);
        client.produce(part, &[orders(part, 1)]);
    }
    client.run();
    client.take();
    let reject = Settlement::new(Offset::ZERO, 1, 1, Verdict::Reject(None));
    for &part in &here {
        client.settle(Flags::EMPTY, (part, uid), &[reject], None);
    }
    client.run();
    client.take();
    let list = ListSubscriptionsRequest::new(StreamRef::Name("orders"));
    client.send(Flags::EMPTY, &list, &[]);
    let got = client.one();
    let Response::ListSubscriptions(listed) = got.response() else {
        panic!("{got:?}");
    };
    assert_eq!(listed.subscriptions.iter().next().unwrap().backlog, 0);
    client.fetch(dead, Position::Earliest, 0);
    client.run();
    assert_eq!(fetched(&client.one()).1, Offset::new(2));
}

#[test]
fn a_consumer_keeps_its_connection_and_ends_with_its_subscription() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 1);
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Exclusive, &[]));
    let part = parts[0];
    if client.shard_of(part) != ShardId::new(0) {
        return;
    }
    client.consume(part, uid, 10);
    client.consume(part, uid, 10);
    client.run();
    let codes: Vec<_> = client.take().iter().map(Got::code).collect();
    assert_eq!(codes, [ErrorCode::NONE, ErrorCode::SUBSCRIPTION_IN_USE]);
    assert_eq!(client.session.expires_at(), Instant::from_nanos(u64::MAX));
    let delete = DeleteSubscriptionRequest::new(stream, "work", RequestToken::new(5));
    client.send(Flags::EMPTY, &delete, &[]);
    client.run();
    let codes: Vec<_> = client.take().iter().map(Got::code).collect();
    assert_eq!(codes.len(), 2);
    assert!(
        codes.contains(&ErrorCode::UNKNOWN_SUBSCRIPTION),
        "{codes:?}"
    );
    assert_eq!(client.session.in_flight(), 0);

    // A node that stops ends its consumers.
    let uid = created(&client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]));
    client.consume(part, uid, 10);
    client.run();
    client.take();
    client.session.drain(&[], &mut client.out);
    assert_eq!(client.one().code(), ErrorCode::SHUTTING_DOWN);
    assert_eq!(client.session.in_flight(), 0);
}

#[test]
fn a_subscription_says_where_something_is_wrong() {
    let mut client = client_on(0, limits());
    let (stream, _) = client.create("orders", "orders.>", 4);
    let got = client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]);
    let uid = created(&got);
    let troubles = |client: &mut Client| {
        let request = DescribeSubscriptionRequest::new(StreamRef::Name("orders"), "work");
        client.send(Flags::EMPTY, &request, &[]);
        let got = client.one();
        let Response::DescribeSubscription(described) = got.response() else {
            panic!("{got:?}");
        };
        described.troubles.map(|list| {
            let each = |t: deras_proto::api::SubscriptionTrouble| {
                (t.index, t.dead_letter_error, t.refused, t.rests_until_ms)
            };
            list.iter().map(each).collect::<Vec<_>>()
        })
    };
    assert_eq!(troubles(&mut client), None);

    let view = Arc::clone(client.node.view());
    let work = view.named("orders").unwrap().subscription(uid).unwrap();
    work.standings[1].set(Standing {
        dead_letter_error: Some(ErrorCode::STREAM_FULL),
        ..Standing::default()
    });
    work.standings[3].set(Standing {
        dead_letter_error: Some(ErrorCode::BATCH_TOO_LARGE),
        refused: 2,
        rests_until_ms: 1_700_000_000_000,
        ..Standing::default()
    });
    work.standings[2].set(Standing {
        rests_until_ms: 5,
        ..Standing::default()
    });
    let expected = vec![
        (1, Some(ErrorCode::STREAM_FULL), 0, 0),
        (2, None, 0, 5),
        (3, Some(ErrorCode::BATCH_TOO_LARGE), 2, 1_700_000_000_000),
    ];
    assert_eq!(troubles(&mut client), Some(expected));
}
