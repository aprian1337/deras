// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Limits, purges and publishes that expect something, end to end.

use deras_proto::api::{ExpectOf, Expectation, PurgeStreamRequest, SubscriptionMode};

use super::shares::{acked, created, handed};
use super::*;

/// The offsets of what a purge says: the first left, before which messages
/// went, and how many did.
type Purged = (u64, u64, Option<u64>);

impl Client {
    fn produce_if(
        &mut self,
        partition: PartitionUid,
        subject: &str,
        (of, last): (ExpectOf, Option<u64>),
    ) -> Result<u64, (ErrorCode, Option<u64>)> {
        let expect = Expectation::new(of, last.map(Offset::new));
        let parts = [ProducePartition::new(partition, 1)];
        let request = ProduceRequest::new(Acks::Quorum, List::new(&parts)).expecting(Some(expect));
        let batch = sample::batch(partition, &[subject], b"value", WALL, None).unwrap();
        self.send(Flags::EMPTY, &request, &batch);
        self.run();
        let got = self.one();
        let Response::Produce(produce) = got.response() else {
            panic!("{got:?}");
        };
        let part = produce.partitions.iter().next().unwrap();
        if part.error_code == ErrorCode::NONE {
            assert_eq!(produce.last_offset, None);
            return Ok(part.base_offset.get());
        }
        Err((part.error_code, produce.last_offset.map(Offset::get)))
    }

    pub(super) fn purge(
        &mut self,
        partition: PartitionUid,
        to: Position,
        filter: Option<&str>,
    ) -> Result<Purged, ErrorCode> {
        let request = PurgeStreamRequest::new(partition, to, filter);
        self.send(Flags::EMPTY, &request, &[]);
        self.run();
        let got = self.one();
        if got.code() != ErrorCode::NONE {
            return Err(got.code());
        }
        let Response::PurgeStream(done) = got.response() else {
            panic!("{got:?}");
        };
        let start = done.log_start_offset.get();
        Ok((start, done.before.get(), done.purged))
    }

    /// The error and the wait of a produce of one message, or its offset.
    fn produce_one(&mut self, partition: PartitionUid) -> Result<u64, ErrorCode> {
        self.produce(partition, &[orders(partition, 1)]);
        self.run();
        let got = self.one();
        let Response::Produce(produce) = got.response() else {
            panic!("{got:?}");
        };
        let part = produce.partitions.iter().next().unwrap();
        match part.error_code {
            ErrorCode::NONE => Ok(part.base_offset.get()),
            code => {
                assert!(produce.status.retry_after_ms.is_some(), "{got:?}");
                Err(code)
            }
        }
    }
}

/// What the pushes among `got` hand out.
fn taken(got: &[Got]) -> Vec<(u64, u32, u32)> {
    let pushes = got.iter().filter(|got| got.header.kind == Kind::Push);
    pushes.flat_map(handed).collect()
}

#[test]
fn a_publish_on_any_shard_finds_what_it_expects_or_learns_what_is_there() {
    let mut client = client_on(0, limits());
    let index = [ConfigEntry::new("subject_index", "true")];
    let (_, parts) = client.create_with("orders", "orders.>", 2, &index);
    for part in [0, 1].map(|shard| on_shard(&client, &parts, shard)) {
        let wrong = ErrorCode::WRONG_LAST_OFFSET;
        let all = |last| (ExpectOf::Partition, last);
        let same = |last| (ExpectOf::Subject, last);
        assert_eq!(client.produce_if(part, "orders.a", all(None)), Ok(0));
        let lost = client.produce_if(part, "orders.a", all(None));
        assert_eq!(lost, Err((wrong, Some(0))));
        assert_eq!(client.produce_if(part, "orders.b", same(None)), Ok(1));
        assert_eq!(client.produce_if(part, "orders.a", same(Some(0))), Ok(2));
        let lost = client.produce_if(part, "orders.a", same(Some(0)));
        assert_eq!(lost, Err((wrong, Some(2))));
        let none = client.produce_if(part, "orders.c", same(Some(2)));
        assert_eq!(none, Err((wrong, None)));
        assert_eq!(client.produce_if(part, "orders.b", all(Some(2))), Ok(3));
    }
}

/// An answer has room for one offset.
#[test]
fn a_publish_that_expects_an_offset_is_one_batch_for_one_partition() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create_with("orders", "orders.>", 2, &[]);
    let expect = Expectation::new(ExpectOf::Partition, None);
    let [a, b] = [0, 1].map(|shard| on_shard(&client, &parts, shard));
    let two = [ProducePartition::new(a, 1), ProducePartition::new(b, 1)];
    let twice = [ProducePartition::new(a, 2)];
    for (parts, of) in [(&two[..], [a, b]), (&twice[..], [a, a])] {
        let request = ProduceRequest::new(Acks::Quorum, List::new(parts));
        let batches = of.map(|part| orders(part, 1)).concat();
        client.send(Flags::EMPTY, &request.expecting(Some(expect)), &batches);
        client.run();
        assert_eq!(client.one().code(), ErrorCode::INVALID_REQUEST);
    }
}

#[test]
fn messages_are_purged_from_any_shard() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 2);
    for part in [0, 1].map(|shard| on_shard(&client, &parts, shard)) {
        client.produce(part, &[orders(part, 5)]);
        client.run();
        client.take();
        let bad = client.purge(part, Position::Latest, Some("orders..a"));
        assert_eq!(bad, Err(ErrorCode::INVALID_SUBJECT));
        let some = client.purge(part, Position::Offset(Offset::new(2)), Some("orders.eu.>"));
        // Nobody knows whether another subject has messages before that.
        assert_eq!(some, Ok((0, 2, None)));
        let all = client.purge(part, Position::Latest, None);
        assert!(matches!(all, Ok((5, 5, _))), "{all:?}");
        client.fetch(part, Position::Earliest, 0);
        client.run();
        assert_eq!(fetched(&client.one()), (0, Offset::new(5)));
    }
    let gone = client.purge(PartitionUid::new(99), Position::Latest, None);
    assert_eq!(gone, Err(ErrorCode::UNKNOWN_PARTITION));
}

#[test]
fn a_full_queue_takes_more_once_messages_are_done() {
    fills_up_and_makes_room(ConfigEntry::new("delete_acked", "true"));
}

/// To drop the oldest is not to drop what a subscription still needs.
#[test]
fn a_stream_that_drops_the_oldest_keeps_what_a_queue_needs() {
    fills_up_and_makes_room(ConfigEntry::new("overflow", "drop-oldest"));
}

fn fills_up_and_makes_room(config: ConfigEntry<'_>) {
    let mut client = client_on(0, limits());
    let configs = [ConfigEntry::new("max_messages", "3"), config];
    let (stream, parts) = client.create_with("orders", "orders.>", 2, &configs);
    let work = client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]);
    let work = created(&work);
    let part = on_shard(&client, &parts, 0);
    for offset in 0..3 {
        assert_eq!(client.produce_one(part), Ok(offset));
    }
    assert_eq!(client.produce_one(part), Err(ErrorCode::STREAM_FULL));
    client.consume(part, work, 3);
    client.run();
    let pushes = client.take();
    assert_eq!(handed(pushes.last().unwrap()).last(), Some(&(2, 1, 1)));
    let settle = |client: &mut Client, offset| {
        client.settle(Flags::EMPTY, (part, work), &[acked(offset, 1, 1)], None);
        client.run();
        client.take();
    };
    settle(&mut client, 1);
    let full = client.produce_one(part);
    assert_eq!(full, Err(ErrorCode::STREAM_FULL), "the first is not done");
    settle(&mut client, 0);
    client.produce(part, &[orders(part, 3)]);
    client.run();
    let got = client.take();
    assert_eq!(got.len(), 1, "one more than there is room for: {got:?}");
    client.produce(part, &[orders(part, 2)]);
    client.run();
    let got = client.take();
    assert_eq!(base_offset(&got[0]), Offset::new(3));
}

#[test]
fn a_purge_takes_what_a_queue_did_not_hand_out() {
    let mut client = client_on(0, limits());
    let (stream, parts) = client.create("orders", "orders.>", 2);
    let work = client.subscribe_to(stream, "work", SubscriptionMode::Shared, &[]);
    let work = created(&work);
    let part = on_shard(&client, &parts, 0);
    client.produce(part, &[orders(part, 4)]);
    client.produce(part, &[orders(part, 4)]);
    client.run();
    client.take();
    let gone = client.purge(part, Position::Offset(Offset::new(3)), None);
    assert_eq!(gone, Ok((3, 3, None)));
    client.consume(part, work, 2);
    client.run();
    assert_eq!(taken(&client.take()), [(3, 1, 1), (4, 1, 1)]);
    // Nobody can be done with 3 and 4 any more, and the consumer has room.
    let to = Position::Offset(Offset::new(6));
    client.send(Flags::EMPTY, &PurgeStreamRequest::new(part, to, None), &[]);
    client.run();
    assert_eq!(taken(&client.take()), [(6, 2, 1)]);
    client.settle(
        Flags::EMPTY,
        (part, work),
        &[acked(3, 2, 1), acked(6, 2, 1)],
        None,
    );
    client.run();
    let got = client.one();
    let Response::Settle(settled) = got.response() else {
        panic!("{got:?}");
    };
    assert_eq!(settled.status.code, ErrorCode::LOCK_LOST);
    let lost = settled.lost.iter().map(|lost| lost.base_offset.get());
    assert_eq!(lost.collect::<Vec<_>>(), [3]);
}
