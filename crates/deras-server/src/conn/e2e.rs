// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Every M1 API from a session's bytes to the partitions and back, on a
//! two-shard node in one thread ([`Local`]).

use std::num::NonZeroU16;
use std::rc::Rc;

use deras_io::Instant;
use deras_io::mem::{MemFs, block_on};
use deras_meta::StoreOptions;
use deras_proto::api::{
    Acks, AlterStreamRequest, ApiKey, ApiVersions, ConfigEntry, CreateStreamRequest, CreditRequest,
    Credits, DeleteStreamRequest, DescribeStreamRequest, ErrorResponse, FetchPartition,
    FetchRequest, HelloRequest, InitProducerIdRequest, List, Message, MetadataRequest, Position,
    ProducePartition, ProduceRequest, Response, StreamRef, SubscribeRequest,
};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{self, Decoded, Flags, Header, Kind, PREAMBLE, RequestId};
use deras_proto::{Offset, PartitionUid, RequestToken, ShardId, StreamUid};

use super::*;
use crate::engine::local::Local;
use crate::engine::sample::{self, From};
use crate::engine::{Claim, MetaConfig};

mod groups;
mod limits;
mod shares;

const WALL: i64 = 1_700_000_000_000;

fn at(ms: u64) -> Instant {
    Instant::from_nanos(ms * 1_000_000)
}

/// One decoded frame of the session's output.
#[derive(Debug)]
struct Got {
    header: Header,
    meta: Vec<u8>,
    data: Vec<u8>,
}

impl Got {
    fn status(&self) -> (ErrorCode, Option<String>, Option<ShardId>) {
        let status = match Response::decode(self.header.api_key, 0, &self.meta) {
            Ok(response) if response.status().is_ok() => response.status(),
            _ => ErrorResponse::decode(&self.meta).unwrap().status,
        };
        (
            status.code,
            status.message.map(str::to_owned),
            status.shard_hint,
        )
    }

    fn code(&self) -> ErrorCode {
        self.status().0
    }

    fn response(&self) -> Response<'_> {
        Response::decode(self.header.api_key, 0, &self.meta).unwrap()
    }
}

/// A client of a two-shard node, connected to shard `shard`.
struct Client {
    node: Local<MemFs>,
    session: Session,
    out: Vec<u8>,
    now: u64,
    next_id: u32,
}

fn limits() -> Limits {
    Limits {
        max_in_flight: 8,
        ..Limits::default()
    }
}

fn client_on(shard: u16, limits: Limits) -> Client {
    let fs = MemFs::new();
    block_on(deras_io::Fs::create_dir(&fs, std::path::Path::new("data"))).unwrap();
    let store = StoreOptions::new(NonZeroU16::new(2).unwrap());
    let data = crate::engine::DataConfig::small();
    let node = block_on(Local::open(
        fs,
        "data",
        MetaConfig::new(store),
        data,
        7,
        WALL,
        at(0),
    ))
    .unwrap();
    let info = Rc::new(Node {
        version: "0.0.0",
        shard: ShardId::new(shard),
        port: 7400,
        shard_ports: vec![7401, 7402],
        limits,
    });
    let mut session = Session::open(info, Arc::clone(node.view()), 1, "127.0.0.1", at(0))
        .with_pool(node.pool().clone());
    let apis = [ApiVersions::new(ApiKey::PING, 0, 0)];
    let mut hello = PREAMBLE.to_vec();
    frame::encode(
        &mut hello,
        RequestId::new(0),
        Flags::EMPTY,
        0,
        &HelloRequest::new("t", "0", "", "", List::new(&apis)),
        0,
    )
    .unwrap();
    session.receive(at(0), &hello, &mut Vec::new());
    assert!(session.is_ready());
    Client {
        node,
        session,
        out: Vec::new(),
        now: 0,
        next_id: 1,
    }
}

impl Client {
    /// Sends a request and runs the node; returns its request ID.
    fn send<'m, M: Message<'m>>(&mut self, flags: Flags, message: &M, data: &[u8]) -> u32 {
        self.send_with(flags, 0, message, data)
    }

    fn send_with<'m, M: Message<'m>>(
        &mut self,
        flags: Flags,
        deadline_ms: u32,
        message: &M,
        data: &[u8],
    ) -> u32 {
        let id = self.next_id;
        self.next_id += 1;
        let mut input = Vec::new();
        frame::encode(
            &mut input,
            RequestId::new(id),
            flags,
            deadline_ms,
            message,
            data.len(),
        )
        .unwrap();
        input.extend_from_slice(data);
        let progress = self.session.receive(at(self.now), &input, &mut self.out);
        assert_eq!(progress.consumed, input.len());
        id
    }

    /// Runs the node at the current time.
    fn run(&mut self) {
        block_on(self.node.run(
            core::slice::from_mut(&mut self.session),
            core::slice::from_mut(&mut self.out),
            at(self.now),
            WALL + i64::try_from(self.now).unwrap(),
        ));
    }

    fn advance(&mut self, ms: u64) {
        self.now += ms;
        self.session.expire(at(self.now), &mut self.out);
        self.run();
    }

    /// Every frame written since the last call.
    fn take(&mut self) -> Vec<Got> {
        let mut rest = &self.out[..];
        let mut got = Vec::new();
        while !rest.is_empty() {
            let Ok(Decoded::Frame(frame, len)) = frame::decode(rest, u32::MAX) else {
                panic!("not a frame");
            };
            got.push(Got {
                header: frame.header,
                meta: frame.meta.to_vec(),
                data: frame.data.to_vec(),
            });
            rest = &rest[len..];
        }
        self.out.clear();
        got
    }

    fn one(&mut self) -> Got {
        let mut got = self.take();
        assert_eq!(got.len(), 1, "{got:?}");
        got.remove(0)
    }

    fn create(
        &mut self,
        name: &str,
        subject: &str,
        partitions: u32,
    ) -> (StreamUid, Vec<PartitionUid>) {
        self.create_with(name, subject, partitions, &[])
    }

    fn create_with(
        &mut self,
        name: &str,
        subject: &str,
        partitions: u32,
        configs: &[ConfigEntry<'_>],
    ) -> (StreamUid, Vec<PartitionUid>) {
        let subjects = [subject];
        let token = u128::from(self.next_id) + 1000;
        self.send(
            Flags::EMPTY,
            &CreateStreamRequest::new(
                name,
                List::new(&subjects),
                partitions,
                List::new(configs),
                RequestToken::new(token),
            ),
            &[],
        );
        self.run();
        let got = self.one();
        let Response::CreateStream(created) = got.response() else {
            panic!("{got:?}");
        };
        let stream = created.stream.unwrap();
        let uid = stream.stream_uid;
        let parts = stream.partitions.iter().map(|p| p.partition_uid).collect();
        (uid, parts)
    }

    fn shard_of(&self, partition: PartitionUid) -> ShardId {
        self.node.view().route(partition).unwrap().shard
    }

    fn produce(&mut self, partition: PartitionUid, batches: &[Vec<u8>]) -> u32 {
        let count = u32::try_from(batches.len()).unwrap();
        let parts = [ProducePartition::new(partition, count)];
        self.send(
            Flags::EMPTY,
            &ProduceRequest::new(Acks::Quorum, List::new(&parts)),
            &batches.concat(),
        )
    }

    fn fetch(&mut self, partition: PartitionUid, position: Position, wait_ms: u32) -> u32 {
        let parts = [FetchPartition::new(partition, position, 1 << 20)];
        self.send(
            Flags::EMPTY,
            &FetchRequest::new(1 << 20, wait_ms, 1, None, List::new(&parts)),
            &[],
        )
    }
}

/// What this client's node has on shard `shard`, out of `parts`.
fn on_shard(client: &Client, parts: &[PartitionUid], shard: u16) -> PartitionUid {
    let there = parts.iter().copied();
    let mut there = there.filter(|&part| client.shard_of(part) == ShardId::new(shard));
    there.next().unwrap()
}

fn orders(partition: PartitionUid, n: usize) -> Vec<u8> {
    let subjects = vec!["orders.eu.created"; n];
    sample::batch(partition, &subjects, b"value", WALL, None).unwrap()
}

/// The produce answer's base offset for its one partition.
fn base_offset(got: &Got) -> Offset {
    let Response::Produce(produce) = got.response() else {
        panic!("{got:?}");
    };
    let part = produce.partitions.iter().next().unwrap();
    assert_eq!(part.error_code, ErrorCode::NONE, "{:?}", part.error_message);
    part.base_offset
}

fn fetched(got: &Got) -> (u32, Offset) {
    let Response::Fetch(fetch) = got.response() else {
        panic!("{got:?}");
    };
    let part = fetch.partitions.iter().next().unwrap();
    assert_eq!(part.error_code, ErrorCode::NONE);
    (part.batch_count, part.high_watermark)
}

#[test]
fn a_stream_is_created_described_and_listed() {
    let mut client = client_on(0, limits());
    let (uid, parts) = client.create("orders", "orders.>", 3);
    assert_eq!(parts.len(), 3);
    client.send(
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&[]), 0, None),
        &[],
    );
    let got = client.one();
    let Response::Metadata(metadata) = got.response() else {
        panic!()
    };
    let streams: Vec<_> = metadata.streams.iter().collect();
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0].stream_uid, uid);
    let shards: Vec<_> = streams[0].partitions.iter().map(|p| p.shard).collect();
    assert!(shards.contains(&ShardId::new(0)) && shards.contains(&ShardId::new(1)));
    client.send(
        Flags::EMPTY,
        &DescribeStreamRequest::new(StreamRef::Name("orders")),
        &[],
    );
    let got = client.one();
    let Response::DescribeStream(described) = got.response() else {
        panic!()
    };
    let described = described.stream.unwrap();
    assert_eq!(described.stream_uid, uid);
    assert!(described.configs.iter().any(|c| c.name == "fsync"));
    client.send(
        Flags::EMPTY,
        &DescribeStreamRequest::new(StreamRef::Uid(uid)),
        &[],
    );
    let got = client.one();
    let Response::DescribeStream(by_uid) = got.response() else {
        panic!()
    };
    assert_eq!(by_uid.stream.unwrap().name, "orders");
    client.send(
        Flags::EMPTY,
        &DescribeStreamRequest::new(StreamRef::Name("nope")),
        &[],
    );
    assert_eq!(client.one().code(), ErrorCode::UNKNOWN_STREAM);
}

#[test]
fn metadata_pages_through_the_streams_by_name() {
    let mut client = client_on(0, limits());
    for name in ["a", "b", "c"] {
        client.create(name, &format!("{name}.>"), 1);
    }
    client.send(
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&[]), 2, None),
        &[],
    );
    let got = client.one();
    let Response::Metadata(first) = got.response() else {
        panic!()
    };
    let names: Vec<_> = first.streams.iter().map(|s| s.name).collect();
    assert_eq!(names, ["a", "b"]);
    let token = first.next_page_token.unwrap().to_vec();
    client.send(
        Flags::EMPTY,
        &MetadataRequest::new(List::new(&[]), 2, Some(&token)),
        &[],
    );
    let got = client.one();
    let Response::Metadata(second) = got.response() else {
        panic!()
    };
    let names: Vec<_> = second.streams.iter().map(|s| s.name).collect();
    assert_eq!(names, ["c"]);
    assert_eq!(second.next_page_token, None);
}

#[test]
fn a_produce_to_a_partition_on_another_shard_is_forwarded_once_and_hints_at_it() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 2);
    let remote = *parts
        .iter()
        .find(|p| client.shard_of(**p) == ShardId::new(1))
        .unwrap();
    client.produce(remote, &[orders(remote, 2)]);
    client.run();
    let got = client.one();
    assert_eq!(base_offset(&got), Offset::ZERO);
    assert_eq!(got.status().2, Some(ShardId::new(1)), "the right shard");
    assert_eq!(client.node.shard(1).committed(remote), Some(Offset::new(2)));
    let local = *parts
        .iter()
        .find(|p| client.shard_of(**p) == ShardId::new(0))
        .unwrap();
    client.produce(local, &[orders(local, 1)]);
    client.run();
    assert_eq!(client.one().status().2, None, "no hint for its own shard");
}

#[test]
fn a_fetch_reads_from_every_position_and_long_polls_for_new_data() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.produce(p, &[orders(p, 2), orders(p, 1)]);
    client.run();
    client.take();
    client.fetch(p, Position::Earliest, 0);
    client.run();
    let got = client.one();
    assert_eq!(fetched(&got), (2, Offset::new(3)));
    assert!(!got.data.is_empty(), "the batches come in the data");
    // At the end, the fetch waits until data comes.
    client.fetch(p, Position::Latest, 10_000);
    client.run();
    assert!(client.take().is_empty(), "it waits");
    client.advance(5);
    assert!(client.take().is_empty());
    client.produce(p, &[orders(p, 1)]);
    client.run();
    let got = client.take();
    assert_eq!(got.len(), 2, "the produce and the fetch it woke");
    let fetch = got
        .iter()
        .find(|g| g.header.api_key == ApiKey::FETCH)
        .unwrap();
    assert_eq!(fetched(fetch), (1, Offset::new(4)));
    // With no data, the fetch answers empty when its wait ends.
    client.fetch(p, Position::Latest, 50);
    client.run();
    assert!(client.take().is_empty());
    let started = client.now;
    assert_eq!(client.node.next_deadline(), Some(at(started + 50)));
    // The watch is owed an answer, so the node is not idle.
    assert_eq!(client.node.next_request_deadline(), Some(at(started + 50)));
    client.advance(49);
    assert!(client.take().is_empty());
    client.advance(1);
    let got = client.one();
    assert_eq!(fetched(&got), (0, Offset::new(4)));
    let next = client.node.next_request_deadline();
    assert!(next.is_none(), "no watch is left");
}

#[test]
fn a_subscription_pushes_within_its_credits_and_ends_on_cancel() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 2);
    let p = *parts
        .iter()
        .find(|p| client.shard_of(**p) == ShardId::new(0))
        .unwrap();
    client.produce(p, &[orders(p, 1), orders(p, 1)]);
    client.run();
    client.take();
    let id = client.send(
        Flags::EMPTY,
        &SubscribeRequest::new(p, Position::Earliest, None, Credits::new(1, 1 << 20), None),
        &[],
    );
    client.run();
    let got = client.take();
    assert_eq!(got[0].header.kind, Kind::Response);
    assert!(
        !got[0].header.flags.contains(Flags::END),
        "the first response"
    );
    assert_eq!(got[1].header.kind, Kind::Push);
    assert_eq!(got[1].header.request_id.get(), id);
    assert_eq!(got.len(), 2);
    assert_eq!(client.session.expires_at(), Instant::from_nanos(u64::MAX));
    client.send(
        Flags::NO_REPLY,
        &CreditRequest::new(RequestId::new(id), Credits::new(10, 1 << 20)),
        &[],
    );
    client.produce(p, &[orders(p, 1)]);
    client.run();
    let got = client.take();
    assert!(got.iter().any(|g| g.header.kind == Kind::Push));
    let cancel = Header::cancel(ApiKey::SUBSCRIBE, RequestId::new(id));
    let input = cancel.encode(0, 0).unwrap();
    client
        .session
        .receive(at(client.now), &input, &mut client.out);
    client.run();
    let got = client.one();
    assert_eq!(got.code(), ErrorCode::CANCELLED);
    assert!(got.header.flags.contains(Flags::END));
    client.produce(p, &[orders(p, 1)]);
    client.run();
    assert!(client.take().iter().all(|g| g.header.kind != Kind::Push));
    // On the wrong shard a subscription is refused with a hint.
    let remote = *parts.iter().find(|q| **q != p).unwrap();
    client.send(
        Flags::EMPTY,
        &SubscribeRequest::new(remote, Position::Earliest, None, Credits::new(1, 1), None),
        &[],
    );
    let (code, _, hint) = client.one().status();
    assert_eq!(
        (code, hint),
        (ErrorCode::WRONG_SHARD, Some(ShardId::new(1)))
    );
}

#[test]
fn an_idempotent_retry_gets_the_offsets_of_the_first_write() {
    let mut client = client_on(1, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.send(
        Flags::EMPTY,
        &InitProducerIdRequest::new(Some("billing"), None),
        &[],
    );
    client.run();
    let got = client.one();
    let Response::InitProducerId(init) = got.response() else {
        panic!()
    };
    let producer = init.producer.unwrap();
    let from = From {
        id: i64::try_from(producer.id.get()).unwrap(),
        epoch: i16::try_from(producer.epoch.get()).unwrap(),
        sequence: 0,
    };
    let batch = sample::batch(p, &["orders.a"], b"v", WALL, Some(from)).unwrap();
    client.produce(p, &[orders(p, 1)]);
    client.produce(p, core::slice::from_ref(&batch));
    client.run();
    client.take();
    client.produce(p, &[batch]);
    client.run();
    assert_eq!(base_offset(&client.one()), Offset::new(1));
}

#[test]
fn a_request_past_its_deadline_is_answered_once() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    let parts = [ProducePartition::new(p, 1)];
    client.send_with(
        Flags::EMPTY,
        10,
        &ProduceRequest::new(Acks::Leader, List::new(&parts)),
        &orders(p, 1),
    );
    assert_eq!(client.session.next_deadline(), Some(at(10)));
    // The node is slow: the deadline passes before the work runs.
    client.now = 20;
    client.session.expire(at(20), &mut client.out);
    let got = client.one();
    assert_eq!(got.code(), ErrorCode::DEADLINE_EXCEEDED);
    client.run();
    assert!(client.take().is_empty(), "the late answer is dropped");
    assert_eq!(client.session.in_flight(), 0);
}

#[test]
fn a_late_answer_never_reaches_the_request_that_took_its_slot() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    let produce = [ProducePartition::new(p, 1)];
    client.send_with(
        Flags::EMPTY,
        10,
        &ProduceRequest::new(Acks::Leader, List::new(&produce)),
        &orders(p, 1),
    );
    client.now = 20;
    client.session.expire(at(20), &mut client.out);
    assert_eq!(client.one().code(), ErrorCode::DEADLINE_EXCEEDED);
    // The next request takes the freed slot before the first one's answer
    // comes back; each write still gets its own offsets.
    let second = client.produce(p, &[orders(p, 1)]);
    client.run();
    let got = client.one();
    assert_eq!(got.header.request_id, RequestId::new(second));
    assert_eq!(base_offset(&got), Offset::new(1));
}

#[test]
fn only_a_subscription_keeps_an_idle_connection_open() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.fetch(p, Position::Latest, 60_000);
    client.run();
    assert_eq!(client.session.in_flight(), 1);
    assert!(
        client.session.expires_at() < Instant::from_nanos(u64::MAX),
        "a long poll does not keep the connection open"
    );
}

#[test]
fn requests_past_the_in_flight_limit_are_throttled() {
    let mut client = client_on(
        0,
        Limits {
            max_in_flight: 1,
            ..Limits::default()
        },
    );
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.fetch(p, Position::Latest, 1000);
    client.run();
    client.fetch(p, Position::Latest, 1000);
    let got = client.one();
    let (code, _, _) = got.status();
    assert_eq!(code, ErrorCode::TOO_MANY_REQUESTS);
    let status = ErrorResponse::decode(&got.meta).unwrap().status;
    assert!(status.retry_after_ms.is_some());
}

#[test]
fn a_duplicate_request_id_in_flight_is_refused() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.fetch(p, Position::Latest, 1000);
    client.next_id -= 1;
    client.fetch(p, Position::Latest, 1000);
    assert_eq!(client.one().code(), ErrorCode::INVALID_REQUEST);
}

#[test]
fn acks_none_writes_without_an_answer() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    let list = [ProducePartition::new(p, 1)];
    client.send(
        Flags::NO_REPLY,
        &ProduceRequest::new(Acks::None, List::new(&list)),
        &orders(p, 1),
    );
    client.run();
    assert!(client.take().is_empty());
    let shard = usize::from(client.shard_of(p).get());
    assert_eq!(client.node.shard(shard).committed(p), Some(Offset::new(1)));
    // Without no_reply, it is refused: it would never be answered.
    client.send(
        Flags::EMPTY,
        &ProduceRequest::new(Acks::None, List::new(&list)),
        &orders(p, 1),
    );
    assert_eq!(client.one().code(), ErrorCode::INVALID_REQUEST);
    // A malformed one is dropped without a word too: two batches named,
    // one sent.
    let two = [ProducePartition::new(p, 2)];
    client.send(
        Flags::NO_REPLY,
        &ProduceRequest::new(Acks::None, List::new(&two)),
        &orders(p, 1),
    );
    client.run();
    assert!(client.take().is_empty());
    assert_eq!(client.node.shard(shard).committed(p), Some(Offset::new(1)));
}

#[test]
fn a_request_names_at_most_a_thousand_partitions() {
    let mut client = client_on(0, limits());
    let unknown: Vec<PartitionUid> = (1..=1001).map(PartitionUid::new).collect();
    let fetches: Vec<FetchPartition> = unknown
        .iter()
        .map(|&p| FetchPartition::new(p, Position::Earliest, 1024))
        .collect();
    let fetch = |n: usize| FetchRequest::new(1 << 20, 0, 1, None, List::new(&fetches[..n]));
    client.send(Flags::EMPTY, &fetch(1001), &[]);
    assert_eq!(client.one().code(), ErrorCode::INVALID_REQUEST);
    client.send(Flags::EMPTY, &fetch(1000), &[]);
    client.run();
    let got = client.one();
    let Response::Fetch(answer) = got.response() else {
        panic!("{got:?}")
    };
    assert_eq!(answer.partitions.len(), 1000);
    let produces: Vec<ProducePartition> = unknown
        .iter()
        .map(|&p| ProducePartition::new(p, 0))
        .collect();
    client.send(
        Flags::EMPTY,
        &ProduceRequest::new(Acks::Leader, List::new(&produces)),
        &[],
    );
    assert_eq!(client.one().code(), ErrorCode::INVALID_REQUEST);
    client.send(
        Flags::EMPTY,
        &ProduceRequest::new(Acks::Leader, List::new(&produces[..1000])),
        &[],
    );
    client.run();
    let got = client.one();
    let Response::Produce(answer) = got.response() else {
        panic!("{got:?}")
    };
    assert_eq!(answer.partitions.len(), 1000);
}

#[test]
fn a_fetch_with_enough_answers_without_waiting() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.produce(p, &[orders(p, 1)]);
    client.run();
    client.take();
    client.fetch(p, Position::Earliest, 60_000);
    client.run();
    assert_eq!(fetched(&client.one()), (1, Offset::new(1)));
}

#[test]
fn a_fetch_of_partitions_that_cannot_be_read_does_not_wait() {
    let mut client = client_on(0, limits());
    client.fetch(PartitionUid::new(404), Position::Latest, 60_000);
    client.run();
    let got = client.one();
    let Response::Fetch(answer) = got.response() else {
        panic!("{got:?}")
    };
    let part = answer.partitions.iter().next().unwrap();
    assert_eq!(part.error_code, ErrorCode::UNKNOWN_PARTITION);
}

#[test]
fn a_fetch_reads_again_within_what_each_partition_still_takes() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 2);
    let (a, b) = (parts[0], parts[1]);
    let big = orders(a, 40);
    let small = orders(b, 1);
    let max_a = u32::try_from(big.len() / 2).unwrap();
    let max_b = u32::try_from(small.len() * 5 / 2).unwrap();
    client.produce(a, core::slice::from_ref(&big));
    client.produce(b, core::slice::from_ref(&small));
    client.run();
    client.take();
    // Partition a holds one batch over its limit, which goes anyway; b
    // holds one batch of the two and a half its limit takes. The fetch
    // then waits for more.
    let wanted = [
        FetchPartition::new(a, Position::Earliest, max_a),
        FetchPartition::new(b, Position::Earliest, max_b),
    ];
    client.send(
        Flags::EMPTY,
        &FetchRequest::new(1 << 20, 60_000, 1 << 20, None, List::new(&wanted)),
        &[],
    );
    client.run();
    assert!(
        client.take().is_empty(),
        "what the partitions hold is not enough"
    );
    client.produce(a, core::slice::from_ref(&big));
    client.produce(
        b,
        &[small.clone(), small.clone(), small.clone(), small.clone()],
    );
    client.run();
    client.advance(60_000);
    let got: Vec<Got> = client
        .take()
        .into_iter()
        .filter(|g| g.header.api_key == ApiKey::FETCH)
        .collect();
    assert_eq!(got.len(), 1, "{got:?}");
    let Response::Fetch(answer) = got[0].response() else {
        panic!("{got:?}")
    };
    let counts: Vec<u32> = answer.partitions.iter().map(|p| p.batch_count).collect();
    assert_eq!(
        counts,
        [1, 2],
        "a is full after its first batch; b takes one more within its limit"
    );
    assert_eq!(got[0].data.len(), big.len() + 2 * small.len());
}

/// The reads and watches the session queued, each with its partition.
fn queued(client: &mut Client) -> Vec<(CallRef, PartitionUid)> {
    let queued = client.session.take_work();
    let queued = queued.filter_map(|work| match work.op {
        WorkOp::Data(DataOp::Read(read)) => Some((work.call, read.partition)),
        WorkOp::Data(DataOp::Watch { partition, .. }) => Some((work.call, partition)),
        WorkOp::Data(DataOp::Unwatch { .. }) => None,
        other => panic!("{other:?}"),
    });
    queued.collect()
}

/// What a fetch read before the damage goes out as it is, and only the
/// partitions that are not damaged are waited on.
#[test]
fn a_fetch_that_runs_into_damage_keeps_what_it_read_before() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 2);
    let (a, b) = (parts[0], parts[1]);
    let wanted = [a, b].map(|p| FetchPartition::new(p, Position::Earliest, 1 << 20));
    client.send(
        Flags::EMPTY,
        &FetchRequest::new(1 << 20, 1_000, 1 << 20, None, List::new(&wanted)),
        &[],
    );
    let batch = orders(a, 1);
    let read = |data: &[u8], next: u64, failure| {
        Completion::Data(Done::Read(ReadDone {
            failure,
            high_watermark: Offset::new(3),
            log_start_offset: Offset::ZERO,
            batch_count: u32::from(!data.is_empty()),
            next_offset: Offset::new(next),
            data: data.to_vec(),
            claim: Claim::default(),
        }))
    };
    let complete = |client: &mut Client, call, done| {
        client.session.complete(at(0), call, done, &mut client.out);
    };
    let reads = queued(&mut client);
    assert_eq!(reads.iter().map(|r| r.1).collect::<Vec<_>>(), [a, b]);
    complete(&mut client, reads[0].0, read(&batch, 1, None));
    complete(&mut client, reads[1].0, read(&[], 0, None));
    let watches = queued(&mut client);
    assert_eq!(watches.len(), 2, "both may still get more");
    let fired = Completion::Data(Done::Watched { fired: true });
    complete(&mut client, watches[0].0, fired);

    let reads = queued(&mut client);
    assert_eq!(reads.iter().map(|r| r.1).collect::<Vec<_>>(), [a, b]);
    complete(&mut client, reads[1].0, read(&[], 0, None));
    assert_eq!(queued(&mut client).len(), 0, "a is still being read");
    let damage = Failure::new(ErrorCode::DATA_DAMAGED, "offsets 1 up to 2 are damaged");
    complete(&mut client, reads[0].0, read(&[], 2, Some(damage)));
    let watches = queued(&mut client);
    assert_eq!(watches.len(), 1, "a fetch goes no further than the damage");
    assert_eq!(watches[0].1, b);

    client.session.expire(at(1_000), &mut client.out);
    let ended = Completion::Data(Done::Watched { fired: false });
    complete(&mut client, watches[0].0, ended);
    let got = client.one();
    assert_eq!(fetched(&got), (1, Offset::new(3)));
    assert_eq!(got.data, batch);
    let Response::Fetch(fetch) = got.response() else {
        panic!("{got:?}");
    };
    let first = fetch.partitions.iter().next().unwrap();
    assert_eq!(first.next_offset, Offset::new(1), "the damage starts there");
}

#[test]
fn a_partition_over_its_limit_is_answered_without_waiting() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    client.produce(p, &[orders(p, 4), orders(p, 4)]);
    client.run();
    client.take();
    // A limit of zero still returns the first batch, which fills the
    // partition: nothing more can come for it, so the fetch does not wait.
    let wanted = [FetchPartition::new(p, Position::Earliest, 0)];
    client.send(
        Flags::EMPTY,
        &FetchRequest::new(1 << 20, 60_000, 1 << 20, None, List::new(&wanted)),
        &[],
    );
    client.run();
    assert_eq!(fetched(&client.one()), (1, Offset::new(8)));
}

#[test]
fn deleting_a_stream_ends_its_subscriptions_and_unknowns_its_partitions() {
    let mut client = client_on(0, limits());
    let (uid, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    assert_eq!(client.shard_of(p), ShardId::new(0));
    client.send(
        Flags::EMPTY,
        &SubscribeRequest::new(p, Position::Latest, None, Credits::new(1, 1), None),
        &[],
    );
    client.run();
    client.take();
    client.send(
        Flags::EMPTY,
        &DeleteStreamRequest::new(uid, 1, RequestToken::new(77)),
        &[],
    );
    client.run();
    let got = client.take();
    let codes: Vec<_> = got.iter().map(|g| (g.header.api_key, g.code())).collect();
    assert!(codes.contains(&(ApiKey::SUBSCRIBE, ErrorCode::UNKNOWN_PARTITION)));
    assert!(codes.contains(&(ApiKey::DELETE_STREAM, ErrorCode::NONE)));
    client.produce(p, &[orders(p, 1)]);
    client.run();
    let got = client.one();
    let Response::Produce(produce) = got.response() else {
        panic!()
    };
    assert_eq!(
        produce.partitions.iter().next().unwrap().error_code,
        ErrorCode::UNKNOWN_PARTITION
    );
}

#[test]
fn growing_a_stream_serves_its_new_partitions() {
    let mut client = client_on(0, limits());
    let (uid, _) = client.create("orders", "orders.>", 1);
    client.send(
        Flags::EMPTY,
        &AlterStreamRequest::new(uid, 1, List::new(&[]), Some(3), RequestToken::new(5)),
        &[],
    );
    client.run();
    let got = client.one();
    let Response::AlterStream(altered) = got.response() else {
        panic!("{got:?}")
    };
    let parts: Vec<_> = altered
        .stream
        .unwrap()
        .partitions
        .iter()
        .map(|p| p.partition_uid)
        .collect();
    assert_eq!(parts.len(), 3);
    for p in parts {
        client.produce(p, &[orders(p, 1)]);
        client.run();
        assert_eq!(base_offset(&client.one()), Offset::ZERO);
    }
}

#[test]
fn a_closing_connection_ends_what_it_has_in_flight() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    assert!(!client.session.has_work());
    client.fetch(p, Position::Latest, 60_000);
    assert!(
        client.session.has_work(),
        "the fetch waits to be handed out"
    );
    assert_eq!(client.session.in_flight(), 1);
    client.run();
    assert!(!client.session.has_work());
    assert_eq!(client.session.in_flight(), 1, "the fetch long-polls");
    assert!(client.take().is_empty());

    client.session.end_all(
        ErrorCode::CANCELLED,
        "the connection closed",
        &mut client.out,
    );
    assert_eq!(client.one().code(), ErrorCode::CANCELLED);
    assert_eq!(client.session.in_flight(), 0);
    assert!(client.session.has_work(), "its watch is to be removed");
    client.run();
    // A record that would have woken the fetch now wakes nothing.
    client.produce(p, &[orders(p, 1)]);
    client.run();
    let got = client.one();
    assert_eq!(got.header.api_key, ApiKey::PRODUCE);
    assert_eq!(base_offset(&got), Offset::ZERO);
}

#[test]
fn a_stopping_node_ends_what_waits_for_records_and_finishes_the_rest() {
    let mut client = client_on(0, limits());
    let (_, parts) = client.create("orders", "orders.>", 1);
    let p = parts[0];
    let subscribe = SubscribeRequest::new(p, Position::Latest, None, Credits::new(10, 1000), None);
    client.send(Flags::EMPTY, &subscribe, &[]);
    client.fetch(p, Position::Latest, 60_000);
    client.run();
    assert_eq!(client.take().len(), 1, "the subscription was accepted");
    client.produce(p, &[orders(p, 1)]);
    assert_eq!(client.session.in_flight(), 3);

    client.session.drain(&[], &mut client.out);
    let ended = client.take();
    assert_eq!(ended.len(), 2, "{ended:?}");
    for got in &ended {
        assert_eq!(got.code(), ErrorCode::SHUTTING_DOWN);
        assert!(got.header.flags.contains(Flags::END));
        assert_ne!(got.header.api_key, ApiKey::PRODUCE);
    }
    client.run();
    let got = client.one();
    assert_eq!(got.header.api_key, ApiKey::PRODUCE);
    assert_eq!(base_offset(&got), Offset::ZERO);
}
