// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Every M1 API through a real socket to the real binary, on a node of two
//! shards: streams are created, described, altered and deleted; records
//! are produced, fetched, long-polled and pushed; a request for a partition
//! on the other shard is forwarded once; and what was written survives a
//! restart.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions; a failure should stop the test"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use deras_proto::api::{
    Acks, AlterStreamRequest, ApiKey, ApiVersions, ConfigEntry, CreateStreamRequest, CreditRequest,
    Credits, DeleteStreamRequest, DescribeStreamRequest, ErrorResponse, FetchPartition,
    FetchRequest, HelloRequest, InitProducerIdRequest, List, Message, MetadataRequest, Position,
    ProducePartition, ProduceRequest, Response, StreamRef, SubscribePush, SubscribeRequest,
};
use deras_proto::batch;
use deras_proto::error::ErrorCode;
use deras_proto::frame::{
    self, Decoded, Flags, HEADER_LEN, Header, Kind, PREAMBLE, PREAMBLE_LEN, RequestId,
};
use deras_proto::{Offset, PartitionUid, RequestToken, ShardId, StreamUid};
use deras_server::engine::sample::{self, From};

const DEADLINE: Duration = Duration::from_secs(20);

struct Server {
    child: Child,
    lines: mpsc::Receiver<String>,
    log: Vec<String>,
    /// Each shard's own address, in shard order.
    addrs: Vec<SocketAddr>,
}

impl Server {
    fn start(dir: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_deras-server"))
            .args(["--listen", "127.0.0.1:0", "--drain-timeout", "2000"])
            .args(["--shards", "2"])
            .arg("--data-dir")
            .arg(dir)
            .env_remove("NOTIFY_SOCKET")
            .env_remove("WATCHDOG_USEC")
            .env_remove("WATCHDOG_PID")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut server = Self {
            child,
            lines,
            log: Vec::new(),
            addrs: Vec::new(),
        };
        let end = Instant::now() + DEADLINE;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let line = server
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no `ready` in {:#?}", server.log));
            if let Some(rest) = line.split("listening on ").nth(1) {
                let shard: usize = line
                    .strip_prefix("[shard-")
                    .and_then(|l| l.split(']').next())
                    .and_then(|n| n.parse().ok())
                    .unwrap();
                if server.addrs.len() <= shard {
                    server
                        .addrs
                        .resize(shard + 1, SocketAddr::from(([0, 0, 0, 0], 0)));
                }
                server.addrs[shard] = rest.split([' ', ',']).next().unwrap().parse().unwrap();
            }
            let ready = line.ends_with("ready");
            server.log.push(line);
            if ready {
                return server;
            }
        }
    }

    fn sigterm(&self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    /// Stops the node with SIGTERM and checks it exits 0.
    fn stop(self) {
        self.sigterm();
        self.wait();
    }

    /// Waits for the node to exit and checks it exits 0.
    fn wait(mut self) {
        let end = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}: {:#?}", self.log);
                return;
            }
            assert!(Instant::now() < end, "the node did not stop");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("deras-serve-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// One frame from the node.
#[derive(Debug)]
struct Got {
    header: Header,
    meta: Vec<u8>,
    data: Vec<u8>,
}

impl Got {
    fn response(&self) -> Response<'_> {
        Response::decode(self.header.api_key, self.header.api_version, &self.meta)
            .unwrap_or_else(|e| panic!("{e}: {self:?}"))
    }

    /// The code, and the shard hint, of the answer's status.
    fn status(&self) -> (ErrorCode, Option<ShardId>) {
        let status = match Response::decode(self.header.api_key, 0, &self.meta) {
            Ok(response) if response.status().is_ok() => response.status(),
            _ => ErrorResponse::decode(&self.meta).unwrap().status,
        };
        (status.code, status.shard_hint)
    }
}

/// A client connection that finished the handshake.
struct Client {
    stream: TcpStream,
    next: u32,
}

impl Client {
    fn connect(addr: SocketAddr) -> Self {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(DEADLINE)).unwrap();
        stream.write_all(&PREAMBLE).unwrap();
        let mut preamble = [0; PREAMBLE_LEN];
        stream.read_exact(&mut preamble).unwrap();
        let apis = [ApiVersions::new(ApiKey::PING, 0, 0)];
        let mut client = Self { stream, next: 1 };
        client.send(
            Flags::EMPTY,
            0,
            &HelloRequest::new("serve", "0.0.0", "test", "test", List::new(&apis)),
            &[],
        );
        assert!(matches!(client.read().response(), Response::Hello(_)));
        client
    }

    fn send<'m, M: Message<'m>>(
        &mut self,
        flags: Flags,
        deadline_ms: u32,
        message: &M,
        data: &[u8],
    ) -> u32 {
        let id = self.next;
        self.next += 1;
        let mut out = Vec::new();
        frame::encode(
            &mut out,
            RequestId::new(id),
            flags,
            deadline_ms,
            message,
            data.len(),
        )
        .unwrap();
        out.extend_from_slice(data);
        self.stream.write_all(&out).unwrap();
        id
    }

    fn read(&mut self) -> Got {
        let mut bytes = vec![0; HEADER_LEN];
        self.stream
            .read_exact(&mut bytes)
            .expect("connection closed");
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap());
        bytes.resize(usize::try_from(len).unwrap(), 0);
        self.stream.read_exact(&mut bytes[HEADER_LEN..]).unwrap();
        let Ok(Decoded::Frame(frame, _)) = frame::decode(&bytes, u32::MAX) else {
            panic!("not a frame");
        };
        Got {
            header: frame.header,
            meta: frame.meta.to_vec(),
            data: frame.data.to_vec(),
        }
    }

    fn call<'m, M: Message<'m>>(&mut self, message: &M, data: &[u8]) -> Got {
        let id = self.send(Flags::EMPTY, 0, message, data);
        let got = self.read();
        assert_eq!(got.header.request_id.get(), id);
        got
    }

    fn create(&mut self, name: &str, partitions: u32) -> (StreamUid, Vec<(PartitionUid, ShardId)>) {
        self.create_with(name, partitions, &[])
    }

    fn create_with(
        &mut self,
        name: &str,
        partitions: u32,
        configs: &[ConfigEntry<'_>],
    ) -> (StreamUid, Vec<(PartitionUid, ShardId)>) {
        let subjects = ["orders.>"];
        let token = RequestToken::new(u128::from(self.next) << 64 | 7);
        let got = self.call(
            &CreateStreamRequest::new(
                name,
                List::new(&subjects),
                partitions,
                List::new(configs),
                token,
            ),
            &[],
        );
        let Response::CreateStream(created) = got.response() else {
            panic!("{got:?}");
        };
        let stream = created.stream.unwrap();
        (stream.stream_uid, self.placement(name))
    }

    /// Each partition of stream `name`, with the shard that serves it.
    fn placement(&mut self, name: &str) -> Vec<(PartitionUid, ShardId)> {
        let names = [name];
        let got = self.call(&MetadataRequest::new(List::new(&names), 0, None), &[]);
        let Response::Metadata(metadata) = got.response() else {
            panic!("{got:?}");
        };
        let stream = metadata.streams.iter().next().unwrap();
        assert_eq!(stream.error_code, ErrorCode::NONE);
        stream
            .partitions
            .iter()
            .map(|p| (p.partition_uid, p.shard))
            .collect()
    }

    fn produce(&mut self, acks: Acks, partition: PartitionUid, batch: &[u8]) -> Got {
        let parts = [ProducePartition::new(partition, 1)];
        self.call(&ProduceRequest::new(acks, List::new(&parts)), batch)
    }

    fn fetch(&mut self, partition: PartitionUid, position: Position, wait_ms: u32) -> Got {
        let parts = [FetchPartition::new(partition, position, 1 << 20)];
        self.call(
            &FetchRequest::new(1 << 20, wait_ms, 1, None, List::new(&parts)),
            &[],
        )
    }
}

fn orders(partition: PartitionUid, n: usize, at_ms: i64) -> Vec<u8> {
    let subjects = vec!["orders.eu.created"; n];
    sample::batch(partition, &subjects, b"value", at_ms, None).unwrap()
}

/// The base offset a produce answer gives its one partition.
fn base_offset(got: &Got) -> Offset {
    let Response::Produce(produce) = got.response() else {
        panic!("{got:?}");
    };
    let part = produce.partitions.iter().next().unwrap();
    assert_eq!(part.error_code, ErrorCode::NONE, "{:?}", part.error_message);
    part.base_offset
}

/// The batches and high watermark a fetch answer gives its one partition.
fn fetched(got: &Got) -> (u32, Offset) {
    let Response::Fetch(fetch) = got.response() else {
        panic!("{got:?}");
    };
    let part = fetch.partitions.iter().next().unwrap();
    assert_eq!(part.error_code, ErrorCode::NONE);
    (part.batch_count, part.high_watermark)
}

/// The batches in a push.
fn pushed(got: &Got) -> u32 {
    SubscribePush::decode(&got.meta).unwrap().batch_count
}

fn on(placement: &[(PartitionUid, ShardId)], shard: u16) -> PartitionUid {
    placement
        .iter()
        .find(|(_, s)| *s == ShardId::new(shard))
        .map(|(p, _)| *p)
        .expect("a partition on that shard")
}

#[test]
fn streams_are_created_described_altered_and_deleted() {
    let dir = temp_dir("admin");
    let server = Server::start(&dir);
    // A change sent to shard 1 is made by the metadata on shard 0.
    let mut client = Client::connect(server.addrs[1]);
    let (uid, placement) = client.create("orders", 2);
    assert_eq!(placement.len(), 2);
    let got = client.call(&DescribeStreamRequest::new(StreamRef::Name("orders")), &[]);
    let Response::DescribeStream(described) = got.response() else {
        panic!("{got:?}");
    };
    assert_eq!(described.stream.unwrap().stream_uid, uid);
    let got = client.call(
        &AlterStreamRequest::new(uid, 1, List::new(&[]), Some(4), RequestToken::new(9)),
        &[],
    );
    assert!(
        matches!(got.response(), Response::AlterStream(_)),
        "{got:?}"
    );
    // Both shards serve the new partitions at once.
    let placement = client.placement("orders");
    assert_eq!(placement.len(), 4);
    for (partition, shard) in &placement {
        let mut direct = Client::connect(server.addrs[usize::from(shard.get())]);
        let got = direct.produce(Acks::Quorum, *partition, &orders(*partition, 1, 1));
        assert_eq!(base_offset(&got), Offset::ZERO);
    }
    let got = client.call(
        &DeleteStreamRequest::new(uid, 2, RequestToken::new(10)),
        &[],
    );
    assert_eq!(got.status().0, ErrorCode::NONE, "{got:?}");
    let got = client.call(&DescribeStreamRequest::new(StreamRef::Name("orders")), &[]);
    assert_eq!(got.status().0, ErrorCode::UNKNOWN_STREAM);
    server.stop();
}

#[test]
fn a_request_on_the_wrong_shard_is_forwarded_once_and_answered() {
    let dir = temp_dir("forward");
    let server = Server::start(&dir);
    let mut on_zero = Client::connect(server.addrs[0]);
    let (_, placement) = on_zero.create("orders", 4);
    let remote = on(&placement, 1);
    let got = on_zero.produce(Acks::Quorum, remote, &orders(remote, 3, 1));
    assert_eq!(base_offset(&got), Offset::ZERO);
    assert_eq!(
        got.status().1,
        Some(ShardId::new(1)),
        "the answer names the right shard"
    );
    let got = on_zero.fetch(remote, Position::Earliest, 0);
    assert_eq!(fetched(&got), (1, Offset::new(3)));
    // The shard that serves it reads the same records.
    let mut on_one = Client::connect(server.addrs[1]);
    let got = on_one.fetch(remote, Position::Earliest, 0);
    assert_eq!(fetched(&got), (1, Offset::new(3)));
    assert_eq!(got.status().1, None, "no hint on the right shard");
    // A subscription is never forwarded: the client is told where to go.
    let id = on_zero.send(
        Flags::EMPTY,
        0,
        &SubscribeRequest::new(
            remote,
            Position::Earliest,
            None,
            Credits::new(1, 1 << 20),
            None,
        ),
        &[],
    );
    let got = on_zero.read();
    assert_eq!(got.header.request_id.get(), id);
    assert_eq!(
        got.status(),
        (ErrorCode::WRONG_SHARD, Some(ShardId::new(1)))
    );
    server.stop();
}

#[test]
fn records_are_fetched_by_offset_timestamp_earliest_and_latest() {
    let dir = temp_dir("fetch");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 1);
    let p = placement[0].0;
    let mut shard = Client::connect(server.addrs[usize::from(placement[0].1.get())]);
    for (i, at) in [(0, 1000), (2, 2000), (4, 3000)] {
        let got = shard.produce(Acks::Leader, p, &orders(p, 2, at));
        assert_eq!(base_offset(&got), Offset::new(i));
    }
    let got = shard.fetch(p, Position::Earliest, 0);
    assert_eq!(fetched(&got), (3, Offset::new(6)));
    assert!(!got.data.is_empty(), "the batches come in the data");
    let got = shard.fetch(p, Position::Offset(Offset::new(4)), 0);
    assert_eq!(fetched(&got), (1, Offset::new(6)));
    let got = shard.fetch(p, Position::Timestamp(2000), 0);
    assert_eq!(fetched(&got), (2, Offset::new(6)));
    let got = shard.fetch(p, Position::Latest, 0);
    assert_eq!(fetched(&got), (0, Offset::new(6)));
    server.stop();
}

#[test]
fn a_fetch_at_the_end_waits_for_new_records() {
    let dir = temp_dir("longpoll");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 2);
    // The wait is on the other shard, so it is forwarded too.
    let p = on(&placement, 1);
    let parts = [FetchPartition::new(p, Position::Latest, 1 << 20)];
    let id = client.send(
        Flags::EMPTY,
        0,
        &FetchRequest::new(1 << 20, 10_000, 1, None, List::new(&parts)),
        &[],
    );
    thread::sleep(Duration::from_millis(100));
    let mut producer = Client::connect(server.addrs[1]);
    let started = Instant::now();
    assert_eq!(
        base_offset(&producer.produce(Acks::Quorum, p, &orders(p, 1, 5))),
        Offset::ZERO
    );
    let got = client.read();
    assert_eq!(got.header.request_id.get(), id);
    assert_eq!(fetched(&got), (1, Offset::new(1)));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "woken by the record, not the wait"
    );
    // With nothing new, the fetch answers empty when its wait ends.
    let started = Instant::now();
    let got = client.fetch(p, Position::Latest, 200);
    assert_eq!(fetched(&got), (0, Offset::new(1)));
    assert!(started.elapsed() >= Duration::from_millis(200));
    server.stop();
}

#[test]
fn a_deadline_shorter_than_the_wait_ends_the_fetch() {
    let dir = temp_dir("deadline");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 1);
    let parts = [FetchPartition::new(
        placement[0].0,
        Position::Latest,
        1 << 20,
    )];
    let id = client.send(
        Flags::EMPTY,
        100,
        &FetchRequest::new(1 << 20, 10_000, 1, None, List::new(&parts)),
        &[],
    );
    let got = client.read();
    assert_eq!(got.header.request_id.get(), id);
    assert_eq!(got.status().0, ErrorCode::DEADLINE_EXCEEDED);
    server.stop();
}

#[test]
fn a_subscription_pushes_records_within_its_credits_until_cancelled() {
    let dir = temp_dir("subscribe");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 1);
    let (p, shard) = placement[0];
    let mut consumer = Client::connect(server.addrs[usize::from(shard.get())]);
    let mut producer = Client::connect(server.addrs[usize::from(shard.get())]);
    for _ in 0..3 {
        producer.produce(Acks::Quorum, p, &orders(p, 1, 1));
    }
    let id = consumer.send(
        Flags::EMPTY,
        0,
        &SubscribeRequest::new(p, Position::Earliest, None, Credits::new(2, 1 << 20), None),
        &[],
    );
    let first = consumer.read();
    assert_eq!(first.header.request_id.get(), id);
    assert_eq!(first.header.kind, Kind::Response);
    assert!(!first.header.flags.contains(Flags::END));
    let push = consumer.read();
    assert_eq!(push.header.kind, Kind::Push);
    assert_eq!(push.header.request_id.get(), id);
    assert_eq!(pushed(&push), 2, "one push holds what the credit covers");
    // Out of credit: the third record waits until more is granted.
    consumer
        .stream
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut probe = [0; 1];
    assert!(
        consumer.stream.peek(&mut probe).is_err(),
        "nothing past the credit"
    );
    consumer.stream.set_read_timeout(Some(DEADLINE)).unwrap();
    consumer.send(
        Flags::NO_REPLY,
        0,
        &CreditRequest::new(RequestId::new(id), Credits::new(10, 1 << 20)),
        &[],
    );
    let push = consumer.read();
    assert_eq!(push.header.kind, Kind::Push);
    assert_eq!(pushed(&push), 1);
    // A new record is pushed as it is committed.
    producer.produce(Acks::Quorum, p, &orders(p, 1, 1));
    assert_eq!(consumer.read().header.kind, Kind::Push);
    let cancel = Header::cancel(ApiKey::SUBSCRIBE, RequestId::new(id));
    consumer
        .stream
        .write_all(&cancel.encode(0, 0).unwrap())
        .unwrap();
    let end = consumer.read();
    assert_eq!(end.status().0, ErrorCode::CANCELLED);
    assert!(end.header.flags.contains(Flags::END));
    server.stop();
}

#[test]
fn acks_none_is_written_without_an_answer() {
    let dir = temp_dir("acksnone");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 2);
    let p = on(&placement, 1);
    let parts = [ProducePartition::new(p, 1)];
    for _ in 0..5 {
        client.send(
            Flags::NO_REPLY,
            0,
            &ProduceRequest::new(Acks::None, List::new(&parts)),
            &orders(p, 1, 1),
        );
    }
    // The next answered request is the first frame to come back.
    let got = client.fetch(p, Position::Earliest, 1000);
    let (batches, _) = fetched(&got);
    assert!(batches >= 1);
    server.stop();
}

#[test]
fn an_idempotent_retry_gets_the_first_offsets_after_a_restart() {
    let dir = temp_dir("restart");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 2);
    let p = on(&placement, 1);
    let got = client.call(&InitProducerIdRequest::new(Some("billing"), None), &[]);
    let Response::InitProducerId(init) = got.response() else {
        panic!("{got:?}");
    };
    let producer = init.producer.unwrap();
    let from = From {
        id: i64::try_from(producer.id.get()).unwrap(),
        epoch: i16::try_from(producer.epoch.get()).unwrap(),
        sequence: 0,
    };
    let batch = sample::batch(p, &["orders.a", "orders.b"], b"v", 1, Some(from)).unwrap();
    client.produce(Acks::Quorum, p, &orders(p, 1, 1));
    assert_eq!(
        base_offset(&client.produce(Acks::Quorum, p, &batch)),
        Offset::new(1)
    );
    server.stop();

    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    assert_eq!(
        client.placement("orders").len(),
        2,
        "the stream is still there"
    );
    // The retry of a batch written before the restart is not written again.
    assert_eq!(
        base_offset(&client.produce(Acks::Quorum, p, &batch)),
        Offset::new(1)
    );
    let got = client.fetch(p, Position::Earliest, 0);
    assert_eq!(fetched(&got), (2, Offset::new(3)));
    server.stop();
}

/// The one log file of the node at `dir` that holds a batch.
fn log_file(dir: &Path) -> PathBuf {
    let mut found = Vec::new();
    let mut dirs = vec![dir.join("streams")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "log")
                && std::fs::read(&path).unwrap()[4096..]
                    .iter()
                    .any(|&byte| byte != 0)
            {
                found.push(path);
            }
        }
    }
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
}

fn says(log: &[String], what: &str) -> bool {
    log.iter().any(|line| line.contains(what))
}

/// A graceful stop closes every partition and says so on the disk, so the
/// next start reads no batch; after a kill it reads what the last recovery
/// point leaves out.
#[test]
fn a_clean_stop_leaves_nothing_to_recover_and_a_kill_does() {
    let dir = temp_dir("clean-stop");
    let mark = dir.join("clean-shutdown");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 2);
    for shard in [0, 1] {
        let p = on(&placement, shard);
        base_offset(&client.produce(Acks::Quorum, p, &orders(p, 2, 1)));
    }
    assert!(!mark.exists(), "the node runs");
    server.stop();
    assert!(mark.exists());

    let server = Server::start(&dir);
    assert!(!mark.exists(), "the start took it");
    assert!(!says(&server.log, "recovery"), "{:#?}", server.log);
    assert!(!says(&server.log, "not clean"), "{:#?}", server.log);
    let mut client = Client::connect(server.addrs[0]);
    for shard in [0, 1] {
        let p = on(&placement, shard);
        assert_eq!(
            fetched(&client.fetch(p, Position::Earliest, 0)),
            (1, Offset::new(2))
        );
        base_offset(&client.produce(Acks::Quorum, p, &orders(p, 2, 1)));
    }
    // Dropping it kills it.
    drop(server);
    assert!(!mark.exists());

    let server = Server::start(&dir);
    assert!(
        says(&server.log, "the last stop was not clean"),
        "{:#?}",
        server.log
    );
    for shard in ["[shard-0] ", "[shard-1] "] {
        let line = format!("{shard}recovery read ");
        assert!(says(&server.log, &line), "{:#?}", server.log);
    }
    let mut client = Client::connect(server.addrs[0]);
    let p = on(&placement, 1);
    assert_eq!(
        fetched(&client.fetch(p, Position::Earliest, 0)),
        (2, Offset::new(4))
    );
    server.stop();
    std::fs::remove_dir_all(dir).unwrap();
}

/// A byte that went bad on the disk takes out its batch and no other: a
/// fetch of it is refused with an error that says where to read on, the
/// records around it are served, and the node's log names the damage.
#[test]
fn a_fetch_of_damaged_records_says_so_and_the_rest_is_served() {
    let dir = temp_dir("damage");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 1);
    let (p, _) = placement[0];
    let batch = orders(p, 2, 1);
    for _ in 0..3 {
        base_offset(&client.produce(Acks::Quorum, p, &batch));
    }
    server.stop();

    let path = log_file(&dir);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[4096 + batch.len() + batch.len() / 2] ^= 1;
    std::fs::write(&path, bytes).unwrap();

    let mut server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let mut at = |offset| client.fetch(p, Position::Offset(Offset::new(offset)), 0);
    for offset in [2, 3] {
        let got = at(offset);
        let Response::Fetch(fetch) = got.response() else {
            panic!("{got:?}");
        };
        let part = fetch.partitions.iter().next().unwrap();
        assert_eq!(part.error_code, ErrorCode::DATA_DAMAGED);
        assert_eq!(part.batch_count, 0);
        assert_eq!(part.next_offset, Offset::new(4), "where to read on");
    }
    assert_eq!(fetched(&at(0)), (1, Offset::new(6)));
    assert_eq!(fetched(&at(4)), (1, Offset::new(6)));
    let line = server.lines.recv_timeout(DEADLINE).unwrap();
    assert!(
        line.contains("warning: stream orders, partition")
            && line.contains("offsets 2 up to 4 are damaged on disk"),
        "{line}"
    );
    server.log.push(line);
    server.stop();
    std::fs::remove_dir_all(dir).unwrap();
}

fn wall_ms() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(since.as_millis()).unwrap()
}

#[test]
fn a_stream_stamped_on_append_carries_the_nodes_time() {
    let dir = temp_dir("append-time");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let stamp = [ConfigEntry::new("timestamp_type", "append")];
    let (_, placement) = client.create_with("orders", 2, &stamp);
    let p = on(&placement, 0);
    let mut shard = Client::connect(server.addrs[0]);
    let before = wall_ms();
    let got = shard.produce(Acks::Quorum, p, &orders(p, 2, 1_000));
    let after = wall_ms();
    assert_eq!(base_offset(&got), Offset::ZERO);
    let got = shard.fetch(p, Position::Earliest, 0);
    assert_eq!(fetched(&got).0, 1);
    let Ok(batch::Decoded::Batch(view, _)) = batch::decode(&got.data, p, &batch::Limits::DEFAULT)
    else {
        panic!("{got:?}");
    };
    assert!(view.attributes().is_log_append_time());
    assert!(
        (before..=after).contains(&view.max_timestamp()),
        "{} is not between {before} and {after}",
        view.max_timestamp()
    );
    server.stop();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_long_poll_ends_at_once_when_the_node_stops() {
    let dir = temp_dir("drain-long-poll");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 2);
    let p = on(&placement, 0);
    let mut shard = Client::connect(server.addrs[0]);
    let parts = [FetchPartition::new(p, Position::Latest, 1 << 20)];
    let id = shard.send(
        Flags::EMPTY,
        0,
        &FetchRequest::new(1 << 20, 10_000, 1, None, List::new(&parts)),
        &[],
    );
    // It only waits for records that may never come, so the client is told
    // to look elsewhere rather than kept until its time is up.
    thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    server.sigterm();
    let got = shard.read();
    assert_eq!(got.header.request_id.get(), id);
    assert_eq!(got.status().0, ErrorCode::SHUTTING_DOWN, "{got:?}");
    server.wait();
    assert!(started.elapsed() < Duration::from_secs(5));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_client_slow_to_read_keeps_its_connection_and_its_deadlines() {
    let dir = temp_dir("slow-reader");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 2);
    let p = on(&placement, 0);
    let mut shard = Client::connect(server.addrs[0]);
    let parts = [FetchPartition::new(p, Position::Latest, 1 << 20)];
    let fetch = shard.send(
        Flags::EMPTY,
        500,
        &FetchRequest::new(1 << 20, 60_000, 1, None, List::new(&parts)),
        &[],
    );
    // Far more answers than the socket buffers hold: the node is still
    // blocked writing to us when the fetch's deadline passes.
    let mut requests = Vec::new();
    for id in 0..200_000_u32 {
        frame::encode(
            &mut requests,
            RequestId::new(1_000 + id),
            Flags::EMPTY,
            0,
            &MetadataRequest::new(List::new(&[]), 0, None),
            0,
        )
        .unwrap();
    }
    let mut writer = shard.stream.try_clone().unwrap();
    let sent = thread::spawn(move || writer.write_all(&requests).is_ok());
    thread::sleep(Duration::from_millis(1_500));
    let mut answered = 0;
    let expired = loop {
        let got = shard.read();
        if got.header.request_id.get() == fetch {
            break got;
        }
        answered += 1;
    };
    // The shard ends the wait at the deadline too, so the fetch is answered
    // once, either by the session's deadline or empty by the shard,
    // whichever the node reads first once it can write again.
    match expired.status().0 {
        ErrorCode::DEADLINE_EXCEEDED => {}
        ErrorCode::NONE => assert_eq!(fetched(&expired).0, 0),
        other => panic!("{other:?}: {expired:?}"),
    }
    assert!(answered > 0, "the fetch ended before the backlog was sent");
    while answered < 200_000 {
        shard.read();
        answered += 1;
    }
    assert!(sent.join().unwrap());
    server.stop();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_backlog_larger_than_one_push_is_pushed_in_turn() {
    let dir = temp_dir("backlog");
    let server = Server::start(&dir);
    let mut client = Client::connect(server.addrs[0]);
    let (_, placement) = client.create("orders", 1);
    let (p, shard) = placement[0];
    let mut producer = Client::connect(server.addrs[usize::from(shard.get())]);
    // Three megabytes of records, three times what one push carries.
    let batch = orders(p, 512, 1);
    let batches = (3 << 20) / batch.len() + 1;
    for _ in 0..batches {
        producer.produce(Acks::Quorum, p, &batch);
    }
    let mut consumer = Client::connect(server.addrs[usize::from(shard.get())]);
    consumer.send(
        Flags::EMPTY,
        0,
        &SubscribeRequest::new(
            p,
            Position::Earliest,
            None,
            Credits::new(1 << 20, 1 << 30),
            None,
        ),
        &[],
    );
    assert_eq!(consumer.read().header.kind, Kind::Response);
    let mut got = 0;
    let mut pushes = 0;
    while got < batches {
        let push = consumer.read();
        assert_eq!(push.header.kind, Kind::Push);
        got += usize::try_from(pushed(&push)).unwrap();
        pushes += 1;
    }
    assert_eq!(got, batches);
    assert!(pushes >= 3, "{pushes} pushes");
    server.stop();
    std::fs::remove_dir_all(dir).unwrap();
}
