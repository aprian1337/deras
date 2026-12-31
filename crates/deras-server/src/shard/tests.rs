// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake};

use deras_io::Network;
use deras_io::compio::{CompioNetwork, CompioStream, bind_std, runtime};
use deras_proto::api::{ApiKey, ApiVersions, DeleteStreamRequest, HelloRequest, List, PingRequest};
use deras_proto::frame::{self, Decoded, Flags, Kind, PREAMBLE, RequestId};
use deras_proto::{RequestToken, StreamUid};

use super::*;

// Clock

#[test]
fn the_clock_counts_from_its_start() {
    let clock = Clock::new();
    std::thread::sleep(Duration::from_millis(2));
    assert!(clock.now() >= Instant::from_nanos(2_000_000));
    let skew = clock.to_std(clock.now()).elapsed();
    assert!(skew < Duration::from_millis(100), "{skew:?}");
}

#[test]
fn a_time_past_the_system_clock_is_a_year_away() {
    let at = Clock::new().to_std(Instant::from_nanos(u64::MAX));
    let away = at.duration_since(std::time::Instant::now());
    assert!(away > Duration::from_hours(364 * 24), "{away:?}");
    assert!(away <= Duration::from_hours(365 * 24), "{away:?}");
}

// Stopping

#[test]
fn a_shard_keeps_its_partitions_until_every_shard_has_drained() {
    let stops = Stops::new(2);
    runtime(deras_io::compio::Driver::Polling)
        .unwrap()
        .block_on(async {
            let first = Arc::clone(&stops);
            let first = compio::runtime::spawn(async move { first.all_drained().await });
            compio::time::sleep(3 * DRAIN_POLL).await;
            assert!(!first.is_finished(), "the other shard still serves");
            compio::time::timeout(Duration::from_secs(10), stops.all_drained())
                .await
                .expect("both have drained");
            compio::time::timeout(Duration::from_secs(10), first)
                .await
                .expect("both have drained")
                .unwrap();
        });
}

#[test]
fn only_the_last_shard_to_close_marks_the_stop() {
    let stops = Stops::new(3);
    assert_eq!([(); 3].map(|()| stops.closed()), [false, false, true]);
}

#[test]
fn only_connections_past_the_deadline_are_cut_off() {
    assert_eq!(cut_off(false, 0), None);
    assert_eq!(cut_off(false, 3), None);
    assert_eq!(cut_off(true, 0), None, "it waited for another shard");
    assert_eq!(
        cut_off(true, 3).as_deref(),
        Some("drain deadline passed, closing 3 connections")
    );
}

// Read buffer

#[test]
fn an_empty_buffer_shrinks_back() {
    let mut input = Vec::with_capacity(1 << 20);
    make_room(&mut input, 24, 0);
    assert_eq!(input.capacity(), 8 * 1024);
}

#[test]
fn a_buffer_keeps_only_the_room_of_the_frame_it_is_in() {
    let mut input = Vec::with_capacity(1 << 20);
    input.extend_from_slice(&vec![7; 100_000]);
    make_room(&mut input, 200_000, 0);
    assert_eq!(input.capacity(), 200_000, "the frame before was larger");
    assert_eq!(input, vec![7; 100_000]);
    input.truncate(60_000);
    make_room(&mut input, 200_000, 0);
    assert_eq!(input.capacity(), 200_000, "most of the room is used");
    input.truncate(50_000);
    make_room(&mut input, 50_000, 0);
    assert_eq!(input.capacity(), 200_000, "a quarter of it is still used");
}

#[test]
fn a_large_frame_grows_the_buffer_as_its_bytes_arrive() {
    let needed = 4 << 20;
    let mut input = Vec::new();
    make_room(&mut input, needed, 0);
    assert!(
        (8 * 1024..16 * 1024).contains(&input.capacity()),
        "{}",
        input.capacity()
    );
    input.resize(input.capacity(), 0);
    let len = input.len();
    make_room(&mut input, needed, 0);
    assert!(input.capacity() >= 4 * len, "{}", input.capacity());
    assert!(input.capacity() < needed, "{}", input.capacity());
}

/// A connection that sends large frames does not grow its buffer in steps for
/// each, but one that only announces them does.
#[test]
fn frames_as_large_as_those_before_get_their_room_at_once() {
    let mut frames = Frames::default();
    let needed = 200_000;
    assert_eq!(frames.next(false, needed), 0);
    assert_eq!(frames.next(false, needed), 0, "it did not come yet");
    let proven = frames.next(true, 24);
    assert_eq!(proven, needed);
    let mut input = Vec::with_capacity(needed);
    make_room(&mut input, 24, proven);
    assert!(input.capacity() < 16 * 1024, "nothing comes");
    input.extend_from_slice(&[7; 1000]);
    make_room(&mut input, needed, frames.next(false, needed));
    assert_eq!(input.capacity(), needed);
    make_room(&mut input, needed, frames.next(false, needed));
    assert_eq!(input, [7; 1000]);
    // Frames past the limit grow in steps from there.
    frames.next(false, 9 * PROVEN);
    assert_eq!(frames.next(true, 100), PROVEN);
    // It is forgotten once only smaller ones come.
    let left: Vec<_> = (0..4).map(|_| frames.next(true, 100)).collect();
    assert_eq!(left, [PROVEN / 2, PROVEN / 4, PROVEN / 8, PROVEN / 16]);
}

// Connection count

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count(AtomicUsize::new(0)));
    (Arc::clone(&count), Waker::from(Arc::clone(&count)))
}

fn poll_room(connections: &Connections, waker: &Waker) -> Poll<()> {
    let room = pin!(connections.room());
    room.poll(&mut Context::from_waker(waker))
}

fn full() -> Connections {
    let connections = Connections::default();
    connections.active.set(MAX_CONNECTIONS);
    connections
}

#[test]
fn a_shard_accepts_up_to_its_limit() {
    let connections = Connections::default();
    connections.active.set(MAX_CONNECTIONS - 1);
    let (_, waker) = counting();
    assert_eq!(poll_room(&connections, &waker), Poll::Ready(()));
    connections.open();
    assert_eq!(poll_room(&connections, &waker), Poll::Pending);
}

#[test]
fn a_full_shard_says_so_once() {
    let connections = Connections::default();
    assert!(connections.became_full());
    assert!(!connections.became_full());
}

#[test]
fn an_accept_loop_waits_once_however_often_it_asks() {
    let connections = full();
    let (_, waker) = counting();
    assert_eq!(poll_room(&connections, &waker), Poll::Pending);
    assert_eq!(poll_room(&connections, &waker.clone()), Poll::Pending);
    assert_eq!(connections.waiting.borrow().len(), 1);
    let (_, other) = counting();
    assert_eq!(poll_room(&connections, &other), Poll::Pending);
    assert_eq!(connections.waiting.borrow().len(), 2);
}

#[test]
fn a_closed_connection_wakes_the_waiting_accept_loops() {
    let connections = full();
    let (count, waker) = counting();
    assert_eq!(poll_room(&connections, &waker), Poll::Pending);
    connections.close();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert_eq!(connections.waiting.borrow().len(), 0);
    assert_eq!(poll_room(&connections, &waker), Poll::Ready(()));
    // Room was never short again, so a later close wakes nobody.
    connections.open();
    connections.close();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
}

// Connections over TCP

/// The shard a test connection is served by.
struct Served {
    handshake_timeout: Duration,
    idle_timeout: Duration,
}

impl Served {
    fn shard(&self) -> Rc<Shard> {
        let clock = Clock::new();
        let ring = crate::ring::ports(1, 32).remove(0);
        let hub = Rc::new(Hub::new(
            ring,
            (clock, Arc::new(Ahead::new(Duration::ZERO, 1))),
            Pool::own(),
            Arc::default(),
            &DataConfig {
                max_jobs: 64,
                ..DataConfig::small()
            },
        ));
        Rc::new(Shard {
            node: Rc::new(conn::Node {
                version: "1.2.3",
                shard: ShardId::new(0),
                port: 7400,
                shard_ports: vec![7401],
                limits: Limits {
                    idle_timeout: self.idle_timeout,
                    handshake_timeout: self.handshake_timeout,
                    ..Limits::default()
                },
            }),
            clock,
            shutdown: Shutdown::default(),
            connections: Connections::default(),
            hub,
        })
    }
}

/// Runs `client` against a connection served on a thread of its own, with
/// `stop` able to start the shard's shutdown, and returns whether the
/// connection ended within `within` of the client finishing. A connection
/// stuck in a loop fails the test instead of hanging it.
fn serve_one<F: Future<Output = ()>>(
    served: &Served,
    within: Duration,
    client: impl FnOnce(CompioStream, mpsc::Sender<()>) -> F,
) -> bool {
    let listener = bind_std("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let (ended, ending) = mpsc::channel();
    let (stop, stopped) = mpsc::channel::<()>();
    let (handshake_timeout, idle_timeout) = (served.handshake_timeout, served.idle_timeout);
    std::thread::spawn(move || {
        let served = Served {
            handshake_timeout,
            idle_timeout,
        };
        runtime(deras_io::compio::Driver::Polling)
            .unwrap()
            .block_on(async move {
                let shard = served.shard();
                let listener = CompioListener::from_std(listener).unwrap();
                let (stream, _) = listener.accept().await.unwrap();
                let watcher = Rc::clone(&shard);
                compio::runtime::spawn(async move {
                    while stopped.try_recv().is_err() {
                        compio::time::sleep(Duration::from_millis(5)).await;
                    }
                    watcher.shutdown.trigger();
                })
                .detach();
                connection(stream, "127.0.0.1", &shard).await;
                assert_eq!(shard.connections.active.get(), 0);
                let _ = ended.send(());
            });
    });
    runtime(deras_io::compio::Driver::Polling)
        .unwrap()
        .block_on(async {
            let stream = CompioNetwork.connect(addr).await.unwrap();
            let finished = compio::time::timeout(within, client(stream, stop)).await;
            assert!(finished.is_ok(), "the client got no answer");
        });
    ending.recv_timeout(within).is_ok()
}

fn hello() -> Vec<u8> {
    let apis = [
        ApiVersions::new(ApiKey::PING, 0, 0),
        ApiVersions::new(ApiKey::DELETE_STREAM, 0, 0),
    ];
    let hello = HelloRequest::new("test", "0.0.1", "client", "app", List::new(&apis));
    let mut out = PREAMBLE.to_vec();
    frame::encode(&mut out, RequestId::new(1), Flags::EMPTY, 0, &hello, 0).unwrap();
    out
}

fn ping(id: u32) -> Vec<u8> {
    let mut out = Vec::new();
    frame::encode(
        &mut out,
        RequestId::new(id),
        Flags::EMPTY,
        0,
        &PingRequest::new(7),
        0,
    )
    .unwrap();
    out
}

/// Reads until `got` holds a whole frame after `skip` bytes, and returns the
/// id it answers, or `None` if the connection closed first.
async fn answer(stream: &mut CompioStream, got: &mut Vec<u8>, skip: usize) -> Option<u32> {
    loop {
        if let Some(rest) = got.get(skip..)
            && let Ok(Decoded::Frame(frame, len)) = frame::decode(rest, u32::MAX)
        {
            assert_eq!(frame.header.kind, Kind::Response);
            let id = frame.header.request_id.get();
            got.drain(..skip + len);
            return Some(id);
        }
        let (n, buf) = stream.read(std::mem::take(got)).await;
        *got = buf;
        if n.unwrap_or(0) == 0 {
            return None;
        }
        got.reserve(4096);
    }
}

async fn closed(stream: &mut CompioStream) -> bool {
    let (n, _) = stream.read(Vec::with_capacity(64)).await;
    n.is_ok_and(|n| n == 0)
}

const SLOW: Served = Served {
    handshake_timeout: Duration::from_secs(10),
    idle_timeout: Duration::from_secs(10),
};

#[test]
fn a_connection_ends_when_its_client_closes() {
    let ended = serve_one(&SLOW, Duration::from_secs(2), |mut client, _| async move {
        write_all(&mut client, hello()).await.0.unwrap();
        let mut got = Vec::with_capacity(4096);
        assert_eq!(answer(&mut client, &mut got, PREAMBLE.len()).await, Some(1));
        client.shutdown().await.unwrap();
    });
    assert!(ended);
}

#[test]
fn a_client_that_sends_nothing_is_closed_at_the_handshake_timeout() {
    let served = Served {
        handshake_timeout: Duration::from_millis(100),
        idle_timeout: Duration::from_secs(10),
    };
    let ended = serve_one(
        &served,
        Duration::from_secs(2),
        |mut client, _| async move {
            assert!(closed(&mut client).await);
        },
    );
    assert!(ended);
}

#[test]
fn a_frame_keeps_the_connection_open_past_the_handshake_timeout() {
    // The timer set for the handshake fires, finds the idle timeout moved by
    // the frames since, and waits again instead of closing.
    let served = Served {
        handshake_timeout: Duration::from_millis(100),
        idle_timeout: Duration::from_secs(10),
    };
    let ended = serve_one(
        &served,
        Duration::from_secs(2),
        |mut client, _| async move {
            write_all(&mut client, hello()).await.0.unwrap();
            let mut got = Vec::with_capacity(4096);
            assert_eq!(answer(&mut client, &mut got, PREAMBLE.len()).await, Some(1));
            compio::time::sleep(Duration::from_millis(300)).await;
            write_all(&mut client, ping(2)).await.0.unwrap();
            assert_eq!(answer(&mut client, &mut got, 0).await, Some(2));
        },
    );
    assert!(ended);
}

#[test]
fn a_stopping_node_closes_a_waiting_connection() {
    let ended = serve_one(
        &SLOW,
        Duration::from_secs(2),
        |mut client, stop| async move {
            write_all(&mut client, hello()).await.0.unwrap();
            let mut got = Vec::with_capacity(4096);
            assert_eq!(answer(&mut client, &mut got, PREAMBLE.len()).await, Some(1));
            stop.send(()).unwrap();
            assert!(closed(&mut client).await);
        },
    );
    assert!(ended);
}

/// Work that ends one piece after the other while the node stops is each
/// answered as it ends.
#[test]
fn a_stopping_connection_answers_everything_that_ends_in_time() {
    let listener = bind_std("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    runtime(deras_io::compio::Driver::Polling)
        .unwrap()
        .block_on(async {
            let mut client = CompioNetwork.connect(addr).await.unwrap();
            let listener = CompioListener::from_std(listener).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let shard = SLOW.shard();
            let served = Rc::clone(&shard);
            compio::runtime::spawn(async move { connection(stream, "", &served).await }).detach();
            write_all(&mut client, hello()).await.0.unwrap();
            let mut got = Vec::with_capacity(4096);
            assert_eq!(answer(&mut client, &mut got, PREAMBLE.len()).await, Some(1));
            for id in [2, 3, 4] {
                let mut out = Vec::new();
                let token = RequestToken::new(u128::from(id));
                let delete = DeleteStreamRequest::new(StreamUid::new(1), 0, token);
                frame::encode(&mut out, RequestId::new(id), Flags::EMPTY, 0, &delete, 0).unwrap();
                write_all(&mut client, out).await.0.unwrap();
            }
            // Refused one by one, each once the answer before it arrived.
            shard.hub.refuse_admin().await;
            assert_eq!(answer(&mut client, &mut got, 0).await, Some(2));
            shard.shutdown.trigger();
            compio::time::sleep(Duration::from_millis(20)).await;
            for id in [3, 4] {
                {
                    let early = answer(&mut client, &mut got, 0);
                    let early = compio::time::timeout(Duration::from_millis(20), early).await;
                    assert!(early.is_err(), "{id} is still under way");
                }
                got = Vec::with_capacity(4096);
                let ends = async {
                    shard.hub.refuse_admin().await;
                    answer(&mut client, &mut got, 0).await
                };
                let ended = compio::time::timeout(DRAIN_GRACE / 2, ends).await;
                assert_eq!(ended.unwrap(), Some(id));
            }
            let closed = compio::time::timeout(DRAIN_GRACE / 2, closed(&mut client)).await;
            assert!(closed.unwrap(), "nothing is left to wait for");
        });
}

/// A stream in memory takes little until something is written.
#[test]
fn segments_in_memory_start_small() {
    let ahead = |log: LogConfig| log.segment.preallocate_bytes;
    let on_disk = ahead(Direct("data".into()).log());
    assert_eq!(on_disk, ahead(LogConfig::DEFAULT));
    assert!(ahead(Memory.log()) < on_disk);
}

#[cfg(target_os = "linux")]
#[test]
fn a_node_that_was_not_told_to_poll_fell_back() {
    use ActiveDriver::{IoUring, Polling};
    assert!(fell_back(0, Driver::Auto, Polling));
    assert!(!fell_back(1, Driver::Auto, Polling), "one says it");
    assert!(!fell_back(0, Driver::Auto, IoUring));
    assert!(!fell_back(0, Driver::Polling, Polling));
}

#[test]
fn a_connection_reads_no_requests_while_too_much_waits_to_be_written() {
    let listener = bind_std("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    runtime(deras_io::compio::Driver::Polling)
        .unwrap()
        .block_on(async {
            let mut client = CompioNetwork.connect(addr).await.unwrap();
            let listener = CompioListener::from_std(listener).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let shard = SLOW.shard();
            let claim = shard.hub.unwritten().claim(usize::MAX / 2);
            let served = Rc::clone(&shard);
            compio::runtime::spawn(async move { connection(stream, "", &served).await }).detach();
            write_all(&mut client, hello()).await.0.unwrap();
            let mut got = Vec::with_capacity(4096);
            {
                let early = answer(&mut client, &mut got, PREAMBLE.len());
                let early = compio::time::timeout(Duration::from_millis(100), early).await;
                assert!(early.is_err(), "answered before there is room");
            }
            drop(claim);
            got = Vec::with_capacity(4096);
            let late = answer(&mut client, &mut got, PREAMBLE.len());
            let late = compio::time::timeout(Duration::from_secs(5), late).await;
            assert_eq!(late.unwrap(), Some(1));
        });
}
