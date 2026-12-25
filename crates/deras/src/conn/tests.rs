// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The connection against a server that a test plays, frame by frame.

use deras_proto::ClusterId;
use deras_proto::api::{ErrorResponse, MetadataRequest, PingResponse, Status};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{Decoded, Preamble};
use tokio::net::TcpListener;
use tokio::time::sleep;

use super::*;
use crate::config::Layers;

const MS: Duration = Duration::from_millis(1);
/// Longer than anything here takes.
const LONG: Duration = Duration::from_secs(20);

/// What the server of a test says in its handshake.
struct Says {
    max_in_flight: u32,
    max_frame_bytes: u32,
    idle_timeout_ms: u32,
    apis: &'static [ApiVersions],
}

impl Default for Says {
    fn default() -> Self {
        Self {
            max_in_flight: 16,
            max_frame_bytes: 4096,
            idle_timeout_ms: 0,
            apis: SUPPORTED,
        }
    }
}

impl Says {
    fn hello(&self) -> Vec<u8> {
        let mut out = PREAMBLE.to_vec();
        let hello = HelloResponse::new(
            Status::OK,
            "9.9.9",
            ClusterId::new(1),
            NodeId::new(7),
            ShardId::new(2),
            List::new(self.apis),
            self.max_frame_bytes,
            self.max_frame_bytes,
            self.max_in_flight,
            self.idle_timeout_ms,
            List::new(&[]),
        );
        frame::encode(&mut out, RequestId::new(1), Flags::END, 0, &hello, 0).unwrap();
        out
    }
}

/// The server's side of one connection, which a test plays.
struct Peer {
    stream: TcpStream,
    read: Vec<u8>,
}

impl Peer {
    /// The next frame a client sent.
    async fn frame(&mut self) -> Header {
        timeout(LONG, async {
            loop {
                if let Decoded::Frame(frame, used) = frame::decode(&self.read, u32::MAX).unwrap() {
                    let header = frame.header;
                    self.read.drain(..used);
                    return header;
                }
                let read = self.stream.read_buf(&mut self.read).await.unwrap();
                assert_ne!(read, 0, "the client is gone");
            }
        })
        .await
        .unwrap()
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }

    /// Whether the client ends the connection, reading until then.
    async fn ended(&mut self) -> bool {
        let mut rest = Vec::new();
        timeout(LONG, self.stream.read_to_end(&mut rest))
            .await
            .is_ok()
    }
}

fn pong(id: u32, flags: Flags) -> Vec<u8> {
    let mut out = Vec::new();
    let pong = PingResponse::new(Status::OK, 0);
    frame::encode(&mut out, RequestId::new(id), flags, 0, &pong, 0).unwrap();
    out
}

/// Settings of a client, with the request timeout a test waits for.
fn settings(request_timeout: Duration) -> ClientSettings {
    let mut layers = Layers::new();
    layers.code().servers = Some(vec!["localhost".into()]);
    let mut settings = layers.client().unwrap();
    settings.request_timeout = request_timeout;
    settings
}

/// Opens a connection to a server that greets with `hello`.
async fn meet(hello: Vec<u8>, patience: Duration) -> Result<(Arc<Conn>, Peer), Error> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = Address {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
    };
    let settings = settings(patience);
    let accept = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = Peer {
            stream,
            read: Vec::new(),
        };
        while peer.read.len() < PREAMBLE.len() {
            peer.stream.read_buf(&mut peer.read).await.unwrap();
        }
        let preamble = frame::read_preamble(&peer.read).unwrap();
        assert_eq!(preamble, Preamble::Version(frame::FRAMING_VERSION));
        peer.read.drain(..PREAMBLE.len());
        assert_eq!(peer.frame().await.api_key, ApiKey::HELLO);
        peer.send(&hello).await;
        peer
    };
    let (conn, peer) = tokio::join!(Conn::open(&address, &settings), accept);
    Ok((conn?, peer))
}

async fn met(says: Says) -> (Arc<Conn>, Peer) {
    meet(says.hello(), LONG).await.unwrap()
}

fn shared() -> Shared {
    Shared {
        address: "test:1".into(),
        state: Mutex::default(),
        stop: Notify::new(),
        stopped: AtomicBool::new(false),
        started: Instant::now(),
        heard_ms: AtomicU64::new(0),
    }
}

#[test]
fn a_request_gets_an_id_nobody_uses_and_never_zero() {
    let shared = shared();
    assert_eq!(shared.register(Waiter::Ping).unwrap(), 1);
    lock(&shared.state).next_id = u32::MAX - 1;
    assert_eq!(shared.register(Waiter::Ping).unwrap(), u32::MAX);
    assert_eq!(shared.register(Waiter::Ping).unwrap(), 2, "not 0, not 1");
    assert!(shared.is_waiting(1) && !shared.is_waiting(3));
    shared.fail(&Error::Closed);
    assert!(matches!(shared.register(Waiter::Ping), Err(Error::Closed)));
    shared.fail(&shared.lost("later"));
    let kept = lock(&shared.state).lost.clone();
    assert!(
        matches!(kept, Some(Error::Closed)),
        "the first reason stays"
    );
}

#[tokio::test]
async fn a_connection_knows_what_the_server_said() {
    let (conn, _peer) = met(Says::default()).await;
    let greeting = conn.greeting();
    assert_eq!(
        (greeting.node, greeting.shard),
        (NodeId::new(7), ShardId::new(2))
    );
    assert_eq!(greeting.version, "9.9.9");
    assert_eq!(greeting.idle_timeout, Duration::from_secs(45));
    assert_eq!(conn.slots.available_permits(), 14, "two are for pings");
    assert!(conn.address().starts_with("127.0.0.1:"));
    let shown = format!("{conn:?}");
    assert!(
        shown.contains(conn.address()) && shown.contains("9.9.9"),
        "{shown}"
    );
    assert!(conn.is_open());
    conn.close();
    assert!(!conn.is_open());

    let (conn, _peer) = met(Says {
        max_in_flight: 0,
        idle_timeout_ms: 9000,
        ..Says::default()
    })
    .await;
    assert_eq!(conn.slots.available_permits(), 1);
    assert_eq!(conn.greeting().idle_timeout, Duration::from_secs(9));
    assert!(conn.takes_subscription(), "one is always possible");
    conn.subscriptions.store(1, Ordering::Relaxed);
    assert!(!conn.takes_subscription());
    let (conn, _peer) = met(Says::default()).await;
    conn.subscriptions.store(7, Ordering::Relaxed);
    assert!(conn.takes_subscription(), "half of 16 is for them");
    conn.subscriptions.store(8, Ordering::Relaxed);
    assert!(!conn.takes_subscription());
}

/// Nothing is left behind for a server that neither reads what it is sent
/// nor closes its side.
#[tokio::test]
async fn a_dropped_connection_ends_on_both_sides() {
    let (conn, mut peer) = met(Says::default()).await;
    let shared = Arc::downgrade(&conn.shared);
    let more_than_the_kernel_takes = Bytes::from(vec![0; 64 * 1024 * 1024]);
    let queued = conn.queue(Bytes::new(), more_than_the_kernel_takes, None);
    queued.await.unwrap();
    sleep(20 * MS).await;
    drop(conn);
    let gone = async {
        while shared.strong_count() > 0 {
            sleep(MS).await;
        }
    };
    timeout(LONG, gone).await.unwrap();
    assert!(peer.ended().await);
}

#[tokio::test]
async fn a_server_that_greets_wrongly_is_refused() {
    let refused = async |hello: Vec<u8>| {
        let Err(error) = meet(hello, LONG).await else {
            return "it was taken".to_owned();
        };
        error.to_string()
    };
    let mut other = PREAMBLE.to_vec();
    other.extend(pong(1, Flags::END));
    let error = refused(other).await;
    assert!(
        error.ends_with("its first frame does not answer Hello"),
        "{error}"
    );
    let mut request = PREAMBLE.to_vec();
    let hello = HelloRequest::new("x", "1", "c", "a", List::new(SUPPORTED));
    frame::encode(&mut request, RequestId::new(1), Flags::EMPTY, 0, &hello, 0).unwrap();
    let error = refused(request).await;
    assert!(
        error.ends_with("its first frame does not answer Hello"),
        "{error}"
    );
    let mut sorry = PREAMBLE.to_vec();
    let busy = ErrorResponse::new(Status::error(ErrorCode::SERVER_BUSY, "later"));
    frame::encode_error(&mut sorry, ApiKey::HELLO, 0, RequestId::new(1), &busy).unwrap();
    let error = refused(sorry).await;
    assert!(error.contains("refused Hello: later"), "{error}");
}

#[tokio::test]
async fn what_the_server_cannot_take_is_not_sent() {
    let ping = PingRequest::new(1);
    let mut head = Vec::new();
    frame::encode(&mut head, RequestId::new(1), Flags::EMPTY, 0, &ping, 0).unwrap();
    let (conn, mut peer) = met(Says {
        max_frame_bytes: 4096,
        ..Says::default()
    })
    .await;
    let data = |len: usize| Bytes::from(vec![0; len]);
    let room = 4096 - head.len();
    let fits = conn.send(&ping, data(room), LONG).await;
    assert!(fits.is_ok());
    assert_eq!(peer.frame().await.api_key, ApiKey::PING);
    let error = conn.send(&ping, data(room + 1), LONG).await.err().unwrap();
    assert!(
        matches!(
            error,
            CallError::NotSent(Error::MessageTooLarge {
                len: 4097,
                max: 4096
            })
        ),
        "{error:?}"
    );

    let (conn, _peer) = met(Says {
        apis: &[],
        ..Says::default()
    })
    .await;
    let error = conn.call(&ping, "Ping", LONG).await.unwrap_err();
    let error = error.into_error().to_string();
    assert!(
        error.contains("server 9.9.9 does not serve version"),
        "{error}"
    );
}

/// A request nobody waits for any more is cancelled on the server, and
/// one that was answered is not.
#[tokio::test]
async fn a_dropped_request_is_cancelled() {
    let (conn, mut peer) = met(Says::default()).await;
    let ping = PingRequest::new(1);
    let first = conn.send(&ping, Bytes::new(), LONG).await.unwrap();
    let sent = peer.frame().await;
    peer.send(&pong(sent.request_id.get(), Flags::END)).await;
    let answer = first.await.unwrap();
    assert_eq!(answer.header.request_id, sent.request_id);

    let second = conn.send(&ping, Bytes::new(), LONG).await.unwrap();
    let id = peer.frame().await.request_id;
    drop(second);
    let cancel = peer.frame().await;
    assert_eq!((cancel.kind, cancel.request_id), (Kind::Cancel, id));

    // One that was answered already is not, whether or not anyone looked.
    let third = conn.send(&ping, Bytes::new(), LONG).await.unwrap();
    let id = peer.frame().await.request_id.get();
    peer.send(&pong(id, Flags::END)).await;
    while conn.shared.is_waiting(id) {
        sleep(MS).await;
    }
    drop(third);

    let wait = conn.call(&ping, "Ping", 20 * MS).await.unwrap_err();
    assert!(
        matches!(
            wait,
            CallError::NoAnswer(Error::Timeout { what: "Ping", .. })
        ),
        "{wait:?}"
    );
    assert_eq!(peer.frame().await.api_key, ApiKey::PING);
    assert_eq!(peer.frame().await.kind, Kind::Cancel);
    assert_eq!(
        conn.slots.available_permits(),
        14,
        "every slot is free again"
    );
}

#[tokio::test]
async fn a_subscription_hears_every_push_and_a_request_only_its_answer() {
    let (conn, mut peer) = met(Says::default()).await;
    let ping = PingRequest::new(1);
    let mut subscription = conn.subscribe(&ping).await.unwrap();
    assert_eq!(conn.subscriptions.load(Ordering::Relaxed), 1);
    assert_eq!(subscription.address(), conn.address());
    let id = peer.frame().await.request_id.get();
    for flags in [Flags::EMPTY, Flags::EMPTY, Flags::END] {
        peer.send(&pong(id, flags)).await;
        let event = timeout(LONG, subscription.events.recv()).await.unwrap();
        assert!(
            matches!(event, Some(SubscriptionEvent::Frame(_))),
            "{event:?}"
        );
    }
    drop(subscription);
    assert_eq!(conn.subscriptions.load(Ordering::Relaxed), 0);
    // A frame that crossed its end is no mistake.
    peer.send(&pong(id, Flags::EMPTY)).await;

    let answer = conn.send(&ping, Bytes::new(), LONG).await.unwrap();
    let next = peer.frame().await;
    assert_eq!(
        next.api_key,
        ApiKey::PING,
        "the ended one was not cancelled"
    );
    peer.send(&pong(next.request_id.get(), Flags::EMPTY)).await;
    let error = answer.await.unwrap_err().to_string();
    assert!(
        error.contains("it sent part of an answer to Ping"),
        "{error}"
    );
    assert!(!conn.is_open() && peer.ended().await);
    let error = conn.send(&ping, Bytes::new(), LONG).await.err().unwrap();
    let error = error.into_error().to_string();
    assert!(error.contains("part of an answer"), "{error}");

    let (conn, mut peer) = met(Says::default()).await;
    let mut request = Vec::new();
    frame::encode(&mut request, RequestId::new(9), Flags::EMPTY, 0, &ping, 0).unwrap();
    peer.send(&request).await;
    timeout(LONG, conn.shared.stopped()).await.unwrap();
    let error = conn.why_lost().to_string();
    assert!(
        error.ends_with("it sent a frame that only clients send"),
        "{error}"
    );
}

/// A quiet connection is pinged often enough for the server to keep it,
/// and ends once pings stay without an answer.
#[tokio::test]
async fn a_server_that_is_gone_is_noticed_by_its_silence() {
    let says = Says {
        idle_timeout_ms: 90,
        ..Says::default()
    };
    let (conn, mut peer) = meet(says.hello(), 200 * MS).await.unwrap();
    let started = Instant::now();
    let mut pings = 0;
    while started.elapsed() < 500 * MS {
        let ping = peer.frame().await;
        assert_eq!((ping.api_key, ping.kind), (ApiKey::PING, Kind::Request));
        peer.send(&pong(ping.request_id.get(), Flags::END)).await;
        pings += 1;
    }
    assert!((5..=17).contains(&pings), "{pings} pings in half a second");

    // One ping is not answered, while other frames still come: it lives.
    let ping = peer.frame().await.request_id.get();
    let quiet = Instant::now();
    while quiet.elapsed() < 400 * MS {
        peer.send(&pong(ping + 1000, Flags::END)).await;
        sleep(20 * MS).await;
    }
    assert!(conn.is_open());
    let silent = Instant::now();
    timeout(LONG, conn.shared.stopped()).await.unwrap();
    assert!(silent.elapsed() >= 150 * MS, "{:?}", silent.elapsed());
    let error = conn.why_lost().to_string();
    assert!(
        error.ends_with("did not answer a ping within 200 ms"),
        "{error}"
    );
}

#[tokio::test]
async fn frames_that_wait_travel_together_up_to_a_limit() {
    let frame = |len: usize| Outgoing {
        head: Bytes::from_static(b"head"),
        data: Bytes::from(vec![0; len - 4]),
        written: None,
    };
    let filled = |first: usize, len: usize, waiting: usize| {
        let (sender, mut queue) = mpsc::channel(WRITE_QUEUE);
        for _ in 0..waiting {
            assert!(sender.try_send(frame(len)).is_ok());
        }
        let mut batch = vec![frame(first)];
        fill(&mut batch, &mut queue);
        batch.len()
    };
    assert_eq!(filled(10, 10, 5), 6);
    assert_eq!(filled(10, 10, 100), 32);
    assert_eq!(
        filled(400_000, 400_000, 9),
        3,
        "the one that reaches it goes too"
    );
    assert_eq!(filled(WRITE_BYTES - 1, 10, 9), 2);
    assert_eq!(filled(WRITE_BYTES, 10, 9), 1);

    // Every one of many small and large frames arrives whole and in order.
    let (conn, mut peer) = met(Says {
        max_in_flight: 200,
        max_frame_bytes: 1 << 20,
        ..Says::default()
    })
    .await;
    let metadata = MetadataRequest::new(List::new(&[]), 0, None);
    let send = async {
        for at in 0..150_usize {
            let data = Bytes::from(vec![7; at % 3 * 40_000]);
            conn.send_blind(&metadata, data).await.unwrap();
        }
    };
    let receive = async {
        for _ in 0..150 {
            let header = peer.frame().await;
            assert_eq!(header.api_key, ApiKey::METADATA);
            assert_eq!(header.flags, Flags::NO_REPLY);
        }
    };
    tokio::join!(send, receive);
    drop(conn);
    assert!(peer.ended().await);
}

/// Whatever part of a batch the socket takes at a time, the server reads
/// its frames whole and in order.
#[tokio::test]
async fn a_batch_arrives_as_it_was_written() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap());
    let (_reader, mut writer) = stream.await.unwrap().into_split();
    let (mut peer, _) = listener.accept().await.unwrap();
    let mut batch: Vec<_> = (0..WRITE_FRAMES)
        .map(|n| Outgoing {
            head: Bytes::from(format!("head {n}")),
            data: Bytes::from(vec![u8::try_from(n).unwrap(); 200_001 * (n % 3)]),
            written: None,
        })
        .collect();
    batch.push(Outgoing {
        head: Bytes::new(),
        data: Bytes::from_static(b"end"),
        written: None,
    });
    batch.remove(0);
    let sent: Vec<u8> = batch
        .iter()
        .flat_map(|frame| [&frame.head[..], &frame.data[..]].concat())
        .collect();
    let read = async {
        let mut got = Vec::new();
        peer.read_to_end(&mut got).await.unwrap();
        got
    };
    let write = async {
        write_all(&mut writer, &mut batch).await.unwrap();
        drop(writer);
    };
    let (got, ()) = timeout(LONG, async { tokio::join!(read, write) })
        .await
        .unwrap();
    assert!(got == sent, "{} of {} bytes", got.len(), sent.len());
}
