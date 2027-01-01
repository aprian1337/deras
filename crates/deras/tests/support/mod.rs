// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What the integration tests share.

#![allow(
    dead_code,
    clippy::panic,
    reason = "each test file uses its own part, and a test fails by panicking"
)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use deras::{Client, Consumer, Error, Record};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::timeout;

/// Long enough for a busy machine, and short enough to say that nothing
/// comes.
const PATIENCE: Duration = Duration::from_secs(20);

/// The next `count` records.
pub(crate) async fn take(consumer: &mut Consumer, count: usize) -> Vec<Record> {
    let mut records = Vec::with_capacity(count);
    while records.len() < count {
        let record = timeout(PATIENCE, consumer.recv())
            .await
            .unwrap_or_else(|_| panic!("only {} of {count} records came", records.len()))
            .unwrap();
        records.push(record);
    }
    records
}

/// The values of the next `count` records, as text.
pub(crate) async fn values(consumer: &mut Consumer, count: usize) -> Vec<String> {
    take(consumer, count)
        .await
        .iter()
        .map(|record| String::from_utf8(record.value().to_vec()).unwrap())
        .collect()
}

/// Checks that nothing more comes for a moment.
pub(crate) async fn quiet(consumer: &mut Consumer) {
    let more = timeout(Duration::from_millis(100), consumer.recv()).await;
    assert!(more.is_err(), "{more:?}");
}

/// Waits until `check` holds.
pub(crate) async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let waiting = async {
        while !check() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(PATIENCE, waiting)
        .await
        .unwrap_or_else(|_| panic!("it never came true that {what}"));
}

/// A client that retries fast, through `address`.
pub(crate) async fn quick(address: SocketAddr) -> Client {
    try_quick(address).await.unwrap()
}

/// As [`quick`], through a network that may cut the first connection.
pub(crate) async fn try_quick(address: SocketAddr) -> Result<Client, Error> {
    Client::builder(&format!("deras://{address}"))
        .environment(false)
        .reconnect_backoff(Duration::from_millis(1), Duration::from_millis(50))
        .configure_producer(|producer| {
            producer.retry_backoff_min_ms = Some(1);
            producer.retry_backoff_max_ms = Some(50);
            producer.linger_ms = Some(0);
        })
        .connect()
        .await
}

/// A network between a client and a broker. It is reached at another address
/// of this machine, so the broker's shard ports, which clients dial at the
/// host they already know, lead nowhere: as behind a container's port
/// mapping.
pub(crate) struct Network {
    address: SocketAddr,
    /// Counts cuts: every connection opened before one ends.
    cut: watch::Sender<u64>,
    /// Whether what the broker sends is held back.
    silent: watch::Sender<bool>,
    /// Bytes that came from the broker, in all.
    received: Arc<AtomicU64>,
}

impl Network {
    pub(crate) async fn new(broker: SocketAddr) -> Self {
        Self::with_budget(broker, None).await
    }

    /// A network that ends each connection after a random number of bytes, up
    /// to `budget`.
    pub(crate) async fn unreliable(broker: SocketAddr, budget: u64) -> Self {
        Self::with_budget(broker, Some(budget)).await
    }

    async fn with_budget(broker: SocketAddr, budget: Option<u64>) -> Self {
        // Not the host the broker listens at, so that only this one port of
        // it can be reached. macOS has no 127.0.0.2.
        let host = if cfg!(target_os = "linux") {
            "127.0.0.2:0"
        } else {
            "[::1]:0"
        };
        let listener = TcpListener::bind(host).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (cut, cuts) = watch::channel(0);
        let (silent, silence) = watch::channel(false);
        let received = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&received);
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let mut cuts = cuts.clone();
                cuts.mark_unchanged();
                let back = Back {
                    silence: silence.clone(),
                    counter: Arc::clone(&counter),
                };
                tokio::spawn(async move {
                    let Ok(server) = TcpStream::connect(broker).await else {
                        return;
                    };
                    let (from_client, to_client) = client.into_split();
                    let (from_server, to_server) = server.into_split();
                    let left = |budget: Option<u64>| budget.map(|b| fastrand::u64(100..b));
                    tokio::select! {
                        () = relay(from_client, to_server, left(budget), None) => {}
                        () = relay(from_server, to_client, left(budget), Some(back)) => {}
                        _ = cuts.changed() => {}
                    }
                });
            }
        });
        Self {
            address,
            cut,
            silent,
            received,
        }
    }

    pub(crate) const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Ends every connection there is.
    pub(crate) fn cut(&self) {
        self.cut.send_modify(|cuts| *cuts += 1);
    }

    /// Holds back everything the broker sends from now on, or lets it pass
    /// again, without ending a connection.
    pub(crate) fn silence(&self, on: bool) {
        self.silent.send_replace(on);
    }

    pub(crate) fn received_bytes(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }
}

/// What is special about the way from the broker to the client.
struct Back {
    silence: watch::Receiver<bool>,
    counter: Arc<AtomicU64>,
}

async fn relay(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut left: Option<u64>,
    mut back: Option<Back>,
) {
    let mut buffer = vec![0; 16 * 1024];
    loop {
        let Ok(read @ 1..) = from.read(&mut buffer).await else {
            return;
        };
        if let Some(back) = &mut back
            && back.silence.wait_for(|on| !on).await.is_err()
        {
            return;
        }
        let mut pass = read;
        if let Some(left) = &mut left {
            pass = read.min(usize::try_from(*left).unwrap_or(usize::MAX));
            *left -= pass as u64;
        }
        if to.write_all(&buffer[..pass]).await.is_err() || pass < read {
            return;
        }
        if let Some(back) = &back {
            back.counter.fetch_add(pass as u64, Ordering::Relaxed);
        }
    }
}
