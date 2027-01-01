// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumers that share the messages of the stream that keeps everything,
//! and settle them through every crash (ADR 0018).
//!
//! They speak the protocol themselves, over plain connections. A message
//! whose ack counted must never be handed out again, no attempt may come
//! twice, and once nothing is left to do, every message was acked.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use deras_proto::api::{
    ApiKey, ApiVersions, ConfigEntry, ConsumeRequest, CreateSubscriptionRequest, Credits,
    DescribeSubscriptionRequest, HelloRequest, List, Message, MetadataRequest, Push, Response,
    SettleRequest, Settlement, StreamRef, SubscriptionDescription, SubscriptionMode,
    SubscriptionStart, Verdict,
};
use deras_proto::batch::{self, Limits};
use deras_proto::frame::{
    self, Decoded, Flags, HEADER_LEN, Header, Kind, PREAMBLE, PREAMBLE_LEN, RequestId,
};
use deras_proto::{Offset, PartitionUid, RequestToken, StreamUid, SubscriptionUid};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinSet;

use super::load;
use crate::plan::{CYCLE_TIMEOUT, Failure};

/// The subscriptions, each with [`CONSUMERS`] consumers on every partition,
/// and each of those with a connection to the partition's shard.
const SUBSCRIPTIONS: [(&str, SubscriptionMode); 2] = [
    ("workers", SubscriptionMode::Shared),
    ("keyed", SubscriptionMode::KeyShared),
];
const CONSUMERS: usize = 2;
/// Messages a consumer holds of one partition, at most.
const HELD: u32 = 64;
/// How long a message is locked. A lock that outlives its consumer's
/// connection holds the end of the run up no longer than this.
const LOCK_MS: u32 = 1000;
/// Longest frame a node may send.
const MAX_FRAME: u32 = 64 << 20;

/// What the clients know of one message of a subscription.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Seen {
    /// The newest attempt that was handed out.
    attempt: u32,
    /// The attempt whose ack the node counted.
    acked: Option<u32>,
    /// An ack was sent, and no answer came: it may have counted.
    asked: bool,
}

/// Every message of one subscription, by partition and offset.
#[derive(Debug, Default)]
struct Ledger(BTreeMap<(PartitionUid, u64), Seen>);

impl Ledger {
    /// The node handed out a message.
    fn handed(&mut self, at: (PartitionUid, u64), attempt: u32) -> Result<(), String> {
        let seen = self.0.entry(at).or_default();
        if let Some(acked) = seen.acked.filter(|&acked| attempt > acked) {
            return Err(format!(
                "attempt {attempt} on {at:?} was handed out after the ack of attempt {acked} counted"
            ));
        }
        if attempt == seen.attempt {
            return Err(format!("attempt {attempt} on {at:?} was handed out twice"));
        }
        seen.attempt = seen.attempt.max(attempt);
        Ok(())
    }

    /// The node counted an ack.
    fn acked(&mut self, at: (PartitionUid, u64), attempt: u32) -> Result<(), String> {
        let seen = self.0.entry(at).or_default();
        if let Some(before) = seen.acked {
            return Err(format!(
                "the acks of attempts {before} and {attempt} on {at:?} both counted"
            ));
        }
        if seen.attempt > attempt {
            return Err(format!(
                "the ack of attempt {attempt} on {at:?} counted, though attempt {} was handed out",
                seen.attempt
            ));
        }
        seen.acked = Some(attempt);
        Ok(())
    }

    /// An ack was sent and the connection broke before its answer.
    fn asked(&mut self, at: (PartitionUid, u64)) {
        self.0.entry(at).or_default().asked = true;
    }

    /// Checks that `partition` had every message below `end` acked.
    fn is_done(&self, partition: PartitionUid, end: u64) -> Result<(), String> {
        for offset in 0..end {
            let seen = self.0.get(&(partition, offset)).copied();
            let seen = seen.unwrap_or_default();
            if seen.acked.is_none() && !seen.asked {
                return Err(format!(
                    "the message at offset {offset} of {partition} is done, and was never acked: \
                     {seen:?}"
                ));
            }
        }
        Ok(())
    }
}

/// What the consumers of one subscription share.
struct Shared {
    address: SocketAddr,
    stream: StreamUid,
    name: &'static str,
    uid: SubscriptionUid,
    /// Each partition, in order, and the address of its shard.
    partitions: Vec<(PartitionUid, SocketAddr)>,
    ledger: Mutex<Ledger>,
    acks: AtomicU64,
    failed: Mutex<Option<String>>,
    /// Why a consumer last needed a new connection.
    broken: Mutex<String>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The consumers of every subscription.
pub(crate) struct Queue {
    subscriptions: Vec<Arc<Shared>>,
    tasks: JoinSet<()>,
}

impl Queue {
    /// Makes the subscriptions to `stream` and starts their consumers.
    pub(crate) async fn start(address: SocketAddr, stream: &str) -> Result<Self, Failure> {
        let failed = |e| Failure::Harness(format!("the subscriptions cannot be made: {e}"));
        let mut line = Line::connect(address).await.map_err(failed)?;
        let mut subscriptions = Vec::new();
        let mut tasks = JoinSet::new();
        let (stream, partitions) = line.stream(stream).await.map_err(failed)?;
        for (name, mode) in SUBSCRIPTIONS {
            let uid = line.subscribe(stream, name, mode).await.map_err(failed)?;
            let shared = Arc::new(Shared {
                address,
                stream,
                name,
                uid,
                partitions: partitions.clone(),
                ledger: Mutex::default(),
                acks: AtomicU64::new(0),
                failed: Mutex::new(None),
                broken: Mutex::default(),
            });
            for &(partition, address) in &partitions {
                for _ in 0..CONSUMERS {
                    tasks.spawn(consume(Arc::clone(&shared), partition, address));
                }
            }
            subscriptions.push(shared);
        }
        Ok(Self {
            subscriptions,
            tasks,
        })
    }

    /// Acks that counted so far.
    pub(crate) fn acks(&self) -> u64 {
        self.subscriptions
            .iter()
            .map(|s| s.acks.load(Ordering::Relaxed))
            .sum()
    }

    /// What the node did wrong, if anything.
    pub(crate) fn failure(&self) -> Result<(), Failure> {
        for shared in &self.subscriptions {
            if let Some(message) = &*lock(&shared.failed) {
                return Err(Failure::Check(format!(
                    "subscription `{}`: {message}",
                    shared.name
                )));
            }
        }
        Ok(())
    }

    /// Waits until no message is left, and checks that each was acked.
    /// `ends` has where each partition ends, by its index.
    pub(crate) async fn finish(&mut self, ends: &BTreeMap<u32, Offset>) -> Result<(), Failure> {
        let started = Instant::now();
        for shared in &self.subscriptions {
            loop {
                self.failure()?;
                let left = left(shared).await;
                if left == Ok(0) {
                    break;
                }
                if started.elapsed() > CYCLE_TIMEOUT {
                    return Err(Failure::Check(format!(
                        "subscription `{}` was not done in {CYCLE_TIMEOUT:?}; messages left: \
                         {left:?}; its consumers last broke off with: {}",
                        shared.name,
                        lock(&shared.broken)
                    )));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        // The last answers may still be on their way: with nothing to hand
        // out, every connection is quiet within a moment.
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.tasks.shutdown().await;
        self.failure()?;
        for shared in &self.subscriptions {
            let ledger = lock(&shared.ledger);
            for (&(partition, _), end) in shared.partitions.iter().zip(ends.values()) {
                ledger
                    .is_done(partition, end.get())
                    .map_err(|e| Failure::Check(format!("subscription `{}`: {e}", shared.name)))?;
            }
        }
        Ok(())
    }
}

/// How many messages of a subscription are not done.
async fn left(shared: &Shared) -> Result<u64, String> {
    let mut line = Line::connect(shared.address).await?;
    let request = DescribeSubscriptionRequest::new(StreamRef::Uid(shared.stream), shared.name);
    let got = line.call(&request).await?;
    let Ok(Response::DescribeSubscription(described)) = got.response() else {
        return Err(format!("no description: {got:?}"));
    };
    let described = described.subscription.ok_or("the subscription is gone")?;
    let partitions = described.partitions.iter();
    Ok(partitions
        .map(|p| p.backlog + p.in_flight + p.waiting + p.dying)
        .sum())
}

/// Consumes for as long as the run lasts, with a new connection after every
/// crash.
async fn consume(shared: Arc<Shared>, partition: PartitionUid, address: SocketAddr) {
    loop {
        let mut acks = BTreeMap::new();
        let Err(stop) = consume_once(&shared, partition, address, &mut acks).await;
        match stop {
            Stop::Wrong(message) => {
                lock(&shared.failed).get_or_insert(message);
                return;
            }
            Stop::Broken(why) => *lock(&shared.broken) = why,
        }
        note_asked(&shared, partition, acks);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The answers to `acks` never came.
fn note_asked(shared: &Shared, partition: PartitionUid, acks: Unanswered) {
    let mut ledger = lock(&shared.ledger);
    for (offset, _) in acks.into_values().flatten() {
        ledger.asked((partition, offset));
    }
}

/// Why a connection ended.
enum Stop {
    /// It broke, or the node was not ready for it.
    Broken(String),
    /// The node broke a promise.
    Wrong(String),
}

impl From<String> for Stop {
    fn from(why: String) -> Self {
        Self::Broken(why)
    }
}

/// Acks that were sent and not answered, by request: the offset and attempt
/// of each message.
type Unanswered = BTreeMap<u32, Vec<(u64, u32)>>;

async fn consume_once(
    shared: &Shared,
    partition: PartitionUid,
    address: SocketAddr,
    acks: &mut Unanswered,
) -> Result<Infallible, Stop> {
    let mut line = Line::connect(address).await?;
    let capacity = Credits::new(HELD, 1 << 20);
    let request = ConsumeRequest::new(partition, shared.uid, capacity, LOCK_MS);
    line.send(&request).await?;
    loop {
        let got = line.read().await?;
        match got.header.kind {
            Kind::Push => {
                let work = open(shared, partition, &got).map_err(Stop::Wrong)?;
                if work.settlements.is_empty() {
                    continue;
                }
                let settlements = List::new(&work.settlements);
                let request = SettleRequest::new(partition, shared.uid, settlements, None);
                // Noted first: once it is sent, it may count.
                acks.insert(line.next, work.acks);
                line.send(&request).await?;
            }
            _ if got.header.api_key == ApiKey::SETTLE => {
                let Some(acked) = acks.remove(&got.header.request_id.get()) else {
                    return Err(Stop::Wrong(format!("an answer to nothing: {got:?}")));
                };
                let answer = got.response();
                let Ok(Response::Settle(settled)) = answer else {
                    acks.insert(got.header.request_id.get(), acked);
                    return Err(Stop::Broken(format!("{answer:?}")));
                };
                let lost = |offset| {
                    settled.lost.iter().any(|lost| {
                        (lost.base_offset.get()..lost.base_offset.get() + u64::from(lost.count))
                            .contains(&offset)
                    })
                };
                let mut ledger = lock(&shared.ledger);
                for (offset, attempt) in acked {
                    if !lost(offset) {
                        let counted = ledger.acked((partition, offset), attempt);
                        counted.map_err(Stop::Wrong)?;
                        shared.acks.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            _ => {
                let accepted = got.header.api_key == ApiKey::CONSUME
                    && !got.header.flags.contains(Flags::END)
                    && matches!(got.response(), Ok(Response::Consume(answer)) if answer.status.is_ok());
                if !accepted {
                    return Err(Stop::Broken(format!("{:?}: {got:?}", got.response())));
                }
            }
        }
    }
}

/// What to say of the messages of a push.
#[derive(Default)]
struct Work {
    settlements: Vec<Settlement<'static>>,
    /// The offset and attempt of each that is acked.
    acks: Vec<(u64, u32)>,
}

/// Notes the messages of a push, and does their work. Some fail the first
/// time.
fn open(shared: &Shared, partition: PartitionUid, got: &Got) -> Result<Work, String> {
    let push = Push::decode(got.header.api_key, got.header.api_version, &got.meta);
    let Ok(Push::Consume(push)) = push else {
        return Err(format!("a push that does not decode: {got:?}"));
    };
    if push.partition_uid != partition {
        return Err(format!(
            "a push of {} to a consumer of {partition}",
            push.partition_uid
        ));
    }
    let mut listed = push.deliveries.iter().flat_map(|delivery| {
        let base = delivery.base_offset.get();
        (base..base + u64::from(delivery.count)).map(move |at| (at, delivery.attempt))
    });
    let mut work = Work::default();
    let mut rest = &got.data[..];
    let mut scratch = Vec::new();
    let mut ledger = lock(&shared.ledger);
    while !rest.is_empty() {
        let Ok(batch::Decoded::Batch(view, len)) = batch::decode(rest, partition, &Limits::DEFAULT)
        else {
            return Err(format!("a push of {partition} holds a broken batch"));
        };
        let records = view.records(&mut scratch, &Limits::DEFAULT);
        for record in records.map_err(|e| format!("a batch does not open: {e}"))? {
            let record = record.map_err(|e| format!("a record does not decode: {e}"))?;
            let offset = view.base_offset().get() + u64::try_from(record.offset_delta).unwrap_or(0);
            let Some((_, attempt)) = listed.next().filter(|(at, _)| *at == offset) else {
                return Err(format!("offset {offset} of {partition} is not listed"));
            };
            let Some(n) = record.value.and_then(|value| load::number(0, value)) else {
                return Err(format!(
                    "the message at offset {offset} of {partition} is not one that was published"
                ));
            };
            ledger.handed((partition, offset), attempt)?;
            let verdict = if n % 16 == 5 && attempt == 1 {
                Verdict::Nack(Some(0))
            } else {
                work.acks.push((offset, attempt));
                Verdict::Ack
            };
            match work.settlements.last_mut() {
                Some(last)
                    if last.base_offset.get() + u64::from(last.count) == offset
                        && (last.attempt, last.verdict) == (attempt, verdict) =>
                {
                    last.count += 1;
                }
                _ => {
                    let settlement = Settlement::new(Offset::new(offset), 1, attempt, verdict);
                    work.settlements.push(settlement);
                }
            }
        }
        rest = rest.get(len..).unwrap_or_default();
    }
    if let Some((offset, _)) = listed.next() {
        return Err(format!(
            "offset {offset} of {partition} is listed and missing"
        ));
    }
    Ok(work)
}

/// A frame from the node.
#[derive(Debug)]
struct Got {
    header: Header,
    meta: Vec<u8>,
    data: Vec<u8>,
}

impl Got {
    fn response(&self) -> Result<Response<'_>, String> {
        let header = &self.header;
        Response::decode(header.api_key, header.api_version, &self.meta).map_err(|e| e.to_string())
    }
}

/// A connection.
struct Line {
    socket: TcpStream,
    /// The next request ID.
    next: u32,
}

impl Line {
    /// Connects and shakes hands. A node that is down refuses.
    async fn connect(address: SocketAddr) -> Result<Self, String> {
        let greet = async {
            let mut socket = TcpStream::connect(address).await?;
            socket.set_nodelay(true)?;
            socket.write_all(&PREAMBLE).await?;
            socket.read_exact(&mut [0; PREAMBLE_LEN]).await?;
            Ok::<_, std::io::Error>(socket)
        };
        let socket = greet.await.map_err(|e| e.to_string())?;
        let mut line = Self { socket, next: 1 };
        let apis = [ApiVersions::new(ApiKey::PING, 0, 0)];
        let hello = HelloRequest::new("deras-crash", "0.0.0", "test", "test", List::new(&apis));
        let got = line.call(&hello).await?;
        match got.response()? {
            Response::Hello(hello) if hello.status.is_ok() => Ok(line),
            _ => Err(format!("no handshake: {got:?}")),
        }
    }

    async fn send<'m, M: Message<'m>>(&mut self, message: &M) -> Result<u32, String> {
        let id = self.next;
        self.next += 1;
        let mut out = Vec::new();
        frame::encode(&mut out, RequestId::new(id), Flags::EMPTY, 0, message, 0)
            .map_err(|e| e.to_string())?;
        self.socket
            .write_all(&out)
            .await
            .map_err(|e| e.to_string())?;
        Ok(id)
    }

    async fn read(&mut self) -> Result<Got, String> {
        let mut bytes = vec![0; HEADER_LEN];
        let read = self.socket.read_exact(&mut bytes).await;
        read.map_err(|e| e.to_string())?;
        let len = bytes
            .first_chunk()
            .map_or(0, |len| u32::from_le_bytes(*len));
        if len > MAX_FRAME {
            return Err(format!("a frame of {len} bytes"));
        }
        let len = usize::try_from(len).unwrap_or(usize::MAX);
        bytes.resize(len.max(HEADER_LEN), 0);
        let read = self.socket.read_exact(&mut bytes[HEADER_LEN..]).await;
        read.map_err(|e| e.to_string())?;
        match frame::decode(&bytes, MAX_FRAME) {
            Ok(Decoded::Frame(frame, _)) => Ok(Got {
                header: frame.header,
                meta: frame.meta.to_vec(),
                data: frame.data.to_vec(),
            }),
            other => Err(format!("not a frame: {other:?}")),
        }
    }

    async fn call<'m, M: Message<'m>>(&mut self, message: &M) -> Result<Got, String> {
        let id = self.send(message).await?;
        let got = self.read().await?;
        if got.header.request_id.get() == id {
            Ok(got)
        } else {
            Err(format!("an answer to nothing: {got:?}"))
        }
    }

    /// The ID of the stream `name`, and its partitions in order, each with
    /// the address of its shard.
    async fn stream(
        &mut self,
        name: &str,
    ) -> Result<(StreamUid, Vec<(PartitionUid, SocketAddr)>), String> {
        let names = [name];
        let request = MetadataRequest::new(List::new(&names), 0, None);
        let got = self.call(&request).await?;
        let found = match got.response()? {
            Response::Metadata(metadata) => metadata.streams.iter().next(),
            _ => None,
        };
        let found = found.ok_or_else(|| format!("no stream `{name}`: {got:?}"))?;
        let shared = self.socket.peer_addr().map_err(|e| e.to_string())?;
        let mut partitions: Vec<_> = found.partitions.iter().collect();
        partitions.sort_unstable_by_key(|p| p.index);
        let partitions = partitions.iter().map(|p| {
            // The shards listen on the ports after the shared one.
            let port = shared.port().checked_add(1)?.checked_add(p.shard.get())?;
            Some((p.partition_uid, SocketAddr::new(shared.ip(), port)))
        });
        let partitions: Option<Vec<_>> = partitions.collect();
        Ok((found.stream_uid, partitions.ok_or("no port for a shard")?))
    }

    /// Makes a subscription. Returns its ID.
    async fn subscribe(
        &mut self,
        stream: StreamUid,
        name: &str,
        mode: SubscriptionMode,
    ) -> Result<SubscriptionUid, String> {
        // Every crash may cost a delivery, and no message may die of that.
        let configs = [ConfigEntry::new("max_deliveries", "-1")];
        let request = CreateSubscriptionRequest::new(
            stream,
            name,
            mode,
            None,
            SubscriptionStart::Earliest,
            List::new(&configs),
            RequestToken::new(u128::from(self.next)),
        );
        let got = self.call(&request).await?;
        let found: Option<SubscriptionDescription<'_>> = match got.response()? {
            Response::CreateSubscription(answer) => answer.subscription,
            _ => None,
        };
        let found = found.ok_or_else(|| format!("no subscription: {got:?}"))?;
        Ok(found.subscription_uid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AT: (PartitionUid, u64) = (PartitionUid::new(1), 0);

    #[test]
    fn a_message_is_acked_once_and_not_handed_out_after() {
        let mut ledger = Ledger::default();
        assert!(ledger.is_done(AT.0, 1).unwrap_err().contains("never acked"));
        ledger.handed(AT, 1).unwrap();
        assert!(ledger.handed(AT, 1).unwrap_err().contains("twice"));
        ledger.handed(AT, 2).unwrap();
        assert!(ledger.acked(AT, 1).unwrap_err().contains("attempt 2"));
        ledger.acked(AT, 2).unwrap();
        ledger.is_done(AT.0, 1).unwrap();
        assert!(ledger.acked(AT, 2).unwrap_err().contains("both counted"));
        assert!(ledger.handed(AT, 3).unwrap_err().contains("after the ack"));
        // Another connection may be late to tell of an attempt.
        ledger.handed(AT, 1).unwrap();
        assert!(ledger.is_done(AT.0, 2).is_err(), "the next one is not");
        ledger.asked((AT.0, 1));
        ledger.is_done(AT.0, 2).unwrap();
    }
}
