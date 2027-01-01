// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The clients of a node under test. They publish through every crash with
//! the same producers, make and delete streams, and remember what the node
//! acknowledged.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use deras::{ByteSize, Client, Compression, Delivery, Error, ErrorCode, Message, Offset, Producer};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use crate::plan::Failure;
use crate::workload;

/// Longest a record may take to be confirmed: past every crash of a run, so
/// that giving one up is a failure and never the plan.
const DELIVERY_TIMEOUT: Duration = Duration::from_hours(1);
/// Records published and not confirmed, at most, for each stream.
const WAITING: usize = 256;

/// A stream the load publishes to.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StreamPlan {
    pub(crate) name: &'static str,
    pub(crate) partitions: u32,
    /// Its `retention_bytes`; a stream without one keeps every record.
    pub(crate) retention: Option<&'static str>,
    compression: Compression,
    /// Records of one key go to one partition; without keys, the producer
    /// moves from one to the next.
    keyed: bool,
}

/// One stream that must keep everything, and one that deletes.
pub(crate) const STREAMS: [StreamPlan; 2] = [
    StreamPlan {
        name: "kept",
        partitions: 3,
        retention: None,
        compression: Compression::None,
        keyed: true,
    },
    StreamPlan {
        name: "trimmed",
        partitions: 2,
        retention: Some("1048576"),
        compression: Compression::Lz4,
        keyed: false,
    },
];

/// Where record `n` of a stream was written: its partition and offset.
pub(crate) type Acked = BTreeMap<(u32, Offset), u64>;

/// Whether the node must have a stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Presence {
    There,
    Gone,
    /// The node was asked and has not answered yet.
    Unsettled,
}

/// The value of record `n` of the stream at `stream`: `n`, then bytes that
/// depend on both.
pub(crate) fn value(stream: usize, n: u64) -> Vec<u8> {
    let index = u64::try_from(stream).unwrap_or(0);
    let mut value = n.to_be_bytes().to_vec();
    // The values of the partition log runs use the numbers below.
    value.extend(workload::value(n, workload::RECORDS + index));
    value
}

/// The number of the record that holds `value`, if it is whole.
pub(crate) fn number(stream: usize, found: &[u8]) -> Option<u64> {
    let n = u64::from_be_bytes(*found.first_chunk()?);
    (value(stream, n) == found).then_some(n)
}

/// What the clients share with the run.
struct Shared {
    /// Whether to publish.
    open: watch::Sender<bool>,
    acks: AtomicU64,
    published: [AtomicU64; STREAMS.len()],
    acked: [Mutex<Acked>; STREAMS.len()],
    streams: Mutex<BTreeMap<String, Presence>>,
    failed: Mutex<Option<String>>,
    log: Mutex<File>,
    ended: AtomicBool,
}

impl Shared {
    fn fail(&self, message: String) {
        lock(&self.failed).get_or_insert(message);
    }

    /// Waits until the load runs. Returns whether it goes on.
    async fn gate(&self) -> bool {
        let mut open = self.open.subscribe();
        // The sender is here, so this fails for no reason.
        let _open = open.wait_for(|open| *open).await;
        !self.ended.load(Ordering::Relaxed)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The clients.
pub(crate) struct Load {
    pub(crate) client: Client,
    shared: Arc<Shared>,
    tasks: JoinSet<()>,
}

/// Connects a client that is patient with a node that is down.
pub(crate) async fn connect(url: &str) -> Result<Client, Failure> {
    Client::builder(url)
        .environment(false)
        .request_timeout(Duration::from_secs(20))
        // The node is back within milliseconds.
        .reconnect_backoff(Duration::from_millis(2), Duration::from_millis(50))
        .connect()
        .await
        .map_err(|e| Failure::Harness(format!("the client does not connect: {e}")))
}

impl Load {
    /// Connects, makes the streams, and gets ready to publish.
    pub(crate) async fn start(url: &str, acks: &Path) -> Result<Self, Failure> {
        let failed = |what: &str, e: &Error| Failure::Harness(format!("{what}: {e}"));
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(acks)
            .map_err(|e| format!("the acknowledgement log cannot be opened: {e}"))?;
        let client = connect(url).await?;
        let shared = Arc::new(Shared {
            open: watch::Sender::new(false),
            acks: AtomicU64::new(0),
            published: [const { AtomicU64::new(0) }; _],
            acked: [const { Mutex::new(Acked::new()) }; _],
            streams: Mutex::default(),
            failed: Mutex::new(None),
            log: Mutex::new(log),
            ended: AtomicBool::new(false),
        });
        let mut tasks = JoinSet::new();
        for (index, plan) in STREAMS.iter().enumerate() {
            let mut create = client
                .admin()
                .create_stream(plan.name)
                .partitions(plan.partitions)
                .setting("fsync", "per-batch");
            if let Some(bytes) = plan.retention {
                create = create.setting("retention_bytes", bytes);
            }
            create
                .create()
                .await
                .map_err(|e| failed("the stream cannot be made", &e))?;
            lock(&shared.streams).insert(plan.name.to_owned(), Presence::There);
            let producer = client
                .stream(plan.name)
                .producer(deras::Preset::LowLatency)
                .compression(plan.compression)
                // Many small batches, and none over the limit of the small
                // segments that this program's own node has.
                .batch_max_bytes(ByteSize::kib(32))
                .retry_backoff(Duration::from_millis(2), Duration::from_millis(50))
                .delivery_timeout(DELIVERY_TIMEOUT)
                .build()
                .await
                .map_err(|e| failed("the producer does not start", &e))?;
            tasks.spawn(publish(Arc::clone(&shared), producer, index));
        }
        tasks.spawn(make_and_delete(Arc::clone(&shared), client.clone()));
        Ok(Self {
            client,
            shared,
            tasks,
        })
    }

    /// Publishes from now on.
    pub(crate) fn go(&self) {
        self.shared.open.send_replace(true);
    }

    /// Publishes nothing new. What waits for a confirmation is still sent
    /// again.
    pub(crate) fn pause(&self) {
        self.shared.open.send_replace(false);
    }

    /// Records confirmed so far.
    pub(crate) fn acks(&self) -> u64 {
        self.shared.acks.load(Ordering::Relaxed)
    }

    /// Why a client gave up, if one did.
    pub(crate) fn failure(&self) -> Result<(), Failure> {
        match &*lock(&self.shared.failed) {
            Some(message) => Err(Failure::Check(message.clone())),
            None => Ok(()),
        }
    }

    /// Where the records of the stream at `stream` are, as confirmed.
    pub(crate) fn acked(&self, stream: usize) -> MutexGuard<'_, Acked> {
        lock(&self.shared.acked[stream])
    }

    /// How many records were published to the stream at `stream`.
    pub(crate) fn published(&self, stream: usize) -> u64 {
        self.shared.published[stream].load(Ordering::Relaxed)
    }

    /// Which streams the node must have, and must not.
    pub(crate) fn streams(&self) -> BTreeMap<String, Presence> {
        lock(&self.shared.streams).clone()
    }

    /// Publishes nothing more, and waits until everything is confirmed.
    pub(crate) async fn finish(&mut self) -> Result<(), Failure> {
        self.shared.ended.store(true, Ordering::Relaxed);
        self.go();
        while self.tasks.join_next().await.is_some() {}
        self.failure()
    }
}

/// Publishes to the stream at `index`, and notes what is confirmed.
async fn publish(shared: Arc<Shared>, producer: Producer, index: usize) {
    let Some(plan) = STREAMS.get(index) else {
        return;
    };
    let room = Arc::new(Semaphore::new(WAITING));
    let mut waiting = JoinSet::new();
    let mut n = 0;
    while shared.gate().await {
        let Ok(permit) = Arc::clone(&room).acquire_owned().await else {
            break;
        };
        while waiting.try_join_next().is_some() {}
        let mut message = Message::new(value(index, n));
        if plan.keyed {
            message = message.key(format!("key-{}", n % 16));
        }
        let delivery = match producer.enqueue(message).await {
            Ok(delivery) => delivery,
            Err(e) => {
                shared.fail(format!("record {n} of `{}` was refused: {e}", plan.name));
                break;
            }
        };
        n += 1;
        shared.published[index].store(n, Ordering::Relaxed);
        let shared = Arc::clone(&shared);
        waiting.spawn(async move {
            confirm(&shared, index, n - 1, delivery).await;
            drop(permit);
        });
        // Mostly in small groups, now and then at once.
        if n.is_multiple_of(8) {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    }
    while waiting.join_next().await.is_some() {}
}

async fn confirm(shared: &Shared, index: usize, n: u64, delivery: Delivery) {
    let name = STREAMS[index].name;
    let receipt = match delivery.await {
        Ok(receipt) => receipt,
        Err(e) => return shared.fail(format!("record {n} of `{name}` was given up: {e}")),
    };
    let Some(offset) = receipt.offset() else {
        return shared.fail(format!(
            "record {n} of `{name}` was confirmed without an offset"
        ));
    };
    let partition = receipt.partition();
    let written = writeln!(lock(&shared.log), "{name} {partition} {offset} {n}");
    if let Err(e) = written {
        shared.fail(format!("the acknowledgement log cannot be written: {e}"));
    }
    let before = lock(&shared.acked[index]).insert((partition, offset), n);
    if let Some(before) = before {
        shared.fail(format!(
            "records {before} and {n} of `{name}` were both acknowledged at offset {offset} of \
             partition {partition}"
        ));
    }
    shared.acks.fetch_add(1, Ordering::Relaxed);
}

/// Makes a stream and deletes the one before, over and over, so that
/// crashes hit the catalog and the files of streams that come and go.
async fn make_and_delete(shared: Arc<Shared>, client: Client) {
    let admin = client.admin();
    let set = |name: &str, presence| {
        lock(&shared.streams).insert(name.to_owned(), presence);
    };
    let mut n = 0_u64;
    while shared.gate().await {
        let name = format!("made-{n}");
        set(&name, Presence::Unsettled);
        while let Err(e) = admin.create_stream(&name).create().await {
            // An earlier try got through, and its answer did not.
            if e.code() == Some(ErrorCode::STREAM_EXISTS) {
                break;
            }
            if !crashed(&shared, &format!("making `{name}`"), &e).await {
                return;
            }
        }
        set(&name, Presence::There);
        if let Some(before) = n.checked_sub(1).map(|n| format!("made-{n}")) {
            set(&before, Presence::Unsettled);
            while let Err(e) = admin.delete_stream(&before).await {
                if e.code() == Some(ErrorCode::UNKNOWN_STREAM) {
                    break;
                }
                if !crashed(&shared, &format!("deleting `{before}`"), &e).await {
                    return;
                }
            }
            set(&before, Presence::Gone);
        }
        n += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether a crash explains `error`, so that trying again makes sense. Waits
/// a little if so.
async fn crashed(shared: &Shared, what: &str, error: &Error) -> bool {
    if error.is_retryable() {
        tokio::time::sleep(Duration::from_millis(5)).await;
        return true;
    }
    shared.fail(format!("{what} failed: {error}"));
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_says_which_record_it_is_and_whether_it_is_whole() {
        for n in [0, 1, 500] {
            assert_eq!(number(0, &value(0, n)), Some(n));
            assert_eq!(number(1, &value(0, n)), None);
        }
        let mut broken = value(0, 7);
        broken[12] ^= 1;
        assert_eq!(number(0, &broken), None);
        assert_eq!(number(0, b"short"), None);
    }
}
