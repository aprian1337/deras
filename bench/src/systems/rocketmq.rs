// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Apache `RocketMQ`. Its Rust client sends messages one at a time through a
//! proxy, which would measure the proxy. This speaks the protocol of its
//! Java client to the broker, with batches, as that client does.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use super::{Safety, Use, patiently};
use crate::load::{Answers, Reads, Sink, System, due};
use crate::server::Spec;

const BROKER: &str = "127.0.0.1:10911";
const TOPIC: &str = "records";
/// Messages of this many bytes go out as one batch, as Pulsar's client does;
/// `RocketMQ` leaves the size to the application.
const BATCH: usize = 128 << 10;
/// Bytes a producer has under way. The broker refuses what has waited for
/// 200 ms in its queue, which this keeps short enough.
const IN_FLIGHT: usize = 512 << 10;
/// Requests and answers of the protocol.
const PULL: u32 = 11;
const CREATE_TOPIC: u32 = 17;
const SEND_BATCH: u32 = 320;
const POP: u32 = 200_050;
const ACK: u32 = 200_051;
const SUCCESS: u64 = 0;
const PULL_NOT_FOUND: u64 = 19;
const PULL_RETRY: u64 = 20;
const POP_TIMED_OUT: u64 = 210;
/// Messages a pop brings at most: the broker refuses to give more.
pub const POP_MOST: u32 = 32;
/// The numbers of a worker's requests, by which it tells the answers apart.
const POPPED: u32 = 1;
const ACKED: u32 = 2;
/// How long a message stays with the worker that popped it, in milliseconds.
const HIDDEN: &str = "60000";
/// The server may wait for messages, and the request says what it wants.
const PULL_FLAGS: u32 = 0b110;

pub fn spec(safety: Safety) -> Spec {
    let flush = match safety {
        Safety::Synced => "SYNC_FLUSH",
        Safety::Relaxed => "ASYNC_FLUSH",
    };
    let config = format!(
        "brokerClusterName=bench\nbrokerName=bench\nbrokerId=0\nbrokerRole=ASYNC_MASTER\n\
         brokerIP1=127.0.0.1\nlistenPort=10911\nnamesrvAddr=127.0.0.1:9876\n\
         storePathRootDir=/data/store\nstorePathCommitLog=/data/store/commitlog\n\
         flushDiskType={flush}\ndiskMaxUsedSpaceRatio=95\n\
         maxTransferCountOnMessageInMemory=1024\nmaxTransferBytesOnMessageInMemory=1048576\n"
    );
    Spec {
        image: "apache/rocketmq:5.5.0",
        data: "/data",
        env: Vec::new(),
        files: vec![("/broker.conf", config)],
        programs: Vec::new(),
        entrypoint: Some("sh"),
        args: vec![
            "-c".to_owned(),
            "sh mqnamesrv & sleep 5; exec sh mqbroker -c /broker.conf".to_owned(),
        ],
        port: 10911,
    }
}

pub struct RocketMq;

pub async fn connect(how: Use) -> Result<RocketMq, String> {
    let create = || async {
        let (mut read, mut write) = open().await?;
        let fields = json!({
            "topic": TOPIC,
            "defaultTopic": "TBW102",
            "readQueueNums": how.partitions.to_string(),
            "writeQueueNums": how.partitions.to_string(),
            "perm": "6",
            "topicFilterType": "SINGLE_TAG",
            "topicSysFlag": "0",
            "order": "false",
        });
        let request = frame(CREATE_TOPIC, 1, &fields, &[])?;
        write.write_all(&request).await.map_err(|e| e.to_string())?;
        let answer = Answer::read(&mut read).await?;
        if answer.code == SUCCESS {
            Ok(())
        } else {
            Err(answer.remark)
        }
    };
    patiently(create).await?;
    Ok(RocketMq)
}

async fn open() -> Result<(OwnedReadHalf, OwnedWriteHalf), String> {
    let stream = TcpStream::connect(BROKER)
        .await
        .map_err(|e| e.to_string())?;
    stream.set_nodelay(true).map_err(|e| e.to_string())?;
    Ok(stream.into_split())
}

/// A request: its length, the length of its header, the header in JSON, and
/// the body.
fn frame(code: u32, opaque: u32, fields: &Value, body: &[u8]) -> Result<Vec<u8>, String> {
    let header = json!({
        "code": code,
        "language": "JAVA",
        "version": 500,
        "opaque": opaque,
        "flag": 0,
        "extFields": fields,
    });
    let header = serde_json::to_vec(&header).map_err(|e| e.to_string())?;
    let length = |n: usize| u32::try_from(n).map_err(|e| e.to_string());
    let mut frame = Vec::with_capacity(8 + header.len() + body.len());
    frame.extend_from_slice(&length(4 + header.len() + body.len())?.to_be_bytes());
    // The highest byte says that the header is JSON.
    frame.extend_from_slice(&length(header.len())?.to_be_bytes());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(body);
    Ok(frame)
}

struct Answer {
    code: u64,
    opaque: u32,
    remark: String,
    fields: Map<String, Value>,
    body: Vec<u8>,
}

impl Answer {
    async fn read(from: &mut (impl tokio::io::AsyncRead + Unpin)) -> Result<Self, String> {
        let failed = |e: std::io::Error| format!("the connection broke: {e}");
        let length = from.read_u32().await.map_err(failed)?;
        let mut rest = vec![0; length as usize];
        from.read_exact(&mut rest).await.map_err(failed)?;
        Self::decode(rest).ok_or_else(|| "an answer nobody can read".to_owned())
    }

    fn decode(rest: Vec<u8>) -> Option<Self> {
        let header = u32::from_be_bytes(*rest.first_chunk::<4>()?) & 0x00ff_ffff;
        let end = 4 + header as usize;
        let mut header: Value = serde_json::from_slice(rest.get(4..end)?).ok()?;
        let fields = match header.get_mut("extFields").map(Value::take) {
            Some(Value::Object(fields)) => fields,
            _ => Map::new(),
        };
        Some(Self {
            code: header.get("code")?.as_u64()?,
            opaque: u32::try_from(header.get("opaque")?.as_u64()?).ok()?,
            remark: header
                .get("remark")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            fields,
            body: rest.get(end..)?.to_vec(),
        })
    }
}

/// Adds a message as it is in a batch.
fn encode(batch: &mut Vec<u8>, value: &[u8]) {
    let length = |n: usize| u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes();
    batch.extend_from_slice(&length(22 + value.len()));
    // Its magic number, checksum and flags, which the broker sets itself.
    batch.extend_from_slice(&[0; 12]);
    batch.extend_from_slice(&length(value.len()));
    batch.extend_from_slice(value);
    // No properties.
    batch.extend_from_slice(&[0; 2]);
}

/// A message as the broker keeps it.
struct Kept<'a> {
    queue: u32,
    offset: u64,
    value: &'a [u8],
}

/// The messages in `body`.
fn messages(body: &[u8]) -> impl Iterator<Item = Kept<'_>> {
    const LENGTH: usize = 84;
    let number = |bytes: &[u8]| {
        let bytes = bytes.first_chunk::<4>();
        bytes.map_or(0, |bytes| u32::from_be_bytes(*bytes) as usize)
    };
    let mut rest = body;
    std::iter::from_fn(move || {
        let (message, after) = rest.split_at_checked(number(rest).max(4))?;
        rest = after;
        let value = message.get(LENGTH..)?;
        Some(Kept {
            queue: u32::from_be_bytes(*message.get(12..)?.first_chunk()?),
            offset: u64::from_be_bytes(*message.get(20..)?.first_chunk()?),
            value: value.get(4..4 + number(value))?,
        })
    })
}

/// What an answer to a pop says about all of its messages, which has to be
/// in the acknowledgement of each.
struct Pop {
    /// When they were popped, for how long, and where the broker wrote it
    /// down.
    receipt: String,
    /// The first offset of each queue.
    starts: HashMap<u32, String>,
}

impl Pop {
    fn read(fields: &Map<String, Value>) -> Option<Self> {
        let field = |name| fields.get(name).and_then(Value::as_str);
        let starts = field("startOffsetInfo")?.split(';').filter_map(|queue| {
            // Whether it is the topic or the one for retries, the queue, and
            // the offset.
            let mut parts = queue.split(' ').skip(1);
            Some((parts.next()?.parse().ok()?, parts.next()?.to_owned()))
        });
        Some(Self {
            receipt: format!(
                "{} {} {}",
                field("popTime")?,
                field("invisibleTime")?,
                field("reviveQid")?
            ),
            starts: starts.collect(),
        })
    }

    /// The request that acknowledges the message at `offset` of `queue`.
    fn ack(&self, queue: u32, offset: u64) -> Result<Vec<u8>, String> {
        let start = self.starts.get(&queue).ok_or("a pop without its start")?;
        let fields = json!({
            "consumerGroup": "workers",
            "topic": TOPIC,
            "queueId": queue.to_string(),
            "offset": offset.to_string(),
            "extraInfo": format!("{start} {} 0 bench {queue} {offset}", self.receipt),
        });
        frame(ACK, ACKED, &fields, &[])
    }
}

/// Asks for messages of any queue.
async fn pop(write: &mut OwnedWriteHalf) -> Result<(), String> {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let fields = json!({
        "consumerGroup": "workers",
        "topic": TOPIC,
        "queueId": "-1",
        "maxMsgNums": POP_MOST.to_string(),
        "invisibleTime": HIDDEN,
        "pollTime": "5000",
        "bornTime": now.map_or(0, |now| now.as_millis()).to_string(),
        // From the first message there is.
        "initMode": "0",
        "expType": "TAG",
        "exp": "*",
        "order": "false",
    });
    let request = frame(POP, POPPED, &fields, &[])?;
    write.write_all(&request).await.map_err(|e| e.to_string())
}

impl System for RocketMq {
    type Sink = RocketSink;

    fn in_flight(&self, value_bytes: usize) -> usize {
        IN_FLIGHT / value_bytes
    }

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<RocketSink, String> {
        let (mut read, write) = open().await?;
        let waiting = Waiting::default();
        let known = Arc::clone(&waiting);
        let told = answers.clone();
        tokio::spawn(async move {
            while let Ok(answer) = Answer::read(&mut read).await {
                let mut known = known.lock().unwrap_or_else(PoisonError::into_inner);
                let dues = known.remove(&answer.opaque).unwrap_or_default();
                drop(known);
                if answer.code == SUCCESS {
                    told.acked(&dues);
                } else {
                    told.failed(dues.len() as u64, answer.remark);
                }
            }
        });
        Ok(RocketSink {
            write,
            batches: partitions
                .into_iter()
                .map(|p| (p, Vec::new(), Vec::new()))
                .collect(),
            next: 0,
            opaque: 0,
            waiting,
        })
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let (mut read, mut write) = open().await?;
        for &queue in &partitions {
            pull(&mut write, queue, 0).await?;
        }
        Ok(async move {
            let mut from: HashMap<u32, u64> = partitions.into_iter().map(|p| (p, 0)).collect();
            let mut dues = Vec::new();
            loop {
                let answer = Answer::read(&mut read).await?;
                let queue = answer.opaque;
                match answer.code {
                    SUCCESS => {}
                    PULL_NOT_FOUND | PULL_RETRY => {
                        pull(&mut write, queue, from[&queue]).await?;
                        continue;
                    }
                    code => return Err(format!("{code}: {}", answer.remark)),
                }
                let next = answer.fields.get("nextBeginOffset");
                let next = next.and_then(Value::as_str).and_then(|n| n.parse().ok());
                let next = next.ok_or("a pull without its next offset")?;
                from.insert(queue, next);
                // The next request goes out before these are looked at, as
                // clients that read ahead do.
                pull(&mut write, queue, next).await?;
                dues.extend(messages(&answer.body).map(|message| due(message.value)));
                reads.read_all(&dues);
                dues.clear();
            }
        })
    }

    async fn worker(
        &self,
        _index: usize,
        _partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        Ok(work(reads))
    }
}

/// Pops messages and acknowledges each by itself. It asks for more before
/// the acknowledgements are answered, but for those of one pop only:
/// the broker refuses all that wait for 3 s in its queue.
async fn work(reads: Reads) -> Result<(), String> {
    let (mut read, mut write) = open().await?;
    pop(&mut write).await?;
    let (mut unanswered, mut asked) = (0, true);
    loop {
        let answer = Answer::read(&mut read).await?;
        match (answer.opaque, answer.code) {
            (ACKED, SUCCESS) => unanswered -= 1,
            (POPPED, SUCCESS) => {
                asked = false;
                let popped = Pop::read(&answer.fields).ok_or("a pop that says nothing")?;
                for message in messages(&answer.body) {
                    reads.work_on(message.value).await;
                    let ack = popped.ack(message.queue, message.offset)?;
                    write.write_all(&ack).await.map_err(|e| e.to_string())?;
                    unanswered += 1;
                }
            }
            (POPPED, PULL_NOT_FOUND | PULL_RETRY | POP_TIMED_OUT) => asked = false,
            (_, code) => return Err(format!("{code}: {}", answer.remark)),
        }
        if !asked && unanswered <= POP_MOST {
            pop(&mut write).await?;
            asked = true;
        }
    }
}

/// Asks for the messages of a queue from `offset` on. The request's number
/// is the queue.
async fn pull(write: &mut OwnedWriteHalf, queue: u32, offset: u64) -> Result<(), String> {
    let fields = json!({
        "consumerGroup": "bench",
        "topic": TOPIC,
        "queueId": queue.to_string(),
        "queueOffset": offset.to_string(),
        "maxMsgNums": "1024",
        "sysFlag": PULL_FLAGS.to_string(),
        "commitOffset": "0",
        "suspendTimeoutMillis": "15000",
        "subscription": "*",
        "subVersion": "0",
        "expressionType": "TAG",
    });
    let request = frame(PULL, queue, &fields, &[])?;
    write.write_all(&request).await.map_err(|e| e.to_string())
}

/// What went out and is not answered: by the number of its request, when its
/// records were due.
type Waiting = Arc<Mutex<HashMap<u32, Vec<u64>>>>;

pub struct RocketSink {
    write: OwnedWriteHalf,
    /// For each queue the batch that fills up, and when its records were due.
    batches: Vec<(u32, Vec<u8>, Vec<u64>)>,
    next: usize,
    opaque: u32,
    waiting: Waiting,
}

impl RocketSink {
    async fn send_batch(&mut self, at: usize) -> Result<(), String> {
        let (queue, batch, dues) = &mut self.batches[at];
        if dues.is_empty() {
            return Ok(());
        }
        // The Java client shortens the names of these fields to letters.
        let fields = json!({
            "a": "bench",
            "b": TOPIC,
            "c": "TBW102",
            "d": "16",
            "e": queue.to_string(),
            "f": "0",
            "g": "0",
            "h": "0",
            "i": "",
            "j": "0",
            "k": "false",
            "m": "true",
            "n": "bench",
        });
        self.opaque = self.opaque.wrapping_add(1) & 0x7fff_ffff;
        let request = frame(SEND_BATCH, self.opaque, &fields, batch)?;
        batch.clear();
        {
            let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
            waiting.insert(self.opaque, std::mem::take(dues));
        }
        let sent = self.write.write_all(&request).await;
        sent.map_err(|e| e.to_string())
    }
}

impl Sink for RocketSink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        let at = self.next;
        let (_, batch, dues) = &mut self.batches[at];
        encode(batch, &value);
        dues.push(due);
        if batch.len() >= BATCH {
            self.next = (at + 1) % self.batches.len();
            self.send_batch(at).await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), String> {
        for at in 0..self.batches.len() {
            self.send_batch(at).await?;
        }
        self.next = (self.next + 1) % self.batches.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_and_answers_are_framed_alike() {
        let sent = frame(17, 9, &json!({"nextBeginOffset": "5"}), b"body").unwrap();
        let (length, rest) = sent.split_first_chunk::<4>().unwrap();
        assert_eq!(u32::from_be_bytes(*length) as usize, rest.len());
        let read = Answer::decode(rest.to_vec()).unwrap();
        assert_eq!((read.code, read.opaque), (17, 9));
        assert_eq!(read.body, b"body");
        assert_eq!(read.fields["nextBeginOffset"], "5");
        assert!(Answer::decode(vec![0, 0]).is_none());
    }

    #[test]
    fn an_acknowledgement_says_where_its_message_was() {
        let fields = json!({
            "popTime": "77",
            "invisibleTime": "60000",
            "reviveQid": "3",
            "startOffsetInfo": "0 0 10;0 5 20",
        });
        let popped = Pop::read(fields.as_object().unwrap()).unwrap();
        let ack = popped.ack(5, 21).unwrap();
        let ack = Answer::decode(ack[4..].to_vec()).unwrap();
        assert_eq!(ack.fields["extraInfo"], "20 77 60000 3 0 bench 5 21");
        assert!(popped.ack(6, 21).is_err());
        assert!(Pop::read(&Map::new()).is_none());
    }

    #[test]
    fn values_are_found_in_what_the_broker_keeps() {
        let kept = |value: &[u8]| {
            let mut message = vec![0; 84];
            message.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
            message.extend_from_slice(value);
            message.extend_from_slice(b"\x05bench\0\0");
            let length = u32::try_from(message.len()).unwrap().to_be_bytes();
            message[..4].copy_from_slice(&length);
            message
        };
        let body = [kept(b"one"), kept(b"three")].concat();
        let values: Vec<_> = messages(&body).map(|message| message.value).collect();
        assert_eq!(values, [&b"one"[..], b"three"]);
        assert_eq!(messages(&body[..5]).count(), 0, "cut off");
    }

    #[test]
    fn a_message_of_a_batch_says_how_long_it_is() {
        let mut batch = Vec::new();
        encode(&mut batch, b"value");
        assert_eq!(batch.len(), 27);
        assert_eq!(batch[..4], 27_u32.to_be_bytes());
        assert_eq!(batch[16..20], 5_u32.to_be_bytes());
    }
}
