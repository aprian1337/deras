// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Redis, with its Rust client: Streams, where a partition is a key, and
//! Pub/Sub, where it is a channel and nothing is kept.

use futures_util::StreamExt as _;
use redis::aio::MultiplexedConnection;
use redis::{AsyncConnectionConfig, Client, Pipeline, Value};

use super::{PREFETCH, Safety, Use, patiently};
use crate::load::{Answers, GLANCE_READS, Reads, Sink, System, due};
use crate::server::Spec;

const SERVER: &str = "redis://127.0.0.1:6379";
/// Commands sent together. Its documentation has pipelines of this order.
const PIPELINE: usize = 128;
/// What the streams of all keys hold together, because they are in memory.
const KEEP_BYTES: usize = 512 << 20;
/// The consumer group of the workers of a queue.
const WORKERS: &str = "workers";

pub fn streams(safety: Safety) -> Spec {
    let sync = match safety {
        Safety::Synced => "always",
        Safety::Relaxed => "everysec",
    };
    spec(&["--appendonly", "yes", "--appendfsync", sync])
}

pub fn pub_sub() -> Spec {
    spec(&[])
}

fn spec(args: &[&str]) -> Spec {
    let common = [
        "redis-server",
        "--bind",
        "127.0.0.1",
        "--dir",
        "/data",
        "--save",
        "",
    ];
    Spec {
        image: "redis:8.12.2",
        data: "/data",
        env: Vec::new(),
        files: Vec::new(),
        programs: Vec::new(),
        entrypoint: None,
        args: common
            .iter()
            .chain(args)
            .map(|&arg| arg.to_owned())
            .collect(),
        port: 6379,
    }
}

async fn connection() -> Result<MultiplexedConnection, String> {
    let client = Client::open(SERVER).map_err(|e| e.to_string())?;
    let config = AsyncConnectionConfig::new().set_response_timeout(None);
    patiently(|| client.get_multiplexed_async_connection_with_config(&config)).await
}

pub struct Streams {
    /// How many entries a key keeps, about.
    keep: usize,
}

pub async fn connect_streams(how: Use) -> Result<Streams, String> {
    let mut connection = connection().await?;
    for partition in (0..how.partitions).filter(|_| how.queue) {
        let mut create = redis::cmd("XGROUP");
        create.arg("CREATE").arg(key(partition)).arg(WORKERS);
        let done = create.arg("0").arg("MKSTREAM").exec_async(&mut connection);
        done.await.map_err(|e| e.to_string())?;
    }
    Ok(Streams {
        // Twice a backlog, because it is not cut at exactly this.
        keep: (KEEP_BYTES / how.value_bytes).max(2 * how.backlog as usize)
            / how.partitions as usize,
    })
}

fn key(partition: u32) -> String {
    format!("bench-{partition}")
}

impl System for Streams {
    type Sink = RedisSink;

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<RedisSink, String> {
        RedisSink::new(partitions, answers, Some(self.keep)).await
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let mut connection = connection().await?;
        let mut keys: Vec<_> = partitions
            .into_iter()
            .map(|p| (key(p).into_bytes(), b"0-0".to_vec()))
            .collect();
        Ok(async move {
            let mut dues = Vec::new();
            loop {
                let mut read = redis::cmd("XREAD");
                read.arg("COUNT").arg(1000).arg("BLOCK").arg(1000);
                read.arg("STREAMS");
                for (key, _) in &keys {
                    read.arg(key);
                }
                for (_, last) in &keys {
                    read.arg(last);
                }
                let answer: Value = read
                    .query_async(&mut connection)
                    .await
                    .map_err(|e| e.to_string())?;
                entries(answer, |stream, id, value| {
                    dues.push(due(&value));
                    if let Some((_, last)) = keys.iter_mut().find(|(key, _)| key == stream) {
                        *last = id;
                    }
                });
                reads.read_all(&dues);
                dues.clear();
            }
        })
    }

    async fn worker(
        &self,
        index: usize,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let mut connection = connection().await?;
        let keys: Vec<_> = partitions.into_iter().map(key).collect();
        Ok(async move {
            let (failed, mut failure) = tokio::sync::mpsc::channel(1);
            // What it had when its server or it was gone comes first. Its
            // name is how the server knows.
            let mut last = "0".to_owned().into_bytes();
            loop {
                let mut read = redis::cmd("XREADGROUP");
                read.arg("GROUP").arg(WORKERS).arg(index);
                read.arg("COUNT").arg(PREFETCH).arg("BLOCK").arg(1000);
                read.arg("STREAMS").arg(&keys);
                for _ in &keys {
                    read.arg(&last);
                }
                let answer: Value = read
                    .query_async(&mut connection)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut messages = Vec::new();
                entries(answer, |stream, id, value| {
                    messages.push((stream.to_vec(), id, value));
                });
                // A queue is one stream here.
                if last != b">" {
                    let more = messages.last().map(|(_, id, _)| id.clone());
                    last = more.unwrap_or_else(|| b">".to_vec());
                }
                for (stream, id, value) in messages {
                    reads.work_on(&value).await;
                    let (mut connection, failed) = (connection.clone(), failed.clone());
                    // The next message does not wait for the answer.
                    tokio::spawn(async move {
                        let mut ack = redis::cmd("XACK");
                        ack.arg(stream).arg(WORKERS).arg(id);
                        if let Err(error) = ack.exec_async(&mut connection).await {
                            let _ = failed.try_send(error.to_string());
                        }
                    });
                }
                if let Ok(error) = failure.try_recv() {
                    return Err(error);
                }
            }
        })
    }
}

/// Reads what XREAD and XREADGROUP answer: for each key its entries, each
/// with an id and its fields. `take` gets the key, the id and the value.
fn entries(answer: Value, mut take: impl FnMut(&[u8], Vec<u8>, Vec<u8>)) {
    let list = |value| match value {
        Value::Array(list) => list,
        _ => Vec::new(),
    };
    for stream in list(answer) {
        let mut stream = list(stream).into_iter();
        let (Some(Value::BulkString(name)), Some(entries)) = (stream.next(), stream.next()) else {
            continue;
        };
        for entry in list(entries) {
            let mut entry = list(entry).into_iter();
            let (Some(Value::BulkString(id)), Some(fields)) = (entry.next(), entry.next()) else {
                continue;
            };
            if let Some(Value::BulkString(value)) = list(fields).into_iter().nth(1) {
                take(&name, id, value);
            }
        }
    }
}

pub struct RedisSink {
    connection: MultiplexedConnection,
    keys: Vec<String>,
    next: usize,
    /// How many entries a stream keeps; `None` publishes to a channel.
    keep: Option<usize>,
    pipeline: Pipeline,
    dues: Vec<u64>,
    answers: Answers,
}

impl RedisSink {
    async fn new(
        partitions: Vec<u32>,
        answers: Answers,
        keep: Option<usize>,
    ) -> Result<Self, String> {
        Ok(Self {
            connection: connection().await?,
            keys: partitions.into_iter().map(key).collect(),
            next: 0,
            keep,
            pipeline: Pipeline::new(),
            dues: Vec::new(),
            answers,
        })
    }
}

impl Sink for RedisSink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        self.next = (self.next + 1) % self.keys.len();
        let key = &self.keys[self.next];
        match self.keep {
            Some(keep) => {
                let add = self.pipeline.cmd("XADD").arg(key).arg("MAXLEN").arg("~");
                add.arg(keep).arg("*").arg("v").arg(value).ignore();
            }
            None => {
                self.pipeline.cmd("PUBLISH").arg(key).arg(value).ignore();
            }
        }
        self.dues.push(due);
        if self.dues.len() >= PIPELINE {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), String> {
        if self.dues.is_empty() {
            return Ok(());
        }
        let pipeline = std::mem::take(&mut self.pipeline);
        let dues = std::mem::take(&mut self.dues);
        let (mut connection, answers) = (self.connection.clone(), self.answers.clone());
        let (sent, order) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut query = std::pin::pin!(pipeline.exec_async(&mut connection));
            // It is in the connection's queue after the first look, so what
            // follows cannot overtake it.
            let first = std::future::poll_fn(|cx| std::task::Poll::Ready(query.as_mut().poll(cx)));
            let first = first.await;
            let _ = sent.send(());
            let done = match first {
                std::task::Poll::Ready(done) => done,
                std::task::Poll::Pending => query.await,
            };
            match done {
                Ok(()) => answers.acked(&dues),
                Err(error) => answers.failed(dues.len() as u64, error),
            }
        });
        let _ = order.await;
        Ok(())
    }
}

pub struct PubSub;

pub async fn connect_pub_sub() -> Result<PubSub, String> {
    connection().await?;
    Ok(PubSub)
}

impl System for PubSub {
    type Sink = RedisSink;

    fn keeps(&self) -> bool {
        false
    }

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<RedisSink, String> {
        RedisSink::new(partitions, answers, None).await
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let client = Client::open(SERVER).map_err(|e| e.to_string())?;
        let subscribe = || async {
            let mut subscribed = client.get_async_pubsub().await?;
            for &partition in &partitions {
                subscribed.subscribe(key(partition)).await?;
            }
            Ok::<_, redis::RedisError>(subscribed)
        };
        let mut subscribed = patiently(&subscribe).await?;
        let partitions = partitions.clone();
        Ok(async move {
            loop {
                {
                    let mut some = subscribed.on_message().ready_chunks(GLANCE_READS);
                    while let Some(messages) = some.next().await {
                        let dues = messages.iter().map(|m| due(m.get_payload_bytes()));
                        reads.read_all(&dues.collect::<Vec<_>>());
                    }
                }
                // The server closes the connection of a subscriber that is
                // too slow. What it missed is lost.
                subscribed = client.get_async_pubsub().await.map_err(|e| e.to_string())?;
                for &partition in &partitions {
                    let done = subscribed.subscribe(key(partition)).await;
                    done.map_err(|e| e.to_string())?;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_read_as_the_server_sends_them() {
        let text = |text: &[u8]| Value::BulkString(text.to_vec());
        let entry = |id: &[u8], due: u64| {
            let fields = Value::Array(vec![text(b"v"), text(&due.to_le_bytes())]);
            Value::Array(vec![text(id), fields])
        };
        let entries_of = Value::Array(vec![entry(b"1-0", 5), entry(b"2-0", 6)]);
        let answer = Value::Array(vec![Value::Array(vec![text(b"b"), entries_of])]);
        let mut seen = Vec::new();
        entries(answer, |key, id, value| {
            seen.push((key.to_vec(), id, due(&value)));
        });
        let b = |id: &[u8], due| (b"b".to_vec(), id.to_vec(), due);
        assert_eq!(seen, [b(b"1-0", 5), b(b"2-0", 6)]);
        entries(Value::Nil, |_, _, _| panic!("there is nothing"));
    }
}
