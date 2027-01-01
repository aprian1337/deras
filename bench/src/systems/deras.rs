// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Deras, with its Rust SDK.

use std::collections::HashMap;
use std::path::Path;

use deras::{Client, Compression, Delivery, Message, Preset, Producer, Start};
use futures_util::FutureExt as _;

use super::{InOrder, PREFETCH, Safety, Use, patiently};
use crate::load::{Answers, GLANCE_READS, Reads, Sink, System, due};
use crate::server::Spec;

const PORT: u16 = 7710;
const SERVER: &str = "deras://127.0.0.1:7710";
const STREAM: &str = "bench";
/// The subscription of the workers of a queue.
const WORKERS: &str = "workers";

pub fn spec(program: &Path) -> Spec {
    let args = ["start", "--data-dir", "/data", "--listen", "127.0.0.1:7710"];
    Spec {
        image: "debian:13",
        data: "/data",
        env: Vec::new(),
        files: Vec::new(),
        programs: vec![(program.to_owned(), "/usr/bin/deras")],
        entrypoint: Some("/usr/bin/deras"),
        args: args.map(str::to_owned).into(),
        port: PORT,
    }
}

pub struct Deras {
    preset: Preset,
}

async fn client() -> Result<Client, String> {
    let connect = || Client::builder(SERVER).environment(false).connect();
    patiently(connect).await
}

pub async fn connect(how: Use) -> Result<Deras, String> {
    let client = client().await?;
    let mut create = client
        .admin()
        .create_stream(STREAM)
        .partitions(how.partitions);
    if how.safety == Safety::Relaxed {
        create = create.setting("fsync", "interval:1000");
    }
    create.create().await.map_err(|e| e.to_string())?;
    if how.queue {
        let queue = client.queue(STREAM).subscription(WORKERS);
        queue.create().await.map_err(|e| e.to_string())?;
    }
    let _ = client.close().await;
    Ok(Deras {
        preset: if how.low_latency {
            Preset::LowLatency
        } else {
            Preset::HighThroughput
        },
    })
}

impl System for Deras {
    type Sink = DerasSink;

    async fn sink(&self, _partitions: Vec<u32>, answers: Answers) -> Result<DerasSink, String> {
        let client = client().await?;
        let producer = client.stream(STREAM).producer(self.preset);
        let producer = producer.compression(Compression::None).build().await;
        Ok(DerasSink {
            producer: producer.map_err(|e| e.to_string())?,
            answers,
            waiting: HashMap::new(),
            _client: client,
        })
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let client = client().await?;
        let consumer = client.stream(STREAM).consumer().partitions(partitions);
        let consumer = consumer.start(Start::Earliest);
        let mut consumer = consumer.build().await.map_err(|e| e.to_string())?;
        Ok(async move {
            let _client = client;
            let mut dues = Vec::new();
            loop {
                let mut next = Some(consumer.recv().await);
                while let Some(record) = next {
                    let record = record.map_err(|e| e.to_string())?;
                    dues.push(due(record.value()));
                    // What is here already is counted with it.
                    next = (dues.len() < GLANCE_READS)
                        .then(|| consumer.recv().now_or_never())
                        .flatten();
                }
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
        let client = client().await?;
        let worker = client.queue(STREAM).subscription(WORKERS).consumer();
        let worker = worker.max_in_flight(PREFETCH).build().await;
        let mut worker = worker.map_err(|e| e.to_string())?;
        Ok(async move {
            let _client = client;
            loop {
                let message = worker.recv().await.map_err(|e| e.to_string())?;
                reads.work_on(message.value()).await;
                // It goes out by itself; the next message does not wait.
                drop(message.ack());
            }
        })
    }
}

pub struct DerasSink {
    producer: Producer,
    answers: Answers,
    waiting: HashMap<u32, InOrder<Delivery>>,
    _client: Client,
}

impl Sink for DerasSink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        let delivery = self.producer.enqueue(Message::new(value)).await;
        let delivery = delivery.map_err(|e| e.to_string())?;
        self.waiting
            .entry(delivery.partition())
            .or_insert_with(|| InOrder::new(self.answers.clone()))
            .push(due, delivery);
        Ok(())
    }
}
