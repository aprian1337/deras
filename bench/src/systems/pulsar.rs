// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Apache Pulsar, with its Rust client.

use std::time::Duration;

use futures_util::StreamExt as _;
use pulsar::consumer::{ConsumerOptions, InitialPosition};
use pulsar::producer::{Producer, ProducerOptions, SendFuture};
use pulsar::reader::Reader;
use pulsar::{Pulsar as Client, SubType, TokioExecutor};

use super::{InOrder, Safety, Use, patiently};
use crate::load::{Answers, GLANCE_READS, Reads, Sink, System, due};
use crate::server::Spec;

const SERVER: &str = "pulsar://127.0.0.1:6650";

pub fn spec(safety: Safety) -> Spec {
    let sync = safety == Safety::Synced;
    Spec {
        image: "apachepulsar/pulsar:4.2.6",
        data: "/pulsar/data",
        env: vec![
            // What a bookie does unless it is told otherwise; the standalone
            // configuration turns it off.
            ("journalSyncData", sync.to_string()),
            ("advertisedAddress", "127.0.0.1".to_owned()),
        ],
        files: Vec::new(),
        programs: Vec::new(),
        entrypoint: Some("sh"),
        args: vec![
            "-c".to_owned(),
            "bin/apply-config-from-env.py conf/standalone.conf && \
             exec bin/pulsar standalone --no-functions-worker --no-stream-storage"
                .to_owned(),
        ],
        port: 6650,
    }
}

pub struct Pulsar {
    low_latency: bool,
}

fn topic(partition: u32) -> String {
    format!("persistent://public/default/bench-{partition}")
}

async fn client() -> Result<Client<TokioExecutor>, String> {
    let connect = || async {
        let builder = Client::builder(SERVER, TokioExecutor);
        // Room for what its Java client has room for.
        builder.with_outbound_channel_size(1000).build().await
    };
    patiently(connect).await
}

pub async fn connect(how: Use) -> Result<Pulsar, String> {
    // The port opens before the default namespace is there. Producing a
    // topic's first producer makes the topic.
    let client = client().await?;
    for partition in 0..how.partitions {
        let make = || client.producer().with_topic(topic(partition)).build();
        patiently(make).await?;
    }
    Ok(Pulsar {
        low_latency: how.low_latency,
    })
}

impl System for Pulsar {
    type Sink = PulsarSink;

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<PulsarSink, String> {
        let client = client().await?;
        // The limits of a batch are those of the Java client.
        let options = ProducerOptions {
            batch_size: Some(1000),
            batch_byte_size: Some(128 << 10),
            batch_timeout: Some(Duration::from_millis(if self.low_latency { 1 } else { 10 })),
            block_queue_if_full: true,
            ..Default::default()
        };
        let mut producers = Vec::new();
        for partition in partitions {
            let producer = client.producer().with_topic(topic(partition));
            let producer = producer.with_options(options.clone()).build().await;
            producers.push((
                producer.map_err(|e| e.to_string())?,
                InOrder::new(answers.clone()),
            ));
        }
        Ok(PulsarSink {
            producers,
            next: 0,
            _client: client,
        })
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let client = client().await?;
        let mut readers = Vec::new();
        for partition in partitions {
            let options = ConsumerOptions::default()
                .durable(false)
                .with_receiver_queue_size(1000)
                .with_initial_position(InitialPosition::Earliest);
            let reader = client
                .reader()
                .with_topic(topic(partition))
                .with_subscription_type(SubType::Exclusive)
                .with_options(options)
                .into_reader::<Vec<u8>>()
                .await;
            let reader: Reader<Vec<u8>, _> = reader.map_err(|e| e.to_string())?;
            readers.push(reader);
        }
        Ok(async move {
            let _client = client;
            let mut some = futures_util::stream::select_all(readers).ready_chunks(GLANCE_READS);
            while let Some(messages) = some.next().await {
                let dues = messages
                    .into_iter()
                    .map(|message| Ok(due(&message?.payload.data)));
                let dues: Result<Vec<_>, pulsar::Error> = dues.collect();
                reads.read_all(&dues.map_err(|e| e.to_string())?);
            }
            Err("the messages ended".to_owned())
        })
    }
}

pub struct PulsarSink {
    producers: Vec<(Producer<TokioExecutor>, InOrder<SendFuture>)>,
    next: usize,
    _client: Client<TokioExecutor>,
}

impl Sink for PulsarSink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        self.next = (self.next + 1) % self.producers.len();
        let (producer, waiting) = &mut self.producers[self.next];
        let answer = producer.send_non_blocking(value).await;
        waiting.push(due, answer.map_err(|e| e.to_string())?);
        Ok(())
    }
}
