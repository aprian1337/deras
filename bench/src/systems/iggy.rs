// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Apache Iggy, with its own Rust SDK. Members of a consumer group share the
//! partitions and commit offsets; there is no acknowledgement for a message
//! by itself, so it is not among the queues.

use iggy::prelude::{
    AutoLogin, Client as _, Consumer, Credentials, DirectConfig, Durability, Identifier,
    IggyClient, IggyClientBuilder, IggyDuration, IggyMessage, IggyProducer, Partitioning,
    PollOptions, PollingStrategy, StreamClient as _, StreamCreateOptions, TopicClient as _,
    TopicCreateOptions,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

use super::{Safety, Use, patiently};
use crate::load::{Answers, Reads, Sink, System, due};
use crate::server::Spec;

const SERVER: &str = "127.0.0.1:8090";
const STREAM: &str = "bench";
const TOPIC: &str = "records";
const USER: &str = "iggy";
const PASSWORD: &str = "deras-compare";
/// Messages in a request at most, the default of its producer.
const BATCH: usize = 1_000;

pub fn spec() -> Spec {
    Spec {
        image: "apache/iggy:0.10.0",
        data: "/data",
        env: [
            ("IGGY_PATH", "/data"),
            ("IGGY_TCP_ADDRESS", SERVER),
            // It would take one for each CPU of the machine, not of the container.
            ("IGGY_SHARDING_CPU_ALLOCATION", "2"),
            ("IGGY_ROOT_USERNAME", USER),
            ("IGGY_ROOT_PASSWORD", PASSWORD),
        ]
        .map(|(key, value)| (key, value.to_owned()))
        .into(),
        files: Vec::new(),
        programs: Vec::new(),
        entrypoint: None,
        args: Vec::new(),
        port: 8090,
    }
}

pub struct Iggy;

async fn client() -> Result<Arc<IggyClient>, String> {
    let connect = || async {
        let sign_in = Credentials::UsernamePassword(USER.to_owned(), PASSWORD.to_owned().into());
        let client = IggyClientBuilder::new()
            .with_tcp()
            .with_server_address(SERVER.to_owned())
            .with_auto_sign_in(AutoLogin::Enabled(sign_in))
            .with_no_delay()
            .build()
            .map_err(|e| e.to_string())?;
        client.connect().await.map_err(|e| e.to_string())?;
        Ok::<_, String>(client)
    };
    patiently(connect).await.map(Arc::new)
}

fn named(name: &str) -> Result<Identifier, String> {
    Identifier::named(name).map_err(|e| e.to_string())
}

pub async fn connect(how: Use) -> Result<Iggy, String> {
    let client = client().await?;
    let made = client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await;
    made.map_err(|e| e.to_string())?;
    let options = TopicCreateOptions {
        partitions_count: Some(how.partitions),
        durability: match how.safety {
            Safety::Synced => Durability::Persisted,
            Safety::Relaxed => Durability::Replicated,
        },
        ..TopicCreateOptions::default()
    };
    let made = client.create_topic(&named(STREAM)?, TOPIC, &options).await;
    made.map_err(|e| e.to_string())?;
    Ok(Iggy)
}

impl System for Iggy {
    type Sink = IggySink;

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<IggySink, String> {
        let client = client().await?;
        let mut waiting = Vec::new();
        for partition in partitions {
            let config = DirectConfig::builder().batch_length(BATCH as u32).build();
            let producer = client.producer(STREAM, TOPIC).map_err(|e| e.to_string())?;
            let producer = producer
                .partitioning(Partitioning::partition_id(partition))
                .direct(config)
                .build();
            producer.init().await.map_err(|e| e.to_string())?;
            let (queue, coming) = mpsc::unbounded_channel();
            tokio::spawn(send(producer, coming, answers.clone()));
            waiting.push(queue);
        }
        Ok(IggySink {
            waiting,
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
        let consumer = Consumer::new(named("bench")?);
        let reader = client.reader(&named(STREAM)?, &named(TOPIC)?, &consumer);
        let reader = reader
            .partitions(partitions)
            .start(PollingStrategy::first())
            .options(PollOptions::wait(IggyDuration::from(Duration::from_secs(
                5,
            ))));
        let mut reader = reader.build().await.map_err(|e| e.to_string())?;
        Ok(async move {
            let _client = client;
            loop {
                let batch = reader.next().await.map_err(|e| e.to_string())?;
                let dues = batch.messages.iter().map(|message| due(&message.payload));
                reads.read_all(&dues.collect::<Vec<_>>());
            }
        })
    }
}

/// Sends what waits for a partition in one request, and what came meanwhile
/// in the next: its client has one under way for each partition.
async fn send(
    producer: IggyProducer,
    mut coming: mpsc::UnboundedReceiver<(u64, Vec<u8>)>,
    answers: Answers,
) {
    let mut some = Vec::new();
    while coming.recv_many(&mut some, BATCH).await > 0 {
        let count = some.len() as u64;
        let mut dues = Vec::with_capacity(some.len());
        let messages = some.drain(..).map(|(due, value)| {
            dues.push(due);
            IggyMessage::builder().payload(value.into()).build()
        });
        let messages: Result<Vec<_>, _> = messages.collect();
        let sent = match messages {
            Ok(messages) => producer.send(messages).await.map(drop),
            Err(error) => Err(error),
        };
        match sent {
            Ok(()) => answers.acked(&dues),
            Err(error) => answers.failed(count, error),
        }
    }
}

pub struct IggySink {
    waiting: Vec<mpsc::UnboundedSender<(u64, Vec<u8>)>>,
    next: usize,
    _client: Arc<IggyClient>,
}

impl Sink for IggySink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        self.next = (self.next + 1) % self.waiting.len();
        let sent = self.waiting[self.next].send((due, value));
        sent.map_err(|_| "the producer ended".to_owned())
    }
}
