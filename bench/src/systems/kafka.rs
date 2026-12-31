// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Apache Kafka, and Redpanda, which speaks the same protocol, with
//! librdkafka.

use std::time::Duration;

use deras_compare_share::ShareConsumer;
use rdkafka::admin::{
    AdminClient, AdminOptions, AlterConfig, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message as _;
use rdkafka::producer::{BaseRecord, DeliveryResult, ProducerContext, ThreadedProducer};
use rdkafka::{ClientContext, Offset, TopicPartitionList};

use super::{PREFETCH, Safety, Use, patiently};
use crate::load::{Answers, GLANCE_READS, Reads, Sink, System, due};
use crate::server::Spec;

const TOPIC: &str = "bench";
const SERVER: &str = "127.0.0.1:9092";
/// The share group of the workers of a queue.
const WORKERS: &str = "workers";

pub fn kafka(safety: Safety) -> Spec {
    let mut env = vec![
        ("KAFKA_NODE_ID", "1"),
        ("KAFKA_PROCESS_ROLES", "broker,controller"),
        (
            "KAFKA_LISTENERS",
            "PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093",
        ),
        ("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://127.0.0.1:9092"),
        ("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
        (
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        ),
        ("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@127.0.0.1:9093"),
        ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
        ("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
        ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
        ("KAFKA_LOG_DIRS", "/data/logs"),
        // Where share groups keep what was acknowledged.
        (
            "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR",
            "1",
        ),
        ("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1"),
    ];
    if safety == Safety::Synced {
        env.push(("KAFKA_LOG_FLUSH_INTERVAL_MESSAGES", "1"));
    }
    Spec {
        image: "apache/kafka:4.4.0",
        data: "/data",
        env: env.into_iter().map(|(k, v)| (k, v.to_owned())).collect(),
        files: Vec::new(),
        programs: Vec::new(),
        entrypoint: None,
        args: Vec::new(),
        port: 9092,
    }
}

pub fn redpanda() -> Spec {
    let args = [
        "redpanda",
        "start",
        "--smp=2",
        "--memory=4G",
        "--reserve-memory=0M",
        "--check=false",
        "--node-id=0",
        "--kafka-addr=PLAINTEXT://127.0.0.1:9092",
        "--advertise-kafka-addr=PLAINTEXT://127.0.0.1:9092",
        "--rpc-addr=127.0.0.1:33145",
        "--advertise-rpc-addr=127.0.0.1:33145",
        "--default-log-level=warn",
    ];
    Spec {
        image: "redpandadata/redpanda:v26.3.2",
        data: "/var/lib/redpanda/data",
        env: Vec::new(),
        files: Vec::new(),
        programs: Vec::new(),
        entrypoint: None,
        args: args.map(str::to_owned).into(),
        port: 9092,
    }
}

pub struct Kafka {
    /// How long a batch waits for more, in milliseconds.
    linger: &'static str,
}

pub async fn connect(how: Use, redpanda: bool) -> Result<Kafka, String> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", SERVER)
        .create()
        .map_err(|e| e.to_string())?;
    let partitions = i32::try_from(how.partitions).map_err(|e| e.to_string())?;
    let mut topic = NewTopic::new(TOPIC, partitions, TopicReplication::Fixed(1));
    if redpanda {
        // Its name for an acknowledgement before the disk has the data.
        let caching = how.safety == Safety::Relaxed;
        topic = topic.set("write.caching", if caching { "true" } else { "false" });
    }
    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let create = || async {
        let made = admin.create_topics([&topic], &options).await;
        match made.map_err(|e| e.to_string())?.pop() {
            Some(Err((_, RDKafkaErrorCode::TopicAlreadyExists)) | Ok(_)) => Ok(()),
            Some(Err((_, code))) => Err(code.to_string()),
            None => Err("no answer about the topic".to_owned()),
        }
    };
    patiently(create).await?;
    if how.queue {
        // A share group begins with what comes after it unless it is told.
        let group = AlterConfig::new(ResourceSpecifier::Group(WORKERS));
        let group = group.set("share.auto.offset.reset", "earliest");
        let set = admin.alter_configs([&group], &options).await;
        for done in set.map_err(|e| e.to_string())? {
            done.map_err(|(_, code)| format!("cannot set up the share group: {code}"))?;
        }
    }
    // Without a wait latency is lowest, except where Kafka syncs each batch: with its default of
    // 5 ms it has fewer to sync, and both percentiles are half as high.
    let linger = match (how.low_latency, how.safety, redpanda) {
        (false, _, _) => "10",
        (true, Safety::Synced, false) => "5",
        (true, _, _) => "0",
    };
    Ok(Kafka { linger })
}

struct Delivered(Answers);

impl ClientContext for Delivered {}

impl ProducerContext for Delivered {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        match result {
            Ok(message) => self.0.acked(&[due(message.payload().unwrap_or_default())]),
            Err((error, _)) => self.0.failed(1, error),
        }
    }
}

impl System for Kafka {
    type Sink = KafkaSink;

    async fn sink(&self, _partitions: Vec<u32>, answers: Answers) -> Result<KafkaSink, String> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", SERVER)
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("compression.type", "none")
            .set("linger.ms", self.linger)
            // Up to 1 MB a batch, as its default is.
            .set("batch.size", "1000000");
        let producer = config.create_with_context(Delivered(answers));
        Ok(KafkaSink(producer.map_err(|e| e.to_string())?))
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", SERVER)
            .set("group.id", "bench")
            .set("enable.auto.commit", "false")
            .create()
            .map_err(|e| e.to_string())?;
        let mut from = TopicPartitionList::new();
        for partition in partitions {
            let partition = i32::try_from(partition).map_err(|e| e.to_string())?;
            from.add_partition_offset(TOPIC, partition, Offset::Beginning)
                .map_err(|e| e.to_string())?;
        }
        consumer.assign(&from).map_err(|e| e.to_string())?;
        let reading = tokio::task::spawn_blocking(move || {
            let mut dues = Vec::new();
            while !reads.is_over() {
                let mut next = consumer.poll(Duration::from_millis(100));
                while let Some(message) = next {
                    let message = message.map_err(|e| e.to_string())?;
                    dues.push(due(message.payload().unwrap_or_default()));
                    // What is here already is counted with it.
                    next = (dues.len() < GLANCE_READS)
                        .then(|| consumer.poll(Duration::ZERO))
                        .flatten();
                }
                reads.read_all(&dues);
                dues.clear();
            }
            Ok(())
        });
        Ok(async { reading.await.map_err(|e| e.to_string())? })
    }

    async fn worker(
        &self,
        _index: usize,
        _partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let most = PREFETCH.to_string();
        let config = [
            ("bootstrap.servers", SERVER),
            ("group.id", WORKERS),
            ("share.acknowledgement.mode", "explicit"),
            ("max.poll.records", most.as_str()),
            // It would tell of each connection that ends with the server.
            ("log_level", "2"),
        ];
        let mut worker = ShareConsumer::new(&config, TOPIC)?;
        let runtime = tokio::runtime::Handle::current();
        // It blocks its thread, so each worker has one.
        let working = tokio::task::spawn_blocking(move || {
            while !reads.is_over() {
                worker.poll(|value| runtime.block_on(reads.work_on(value)))?;
            }
            Ok(())
        });
        Ok(async { working.await.map_err(|e| e.to_string())? })
    }
}

pub struct KafkaSink(ThreadedProducer<Delivered>);

impl Sink for KafkaSink {
    async fn send(&mut self, _due: u64, value: Vec<u8>) -> Result<(), String> {
        let mut record = BaseRecord::<(), _>::to(TOPIC).payload(&value);
        loop {
            match self.0.send(record) {
                Ok(()) => return Ok(()),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), again)) => {
                    record = again;
                    std::thread::sleep(Duration::from_micros(100));
                }
                Err((error, _)) => return Err(error.to_string()),
            }
        }
    }
}
