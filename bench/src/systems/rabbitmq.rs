// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `RabbitMQ` Streams, with its Rust client. A partition is a stream, as in
//! its super streams.

use std::mem::ManuallyDrop;

use futures_util::StreamExt as _;
use rabbitmq_stream_client::error::{ConsumerDeliveryError, ProducerPublishError};
use rabbitmq_stream_client::types::{ByteCapacity, Message, OffsetSpecification};
use rabbitmq_stream_client::{ConfirmationStatus, Environment, NoDedup, Producer};

use super::{Use, patiently};
use crate::load::{Answers, GLANCE_READS, Reads, Sink, System, due};
use crate::server::Spec;

pub const IMAGE: &str = "rabbitmq:4.4.2";
const CONFIG: &str = "\
loopback_users.guest = false
listeners.tcp.1 = 127.0.0.1:5672
stream.listeners.tcp.1 = 127.0.0.1:5552
stream.advertised_host = 127.0.0.1
log.console = true
";

/// It has no setting for a sync before an acknowledgement.
pub fn spec() -> Spec {
    Spec {
        image: IMAGE,
        data: "/var/lib/rabbitmq",
        env: vec![("RABBITMQ_NODENAME", "bench@localhost".to_owned())],
        files: vec![
            ("/etc/rabbitmq/conf.d/90-bench.conf", CONFIG.to_owned()),
            (
                "/etc/rabbitmq/enabled_plugins",
                "[rabbitmq_stream].\n".to_owned(),
            ),
        ],
        programs: Vec::new(),
        entrypoint: None,
        args: Vec::new(),
        port: 5552,
    }
}

pub struct RabbitMq;

fn name(partition: u32) -> String {
    format!("bench-{partition}")
}

async fn environment() -> Result<Environment, String> {
    patiently(|| Environment::builder().host("127.0.0.1").build()).await
}

pub async fn connect(how: Use) -> Result<RabbitMq, String> {
    let environment = environment().await?;
    for partition in 0..how.partitions {
        let make = || async {
            let creator = environment.stream_creator();
            let creator = creator.max_length(ByteCapacity::GB(100));
            creator.create(&name(partition)).await
        };
        patiently(make).await?;
    }
    Ok(RabbitMq)
}

impl System for RabbitMq {
    type Sink = RabbitSink;

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<RabbitSink, String> {
        let environment = environment().await?;
        let mut producers = Vec::new();
        for partition in partitions {
            let producer = environment.producer().build(&name(partition)).await;
            producers.push(producer.map_err(|e| e.to_string())?);
        }
        Ok(RabbitSink {
            producers: ManuallyDrop::new(producers),
            next: 0,
            answers,
        })
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let environment = environment().await?;
        let mut consumers = Vec::new();
        for partition in partitions {
            let consumer = environment.consumer().offset(OffsetSpecification::First);
            let consumer = consumer.build(&name(partition)).await;
            consumers.push(consumer.map_err(|e| e.to_string())?);
        }
        Ok(async move {
            let _environment = environment;
            let mut some = futures_util::stream::select_all(consumers).ready_chunks(GLANCE_READS);
            while let Some(deliveries) = some.next().await {
                let dues = deliveries
                    .into_iter()
                    .map(|delivery| Ok(due(delivery?.message().data().unwrap_or_default())));
                let dues: Result<Vec<_>, ConsumerDeliveryError> = dues.collect();
                reads.read_all(&dues.map_err(|e| e.to_string())?);
            }
            Err("the messages ended".to_owned())
        })
    }
}

pub struct RabbitSink {
    /// Dropping one waits, busily, for a lock that the thread it waits on
    /// may have to give back. The connections end with the server instead.
    producers: ManuallyDrop<Vec<Producer<NoDedup>>>,
    next: usize,
    answers: Answers,
}

impl Sink for RabbitSink {
    async fn send(&mut self, at: u64, value: Vec<u8>) -> Result<(), String> {
        self.next = (self.next + 1) % self.producers.len();
        debug_assert_eq!(due(&value), at);
        let answers = self.answers.clone();
        let message = Message::builder().body(value).build();
        let answered = move |answer: Result<ConfirmationStatus, ProducerPublishError>| {
            match answer {
                Ok(status) if status.confirmed() => answers.acked(&[at]),
                Ok(status) => answers.failed(1, format!("{:?}", status.status())),
                Err(error) => answers.failed(1, error),
            }
            std::future::ready(())
        };
        let sent = self.producers[self.next].send(message, answered).await;
        sent.map_err(|e| e.to_string())
    }
}
