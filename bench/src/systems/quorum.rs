// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A quorum queue of `RabbitMQ`, over AMQP 0.9.1.

use futures_util::StreamExt as _;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};

use super::{InOrder, PREFETCH, patiently};
use crate::load::{Answers, Reads, Sink, System};
use crate::server::Spec;

const SERVER: &str = "amqp://guest:guest@127.0.0.1:5672/%2f";
const QUEUE: &str = "bench";
/// Messages a producer waits for at most. More make the queue hold its
/// publishers back, which is slower.
const IN_FLIGHT: usize = 1_000;
/// Messages are kept over a restart. A quorum queue keeps all.
const PERSISTENT: u8 = 2;

pub fn spec() -> Spec {
    let config =
        "loopback_users.guest = false\nlisteners.tcp.1 = 127.0.0.1:5672\nlog.console = true\n";
    Spec {
        image: super::rabbitmq::IMAGE,
        data: "/var/lib/rabbitmq",
        env: vec![("RABBITMQ_NODENAME", "bench@localhost".to_owned())],
        files: vec![("/etc/rabbitmq/conf.d/90-bench.conf", config.to_owned())],
        programs: Vec::new(),
        entrypoint: None,
        args: Vec::new(),
        port: 5672,
    }
}

pub struct Quorum;

async fn channel() -> Result<(Connection, Channel), String> {
    let connect = || Connection::connect(SERVER, ConnectionProperties::default());
    let connection = patiently(connect).await?;
    let channel = connection.create_channel().await;
    Ok((connection, channel.map_err(|e| e.to_string())?))
}

pub async fn connect() -> Result<Quorum, String> {
    let (_connection, channel) = channel().await?;
    let mut settings = FieldTable::default();
    settings.insert(
        "x-queue-type".into(),
        AMQPValue::LongString("quorum".into()),
    );
    let options = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    let made = channel.queue_declare(QUEUE.into(), options, settings).await;
    made.map_err(|e| e.to_string())?;
    Ok(Quorum)
}

impl System for Quorum {
    type Sink = QuorumSink;

    fn in_flight(&self, _: usize) -> usize {
        IN_FLIGHT
    }

    async fn sink(&self, _partitions: Vec<u32>, answers: Answers) -> Result<QuorumSink, String> {
        let (connection, channel) = channel().await?;
        let confirms = channel.confirm_select(ConfirmSelectOptions::default());
        confirms.await.map_err(|e| e.to_string())?;
        Ok(QuorumSink {
            channel,
            waiting: InOrder::new(answers),
            _connection: connection,
        })
    }

    async fn worker(
        &self,
        index: usize,
        _partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let (connection, channel) = channel().await?;
        let prefetch = u16::try_from(PREFETCH).map_err(|e| e.to_string())?;
        let limit = channel.basic_qos(prefetch, BasicQosOptions::default());
        limit.await.map_err(|e| e.to_string())?;
        let messages = channel.basic_consume(
            QUEUE.into(),
            format!("worker-{index}").into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        );
        let mut messages = messages.await.map_err(|e| e.to_string())?;
        Ok(async move {
            let _connection = connection;
            while let Some(message) = messages.next().await {
                let message = message.map_err(|e| e.to_string())?;
                reads.work_on(&message.data).await;
                let done = message.ack(BasicAckOptions::default()).await;
                done.map_err(|e| e.to_string())?;
            }
            Err("the messages ended".to_owned())
        })
    }

    async fn source(
        &self,
        _partitions: Vec<u32>,
        _reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        Err::<std::future::Pending<_>, _>("it is a queue".to_owned())
    }
}

pub struct QuorumSink {
    channel: Channel,
    waiting: InOrder<Confirm>,
    _connection: Connection,
}

type Confirm = std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

impl Sink for QuorumSink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        let sent = self.channel.basic_publish(
            "".into(),
            QUEUE.into(),
            BasicPublishOptions::default(),
            &value,
            BasicProperties::default().with_delivery_mode(PERSISTENT),
        );
        let confirm = sent.await.map_err(|e| e.to_string())?;
        let confirm = async move {
            match confirm.await.map_err(|e| e.to_string())? {
                Confirmation::Ack(_) => Ok(()),
                Confirmation::Nack(_) | Confirmation::NotRequested => {
                    Err("the queue refused it".to_owned())
                }
            }
        };
        self.waiting.push(due, Box::pin(confirm));
        Ok(())
    }
}
