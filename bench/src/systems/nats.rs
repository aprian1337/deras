// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! NATS `JetStream`, with its Rust client. It has streams and no partitions,
//! so each partition is a stream.

use async_nats::jetstream::consumer::pull::{self, MessagesError};
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy};
use async_nats::jetstream::stream::{Config, RetentionPolicy, StorageType};
use async_nats::jetstream::{self, Context, context::PublishAckFuture};
use futures_util::{StreamExt as _, stream::SelectAll};
use std::future::IntoFuture;
use std::pin::Pin;

use super::{InOrder, PREFETCH, Safety, Use, patiently};
use crate::load::{Answers, GLANCE_READS, Reads, Sink, System, due};
use crate::server::Spec;

const SERVER: &str = "nats://127.0.0.1:4222";
/// Its server refuses more than 10,000 messages that wait for one stream.
/// Its client's own limit is below that.
const IN_FLIGHT: usize = 5_000;
/// The same where all producers send to one stream.
const IN_FLIGHT_QUEUE: usize = 1_000;
/// The consumer of the workers of a queue, and how many messages they may
/// have between them: more than they ask for.
const WORKERS: &str = "workers";
const HELD: i64 = 20_000;

pub fn spec(safety: Safety) -> Spec {
    let sync = match safety {
        Safety::Synced => "always",
        Safety::Relaxed => "2m",
    };
    let config = format!(
        "listen: 127.0.0.1:4222\njetstream {{\n  store_dir: /data\n  sync_interval: {sync}\n}}\n"
    );
    Spec {
        image: "nats:2.15.4",
        data: "/data",
        env: Vec::new(),
        files: vec![("/etc/nats/bench.conf", config)],
        programs: Vec::new(),
        entrypoint: None,
        args: ["--config", "/etc/nats/bench.conf"]
            .map(str::to_owned)
            .into(),
        port: 4222,
    }
}

pub struct Nats {
    queue: bool,
}

fn name(partition: u32) -> String {
    format!("bench-{partition}")
}

async fn context() -> Result<Context, String> {
    let client = patiently(|| async_nats::connect(SERVER)).await?;
    let builder = jetstream::context::ContextBuilder::new().max_ack_inflight(IN_FLIGHT);
    Ok(builder.build(client))
}

pub async fn connect(how: Use) -> Result<Nats, String> {
    let context = context().await?;
    let retention = if how.queue {
        RetentionPolicy::WorkQueue
    } else {
        RetentionPolicy::Limits
    };
    for partition in 0..how.partitions {
        let config = Config {
            name: name(partition),
            storage: StorageType::File,
            retention,
            ..Default::default()
        };
        let stream = patiently(|| context.create_stream(config.clone())).await?;
        if how.queue {
            let workers = stream.create_consumer(pull::Config {
                durable_name: Some(WORKERS.to_owned()),
                ack_policy: AckPolicy::Explicit,
                max_ack_pending: HELD,
                ..Default::default()
            });
            workers.await.map_err(|e| e.to_string())?;
        }
    }
    Ok(Nats { queue: how.queue })
}

type Ack = Pin<Box<<PublishAckFuture as IntoFuture>::IntoFuture>>;

impl System for Nats {
    type Sink = NatsSink;

    fn in_flight(&self, _: usize) -> usize {
        if self.queue {
            IN_FLIGHT_QUEUE
        } else {
            IN_FLIGHT
        }
    }

    async fn sink(&self, partitions: Vec<u32>, answers: Answers) -> Result<NatsSink, String> {
        let subjects = partitions
            .into_iter()
            .map(|partition| (name(partition), InOrder::new(answers.clone())));
        Ok(NatsSink {
            context: context().await?,
            subjects: subjects.collect(),
            next: 0,
        })
    }

    async fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let context = context().await?;
        let mut all = SelectAll::new();
        for partition in partitions {
            let stream = context.get_stream(name(partition)).await;
            let stream = stream.map_err(|e| e.to_string())?;
            let consumer = stream.create_consumer(pull::Config {
                ack_policy: AckPolicy::None,
                deliver_policy: DeliverPolicy::All,
                memory_storage: true,
                ..Default::default()
            });
            let consumer = consumer.await.map_err(|e| e.to_string())?;
            // Its default asks for 200 at a time.
            let messages = consumer.stream().max_messages_per_batch(5_000).messages();
            all.push(messages.await.map_err(|e| e.to_string())?);
        }
        Ok(async move {
            let _context = context;
            let mut some = all.ready_chunks(GLANCE_READS);
            while let Some(messages) = some.next().await {
                let dues = messages
                    .into_iter()
                    .map(|message| Ok(due(&message?.payload)));
                let dues: Result<Vec<_>, MessagesError> = dues.collect();
                reads.read_all(&dues.map_err(|e| e.to_string())?);
            }
            Err("the messages ended".to_owned())
        })
    }

    async fn worker(
        &self,
        _index: usize,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + 'static, String> {
        let context = context().await?;
        let mut all = SelectAll::new();
        for partition in partitions {
            let stream = context.get_stream(name(partition)).await;
            let stream = stream.map_err(|e| e.to_string())?;
            let consumer = stream.get_consumer::<pull::Config>(WORKERS).await;
            let consumer = consumer.map_err(|e| e.to_string())?;
            let messages = consumer
                .stream()
                .max_messages_per_batch(PREFETCH as usize)
                .messages();
            all.push(messages.await.map_err(|e| e.to_string())?);
        }
        Ok(async move {
            let _context = context;
            while let Some(message) = all.next().await {
                let message = message.map_err(|e| e.to_string())?;
                reads.work_on(&message.payload).await;
                message.ack().await.map_err(|e| e.to_string())?;
            }
            Err("the messages ended".to_owned())
        })
    }
}

pub struct NatsSink {
    context: Context,
    subjects: Vec<(String, InOrder<Ack>)>,
    next: usize,
}

impl Sink for NatsSink {
    async fn send(&mut self, due: u64, value: Vec<u8>) -> Result<(), String> {
        self.next = (self.next + 1) % self.subjects.len();
        let (subject, waiting) = &self.subjects[self.next];
        let answer = self.context.publish(subject.clone(), value.into()).await;
        let answer = answer.map_err(|e| e.to_string())?;
        waiting.push(due, Box::pin(answer.into_future()));
        Ok(())
    }
}
