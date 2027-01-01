// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What is compared: the systems, how each is set up, and the workloads.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::load::{self, Load, Outcome};
use crate::server::{Place, Server, Spec};
use crate::systems::{self, Safety, Use};

/// Partitions of every run, and who writes and reads them.
pub const PARTITIONS: u32 = 16;
pub const PRODUCERS: usize = 8;
pub const CONSUMERS: usize = 8;
/// Workers of a queue, and how long each works on a message.
pub const WORKERS: usize = 64;
pub const WORK: Duration = Duration::from_millis(1);

/// How many times as long the fixed rate warms up as the others. Servers on
/// the JVM are slow until their code is compiled, which takes longer when
/// little goes through.
pub const SETTLE: u32 = 4;

/// A system that is measured.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Id {
    Deras,
    Kafka,
    Redpanda,
    Nats,
    Pulsar,
    Rabbitmq,
    RabbitmqQuorum,
    Rocketmq,
    RedisStreams,
    RedisPubSub,
}

/// How a system is asked to treat records.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Mode {
    /// On the disk before it is acknowledged.
    Synced,
    /// Acknowledged first, on the disk later.
    Relaxed,
    /// Never kept.
    Unkept,
}

/// A system in one mode, and what of its setup matters for that.
pub struct Setup {
    pub id: Id,
    pub mode: Mode,
    /// The setting that decides when a record is safe.
    pub setting: &'static str,
}

const fn setup(id: Id, mode: Mode, setting: &'static str) -> Setup {
    Setup { id, mode, setting }
}

pub const SETUPS: [Setup; 16] = [
    setup(Id::Deras, Mode::Synced, "`fsync=per-batch`, its default"),
    setup(Id::Kafka, Mode::Synced, "`log.flush.interval.messages=1`"),
    setup(
        Id::Redpanda,
        Mode::Synced,
        "`acks=all` with `write.caching=false`, its default",
    ),
    setup(Id::Nats, Mode::Synced, "`sync_interval: always`"),
    setup(
        Id::Pulsar,
        Mode::Synced,
        "`journalSyncData=true`, the default of a bookie",
    ),
    setup(Id::Rocketmq, Mode::Synced, "`flushDiskType=SYNC_FLUSH`"),
    setup(
        Id::RedisStreams,
        Mode::Synced,
        "`appendonly yes`, `appendfsync always`",
    ),
    setup(Id::Deras, Mode::Relaxed, "`fsync=interval:1000`"),
    setup(
        Id::Kafka,
        Mode::Relaxed,
        "its default, which leaves syncing to the system",
    ),
    setup(Id::Redpanda, Mode::Relaxed, "`write.caching=true`"),
    setup(Id::Nats, Mode::Relaxed, "`sync_interval: 2m`, its default"),
    setup(
        Id::Pulsar,
        Mode::Relaxed,
        "`journalSyncData=false`, the default of its standalone server",
    ),
    setup(
        Id::Rabbitmq,
        Mode::Relaxed,
        "its only way: it leaves syncing to the system",
    ),
    setup(
        Id::Rocketmq,
        Mode::Relaxed,
        "`flushDiskType=ASYNC_FLUSH`, its default",
    ),
    setup(
        Id::RedisStreams,
        Mode::Relaxed,
        "`appendonly yes`, `appendfsync everysec`, its default",
    ),
    setup(Id::RedisPubSub, Mode::Unkept, "nothing is written"),
];

/// The systems with queues, set up as above but for `RabbitMQ`, whose queues
/// are not its streams.
pub const QUEUES: [Setup; 13] = [
    setup(Id::Deras, Mode::Synced, "`fsync=per-batch`, its default"),
    setup(Id::Kafka, Mode::Synced, "`log.flush.interval.messages=1`"),
    setup(
        Id::RabbitmqQuorum,
        Mode::Synced,
        "its only way: a quorum queue syncs before it confirms",
    ),
    setup(Id::Nats, Mode::Synced, "`sync_interval: always`"),
    setup(
        Id::Pulsar,
        Mode::Synced,
        "`journalSyncData=true`, the default of a bookie",
    ),
    setup(Id::Rocketmq, Mode::Synced, "`flushDiskType=SYNC_FLUSH`"),
    setup(
        Id::RedisStreams,
        Mode::Synced,
        "`appendonly yes`, `appendfsync always`",
    ),
    setup(Id::Deras, Mode::Relaxed, "`fsync=interval:1000`"),
    setup(
        Id::Kafka,
        Mode::Relaxed,
        "its default, which leaves syncing to the system",
    ),
    setup(Id::Nats, Mode::Relaxed, "`sync_interval: 2m`, its default"),
    setup(
        Id::Pulsar,
        Mode::Relaxed,
        "`journalSyncData=false`, the default of its standalone server",
    ),
    setup(
        Id::Rocketmq,
        Mode::Relaxed,
        "`flushDiskType=ASYNC_FLUSH`, its default",
    ),
    setup(
        Id::RedisStreams,
        Mode::Relaxed,
        "`appendonly yes`, `appendfsync everysec`, its default",
    ),
];

impl Id {
    pub fn name(self) -> &'static str {
        match self {
            Self::Deras => "Deras",
            Self::Kafka => "Apache Kafka",
            Self::Redpanda => "Redpanda",
            Self::Nats => "NATS JetStream",
            Self::Pulsar => "Apache Pulsar",
            Self::Rabbitmq => "RabbitMQ Streams",
            Self::RabbitmqQuorum => "RabbitMQ",
            Self::Rocketmq => "Apache RocketMQ",
            Self::RedisStreams => "Redis Streams",
            Self::RedisPubSub => "Redis Pub/Sub",
        }
    }

    /// The client that puts it under load.
    pub fn client(self) -> &'static str {
        match self {
            Self::Deras => "its Rust SDK, `Preset::HighThroughput` and `Preset::LowLatency`",
            Self::Kafka => {
                "librdkafka 2.16, `acks=all`, idempotent, batches of up to 1 MB, `linger.ms` 10 for throughput and 0 for latency, or 5 where it syncs each batch, which made it faster"
            }
            Self::Redpanda => {
                "librdkafka 2.16, `acks=all`, idempotent, batches of up to 1 MB, `linger.ms` 10 for throughput and 0 for latency"
            }
            Self::Nats => {
                "async-nats 0.53, asynchronous publishing with 5,000 under way, consumers without acks"
            }
            Self::Pulsar => {
                "pulsar-rs 6.9, batches of up to 1,000 messages or 128 KiB, 10 ms and 1 ms, readers"
            }
            Self::Rabbitmq => "rabbitmq-stream-client 0.11 with its defaults",
            Self::RabbitmqQuorum => "lapin 4.13, publisher confirms with 1,000 under way",
            Self::Rocketmq => {
                "one written for this, with the protocol of the Java client and batches of 128 KiB"
            }
            Self::RedisStreams => "redis-rs 1.8, pipelines of 128 `XADD`, `XREAD` of up to 1,000",
            Self::RedisPubSub => "redis-rs 1.8, pipelines of 128 `PUBLISH`",
        }
    }

    fn spec(self, mode: Mode, deras: &Path) -> Spec {
        let safety = mode.safety();
        match self {
            Self::Deras => systems::deras::spec(deras),
            Self::Kafka => systems::kafka::kafka(safety),
            Self::Redpanda => systems::kafka::redpanda(),
            Self::Nats => systems::nats::spec(safety),
            Self::Pulsar => systems::pulsar::spec(safety),
            Self::Rabbitmq => systems::rabbitmq::spec(),
            Self::RabbitmqQuorum => systems::quorum::spec(),
            Self::Rocketmq => systems::rocketmq::spec(safety),
            Self::RedisStreams => systems::redis::streams(safety),
            Self::RedisPubSub => systems::redis::pub_sub(),
        }
    }

    /// The client's side of a queue.
    pub fn worker(self) -> &'static str {
        match self {
            Self::Deras => "a share group, `QueueConsumer` with 256 messages in flight",
            Self::Kafka => {
                "a share group, the share consumer of librdkafka 2.16, which is a preview, about 256 messages a poll, acknowledged one by one with the next poll"
            }
            Self::RabbitmqQuorum => "a prefetch of 256",
            Self::Nats => {
                "a stream with work-queue retention and one pull consumer, 256 messages a request"
            }
            Self::Pulsar => {
                "a shared subscription, a receiver queue of 256 for each partition, batches of up to 256 messages"
            }
            Self::Rocketmq => "pop consumption, 32 messages a pop",
            Self::RedisStreams => "a consumer group, `XREADGROUP` of up to 256, an `XACK` for each",
            Self::Redpanda | Self::Rabbitmq | Self::RedisPubSub => "it has no queues",
        }
    }

    /// The partitions a queue has. Where there are none to choose, it is one
    /// queue, as an application would make it.
    pub fn queue_partitions(self) -> u32 {
        match self {
            Self::RabbitmqQuorum | Self::Nats | Self::RedisStreams => 1,
            _ => PARTITIONS,
        }
    }

    /// The image that runs it, whose tag is its version.
    pub fn image(self) -> &'static str {
        self.spec(Mode::Synced, Path::new("")).image
    }
}

impl Mode {
    fn safety(self) -> Safety {
        match self {
            Self::Synced => Safety::Synced,
            Self::Relaxed | Self::Unkept => Safety::Relaxed,
        }
    }
}

/// One workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Workload {
    pub id: &'static str,
    pub value_bytes: usize,
    /// Records per second, or as many as go through.
    pub rate: Option<u64>,
    /// How many times as long as others it warms up.
    pub settle: u32,
    /// Whether its consumers are the workers of a queue.
    pub queue: bool,
}

impl Workload {
    /// The systems it runs on.
    pub fn setups(self) -> &'static [Setup] {
        if self.queue { &QUEUES } else { &SETUPS }
    }
}

pub const WORKLOADS: [Workload; 5] = [
    Workload {
        id: "throughput-1k",
        value_bytes: 1024,
        rate: None,
        settle: 1,
        queue: false,
    },
    Workload {
        id: "throughput-100b",
        value_bytes: 100,
        rate: None,
        settle: 1,
        queue: false,
    },
    Workload {
        id: "latency-1k",
        value_bytes: 1024,
        rate: Some(10_000),
        settle: SETTLE,
        queue: false,
    },
    Workload {
        id: "queue-1k",
        value_bytes: 1024,
        rate: None,
        settle: 1,
        queue: true,
    },
    Workload {
        id: "queue-latency-1k",
        value_bytes: 1024,
        rate: Some(5_000),
        settle: SETTLE,
        queue: true,
    },
];

/// How and where to run.
#[derive(Clone, Debug)]
pub struct Shape {
    pub place: Place,
    pub deras: PathBuf,
    pub warm_up: Duration,
    pub window: Duration,
}

/// One run on a server of its own.
pub async fn once(
    id: Id,
    mode: Mode,
    workload: Workload,
    shape: &Shape,
) -> Result<Outcome, String> {
    let server = Server::start("server", &id.spec(mode, &shape.deras), &shape.place)?;
    let partitions = if workload.queue {
        id.queue_partitions()
    } else {
        PARTITIONS
    };
    let how = Use {
        safety: mode.safety(),
        partitions,
        value_bytes: workload.value_bytes,
        low_latency: workload.rate.is_some(),
        queue: workload.queue,
    };
    let load = Load {
        value_bytes: workload.value_bytes,
        partitions,
        producers: PRODUCERS,
        consumers: if workload.queue { WORKERS } else { CONSUMERS },
        // How many messages a system can move shows only where the workers do
        // not wait themselves.
        work: workload
            .queue
            .then(|| workload.rate.map_or(Duration::ZERO, |_| WORK)),
        rate: workload.rate,
        warm_up: shape.warm_up * workload.settle,
        window: shape.window,
    };
    let usage = || server.usage();
    let done = async {
        match id {
            Id::Deras => load::run(&systems::deras::connect(how).await?, &load, usage).await,
            Id::Kafka | Id::Redpanda => {
                let system = systems::kafka::connect(how, id == Id::Redpanda).await?;
                load::run(&system, &load, usage).await
            }
            Id::Nats => load::run(&systems::nats::connect(how).await?, &load, usage).await,
            Id::Pulsar => load::run(&systems::pulsar::connect(how).await?, &load, usage).await,
            Id::Rabbitmq => load::run(&systems::rabbitmq::connect(how).await?, &load, usage).await,
            Id::RabbitmqQuorum => load::run(&systems::quorum::connect().await?, &load, usage).await,
            Id::Rocketmq => load::run(&systems::rocketmq::connect(how).await?, &load, usage).await,
            Id::RedisStreams => {
                load::run(&systems::redis::connect_streams(how).await?, &load, usage).await
            }
            Id::RedisPubSub => {
                load::run(&systems::redis::connect_pub_sub().await?, &load, usage).await
            }
        }
    };
    done.await
        .map_err(|e| format!("{e}\nthe end of its log:\n{}", server.log()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_image_has_a_version() {
        for setup in SETUPS.iter().chain(&QUEUES) {
            let image = setup.id.image();
            let tag = image.split_once(':').map(|(_, tag)| tag);
            assert!(tag.is_some_and(|tag| tag != "latest"), "{image}");
        }
    }
}
