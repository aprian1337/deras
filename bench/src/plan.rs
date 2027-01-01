// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What is compared: the systems, how each is set up, and the workloads.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::load::{self, Load, Outcome, Pace, System};
use crate::server::{Container, Place, Server, Spec};
use crate::systems::{self, Safety, Use};
use crate::trials::{self, CaughtUp, Restarted};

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
/// The same for a load without a rate, which begins gently.
pub const GENTLY: u32 = 3;

/// A system that is measured.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Id {
    Deras,
    Kafka,
    Redpanda,
    Iggy,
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

pub const SETUPS: [Setup; 18] = [
    setup(Id::Deras, Mode::Synced, "`fsync=per-batch`, its default"),
    setup(Id::Kafka, Mode::Synced, "`log.flush.interval.messages=1`"),
    setup(
        Id::Redpanda,
        Mode::Synced,
        "`acks=all` with `write.caching=false`, its default",
    ),
    setup(Id::Iggy, Mode::Synced, "`durability=persisted`"),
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
    setup(
        Id::Iggy,
        Mode::Relaxed,
        "`durability=replicated`, its default, which writes 1,024 messages or 1 MiB at a time",
    ),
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
            Self::Iggy => "Apache Iggy",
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
            Self::Iggy => {
                "its Rust SDK 0.12, direct producers with batches of up to 1,000 messages, consumers that wait for up to 1,000"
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
            Self::Iggy => systems::iggy::spec(),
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
            Self::Redpanda | Self::Iggy | Self::Rabbitmq | Self::RedisPubSub => "it has no queues",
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
    pub pace: Pace,
    /// How many times as long as others it warms up.
    pub settle: u32,
    /// Whether its consumers are the workers of a queue.
    pub queue: bool,
    /// Whether the server is killed.
    pub killed: bool,
}

impl Workload {
    /// Whether it runs on a system in this mode. What keeps nothing has no
    /// backlog, and nothing to lose.
    pub fn suits(self, mode: Mode) -> bool {
        let keeps = self.killed || matches!(self.pace, Pace::Backlog { .. } | Pace::Steps(_));
        !keeps || mode != Mode::Unkept
    }

    /// The systems it runs on.
    pub fn setups(self) -> &'static [Setup] {
        if self.queue { &QUEUES } else { &SETUPS }
    }

    /// How long it is measured where others are for `usual`.
    fn window(self, usual: Duration) -> Duration {
        match self.pace {
            Pace::Steps(_) => STEP,
            Pace::Free if !self.queue && self.value_bytes >= LARGE => usual.min(SPRINT),
            _ => usual,
        }
    }

    /// Whether it is one of those that take more than a steady load.
    pub fn is_trial(self) -> bool {
        self.killed || matches!(self.pace, Pace::Backlog { .. } | Pace::Steps(_))
    }
}

const fn stream(id: &'static str, value_bytes: usize, pace: Pace, settle: u32) -> Workload {
    Workload {
        id,
        value_bytes,
        pace,
        settle,
        queue: false,
        killed: false,
    }
}

const fn queue(id: &'static str, pace: Pace, settle: u32) -> Workload {
    Workload {
        queue: true,
        ..stream(id, 1024, pace, settle)
    }
}

const fn killed(workload: Workload) -> Workload {
    Workload {
        killed: true,
        ..workload
    }
}

/// How much waits for consumers that come late: 2 GB.
pub const BACKLOG: u64 = 2_000_000;
/// Messages a second at the fixed rate, of streams and of queues.
pub const RATE: u64 = 10_000;
pub const QUEUE_RATE: u64 = 5_000;
/// The rates that latency is measured at, one after the other.
pub const STEPS: [u64; 8] = [
    10_000, 25_000, 50_000, 100_000, 150_000, 200_000, 300_000, 400_000,
];
/// How long each of them is.
pub const STEP: Duration = Duration::from_secs(10);
/// How long a stream is measured at most that takes all it can of large
/// messages. Many disks take several gigabytes much faster than they can go
/// on. A longer run would show the disk, and the fastest system would meet
/// its limit first.
pub const SPRINT: Duration = Duration::from_secs(8);
/// Messages are large from this many bytes on.
const LARGE: usize = 1024;

pub const WORKLOADS: [Workload; 11] = [
    stream("throughput-1k", 1024, Pace::Free, GENTLY),
    stream("throughput-100b", 100, Pace::Free, GENTLY),
    stream("latency-1k", 1024, Pace::Fixed(RATE), SETTLE),
    queue("queue-1k", Pace::Free, GENTLY),
    queue("queue-latency-1k", Pace::Fixed(QUEUE_RATE), SETTLE),
    stream("curve-1k", 1024, Pace::Steps(&STEPS), SETTLE),
    queue("queue-curve-1k", Pace::Steps(&STEPS), SETTLE),
    stream(
        "backlog-1k",
        1024,
        Pace::Backlog {
            messages: BACKLOG,
            rate: RATE,
        },
        1,
    ),
    queue(
        "queue-backlog-1k",
        Pace::Backlog {
            messages: BACKLOG,
            rate: QUEUE_RATE,
        },
        1,
    ),
    killed(stream("restart-1k", 1024, Pace::Fixed(RATE), 2)),
    killed(queue("queue-restart-1k", Pace::Fixed(QUEUE_RATE), 2)),
];

/// How and where to run.
#[derive(Clone, Debug)]
pub struct Shape {
    pub place: Place,
    pub deras: PathBuf,
    pub warm_up: Duration,
    pub window: Duration,
}

/// What a run came to.
pub enum Done {
    Steady(Outcome),
    CaughtUp(CaughtUp),
    Restarted(Restarted),
}

/// One run on a server of its own.
pub async fn once(id: Id, mode: Mode, workload: Workload, shape: &Shape) -> Result<Done, String> {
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
        low_latency: matches!(workload.pace, Pace::Fixed(_) | Pace::Steps(_)),
        queue: workload.queue,
        backlog: match workload.pace {
            Pace::Backlog { messages, .. } => messages,
            _ => 0,
        },
    };
    let load = Load {
        value_bytes: workload.value_bytes,
        partitions,
        producers: PRODUCERS,
        consumers: if workload.queue { WORKERS } else { CONSUMERS },
        // How many messages a system can move shows only where the workers do
        // not wait themselves.
        work: workload.queue.then_some(match workload.pace {
            Pace::Fixed(_) => WORK,
            _ => Duration::ZERO,
        }),
        pace: workload.pace,
        warm_up: shape.warm_up * workload.settle,
        window: workload.window(shape.window),
    };
    let run = Trial {
        load,
        killed: workload.killed,
        container: server.container(),
    };
    let done = async {
        match id {
            Id::Deras => run.on(&systems::deras::connect(how).await?).await,
            Id::Kafka => run.on(&systems::kafka::connect(how, false).await?).await,
            Id::Redpanda => run.on(&systems::kafka::connect(how, true).await?).await,
            Id::Iggy => run.on(&systems::iggy::connect(how).await?).await,
            Id::Nats => run.on(&systems::nats::connect(how).await?).await,
            Id::Pulsar => run.on(&systems::pulsar::connect(how).await?).await,
            Id::Rabbitmq => run.on(&systems::rabbitmq::connect(how).await?).await,
            Id::RabbitmqQuorum => run.on(&systems::quorum::connect().await?).await,
            Id::Rocketmq => run.on(&systems::rocketmq::connect(how).await?).await,
            Id::RedisStreams => run.on(&systems::redis::connect_streams(how).await?).await,
            Id::RedisPubSub => run.on(&systems::redis::connect_pub_sub().await?).await,
        }
    };
    done.await
        .map_err(|e| format!("{e}\nthe end of its log:\n{}", server.log()))
}

/// What to do with a system once it is connected.
struct Trial {
    load: Load,
    killed: bool,
    container: Container,
}

impl Trial {
    async fn on<S: System>(self, system: &S) -> Result<Done, String> {
        let Self {
            load,
            killed,
            container,
        } = self;
        if killed {
            let done = trials::restart(system, &load, container).await;
            return done.map(Done::Restarted);
        }
        if matches!(load.pace, Pace::Backlog { .. }) {
            let done = trials::catch_up(system, &load, container).await;
            return done.map(Done::CaughtUp);
        }
        load::run(system, &load, container).await.map(Done::Steady)
    }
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
