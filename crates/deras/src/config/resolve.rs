// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Puts the layers of options together and checks the result.

use std::path::PathBuf;
use std::time::Duration;

use super::options::{Config, EffectiveConfig, EffectiveOption, OPTIONS, ProducerConfig};
use super::{
    AckMode, Acks, Compression, ConfigError, ConfigProblem, OnBufferFull, OnDecodeError,
    Partitioner, Preset, Source,
};
use crate::address::{self, Address};

/// A server remembers this many batches per producer and partition
/// (ADR 0011), so a retry must be among them.
const MAX_IDEMPOTENT_IN_FLIGHT: u32 = 5;
/// The most batches on their way per partition without idempotence.
const MAX_IN_FLIGHT: u32 = 100;
/// The smallest batch and buffer sizes that hold a batch header and a record.
const MIN_BYTES: u64 = 1024;
/// The largest `max_message_bytes` a stream can have.
const MAX_BATCH_BYTES: u64 = 64 * 1024 * 1024;
/// The longest any timeout or delay may be: a day.
const MAX_MS: u64 = 86_400_000;
/// The most handlers of one consumer, and half of what it may hold: what a
/// subscription lets out of each partition at most.
const MAX_HANDLERS: u64 = 100_000;
/// The most messages of a batch for a handler.
const MAX_BATCH: u64 = 100_000;

/// The options each place sets, lowest first: defaults, preset, then what
/// the application added.
#[derive(Clone, Debug)]
pub(crate) struct Layers {
    layers: Vec<(Source, Config)>,
}

impl Layers {
    pub(crate) fn new() -> Self {
        let defaults = Config {
            client_id: Some(host_name()),
            app_name: Some(program_name()),
            ..Config::defaults()
        };
        Self {
            layers: vec![
                (Source::Default, defaults),
                (Source::Preset, Config::default()),
            ],
        }
    }

    /// Sets a file's options, over the preset and under the environment and
    /// code.
    pub(crate) fn file(&mut self, path: Option<PathBuf>, config: Config) {
        self.insert(Source::File(path), config);
    }

    pub(crate) fn environment(&mut self, config: Config) {
        self.insert(Source::Environment, config);
    }

    /// The options code sets, over all others.
    pub(crate) fn code(&mut self) -> &mut Config {
        if !matches!(self.layers.last(), Some((Source::Code, _))) {
            self.insert(Source::Code, Config::default());
        }
        match self.layers.last_mut() {
            Some((_, config)) => config,
            None => unreachable!("the code layer was added just above"),
        }
    }

    /// Adds a layer above every layer of its own rank or lower.
    fn insert(&mut self, source: Source, config: Config) {
        let rank = |source: &Source| match source {
            Source::Default => 0,
            Source::Preset => 1,
            Source::File(_) => 2,
            Source::Environment => 3,
            Source::Code => 4,
        };
        let at = self
            .layers
            .iter()
            .position(|(other, _)| rank(other) > rank(&source))
            .unwrap_or(self.layers.len());
        self.layers.insert(at, (source, config));
    }

    /// The value of an option from the highest layer that sets it.
    fn pick<T: Clone>(&self, get: impl Fn(&Config) -> Option<T>) -> Option<T> {
        self.layers.iter().rev().find_map(|(_, config)| get(config))
    }

    /// Fills the preset layer from the preset in force.
    fn with_preset(&self) -> Self {
        let mut layers = self.clone();
        let preset = self.pick(|c| c.producer.preset).unwrap_or(Preset::Default);
        for (source, config) in &mut layers.layers {
            if *source == Source::Preset {
                config.producer = preset_options(preset);
            }
        }
        layers
    }

    /// Every option in force and its source.
    pub(crate) fn effective(&self) -> EffectiveConfig {
        let layers = self.with_preset();
        let options = OPTIONS
            .iter()
            .filter_map(|option| {
                layers.layers.iter().rev().find_map(|(source, config)| {
                    (option.get)(config).map(|value| EffectiveOption {
                        name: option.name,
                        value,
                        source: source.clone(),
                    })
                })
            })
            .collect();
        EffectiveConfig { options }
    }
}

pub(super) fn preset_options(preset: Preset) -> ProducerConfig {
    match preset {
        Preset::Default => ProducerConfig::default(),
        Preset::LowLatency => ProducerConfig {
            linger_ms: Some(0),
            compression: Some(Compression::None),
            ..ProducerConfig::default()
        },
        Preset::HighThroughput => ProducerConfig {
            linger_ms: Some(20),
            batch_max_bytes: Some(4 * 1024 * 1024),
            batch_max_records: Some(100_000),
            buffer_max_bytes: Some(128 * 1024 * 1024),
            ..ProducerConfig::default()
        },
    }
}

/// The client's options, checked.
#[derive(Clone, Debug)]
pub(crate) struct ClientSettings {
    pub(crate) servers: Vec<Address>,
    pub(crate) client_id: String,
    pub(crate) app_name: String,
    pub(crate) connect_timeout: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) reconnect_backoff: (Duration, Duration),
    pub(crate) metadata_refresh: Duration,
    pub(crate) max_in_flight_total: u64,
    pub(crate) tracing: bool,
}

/// A producer's options, checked.
#[derive(Clone, Debug)]
pub(crate) struct ProducerSettings {
    pub(crate) acks: Acks,
    pub(crate) idempotence: bool,
    pub(crate) linger: Duration,
    pub(crate) batch_max_bytes: usize,
    pub(crate) batch_max_records: u32,
    pub(crate) compression: Compression,
    pub(crate) buffer_max_bytes: u64,
    pub(crate) on_buffer_full: OnBufferFull,
    pub(crate) max_block: Duration,
    pub(crate) max_in_flight_batches: usize,
    pub(crate) delivery_timeout: Duration,
    pub(crate) retry_backoff: (Duration, Duration),
    pub(crate) partitioner: Partitioner,
}

/// A consumer's options, checked.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ConsumerSettings {
    pub(crate) max_in_flight: u32,
    pub(crate) max_in_flight_bytes: u64,
    pub(crate) commit_interval: Duration,
    pub(crate) shutdown_grace: Duration,
}

/// A queue consumer's options, checked.
#[derive(Clone, Copy, Debug)]
pub(crate) struct QueueSettings {
    pub(crate) concurrency: usize,
    pub(crate) max_in_flight: u32,
    pub(crate) max_in_flight_bytes: u64,
    /// How many messages a handler of batches gets, if there is one.
    pub(crate) batch: Option<usize>,
    pub(crate) batch_bytes: usize,
    pub(crate) batch_wait: Duration,
    pub(crate) lock: Duration,
    /// How long locks are renewed; not at all without.
    pub(crate) auto_touch: Option<Duration>,
    pub(crate) ack: AckMode,
    pub(crate) on_decode_error: OnDecodeError,
    pub(crate) shutdown_grace: Duration,
}

/// Collects what is wrong, so that one attempt shows every problem.
#[derive(Default)]
struct Check {
    problems: Vec<ConfigProblem>,
}

impl Check {
    fn problem(&mut self, option: &str, message: impl Into<String>) {
        self.problems.push(ConfigProblem {
            option: option.to_owned(),
            message: message.into(),
        });
    }

    fn range(&mut self, option: &str, value: u64, low: u64, high: u64) {
        if !(low..=high).contains(&value) {
            self.problem(option, format!("is {value}; set it from {low} to {high}"));
        }
    }

    fn ordered(&mut self, low: (&str, u64), high: (&str, u64)) {
        if low.1 > high.1 {
            self.problem(
                low.0,
                format!(
                    "is {}, over `{}`, which is {}: raise `{}` or lower `{}`",
                    low.1, high.0, high.1, high.0, low.0
                ),
            );
        }
    }

    fn finish(self) -> Result<(), ConfigError> {
        if self.problems.is_empty() {
            Ok(())
        } else {
            Err(ConfigError {
                problems: self.problems,
            })
        }
    }
}

impl Layers {
    /// Checks every option and returns the client's own.
    pub(crate) fn client(&self) -> Result<ClientSettings, ConfigError> {
        let mut check = Check::default();
        let ms = |get: fn(&Config) -> Option<u64>| self.pick(get).unwrap_or_default();
        let mut servers = Vec::new();
        match self.pick(|c| c.servers.clone()) {
            None => check.problem(
                "servers",
                "names no server: set it, or give the client a URL such as \
                 deras://localhost:7400",
            ),
            Some(list) if list.is_empty() => check.problem("servers", "is empty; name a server"),
            Some(list) => {
                for server in &list {
                    match address::parse(server) {
                        Ok(addresses) => servers.extend(addresses),
                        Err(message) => check.problem("servers", message),
                    }
                }
            }
        }
        let connect = ms(|c| c.connect_timeout_ms);
        let request = ms(|c| c.request_timeout_ms);
        let (min, max) = (
            ms(|c| c.reconnect_backoff_min_ms),
            ms(|c| c.reconnect_backoff_max_ms),
        );
        let refresh = ms(|c| c.metadata_refresh_ms);
        let total = ms(|c| c.max_in_flight_total_bytes);
        check.range("connect_timeout_ms", connect, 1, MAX_MS);
        check.range("request_timeout_ms", request, 1, MAX_MS);
        check.range("reconnect_backoff_min_ms", min, 1, MAX_MS);
        check.range("reconnect_backoff_max_ms", max, 1, MAX_MS);
        check.ordered(
            ("reconnect_backoff_min_ms", min),
            ("reconnect_backoff_max_ms", max),
        );
        check.range("metadata_refresh_ms", refresh, 100, MAX_MS);
        check.range("max_in_flight_total_bytes", total, MIN_BYTES, u64::MAX);
        // The names go into the handshake, which the server logs.
        for (option, value) in [
            ("client_id", self.pick(|c| c.client_id.clone())),
            ("app_name", self.pick(|c| c.app_name.clone())),
        ] {
            if value.is_some_and(|v| v.len() > 255) {
                check.problem(option, "is longer than 255 bytes; shorten it");
            }
        }
        // Problems of producers and consumers show here too, so that a
        // client that connects can build both.
        for result in [
            self.producer().map(drop),
            self.consumer().map(drop),
            self.queue().map(drop),
        ] {
            if let Err(error) = result {
                check.problems.extend(error.problems);
            }
        }
        check.finish()?;
        Ok(ClientSettings {
            servers,
            client_id: self.pick(|c| c.client_id.clone()).unwrap_or_default(),
            app_name: self.pick(|c| c.app_name.clone()).unwrap_or_default(),
            connect_timeout: Duration::from_millis(connect),
            request_timeout: Duration::from_millis(request),
            reconnect_backoff: (Duration::from_millis(min), Duration::from_millis(max)),
            metadata_refresh: Duration::from_millis(refresh),
            max_in_flight_total: total,
            tracing: self.pick(|c| c.tracing).unwrap_or(true),
        })
    }

    /// Checks the producer's options and returns them.
    pub(crate) fn producer(&self) -> Result<ProducerSettings, ConfigError> {
        let layers = self.with_preset();
        let mut check = Check::default();
        let ms = |get: fn(&Config) -> Option<u64>| layers.pick(get).unwrap_or_default();
        let acks = layers.pick(|c| c.producer.acks).unwrap_or(Acks::Quorum);
        let idempotence = layers.pick(|c| c.producer.idempotence).unwrap_or(true);
        if acks == Acks::None && idempotence {
            check.problem(
                "producer.acks",
                "is `none`, so the server never confirms a record and `producer.idempotence` \
                 cannot work: set `producer.idempotence` to false, or `producer.acks` to \
                 `leader` or `quorum`",
            );
        }
        let linger = ms(|c| c.producer.linger_ms);
        let delivery = ms(|c| c.producer.delivery_timeout_ms);
        check.range("producer.linger_ms", linger, 0, 60_000);
        check.range("producer.delivery_timeout_ms", delivery, 1, MAX_MS);
        check.ordered(
            ("producer.linger_ms", linger),
            ("producer.delivery_timeout_ms", delivery),
        );
        let batch = ms(|c| c.producer.batch_max_bytes);
        let buffer = ms(|c| c.producer.buffer_max_bytes);
        check.range(
            "producer.batch_max_bytes",
            batch,
            MIN_BYTES,
            MAX_BATCH_BYTES,
        );
        check.range(
            "producer.buffer_max_bytes",
            buffer,
            MIN_BYTES,
            u64::from(u32::MAX),
        );
        check.ordered(
            ("producer.batch_max_bytes", batch),
            ("producer.buffer_max_bytes", buffer),
        );
        let records = layers.pick(|c| c.producer.batch_max_records).unwrap_or(1);
        check.range("producer.batch_max_records", records.into(), 1, 1_000_000);
        let in_flight = layers
            .pick(|c| c.producer.max_in_flight_batches)
            .unwrap_or(1);
        if idempotence && in_flight > MAX_IDEMPOTENT_IN_FLIGHT {
            check.problem(
                "producer.max_in_flight_batches",
                format!(
                    "is {in_flight}, but the server recognizes only the last \
                     {MAX_IDEMPOTENT_IN_FLIGHT} batches as retries: set it to at most \
                     {MAX_IDEMPOTENT_IN_FLIGHT}, or `producer.idempotence` to false"
                ),
            );
        } else {
            check.range(
                "producer.max_in_flight_batches",
                in_flight.into(),
                1,
                MAX_IN_FLIGHT.into(),
            );
        }
        let block = ms(|c| c.producer.max_block_ms);
        check.range("producer.max_block_ms", block, 0, MAX_MS);
        let (min, max) = (
            ms(|c| c.producer.retry_backoff_min_ms),
            ms(|c| c.producer.retry_backoff_max_ms),
        );
        check.range("producer.retry_backoff_min_ms", min, 1, MAX_MS);
        check.range("producer.retry_backoff_max_ms", max, 1, MAX_MS);
        check.ordered(
            ("producer.retry_backoff_min_ms", min),
            ("producer.retry_backoff_max_ms", max),
        );
        check.finish()?;
        Ok(ProducerSettings {
            acks,
            idempotence,
            linger: Duration::from_millis(linger),
            batch_max_bytes: usize::try_from(batch).unwrap_or(usize::MAX),
            batch_max_records: records,
            compression: layers
                .pick(|c| c.producer.compression)
                .unwrap_or(Compression::None),
            buffer_max_bytes: buffer,
            on_buffer_full: layers
                .pick(|c| c.producer.on_buffer_full)
                .unwrap_or(OnBufferFull::Block),
            max_block: Duration::from_millis(block),
            max_in_flight_batches: usize::try_from(in_flight).unwrap_or(1),
            delivery_timeout: Duration::from_millis(delivery),
            retry_backoff: (Duration::from_millis(min), Duration::from_millis(max)),
            partitioner: layers
                .pick(|c| c.producer.partitioner)
                .unwrap_or(Partitioner::KeyHash),
        })
    }

    /// Checks the consumer's options and returns them.
    pub(crate) fn consumer(&self) -> Result<ConsumerSettings, ConfigError> {
        let mut check = Check::default();
        let records = self.pick(|c| c.consumer.max_in_flight).unwrap_or_default();
        let bytes = self
            .pick(|c| c.consumer.max_in_flight_bytes)
            .unwrap_or_default();
        check.range("consumer.max_in_flight", records.into(), 1, u32::MAX.into());
        check.range("consumer.max_in_flight_bytes", bytes, MIN_BYTES, u64::MAX);
        let ms = |get: fn(&Config) -> Option<u64>| self.pick(get).unwrap_or_default();
        let interval = ms(|c| c.consumer.commit_interval_ms);
        check.range("consumer.commit_interval_ms", interval, 1, MAX_MS);
        let grace = ms(|c| c.consumer.shutdown_grace_ms);
        check.range("consumer.shutdown_grace_ms", grace, 0, MAX_MS);
        check.finish()?;
        Ok(ConsumerSettings {
            max_in_flight: records,
            max_in_flight_bytes: bytes,
            commit_interval: Duration::from_millis(interval),
            shutdown_grace: Duration::from_millis(grace),
        })
    }

    /// Checks the options of a queue's consumer and returns them.
    pub(crate) fn queue(&self) -> Result<QueueSettings, ConfigError> {
        let mut check = Check::default();
        let ms = |get: fn(&Config) -> Option<u64>| self.pick(get).unwrap_or_default();
        let concurrency = self.pick(|c| c.queue.concurrency).unwrap_or(1);
        check.range("queue.concurrency", concurrency.into(), 1, MAX_HANDLERS);
        let batch = self.pick(|c| c.queue.batch_messages);
        if let Some(batch) = batch {
            check.range("queue.batch_messages", batch.into(), 1, MAX_BATCH);
        }
        let batch_bytes = ms(|c| c.queue.batch_bytes);
        check.range("queue.batch_bytes", batch_bytes, MIN_BYTES, u64::MAX);
        let wait = ms(|c| c.queue.batch_wait_ms);
        check.range("queue.batch_wait_ms", wait, 0, MAX_MS);
        let most = u32::try_from(2 * MAX_HANDLERS).unwrap_or(u32::MAX);
        let records = self.pick(|c| c.queue.max_in_flight).unwrap_or_else(|| {
            let twice = concurrency.saturating_mul(2);
            twice
                .saturating_mul(batch.unwrap_or(1))
                .min(most.max(twice))
        });
        check.range("queue.max_in_flight", records.into(), 1, 2 * MAX_HANDLERS);
        if let Some(batch) = batch.filter(|&batch| records < batch) {
            check.problem(
                "queue.max_in_flight",
                format!(
                    "is {records}, under `queue.batch_messages`, which is {batch}, so no batch \
                     would ever be full: raise the first or lower the second"
                ),
            );
        }
        if records < concurrency {
            check.problem(
                "queue.max_in_flight",
                format!(
                    "is {records}, under `queue.concurrency`, which is {concurrency}, so some \
                     handlers would never have work: raise the first or lower the second"
                ),
            );
        }
        let bytes = ms(|c| c.queue.max_in_flight_bytes);
        check.range("queue.max_in_flight_bytes", bytes, MIN_BYTES, u64::MAX);
        let lock = ms(|c| c.queue.lock_ms);
        check.range("queue.lock_ms", lock, 1, MAX_MS);
        let touch = ms(|c| c.queue.auto_touch_max_ms);
        check.range("queue.auto_touch_max_ms", touch, 1, 30 * MAX_MS);
        let grace = ms(|c| c.queue.shutdown_grace_ms);
        check.range("queue.shutdown_grace_ms", grace, 0, MAX_MS);
        check.finish()?;
        let auto_touch = self.pick(|c| c.queue.auto_touch).unwrap_or(true);
        Ok(QueueSettings {
            concurrency: usize::try_from(concurrency).unwrap_or(usize::MAX),
            max_in_flight: records,
            max_in_flight_bytes: bytes,
            batch: batch.map(|batch| usize::try_from(batch).unwrap_or(usize::MAX)),
            batch_bytes: usize::try_from(batch_bytes).unwrap_or(usize::MAX),
            batch_wait: Duration::from_millis(wait),
            lock: Duration::from_millis(lock),
            auto_touch: auto_touch.then(|| Duration::from_millis(touch)),
            ack: self.pick(|c| c.queue.ack).unwrap_or(AckMode::Auto),
            on_decode_error: self
                .pick(|c| c.queue.on_decode_error)
                .unwrap_or(OnDecodeError::Reject),
            shutdown_grace: Duration::from_millis(grace),
        })
    }
}

/// This machine's name, or nothing if it cannot be told without a system
/// call this crate does not make.
fn host_name() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::fs::read_to_string("/proc/sys/kernel/hostname").ok())
        .map_or_default(|name| short(name.trim()))
}

/// The running program's file name.
fn program_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|path| path.file_stem().map(|s| short(&s.to_string_lossy())))
        .unwrap_or_default()
}

/// At most 255 bytes of `name`, cut at a character.
fn short(name: &str) -> String {
    name[..name.floor_char_boundary(255)].to_owned()
}
