// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Every option, defined once: its field, its name, its default, and what it
//! does.

use std::fmt;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::{AckMode, Acks, Compression, OnBufferFull, OnDecodeError, Partitioner, Preset, Source};

/// One option as the table lists it.
pub(super) struct Spec {
    /// Its name, such as `producer.linger_ms`.
    pub(super) name: &'static str,
    /// The lines of its documentation, for the reference.
    #[cfg(test)]
    pub(super) doc: &'static [&'static str],
    /// Its type, for the reference.
    #[cfg(test)]
    pub(super) kind: &'static str,
    /// Reads it from text, as an environment variable holds it.
    pub(super) set: fn(&mut Config, &str) -> Result<(), String>,
    /// Its value in a config that sets it, as shown to people.
    pub(super) get: fn(&Config) -> Option<String>,
}

/// Defines the option structs and the table from one list.
macro_rules! options {
    (
        client { $( $(#[doc = $cdoc:literal])* $cname:ident: $cty:ty = $cdefault:expr; )* }
        producer { $( $(#[doc = $pdoc:literal])* $pname:ident: $pty:ty = $pdefault:expr; )* }
        consumer { $( $(#[doc = $sdoc:literal])* $sname:ident: $sty:ty = $sdefault:expr; )* }
        queue { $( $(#[doc = $qdoc:literal])* $qname:ident: $qty:ty = $qdefault:expr; )* }
    ) => {
        /// Options for the client, its producers and its consumers. An
        /// option left at `None` takes its value from somewhere else, in the
        /// end its default.
        ///
        /// It reads and writes with serde, so an application can hold it
        /// inside its own configuration file.
        #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields, default)]
        #[non_exhaustive]
        pub struct Config {
            $( $(#[doc = $cdoc])*
               #[serde(skip_serializing_if = "Option::is_none")]
               pub $cname: Option<$cty>, )*
            /// The producers' options.
            pub producer: ProducerConfig,
            /// The consumers' options.
            pub consumer: ConsumerConfig,
            /// The queue consumers' options.
            pub queue: QueueConfig,
        }

        /// Options for producers: the `producer` table.
        #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields, default)]
        #[non_exhaustive]
        pub struct ProducerConfig {
            $( $(#[doc = $pdoc])*
               #[serde(skip_serializing_if = "Option::is_none")]
               pub $pname: Option<$pty>, )*
        }

        /// Options for consumers: the `consumer` table.
        #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields, default)]
        #[non_exhaustive]
        pub struct ConsumerConfig {
            $( $(#[doc = $sdoc])*
               #[serde(skip_serializing_if = "Option::is_none")]
               pub $sname: Option<$sty>, )*
        }

        /// Options for consumers of a queue: the `queue` table.
        #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields, default)]
        #[non_exhaustive]
        pub struct QueueConfig {
            $( $(#[doc = $qdoc])*
               #[serde(skip_serializing_if = "Option::is_none")]
               pub $qname: Option<$qty>, )*
        }

        impl Config {
            /// Every option at its default.
            pub(super) fn defaults() -> Self {
                Self {
                    $( $cname: $cdefault, )*
                    producer: ProducerConfig { $( $pname: $pdefault, )* },
                    consumer: ConsumerConfig { $( $sname: $sdefault, )* },
                    queue: QueueConfig { $( $qname: $qdefault, )* },
                }
            }
        }

        /// Every option, in the order the structs list them.
        pub(super) const OPTIONS: &[Spec] = &[
            $( Spec {
                name: stringify!($cname),
                #[cfg(test)]
                doc: &[$($cdoc),*],
                #[cfg(test)]
                kind: stringify!($cty),
                set: |config, text| parse(text).map(|value| config.$cname = Some(value)),
                get: |config| config.$cname.as_ref().map(show),
            }, )*
            $( Spec {
                name: concat!("producer.", stringify!($pname)),
                #[cfg(test)]
                doc: &[$($pdoc),*],
                #[cfg(test)]
                kind: stringify!($pty),
                set: |config, text| parse(text).map(|value| config.producer.$pname = Some(value)),
                get: |config| config.producer.$pname.as_ref().map(show),
            }, )*
            $( Spec {
                name: concat!("consumer.", stringify!($sname)),
                #[cfg(test)]
                doc: &[$($sdoc),*],
                #[cfg(test)]
                kind: stringify!($sty),
                set: |config, text| parse(text).map(|value| config.consumer.$sname = Some(value)),
                get: |config| config.consumer.$sname.as_ref().map(show),
            }, )*
            $( Spec {
                name: concat!("queue.", stringify!($qname)),
                #[cfg(test)]
                doc: &[$($qdoc),*],
                #[cfg(test)]
                kind: stringify!($qty),
                set: |config, text| parse(text).map(|value| config.queue.$qname = Some(value)),
                get: |config| config.queue.$qname.as_ref().map(show),
            }, )*
        ];
    };
}

options! {
    client {
        /// Addresses to connect to first, as `host:port`; one that answers is
        /// enough, and the rest of the cluster is found through it. A URL
        /// given to the client replaces them.
        servers: Vec<String> = None;
        /// The client's ID in the server's logs. The host name by default.
        client_id: String = None;
        /// The application's name in the server's logs. The name of the
        /// running program by default.
        app_name: String = None;
        /// How long opening one connection may take, in milliseconds.
        connect_timeout_ms: u64 = Some(10_000);
        /// How long to wait for one answer, in milliseconds. A request that
        /// is retried is given up after this long too.
        request_timeout_ms: u64 = Some(30_000);
        /// The shortest delay before a lost connection is opened again, in
        /// milliseconds. It doubles with every failure, with jitter.
        reconnect_backoff_min_ms: u64 = Some(100);
        /// The longest delay before a lost connection is opened again, in
        /// milliseconds. The client never stops trying.
        reconnect_backoff_max_ms: u64 = Some(10_000);
        /// How old what the client knows of a stream's partitions may get
        /// before it asks again, in milliseconds. It also asks after every
        /// error that says a partition moved.
        metadata_refresh_ms: u64 = Some(300_000);
        /// Bytes of messages all consumers of the client may hold together.
        max_in_flight_total_bytes: u64 = Some(64 * 1024 * 1024);
        /// Whether each message carries the W3C trace context of the current
        /// OpenTelemetry span, if there is one.
        tracing: bool = Some(true);
    }
    producer {
        /// The values the other options start from.
        preset: Preset = Some(Preset::Default);
        /// When a record counts as written.
        acks: Acks = Some(Acks::Quorum);
        /// Whether the server drops the duplicates that retries can cause,
        /// and keeps the order of a partition's records across them.
        idempotence: bool = Some(true);
        /// How long a batch waits to fill before it is sent, in milliseconds;
        /// 0 sends at once. While others of its partition are on their way,
        /// records less than half a millisecond apart share one a millisecond
        /// in any case.
        linger_ms: u64 = Some(5);
        /// The most bytes of records in one batch, before compression. A
        /// stream with a smaller `max_message_bytes` lowers it.
        batch_max_bytes: u64 = Some(1024 * 1024);
        /// The most records in one batch.
        batch_max_records: u32 = Some(10_000);
        /// How batches are compressed.
        compression: Compression = Some(Compression::Lz4);
        /// Bytes of records the producer holds until they are confirmed.
        buffer_max_bytes: u64 = Some(32 * 1024 * 1024);
        /// What a publish does when that buffer is full.
        on_buffer_full: OnBufferFull = Some(OnBufferFull::Block);
        /// How long a publish waits for room in the buffer, in milliseconds.
        max_block_ms: u64 = Some(30_000);
        /// Batches on their way per partition, at most 5 with idempotence.
        max_in_flight_batches: u32 = Some(5);
        /// How long a record may take to be confirmed, retries included, in
        /// milliseconds.
        delivery_timeout_ms: u64 = Some(120_000);
        /// The shortest delay before a failed batch is sent again, in
        /// milliseconds. It doubles with every failure, with jitter.
        retry_backoff_min_ms: u64 = Some(100);
        /// The longest delay before a failed batch is sent again, in
        /// milliseconds.
        retry_backoff_max_ms: u64 = Some(5_000);
        /// Which partition a record goes to.
        partitioner: Partitioner = Some(Partitioner::KeyHash);
    }
    consumer {
        /// Messages the server may send ahead of what the application read.
        max_in_flight: u32 = Some(100_000);
        /// The same limit in bytes of batches as they travel, compressed.
        max_in_flight_bytes: u64 = Some(16 * 1024 * 1024);
        /// How often a member of a consumer group that runs a handler commits
        /// what the handler is done with, in milliseconds. After a crash the
        /// records of up to this long are handled again.
        commit_interval_ms: u64 = Some(1_000);
        /// How long the handlers of a member of a consumer group may still
        /// run once it stops, in milliseconds. The record of one that does
        /// not finish by then is handled again.
        shutdown_grace_ms: u64 = Some(30_000);
    }
    queue {
        /// Handlers that run at the same time in one consumer.
        concurrency: u32 = Some(8);
        /// Messages the consumer holds at once: those being handled and those
        /// that wait for a free handler, so that it never waits for the
        /// network. Twice `queue.concurrency` if not set, times
        /// `queue.batch_messages` if that is.
        max_in_flight: u32 = None;
        /// The same limit in bytes. The message that passes it still comes.
        max_in_flight_bytes: u64 = Some(16 * 1024 * 1024);
        /// Messages that a handler of batches gets at most. `consume_batch`
        /// needs it, and nothing else uses it but `queue.max_in_flight`.
        batch_messages: u32 = None;
        /// The same limit in bytes. A larger message comes by itself.
        batch_bytes: u64 = Some(4 * 1024 * 1024);
        /// How long messages wait for more to go with them while one handler
        /// of batches is at work and another one is free, in milliseconds.
        /// They go at once if there are enough for a batch, or if no handler
        /// is at work.
        batch_wait_ms: u64 = Some(10);
        /// How long a message stays locked for the consumer, in milliseconds.
        /// The subscription's `lock_min_ms` and `lock_max_ms` bound it.
        lock_ms: u64 = Some(30_000);
        /// Whether the consumer renews the locks of the messages it holds, so
        /// that slow work is not handed out twice.
        auto_touch: bool = Some(true);
        /// How long it does so for one message, in milliseconds, counted from
        /// when a handler got it. After that the lock runs out, and somebody
        /// else gets the message. One that waits this long for a handler goes
        /// back to the queue.
        auto_touch_max_ms: u64 = Some(900_000);
        /// Who settles a message.
        ack: AckMode = Some(AckMode::Auto);
        /// What happens to a message whose value is not what the handler
        /// takes.
        on_decode_error: OnDecodeError = Some(OnDecodeError::Reject);
        /// How long handlers may still run once the consumer stops, in
        /// milliseconds. What is not handled by then goes back to the queue.
        shutdown_grace_ms: u64 = Some(30_000);
    }
}

/// The environment variable that sets the option called `name`.
#[cfg(test)]
pub(super) fn env_name(name: &str) -> String {
    format!("DERAS_{}", name.replace('.', "_").to_uppercase())
}

/// The option an environment variable sets.
pub(super) fn by_env(var: &str) -> Option<&'static Spec> {
    let var = var.strip_prefix("DERAS_")?;
    OPTIONS.iter().find(|option| {
        option.name.len() == var.len()
            && option
                .name
                .bytes()
                .zip(var.bytes())
                .all(|(name, var)| match name {
                    b'.' => var == b'_',
                    name => name.to_ascii_uppercase() == var,
                })
    })
}

/// A value an environment variable can hold: read as TOML would read it, so
/// a file and a variable take the same values.
fn parse<T: DeserializeOwned>(text: &str) -> Result<T, String> {
    #[derive(Deserialize)]
    struct One<T> {
        value: T,
    }
    let read = |value: toml::Value| {
        let mut table = toml::Table::new();
        table.insert("value".into(), value);
        One::<T>::deserialize(toml::Value::Table(table)).map(|one| one.value)
    };
    // `true` and `10` may also be a string option's text, so the text itself
    // is tried last, and a list as its parts.
    let candidates = [
        text.trim().parse::<i64>().ok().map(toml::Value::Integer),
        text.trim().parse::<bool>().ok().map(toml::Value::Boolean),
        Some(toml::Value::String(text.to_owned())),
        Some(toml::Value::Array(
            text.split(',')
                .map(|part| toml::Value::String(part.trim().to_owned()))
                .collect(),
        )),
    ];
    let mut problem = None;
    for candidate in candidates.into_iter().flatten() {
        match read(candidate) {
            Ok(value) => return Ok(value),
            Err(e) => {
                problem.get_or_insert_with(|| e.message().trim().replace('\n', ", "));
            }
        }
    }
    Err(format!(
        "does not take `{text}`: {}",
        problem.unwrap_or_default()
    ))
}

/// A value as people read it: the TOML literal, which for the numbers,
/// booleans, text and lists of text that options hold is also the JSON one.
fn show<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

/// One option as it is in force.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EffectiveOption {
    /// The option's name, such as `producer.linger_ms`.
    pub name: &'static str,
    /// Its value, as a TOML literal.
    pub value: String,
    /// Where the value came from.
    pub source: Source,
}

/// Every option as it is in force, and where each value came from.
///
/// It prints one option per line, for a log or a support request. The client
/// has no secrets among its options.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EffectiveConfig {
    /// The options, in the order the reference lists them.
    pub options: Vec<EffectiveOption>,
}

impl EffectiveConfig {
    /// The option with this name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&EffectiveOption> {
        self.options.iter().find(|option| option.name == name)
    }
}

impl fmt::Display for EffectiveConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for option in &self.options {
            writeln!(f, "{} = {}  # {}", option.name, option.value, option.source)?;
        }
        Ok(())
    }
}

/// A duration as an option holds it, in whole milliseconds, rounded up so
/// that a short wait never becomes none.
pub(crate) fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}
