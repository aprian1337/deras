// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Client options: where they come from, what they default to, and which
//! combinations make sense (PLAN 5.17).
//!
//! Every option has a safe default. A [`Config`] holds the options one place
//! sets: a TOML file, `DERAS_*` environment variables, or a builder. Later
//! places win over earlier ones, in this order: defaults, preset, file,
//! environment, code. The whole is checked when the client, a producer or a
//! consumer is built, and [`EffectiveConfig`] shows every value with where
//! it came from.
//!
//! ```toml
//! # deras.toml
//! servers = ["broker-1:7400", "broker-2:7400"]
//! app_name = "billing"
//!
//! [producer]
//! preset = "high_throughput"
//! linger_ms = 10
//! ```
//!
//! ```
//! use deras::config::Config;
//!
//! let config = Config::from_toml("app_name = \"billing\"\n[producer]\nlinger_ms = 10")?;
//! assert_eq!(config.producer.linger_ms, Some(10));
//!
//! // A misspelled option is an error, not a surprise in production.
//! assert!(Config::from_toml("[producer]\nlinger = 10").is_err());
//! # Ok::<(), deras::config::ConfigError>(())
//! ```

mod options;
#[cfg(test)]
mod reference;
mod resolve;
#[cfg(test)]
mod tests;

use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub(crate) use options::millis;
pub use options::{
    Config, ConsumerConfig, EffectiveConfig, EffectiveOption, ProducerConfig, QueueConfig,
};
pub(crate) use resolve::{
    ClientSettings, ConsumerSettings, Layers, ProducerSettings, QueueSettings,
};

/// When a produced record counts as written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Acks {
    /// Once it left this machine: the server never answers, so a lost record
    /// goes unnoticed. Needs `producer.idempotence` off.
    None,
    /// Once the partition's leader has it on disk.
    Leader,
    /// Once a majority of the partition's replicas have it on disk. The same
    /// as `leader` on a single node.
    Quorum,
}

/// How batches are compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Compression {
    /// Not at all.
    None,
    /// LZ4: fast, and the default.
    Lz4,
    /// Zstandard, at the fastest level the pure-Rust encoder has.
    Zstd,
}

impl From<Compression> for deras_proto::batch::Compression {
    fn from(codec: Compression) -> Self {
        match codec {
            Compression::None => Self::None,
            Compression::Lz4 => Self::Lz4,
            Compression::Zstd => Self::Zstd,
        }
    }
}

/// A starting point for the producer's options.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Preset {
    /// Durable writes at a few milliseconds of added delay.
    Default,
    /// Sends each record at once, uncompressed. Still durable.
    LowLatency,
    /// Waits longer for fuller batches, and buffers more. Still durable.
    HighThroughput,
}

/// What a publish does when the producer's buffer is full.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnBufferFull {
    /// Waits up to `producer.max_block_ms` for room.
    Block,
    /// Fails at once.
    Error,
}

/// Which partition a record without an explicit one goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Partitioner {
    /// The same key always goes to the same partition. Records without a key
    /// go to one partition until it got 16 KiB, then to the next.
    KeyHash,
    /// Every record goes to the next partition in turn, whatever its key:
    /// records of one key are spread, so their order is not kept.
    RoundRobin,
}

/// Who settles the messages of a queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AckMode {
    /// The consumer, by what the handler returns: `Ok` acks the message, and
    /// `Err` gives it back to be tried again after a wait. A handler that
    /// settles the message itself has the last word.
    Auto,
    /// The handler. A message it lets go of without a word counts as failed.
    Manual,
}

/// What happens to a message whose value a handler cannot take.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnDecodeError {
    /// It goes to the dead-letter stream, with what is wrong as the reason.
    Reject,
    /// It is tried again after a wait, as after a handler that failed: for
    /// when a newer version of the consumer may understand it.
    Retry,
}

/// A number of bytes.
///
/// ```
/// use deras::ByteSize;
///
/// assert_eq!(ByteSize::mib(2).as_u64(), 2 * 1024 * 1024);
/// assert_eq!(ByteSize::kib(64).to_string(), "64 KiB");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(u64);

impl ByteSize {
    /// This many bytes.
    #[must_use]
    pub const fn bytes(bytes: u64) -> Self {
        Self(bytes)
    }

    /// This many kibibytes.
    #[must_use]
    pub const fn kib(kib: u64) -> Self {
        Self(kib.saturating_mul(1024))
    }

    /// This many mebibytes.
    #[must_use]
    pub const fn mib(mib: u64) -> Self {
        Self(mib.saturating_mul(1024 * 1024))
    }

    /// The number of bytes.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const MIB: u64 = 1024 * 1024;
        match self.0 {
            n if n >= MIB && n.is_multiple_of(MIB) => write!(f, "{} MiB", n / MIB),
            n if n >= 1024 && n.is_multiple_of(1024) => write!(f, "{} KiB", n / 1024),
            n => write!(f, "{n} bytes"),
        }
    }
}

/// Where the value of an option came from.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Source {
    /// The built-in default.
    Default,
    /// The preset in force.
    Preset,
    /// A configuration file, by path, or a [`Config`] the application read
    /// itself.
    File(Option<PathBuf>),
    /// An environment variable.
    Environment,
    /// A builder in the application's code, or the URL given to it.
    Code,
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("default"),
            Self::Preset => f.write_str("preset"),
            Self::File(Some(path)) => write!(f, "file {}", path.display()),
            Self::File(None) => f.write_str("file"),
            Self::Environment => f.write_str("environment"),
            Self::Code => f.write_str("code"),
        }
    }
}

/// One thing wrong with a configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConfigProblem {
    /// The option, such as `producer.linger_ms`, or the file.
    pub option: String,
    /// What is wrong and how to fix it.
    pub message: String,
}

/// An invalid configuration, with every problem found in it.
///
/// ```
/// use deras::{Acks, Client};
///
/// # #[tokio::main]
/// # async fn main() {
/// let error = Client::builder("deras://localhost:7400")
///     .configure_producer(|producer| producer.acks = Some(Acks::None))
///     .connect()
///     .await
///     .unwrap_err();
/// assert_eq!(
///     error.to_string(),
///     "invalid configuration: `producer.acks` is `none`, so the server never confirms a \
///      record and `producer.idempotence` cannot work: set `producer.idempotence` to false, or \
///      `producer.acks` to `leader` or `quorum`"
/// );
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConfigError {
    /// Every problem, in the order the options are listed.
    pub problems: Vec<ConfigProblem>,
}

impl ConfigError {
    pub(crate) fn one(option: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            problems: vec![ConfigProblem {
                option: option.into(),
                message: message.into(),
            }],
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid configuration: ")?;
        for (i, problem) in self.problems.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            write!(f, "`{}` {}", problem.option, problem.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    /// Reads options from TOML text.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] if the text is not TOML, or names an option there is
    /// not or a value it does not take.
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        toml::from_str(text).map_err(|e| ConfigError::one("configuration", reason(&e)))
    }

    /// Reads options from the TOML file at `path`.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] if the file cannot be read, or as for
    /// [`from_toml`](Self::from_toml).
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let name = || path.display().to_string();
        let text = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::one(name(), format!("cannot be read: {e}")))?;
        toml::from_str(&text).map_err(|e| ConfigError::one(name(), reason(&e)))
    }

    /// Reads options from this process's `DERAS_*` environment variables.
    ///
    /// The variable of an option is `DERAS_` and its name in upper case, with
    /// `_` for `.`: `DERAS_SERVERS` (separated by commas),
    /// `DERAS_PRODUCER_LINGER_MS`. Variables of the server, such as
    /// `DERAS_DATA_DIR`, are left alone.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] if a variable holds a value its option does not take,
    /// or starts with `DERAS_PRODUCER_`, `DERAS_CONSUMER_` or `DERAS_QUEUE_`
    /// and names no option.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_os_vars(std::env::vars_os())
    }

    fn from_os_vars(
        vars: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<Self, ConfigError> {
        let vars = vars
            .into_iter()
            .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string())));
        let mut read = Vec::new();
        for (name, value) in vars {
            if !name.starts_with("DERAS_") {
                continue;
            }
            match value {
                Ok(value) => read.push((name, value)),
                Err(_) if options::by_env(&name).is_some() => {
                    return Err(ConfigError::one(name, "is not valid UTF-8"));
                }
                Err(_) => {}
            }
        }
        Self::from_vars(read)
    }

    /// Reads options from environment variables given as pairs, as
    /// [`from_env`](Self::from_env) does from the process.
    ///
    /// ```
    /// use deras::config::Config;
    ///
    /// let vars = [("DERAS_SERVERS", "a:7400,b:7400"), ("DERAS_PRODUCER_LINGER_MS", "0")];
    /// let config = Config::from_vars(vars)?;
    /// assert_eq!(config.producer.linger_ms, Some(0));
    /// # Ok::<(), deras::config::ConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`from_env`](Self::from_env).
    pub fn from_vars<K: AsRef<str>, V: AsRef<str>>(
        vars: impl IntoIterator<Item = (K, V)>,
    ) -> Result<Self, ConfigError> {
        let mut config = Self::default();
        let mut problems = Vec::new();
        for (name, value) in vars {
            let (name, value) = (name.as_ref(), value.as_ref());
            let Some(option) = options::by_env(name) else {
                let ours = ["DERAS_PRODUCER_", "DERAS_CONSUMER_", "DERAS_QUEUE_"];
                if ours.iter().any(|table| name.starts_with(table)) {
                    problems.push(ConfigProblem {
                        option: name.to_owned(),
                        message: "names no option; check its spelling".to_owned(),
                    });
                }
                continue;
            };
            if let Err(message) = (option.set)(&mut config, value) {
                problems.push(ConfigProblem {
                    option: name.to_owned(),
                    message,
                });
            }
        }
        if problems.is_empty() {
            Ok(config)
        } else {
            Err(ConfigError { problems })
        }
    }
}

/// What the TOML reader says, on one line.
fn reason(error: &toml::de::Error) -> String {
    let message = error.message().trim().replace('\n', ", ");
    format!("cannot be read: {message}")
}
