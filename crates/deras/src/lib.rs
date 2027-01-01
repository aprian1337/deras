// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Rust SDK for Deras, a native Rust message broker where streams and queues
//! share one log.
//!
//! ```
//! use deras::{Client, Start};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, Serialize, Deserialize)]
//! struct Order { id: u64, total_cents: u64 }
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let broker = deras_embedded::Broker::start().await?;
//! # let url = &broker.url();
//! let client = Client::connect(url).await?; // such as deras://localhost:7400
//! client.admin().create_stream("orders").create().await?;
//!
//! // Returns once the order is on disk.
//! client.stream("orders").publish(&Order { id: 7, total_cents: 1250 }).await?;
//!
//! let mut orders = client.stream("orders").consumer().start(Start::Earliest).build().await?;
//! let order: Order = orders.recv().await?.json()?;
//! assert_eq!(order.id, 7);
//!
//! client.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! - [`Client`] connects and holds the options; see [`config`] for all of
//!   them and where they can come from.
//! - [`Producer`] publishes: in batches, compressed, and without duplicates
//!   when it has to send again.
//! - [`Consumer`] reads a stream from any point, and never holds more than
//!   its budget.
//! - [`GroupConsumer`] shares a stream's partitions with the other members of
//!   its group, which goes on where it stopped.
//! - [`Queue`] hands messages out one by one, and again until they are done.
//! - [`Admin`] creates, changes and lists streams.
//!
//! The SDK runs on [tokio](https://docs.rs/tokio). It retries what can be
//! retried, within the timeouts of its options, so an [`Error`] is one the
//! application has to decide on.

mod address;
mod admin;
mod client;
mod cluster;
pub mod config;
mod conn;
mod consumer;
mod error;
#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod fuzzing;
mod message;
mod producer;
mod purge;
mod queue;
mod retry;
mod subscription;
mod trace;
mod wire;

/// The examples of the site's guides, which must compile.
#[cfg(doctest)]
mod guides {
    #[doc = include_str!("../../../site/content/docs/guides/rust-sdk.md")]
    struct Sdk;

    #[doc = include_str!("../../../site/content/docs/guides/retries.md")]
    struct Retries;

    #[doc = include_str!("../../../site/content/docs/guides/dead-letters.md")]
    struct DeadLetters;

    #[doc = include_str!("../../../site/content/docs/guides/conditional-publish.md")]
    struct ConditionalPublish;

    #[doc = include_str!("../../../site/content/docs/reference/errors.md")]
    struct Errors;
}

use std::sync::{Mutex, MutexGuard, PoisonError};

pub use address::DEFAULT_PORT;
pub use admin::{
    Admin, AlterStream, CreateStream, PartitionInfo, Setting, SettingSource, StreamInfo,
    StreamSummary,
};
pub use client::{Client, ClientBuilder, Stream};
pub use config::{
    AckMode, Acks, ByteSize, Compression, OnBufferFull, OnDecodeError, Partitioner, Preset,
};
pub use consumer::{
    Consumer, ConsumerBuilder, ConsumerMetrics, FromRecord, GroupConsumer, GroupConsumerBuilder,
    GroupStopHandle, IntoHandled, Positions, Revoked, Start,
};
pub use deras_proto::Offset;
pub use deras_proto::error::ErrorCode;
pub use error::Error;
pub use message::{IntoMessage, Message, Record};
pub use producer::{Delivery, LostRecords, Producer, ProducerBuilder, ProducerMetrics, Receipt};
pub use purge::{PurgeStream, PurgedPartition};
pub use queue::{
    DeadLetter, DeadLetters, FromMessage, IntoOutcome, IntoOutcomes, Outcome, Outcomes, Queue,
    QueueConsumer, QueueConsumerBuilder, QueueMessage, QueueMetrics, Settling, StopHandle,
};
pub use subscription::{
    AlterSubscription, CreateSubscription, GroupMember, Moved, Retry, SeekSubscription,
    SubscriptionInfo, SubscriptionMode, SubscriptionPartition, SubscriptionSummary,
};

/// Locks a mutex. Its state is whole after a panic elsewhere: nothing here
/// panics between two steps of one change.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
