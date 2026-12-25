// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The streams on one node: their names, subjects, partitions and settings,
//! kept durably in the node's metadata log (ADR 0009) until the controller
//! group takes that over in M4.
//!
//! - [`Catalog`] is the state machine. It checks create, alter and delete
//!   requests and changes only by [`Change`]s, so replaying the log
//!   rebuilds it exactly.
//! - [`settings`] defines each stream setting once, for the checks, the
//!   `DescribeStream` answer and the streams reference on the site.
//! - [`ShardMap`] places partitions on the node's shards, evenly.
//! - [`NodeStore`] ties the catalog to the files: it writes a change to the
//!   metadata log before it touches a partition directory, and at startup
//!   finishes or undoes what a crash cut short. A stream's files are removed
//!   only after its deletion is in the log, and a directory the log does
//!   not know is moved aside, never deleted (PLAN 5.18 item 3).
//!
//! Keys route to partitions by ranges of their xxh3 hash
//! ([`deras_proto::route`]); the hash version is part of each stream's
//! metadata.

mod catalog;
pub mod codec;
mod name;
mod partition_meta;
mod producers;
#[cfg(test)]
mod reference;
pub mod settings;
mod shards;
mod store;
mod subscription;

pub use catalog::{
    AlterStream, AlterSubscription, ApplyError, Catalog, CatalogError, Change, CreateStream, Done,
    Limits, Op, PartitionMeta, Pending, Plan, REMEMBERED_TOKENS, StreamMeta, Subscribe,
};
pub use name::{DEFAULT_NAMESPACE, MAX_NAME_LEN, NameError, StreamName};
pub use partition_meta::{PARTITION_META, PartitionFile, PartitionFileError};
pub use producers::{
    ID_BLOCK, InitPlan, MAX_PRODUCER_NAME_LEN, NamedProducer, ProducerApplyError, ProducerChange,
    ProducerIdError, ProducerIdLimits, ProducerIdSnapshot, ProducerIds, ProducerName,
    ProducerNameError,
};
pub use settings::{Explicit, OfStream, Source, StreamSettings, TimestampType};
pub use shards::ShardMap;
pub use store::{NodeStore, Outcome, Recovery, StoreError, StoreOptions, Subscribed};
pub use subscription::{
    DEAD_LETTER_SUFFIX, OfSubscription, SUBSCRIPTION_SETTINGS, Start, SubscriptionMeta,
    SubscriptionName,
};
