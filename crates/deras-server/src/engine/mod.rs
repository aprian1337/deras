// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a node does with a request once a connection has read it, without
//! a runtime (ADR 0002, ADR 0012).
//!
//! - [`Partitions`] serves the partitions one shard owns: it appends
//!   produced batches, commits them in groups, reads them back, wakes
//!   long-polling fetches, and pushes to subscriptions as credits allow.
//! - [`Meta`] keeps the node's streams in its metadata store: it creates,
//!   changes and deletes them, issues producer IDs, and builds the
//!   [`View`] every shard routes and describes from.
//!
//! Both do their I/O through [`deras_io::Fs`] and take the time as an
//! argument, so the shards run them on compio and the simulator on an
//! in-memory file system and a virtual clock. Neither spawns, waits on a
//! timer, or reads a clock; their drivers do.
//!
//! This module is public only for the simulator and the benchmarks in this
//! repository; it is not a stable API.

pub mod admin;
mod budget;
mod cold;
mod commits;
mod data;
mod error;
mod health;
pub mod local;
mod meta;
mod pool;
pub mod sample;
mod share;
mod view;

pub use budget::{Budget, Claim};
pub(crate) use data::last_offset;
pub use data::{
    DataConfig, DataOp, Done, Dropped, EraseOp, Erased, Expect, Failure, OpenPartition, Partitions,
    ProduceDone, ProduceOp, PushDone, ReadDone, ReadOp, Removed, Shared, SubscribeOp,
    SubscriptionId, busy,
};
pub use error::{partition_failure, storage_failure};
pub use health::{Finding, Notice, StorageHealth};
pub(crate) use meta::start_of;
pub use meta::{Changed, Meta, MetaConfig, MetaError, Removal};
pub use pool::Pool;
pub use share::{
    Assignment, Burial, CommitOp, ConsumeOp, Expired, HandedDone, HeartbeatOp, JoinOp, PurgeOp,
    SeekOp, SettleDone, SettleOp, Sought,
};
pub use view::{
    MemberView, Members, Offsets, PartitionView, Published, Route, Standing, Standings, StreamView,
    SubscriptionView, View,
};
