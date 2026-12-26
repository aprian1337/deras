// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node's streams and producer IDs, kept by the metadata shard.
//!
//! [`Meta`] answers the admin APIs and `InitProducerId` through the
//! node's [`NodeStore`], which writes each change to the metadata log
//! before it touches a partition directory (ADR 0009). After each change it
//! builds a new [`View`] and says which partitions their shards must open,
//! reopen or close. Its driver hands those out and answers the client only
//! once every shard has the new view, so a client that hears a stream
//! exists can produce to it on any shard.

use std::path::PathBuf;
use std::sync::Arc;

use deras_core::share::Mode;
use deras_io::{Fs, Rng};
use deras_meta::{
    AlterStream, AlterSubscription, CatalogError, CreateStream, NodeStore, Plan, Recovery, Start,
    StoreError, StoreOptions, StreamMeta, Subscribe,
};
use deras_proto::api::{
    AlterStreamRequest, AlterSubscriptionRequest, CreateStreamRequest, CreateSubscriptionRequest,
    DeleteStreamRequest, DeleteSubscriptionRequest, ProducerIdentity, SubscriptionMode,
    SubscriptionStart,
};
use deras_proto::error::ErrorCode;
use deras_proto::{PartitionUid, ShardId, StreamUid};

use super::data::{Failure, OpenPartition};
use super::view::{Published, StreamView, View};

/// How the metadata shard keeps the node's streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetaConfig {
    /// The store's limits, shard count and log defaults.
    pub store: StoreOptions,
}

impl MetaConfig {
    /// The defaults, on `store`'s shards.
    #[must_use]
    pub const fn new(store: StoreOptions) -> Self {
        Self { store }
    }
}

/// Why the metadata shard cannot start.
pub type MetaError = StoreError;

/// What a change did, for the driver to hand out before it answers.
#[derive(Debug)]
#[non_exhaustive]
pub struct Changed {
    /// The stream the request was about.
    pub stream: StreamUid,
    /// The view after the change; every shard takes it.
    pub view: Arc<View>,
    /// Partitions their shards start serving, with those shards.
    pub open: Vec<(ShardId, OpenPartition)>,
    /// Partitions their shards close and open again, with new log settings.
    pub reopen: Vec<(ShardId, OpenPartition)>,
    /// A stream whose partitions look at their share groups again.
    pub share: Option<Arc<StreamView>>,
}

/// What a delete needs before it is written.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Removal {
    /// Nothing to delete: a retry of a delete already done. Answer success.
    Unchanged,
    /// Close these partitions on their shards, then call
    /// [`Meta::delete`].
    Close(Vec<(PartitionUid, ShardId)>),
}

/// The node's streams and producer IDs.
pub struct Meta<S: Fs + Clone> {
    store: NodeStore<S>,
    published: Published,
    view: Arc<View>,
}

impl<S: Fs + Clone> core::fmt::Debug for Meta<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Meta")
            .field("streams", &self.view.streams().len())
            .field("version", &self.view.version)
            .finish_non_exhaustive()
    }
}

impl<S: Fs + Clone> Meta<S> {
    /// Opens the node's store in `root`, as [`NodeStore::open`] does.
    ///
    /// # Errors
    ///
    /// As for [`NodeStore::open`]: the node does not start on metadata it
    /// cannot read, and nothing is deleted.
    pub async fn open(
        fs: S,
        root: impl Into<PathBuf>,
        config: MetaConfig,
    ) -> Result<(Self, Recovery), MetaError> {
        let (store, recovery) = NodeStore::open(fs, root, config.store).await?;
        let mut meta = Self {
            store,
            published: Published::default(),
            view: Arc::new(View::default()),
        };
        meta.rebuild();
        Ok((meta, recovery))
    }

    /// The view every shard routes by.
    #[must_use]
    pub const fn view(&self) -> &Arc<View> {
        &self.view
    }

    /// Every partition of a live stream, to open at startup.
    #[must_use]
    pub fn partitions(&self) -> Vec<(ShardId, OpenPartition)> {
        self.store
            .catalog()
            .streams()
            .filter(|stream| stream.is_live())
            .flat_map(|stream| self.open_all(stream))
            .collect()
    }

    /// Creates a stream.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn create(
        &mut self,
        request: &CreateStreamRequest<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Changed, Failure> {
        let mut create = CreateStream::new(request.name, request.subjects.iter().collect());
        create.partitions = request.partition_count;
        create.settings = request.configs.iter().map(|c| (c.name, c.value)).collect();
        create.token = request.request_token;
        let before = self.live_partitions();
        let outcome = self
            .store
            .create(&create, rng, wall_ms)
            .await
            .map_err(|e| store_failure(&e))?;
        Ok(self.changed(outcome.stream(), &before, None))
    }

    /// Changes a stream's settings or adds partitions.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn alter(
        &mut self,
        request: &AlterStreamRequest<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Changed, Failure> {
        let mut alter = AlterStream::new(request.stream_uid, request.expected_epoch);
        alter.settings = request.configs.iter().map(|c| (c.name, c.value)).collect();
        alter.partitions = request.partition_count;
        alter.token = request.request_token;
        let before = self.live_partitions();
        let old_log = self
            .store
            .catalog()
            .stream(request.stream_uid)
            .map(|stream| self.store.log_config(stream));
        let outcome = self
            .store
            .alter(&alter, rng, wall_ms)
            .await
            .map_err(|e| store_failure(&e))?;
        Ok(self.changed(outcome.stream(), &before, old_log))
    }

    /// Checks a delete and says which partitions to close first.
    ///
    /// # Errors
    ///
    /// The refusal.
    pub fn plan_delete(&self, request: &DeleteStreamRequest) -> Result<Removal, Failure> {
        let catalog = self.store.catalog();
        match catalog.plan_delete(
            request.stream_uid,
            request.expected_epoch,
            request.request_token,
        ) {
            Ok(Plan::Unchanged(_)) => Ok(Removal::Unchanged),
            Ok(Plan::Write(_)) => {
                let stream = catalog.stream(request.stream_uid);
                let partitions = stream.map_or_else(Vec::new, |stream| {
                    stream
                        .partitions
                        .iter()
                        .map(|p| {
                            let shard = self.store.shards().shard(p.uid);
                            (p.uid, shard.unwrap_or(ShardId::new(0)))
                        })
                        .collect()
                });
                Ok(Removal::Close(partitions))
            }
            Err(error) => Err(catalog_failure(&error)),
            // A plan this build does not know: refuse rather than guess.
            Ok(_) => Err(Failure::new(
                ErrorCode::UNKNOWN_SERVER_ERROR,
                "the delete was planned in a way this node does not know",
            )),
        }
    }

    /// Deletes a stream whose partitions are closed.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn delete(&mut self, request: &DeleteStreamRequest) -> Result<Changed, Failure> {
        let before = self.live_partitions();
        let outcome = self
            .store
            .delete(
                request.stream_uid,
                request.expected_epoch,
                request.request_token,
            )
            .await
            .map_err(|e| store_failure(&e))?;
        Ok(self.changed(outcome.stream(), &before, None))
    }

    /// Creates a subscription, and its dead-letter stream if it needs one.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn subscribe(
        &mut self,
        request: &CreateSubscriptionRequest<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Changed, Failure> {
        let mut subscribe = Subscribe::new(request.stream_uid, request.name);
        subscribe.mode = mode_of(request.mode)?;
        subscribe.filter = request.filter.unwrap_or_default();
        subscribe.start = start_of(request.start)?;
        subscribe.settings = request.configs.iter().map(|c| (c.name, c.value)).collect();
        subscribe.token = request.request_token;
        let before = self.live_partitions();
        let subscribed = self
            .store
            .subscribe(&subscribe, rng, wall_ms)
            .await
            .map_err(|e| store_failure(&e))?;
        Ok(self.shared(request.stream_uid, subscribed.dead_letter, &before))
    }

    /// Changes a subscription's settings or filter.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn alter_subscription(
        &mut self,
        request: &AlterSubscriptionRequest<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Changed, Failure> {
        let mut alter =
            AlterSubscription::new(request.stream_uid, request.name, request.expected_epoch);
        alter.filter = request.filter;
        alter.settings = request.configs.iter().map(|c| (c.name, c.value)).collect();
        alter.token = request.request_token;
        let before = self.live_partitions();
        let subscribed = self
            .store
            .alter_subscription(&alter, rng, wall_ms)
            .await
            .map_err(|e| store_failure(&e))?;
        Ok(self.shared(request.stream_uid, subscribed.dead_letter, &before))
    }

    /// Deletes a subscription.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn unsubscribe(
        &mut self,
        request: &DeleteSubscriptionRequest<'_>,
    ) -> Result<Changed, Failure> {
        let before = self.live_partitions();
        self.store
            .unsubscribe(request.stream_uid, request.name, request.request_token)
            .await
            .map_err(|e| store_failure(&e))?;
        Ok(self.shared(request.stream_uid, None, &before))
    }

    /// What a change to a subscription of `stream` did: its partitions look
    /// at their share groups again, and those of a new dead-letter stream
    /// open.
    fn shared(
        &mut self,
        stream: StreamUid,
        dead_letter: Option<StreamUid>,
        before: &[PartitionUid],
    ) -> Changed {
        let mut changed = self.changed(dead_letter.unwrap_or(stream), before, None);
        changed.stream = stream;
        if let Some(view) = self.view.stream(stream) {
            changed.share = Some(Arc::clone(view));
        }
        changed
    }

    /// Answers an `InitProducerId`.
    ///
    /// # Errors
    ///
    /// The refusal, or a storage error.
    pub async fn init_producer(
        &mut self,
        name: Option<&str>,
        current: Option<ProducerIdentity>,
        wall_ms: i64,
    ) -> Result<ProducerIdentity, Failure> {
        self.store
            .init_producer(name, current, wall_ms)
            .await
            .map_err(|e| store_failure(&e))
    }

    fn live_partitions(&self) -> Vec<PartitionUid> {
        self.store
            .catalog()
            .streams()
            .filter(|stream| stream.is_live())
            .flat_map(|stream| stream.partitions.iter().map(|p| p.uid))
            .collect()
    }

    fn rebuild(&mut self) {
        let version = self.view.version + 1;
        let view = View::build(
            version,
            self.store.catalog().streams(),
            self.store.shards(),
            &mut self.published,
        );
        self.published.retain(&view);
        self.view = Arc::new(view);
    }

    fn changed(
        &mut self,
        stream: StreamUid,
        before: &[PartitionUid],
        old_log: Option<deras_storage::LogConfig>,
    ) -> Changed {
        self.rebuild();
        let mut open = Vec::new();
        let mut reopen = Vec::new();
        if let Some(meta) = self.store.catalog().live(stream) {
            let changed_log = old_log.is_some_and(|old| old != self.store.log_config(meta));
            for (shard, partition) in self.open_all(meta) {
                if !before.contains(&partition.uid) {
                    open.push((shard, partition));
                } else if changed_log {
                    reopen.push((shard, partition));
                }
            }
        }
        Changed {
            stream,
            view: Arc::clone(&self.view),
            open,
            reopen,
            share: None,
        }
    }

    fn open_all(&self, stream: &StreamMeta) -> Vec<(ShardId, OpenPartition)> {
        let Some(view) = self.view.stream(stream.uid) else {
            return Vec::new();
        };
        let log = self.store.log_config(stream);
        view.partitions
            .iter()
            .map(|partition| {
                (
                    partition.shard,
                    OpenPartition {
                        uid: partition.uid,
                        dir: self.store.partition_dir(stream.uid, partition.index),
                        log,
                        stream: Arc::clone(view),
                        offsets: Arc::clone(&partition.offsets),
                    },
                )
            })
            .collect()
    }
}

/// The answer to a refused or failed change.
fn store_failure(error: &StoreError) -> Failure {
    match error {
        StoreError::Refused(refused) => catalog_failure(refused),
        StoreError::Producer(producer) => {
            let failure = Failure::new(producer.code(), producer.to_string());
            if producer.code() == ErrorCode::TOO_MANY_PRODUCERS {
                failure.retry_after(1000)
            } else {
                failure
            }
        }
        _ => {
            let message = format!(
                "the node could not write the change: {error}; it refuses changes until it restarts"
            );
            // Whoever runs the node has to act, and the client that asked may
            // only see the refusals after this one.
            if !matches!(error, StoreError::Poisoned) {
                crate::log::warn(&message);
            }
            Failure::new(ErrorCode::STORAGE_ERROR, message)
        }
    }
}

fn mode_of(mode: SubscriptionMode) -> Result<Mode, Failure> {
    match mode {
        SubscriptionMode::Shared => Ok(Mode::Shared),
        SubscriptionMode::KeyShared => Ok(Mode::KeyShared),
        SubscriptionMode::Failover => Ok(Mode::Failover),
        SubscriptionMode::Exclusive => Ok(Mode::Exclusive),
        SubscriptionMode::Group => Ok(Mode::Group),
        _ => Err(unknown_to_node("the mode")),
    }
}

pub(crate) fn start_of(start: SubscriptionStart) -> Result<Start, Failure> {
    match start {
        SubscriptionStart::Earliest => Ok(Start::Earliest),
        SubscriptionStart::Latest => Ok(Start::Latest),
        SubscriptionStart::Timestamp(ms) => Ok(Start::Timestamp(ms)),
        _ => Err(unknown_to_node("the start")),
    }
}

fn unknown_to_node(what: &str) -> Failure {
    Failure::new(
        ErrorCode::INVALID_REQUEST,
        format!("this node does not know {what} of the subscription"),
    )
}

fn catalog_failure(error: &CatalogError) -> Failure {
    Failure::new(error.code(), error.to_string())
}

#[cfg(test)]
mod tests;
