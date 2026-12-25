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

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use deras_io::{Fs, Rng};
use deras_meta::{
    AlterStream, CatalogError, CreateStream, NodeStore, Plan, Recovery, StoreError, StoreOptions,
    StreamMeta,
};
use deras_proto::api::{
    AlterStreamRequest, CreateStreamRequest, DeleteStreamRequest, ProducerIdentity,
};
use deras_proto::error::ErrorCode;
use deras_proto::{PartitionUid, ShardId, StreamUid};

use super::data::{Failure, OpenPartition};
use super::view::{Offsets, View};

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
    offsets: HashMap<PartitionUid, Arc<Offsets>>,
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
            offsets: HashMap::new(),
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
        for uid in &before {
            if !self.store_has(*uid) {
                self.offsets.remove(uid);
            }
        }
        Ok(self.changed(outcome.stream(), &before, None))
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

    fn store_has(&self, partition: PartitionUid) -> bool {
        self.store.shards().shard(partition).is_some()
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
            &mut self.offsets,
        );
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

fn catalog_failure(error: &CatalogError) -> Failure {
    Failure::new(error.code(), error.to_string())
}

#[cfg(test)]
mod tests;
