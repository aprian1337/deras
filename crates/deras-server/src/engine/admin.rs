// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How a change to the node's streams reaches every shard (ADR 0012).
//!
//! The metadata shard writes the change through [`Meta`], then has each
//! partition's shard open, reopen or close it, then gives every shard the
//! new view, and only then answers the client. A client that hears its
//! stream was created can produce to it on any shard; one that hears it
//! was deleted finds no shard still serving it.
//!
//! [`run`] does that through a [`Shards`], which the node implements with
//! its rings and the simulator and tests with direct calls.

use std::sync::Arc;

use deras_io::{Fs, Rng};
use deras_proto::api::{
    AlterStreamRequest, AlterSubscriptionRequest, ApiKey, CreateStreamRequest,
    CreateSubscriptionRequest, DeleteStreamRequest, DeleteSubscriptionRequest,
    InitProducerIdRequest, Message,
};
use deras_proto::error::ErrorCode;
use deras_proto::{PartitionUid, ShardId};

use super::data::{Failure, OpenPartition};
use super::meta::{Changed, Meta, Removal};
use super::view::{StreamView, View};
use crate::conn::{AdminDone, AdminRequest};

/// What the metadata shard asks of the node's shards.
#[expect(
    async_fn_in_trait,
    reason = "shard executors are single-threaded; futures are never sent"
)]
pub trait Shards {
    /// Has `shard` serve `partition`.
    ///
    /// # Errors
    ///
    /// Why the partition could not be opened.
    async fn open(&mut self, shard: ShardId, partition: OpenPartition) -> Result<(), Failure>;

    /// Has `shard` stop serving `partition`, answering what waits on it
    /// with `failure`.
    async fn close(&mut self, shard: ShardId, partition: PartitionUid, failure: Failure);

    /// Has `partition`'s shard serve a share group for each of `stream`'s
    /// subscriptions, and for no other.
    ///
    /// # Errors
    ///
    /// Why it cannot.
    async fn share(
        &mut self,
        shard: ShardId,
        partition: PartitionUid,
        stream: Arc<StreamView>,
    ) -> Result<(), Failure>;

    /// Gives every shard `view`.
    async fn publish(&mut self, view: Arc<View>);
}

/// Runs one change for a client, through `shards`, and returns its answer.
pub async fn run<S: Fs + Clone>(
    meta: &mut Meta<S>,
    request: &AdminRequest,
    rng: &mut impl Rng,
    wall_ms: i64,
    shards: &mut impl Shards,
) -> AdminDone {
    let malformed = |e: deras_proto::api::MessageError| {
        AdminDone::Failed(Failure::new(e.code(), e.to_string()))
    };
    match request.api_key {
        ApiKey::CREATE_STREAM => match CreateStreamRequest::decode(&request.meta) {
            Ok(create) => match meta.create(&create, rng, wall_ms).await {
                Ok(changed) => apply(changed, shards).await,
                Err(failure) => AdminDone::Failed(failure),
            },
            Err(e) => malformed(e),
        },
        ApiKey::ALTER_STREAM => match AlterStreamRequest::decode(&request.meta) {
            Ok(alter) => match meta.alter(&alter, rng, wall_ms).await {
                Ok(changed) => apply(changed, shards).await,
                Err(failure) => AdminDone::Failed(failure),
            },
            Err(e) => malformed(e),
        },
        ApiKey::DELETE_STREAM => match DeleteStreamRequest::decode(&request.meta) {
            Ok(delete) => delete_stream(meta, &delete, shards).await,
            Err(e) => malformed(e),
        },
        ApiKey::CREATE_SUBSCRIPTION | ApiKey::ALTER_SUBSCRIPTION | ApiKey::DELETE_SUBSCRIPTION => {
            change_subscription(meta, request, rng, wall_ms, shards).await
        }
        ApiKey::INIT_PRODUCER_ID => match InitProducerIdRequest::decode(&request.meta) {
            Ok(init) => match meta
                .init_producer(init.producer_name, init.current, wall_ms)
                .await
            {
                Ok(identity) => AdminDone::Producer(identity),
                Err(failure) => AdminDone::Failed(failure),
            },
            Err(e) => malformed(e),
        },
        other => AdminDone::Failed(Failure::new(
            ErrorCode::UNKNOWN_SERVER_ERROR,
            format!("{other} is not a change the metadata shard makes"),
        )),
    }
}

/// Creates, changes or deletes a subscription.
async fn change_subscription<S: Fs + Clone>(
    meta: &mut Meta<S>,
    request: &AdminRequest,
    rng: &mut impl Rng,
    wall_ms: i64,
    shards: &mut impl Shards,
) -> AdminDone {
    let malformed = |e: deras_proto::api::MessageError| Failure::new(e.code(), e.to_string());
    let changed = async {
        let bytes = &request.meta;
        match request.api_key {
            ApiKey::CREATE_SUBSCRIPTION => {
                let create = CreateSubscriptionRequest::decode(bytes).map_err(malformed)?;
                let changed = meta.subscribe(&create, rng, wall_ms).await?;
                Ok((changed, Some(create.name)))
            }
            ApiKey::ALTER_SUBSCRIPTION => {
                let alter = AlterSubscriptionRequest::decode(bytes).map_err(malformed)?;
                let changed = meta.alter_subscription(&alter, rng, wall_ms).await?;
                Ok((changed, Some(alter.name)))
            }
            _ => {
                let delete = DeleteSubscriptionRequest::decode(bytes).map_err(malformed)?;
                if let Some(only) = request.only {
                    let stream = meta.view().stream(delete.stream_uid);
                    let there = stream.and_then(|s| s.subscription_named(delete.name));
                    if there.map(|there| (there.uid, there.epoch)) != Some(only) {
                        return Err(Failure::new(
                            ErrorCode::UNKNOWN_SUBSCRIPTION,
                            "the consumer group is not the one that was idle any more",
                        ));
                    }
                }
                Ok((meta.unsubscribe(&delete).await?, None))
            }
        }
    };
    let (changed, name) = match changed.await {
        Ok(changed) => changed,
        Err(failure) => return AdminDone::Failed(failure),
    };
    let subscription = changed
        .share
        .as_ref()
        .zip(name)
        .and_then(|(stream, name)| stream.subscription_named(name))
        .map(|subscription| subscription.uid);
    match apply(changed, shards).await {
        AdminDone::Stream(stream) => match subscription {
            Some(subscription) => AdminDone::Subscription(stream, subscription),
            None => AdminDone::Deleted,
        },
        failed => failed,
    }
}

/// Opens, reopens and publishes what a create or an alter changed.
async fn apply(changed: Changed, shards: &mut impl Shards) -> AdminDone {
    let mut failed = None;
    let mut unshared = None;
    for (shard, partition) in changed.reopen {
        let uid = partition.uid;
        let failure = Failure::new(
            ErrorCode::STORAGE_ERROR,
            "the partition is reopening with new settings; retry",
        );
        shards.close(shard, uid, failure).await;
        if let Err(failure) = shards.open(shard, partition).await {
            failed.get_or_insert(failure);
        }
    }
    for (shard, partition) in changed.open {
        if let Err(failure) = shards.open(shard, partition).await {
            failed.get_or_insert(failure);
        }
    }
    if let Some(stream) = changed.share {
        for partition in &stream.partitions {
            let shared = shards.share(partition.shard, partition.uid, Arc::clone(&stream));
            if let Err(failure) = shared.await {
                unshared.get_or_insert(failure);
            }
        }
    }
    shards.publish(changed.view).await;
    if let Some(failure) = unshared.filter(|_| failed.is_none()) {
        return AdminDone::Failed(Failure::new(
            failure.code,
            format!(
                "the change is saved, but a partition does not follow it yet: {}; \
                 it tries again when a consumer attaches",
                failure.message
            ),
        ));
    }
    match failed {
        // The change is written, but a partition is not served: say so,
        // so the client does not take the stream as ready.
        Some(failure) => AdminDone::Failed(Failure::new(
            failure.code,
            format!(
                "the change is saved, but a partition could not be opened: {}; \
                 the node serves it again once it restarts",
                failure.message
            ),
        )),
        None => AdminDone::Stream(changed.stream),
    }
}

/// Closes a stream's partitions on their shards, then deletes it.
async fn delete_stream<S: Fs + Clone>(
    meta: &mut Meta<S>,
    request: &DeleteStreamRequest,
    shards: &mut impl Shards,
) -> AdminDone {
    match meta.plan_delete(request) {
        Ok(Removal::Unchanged) => AdminDone::Deleted,
        Ok(Removal::Close(partitions)) => {
            for (partition, shard) in partitions {
                let failure = Failure::new(
                    ErrorCode::UNKNOWN_PARTITION,
                    format!("partition {partition} was deleted with its stream"),
                );
                shards.close(shard, partition, failure).await;
            }
            match meta.delete(request).await {
                Ok(changed) => {
                    shards.publish(changed.view).await;
                    AdminDone::Deleted
                }
                Err(failure) => AdminDone::Failed(failure),
            }
        }
        Err(failure) => AdminDone::Failed(failure),
    }
}
